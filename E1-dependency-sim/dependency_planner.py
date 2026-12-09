"""Dependency planner: a small model that fills in ``depends_on`` at submit time.

Runs inside create_task_core, before the task row is written, so the task is
created BLOCKED or SUBMITTED correctly and no coding agent ever starts without
its predecessors. It sees the new task and the user's in-flight tasks on the
same repo (tasks whose code is not on main yet), and picks the ones the new
task needs.

Its answer is a suggestion, not trusted: ids outside the candidate list are
dropped, and the result then goes through the same _validate_dependencies as
an explicit ``depends_on``.

Offline by default (SimulatedPlanner, a keyword-overlap stand-in). For a real
small model: SIM_PLANNER_LLM=anthropic:claude-haiku-5-5 (uv run --extra llm).
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.output_parsers import JsonOutputParser
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import Runnable

import store

MAX_CANDIDATES = 20

PROMPT = ChatPromptTemplate.from_messages([
    (
        "system",
        (
            "You decide which in-flight coding tasks a new task must wait for. A new task "
            "depends on an in-flight task only if it needs code that task is adding (a column, "
            "table, function, endpoint or file) and that code is not on main yet. Working in "
            "the same area is not a dependency. Pick only ids from the list. When unsure, pick "
            'none. Reply with ONLY a JSON object: {{"depends_on": ["<task_id>"], "reason": "<one sentence>"}}'
        ),
    ),
    ("human", "REPO: {repo}\n\nNEW TASK:\n{task}\n\nIN-FLIGHT TASKS (code not on main yet):\n{candidates}"),
])


class SimulatedPlanner(BaseChatModel):
    """Offline stand-in: depends on a candidate when the two descriptions share
    two or more significant words. Deterministic, so the harness can assert on it."""

    @property
    def _llm_type(self) -> str:
        return "simulated-planner"

    def _generate(self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **kw: Any) -> ChatResult:
        text = str(messages[-1].content)
        task = text.split("NEW TASK:\n", 1)[1].split("\n\nIN-FLIGHT TASKS", 1)[0]
        picked, shared = [], set()
        for task_id, desc in re.findall(r"^- (\S+) \[\w+\] (.*)$", text, re.MULTILINE):
            overlap = _terms(task) & _terms(desc)
            if len(overlap) >= 2:
                picked.append(task_id)
                shared |= overlap
        reason = f"shares {sorted(shared)}" if picked else "no in-flight task adds what this one uses"
        reply = json.dumps({"depends_on": picked, "reason": reason})
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content=reply))])


_STOP = {"using", "uses", "with", "that", "this", "from", "into", "adds", "each", "when"}


def _terms(text: str) -> set[str]:
    return {w for w in re.findall(r"[a-z]+", text.lower()) if len(w) >= 4 and w not in _STOP}


def make_planner_llm() -> BaseChatModel:
    spec = os.environ.get("SIM_PLANNER_LLM")
    if not spec:
        return SimulatedPlanner()
    from langchain.chat_models import init_chat_model

    # Bounded: this call sits on the submit path.
    return init_chat_model(spec, timeout=10, max_retries=1)


_chain: Runnable | None = None  # the harness swaps this to simulate a broken model


def planner_chain() -> Runnable:
    global _chain
    if _chain is None:
        _chain = PROMPT | make_planner_llm() | JsonOutputParser()
    return _chain


@dataclass(frozen=True)
class Inference:
    depends_on: list[str]
    reason: str


def infer(user_id: str, repo: str, task_description: str, max_deps: int) -> Inference:
    """Pick ``depends_on`` for a new task. Raises if the model fails or answers
    in the wrong shape; the caller decides what that means."""
    candidates = store.in_flight_tasks(user_id, repo, MAX_CANDIDATES)
    if not candidates:  # nothing to depend on: skip the model call
        return Inference([], "no in-flight tasks on this repo")
    listing = "\n".join(
        f"- {c['task_id']} [{c['status']}] {' '.join(c['task_description'].split())[:200]}" for c in candidates
    )
    out = planner_chain().invoke({"repo": repo, "task": task_description, "candidates": listing})
    ids = out.get("depends_on") if isinstance(out, dict) else None
    if not isinstance(ids, list):
        raise ValueError(f"planner returned no depends_on list: {out!r}")
    allowed = {c["task_id"] for c in candidates}
    picked = [t for t in dict.fromkeys(ids) if t in allowed][:max_deps]
    return Inference(picked, str(out.get("reason", ""))[:200])
