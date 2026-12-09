"""The orchestrator's planning step: turn a submitted task into a detailed plan.

Runs first in orchestrate_task, while the task is PLANNING. The plan is:

    {"summary":  "<one sentence>",
     "steps":    ["..."],
     "files":    ["paths the task will create or edit"],
     "provides": ["objects or features it adds, as kind:name"],
     "uses":     ["objects or features it needs but does not add, as kind:name"]}

The plan decides nothing by itself. dependency_rules reads it to compute
``depends_on``, and the coding agent gets it along with the task.

Offline by default (SimulatedPlanner: a few regexes over the description). For a
real model: SIM_PLANNER_LLM=anthropic:claude-haiku-5-5 (uv run --extra llm).
"""

from __future__ import annotations

import json
import os
import re
from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel  # pyright: ignore[reportMissingImports]
from langchain_core.messages import AIMessage, BaseMessage  # pyright: ignore[reportMissingImports]
from langchain_core.output_parsers import JsonOutputParser  # pyright: ignore[reportMissingImports]
from langchain_core.outputs import ChatGeneration, ChatResult  # pyright: ignore[reportMissingImports]
from langchain_core.prompts import ChatPromptTemplate  # pyright: ignore[reportMissingImports]
from langchain_core.runnables import Runnable  # pyright: ignore[reportMissingImports]

LIST_FIELDS = ("files", "provides", "uses")

PROMPT = ChatPromptTemplate.from_messages([
    (
        "system",
        (
            "You are the planning step of a background coding agent's orchestrator, working on {repo}. "
            "Write a short, concrete plan for the task. List every file it will create or edit "
            "(files), every object or feature it adds (provides), and every one it needs but does "
            "not add itself (uses). Name objects as kind:name, for example column:orders.discount, "
            "table:coupons, endpoint:GET /orders/{{id}}/discount, function:apply_discount. If an "
            "object another in-flight task is adding is one this task needs, use its exact name. "
            'Reply with ONLY a JSON object: {{"summary": "<one sentence>", "steps": ["..."], '
            '"files": ["..."], "provides": ["..."], "uses": ["..."]}}'
        ),
    ),
    (
        "human",
        "TASK:\n{task}\n\nFILES ON MAIN:\n{main_files}\n\nWHAT OTHER IN-FLIGHT TASKS ARE ADDING:\n{in_flight}",
    ),
])


# ── Offline stand-in ─────────────────────────────────────────────────────

_ADD_BEFORE = re.compile(r"\b(?:add|adds|create|creates)\s+(?:(?:a|an|the|new)\s+)*$", re.IGNORECASE)
_OBJECT = re.compile(r"\b([a-z_][\w.]*) (column|table|index|function)\b", re.IGNORECASE)
_ENDPOINT = re.compile(r"\b(GET|POST|PUT|PATCH|DELETE) (/\S*[\w}])")
_PATH = re.compile(r"\b[\w-]+(?:/[\w-]+)*\.(?:py|sql|md|ts|js)\b")
_NOT_A_NAME = {"a", "an", "the", "new"}
_SCHEMA_KINDS = {"column", "table", "index"}


def sketch_plan(task: str) -> dict[str, Any]:
    """Deterministic plan from the description alone. An object right after
    "add"/"create" is provided; any other object is used."""
    provides: list[str] = []
    uses: list[str] = []
    files: list[str] = []

    def place(key: str, start: int) -> bool:
        added = bool(_ADD_BEFORE.search(task[:start]))
        (provides if added else uses).append(key)
        return added

    for m in _ENDPOINT.finditer(task):
        place(f"endpoint:{m[1]} {m[2]}", m.start())
    for m in _OBJECT.finditer(task):
        name, kind = m[1].lower(), m[2].lower()
        if name in _NOT_A_NAME:
            continue
        if place(f"{kind}:{name}", m.start()) and kind in _SCHEMA_KINDS:
            files.append("db/schema.sql")
    files += _PATH.findall(task)
    if re.search(r"\breadme\b", task, re.IGNORECASE):
        files.append("README.md")
    return {
        "summary": task,
        "steps": [f"edit {f}" for f in dict.fromkeys(files)] or ["implement the task"],
        "files": list(dict.fromkeys(files)),
        "provides": list(dict.fromkeys(provides)),
        "uses": list(dict.fromkeys(uses)),
    }


class SimulatedPlanner(BaseChatModel):
    """Offline, deterministic stand-in for the planning model."""

    @property
    def _llm_type(self) -> str:
        return "simulated-planner"

    def _generate(self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **kw: Any) -> ChatResult:
        text = str(messages[-1].content)
        task = text.split("TASK:\n", 1)[1].split("\n\nFILES ON MAIN:", 1)[0]
        reply = json.dumps(sketch_plan(task))
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content=reply))])


def make_planner_llm() -> BaseChatModel:
    spec = os.environ.get("SIM_PLANNER_LLM")
    if not spec:
        return SimulatedPlanner()
    from langchain.chat_models import init_chat_model  # pyright: ignore[reportMissingImports]

    return init_chat_model(spec, timeout=30, max_retries=1)


_chain: Runnable | None = None  # the harness swaps this to simulate a broken model


def planner_chain() -> Runnable:
    global _chain
    if _chain is None:
        _chain = PROMPT | make_planner_llm() | JsonOutputParser()
    return _chain


# ── Entry point ──────────────────────────────────────────────────────────


def plan(task_description: str, repo: str, main_files: list[str], candidates: list[dict[str, Any]]) -> dict[str, Any]:
    """Plan one task. ``candidates`` are the older in-flight tasks; their
    ``provides`` are shown to the model so it reuses their names. Raises if the
    model fails or answers in the wrong shape."""
    in_flight = "\n".join(
        f"- {c['task_id']}: provides {c['plan']['provides']}, files {c['plan']['files']}" for c in candidates
    )
    out = planner_chain().invoke({
        "repo": repo,
        "task": task_description,
        "main_files": "\n".join(f"- {f}" for f in main_files) or "(none)",
        "in_flight": in_flight or "(none)",
    })
    if not isinstance(out, dict):
        raise ValueError(f"planner returned {type(out).__name__}, not an object")
    result: dict[str, Any] = {
        "summary": str(out.get("summary", ""))[:300],
        "steps": [str(s) for s in out.get("steps") or []][:20],
    }
    for name in LIST_FIELDS:
        value = out.get(name, [])
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise ValueError(f"plan.{name} must be a list of strings, got {value!r}")
        result[name] = list(dict.fromkeys(v.strip() for v in value if v.strip()))
    return result
