"""Simulated ABCA agent runtime (agent/src/server.py + pipeline.py + repo.py).

POST /invocations accepts a task, starts the pipeline in a background thread
and returns at once, like the AgentCore runtime contract. The pipeline:

  1. set up the branch: cut from ``base_branch`` and merge ``merge_branches``
     in (what agent/src/repo.py does for stacked and diamond children),
  2. run a LangChain chain as the coding agent,
  3. run the "build", open the "PR",
  4. write the terminal status itself (agent/src/task_state.py).

Run on its own:  uv run uvicorn agent_runtime:app --port 8765
"""

from __future__ import annotations

import json
import os
import re
import threading
import time
from typing import Any

import store
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.output_parsers import JsonOutputParser
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.prompts import ChatPromptTemplate
from pydantic import BaseModel

REQUIRED_PARAMS = ("task_id", "repo", "task_description", "branch_name")
AGENT_DELAY_S = float(os.environ.get("SIM_AGENT_DELAY", "0.3"))

app = FastAPI(title="abca-sim agent runtime")


class InvocationRequest(BaseModel):
    input: dict[str, Any]


@app.get("/ping")
def ping() -> dict[str, str]:
    return {"status": "Healthy"}


@app.post("/invocations")
def invocations(body: InvocationRequest) -> Any:
    inp = body.input
    missing = [k for k in REQUIRED_PARAMS if not inp.get(k)]
    if missing:
        return JSONResponse(status_code=400, content={"code": "TASK_RECORD_INCOMPLETE", "missing": missing})
    store.record_invocation(inp["task_id"])
    threading.Thread(target=run_task, args=(inp,), daemon=True).start()
    return {"status": "accepted", "task_id": inp["task_id"]}


# ── The coding agent: a LangChain chain ──────────────────────────────────

PROMPT = ChatPromptTemplate.from_messages([
    (
        "system",
        (
            "You are a background coding agent working on a branch of {repo}. Make the "
            "smallest change that completes the task. Reply with ONLY a JSON object: "
            '{{"files": {{"<path>": "<full new file content>"}}, "summary": "<one sentence>"}}'
        ),
    ),
    ("human", "TASK: {task}\n\nFILES ON YOUR BRANCH:\n{file_list}\n\nCONTENTS:\n{contents}"),
])


class SimulatedCoder(BaseChatModel):
    """Offline, deterministic stand-in for the model.

    Writes one file per task and reports which files it found on its branch,
    which is how the harness shows that a dependent task saw its
    predecessor's code.
    """

    @property
    def _llm_type(self) -> str:
        return "simulated-coder"

    def _generate(self, messages: list[BaseMessage], stop: Any = None, run_manager: Any = None, **kw: Any) -> ChatResult:
        text = str(messages[-1].content)
        task = re.search(r"^TASK: (.*)$", text, re.MULTILINE).group(1).strip()
        listing = text.split("FILES ON YOUR BRANCH:", 1)[1].split("CONTENTS:", 1)[0]
        seen = re.findall(r"^- (\S+)$", listing, re.MULTILINE)
        slug = re.sub(r"[^a-z0-9]+", "-", task.lower()).strip("-")[:40]
        reply = {
            "files": {f"changes/{slug}.md": f"# {task}\n"},
            "summary": f"done; branch had {len(seen)} file(s): {', '.join(seen)}",
        }
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content=json.dumps(reply)))])


def make_llm() -> BaseChatModel:
    """SIM_LLM='<provider>:<model>' (e.g. anthropic:claude-haiku-5-5) uses a real
    model through langchain's init_chat_model; unset, the offline coder."""
    spec = os.environ.get("SIM_LLM")
    if not spec:
        return SimulatedCoder()
    from langchain.chat_models import init_chat_model

    return init_chat_model(spec)


_chain = None


def coding_chain():
    global _chain
    if _chain is None:
        _chain = PROMPT | make_llm() | JsonOutputParser()
    return _chain


# ── Pipeline ─────────────────────────────────────────────────────────────


def setup_branch(inp: dict[str, Any]) -> dict[str, str]:
    """Cut the task branch from its base and merge predecessor branches in."""
    task_id, repo = inp["task_id"], inp["repo"]
    base = inp.get("base_branch") or "main"
    main = store.git_read(repo, "main") or {}
    files = store.git_read(repo, base)
    if files is None:  # e.g. the predecessor's branch was deleted after its PR merged
        store.emit(task_id, "agent_setup_note", f"base '{base}' not found; branched off main instead")
        files = dict(main)
    merges = inp.get("merge_branches") or []
    conflicts = []
    for pred in merges:
        for path, theirs in (store.git_read(repo, pred) or {}).items():
            mine = files.get(path)
            if mine is None or mine == main.get(path):
                files[path] = theirs
            elif theirs not in (mine, main.get(path)):
                conflicts.append(path)  # a real agent would resolve these
    store.git_write(repo, inp["branch_name"], files)
    merged = [store.label_branch(m) for m in merges]
    detail = f"from {store.label_branch(base)}" + (f" + merged {merged}" if merged else "")
    store.emit(task_id, "agent_branch_ready", detail + (f" CONFLICTS {conflicts}" if conflicts else ""))
    return files


def run_task(inp: dict[str, Any]) -> None:
    task_id, repo, desc = inp["task_id"], inp["repo"], inp["task_description"]
    try:
        files = setup_branch(inp)
        store.update_task(task_id, agent_heartbeat_at=store.now())
        time.sleep(AGENT_DELAY_S)  # the "work"
        if "[fail]" in desc:
            raise RuntimeError("simulated agent crash")

        result = coding_chain().invoke({
            "repo": repo,
            "task": desc,
            "file_list": "\n".join(f"- {p}" for p in sorted(files)) or "(none)",
            "contents": "\n\n".join(f"--- {p}\n{c}" for p, c in sorted(files.items())),
        })
        files.update(result.get("files") or {})
        store.git_write(repo, inp["branch_name"], files)
        store.emit(task_id, "agent_summary", str(result.get("summary", ""))[:120])

        build_passed = "[fail-build]" not in desc
        pr_base = inp.get("base_branch") or "main"
        pr_url = f"https://github.com/{repo}/pull/sim-{task_id}"
        written = store.transition(
            task_id, ("HYDRATING", "RUNNING"), "COMPLETED",
            build_passed=int(build_passed), pr_url=pr_url, pr_base=pr_base, pr_state="open",
        )
        if written:
            store.emit(task_id, "agent_pr_opened", f"base={store.label_branch(pr_base)} build={'passed' if build_passed else 'FAILED'}")
        else:
            store.emit(task_id, "agent_result_discarded", "task is no longer running (cancelled?)")
    except Exception as exc:  # the agent writes its own FAILED, as task_state.py does
        if store.transition(task_id, ("HYDRATING", "RUNNING"), "FAILED", error_message=str(exc)):
            store.emit(task_id, "agent_failed", str(exc))
