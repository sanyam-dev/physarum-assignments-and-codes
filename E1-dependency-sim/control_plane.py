"""Simulated ABCA control plane, with task dependencies (E1).

  create_task_core     ~ cdk/src/handlers/shared/create-task-core.ts, plus ``depends_on``
  orchestrate_task     ~ cdk/src/handlers/orchestrate-task.ts
  try_release /        ~ the orchestration reconciler and the stranded sweep
  reconcile_dependents   (orchestration-release.ts, orchestration-reconcile.ts),
  sweep_blocked          generalised from Linear/Jira sub-issues to any task
  select_base_branch   ~ cdk/src/handlers/shared/orchestration-base-branch.ts

Lambda async invokes become threads; DynamoDB conditional writes become
``store.transition``.
"""

from __future__ import annotations

import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

import httpx

import dependency_planner
import store

AGENT_URL = os.environ.get("AGENT_URL", "http://127.0.0.1:8765")
POLL_S = float(os.environ.get("SIM_POLL", "0.1"))
TASK_TIMEOUT_S = float(os.environ.get("SIM_TASK_TIMEOUT", "60"))
MAX_DEPENDENCIES = 10
START_WHEN = ("completed", "merged")

# Harness switch: False simulates the TaskTable stream event for a finished task
# being lost, so the harness can fire the reconcilers itself (the race demo).
AUTO_RECONCILE = True

# Every orchestrator "Lambda invocation" started, so the harness can wait for them.
ORCHESTRATIONS: list[threading.Thread] = []


@dataclass(frozen=True)
class Response:
    status_code: int
    body: dict[str, Any]


def _error(status: int, code: str, message: str) -> Response:
    return Response(status, {"code": code, "message": message})


# ── create-task ──────────────────────────────────────────────────────────


def create_task_core(body: dict[str, Any], user_id: str, idempotency_key: str | None = None) -> Response:
    # 1. Validation
    repo = body.get("repo")
    desc = (body.get("task_description") or "").strip()
    if not repo or not desc:
        return _error(400, "VALIDATION_ERROR", "repo and task_description are required.")
    # depends_on omitted -> the planner infers it; [] -> explicitly none.
    explicit = body.get("depends_on")
    depends_on = list(dict.fromkeys(explicit or []))  # de-dup, keep order
    start_when = body.get("start_when", "completed")
    if start_when not in START_WHEN:
        return _error(400, "VALIDATION_ERROR", f"start_when must be one of {START_WHEN}.")
    if len(depends_on) > MAX_DEPENDENCIES:
        return _error(400, "VALIDATION_ERROR", f"At most {MAX_DEPENDENCIES} dependencies.")

    # 2. Idempotency, before any other work: a replay returns the original task
    #    (and does not run the planner again).
    if idempotency_key:
        existing = store.get_task_by_idempotency_key(idempotency_key)
        if existing:
            return _replay(existing, user_id)

    # 2b. (new) Infer depends_on with the small planner model. Fail closed: a
    #     task that silently started without its predecessor would open a
    #     broken PR, so an unavailable planner rejects the submit instead.
    source, reason = "explicit", None
    if explicit is None:
        try:
            inference = dependency_planner.infer(user_id, repo, desc, MAX_DEPENDENCIES)
        except Exception as exc:  # noqa: BLE001 -- any planner failure is a 503
            return _error(
                503, "DEPENDENCY_INFERENCE_UNAVAILABLE",
                f"Could not infer dependencies ({exc}). Retry, or pass depends_on ([] for none).",
            )
        depends_on, source, reason = inference.depends_on, "inferred", inference.reason

    # 2c. (new) Dependency admission, for explicit and inferred lists alike.
    if err := _validate_dependencies(depends_on, user_id, repo, start_when):
        return err

    # 3. Guardrail screening, budgets and attachments are not simulated.

    # 4-5. Build the record. A task with dependencies is BLOCKED: pre-active
    #      like QUEUED, so it holds no concurrency slot while it waits.
    task_id = f"t_{uuid.uuid4().hex[:8]}"
    ts = store.now()
    slug = re.sub(r"[^a-z0-9]+", "-", desc.lower()).strip("-")[:30]
    record = {
        "task_id": task_id,
        "user_id": user_id,
        "repo": repo,
        "title": body.get("title"),
        "status": "BLOCKED" if depends_on else "SUBMITTED",
        "task_description": desc,
        "branch_name": f"bgagent/{task_id}/{slug}",
        "base_branch": None if depends_on else "main",
        "depends_on": depends_on,
        "start_when": start_when,
        "depends_on_source": source,
        "dependency_reason": reason,
        "idempotency_key": idempotency_key,
        "created_at": ts,
        "updated_at": ts,
    }
    store.LABELS[task_id] = body.get("title") or task_id

    # 6. Write the record and its edges together.
    try:
        store.insert_task(record)
    except sqlite3.IntegrityError:
        # A concurrent create with the same idempotency key won the insert.
        existing = store.get_task_by_idempotency_key(idempotency_key) if idempotency_key else None
        if existing is None:
            raise
        return _replay(existing, user_id)

    # 7. task_created event
    store.emit(task_id, "task_created", f"depends_on={[store.label(d) for d in depends_on]}" if depends_on else "")
    if source == "inferred":
        store.emit(task_id, "dependencies_inferred", f"{[store.label(d) for d in depends_on]}: {reason}")

    # 8. Start it. A dependent is checked once more AFTER its write: a
    #    predecessor that finished between step 2c and step 6 ran its
    #    reconcile pass before this row existed, and would never come back.
    if depends_on:
        try_release(task_id)
    else:
        invoke_orchestrator(task_id)

    # 9. Return the created task
    return Response(201, store.must_get_task(task_id))


def _replay(existing: dict[str, Any], user_id: str) -> Response:
    if existing["user_id"] != user_id:
        return _error(409, "DUPLICATE_TASK", "A task with this idempotency key already exists.")
    return Response(200, existing)


def _validate_dependencies(depends_on: list[str], user_id: str, repo: str, start_when: str) -> Response | None:
    """Fail-closed admission of ``depends_on``.

    No cycle check is needed: ``depends_on`` is fixed at creation and may only
    name tasks that already exist, so every edge points at an older task and
    no loop can form. Allowing edits later would need the Kahn check of
    orchestration-dag.ts on every edit.
    """
    for dep_id in depends_on:
        dep = store.get_task(dep_id)
        # Another user's task answers exactly like a missing one, so ids can't be probed.
        if dep is None or dep["user_id"] != user_id:
            return _error(400, "DEPENDENCY_NOT_FOUND", f"Task {dep_id} does not exist.")
        if dep["repo"] != repo:
            return _error(
                400, "DEPENDENCY_REPO_MISMATCH",
                f"Task {dep_id} is on {dep['repo']}; a dependent starts from its branch, so it must be the same repo.",
            )
        state, reason = _dep_outcome(dep, start_when)
        if state == "failed":
            return _error(409, "DEPENDENCY_FAILED", f"Task {dep_id} can never satisfy this dependency: {reason}.")
    return None


# ── Dependency gating ────────────────────────────────────────────────────


def _dep_outcome(dep: dict[str, Any], start_when: str) -> tuple[str, str]:
    """('ok' | 'waiting' | 'failed', reason) for one predecessor."""
    status = dep["status"]
    if status in ("FAILED", "CANCELLED", "TIMED_OUT"):
        return "failed", status.lower() + (f" ({dep['error_message']})" if dep["error_message"] else "")
    if status != "COMPLETED":
        return "waiting", status
    if dep["build_passed"] == 0:  # PR opened on a red build: don't build on broken code
        return "failed", "completed with a failed build"
    if start_when == "completed":
        return "ok", "completed"
    if dep["pr_state"] == "merged":
        return "ok", "merged"
    if dep["pr_state"] == "closed":
        return "failed", "PR closed without merging"
    return "waiting", "PR not merged yet"


def select_base_branch(deps: list[dict[str, Any]], start_when: str) -> tuple[str, list[str], str]:
    """(base_branch, merge_branches, shape). Port of orchestration-base-branch.ts,
    plus the 'merged' gate, where the predecessors are already in main."""
    if start_when == "merged":
        return "main", [], "after-merge"
    branches = sorted({d["branch_name"] for d in deps if d["branch_name"]})
    if not branches:
        return "main", [], "root"
    if len(branches) == 1:
        return branches[0], [], "stacked"
    return "main", branches, "diamond"


def try_release(task_id: str) -> bool:
    """Start a BLOCKED task whose dependencies are all met, or cancel it if one
    never can be. Safe to call any number of times, from anywhere: the
    BLOCKED -> SUBMITTED write is conditional, so exactly one caller wins and
    only the winner invokes the orchestrator (claim first, then start: the
    flip-then-create order of orchestration-release.ts)."""
    task = store.get_task(task_id)
    if task is None or task["status"] != "BLOCKED":
        return False
    deps = [store.must_get_task(d) for d in task["depends_on"]]
    outcomes = [(dep, *_dep_outcome(dep, task["start_when"])) for dep in deps]

    failed = [(dep, reason) for dep, state, reason in outcomes if state == "failed"]
    if failed:
        dep, reason = failed[0]
        msg = f"dependency {store.label(dep['task_id'])} {reason}"
        if store.transition(task_id, ("BLOCKED",), "CANCELLED", error_message=msg):
            store.emit(task_id, "dependency_failed", msg)
            reconcile_dependents(task_id)  # cascade: its dependents can never start either
        return False
    if any(state == "waiting" for _, state, _ in outcomes):
        return False

    base, merges, shape = select_base_branch(deps, task["start_when"])
    if not store.transition(task_id, ("BLOCKED",), "SUBMITTED", base_branch=base, merge_branches=merges):
        return False  # a concurrent reconciler already released it
    merged = [store.label_branch(m) for m in merges]
    store.emit(task_id, "dependencies_met", f"{shape}: base={store.label_branch(base)}" + (f" merge={merged}" if merged else ""))
    invoke_orchestrator(task_id)
    return True


def reconcile_dependents(task_id: str) -> None:
    """Re-check every task waiting on ``task_id`` (the TaskTable-stream reconciler)."""
    for dependent in store.dependents_of(task_id):
        try_release(dependent)


def sweep_blocked() -> int:
    """Re-check every BLOCKED task (the scheduled stranded sweep): catches lost
    stream events. Returns how many it released."""
    return sum(try_release(t) for t in store.task_ids_in_status("BLOCKED"))


# ── Orchestrator ─────────────────────────────────────────────────────────


def invoke_orchestrator(task_id: str) -> None:
    """Fire-and-forget, like the Lambda ``InvocationType: 'Event'`` invoke."""
    thread = threading.Thread(target=orchestrate_task, args=(task_id,), daemon=True)
    ORCHESTRATIONS.append(thread)
    thread.start()


def orchestrate_task(task_id: str) -> None:
    # 1. load-task
    task = store.get_task(task_id)
    if task is None or task["status"] != "SUBMITTED":
        return
    # 2. admission-control and 2b. pre-flight are not simulated.

    # 3. hydrate-context. The conditional claim means a duplicate orchestrator
    #    invoke for the same task exits here.
    if not store.transition(task_id, ("SUBMITTED",), "HYDRATING"):
        return
    payload = {"input": {
        "task_id": task_id,
        "repo": task["repo"],
        "task_description": task["task_description"],
        "branch_name": task["branch_name"],
        "base_branch": task["base_branch"],
        "merge_branches": task["merge_branches"],
    }}

    # 4. start-session
    try:
        httpx.post(f"{AGENT_URL}/invocations", json=payload, timeout=10).raise_for_status()
    except httpx.HTTPError as exc:
        if store.transition(task_id, ("HYDRATING",), "FAILED", error_message=f"session start failed: {exc}"):
            store.emit(task_id, "session_never_started", str(exc))
        _finalize(task_id)
        return
    store.transition(task_id, ("HYDRATING",), "RUNNING")
    store.emit(task_id, "session_started", f"base={store.label_branch(task['base_branch'])}")

    # 5. await-agent-completion: the agent writes the terminal status itself.
    deadline = time.monotonic() + TASK_TIMEOUT_S
    while store.must_get_task(task_id)["status"] not in store.TERMINAL:
        if time.monotonic() > deadline:
            if store.transition(task_id, ("HYDRATING", "RUNNING"), "TIMED_OUT", error_message="agent timed out"):
                store.emit(task_id, "task_timed_out")
            break
        time.sleep(POLL_S)

    # 6. finalize
    _finalize(task_id)


def _finalize(task_id: str) -> None:
    task = store.must_get_task(task_id)
    store.emit(task_id, f"task_{task['status'].lower()}", task["error_message"] or "")
    if AUTO_RECONCILE:
        reconcile_dependents(task_id)


# ── Other inputs that can unblock or doom a dependent ────────────────────


def cancel_task(task_id: str) -> bool:
    ok = store.transition(
        task_id, ("BLOCKED", "SUBMITTED", "HYDRATING", "RUNNING"), "CANCELLED", error_message="cancelled by user"
    )
    if ok:
        store.emit(task_id, "task_cancelled", "by user")
        reconcile_dependents(task_id)
    return ok


def merge_pr(task_id: str) -> None:
    """The GitHub "PR merged" webhook: fold the branch into main."""
    task = store.must_get_task(task_id)
    assert task["status"] == "COMPLETED" and task["pr_state"] == "open", "nothing to merge"
    main = store.git_read(task["repo"], "main") or {}
    main.update(store.git_read(task["repo"], task["branch_name"]) or {})
    store.git_write(task["repo"], "main", main)
    store.update_task(task_id, pr_state="merged")
    store.emit(task_id, "pr_merged", f"{store.label_branch(task['branch_name'])} -> main")
    reconcile_dependents(task_id)


def close_pr(task_id: str) -> None:
    """The GitHub "PR closed without merge" webhook."""
    store.update_task(task_id, pr_state="closed")
    store.emit(task_id, "pr_closed", "without merging")
    reconcile_dependents(task_id)
