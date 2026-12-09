"""Simulated ABCA control plane, with task dependencies (E1).

  create_task_core     ~ cdk/src/handlers/shared/create-task-core.ts, plus ``depends_on``
  orchestrate_task     ~ cdk/src/handlers/orchestrate-task.ts, plus a planning step
                         that fills ``depends_on`` (task_planner + dependency_rules)
  reconcile_dependents ~ the orchestration reconciler and the stranded sweep
  try_release            (orchestration-release.ts, orchestration-reconcile.ts),
  sweep_blocked          generalised from Linear/Jira sub-issues to any task
  select_base_branch   ~ cdk/src/handlers/shared/orchestration-base-branch.ts
  handle_webhook       ~ github-webhook.ts + github-webhook-processor.ts, for any host (E2)
  sweep_change_outcomes ~ sweep-pr-outcomes.ts, for PRs and MRs (E2)
  refresh_contexts     the scheduled fetch of every repo's main (E2)

Everything host-specific goes through connectors.py.

Lambda async invokes become threads, DynamoDB conditional writes become
``store.transition``, and the dependency graph is one object per user and repo
in (fake) S3 (dependency_graph).
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any

import httpx

import connectors
import dependency_graph
import dependency_rules
import store
import task_planner

AGENT_URL = os.environ.get("AGENT_URL", "http://127.0.0.1:8765")
POLL_S = float(os.environ.get("SIM_POLL", "0.1"))
TASK_TIMEOUT_S = float(os.environ.get("SIM_TASK_TIMEOUT", "60"))
PLAN_WAIT_S = float(os.environ.get("SIM_PLAN_WAIT", "30"))
MAX_DEPENDENCIES = 10
MAX_CANDIDATES = 50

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
    # depends_on omitted -> filled in by the orchestrator after planning; [] -> explicitly none.
    explicit = body.get("depends_on")
    if explicit is not None and not isinstance(explicit, list):
        return _error(400, "VALIDATION_ERROR", "depends_on must be a list of task ids.")
    depends_on = list(dict.fromkeys(explicit or []))  # de-dup, keep order
    if len(depends_on) > MAX_DEPENDENCIES:
        return _error(400, "VALIDATION_ERROR", f"At most {MAX_DEPENDENCIES} dependencies.")
    # (E2) Which host the repo is on. Left out, the record keeps NULL: a GitHub
    # task, as every record was before hosts existed. Intake fills it in.
    source = body.get("source")
    if source is not None and source not in connectors.CONNECTORS:
        return _error(400, "VALIDATION_ERROR", f"source must be one of {sorted(connectors.CONNECTORS)}.")

    # 2. Idempotency, before any other work: a replay returns the original task.
    if idempotency_key:
        existing = store.get_task_by_idempotency_key(idempotency_key)
        if existing:
            return _replay(existing, user_id)

    # 2b. (new) An explicit depends_on is checked now, so the caller gets the 400/409.
    if explicit is not None and (err := _validate_dependencies(depends_on, user_id, repo, source)):
        return err

    # 3. Guardrail screening, budgets and attachments are not simulated.

    # 4-5. Build the record. (new) Every task starts PLANNING: the orchestrator
    #      plans it, settles depends_on, and only then blocks or starts it.
    task_id = f"t_{uuid.uuid4().hex[:8]}"
    ts = store.now()
    slug = re.sub(r"[^a-z0-9]+", "-", desc.lower()).strip("-")[:30]
    record = {
        "task_id": task_id,
        "user_id": user_id,
        "repo": repo,
        "source": source,
        "source_ref": body.get("source_ref"),
        "title": body.get("title"),
        "status": "PLANNING",
        "task_description": desc,
        "branch_name": f"bgagent/{task_id}/{slug}",
        "depends_on": depends_on,
        "depends_on_source": "explicit" if explicit is not None else None,
        "idempotency_key": idempotency_key,
        "created_at": ts,
        "updated_at": ts,
    }
    store.LABELS[task_id] = body.get("title") or task_id

    # 6. Write the record.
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

    # 8. Hand it to the orchestrator, which plans it first.
    invoke_orchestrator(task_id)

    # 9. Return the created task
    return Response(201, store.must_get_task(task_id))


def _replay(existing: dict[str, Any], user_id: str) -> Response:
    if existing["user_id"] != user_id:
        return _error(409, "DUPLICATE_TASK", "A task with this idempotency key already exists.")
    return Response(200, existing)


def _validate_dependencies(depends_on: list[str], user_id: str, repo: str, source: str | None) -> Response | None:
    """Fail-closed admission of an explicit ``depends_on``.

    No cycle check is needed here: ``depends_on`` may only name tasks that
    already exist, so every edge points at an older task and no loop can
    form. The graph's topological sort refuses one anyway.
    """
    for dep_id in depends_on:
        dep = store.get_task(dep_id)
        # Another user's task answers exactly like a missing one, so ids can't be probed.
        if dep is None or dep["user_id"] != user_id:
            return _error(400, "DEPENDENCY_NOT_FOUND", f"Task {dep_id} does not exist.")
        if dep["repo"] != repo or connectors.source_of(dep) != (source or connectors.DEFAULT_SOURCE):
            return _error(
                400, "DEPENDENCY_REPO_MISMATCH",
                f"Task {dep_id} is on {connectors.source_of(dep)}:{dep['repo']}; a dependent starts from its "
                "branch, so it must be the same repo on the same host.",
            )
        state, reason = _dep_outcome(dep)
        if state == "failed":
            return _error(409, "DEPENDENCY_FAILED", f"Task {dep_id} can never satisfy this dependency: {reason}.")
    return None


# ── Planning: the orchestrator's first step ──────────────────────────────


def plan_task(task: dict[str, Any]) -> bool:
    """Plan a PLANNING task, settle its ``depends_on``, add it to the graph,
    then move it to BLOCKED or SUBMITTED. True when it is SUBMITTED and this
    orchestrator should go on and run it."""
    task_id, user_id, repo = task["task_id"], task["user_id"], task["repo"]
    source = connectors.source_of(task)
    infer = task["depends_on_source"] != "explicit"
    try:
        if infer:
            _wait_for_older_plans(task)
        candidates = store.plan_candidates(source, user_id, repo, task_id, MAX_CANDIDATES)
        main_files = main_files_of(source, repo)
        plan = task_planner.plan(task["task_description"], repo, main_files, candidates)
        depends_on, reason = task["depends_on"], None
        if infer:
            graph = dependency_graph.load(user_id, repo, source)
            found = dependency_rules.match(plan, candidates, main_files, graph, MAX_DEPENDENCIES)
            depends_on, reason = found.depends_on, found.reason
    except Exception as exc:  # noqa: BLE001 -- fail closed: no plan, no task
        if store.transition(task_id, ("PLANNING",), "FAILED", error_message=f"planning failed: {exc}"):
            store.emit(task_id, "planning_failed", str(exc))
            _finalize(task_id)
        return False

    fields = {
        "plan": plan,
        "depends_on": depends_on,
        "depends_on_source": "inferred" if infer else "explicit",
        "dependency_reason": reason,
    }
    to = "BLOCKED" if depends_on else "SUBMITTED"
    if to == "SUBMITTED":
        fields["base_branch"] = "main"
    if not store.transition(task_id, ("PLANNING",), to, **fields):
        return False  # cancelled while it was being planned
    store.emit(task_id, "task_planned", f"files={plan['files']} provides={plan['provides']} uses={plan['uses']}")
    if infer:
        store.emit(task_id, "dependencies_inferred", f"{[store.label(d) for d in depends_on]}: {reason}")

    try:
        dependency_graph.add_task(user_id, repo, task_id, depends_on, source)
    except Exception as exc:  # noqa: BLE001 -- the record still gates it; the sweep finds it
        store.emit(task_id, "graph_write_failed", str(exc))
    if to == "SUBMITTED":
        return True
    # Checked once more after the graph write: a predecessor that finished
    # while this task was being planned reconciled before it was in the graph.
    try_release(task_id)
    return False


def _wait_for_older_plans(task: dict[str, Any]) -> None:
    """The rules match a task against older tasks' plans, so wait until every
    older task on the repo has one. Dependencies are worked out in submission
    order."""
    deadline = time.monotonic() + PLAN_WAIT_S
    while store.planning_ahead(connectors.source_of(task), task["user_id"], task["repo"], task["task_id"]):
        if time.monotonic() > deadline:
            raise TimeoutError("older tasks on this repo are still being planned")
        time.sleep(POLL_S)


# ── Dependency gating ────────────────────────────────────────────────────


def _dep_outcome(dep: dict[str, Any]) -> tuple[str, str]:
    """('ok' | 'waiting' | 'failed', reason) for one predecessor. Finished
    means COMPLETED with its build and its tests green."""
    status = dep["status"]
    if status in store.DOOMED:
        return "failed", status.lower() + (f" ({dep['error_message']})" if dep["error_message"] else "")
    if status != "COMPLETED":
        return "waiting", status
    if dep["build_passed"] == 0:
        return "failed", "completed with a failed build"
    if dep["tests_passed"] == 0:
        return "failed", "completed with failing tests"
    if dep["pr_state"] == "closed":  # (E2) the reviewer closed it without merging: abandoned
        return "failed", "its PR/MR was closed without merging"
    return "ok", "build and tests passed"


def select_base_branch(deps: list[dict[str, Any]]) -> tuple[str, list[str], str]:
    """(base_branch, merge_branches, shape). Port of orchestration-base-branch.ts."""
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
    outcomes = [(dep, *_dep_outcome(dep)) for dep in deps]

    failed = [(dep, reason) for dep, state, reason in outcomes if state == "failed"]
    if failed:
        dep, reason = failed[0]
        msg = f"dependency {store.label(dep['task_id'])} {reason}"
        if store.transition(task_id, ("BLOCKED",), "CANCELLED", error_message=msg):
            store.emit(task_id, "dependency_failed", msg)
            reconcile_dependents(task_id)  # and everything downstream of it
        return False
    if any(state == "waiting" for _, state, _ in outcomes):
        return False

    base, merges, shape = select_base_branch(deps)
    if not store.transition(task_id, ("BLOCKED",), "SUBMITTED", base_branch=base, merge_branches=merges):
        return False  # a concurrent reconciler already released it
    merged = [store.label_branch(m) for m in merges]
    store.emit(task_id, "dependencies_met", f"{shape}: base={store.label_branch(base)}" + (f" merge={merged}" if merged else ""))
    invoke_orchestrator(task_id)
    return True


def reconcile_dependents(task_id: str) -> None:
    """Runs when ``task_id`` ends (the TaskTable-stream reconciler), using the graph.

    - It failed or was abandoned: cancel everything downstream of it.
    - Its build and tests passed: the topological sort gives the tasks that
      can run now; release each one still BLOCKED.
    """
    task = store.must_get_task(task_id)
    graph = dependency_graph.load(task["user_id"], task["repo"], connectors.source_of(task))
    state, reason = _dep_outcome(task)
    if state == "failed":
        for t in graph.downstream(task_id):
            kind = "dependency" if task_id in graph.deps.get(t, []) else "upstream task"
            msg = f"{kind} {store.label(task_id)} {reason}"
            if store.transition(t, ("BLOCKED",), "CANCELLED", error_message=msg):
                store.emit(t, "dependency_failed", msg)
    elif state == "ok":
        tasks = store.get_tasks(graph.topological_order())
        done = {t for t, rec in tasks.items() if _dep_outcome(rec)[0] == "ok"}
        for t in graph.runnable(done):
            if tasks.get(t, {}).get("status") == "BLOCKED":
                try_release(t)


def sweep_blocked() -> int:
    """Re-check every BLOCKED task (the scheduled stranded sweep): catches lost
    stream events and lost graph writes. Returns how many it released."""
    return sum(try_release(t) for t in store.task_ids_in_status("BLOCKED"))


# ── Orchestrator ─────────────────────────────────────────────────────────


def invoke_orchestrator(task_id: str) -> None:
    """Fire-and-forget, like the Lambda ``InvocationType: 'Event'`` invoke."""
    thread = threading.Thread(target=orchestrate_task, args=(task_id,), daemon=True)
    ORCHESTRATIONS.append(thread)
    thread.start()


def orchestrate_task(task_id: str) -> None:
    # 0. (new) plan, settle depends_on, then block or start the task.
    task = store.get_task(task_id)
    if task is None:
        return
    if task["status"] == "PLANNING":
        if not plan_task(task):
            return
        task = store.must_get_task(task_id)
    # 1. load-task
    if task["status"] != "SUBMITTED":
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
        "plan": task["plan"],
        # (E2) where the repo is and which secret opens it: a reference, never the token.
        "repo_access": vars(connectors.for_task(task).get_repo_access(task["repo"])),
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
    _publish(task)
    if AUTO_RECONCILE:
        reconcile_dependents(task_id)


def _publish(task: dict[str, Any]) -> None:
    """(E2) Hand the agent's result to the task's host, in the host's shape: a
    PR or MR when it completed, a comment on the issue when it didn't."""
    task_id, connector = task["task_id"], connectors.for_task(task)
    try:
        if task["status"] == "COMPLETED":
            pub = connector.publish(task)
            store.update_task(task_id, pr_url=pub.url, pr_number=pub.number, pr_base=pub.target, pr_state="open")
            store.emit(task_id, "change_opened", f"{connector.change_noun} {pub.url} -> {store.label_branch(pub.target)}")
        else:
            connector.report(task)
    except Exception as exc:  # noqa: BLE001 -- the task's own outcome stands
        store.emit(task_id, "publish_failed", str(exc))


# ── (E2) Intake: an issue labelled "agent" on any host ───────────────────


def handle_webhook(source: str, headers: dict[str, str], raw: bytes) -> Response:
    """A host's webhook. Only a verified delivery in which a maintainer added
    the agent label becomes a task. Redeliveries return the same task."""
    connector = connectors.CONNECTORS.get(source)
    if connector is None:
        return _error(404, "UNKNOWN_SOURCE", f"No connector for {source!r}.")
    headers = {k.lower(): v for k, v in headers.items()}
    if not connector.verify_webhook(headers, raw):
        return _error(401, "INVALID_SIGNATURE", "Webhook signature or token did not match.")
    try:
        event = connector.parse_issue_event(headers, json.loads(raw))
    except (ValueError, KeyError, TypeError) as exc:
        return _error(400, "MALFORMED_EVENT", f"Could not read the {source} event: {exc!r}")
    if event is None:
        return Response(202, {"ignored": "not an agent label being added to an issue"})
    try:
        if not connector.is_maintainer(event.repo, event.sender):
            return Response(202, {"ignored": f"{event.sender} is not a maintainer of {event.repo}"})
    except PermissionError as exc:
        return _error(503, "HOST_UNAVAILABLE", str(exc))
    body = connector.get_task(event)
    return create_task_core(body, f"{source}:{event.sender}", idempotency_key=f"{source}:{body['source_ref']}")


# ── (E2) Scheduled jobs ──────────────────────────────────────────────────


def sweep_change_outcomes() -> int:
    """Ask each task's host about its open PR/MR (~ sweep-pr-outcomes.ts).
    A merge refreshes that repo's context; a change closed without merging is
    an abandoned task, so its blocked dependents are cancelled. Returns how
    many changes reached a final state."""
    settled = 0
    for task in store.tasks_with_open_changes():
        try:
            state = connectors.for_task(task).get_status(task)
        except Exception as exc:  # noqa: BLE001 -- try again on the next run
            store.emit(task["task_id"], "change_status_failed", str(exc))
            continue
        if state == "open" or not store.set_change_state(task["task_id"], state):
            continue
        settled += 1
        store.emit(task["task_id"], f"change_{state}", task["pr_url"])
        if state == "merged":
            refresh_context(connectors.source_of(task), task["repo"])
        else:
            reconcile_dependents(task["task_id"])
    return settled


def refresh_context(source: str, repo: str) -> dict[str, str]:
    """Fetch the repo's main from its host into the context cache."""
    files = connectors.get(source).fetch_main(repo)
    store.put_context(source, repo, files)
    return files


def refresh_contexts() -> int:
    """The scheduled (cron) fetch: every repo the platform has tasks on, on
    every host. Catches changes that reached main without a task. Returns how
    many repos it refreshed."""
    done = 0
    for source, repo in store.known_repos():
        try:
            refresh_context(source, repo)
            done += 1
        except Exception:  # noqa: BLE001,S112 -- one broken host must not stop the others
            continue
    return done


def main_files_of(source: str, repo: str) -> list[str]:
    """What the planner and the rules see as main: the context cache, filled on first use."""
    files = store.get_context(source, repo)
    return sorted(files if files is not None else refresh_context(source, repo))


# ── Abandoning a task ────────────────────────────────────────────────────


def cancel_task(task_id: str) -> bool:
    ok = store.transition(
        task_id, ("PLANNING", "BLOCKED", "SUBMITTED", "HYDRATING", "RUNNING"), "CANCELLED",
        error_message="cancelled by user",
    )
    if ok:
        store.emit(task_id, "task_cancelled", "by user")
        reconcile_dependents(task_id)
    return ok
