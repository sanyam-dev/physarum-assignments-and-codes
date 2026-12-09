"""Scenario harness for the E1 dependency simulation.

Submits tasks through create_task_core (as the bgagent CLI -> POST /tasks
would), lets the orchestrator drive them against the FastAPI agent runtime,
and asserts the outcome of each scenario.

    uv run harness.py                 # every scenario
    uv run harness.py chain race      # some of them
"""

from __future__ import annotations

import os
import socket
import sys
import threading
import time
from typing import Any

import httpx
import uvicorn
from langchain_core.runnables import RunnableLambda

import agent_runtime
import control_plane as cp
import dependency_planner
import store

REPO = "acme/shop"
OTHER_REPO = "acme/other"
INFER_REPO = "acme/inventory"
SEED_FILES = {
    "README.md": "# shop\n",
    "db/schema.sql": "CREATE TABLE orders (id INT PRIMARY KEY, total NUMERIC);\n",
}


# ── Plumbing ─────────────────────────────────────────────────────────────


def start_agent_runtime() -> None:
    """Use AGENT_URL if set, else serve agent_runtime.app on a free local port."""
    if not os.environ.get("AGENT_URL"):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        cp.AGENT_URL = f"http://127.0.0.1:{port}"
        config = uvicorn.Config(agent_runtime.app, host="127.0.0.1", port=port, log_level="warning")
        threading.Thread(target=uvicorn.Server(config).run, daemon=True).start()
    for _ in range(100):
        try:
            if httpx.get(f"{cp.AGENT_URL}/ping").status_code == 200:
                return
        except httpx.HTTPError:
            time.sleep(0.05)
    raise RuntimeError(f"agent runtime not reachable at {cp.AGENT_URL}")


def submit(title: str, desc: str, depends_on: tuple[str, ...] | None = (), *, user: str = "alice",
           repo: str = REPO, start_when: str = "completed", key: str | None = None,
           expect: int = 201) -> cp.Response:
    """``depends_on=None`` leaves the field out, so the planner infers it."""
    body: dict[str, Any] = {"title": title, "repo": repo, "task_description": desc, "start_when": start_when}
    if depends_on is not None:
        body["depends_on"] = list(depends_on)
    resp = cp.create_task_core(body, user, key)
    assert resp.status_code == expect, f"{title}: expected {expect}, got {resp}"
    return resp


def new(title: str, desc: str, *deps: str, **kw: Any) -> str:
    return submit(title, desc, deps, **kw).body["task_id"]


def settle(timeout: float = 30) -> None:
    """Wait for every orchestrator run to finish (its finalize + reconcile)."""
    for thread in list(cp.ORCHESTRATIONS):
        thread.join(timeout)


def guess(title: str, desc: str, **kw: Any) -> str:
    """Submit without depends_on: the planner model decides."""
    return submit(title, desc, None, repo=INFER_REPO, **kw).body["task_id"]


def wait(*task_ids: str, timeout: float = 30) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout
    while True:
        tasks = [store.must_get_task(t) for t in task_ids]
        if all(t["status"] in store.TERMINAL for t in tasks):
            return tasks
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out: {[(store.label(t['task_id']), t['status']) for t in tasks]}")
        time.sleep(0.05)


def status(task_id: str) -> str:
    return store.must_get_task(task_id)["status"]


def files(task_id: str) -> set[str]:
    t = store.must_get_task(task_id)
    return set(store.git_read(t["repo"], t["branch_name"]) or {})


def own_change(task_id: str) -> str:
    """The file the offline coder wrote for this task."""
    return next(f for f in files(task_id) if f.startswith("changes/") and f not in _inherited(task_id))


def _inherited(task_id: str) -> set[str]:
    t = store.must_get_task(task_id)
    out: set[str] = set()
    for dep in t["depends_on"]:
        out |= files(dep)
    return out


def summary(*task_ids: str) -> None:
    settle()
    print(f"\n  {'task':<12} {'status':<10} {'starts from':<34} {'invocations':<12} note")
    for tid in task_ids:
        t = store.must_get_task(tid)
        base = store.label_branch(t["base_branch"]) if t["base_branch"] else "-"
        merges = " + " + ", ".join(store.label_branch(b) for b in t["merge_branches"]) if t["merge_branches"] else ""
        note = t["error_message"] or (f"build {'ok' if t['build_passed'] else 'FAILED'}" if t["pr_url"] else "")
        print(f"  {store.label(tid):<12} {t['status']:<10} {(base + merges):<34} "
              f"{store.invocation_count(tid):<12} {note}")


# ── Scenarios ────────────────────────────────────────────────────────────


def chain() -> None:
    """A -> B: B waits for A, starts from A's branch, and sees A's code."""
    a = new("A:column", "Add a discount column to the orders table")
    b = new("B:endpoint", "Add GET /orders/{id}/discount using the discount column", a)
    assert status(b) == "BLOCKED"
    ta, tb = wait(a, b)
    assert ta["status"] == tb["status"] == "COMPLETED"
    assert tb["base_branch"] == ta["branch_name"], "B must stack on A's branch"
    assert own_change(a) in files(b), "B must see A's change"
    # A dependent created after its predecessor finished starts at once.
    c = new("C:docs", "Document the discount endpoint", b)
    (tc,) = wait(c)
    assert tc["status"] == "COMPLETED" and tc["base_branch"] == tb["branch_name"]
    assert {own_change(a), own_change(b)} <= files(c)
    summary(a, b, c)


def failure() -> None:
    """A dependency that fails, builds red, or is abandoned dooms its dependents."""
    a = new("A:crash", "[fail] Add the column")
    b = new("B", "Endpoint on the column", a)
    c = new("C", "Docs for the endpoint", b)  # transitive
    d = new("D:red", "[fail-build] Add an index")
    e = new("E", "Query using the index", d)
    f = new("F", "Add a coupon table")
    g = new("G:abandon", "Coupon API", f)
    h = new("H", "Coupon UI", g)
    assert cp.cancel_task(g)  # abandoned while it waits
    wait(a, b, c, d, e, f, g, h)
    assert status(a) == "FAILED"
    assert status(b) == status(c) == "CANCELLED"
    assert status(d) == "COMPLETED" and store.must_get_task(d)["build_passed"] == 0
    assert status(e) == "CANCELLED"
    assert status(f) == "COMPLETED" and status(g) == status(h) == "CANCELLED"
    assert all(store.invocation_count(t) == 0 for t in (b, c, e, g, h)), "a doomed task must never start"
    summary(a, b, c, d, e, f, g, h)


def diamond() -> None:
    """A, B -> C: C branches off main and merges both predecessor branches in."""
    a = new("A:column", "Add a discount column")
    b = new("B:index", "Add an index on orders.total")
    c = new("C:report", "Discount report that uses the index", a, b)
    ta, tb, tc = wait(a, b, c)
    assert tc["status"] == "COMPLETED"
    assert tc["base_branch"] == "main"
    assert tc["merge_branches"] == sorted([ta["branch_name"], tb["branch_name"]])
    assert {own_change(a), own_change(b)} <= files(c)
    summary(a, b, c)


def merged_gate() -> None:
    """start_when='merged': B waits for A's PR to merge, then starts from main."""
    a = new("A:column", "Add a discount column")
    b = new("B:endpoint", "Endpoint on the discount column", a, start_when="merged")
    wait(a)
    time.sleep(cp.POLL_S * 5)
    assert status(b) == "BLOCKED", "completed is not enough under the merged gate"
    cp.merge_pr(a)
    (tb,) = wait(b)
    assert tb["status"] == "COMPLETED" and tb["base_branch"] == "main"
    assert own_change(a) in files(b), "main now holds A's change"
    # A PR closed without merging dooms its dependents.
    c = new("C:column", "Add a notes column")
    d = new("D", "Endpoint on the notes column", c, start_when="merged")
    wait(c)
    cp.close_pr(c)
    wait(d)
    assert status(d) == "CANCELLED" and store.invocation_count(d) == 0
    summary(a, b, c, d)


def race() -> None:
    """Many reconcilers see A finish at the same moment: B still starts once."""
    r1 = submit("A:column", "Add a discount column", key="race-A")
    r2 = submit("A:column", "Add a discount column", key="race-A", expect=200)
    assert r1.body["task_id"] == r2.body["task_id"], "an idempotent replay returns the same task"
    a = r1.body["task_id"]

    cp.AUTO_RECONCILE = False  # A's own reconcile event is "lost"; we fire them ourselves
    try:
        b = new("B:endpoint", "Endpoint on the discount column", a)
        wait(a)
        settle()  # A's orchestrator has finalized, without reconciling
        assert status(b) == "BLOCKED"
        contenders = [lambda: cp.reconcile_dependents(a)] * 8 + [cp.sweep_blocked] * 2
        gate = threading.Barrier(len(contenders))

        def run(fn: Any) -> None:
            gate.wait()
            fn()

        threads = [threading.Thread(target=run, args=(fn,)) for fn in contenders]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # A duplicate orchestrator invoke must not start a second session either.
        cp.orchestrate_task(b)
    finally:
        cp.AUTO_RECONCILE = True
    wait(b)
    releases = [e for e in store.events(b) if e["event_type"] == "dependencies_met"]
    assert len(releases) == 1, f"released {len(releases)} times"
    assert store.invocation_count(b) == 1, f"invoked {store.invocation_count(b)} times"
    print(f"\n  {len(contenders)} concurrent reconcilers -> 1 release, 1 agent invocation")
    summary(a, b)


def invalid() -> None:
    """Bad dependencies are refused at create time, before anything is written."""
    x = new("X:crash", "[fail] Add a column")
    bob = new("bob's", "Bob's task", user="bob")
    other = new("other-repo", "Task on another repo", repo=OTHER_REPO)
    wait(x, bob, other)
    cases = [
        ("unknown id", ["t_nope"], {}, 400, "DEPENDENCY_NOT_FOUND"),
        ("another user's task", [bob], {}, 400, "DEPENDENCY_NOT_FOUND"),
        ("another repo", [other], {}, 400, "DEPENDENCY_REPO_MISMATCH"),
        ("a failed task", [x], {}, 409, "DEPENDENCY_FAILED"),
        ("too many", [f"t_{i}" for i in range(11)], {}, 400, "VALIDATION_ERROR"),
        ("bad start_when", [x], {"start_when": "tests-green"}, 400, "VALIDATION_ERROR"),
    ]
    for name, deps, extra, code, err in cases:
        body = {"repo": REPO, "task_description": "B", "depends_on": deps, **extra}
        resp = cp.create_task_core(body, "alice")
        assert (resp.status_code, resp.body["code"]) == (code, err), f"{name}: {resp}"
        print(f"  depends on {name:<20} -> {code} {err}")
    settle()
    print("  (a cycle would need a dependency on a task that does not exist yet -> DEPENDENCY_NOT_FOUND)")


def inferred() -> None:
    """No depends_on given: the planner model infers it before any agent runs."""
    a = new("A:column", "Add a discount column to the orders table", repo=INFER_REPO)
    x = new("X:coupon", "Add a coupon table", repo=INFER_REPO)
    b = guess("B:endpoint", "Add GET /orders/{id}/discount using the discount column")
    c = guess("C:badge", "Add a build status badge to the README")
    tb, tc = store.must_get_task(b), store.must_get_task(c)
    assert tb["depends_on"] == [a] and tb["depends_on_source"] == "inferred", tb["depends_on"]
    assert tb["status"] == "BLOCKED", "B must wait for A before its agent is called"
    assert tc["depends_on"] == [], "an unrelated task gets no dependencies"
    ta, tb, _, _ = wait(a, b, x, c)
    assert tb["status"] == "COMPLETED" and tb["base_branch"] == ta["branch_name"]
    assert own_change(a) in files(b)

    try:
        # The model's answer is not trusted: ids it made up are dropped.
        dependency_planner._chain = RunnableLambda(lambda _: {"depends_on": ["t_madeup", a], "reason": "test"})
        d = guess("D", "Anything at all")
        assert store.must_get_task(d)["depends_on"] == [a]

        # A broken planner rejects the submit (fail closed) instead of starting it bare...
        def broken(_: Any) -> Any:
            raise TimeoutError("planner model timed out")

        dependency_planner._chain = RunnableLambda(broken)
        r = submit("E", "Add discount to the orders export", None, repo=INFER_REPO, expect=503)
        print(f"  planner down -> {r.status_code} {r.body['code']}")
        # ...unless the caller states the dependencies, which skips the planner.
        f = new("F", "Add discount to the orders export", a, repo=INFER_REPO)
    finally:
        dependency_planner._chain = None
    wait(d, f)
    summary(a, x, b, c, d, f)


SCENARIOS = {
    "chain": chain,
    "failure": failure,
    "diamond": diamond,
    "merged": merged_gate,
    "race": race,
    "invalid": invalid,
    "inferred": inferred,
}


def main(names: list[str]) -> int:
    store.init_db(reset=True)
    store.git_write(REPO, "main", SEED_FILES)
    store.git_write(OTHER_REPO, "main", SEED_FILES)
    store.git_write(INFER_REPO, "main", SEED_FILES)
    start_agent_runtime()
    coder = os.environ.get("SIM_LLM", "offline coder")
    planner = os.environ.get("SIM_PLANNER_LLM", "offline planner")
    print(f"agent runtime: {cp.AGENT_URL}   coder: {coder}   planner: {planner}")
    failed = []
    for name in names or list(SCENARIOS):
        fn = SCENARIOS[name]
        print(f"\n=== {name}: {fn.__doc__}")
        try:
            fn()
            print(f"  PASS {name}")
        except AssertionError as exc:
            failed.append(name)
            print(f"  FAIL {name}: {exc}")
    print(f"\n{len(names or SCENARIOS) - len(failed)} passed, {len(failed)} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
