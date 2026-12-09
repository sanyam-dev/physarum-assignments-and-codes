"""Scenario harness for the E1 dependency simulation.

Submits tasks through create_task_core (as the bgagent CLI -> POST /tasks
would), lets the orchestrator drive them against the FastAPI agent runtime,
and asserts the outcome of each scenario.

    uv run harness.py                 # every scenario
    uv run harness.py chain race      # some of them
"""

from __future__ import annotations

import hashlib
import hmac
import json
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
import connectors
import control_plane as cp
import dependency_graph
import fake_hosts
import secret_store
import store
import task_planner

REPO = "acme/shop"
OTHER_REPO = "acme/other"
INFER_REPO = "acme/inventory"
GL_REPO = "acme/shop"  # same path as REPO, but on GitLab: a different repo
TOKENS = {"github": "ghs_sim_7f3a9c1e5b2d4a6f", "gitlab": "glpat-sim-4e8b2a6d9c1f3e5a"}
WEBHOOK_SECRETS = {"github": "whsec_gh_sim_91ab27cd", "gitlab": "whsec_gl_sim_73cd18ef"}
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
           repo: str = REPO, key: str | None = None, expect: int = 201) -> cp.Response:
    """``depends_on=None`` leaves the field out, so the rules infer it from the plan."""
    body: dict[str, Any] = {"title": title, "repo": repo, "task_description": desc}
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
    """Submit without depends_on: the orchestrator plans it and the rules decide."""
    return submit(title, desc, None, repo=INFER_REPO, **kw).body["task_id"]


def planned(*task_ids: str, timeout: float = 10) -> None:
    """Wait until the orchestrator has planned each task."""
    deadline = time.monotonic() + timeout
    while any(status(t) == "PLANNING" for t in task_ids):
        if time.monotonic() > deadline:
            raise AssertionError(f"still planning: {[store.label(t) for t in task_ids]}")
        time.sleep(0.02)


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
    return set(fake_hosts.raw_read(connectors.source_of(t), t["repo"], t["branch_name"]) or {})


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
    print(f"\n  {'task':<12} {'status':<10} {'waits on':<20} {'starts from':<34} {'invocations':<12} note")
    green = {1: "ok", 0: "FAILED"}
    for tid in task_ids:
        t = store.must_get_task(tid)
        deps = ", ".join(store.label(d) for d in t["depends_on"]) or "-"
        base = store.label_branch(t["base_branch"]) if t["base_branch"] else "-"
        merges = " + " + ", ".join(store.label_branch(b) for b in t["merge_branches"]) if t["merge_branches"] else ""
        note = t["error_message"] or (
            f"build {green[t['build_passed']]}, tests {green[t['tests_passed']]}" if t["pr_url"] else ""
        )
        print(f"  {store.label(tid):<12} {t['status']:<10} {deps:<20} {(base + merges):<34} "
              f"{store.invocation_count(tid):<12} {note}")


# ── Scenarios ────────────────────────────────────────────────────────────


def chain() -> None:
    """A -> B: B waits for A, starts from A's branch, and sees A's code."""
    a = new("A:column", "Add a discount column to the orders table")
    b = new("B:endpoint", "Add GET /orders/{id}/discount using the discount column", a)
    planned(b)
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
    """A dependency that fails, builds red, fails its tests, or is abandoned
    cancels everything downstream of it."""
    a = new("A:crash", "[fail] Add the column")
    b = new("B", "Endpoint on the column", a)
    c = new("C", "Docs for the endpoint", b)  # transitive
    d = new("D:red", "[fail-build] Add an index")
    e = new("E", "Query using the index", d)
    t = new("T:tests", "[fail-tests] Add a refund column")
    u = new("U", "Refund endpoint", t)
    f = new("F", "Add a coupon table")
    g = new("G:abandon", "Coupon API", f)
    h = new("H", "Coupon UI", g)
    assert cp.cancel_task(g)  # abandoned while it waits
    wait(a, b, c, d, e, t, u, f, g, h)
    assert status(a) == "FAILED"
    assert status(b) == status(c) == "CANCELLED"
    assert "A:crash" in store.must_get_task(c)["error_message"], "C names the root cause"
    assert status(d) == "COMPLETED" and store.must_get_task(d)["build_passed"] == 0
    assert status(e) == "CANCELLED"
    assert status(t) == "COMPLETED" and store.must_get_task(t)["tests_passed"] == 0
    assert status(u) == "CANCELLED", "a PR with failing tests is not finished"
    assert status(f) == "COMPLETED" and status(g) == status(h) == "CANCELLED"
    assert all(store.invocation_count(x) == 0 for x in (b, c, e, u, g, h)), "a doomed task must never start"
    summary(a, b, c, d, e, t, u, f, g, h)


def diamond() -> None:
    """A, B -> C, three ways: both pass, one fails, both fail."""
    print("\n  -- both pass: C branches off main and merges both predecessor branches in")
    a = new("A1:column", "Add a discount column")
    b = new("B1:index", "Add an index on orders.total")
    c = new("C1:report", "Discount report that uses the index", a, b)
    ta, tb, tc = wait(a, b, c)
    assert ta["status"] == tb["status"] == tc["status"] == "COMPLETED"
    assert tc["base_branch"] == "main"
    assert tc["merge_branches"] == sorted([ta["branch_name"], tb["branch_name"]])
    assert {own_change(a), own_change(b)} <= files(c), "C must see both changes"
    assert store.invocation_count(c) == 1
    summary(a, b, c)

    print("\n  -- one fails: B passing is not enough, C is cancelled and never starts")
    a = new("A2:crash", "[fail] Add a discount column")
    b = new("B2:index", "Add an index on orders.total")
    c = new("C2:report", "Discount report that uses the index", a, b)
    ta, tb, tc = wait(a, b, c)
    assert ta["status"] == "FAILED" and tb["status"] == "COMPLETED"
    assert tc["status"] == "CANCELLED" and "A2:crash" in tc["error_message"], tc["error_message"]
    assert store.invocation_count(c) == 0, "C must never start"
    summary(a, b, c)

    print("\n  -- both fail: C is cancelled exactly once and never starts")
    a = new("A3:red", "[fail-build] Add a discount column")
    b = new("B3:tests", "[fail-tests] Add an index on orders.total")
    c = new("C3:report", "Discount report that uses the index", a, b)
    ta, tb, tc = wait(a, b, c)
    assert ta["status"] == tb["status"] == "COMPLETED"
    assert ta["build_passed"] == 0 and tb["build_passed"] == 1 and tb["tests_passed"] == 0
    assert tc["status"] == "CANCELLED" and store.invocation_count(c) == 0
    cancels = [e for e in store.events(c) if e["event_type"] == "dependency_failed"]
    assert len(cancels) == 1, f"cancelled {len(cancels)} times"
    summary(a, b, c)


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
        settle()  # B is planned and BLOCKED; A's orchestrator has finalized, without reconciling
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
        ("not a list", "t_x", {}, 400, "VALIDATION_ERROR"),
    ]
    for name, deps, extra, code, err in cases:
        body = {"repo": REPO, "task_description": "B", "depends_on": deps, **extra}
        resp = cp.create_task_core(body, "alice")
        assert (resp.status_code, resp.body["code"]) == (code, err), f"{name}: {resp}"
        print(f"  depends on {name:<20} -> {code} {err}")
    settle()
    print("  (a cycle would need a dependency on a task that does not exist yet -> DEPENDENCY_NOT_FOUND)")
    try:
        dependency_graph.Graph({"P": ["Q"], "Q": ["P"]}).topological_order()
        raise AssertionError("the topological sort must refuse a cycle")
    except dependency_graph.CycleError as exc:
        print(f"  a hand-made cycle in the graph -> CycleError: {exc}")
    dependency_graph.load("alice", REPO).topological_order()  # the real graph sorts


def inferred() -> None:
    """No depends_on given: the orchestrator plans the task, then fixed rules
    match the plan against older in-flight tasks' plans."""
    a = new("A:column", "Add a discount column to the orders table", repo=INFER_REPO)
    x = new("X:coupon", "Add a coupon table", repo=INFER_REPO)
    p = new("P:rules", "Create pricing/rules.py with the discount rules", repo=INFER_REPO)
    b = guess("B:endpoint", "Add GET /orders/{id}/discount using the discount column")
    q = guess("Q:checkout", "Call pricing/rules.py from the checkout")
    c = guess("C:badge", "Add a build status badge to the README")
    planned(b, q, c)
    tb, tq, tc = (store.must_get_task(t) for t in (b, q, c))
    assert tb["depends_on"] == [a] and tb["depends_on_source"] == "inferred", "B uses the column A adds"
    assert tq["depends_on"] == [p], "Q edits the file P creates"
    assert tc["depends_on"] == [], "README.md is on main, so it is not specific to any task"
    ta, tp, tb, tq, *_ = wait(a, p, b, q, x, c)
    assert tb["status"] == tq["status"] == "COMPLETED"
    assert any(e["event_type"] == "dependencies_met" for e in store.events(b)), "B waited for A"
    assert tb["base_branch"] == ta["branch_name"] and own_change(a) in files(b)
    assert tq["base_branch"] == tp["branch_name"]

    # Redundant edges are dropped: D needs B's endpoint and A's column, but B
    # already waits on A, so D depends on B only and stacks on B's branch.
    d = guess("D:docs", "Document GET /orders/{id}/discount and the discount column")
    planned(d)
    assert store.must_get_task(d)["depends_on"] == [b], store.must_get_task(d)["dependency_reason"]
    (td,) = wait(d)
    assert td["base_branch"] == tb["branch_name"] and {own_change(a), own_change(b)} <= files(d)

    # A broken planner fails the task closed: it never reaches the coding agent.
    def broken(_: Any) -> Any:
        raise TimeoutError("planner model timed out")

    try:
        task_planner._chain = RunnableLambda(broken)
        e = guess("E", "Add discount to the orders export")
        (te,) = wait(e)
    finally:
        task_planner._chain = None
    assert te["status"] == "FAILED" and store.invocation_count(e) == 0
    print(f"  planner down -> {te['status']}: {te['error_message']}")
    summary(a, x, p, b, q, c, d, e)


# ── E2: code hosts ───────────────────────────────────────────────────────


def _gitlab_hook(iid: int, title: str, user: str, *, added: tuple[str, ...] = ("agent",),
                 before: tuple[str, ...] = (), token: str | None = None) -> tuple[dict[str, str], bytes]:
    now = [*before, *added]
    payload = {
        "object_kind": "issue",
        "user": {"username": user},
        "project": {"path_with_namespace": GL_REPO},
        "object_attributes": {"iid": iid, "title": title, "description": "", "action": "update"},
        "labels": [{"title": t} for t in now],
        "changes": {"labels": {"previous": [{"title": t} for t in before], "current": [{"title": t} for t in now]}},
    }
    headers = {"X-Gitlab-Event": "Issue Hook", "X-Gitlab-Token": token or WEBHOOK_SECRETS["gitlab"]}
    return headers, json.dumps(payload).encode()


def _github_hook(number: int, title: str, user: str, *, label: str = "agent",
                 secret: str | None = None) -> tuple[dict[str, str], bytes]:
    payload = {
        "action": "labeled", "label": {"name": label},
        "issue": {"number": number, "title": title, "body": ""},
        "repository": {"full_name": REPO}, "sender": {"login": user},
    }
    raw = json.dumps(payload).encode()
    sig = hmac.new((secret or WEBHOOK_SECRETS["github"]).encode(), raw, hashlib.sha256).hexdigest()
    return {"X-GitHub-Event": "issues", "X-Hub-Signature-256": f"sha256={sig}"}, raw


def deliver(source: str, hook: tuple[dict[str, str], bytes], expect: int, label: str | None = None) -> cp.Response:
    resp = cp.handle_webhook(source, *hook)
    assert resp.status_code == expect, f"{source} webhook: expected {expect}, got {resp}"
    if label:
        store.LABELS[resp.body["task_id"]] = label
    return resp


def _record_prompts() -> list[str]:
    """Wrap the planner and coder chains so every model input is kept."""
    seen: list[str] = []
    for module, build in ((agent_runtime, agent_runtime.coding_chain), (task_planner, task_planner.planner_chain)):
        real = build()
        module._chain = RunnableLambda(lambda x, real=real: (seen.append(json.dumps(x)), real.invoke(x))[1])  # pyright: ignore[reportAttributeAccessIssue]
    return seen


def _assert_no_secrets(prompts: list[str]) -> None:
    values = [*TOKENS.values(), *WEBHOOK_SECRETS.values()]
    with store._db() as c:  # everything the platform stores; the hosts' own tables are not ours
        dump = "\n".join(line for line in c.iterdump() if not line.startswith('INSERT INTO "host_'))
    for where, text in {"the task DB": dump, "the model prompts": "\n".join(prompts)}.items():
        assert not [v for v in values if v in text], f"a secret leaked into {where}"
    assert connectors.get("gitlab").token_ref in dump, "payloads carry the reference"
    quoted = f"push failed: https://oauth2:{TOKENS['gitlab']}@gitlab.com/{GL_REPO}.git"
    assert TOKENS["gitlab"] not in secret_store.redact(quoted), "redact is the backstop"
    print(f"  no secret in {len(dump)} bytes of task DB or {len(prompts)} model prompts; "
          f"payloads only name {connectors.get('gitlab').token_ref!r}")


def hosts() -> None:
    """E2: a GitLab issue labelled "agent" by a maintainer comes back as a merge
    request; GitHub and old records go through the same connector interface."""
    prompts = _record_prompts()
    try:
        # Intake: a verified webhook in which a maintainer adds the label makes a task.
        hook = _gitlab_hook(12, "Add a discount column to the orders table", "maria")
        col = deliver("gitlab", hook, 201, "GL#12").body["task_id"]
        assert deliver("gitlab", hook, 200).body["task_id"] == col, "a redelivery returns the same task"
        t = store.must_get_task(col)
        assert (t["source"], t["source_ref"], t["user_id"]) == ("gitlab", f"{GL_REPO}#12", "gitlab:maria")
        refused = [
            ("wrong webhook token", "gitlab", _gitlab_hook(20, "x", "maria", token="nope"), 401),
            ("bad signature", "github", _github_hook(21, "x", "gary", secret="nope"), 401),
            ("unknown host", "bitbucket", ({}, b"{}"), 404),
            ("not a maintainer", "gitlab", _gitlab_hook(22, "x", "dev"), 202),
            ("another label", "gitlab", _gitlab_hook(23, "x", "maria", added=("bug",)), 202),
            ("agent label already on", "gitlab", _gitlab_hook(24, "x", "maria", before=("agent",), added=("bug",)), 202),
        ]
        for name, source, bad_hook, code in refused:
            r = deliver(source, bad_hook, code)
            print(f"  {name:<24} -> {code} {r.body.get('code') or r.body.get('ignored')}")

        # E1 still applies: #13 uses the column #12 adds, so it waits and stacks on #12.
        api = deliver("gitlab", _gitlab_hook(13, "Add GET /orders/{id}/discount using the discount column", "maria"),
                      201, "GL#13").body["task_id"]
        # A GitHub issue, through the same interface.
        gh = deliver("github", _github_hook(7, "Add a build status badge to the README", "gary"), 201, "GH#7").body["task_id"]
        # A task submitted with no source: an old-style record, so a GitHub task.
        old = new("old-record", "Add a notes column")
        wait(col, api, gh, old)
        settle()  # the PR/MR is published in the orchestrator's finalize
    finally:
        agent_runtime._chain = task_planner._chain = None
    tcol, tapi, tgh, told = (store.must_get_task(t) for t in (col, api, gh, old))
    assert all(t["status"] == "COMPLETED" for t in (tcol, tapi, tgh, told))
    assert tapi["depends_on"] == [col] and tapi["base_branch"] == tcol["branch_name"]

    # Publish: each host gets its own shape.
    assert tcol["pr_url"] == f"https://gitlab.com/{GL_REPO}/-/merge_requests/{tcol['pr_number']}"
    assert tapi["pr_base"] == tcol["branch_name"], "a stacked MR targets its predecessor's branch"
    assert tgh["pr_url"] == f"https://github.com/{REPO}/pull/{tgh['pr_number']}"
    assert told["source"] is None and told["pr_url"].startswith(f"https://github.com/{REPO}/pull/")
    mr = fake_hosts.raw_change("gitlab", GL_REPO, tcol["pr_number"])
    assert mr["state"] == "opened" and "Closes #12" in mr["body"]
    assert fake_hosts.comments("gitlab", GL_REPO, 12) == [f"Opened merge request !{tcol['pr_number']}: {tcol['pr_url']}"]
    assert fake_hosts.comments("github", REPO, 7) == [f"Opened pull request #{tgh['pr_number']}: {tgh['pr_url']}"]
    print(f"  GitLab -> {tcol['pr_url']}\n  GitHub -> {tgh['pr_url']}\n  old record -> {told['pr_url']}")

    # Merge check: a reviewer merges the MR on GitLab and closes the PR on GitHub.
    assert own_change(col) not in store.get_context("gitlab", GL_REPO)  # pyright: ignore[reportOperatorIssue]
    fake_hosts.merge("gitlab", GL_REPO, tcol["pr_number"])
    fake_hosts.close("github", REPO, tgh["pr_number"])
    assert cp.sweep_change_outcomes() == 2
    assert store.must_get_task(col)["pr_state"] == "merged" and store.must_get_task(gh)["pr_state"] == "closed"
    assert own_change(col) in store.get_context("gitlab", GL_REPO), "the merge refreshed GitLab's context"  # pyright: ignore[reportOperatorIssue]
    assert cp.sweep_change_outcomes() == 0, "a final state is recorded once"

    # The scheduled refresh catches a change that reached main without a task.
    main = fake_hosts.raw_read("github", REPO, "main") or {}
    fake_hosts.raw_write("github", REPO, "main", {**main, "HOTFIX.md": "pushed by hand\n"})
    assert cp.refresh_contexts() >= 2
    assert "HOTFIX.md" in store.get_context("github", REPO)
    assert "HOTFIX.md" not in store.get_context("gitlab", GL_REPO), "same path, different host"

    _assert_no_secrets(prompts)
    summary(col, api, gh, old)


SCENARIOS = {
    "chain": chain,
    "failure": failure,
    "diamond": diamond,
    "race": race,
    "invalid": invalid,
    "inferred": inferred,
    "hosts": hosts,
}


def main(names: list[str]) -> int:
    store.init_db(reset=True)
    fake_hosts.init()
    secret_store.init(reset=True)
    for host in fake_hosts.HOSTS:  # the host issues a token; the platform keeps it in the secret store
        fake_hosts.issue_token(host, TOKENS[host])
        secret_store.put(connectors.get(host).token_ref, TOKENS[host])
        secret_store.put(connectors.get(host).webhook_secret_ref, WEBHOOK_SECRETS[host])
    for repo in (REPO, OTHER_REPO, INFER_REPO):
        fake_hosts.raw_write("github", repo, "main", SEED_FILES)
    fake_hosts.raw_write("gitlab", GL_REPO, "main", SEED_FILES)
    fake_hosts.add_member("github", REPO, "gary", "maintain")
    fake_hosts.add_member("gitlab", GL_REPO, "maria", "maintainer")
    fake_hosts.add_member("gitlab", GL_REPO, "dev", "developer")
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
