"""Shared state for the simulation.

Stands in for what both halves of ABCA share: the DynamoDB TaskTable and
TaskEventsTable, an S3 bucket (for the dependency graph) and the repo-context
cache. It is one SQLite file, so the agent runtime can run in the harness
process or as its own uvicorn process. The fake code hosts live in
fake_hosts.py and the secrets in secret_store.py.
"""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import secret_store

DB_PATH = os.environ.get(
    "SIM_DB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "sim.db")
)

TERMINAL = ("COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT")
DOOMED = ("FAILED", "CANCELLED", "TIMED_OUT")

# task_id -> display name, for log lines only (filled by create_task_core).
LABELS: dict[str, str] = {}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
  task_id          TEXT PRIMARY KEY,
  user_id          TEXT NOT NULL,
  repo             TEXT NOT NULL,
  source           TEXT,                              -- 'github' | 'gitlab' | ...; NULL (old records) = github
  source_ref       TEXT,                              -- the issue that asked for it: '<repo>#<n>'
  title            TEXT,
  status           TEXT NOT NULL,
  task_description TEXT NOT NULL,
  branch_name      TEXT NOT NULL,
  base_branch      TEXT,
  merge_branches   TEXT NOT NULL DEFAULT '[]',
  plan             TEXT,                              -- the orchestrator's plan (JSON)
  depends_on       TEXT NOT NULL DEFAULT '[]',        -- set once, never changed after planning
  depends_on_source TEXT,                             -- 'explicit' | 'inferred'
  dependency_reason TEXT,                             -- which plan keys matched, for audit
  idempotency_key  TEXT UNIQUE,
  build_passed     INTEGER,
  tests_passed     INTEGER,
  result_summary   TEXT,                              -- the agent's one-liner, for the PR/MR
  pr_url           TEXT,                              -- the change on the host: a PR or an MR
  pr_number        INTEGER,
  pr_base          TEXT,
  pr_state         TEXT,                              -- open | merged | closed
  error_message    TEXT,
  agent_heartbeat_at TEXT,
  created_at       TEXT NOT NULL,
  updated_at       TEXT NOT NULL
);
-- Fake S3: one row per object. etag makes conditional puts possible
-- (If-Match / If-None-Match). Holds the dependency graphs.
CREATE TABLE IF NOT EXISTS objects (
  key TEXT PRIMARY KEY, body TEXT NOT NULL, etag INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS task_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT NOT NULL, event_type TEXT NOT NULL, detail TEXT, at TEXT NOT NULL
);
-- What the platform knows of each repo's main: the planner and the rules read
-- this, not the host. Refreshed on merge and by the scheduled refresh.
CREATE TABLE IF NOT EXISTS repo_context (
  source TEXT NOT NULL, repo TEXT NOT NULL, files TEXT NOT NULL, refreshed_at TEXT NOT NULL,
  PRIMARY KEY (source, repo)
);
-- Every /invocations call the agent runtime accepted (to prove "started once").
CREATE TABLE IF NOT EXISTS invocations (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, payload TEXT, at TEXT NOT NULL
);
"""

# Columns added after the first version. An old DB gets them as NULL, which
# every reader handles (a NULL source is a GitHub task).
_ADDED_COLUMNS = {
    "tasks": {
        "plan": "TEXT", "tests_passed": "INTEGER", "source": "TEXT", "source_ref": "TEXT",
        "result_summary": "TEXT", "pr_number": "INTEGER",
    },
    "invocations": {"payload": "TEXT"},
}

_JSON_COLS = ("depends_on", "merge_branches", "plan")


@contextmanager
def _db() -> Generator[sqlite3.Connection]:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def init_db(reset: bool = False) -> None:
    if reset:
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(DB_PATH + suffix)
            except FileNotFoundError:
                pass
    with _db() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.executescript(_SCHEMA)
        for table, columns in _ADDED_COLUMNS.items():
            have = {r["name"] for r in c.execute(f"PRAGMA table_info({table})")}
            for col, sql_type in columns.items():
                if col not in have:
                    c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {sql_type}")


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _encode(fields: dict[str, Any]) -> list[Any]:
    out = []
    for k, v in fields.items():
        if k in _JSON_COLS:
            v = json.dumps(v)
        elif k == "error_message" and v:
            v = secret_store.redact(v)
        out.append(v)
    return out


def _decode(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    d = dict(row)
    for k in _JSON_COLS:
        d[k] = json.loads(d[k]) if d.get(k) else (None if k == "plan" else [])
    return d


# ── TaskTable ────────────────────────────────────────────────────────────


def get_task(task_id: str) -> dict[str, Any] | None:
    with _db() as c:
        return _decode(c.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone())


def must_get_task(task_id: str) -> dict[str, Any]:
    task = get_task(task_id)
    if task is None:
        raise KeyError(task_id)
    return task


def get_task_by_idempotency_key(key: str) -> dict[str, Any] | None:
    with _db() as c:
        row = c.execute("SELECT * FROM tasks WHERE idempotency_key=?", (key,)).fetchone()
        return _decode(row)


def get_tasks(task_ids: list[str]) -> dict[str, dict[str, Any]]:
    if not task_ids:
        return {}
    marks = ", ".join("?" * len(task_ids))
    with _db() as c:
        rows = c.execute(f"SELECT * FROM tasks WHERE task_id IN ({marks})", task_ids).fetchall()
        return {r["task_id"]: _decode(r) for r in rows}  # type: ignore[misc]


def insert_task(record: dict[str, Any]) -> None:
    cols = ", ".join(record)
    marks = ", ".join("?" * len(record))
    with _db() as c:
        c.execute(f"INSERT INTO tasks ({cols}) VALUES ({marks})", _encode(record))


def transition(task_id: str, from_statuses: tuple[str, ...], to_status: str, **fields: Any) -> bool:
    """Conditional status write: the sim's DynamoDB ConditionExpression.

    Returns True only for the one caller whose ``status IN from_statuses``
    still held at write time; every racing caller gets False.
    """
    sets = {"status": to_status, "updated_at": now(), **fields}
    assignments = ", ".join(f"{k}=?" for k in sets)
    marks = ", ".join("?" * len(from_statuses))
    with _db() as c:
        cur = c.execute(
            f"UPDATE tasks SET {assignments} WHERE task_id=? AND status IN ({marks})",
            [*_encode(sets), task_id, *from_statuses],
        )
        return cur.rowcount == 1


def update_task(task_id: str, **fields: Any) -> None:
    fields["updated_at"] = now()
    assignments = ", ".join(f"{k}=?" for k in fields)
    with _db() as c:
        c.execute(f"UPDATE tasks SET {assignments} WHERE task_id=?", [*_encode(fields), task_id])


# "Older" is insertion order (rowid). In DynamoDB this would be a sortable
# task id (a ULID), so ties on created_at can't reorder two tasks.


def plan_candidates(source: str, user_id: str, repo: str, task_id: str, limit: int) -> list[dict[str, Any]]:
    """The user's tasks on ``repo`` (on host ``source``) that are older than
    ``task_id``, have a plan, and whose code is not on main yet but could still
    land: not failed or cancelled, not completed on a red build or red tests,
    and no merged or closed PR/MR. Oldest first."""
    with _db() as c:
        rows = c.execute(
            """SELECT * FROM tasks
               WHERE COALESCE(source, 'github')=? AND user_id=? AND repo=? AND plan IS NOT NULL
                 AND rowid < (SELECT rowid FROM tasks WHERE task_id=?)
                 AND status NOT IN ('FAILED', 'CANCELLED', 'TIMED_OUT')
                 AND NOT (status='COMPLETED' AND (COALESCE(build_passed, 1)=0 OR COALESCE(tests_passed, 1)=0))
                 AND COALESCE(pr_state, '') NOT IN ('merged', 'closed')
               ORDER BY rowid DESC LIMIT ?""",
            (source, user_id, repo, task_id, limit),
        ).fetchall()
        return [_decode(r) for r in reversed(rows)]  # type: ignore[misc]


def planning_ahead(source: str, user_id: str, repo: str, task_id: str) -> int:
    """How many of the user's tasks on ``repo`` older than ``task_id`` are still being planned."""
    with _db() as c:
        return c.execute(
            """SELECT COUNT(*) FROM tasks
               WHERE COALESCE(source, 'github')=? AND user_id=? AND repo=? AND status='PLANNING'
                 AND rowid < (SELECT rowid FROM tasks WHERE task_id=?)""",
            (source, user_id, repo, task_id),
        ).fetchone()[0]


def tasks_with_open_changes() -> list[dict[str, Any]]:
    with _db() as c:
        rows = c.execute("SELECT * FROM tasks WHERE status='COMPLETED' AND pr_state='open' ORDER BY rowid")
        return [_decode(r) for r in rows]  # type: ignore[misc]


def set_change_state(task_id: str, state: str) -> bool:
    """open -> merged | closed, once: only the first writer gets True."""
    with _db() as c:
        cur = c.execute(
            "UPDATE tasks SET pr_state=?, updated_at=? WHERE task_id=? AND pr_state='open'", (state, now(), task_id)
        )
        return cur.rowcount == 1


def known_repos() -> list[tuple[str, str]]:
    """Every (source, repo) the platform has a task on."""
    with _db() as c:
        rows = c.execute("SELECT DISTINCT COALESCE(source, 'github') AS source, repo FROM tasks ORDER BY 1, 2")
        return [(r["source"], r["repo"]) for r in rows]


# ── Repo context cache ───────────────────────────────────────────────────


def get_context(source: str, repo: str) -> dict[str, str] | None:
    with _db() as c:
        row = c.execute("SELECT files FROM repo_context WHERE source=? AND repo=?", (source, repo)).fetchone()
        return json.loads(row["files"]) if row else None


def put_context(source: str, repo: str, files: dict[str, str]) -> None:
    with _db() as c:
        c.execute(
            "INSERT INTO repo_context VALUES (?, ?, ?, ?) "
            "ON CONFLICT (source, repo) DO UPDATE SET files=excluded.files, refreshed_at=excluded.refreshed_at",
            (source, repo, json.dumps(files), now()),
        )


def task_ids_in_status(status: str) -> list[str]:
    with _db() as c:
        return [r["task_id"] for r in c.execute("SELECT task_id FROM tasks WHERE status=?", (status,))]


# ── TaskEventsTable ──────────────────────────────────────────────────────


def label(task_id: str) -> str:
    return LABELS.get(task_id, task_id)


def label_branch(branch: str) -> str:
    """'bgagent/<task_id>/<slug>' -> 'br(<label>)'; other branches unchanged."""
    parts = branch.split("/")
    return f"br({label(parts[1])})" if len(parts) > 2 and parts[0] == "bgagent" else branch


def emit(task_id: str, event_type: str, detail: str = "") -> None:
    detail = secret_store.redact(detail)
    with _db() as c:
        c.execute(
            "INSERT INTO task_events (task_id, event_type, detail, at) VALUES (?, ?, ?, ?)",
            (task_id, event_type, detail, now()),
        )
    if not os.environ.get("SIM_QUIET"):
        ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        print(f"  {ts}  {label(task_id):<12} {event_type:<24} {detail}", flush=True)


def events(task_id: str) -> list[dict[str, Any]]:
    with _db() as c:
        rows = c.execute("SELECT * FROM task_events WHERE task_id=? ORDER BY seq", (task_id,))
        return [dict(r) for r in rows]


# ── Agent runtime bookkeeping ────────────────────────────────────────────


def record_invocation(task_id: str, payload: dict[str, Any]) -> None:
    with _db() as c:
        c.execute("INSERT INTO invocations (task_id, payload, at) VALUES (?, ?, ?)", (task_id, json.dumps(payload), now()))


def invocation_count(task_id: str) -> int:
    with _db() as c:
        return c.execute("SELECT COUNT(*) FROM invocations WHERE task_id=?", (task_id,)).fetchone()[0]


# ── Fake S3 ──────────────────────────────────────────────────────────────


def get_object(key: str) -> tuple[str | None, int | None]:
    """(body, etag), or (None, None) if there is no such object."""
    with _db() as c:
        row = c.execute("SELECT body, etag FROM objects WHERE key=?", (key,)).fetchone()
        return (row["body"], row["etag"]) if row else (None, None)


def put_object(key: str, body: str, if_match: int | None) -> bool:
    """Conditional put. ``if_match=None`` creates the object only if it doesn't
    exist (If-None-Match: *); otherwise it replaces it only if its etag is still
    ``if_match`` (If-Match). False means another writer got there first."""
    with _db() as c:
        if if_match is None:
            cur = c.execute("INSERT OR IGNORE INTO objects (key, body, etag) VALUES (?, ?, 1)", (key, body))
        else:
            cur = c.execute("UPDATE objects SET body=?, etag=etag+1 WHERE key=? AND etag=?", (body, key, if_match))
        return cur.rowcount == 1
