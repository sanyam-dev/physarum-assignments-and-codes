"""Shared state for the simulation.

Stands in for what both halves of ABCA share: the DynamoDB TaskTable and
TaskEventsTable, plus GitHub (branches and PRs). It is one SQLite file, so the
agent runtime can run in the harness process or as its own uvicorn process.
"""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

DB_PATH = os.environ.get(
    "SIM_DB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "sim.db")
)

TERMINAL = ("COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT")

# task_id -> display name, for log lines only (filled by create_task_core).
LABELS: dict[str, str] = {}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
  task_id          TEXT PRIMARY KEY,
  user_id          TEXT NOT NULL,
  repo             TEXT NOT NULL,
  title            TEXT,
  status           TEXT NOT NULL,
  task_description TEXT NOT NULL,
  branch_name      TEXT NOT NULL,
  base_branch      TEXT,
  merge_branches   TEXT NOT NULL DEFAULT '[]',
  depends_on       TEXT NOT NULL DEFAULT '[]',        -- fixed at creation
  start_when       TEXT NOT NULL DEFAULT 'completed', -- 'completed' | 'merged'
  depends_on_source TEXT,                             -- 'explicit' | 'inferred'
  dependency_reason TEXT,                             -- the planner's reason, for audit
  idempotency_key  TEXT UNIQUE,
  build_passed     INTEGER,
  pr_url           TEXT,
  pr_base          TEXT,
  pr_state         TEXT,                              -- open | merged | closed
  error_message    TEXT,
  agent_heartbeat_at TEXT,
  created_at       TEXT NOT NULL,
  updated_at       TEXT NOT NULL
);
-- Reverse index "who waits on X" (a GSI or an edge table in DynamoDB).
CREATE TABLE IF NOT EXISTS task_deps (
  task_id            TEXT NOT NULL,
  depends_on_task_id TEXT NOT NULL,
  PRIMARY KEY (task_id, depends_on_task_id)
);
CREATE INDEX IF NOT EXISTS task_deps_reverse ON task_deps (depends_on_task_id);
CREATE TABLE IF NOT EXISTS task_events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT NOT NULL, event_type TEXT NOT NULL, detail TEXT, at TEXT NOT NULL
);
-- Fake GitHub: one row per branch, holding the whole tree as {path: content}.
CREATE TABLE IF NOT EXISTS branches (
  repo TEXT NOT NULL, name TEXT NOT NULL, files TEXT NOT NULL,
  PRIMARY KEY (repo, name)
);
-- Every /invocations call the agent runtime accepted (to prove "started once").
CREATE TABLE IF NOT EXISTS invocations (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL, at TEXT NOT NULL
);
"""

_JSON_COLS = ("depends_on", "merge_branches")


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


def now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _encode(fields: dict[str, Any]) -> list[Any]:
    return [json.dumps(v) if k in _JSON_COLS else v for k, v in fields.items()]


def _decode(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    d = dict(row)
    for k in _JSON_COLS:
        d[k] = json.loads(d[k]) if d.get(k) else []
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


def insert_task(record: dict[str, Any]) -> None:
    """Write the task row and its dependency edges in one transaction."""
    cols = ", ".join(record)
    marks = ", ".join("?" * len(record))
    edges = [(record["task_id"], dep) for dep in record.get("depends_on", [])]
    with _db() as c:
        c.execute("BEGIN IMMEDIATE")
        try:
            c.execute(f"INSERT INTO tasks ({cols}) VALUES ({marks})", _encode(record))
            c.executemany("INSERT INTO task_deps VALUES (?, ?)", edges)
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise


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


def dependents_of(task_id: str) -> list[str]:
    with _db() as c:
        rows = c.execute(
            "SELECT task_id FROM task_deps WHERE depends_on_task_id=?", (task_id,)
        ).fetchall()
        return [r["task_id"] for r in rows]


def in_flight_tasks(user_id: str, repo: str, limit: int) -> list[dict[str, Any]]:
    """The user's tasks on ``repo`` whose code is not on main yet but still could
    be: everything not failed or cancelled, minus completed tasks whose PR merged
    (already on main), was closed, or built red. Newest first."""
    with _db() as c:
        rows = c.execute(
            """SELECT task_id, status, task_description FROM tasks
               WHERE user_id=? AND repo=? AND status NOT IN ('FAILED', 'CANCELLED', 'TIMED_OUT')
                 AND NOT (status='COMPLETED' AND (COALESCE(pr_state, '') IN ('merged', 'closed')
                                                  OR COALESCE(build_passed, 1)=0))
               ORDER BY created_at DESC LIMIT ?""",
            (user_id, repo, limit),
        )
        return [dict(r) for r in rows]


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


def record_invocation(task_id: str) -> None:
    with _db() as c:
        c.execute("INSERT INTO invocations (task_id, at) VALUES (?, ?)", (task_id, now()))


def invocation_count(task_id: str) -> int:
    with _db() as c:
        return c.execute("SELECT COUNT(*) FROM invocations WHERE task_id=?", (task_id,)).fetchone()[0]


# ── Fake GitHub ──────────────────────────────────────────────────────────


def git_read(repo: str, branch: str) -> dict[str, str] | None:
    with _db() as c:
        row = c.execute("SELECT files FROM branches WHERE repo=? AND name=?", (repo, branch)).fetchone()
        return json.loads(row["files"]) if row else None


def git_write(repo: str, branch: str, files: dict[str, str]) -> None:
    with _db() as c:
        c.execute(
            "INSERT INTO branches (repo, name, files) VALUES (?, ?, ?) "
            "ON CONFLICT (repo, name) DO UPDATE SET files=excluded.files",
            (repo, branch, json.dumps(files)),
        )
