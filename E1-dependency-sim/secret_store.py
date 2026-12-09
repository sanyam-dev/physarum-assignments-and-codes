"""Secrets Manager stand-in: host tokens and webhook secrets.

It is its own SQLite file, apart from the task DB, so nothing that reads tasks,
events, plans or the dependency graph can read a secret. Callers hold a
reference (``gitlab/token``) and resolve it at the last moment, inside the
code that talks to the host: the webhook check, the connector's API calls,
and the agent's git layer. A value is never written to a task record, an
event, a plan, or a model prompt. ``redact`` is the backstop for error text
that might quote one.
"""

from __future__ import annotations

import os
import sqlite3

DB_PATH = os.environ.get(
    "SIM_SECRETS_DB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "secrets.db")
)
MIN_REDACT_LEN = 8  # don't scrub short strings that would match ordinary text


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None)
    conn.execute("CREATE TABLE IF NOT EXISTS secrets (ref TEXT PRIMARY KEY, value TEXT NOT NULL)")
    return conn


def init(reset: bool = False) -> None:
    if reset:
        try:
            os.remove(DB_PATH)
        except FileNotFoundError:
            pass
    _db().close()


def put(ref: str, value: str) -> None:
    with _db() as c:
        c.execute("INSERT INTO secrets VALUES (?, ?) ON CONFLICT (ref) DO UPDATE SET value=excluded.value", (ref, value))


def get(ref: str) -> str | None:
    with _db() as c:
        row = c.execute("SELECT value FROM secrets WHERE ref=?", (ref,)).fetchone()
        return row[0] if row else None


def redact(text: str) -> str:
    if not text:
        return text
    with _db() as c:
        values = [r[0] for r in c.execute("SELECT value FROM secrets")]
    for value in values:
        if len(value) >= MIN_REDACT_LEN:
            text = text.replace(value, "***")
    return text
