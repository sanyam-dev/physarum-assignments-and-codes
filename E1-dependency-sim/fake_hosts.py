"""Fake GitHub and GitLab.

Two halves:
  - the host's API, which the platform calls (connectors and the agent's git
    layer). Every call needs a token the host issued.
  - what people do on the host's site (add members, merge or close a change,
    read comments), which the harness calls. No token: they are logged in.

Each host keeps its own native shapes, which the connectors translate:
GitHub pull requests are open/closed with a ``merged`` flag and draft is a
flag; GitLab merge requests are opened/merged/closed and draft is a
"Draft: " title prefix. Roles differ too (maintain vs maintainer).
"""

from __future__ import annotations

import json
from typing import Any

import store

HOSTS = ("github", "gitlab")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS host_branches (
  host TEXT NOT NULL, repo TEXT NOT NULL, name TEXT NOT NULL, files TEXT NOT NULL,
  PRIMARY KEY (host, repo, name)
);
-- Pull requests (GitHub) and merge requests (GitLab), in the host's own shape.
CREATE TABLE IF NOT EXISTS host_changes (
  host TEXT NOT NULL, repo TEXT NOT NULL, number INTEGER NOT NULL,
  source_branch TEXT NOT NULL, target_branch TEXT NOT NULL,
  title TEXT NOT NULL, body TEXT NOT NULL, draft INTEGER NOT NULL,
  state TEXT NOT NULL, merged INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (host, repo, number)
);
CREATE TABLE IF NOT EXISTS host_comments (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, host TEXT NOT NULL, repo TEXT NOT NULL,
  issue INTEGER NOT NULL, body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS host_members (
  host TEXT NOT NULL, repo TEXT NOT NULL, user TEXT NOT NULL, role TEXT NOT NULL,
  PRIMARY KEY (host, repo, user)
);
CREATE TABLE IF NOT EXISTS host_tokens (
  host TEXT NOT NULL, token TEXT NOT NULL, PRIMARY KEY (host, token)
);
"""

_OPEN_STATE = {"github": "open", "gitlab": "opened"}


class Unauthorized(PermissionError):
    pass


def init() -> None:
    with store._db() as c:
        c.executescript(_SCHEMA)


def _auth(host: str, token: str | None) -> None:
    with store._db() as c:
        ok = token and c.execute("SELECT 1 FROM host_tokens WHERE host=? AND token=?", (host, token)).fetchone()
    if not ok:
        raise Unauthorized(f"{host}: 401 Unauthorized")


# ── The host's API (needs a token) ───────────────────────────────────────


def read_branch(host: str, token: str, repo: str, branch: str) -> dict[str, str] | None:
    _auth(host, token)
    return raw_read(host, repo, branch)


def write_branch(host: str, token: str, repo: str, branch: str, files: dict[str, str]) -> None:
    _auth(host, token)
    raw_write(host, repo, branch, files)


def member_role(host: str, token: str, repo: str, user: str) -> str | None:
    _auth(host, token)
    with store._db() as c:
        row = c.execute("SELECT role FROM host_members WHERE host=? AND repo=? AND user=?", (host, repo, user)).fetchone()
        return row["role"] if row else None


def open_change(host: str, token: str, repo: str, source_branch: str, target_branch: str,
                title: str, body: str, draft: bool) -> int:
    _auth(host, token)
    if host == "gitlab":
        draft = title.startswith("Draft:")  # GitLab reads draft from the title
    with store._db() as c:
        c.execute("BEGIN IMMEDIATE")
        number = c.execute(
            "SELECT COALESCE(MAX(number), 0) + 1 FROM host_changes WHERE host=? AND repo=?", (host, repo)
        ).fetchone()[0]
        c.execute(
            "INSERT INTO host_changes (host, repo, number, source_branch, target_branch, title, body, draft, state) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (host, repo, number, source_branch, target_branch, title, body, int(draft), _OPEN_STATE[host]),
        )
        c.execute("COMMIT")
    return number


def get_change(host: str, token: str, repo: str, number: int) -> dict[str, Any] | None:
    _auth(host, token)
    return raw_change(host, repo, number)


def comment(host: str, token: str, repo: str, issue: int, body: str) -> None:
    _auth(host, token)
    with store._db() as c:
        c.execute("INSERT INTO host_comments (host, repo, issue, body) VALUES (?, ?, ?, ?)", (host, repo, issue, body))


# ── People on the host's site, and storage (no token) ────────────────────


def issue_token(host: str, token: str) -> None:
    with store._db() as c:
        c.execute("INSERT OR IGNORE INTO host_tokens VALUES (?, ?)", (host, token))


def add_member(host: str, repo: str, user: str, role: str) -> None:
    with store._db() as c:
        c.execute("INSERT OR REPLACE INTO host_members VALUES (?, ?, ?, ?)", (host, repo, user, role))


def raw_read(host: str, repo: str, branch: str) -> dict[str, str] | None:
    with store._db() as c:
        row = c.execute("SELECT files FROM host_branches WHERE host=? AND repo=? AND name=?", (host, repo, branch)).fetchone()
        return json.loads(row["files"]) if row else None


def raw_write(host: str, repo: str, branch: str, files: dict[str, str]) -> None:
    with store._db() as c:
        c.execute(
            "INSERT INTO host_branches (host, repo, name, files) VALUES (?, ?, ?, ?) "
            "ON CONFLICT (host, repo, name) DO UPDATE SET files=excluded.files",
            (host, repo, branch, json.dumps(files)),
        )


def raw_change(host: str, repo: str, number: int) -> dict[str, Any] | None:
    with store._db() as c:
        row = c.execute("SELECT * FROM host_changes WHERE host=? AND repo=? AND number=?", (host, repo, number)).fetchone()
        return dict(row) if row else None


def merge(host: str, repo: str, number: int) -> None:
    """A reviewer accepts the change: its branch is folded into the target branch."""
    change = raw_change(host, repo, number)
    assert change and not change["merged"] and change["state"] == _OPEN_STATE[host], "nothing to merge"
    target = raw_read(host, repo, change["target_branch"]) or {}
    target.update(raw_read(host, repo, change["source_branch"]) or {})
    raw_write(host, repo, change["target_branch"], target)
    state = "closed" if host == "github" else "merged"  # GitHub: closed + merged flag
    with store._db() as c:
        c.execute("UPDATE host_changes SET state=?, merged=1 WHERE host=? AND repo=? AND number=?", (state, host, repo, number))


def close(host: str, repo: str, number: int) -> None:
    """A reviewer closes the change without merging it."""
    with store._db() as c:
        c.execute("UPDATE host_changes SET state='closed' WHERE host=? AND repo=? AND number=?", (host, repo, number))


def comments(host: str, repo: str, issue: int) -> list[str]:
    with store._db() as c:
        rows = c.execute("SELECT body FROM host_comments WHERE host=? AND repo=? AND issue=? ORDER BY seq", (host, repo, issue))
        return [r["body"] for r in rows]
