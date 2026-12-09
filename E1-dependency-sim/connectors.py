"""One interface for every code host (GitHub, GitLab, ...).

The control plane and the agent only see this interface. Everything specific
to a host lives in its connector:

  intake       verify_webhook, parse_issue_event -> IssueEvent,
               is_maintainer, get_task -> the body create_task_core takes
  repo access  get_repo_access -> RepoAccess (clone URL + a secret *reference*),
               fetch_main (for the context refresh)
  publish      publish: the agent's result -> a pull request (GitHub) or merge
               request (GitLab), plus a comment on the issue
               report: a task that did not complete -> a comment on the issue
  merge check  get_status -> 'open' | 'merged' | 'closed'

A third host is one more subclass (the abstract methods and a few class
attributes) and one line in CONNECTORS.

Old task records have no ``source``: they are GitHub tasks (``source_of``).
"""

from __future__ import annotations

import hashlib
import hmac
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, ClassVar

import fake_hosts
import secret_store

AGENT_LABEL = "agent"
DEFAULT_SOURCE = "github"  # what a record without ``source`` is


@dataclass(frozen=True)
class IssueEvent:
    """A webhook, once its host's shape is gone: someone added the agent label."""

    source: str
    repo: str
    issue: int
    title: str
    body: str
    sender: str


@dataclass(frozen=True)
class RepoAccess:
    """How the agent reaches the repo. ``secret_ref`` names the token; the
    token itself is only read inside the git layer, right before a call."""

    source: str
    repo: str
    clone_url: str
    secret_ref: str


@dataclass(frozen=True)
class Published:
    url: str
    number: int
    target: str


class Connector(ABC):
    source: ClassVar[str]
    web_url: ClassVar[str]
    token_ref: ClassVar[str]           # secret_store reference for the API/git token
    webhook_secret_ref: ClassVar[str]  # secret_store reference for the webhook secret
    maintainer_roles: ClassVar[frozenset[str]]
    change_noun: ClassVar[str]         # "pull request" | "merge request"

    # ── intake ──

    @abstractmethod
    def verify_webhook(self, headers: dict[str, str], raw: bytes) -> bool:
        """``headers`` have lower-case names."""

    @abstractmethod
    def parse_issue_event(self, headers: dict[str, str], payload: dict[str, Any]) -> IssueEvent | None:
        """None unless the agent label was just added to an issue."""

    def is_maintainer(self, repo: str, user: str) -> bool:
        return fake_hosts.member_role(self.source, self._token(), repo, user) in self.maintainer_roles

    def get_task(self, event: IssueEvent) -> dict[str, Any]:
        """The issue, in the shape create_task_core takes."""
        return {
            "repo": event.repo,
            "title": event.title,
            "task_description": f"{event.title}\n\n{event.body}".strip(),
            "source": self.source,
            "source_ref": f"{event.repo}#{event.issue}",
        }

    # ── repo access ──

    def get_repo_access(self, repo: str) -> RepoAccess:
        return RepoAccess(self.source, repo, f"{self.web_url}/{repo}.git", self.token_ref)

    def fetch_main(self, repo: str) -> dict[str, str]:
        return fake_hosts.read_branch(self.source, self._token(), repo, "main") or {}

    # ── publish ──

    def publish(self, task: dict[str, Any]) -> Published:
        green = bool(task["build_passed"]) and bool(task["tests_passed"])
        target = task["base_branch"] or "main"
        lines = [task["result_summary"] or task["task_description"].splitlines()[0], ""]
        lines.append(f"Build: {'passed' if task['build_passed'] else 'failed'}. "
                     f"Tests: {'passed' if task['tests_passed'] else 'failed'}.")
        if target != "main":
            lines.append(f"Stacked on `{target}`: merge that one first.")
        if issue := _issue_number(task):
            lines.append(f"Closes #{issue}")
        number = fake_hosts.open_change(
            self.source, self._token(), task["repo"], task["branch_name"], target,
            self.change_title(task["title"] or task["task_description"].splitlines()[0], draft=not green),
            "\n".join(lines), draft=not green,
        )
        url = self.change_url(task["repo"], number)
        if issue:
            fake_hosts.comment(self.source, self._token(), task["repo"], issue,
                               f"Opened {self.change_noun} {self.change_ref(number)}: {url}")
        return Published(url, number, target)

    def report(self, task: dict[str, Any]) -> None:
        if issue := _issue_number(task):
            fake_hosts.comment(self.source, self._token(), task["repo"], issue,
                               f"The agent did not finish this ({task['status'].lower()}): {task['error_message']}")

    @abstractmethod
    def change_url(self, repo: str, number: int) -> str: ...

    @abstractmethod
    def change_ref(self, number: int) -> str: ...

    def change_title(self, title: str, draft: bool) -> str:
        return title

    # ── merge check ──

    @abstractmethod
    def get_status(self, task: dict[str, Any]) -> str:
        """'open' | 'merged' | 'closed', from the host's own shape."""

    # ── credentials ──

    def _token(self) -> str:
        token = secret_store.get(self.token_ref)
        if not token:
            raise PermissionError(f"no credentials at {self.token_ref}")
        return token

    def _webhook_secret(self) -> bytes:
        return (secret_store.get(self.webhook_secret_ref) or "").encode()


class GitHubConnector(Connector):
    source = "github"
    web_url = "https://github.com"
    token_ref = "github/token"
    webhook_secret_ref = "github/webhook-secret"
    maintainer_roles = frozenset({"admin", "maintain"})
    change_noun = "pull request"

    def verify_webhook(self, headers: dict[str, str], raw: bytes) -> bool:
        secret = self._webhook_secret()
        expected = "sha256=" + hmac.new(secret, raw, hashlib.sha256).hexdigest()
        return bool(secret) and hmac.compare_digest(expected, headers.get("x-hub-signature-256", ""))

    def parse_issue_event(self, headers: dict[str, str], payload: dict[str, Any]) -> IssueEvent | None:
        if headers.get("x-github-event") != "issues" or payload.get("action") != "labeled":
            return None
        if (payload.get("label") or {}).get("name") != AGENT_LABEL:
            return None
        issue = payload["issue"]
        return IssueEvent(self.source, payload["repository"]["full_name"], int(issue["number"]),
                          issue["title"], issue.get("body") or "", payload["sender"]["login"])

    def change_url(self, repo: str, number: int) -> str:
        return f"{self.web_url}/{repo}/pull/{number}"

    def change_ref(self, number: int) -> str:
        return f"#{number}"

    def get_status(self, task: dict[str, Any]) -> str:
        pr = fake_hosts.get_change(self.source, self._token(), task["repo"], task["pr_number"])
        if pr is None:
            raise LookupError(f"pull request #{task['pr_number']} not found")
        return "merged" if pr["merged"] else ("open" if pr["state"] == "open" else "closed")


class GitLabConnector(Connector):
    source = "gitlab"
    web_url = "https://gitlab.com"
    token_ref = "gitlab/token"
    webhook_secret_ref = "gitlab/webhook-token"
    maintainer_roles = frozenset({"owner", "maintainer"})
    change_noun = "merge request"

    def verify_webhook(self, headers: dict[str, str], raw: bytes) -> bool:
        secret = self._webhook_secret()
        return bool(secret) and hmac.compare_digest(secret, headers.get("x-gitlab-token", "").encode())

    def parse_issue_event(self, headers: dict[str, str], payload: dict[str, Any]) -> IssueEvent | None:
        if headers.get("x-gitlab-event") != "Issue Hook" or payload.get("object_kind") != "issue":
            return None
        change = (payload.get("changes") or {}).get("labels") or {}
        before = {lbl["title"] for lbl in change.get("previous") or []}
        after = {lbl["title"] for lbl in change.get("current") or []}
        if AGENT_LABEL not in after - before:
            return None
        issue = payload["object_attributes"]
        return IssueEvent(self.source, payload["project"]["path_with_namespace"], int(issue["iid"]),
                          issue["title"], issue.get("description") or "", payload["user"]["username"])

    def change_url(self, repo: str, number: int) -> str:
        return f"{self.web_url}/{repo}/-/merge_requests/{number}"

    def change_ref(self, number: int) -> str:
        return f"!{number}"

    def change_title(self, title: str, draft: bool) -> str:
        return f"Draft: {title}" if draft else title

    def get_status(self, task: dict[str, Any]) -> str:
        mr = fake_hosts.get_change(self.source, self._token(), task["repo"], task["pr_number"])
        if mr is None:
            raise LookupError(f"merge request !{task['pr_number']} not found")
        return {"opened": "open", "merged": "merged", "closed": "closed"}[mr["state"]]


CONNECTORS: dict[str, Connector] = {c.source: c for c in (GitHubConnector(), GitLabConnector())}


def get(source: str) -> Connector:
    return CONNECTORS[source]


def source_of(task: dict[str, Any]) -> str:
    """A record written before ``source`` existed is a GitHub task."""
    return task.get("source") or DEFAULT_SOURCE


def for_task(task: dict[str, Any]) -> Connector:
    return get(source_of(task))


def _issue_number(task: dict[str, Any]) -> int | None:
    ref = task.get("source_ref")
    return int(ref.rsplit("#", 1)[1]) if ref else None
