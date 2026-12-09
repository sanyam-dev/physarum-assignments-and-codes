"""The task dependency graph, kept in object storage.

One object per host, user and repo (a task may only depend on the same
user's tasks on the same repo, so the graphs never touch):

    dep-graphs/<source>/<user>/<repo>.json  ->  {"<task_id>": ["<task_id it depends on>", ...], ...}

The hashmap holds the forward edges (task -> what it waits for). Everything
else comes from it: a task's dependents, everything downstream of it, and the
topological order (Kahn's algorithm) that says which tasks can run next.

Writes are read-modify-write with a conditional put (S3 If-Match /
If-None-Match), retried on conflict, so concurrent writers never lose an edge.
The task record keeps its own ``depends_on``, and that copy is what gates a
release: a lost graph write only delays a release until the stranded sweep. It
can never start a task early.
"""

from __future__ import annotations

import json
import random
import time
from collections import deque
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field

import store

PUT_ATTEMPTS = 20


class CycleError(ValueError):
    pass


def object_key(user_id: str, repo: str, source: str) -> str:
    return f"dep-graphs/{source}/{user_id}/{repo}.json"


@dataclass
class Graph:
    deps: dict[str, list[str]] = field(default_factory=dict)  # task_id -> its dependencies

    def dependents(self, task_id: str) -> list[str]:
        return self._children().get(task_id, [])

    def downstream(self, task_id: str) -> list[str]:
        """Every task that waits on ``task_id``, directly or through others (BFS order)."""
        children = self._children()
        seen, queue, out = {task_id}, deque([task_id]), []
        while queue:
            for child in children.get(queue.popleft(), []):
                if child not in seen:
                    seen.add(child)
                    out.append(child)
                    queue.append(child)
        return out

    def ancestors(self, task_id: str) -> set[str]:
        """Every task ``task_id`` waits on, directly or through others."""
        seen: set[str] = set()
        stack = list(self.deps.get(task_id, []))
        while stack:
            t = stack.pop()
            if t not in seen:
                seen.add(t)
                stack.extend(self.deps.get(t, []))
        return seen

    def reduce(self, deps: Iterable[str]) -> list[str]:
        """Drop a dependency that another one already waits on: if B depends on
        A, then [A, B] becomes [B], and the task stacks on B's branch, which
        already holds A's code."""
        deps = list(dict.fromkeys(deps))
        covered: set[str] = set()
        for d in deps:
            covered |= self.ancestors(d)
        return [d for d in deps if d not in covered]

    def topological_order(self) -> list[str]:
        """Kahn's algorithm. Ties keep insertion (submission) order. Raises
        CycleError if the edges form a loop."""
        nodes = list(dict.fromkeys([*self.deps, *(d for ds in self.deps.values() for d in ds)]))
        indegree = {t: len(set(self.deps.get(t, []))) for t in nodes}
        children = self._children()
        queue = deque(t for t in nodes if indegree[t] == 0)
        order: list[str] = []
        while queue:
            t = queue.popleft()
            order.append(t)
            for child in children.get(t, []):
                indegree[child] -= 1
                if indegree[child] == 0:
                    queue.append(child)
        if len(order) < len(nodes):
            raise CycleError(f"cycle among {sorted(set(nodes) - set(order))}")
        return order

    def runnable(self, done: Collection[str]) -> list[str]:
        """The next tasks to run: in topological order, the tasks not done yet
        whose every dependency is done."""
        return [
            t for t in self.topological_order()
            if t not in done and all(d in done for d in self.deps.get(t, []))
        ]

    def _children(self) -> dict[str, list[str]]:
        children: dict[str, list[str]] = {}
        for t, ds in self.deps.items():
            for d in dict.fromkeys(ds):
                children.setdefault(d, []).append(t)
        return children


def load(user_id: str, repo: str, source: str = "github") -> Graph:
    body, _ = store.get_object(object_key(user_id, repo, source))
    return Graph(json.loads(body) if body else {})


def add_task(user_id: str, repo: str, task_id: str, depends_on: list[str], source: str = "github") -> Graph:
    """Add a task and its edges. Refuses to store a cycle."""
    key = object_key(user_id, repo, source)
    for _ in range(PUT_ATTEMPTS):
        body, etag = store.get_object(key)
        graph = Graph(json.loads(body) if body else {})
        if graph.deps.get(task_id) == depends_on:
            return graph  # already there (a retried orchestrator)
        graph.deps[task_id] = list(depends_on)
        graph.topological_order()
        if store.put_object(key, json.dumps(graph.deps), if_match=etag):
            return graph
        time.sleep(random.uniform(0, 0.01))  # another writer won: re-read and retry
    raise RuntimeError(f"{key}: gave up after {PUT_ATTEMPTS} conflicting writes")
