"""Rule-based ``depends_on``, computed from plans. No model picks a dependency.

Once the orchestrator has planned a new task T, this module compares T's plan
with the plans of the same user's older in-flight tasks on the same repo:

  owned(P)  what is specific to in-flight task P: the objects or features it
            provides, and the files it creates (in its plan, not on main)
  refs(T)   what T touches: the files in its plan and the objects it uses

T depends on P when refs(T) and owned(P) share a key. Editing a file that is
already on main, or working in the same area as P, is not a dependency.

Then the redundant edges are dropped: if T needs A and B, and B already waits
on A, T depends only on B and stacks on B's branch, which holds A's code.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import store
from dependency_graph import Graph


@dataclass(frozen=True)
class Match:
    depends_on: list[str]
    reason: str


def norm(key: str) -> str:
    return " ".join(key.strip().lower().removeprefix("./").split())


def owned(plan: dict[str, Any], main_files: set[str]) -> set[str]:
    created = {norm(f) for f in plan["files"]} - main_files
    return {norm(k) for k in plan["provides"]} | created


def refs(plan: dict[str, Any]) -> set[str]:
    return {norm(k) for k in (*plan["files"], *plan["uses"])}


def match(plan: dict[str, Any], candidates: list[dict[str, Any]], main_files: list[str],
          graph: Graph, max_deps: int) -> Match:
    """``candidates``: the older in-flight tasks that have a plan, oldest first."""
    main = {norm(f) for f in main_files}
    wanted = refs(plan)
    hits: dict[str, list[str]] = {}
    for cand in candidates:
        shared = wanted & owned(cand["plan"], main)
        if shared:
            hits[cand["task_id"]] = sorted(shared)
    if not hits:
        return Match([], "no in-flight task adds anything this plan touches")

    deps = graph.reduce(hits)
    if len(deps) > max_deps:  # fail closed: dropping one would start the task without it
        raise ValueError(f"plan needs {len(deps)} dependencies, at most {max_deps} allowed")
    reason = "; ".join(f"{store.label(t)} adds {hits[t]}" for t in deps)
    covered = [store.label(t) for t in hits if t not in deps]
    if covered:
        reason += f" (also needs {covered}, already upstream)"
    return Match(deps, reason)
