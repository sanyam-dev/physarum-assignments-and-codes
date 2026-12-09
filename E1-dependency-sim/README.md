# E1 dependency simulation

A bare-minimum model of ABCA (`../abca`) with one addition: any task can declare `depends_on`. Task B waits until task A is finished, then starts from A's branch.

```bash
uv run harness.py                    # all scenarios
uv run harness.py chain race         # some of them
SIM_QUIET=1 uv run harness.py        # summaries only, no event log
```

## Files and their ABCA counterparts

| Sim | ABCA | Role |
|---|---|---|
| `agent_runtime.py` | `agent/src/server.py`, `pipeline.py`, `repo.py`, `task_state.py` | FastAPI app with `POST /invocations` and `GET /ping`. It sets up the branch (`base_branch` + `merge_branches`), runs a LangChain chain (`prompt \| llm \| JsonOutputParser`), opens a "PR" and writes its own terminal status. |
| `dependency_planner.py` | none (new) | A small LangChain model that fills in `depends_on` when the submit leaves it out. It runs inside create-task, before any agent. |
| `control_plane.py` | `create-task-core.ts`, `orchestrate-task.ts`, `orchestration-release.ts`, `orchestration-reconcile.ts`, `orchestration-base-branch.ts` | Create-task flow, orchestrator, dependency reconciler and stranded sweep. |
| `store.py` | DynamoDB TaskTable / TaskEventsTable, GitHub | SQLite. `transition()` is the conditional write (`ConditionExpression`). Branches are stored as `{path: content}`. |
| `harness.py` | `bgagent submit` + tests | Scenarios with asserts. |

The flow, with the new steps in bold:

`create_task_core`: validate → idempotency → **infer deps (if `depends_on` was left out)** → **validate deps** → record (**`BLOCKED`** if it has deps, else `SUBMITTED`) → write record + **edges** → event → orchestrator, or **re-check deps after the write**.

A task finishes → `_finalize` → **`reconcile_dependents`** → **`try_release`**: conditional `BLOCKED→SUBMITTED` with the base branch → orchestrator → `POST /invocations`.

## Design choices built into the sim

- **Where the dependency lives:** `depends_on` sits on the task record and can't change after creation. A `task_deps` table holds the reverse index ("who waits on A"); in DynamoDB that would be a GSI or an edge table.
- **What "finished" means:** set per task with `start_when`.
  - `completed` (the default): A is `COMPLETED` and its build did not fail. B stacks on A's branch. With 2+ predecessors (a diamond), B branches off main and merges every predecessor branch in.
  - `merged`: A's PR is merged. B starts from main, which already contains A.
- **A fails, builds red, is cancelled, or its PR is closed:** B is `CANCELLED` with the reason, and so is everything downstream of B. None of them ever starts.
- **Who sets `depends_on`:**
  - The caller can pass it. `[]` means no dependencies, and the planner is skipped.
  - If it's left out, the planner model picks from the user's in-flight tasks on the same repo: tasks whose code isn't on main yet.
  - Ids the model makes up are dropped, and the result is validated like an explicit list.
  - If the planner fails, the submit gets a `503`. Starting the task without its predecessor would open a broken PR, so this fails closed.
- **Cycles:** they can't form. `depends_on` can only name tasks that already exist, so every edge points at an older task.
- **B never starts twice:** `BLOCKED→SUBMITTED` and `SUBMITTED→HYDRATING` are conditional writes, so only one caller wins each. A duplicate submit with the same `Idempotency-Key` gets back the original task.
- **B created just as A finishes:** `create_task_core` re-checks B's deps after writing B, and `sweep_blocked()` catches any reconcile event that gets lost.

## Knobs

| Env / marker | Effect |
|---|---|
| `[fail]` in a description | The agent crashes, so the task ends `FAILED`. |
| `[fail-build]` in a description | The task ends `COMPLETED`, but its build fails. |
| `SIM_LLM=anthropic:claude-haiku-5-5` | Uses a real model through `init_chat_model`. Needs `uv run --extra llm` and `ANTHROPIC_API_KEY`. Without it, the offline `SimulatedCoder` is used. |
| `SIM_PLANNER_LLM=anthropic:claude-haiku-5-5` | Uses a real small model for the planner (10 s timeout, 1 retry). Without it, the offline `SimulatedPlanner` is used, which picks a task when the two descriptions share 2 or more significant words. |
| `AGENT_URL=http://127.0.0.1:8765` | Uses an agent runtime you started yourself with `uv run uvicorn agent_runtime:app --port 8765`. |
| `SIM_AGENT_DELAY`, `SIM_POLL`, `SIM_TASK_TIMEOUT`, `SIM_DB` | How long the agent "works", the orchestrator's poll interval, the task timeout, and the DB path. |

## Not simulated

Not simulated: admission control and concurrency caps, guardrails, budgets, auth, retrying a failed dependency, and retargeting a stacked PR after its base merges.
