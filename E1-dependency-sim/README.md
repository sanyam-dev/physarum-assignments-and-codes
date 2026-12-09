# E1 + E2 simulation

A bare-minimum model of ABCA (`../abca`) with two additions:

- **E1:** any task can depend on other tasks. The orchestrator plans every task, and fixed rules turn the plan into `depends_on`. Task B waits until task A's build and tests pass, then starts from A's branch.
- **E2:** tasks can come from any code host. A GitLab issue labelled `agent` by a maintainer comes back as a merge request. GitHub, GitLab and old records all go through one connector interface.

```bash
uv run harness.py                    # all scenarios
uv run harness.py chain race         # some of them
SIM_QUIET=1 uv run harness.py        # summaries only, no event log
```

## Files and their ABCA counterparts

| Sim | ABCA | Role |
|---|---|---|
| `agent_runtime.py` | `agent/src/server.py`, `pipeline.py`, `repo.py`, `task_state.py` | FastAPI app with `POST /invocations` and `GET /ping`. It sets up the branch (`base_branch` + `merge_branches`), runs a LangChain chain (`prompt \| llm \| JsonOutputParser`) with the task and its plan, runs the build and the tests, opens a "PR" and writes its own terminal status. |
| `control_plane.py` | `create-task-core.ts`, `orchestrate-task.ts`, `orchestration-release.ts`, `orchestration-reconcile.ts`, `orchestration-base-branch.ts` | Create-task flow, orchestrator (with the new planning step), dependency reconciler and stranded sweep. |
| `task_planner.py` | none (new) | The orchestrator's planning step: a LangChain chain that turns a task into a plan (`files`, `provides`, `uses`). |
| `dependency_rules.py` | none (new) | Deterministic rules that compute `depends_on` from the plans. No model picks a dependency. |
| `dependency_graph.py` | none (new) | The dependency graph: a hashmap `{task_id: [depends_on]}` per user and repo, kept in object storage. Downstream walk and Kahn's topological sort. |
| `connectors.py` | `orchestration-channel.ts` (generalised) | (E2) The host interface: `verify_webhook`, `parse_issue_event`, `get_task`, `get_repo_access`, `publish`, `report`, `get_status`, `fetch_main`. `GitHubConnector` and `GitLabConnector`. |
| `secret_store.py` | Secrets Manager | (E2) Host tokens and webhook secrets, in their own file. Everything else holds a reference (`gitlab/token`). `redact()` scrubs error text. |
| `fake_hosts.py` | GitHub, GitLab | (E2) Each host's API (needs a token it issued) and what people do there (merge, close, comment). Native shapes: PR `open/closed + merged`, MR `opened/merged/closed`. |
| `store.py` | DynamoDB TaskTable / TaskEventsTable, S3 | SQLite. `transition()` is the conditional write (`ConditionExpression`). `objects` is the S3 bucket, with conditional puts. `repo_context` is the cached main of each repo. |
| `harness.py` | `bgagent submit` + tests | Scenarios with asserts. |

The flow, with the new steps in bold:

`create_task_core`: validate → idempotency → **validate an explicit `depends_on`** → write the record as **`PLANNING`** → event → orchestrator.

`orchestrate_task`: **plan** → **rules fill `depends_on`** (if the submit left it out) → **`BLOCKED`** if it has deps, else `SUBMITTED` → **add the task to the graph** → **re-check deps** (if blocked), or hydrate → `POST /invocations`.

(E2) A webhook → `handle_webhook`: **connector verifies it** → **parses it** (agent label just added?) → **maintainer?** → **`get_task`** → `create_task_core` (idempotency key `<source>:<repo>#<issue>`).

A task ends → `_finalize` → (E2) **connector publishes** (PR or MR, and a comment on the issue; or a failure comment) → **`reconcile_dependents`**:
- It failed or was abandoned: **cancel everything downstream of it** in the graph.
- Its build and tests passed: **the topological sort gives the tasks that can run now** → `try_release`: conditional `BLOCKED→SUBMITTED` with the base branch → orchestrator → `POST /invocations`.

## Design choices built into the sim

- **Where the dependency lives:**
  - On the task record: `depends_on`, set once when planning ends and never changed. This copy gates a release.
  - In the graph: one object per user and repo in object storage, `dep-graphs/<user>/<repo>.json`, holding `{task_id: [task ids it depends on]}`. Dependents, the downstream walk and the topological order all come from it.
  - Graph writes are conditional puts (If-Match), retried on conflict, so concurrent tasks never lose an edge. A lost graph write only delays a release until the sweep. It can't start a task early, because the release checks the record.
- **Who sets `depends_on`:**
  - The caller can pass it. It's validated at submit (`400`/`409`). `[]` means no dependencies.
  - If it's left out, the orchestrator fills it in after planning. The planner (a LangChain chain) writes the plan: the `files` the task creates or edits, the objects or features it `provides`, and the ones it `uses`. Objects are named `kind:name`, for example `column:discount` or `endpoint:GET /orders/{id}/discount`.
  - Then fixed rules decide. Task T depends on an older in-flight task P when T's files or uses name something specific to P: an object P provides, or a file P creates (one in P's plan that isn't on main). Editing a file that's already on main is not a dependency.
  - Redundant edges are dropped. If T needs A and B, and B already waits on A, T depends only on B and stacks on B's branch, which holds A's code.
  - Rules run in submission order. A task waits until every older task on the repo has a plan, so it's matched against all of them.
  - If planning fails, the task ends `FAILED` and never reaches the coding agent. This fails closed: starting it without its predecessor would open a broken PR.
- **What "finished" means:** A is `COMPLETED`, and its build and its tests passed. B then starts from A's branch. With 2+ predecessors (a diamond), B branches off main and merges every predecessor branch in.
- **A fails, builds red, fails its tests, times out or is cancelled (abandoned):** everything downstream of A in the graph is `CANCELLED` with the reason. None of them ever starts.
- **Cycles:** they can't form. Dependencies only point at older tasks: an explicit `depends_on` can only name tasks that already exist, and the rules only look at older tasks. The topological sort (Kahn) refuses a cycle anyway, and the graph is never written with one.
- **B never starts twice:** `PLANNING→BLOCKED/SUBMITTED`, `BLOCKED→SUBMITTED` and `SUBMITTED→HYDRATING` are conditional writes, so only one caller wins each. A duplicate submit with the same `Idempotency-Key` gets back the original task.
- **B planned just as A finishes:** after adding B to the graph, the orchestrator re-checks B's deps, and `sweep_blocked()` catches any reconcile that gets lost.

## E2: code hosts

- **Intake:** a webhook becomes a task only if the connector verifies it (GitHub: HMAC `X-Hub-Signature-256`; GitLab: `X-Gitlab-Token`), the `agent` label was just added to an issue, and the person who added it is a maintainer (asked through the host's API). Anything else gets a `401`, or a `202` saying why it was ignored. A redelivered webhook returns the same task.
- **Credentials:** host tokens and webhook secrets live only in `secret_store`. The agent's payload carries `repo_access` with a secret *reference*. The token is read only by the agent's `GitSession` and by the connector, right before a host call. It never reaches a task record, an event, a plan, the graph or a model prompt. The harness checks every one of those, and `redact()` is the backstop for error text.
- **Publish:** the agent only pushes its branch. The control plane's connector turns the result into the host's shape: a PR or MR (a draft if the build or tests are red, `Closes #n`, and stacked on the predecessor's branch when it has one), plus a comment on the issue. A task that didn't complete gets a comment with the reason.
- **Merge check:** `sweep_change_outcomes()` (like `sweep-pr-outcomes.ts`) asks each host about every open PR/MR and maps its native state to `open | merged | closed`. Each final state is recorded once. A merge refreshes that repo's context. A close without merging counts as abandoned (E1), so blocked dependents are cancelled. Merged and closed tasks stop being dependency candidates.
- **Context:** the planner and the rules read each repo's main from the `repo_context` cache, not from the host. It is refreshed when a merge is detected, and by `refresh_contexts()`, the scheduled job that catches changes reaching main without a task.
- **Records:** new nullable columns are `source` (`github | gitlab`), `source_ref` (`<repo>#<issue>`), `pr_number` and `result_summary`. `init_db` adds them to an old DB. An old record's `source` stays NULL and reads as GitHub (`connectors.source_of`), so old tasks keep working with no backfill. The host is also part of every scope: the dependency validation, the graph key (`dep-graphs/<source>/...`), the candidates and the context. `acme/shop` on GitLab and `acme/shop` on GitHub are different repos.
- **A third host:** one `Connector` subclass (verify, parse, change URL and ref, status mapping, plus a few class attributes) and one line in `CONNECTORS`. Nothing else changes.

## Knobs

| Env / marker | Effect |
|---|---|
| `[fail]` in a description | The agent crashes, so the task ends `FAILED`. |
| `[fail-build]` in a description | The task ends `COMPLETED`, but its build fails (so no tests run). |
| `[fail-tests]` in a description | The task ends `COMPLETED` with a green build, but its tests fail. |
| `SIM_LLM=anthropic:claude-haiku-5-5` | Uses a real model for the coder through `init_chat_model`. Needs `uv run --extra llm` and `ANTHROPIC_API_KEY`. Without it, the offline `SimulatedCoder` is used. |
| `SIM_PLANNER_LLM=anthropic:claude-haiku-5-5` | Uses a real model for the plan (30 s timeout, 1 retry). Without it, the offline `SimulatedPlanner` is used: an object right after "add"/"create" is provided, any other object is used, and file paths in the text are files. |
| `AGENT_URL=http://127.0.0.1:8765` | Uses an agent runtime you started yourself with `uv run uvicorn agent_runtime:app --port 8765`. |
| `SIM_AGENT_DELAY`, `SIM_POLL`, `SIM_TASK_TIMEOUT`, `SIM_PLAN_WAIT`, `SIM_DB`, `SIM_SECRETS_DB` | How long the agent "works", the orchestrator's poll interval, the task timeout, how long a task waits for older tasks to be planned, the DB path, and the secret store's path. |

## Not simulated

Not simulated: admission control and concurrency caps, guardrails, budgets, auth, retrying a failed dependency, pruning finished tasks from the graph, recovering a task left in `PLANNING` by a crashed orchestrator, retargeting a stacked PR/MR after its base merges, token rotation and caching, mapping host users to platform users (a webhook task's user is `<source>:<username>`), re-running an issue whose label is removed and added again (the idempotency key returns the first task), and backfilling `pr_number` on old records (the sweep reports those as unreadable).
