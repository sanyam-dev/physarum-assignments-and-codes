# Updates 


## U. Understanding the Platform (task 1)


![alt text](image.png)

On a very high level, this flow diagram from architecture.md establishes the flow of the coding agent. I am breaking down the flow in detail

### CLI (Client Side)

When a developer runs a command, it gets passed on via `bgagent` in `cli/src/bin/bgagent.ts`

`bgagent` routes the request by making use of the `commands` directory, which contains the collection of all the commands as their own script, connected to `bgagent` object via : 

```[TypeScript]
...  
program.addCommand(makePendingCommand());
program.addCommand(makeBudgetCommand());
program.addCommand(makeSubmitCommand());
program.addCommand(makeSlackCommand());  
...
```

Each one of the `make*Command()` contains their own description, operators and calls `../api-client.ts` which handle all the requests.

To map a submit flow from client side
bgagent -> run () -> makeSubmitCommand() ->  // creates createTaskRequest body -> ApiClient.createTask() -> API Gateway 

!! Note: Auth is handled by `api-client.ts` . References can be found via `cli/src/auth.ts` & `makeLoginCommand()` flow


### CDK (Cloud Side)
the `cdk/src/` contains a `main.ts` which creates an `App()` object from the `aws-cdk-lib` dependency.

One thing to note about the `CDK infra` is that they don't have an Express-style router. As can be noted from `cdk/src/main.ts`, main calls an `AgentStack` which must get built during the buildtime and be available during the runtime. The `Stack` object is from `aws-cdk-lib` and contains the CloudFormation stack which creates REST endpoints. 
CDK code is a tree of constructs. Every construct has a parent (its scope) and an id that is unique among its siblings:

App                      (the root; one per CDK program)
 └─ Stack                (one CloudFormation stack and template)
     ├─ Construct        (e.g. TaskApi: a reusable group of resources)
     │   ├─ RestApi
     │   └─ NodejsFunction ...
     └─ Table, Bucket, ...


Our `Submit` flow gets mapped here via TaskApi endpoint, which as mentioned in the `cdk/src/constructs/task-api` is 
```
CDK construct that creates the Task API — an API Gateway REST API backed by Cognito User Pool authentication and Lambda handler integrations.
```

The `RestApi` is created at `task-api.ts`  and routes are wired from there. 

The `POST /tasks` get mapped to `createTaskFn` which implements the `create-task` handler as mentioned in the code snippet:
```
 const createTaskFn = new lambda.NodejsFunction(this, 'CreateTaskFn', {
      entry: path.join(handlersDir, 'create-task.ts'),
      handler: 'handler',
      runtime: Runtime.NODEJS_24_X,
      architecture: Architecture.ARM_64,
      environment: createTaskEnv,
      bundling: attachmentScreeningBundling,
      memorySize: SCREENING_HANDLER_MEMORY_MB,
      timeout: Duration.seconds(API_HANDLER_TIMEOUT_SECONDS),
    });

```


The create-task handler creates a cognito-authenticated create task by following a 4 step process. 
```
    // 1. Extract authenticated user
    const userId = extractUserId(event);
    if (!userId) {
      return errorResponse(401, ErrorCode.UNAUTHORIZED, 'Missing or invalid authentication.', requestId);
    }

    // 2. Parse request body
    const body = parseBody<CreateTaskRequest>(event.body);
    if (!body) {
      return errorResponse(400, ErrorCode.VALIDATION_ERROR, 'Request body must be valid JSON.', requestId);
    }

    // 3. Extract idempotency key
    const idempotencyKey = event.headers['Idempotency-Key'] ?? event.headers['idempotency-key'];

    // 4. Delegate to shared core
    return await createTaskCore(body, {
      userId,
      teamIds: extractUserGroups(event),
      channelSource: 'api',
      channelMetadata: buildChannelMetadata(event),
      idempotencyKey: idempotencyKey ?? undefined,
    }, requestId);
  } catch (err) {
    logger.error('Failed to create task', { error: String(err), request_id: requestId });
    return errorResponse(500, ErrorCode.INTERNAL_ERROR, 'Internal server error.', requestId);
  }
```


`createTaskCore` admits a new task. The REST API, external webhooks, Slack, Jira, Linear and the orchestration reconcilers all call it, so every task goes through the same checks. The budgeting limits are also enforced in the create-task-core. It returns an API Gateway response itself, either an error or success, so callers just pass it on.

It performs Validation, Idempotency, Content Screening  via Bedrock Guardrails, Building a record, persistence by writing to DynamoDB and starts the orchestrator as mentioned here:
```
// 8. Async-invoke the orchestrator (fire-and-forget).
  // Skip for PENDING_UPLOADS — the orchestrator is invoked from confirm-uploads
  // once all attachments are uploaded and screened.
  if (initialStatus === TaskStatus.SUBMITTED && lambdaClient && process.env.ORCHESTRATOR_FUNCTION_ARN) {
    try {
      await lambdaClient.send(new InvokeCommand({
        FunctionName: process.env.ORCHESTRATOR_FUNCTION_ARN,
        InvocationType: 'Event',
        Payload: new TextEncoder().encode(JSON.stringify({ task_id: taskId })),
      }));
      logger.info('Orchestrator invoked', {
        event: 'task.admitted.orchestrator_invoked',
        task_id: taskId,
        request_id: requestId,
      });
    } catch (orchErr) {
      logger.error('Failed to invoke orchestrator', {
        event: 'task.admitted.orchestrator_invoke_failed',
        error: String(orchErr),
        task_id: taskId,
      });
    }
    
 ```


After the execution of above code, the flow shifts to `src/handlers/orchestrate-task.ts`
Orchestrator checks  whether the task was cancelled (re-read before each stage), whether the repo's blueprint loads, the user's concurrency limit (if at the cap, the task is queued), pre-flight checks on GitHub (repo access, PR exists), whether context hydration succeeds, whether the session starts (retried once), and, while the agent runs, its heartbeat and ECS state, plus a timeout of about 8.5 hours. Events: admission_queued, preflight_failed, hydration_started and hydration_complete, session_start_retry, session_started, session_never_started, microvm_start_outcome_unknown and microvm_supervisor, then task_failed or task_timed_out at the end. The agent itself writes the final COMPLETED or FAILED status.

Following table describes each step handled by Orchestrator in brief: 

| Step | Durable step | What it does |
|---|---|---|
| 1 | `load-task` | Reads the task record from DynamoDB. |
| 1b | `load-blueprint` | Loads the repo's settings (its blueprint): compute type, poll interval and so on. If this fails, the task is marked FAILED. |
| 2 | `admission-control` | Checks the user's concurrency limit. If the user is at the cap, the task becomes QUEUED and the orchestrator exits; a queue-pickup Lambda later sets it back to SUBMITTED and invokes the orchestrator again. Linear or Jira gets a comment the first time a task is queued. It also exits if the task was cancelled. |
| 2b | `pre-flight` | Checks outside dependencies before any compute is spent, such as GitHub access to the repo and that the PR exists. On failure: FAILED plus a preflight_failed event. |
| 3 | `hydrate-context` | Builds the agent's input (the prompt and context) and moves the task to HYDRATING. |
| 4 | `start-session` | Picks a compute backend from blueprint.compute_type: AgentCore Runtime (the default), ECS, or Lambda MicroVM. Starts the agent session, retrying once on a transient error, and moves the task to RUNNING with the session_id and details of the compute (so cancel-task can stop it). Emits session_started. |
| 5 | `await-agent-completion` | Every 30 s by default, reads the task status from DynamoDB. The agent itself writes the final status. The orchestrator also watches for problems: a stale agent_heartbeat_at (the agent crashed silently), ECS task failures, or an ECS container that exited while DynamoDB never reached a final status. It gives up after about 8.5 hours. |
| 6 | `finalize` | Sets the final status, emits events, frees the user's concurrency slot, stops the MicroVM if there is one, and deletes the temporary S3 payload. |

This shifts the flow inside the VPC env where `agents/src/pipeline` exists and it runs `run_task`  which drives the task forward.



## Short note about the task-state
The task-state is stored in the dynamo DB and is updated by the orchestrator.
The DyanmoDb Table is defined in `cdk/src/constructs/task-table.ts`, created in `cdk/src/stacks/agent.ts`

createTaskCore creates the row, orachestrator changes the status and agent writes final status in agent/src/task_state.py.

The history of what happened to a task goes to a separate table, TaskEventsTable. 