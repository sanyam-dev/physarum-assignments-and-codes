# Extends tasks

## E1

Adding a dependency: 

E1. Required: run agents one after another, with dependencies
What we are trying to achieve. Task B ("add an API endpoint that uses the new column") needs task A ("add
the column") to be finished first, and B must start from A's branch. Today, sub-issues of a Linear or Jira ticket are
released in order. We want this for any task.
Think about:
- How is a dependency captured: in the task record, in a separate table, or in the ticket? What are the
tradeoffs?
- What does "A is finished" mean: PR opened, tests green, or merged? Does it change what B starts from?
- What if A fails, is abandoned, or two tasks depend on each other? How do you avoid starting B twice?

## Solution

Creating a Task Dependency Graph and storing it in an object storage  
   - Every task should be consisting of a list of `depends_on` task
    - `depends_on` should be populated only with pre existing tasks
    - Data structure should look be a Hashmap of taskIDs mapped to their dependencies
    - Every time a dependency is marked `completed`, this should free the downstream tasks. 
    - Completed means build passes and the associated test cases pass.
    - If a task is failing, or abandoned, all the tasks in the task dependency list for the corresponding tasks should be cancelled.
    - Every time a task is completed, a topological sort algorithm should provide the next task to run
The `depends_on` attribute for each task should be filled after the task orchestrator agent is done creating a detailed plan for the task submitted based on a deterministic rule-based dependency list generating module that searches the plan for the file paths, or feature list or objects that are specific to a task in the pipeline.


## E2
What we are trying to achieve. A team on GitLab labels an issue "agent" and expects a merge request back.
Today a task is a GitHub repository plus a description, and the result is a pull request.
Think about:
- What changes at intake, repository access and credentials, the publish step, and the job that checks
whether a pull request was merged?
- What new fields do records need, and what happens to old records?
- What common interface do you build so a third provider is cheap?\


## Solution

We need a common connector interface to all the repositories, and we need to make sure that all are reflecting the true state of the codebase. So we need some sort of CRON job that runs a fetch and refreshes the context for each of the service providers that we are attaching to. Let's walk through the changes and development one-by-one.

First, let's look what changes are supposed to be made from the connector side. 

Since we aren't automating the Github repo calls, we need a web hook that triggers an agentic workflow as soon as an issue is submitted on github which is confirmed by the maintainer and contains an "agent" tag. 
Github, Gitlab and any other third party repository container will require a secret key that we need to execute this remote workflow. so we need to have a secrets manager to contain all the key. it should be private and made sure that it never leaks. Any LLM Memory gateway or Context should not have access to this object. 

Second, we need an interface to get the request in one shape that task-orchestrator agent expects. So each module should have logic to handle that function. It will have `get_task`, `get_repo_access`, `get_status` functions. The interface layer also translates the Agent Response in the response expected by the respective code repository.

Finally, when a task is marked completed, and when it is reviewed and accepted in either of the services, it should trigger a fetch that replenishes the context for each of the repository.  That makes sure that the code in every repo is same.

to track each task, we need to record the `source` in the task object along with its `task_id` and it could be NULL too -- primarily for backward compatibility -- meaning, it doesn't need to be a required object, but the interface is supposed to prefill it.


## P2

What we are trying to achieve. A user says "the agent gave a wrong answer at 3:10 pm yesterday." You have
to find out why.

## Solution
We need to keep a track of `user_id`,`session_id`, `time` across the different tool calls and model responses in the telemetry
 
The case requires the platform to build minimum information that can recreate the failed scenario to make sure to not store any user-critical information while preserving the minimum data footprint for telemetry. 

For tool calls output; we should store the tool version, model version, prompt version and output of model and tool for a short time. 

Telemetry should contain a function to stich the session_ids with the model response, human response and initial context to get a complete chat history which can help trace the point of failure.

Finally using a partition key of session_id x user_id, we can create a complete rerun of the model and tool run and it is also easy to delete data. ABCA implements something similar to this in `progress_writer.py` where it stores the `task_id` + `time sortable event_id` [used AI to find] 

The middleware directory contain telemetry middleware in the agentic platform and so does telemetry.py inside the ABCA directory.
`trace` downloads the entire run log and replay fetches the bundle of events, trace links and linking ids, but doesn't re-run anything.
The repositories support OpenTelemetry which broadcasts every response. 


