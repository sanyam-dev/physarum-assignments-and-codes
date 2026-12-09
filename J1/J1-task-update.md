## AI Answers  
What we are trying to achieve. The tool answers: "Add a depends_on list to each task. Run a scheduled
function every minute that scans all tasks and starts any whose dependencies are COMPLETED."
Think about:
- What is right and what is risky? Think about scale, two scans starting the same task, and what
COMPLETED means (PR open is not merged, and merged is not accepted).
- Write the three tests you would ask for before trusting it.
- What would you change and what would you keep?

## Problems here

-  Reading every minute at scale will incur high cost. Also, the solution doesn't explain how cyclic dependencies are handled. 
- When the task list is long, 1 minute might not be enough time to iterate over all the pending tasks in the queue. This might lead to one task being executed twice.
- How are scan crashes handled?

## What completed should mean  
COMPLETED status should mean the connected test cases passing or the PR getting merged. 

## Test cases to add
- Cyclic dependency
- Simulatenously starting 2 test cases
- A finishing but failing build/PR reject and how are failures propagated downstream
- Scan 1 crashing midway and scan 2 starting

## Alterations

`depends_on` field is a nice innovation. User tickets should be encouraged to add dependencies, but orchestrator should be managing `depends_on` based on the task queue. 

Every request should be parsed by a system 1 model to populate the depends_on list and it should be locked. A task should only start if the upstream tasks are successfully completed and if even 1 fails, the task should be dropped too.

To avoid circular dependency, only search the active tasks which are already in the task queue. 

To avoid re-scans, the tasks should contain a boolean for `is_started` or should be added to the task queue only after each of the dependency from the `depends_on` are sucessfully passed.
