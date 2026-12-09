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


