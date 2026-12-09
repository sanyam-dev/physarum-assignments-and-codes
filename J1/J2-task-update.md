## J2. The AI solution for a tool (E6 or E2)
What we are trying to achieve. The tool writes code that builds the API URL from a value the model passes in,
uses a shared admin key from a .env file in the repository, stores the user's token in the task record, and logs
request headers when a call fails.
Think about:
- List every problem you can find and say how bad each is.
- How should access and data scope be handled instead?

## Solution

The tool call is highly susceptible to leaking the shared API key if a call is made to fail, and then a query is called to the logs. If the logs are read-available without privileges, the system is compromised without an intent of attack, which is really bad. 

Bad actor can orchastrate this tool call to not only get the admin key, but this leakage can lead to llms inside the system getting access to API keys and secrets that are meant to be compartmentalised away from them. 

Storing user tokens in task records : User credentials are getting stored in task records which are probably connected to other agents for inference, which means that these credentials are susceptible to leakage from the model memory using simple chat. 

Also, writing a full request when a call fails, that is a very detailed log which is probably not needed to be so detailed. We can just store the error message with the error code.

The system contains a shared admin key in the repo, if that means that the admin key is present inside the public repo, that is extremely bad from a security point of view as we are looking at an admin key that handles auth over various components of the platform being available to a public repo, that can lead to wide spread data leakage, and platform takedown. 

Also, the URL should not be directly created by the model response as the LLM might hallucinate something, instead, a deterministic piece of code is better.
Overall, I will say each change made here is very bad from a data security point of view, and even code hygiene point of view.


### What can be changed:
Each key should be kept in a secret manager, tasks should only get a reference to these keys. And key should never be passed in the model. User tokens should not be stored either. For E2 context; each developer should get their own key and an ACL should be maintained to track access levels of each user across various project. Each project should have it's own secret api key as well.

The URL should be built by a deterministic function instead. 
Loggers should never contain any keys of any kind, and proper sanitization is required. 




## Reflections 

Over the course of this assignment, I got to brush up over a lot of security and architectural details that i had encountered sometime in my practice, or in theory and I am really excited to complete all other problem statements mentioned. I will try pushing them before the interview starts.

During the first understand part, I needed some help understanding the routers, as I could not figure out how the Lambdas are routing the API calls, I guess I had been used to FastAPI based server routing. However I made sure that I track each function call myself, and check the implementation, and that took some time, probably I should have asked Claude to help me with it. 

I also got to learn about  the usecases behind`memory_gateway` and `tool_gateway`. Especially with the E6 task.  Now, I have a better understanding of the tool call, I would change some architectural choices that I have made in U3. I would also add a few more loggers and a few more components in the `code repository` part as I believe I left it a bit underdeveloped.

Almost everything except for the code regarding the E tasks are my own. I took help of AI to glance over the code base and helped me get an overview of each directory, but I also verified everything each directory holds, and walked through a function call from cli to server output and logging to validate and be sure and familiar with the codebase.

Lastly, I would like to thank you all for the opportunity for letting me in this assignment. I also apologise for the delay in submission, I have been under the weather since past couple of days and recovering. Anyways, I hope to have a very fruitful discussion over the final interview call.  And working on the assignment has made me excited for the opportunity even more.


