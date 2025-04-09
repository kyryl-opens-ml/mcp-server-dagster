# mcp-server-dagster

Orchestrate Your Data via LLM: Meet Dagster MCP server! 

1. Introduction

I love Dagster and use it extensively for my data orchestration and ML pipelines. You can read more about it here: LINK, LINK, LINK. I also teach Dagster in my ML engineering course.

I've always wondered if MCP could integrate well with Dagster. Let's explore this possibility!


2. Dagster for ML or Vice Versa!

There are many ways to use Dagster in ML/AI workflows. 

https://docs.dagster.io/guides/build/ml-pipelines/managing-ml  
https://docs.dagster.io/guides/build/ml-pipelines/ml-pipeline  
https://dagster.io/blog/dagster-ml-pipelines  
https://dagster.io/blog/finetuning-llms  
https://dagster.io/blog/routing-llm-prompts-with-not-diamond  

But what about when ML is going to use Dagster itself?


Can an agent use Dagster as a tool? 
Can an agent leverage declartive assets as a resource? 
Can an agent create new assets? 

Spoiler: YES! Long story short we will write Dagster MCP and connect Agent SDK from OpenAI to it.


3. Writing a Dagster MCP Server

Let's vibe code first version of dagster mcp based on Dagster GraphQL API https://docs.dagster.io/guides/operate/graphql  
Here is my promot for cursonr: 


```
I want to create an MCP (Model Context Protocol) server for Dagster, a data pipeline orchestrator.

Here is information about MCP:  
###
https://github.com/modelcontextprotocol/python-sdk/blob/main/README.md  
###

Here is the complete Dagster GraphQL documentation:

###
https://docs.dagster.io/guides/operate/graphql  
###


Here is the full schema output from this query

{
  __schema {
    types {
      name
      description
      fields {
        name
        description
      }
    }
  }
}

###

###


Carefully analyze the documentation above and identify the most important functionalities that could be useful for LLM agents interacting with Dagster via MCP. These functionalities should be simple yet practical, something a real data engineering team can use and rely on.

Write an MCP server based on this! Use simple and minimal code, don't overengineer, prioritize simplicity and maintainability, and don't add comments.
```

After several iterations, extensive refactoring and testing, this is what I got! Not bad!


```python
TBD
```

4. Connecting with Agent

Great! With the MCP server ready, we can connect Dagster to the Agent and see how it can help the data engineering team.

```python
TBD
```

Make sure to run both dagster-mcp and dagster itself. For this testing, I used simple assets from the homepage of Dagster.

Let's ask our data engineering agent some questions
Looks like it needs one more tool to wait for runs to finish, but when I checked the UI - assets really materialized after some time, so it fails, but it's very close
Let's test some example: 

Basic, but nevertheless Pass.

Let's ask something we know current MCP implementation cannot do

Good, I would call it a pass - because the agent did not call any tools, realized that there was no right tool for this task, and just provided guidance
- Q1
- Q2

Not bad,

5. Afterthoughts! 

And just like that - we switched the paradigm, Dagster from being orchestrator - became orchestrated by an LLM agent. For complete implementation and python package check this repo: https://github.com/kyryl-opens-ml/mcp-server-dagster






## Promots

```
Here is my Dagster MCP implementation:
@dagster_mcp.py
Latest documentation about MCP:
###
###

And my agent starting code:
@agent
Latest documentation about OpenAI agent SDK:
###
###

And my basic Dagster pipeline.

Please come up with several questions for this use-case to showcase how MCP, the agent, and Dagster work together. Make sure the questions are useful—something a real data engineer could use in their work or take inspiration from common Dagster use-cases.

Provide 4 questions—3 that the current agent, MCP, and pipeline can successfully handle, and 1 that demonstrates a failure case.
Modify only the agent code.
```


Write a launch post for my blog post for LinkedIn, X, Discord, and Telegram.
Here is the blog: 

I don't use fancy words and try to be authentic and right to the point.


## Example 

uv run examples/open-ai-agent/run_sse_mcp.py
uv run dagster dev -f ./examples/open-ai-agent/pipeline.py
uv run ./examples/open-ai-agent/agent.py