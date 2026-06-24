Make sure both files are inside the project. This matters.

Why these two files matter
Most people jump straight to the agent and start giving it tasks without setting up any context or rules. This is a big mistake. The agent will start doing things you do not want, it will start hallucinating, and the output you get back will be generic, not specific to your project.
So this is one of the most important habits to build during this challenge: always prepare the agent with context first. That is exactly why we have these two files.

File 1: ai_rules.md

We use the Markdown format to give instructions to the AI. This is the standard for agents. In this file we define how the AI should behave. For example:

Never overwrite or delete files without asking for permission
Never drop tables or schemas without asking for permission
Do not "improve" things you were not asked to touch
This is my suggestion. You can add or remove rules as you want. I have these in order to protect the project. Without them, things can get deleted without you noticing.

File 2: contracts.md

There are many different ways to build pipelines and the Medallion architecture. A lot of decisions. In this file we describe the engineering rules for the project, like:

Naming conventions
Separation of concerns, for example a Bronze table must never live in the Silver layer
In Bronze we only use appends
There are a lot of rules here, and together these two files are your project's constitution. Genie reads them, and you enforce them later when you verify its work.

Prompt 1:
Read contracts.md and ai_rules.md. Understand the requirements. Our goal is to build the bronze layer. We have three phases:
1. We have to create schema
2. Write bronze.py
3. Build pipeline

Let's start phase 1. Before writing or creating, propose a full plan as a numbered list for this phase. Flag any issues you find.

Prompt 2:
Review your own plan. Make sure workspace exist or look at what we have and what do you suggest we create. Find weakness, missing terms, contract violations, risks. then return an improved plan.

 Prompt 3:
 create schema - check

 wroite bronze then check

 build pipeline (but with correct target catalog and scxhema and under correct project folder /pipelines)

 Day 2: Build the Bronze Layer with AI Agents
What you will do today
Today you build the Bronze layer, with help from agentic AI, Genie Code.

What is the Bronze layer?
It is simple. Bronze is the first layer of the Medallion architecture. All that happens there is we copy the data from the sources into this layer, with no transformations, no joins, no aggregations. Nothing.
So it is just the raw data from the sources. Usually we add a couple of extra technical columns so we can understand when the data landed and where it came from.

The mindset: plan, execute, review
Before you tell the agent to build anything, you have to get into the right mindset.
Here is the thing. Junior data engineers jump straight to the code. No concept, no brainstorming, no planning. And if you rush the work, later you end up with a lot of issues to fix. That is why senior engineers, when they get a requirement, sit back, brainstorm, and build a plan. I can tell you from data engineering, this is the most critical phase. We spend a lot of time on it to get clean code and the right execution.
The same thing happens with AI agents. Yes, they are smart. But if you tell one to build something without thinking or planning, you will get a lot of issues later that you have to fix.
So it does not matter whether you write the code yourself or use agentic AI, you follow the same loop:

Plan. The AI reads the contract, understands the requirements, and builds an execution plan before doing anything.
Execute. Once you approve the plan, the AI builds, codes, and creates things.
Review. You and the AI go through the output and verify it before moving to the next step.
This is the loop you follow every day this week — three times today, once for each thing you build.

The three things to build today
For each layer there are three things to build, in this order:

The schema — the place inside the catalog where the data lands
The Python code — the logic that loads the data
The pipeline — the thing that runs the code
Open Genie Code and make sure you have selected agent mode. We are building now, we are not having a chat.

Step 1: Create the schema
Plan. Give the agent context and the goal, and ask it to plan first:
Read contracts.md and ai_rules.md and understand the requirements. Step one of building the bronze layer is to create the bronze schema as defined in the contract. Build a plan first. Do not create anything yet.

In the plan you should see steps like: verify the workspace, check whether the schema already exists, then create the schema if it does not, then verify it was created. All checks first, nothing built until the later steps.

Review the plan. Always do a second pass:
Review your own plan. Find weaknesses, missing items, contract violations, and risks. Return an improved plan.

The AI often finds something useful here, for example that you never added a description or comment to the schema, or that a step is unnecessary. Without this step, it might create a schema with no description, not following the contract, and you would have to fix it later.

Execute. When the plan looks good:
The plan is solid. Go and execute it.

Review the output. The AI might claim things that did not actually happen. Hallucinations, remember that.
Go through each step in the plan. Confirm each one was completed as described. Flag anything missing.

It may find that it forgot the schema description. If so:
Fix it, then recheck.

Now do not trust everything. Go to the Catalog yourself and confirm the new bronze schema exists, with its description.

 

Step 2: Write the Python code
Now the code that loads the data into Bronze. Same loop.

Plan, then build:
Now build bronze.py. Following contracts.md, ingest all 8 tables from samples.tpch into the bronze schema. One bronze table per source table, named with the _raw suffix. Add the two audit columns from the contract: _ingest_ts and _source_table. No transformations, no filters, no joins. Plan it first, then write the code.

Review the code:
Review bronze.py against contracts.md. Check: all 8 tables, the _raw naming, both audit columns on every table, append-only, no transformations. List any issues.

What good looks like: a short section per table, each one reading samples.tpch.<table> and adding the two audit columns. Nothing more. If it is empty or missing tables, push back
bronze.py is not complete. It is missing some tables. Write all 8 bronze tables now, following the contract.

 

Step 3: Create and run the pipeline
Now the pipeline that runs the code.
Create a pipeline that runs bronze.py. Target catalog: workspace. Target schema: bronze. Plan it first, then create it.

When it is created, run it, or tell the agent to run it. Watch it execute. All 8 tables should turn green.

 

Screenshot showing pipeline as green

Then verify the output, with the AI and yourself:
The pipeline finished. Verify against the bronze contract: are all 8 tables in the bronze schema? Are the audit columns populated on every table? Any contract violations? Verify only.

And open the Catalog yourself and confirm the 8 tables are there in the bronze schema.

During the run you may hit some errors along the way. That is fine, as long as the AI gets it right in the end and everything is green.

 

What you should have at the end of Day 2
A bronze schema in the catalog, with a description
bronze.py with all 8 raw tables, audit columns, no transformations
A pipeline that runs bronze.py, completed green
8 _raw tables loaded in the bronze schema
If you have all of that, congrats, you have built the first layer of the Medallion architecture.
.
Day 3: Build the Silver Layer
What you will do today
Today you build the next layer, Silver. Same three things to build (schema, Python code, pipeline), same loop with the AI: plan, execute, review.

What is the Silver layer?
The Bronze layer is for raw data. The Silver layer is for clean data.
So what you do is take the raw data from the Bronze layer, clean it, fix data types, remove duplicates, and check the quality. But you still keep the details. You are not building business logic yet, you are not answering any business questions. You are just preparing the data for the next steps, and at the end you load it into the Silver layer.
So the Silver layer is just a clean version of the Bronze layer.

The three things to build today
Same as yesterday, in this order:

The schema — silver, defined in the contract
The Python code — silver.py, the cleanup logic, reading from Bronze only
The pipeline — runs silver.py into the silver schema
Open Genie Code in agent mode.

 

Step 1: Create the schema
Prompt:
Read contracts.md and ai_rules.md. Step one of building the silver layer is to create the silver schema as defined in the contract. Plan it first. Do not create anything yet.

Then the same loop you used yesterday:
Review your own plan. Find weaknesses, missing items, contract violations, and risks. Return an improved plan.
The plan is solid. Go and execute it.
Go through each step. Confirm it was done. Flag anything missing. Fix it if needed, then recheck.

Now open the Catalog yourself and confirm the silver schema exists, with its description.

 

Step 2: Write the Python code
This is the layer with the most decisions. Take it slow and iterate.

Plan, then build:

Now build silver.py. Following contracts.md, take all 8 tables from the bronze schema, clean them (fix data types, trim strings, drop bad rows), and load them into the silver schema with the _clean suffix. Read from the bronze schema only, never from samples.tpch. Plan it first, then write the code.

You will get a draft with a section per table. Now look at it carefully. A few things to check:
Auto CDC for tables that change over time. Tables like orders and customer change over time, so they should be loaded incrementally with Auto CDC, not rebuilt from scratch every run. Auto CDC reads the bronze table, checks what is already in the target silver table, joins on the key, and inserts or updates only what changed. A few lines of code, the whole incremental logic, without writing it yourself.
Data quality expectations. Genie Code may use Delta Live Tables expectations: a set of rules that filter the data, for example the order key is not null, the line number is not null, the quantity is greater than zero. That is part of the cleanup. Make sure the key fields have these checks.
Watch for redundant deduplication. You may see it remove duplicates with a window function, PARTITION BY. That is fine, but Auto CDC already removes duplicates. If you enforce Auto CDC on every changing table, you can drop that block.

Push back when it is wrong. Two examples:
It may call orders a "fact table" and decide it does not need CDC, or rebuild it from scratch each run. The contract says tables that track state — customer and orders — must use Auto CDC:
We are on silver, we do not build fact tables here. The orders table tracks state, so it must use Auto CDC per the contract, not a full rebuild and not a window-function dedup. Fix it.

It may copy-paste the same low-quality filtering everywhere. If you do not know the best practices yet, use this trick:
Research the internet for the best practices for the silver layer this year, only from trusted resources. Compare them to silver.py and list the issues.

Then fix what it found:
Go and fix the findings, then recheck.

When you are happy with the code, review it once more against the contract:
Review silver.py against contracts.md. Check: _clean naming, reads from bronze only, changing-state tables use Auto CDC, key fields have data quality expectations. List any issues.

 

Step 3: Create and run the pipeline
Prompt:
Create a pipeline that runs silver.py. Target catalog: workspace. Target schema: silver. Plan it first, then create it.

Run it. Watch it go green. Then verify:

Screenshot of verification screen

Prompt:
The pipeline finished. Verify against the silver contract: are all the clean tables in the silver schema? Do the row counts make sense compared to bronze? Verify only.

Open the Catalog yourself and confirm the _clean tables are in the silver schema.

 

What you should have at the end of Day 3
A silver schema in the catalog, with a description
silver.py with the 8 clean tables, Auto CDC on orders and customer, data quality expectations on key fields, reading from bronze only
A pipeline that runs silver.py, completed green
The _clean tables loaded in the silver schema

Day 4: Build the Gold Layer
What you will do today
Today you build the last layer, Gold — the most important one. Same three things to build (schema, Python code, pipeline), same loop with the AI: plan, execute, review.

What is the Gold layer?
Bronze is for raw data. Silver is for clean data. Gold is for business data.
You take the clean data from the Silver layer, then apply business logic and transformations on top of it to prepare it for analytics and reports. So the Gold layer is shaped to be consumed by business use cases, like analytics, BI, and even AI use cases. That is what you build today, using Genie Code.

The three things to build today
Same as before, in this order:

The schema — gold, defined in the contract
The Python code — gold.py, the business logic, reading from Silver only
The pipeline — runs gold.py into the gold schema
Open Genie Code in agent mode.

 

Step 1: Create the schema
Prompt:
Read contracts.md and ai_rules.md. Step one of building the gold layer is to create the gold schema as defined in the contract. Plan it first. Do not create anything yet.

Same loop you have used the last two days:
Review your own plan. Find weaknesses, missing items, contract violations, and risks. Return an improved plan.
The plan is solid. Go and execute it.
Go through each step. Confirm it was done. Flag anything missing. Fix it if needed, then recheck.

Open the Catalog yourself and confirm the gold schema exists, with its description.

 

Step 2: Write the Python code
The Gold layer answers business questions. The contract lists the tables to build, one per question. Ask the agent to build them:
Now build gold.py. Following contracts.md, build the gold tables, one per business question listed in the contract. Read from the silver schema only, never from bronze and never from samples.tpch. Plan it first, then write the code.

You will get a draft. For example, one big section that analyzes customers (a view, a few quality rules, then the logic: total orders, total revenue, average order value, first order, last order, one row per customer), and another section for revenue by region and month. For a first draft this is usually solid: a lot of logic and calculations to shape the data so it can be consumed, for example by connecting Power BI to it later.

Push back: respect the layer order. The most common mistake you will see here is Gold reading from Bronze.

Each layer reads from the previous layer. Silver reads from Bronze. Gold reads from Silver, not from Bronze, and never a mix of both. The code will still run, but mixing layers means you start re-cleaning data in Gold that Silver already cleaned, you do the same work twice, and if the logic changes you have to fix it in two places. In the long run the project becomes complex and fragile. So:
The gold layer must read from the silver tables only, never from bronze. Fix it.

When you are happy, review against the contract:
Review gold.py against contracts.md. Check: every required gold table exists, gold_ naming, reads from silver only, one table per business question. List any issues. Fix it if needed, then recheck.

Step 3: Create and run the pipeline
Prompt:
Create a pipeline that runs gold.py. Target catalog: workspace. Target schema: gold. Plan it first, then create it.

Run it. Watch it go green. Then verify:

Screenshot verifying the changes.

Prompt:
The pipeline finished. Verify against the gold contract: are all the required gold tables in the gold schema? Does each one have the right grain (one row per customer, one row per region per month, etc.)? Verify only.

Open the Catalog yourself and confirm the gold tables are there.

What you should have at the end of Day 4
A gold schema in the catalog, with a description
gold.py with the business tables from the contract, reading from silver only
A pipeline that runs gold.py, completed green
The gold tables loaded in the gold schema
You now have a full Medallion pipeline: Bronze, Silver, Gold.

Day 5: Finalize Your Portfolio Project
What you will do today
This is the last day. In one week you built Bronze, Silver, and Gold. And what matters more, you did not just ask the AI to write the code. You gave it instructions and rules, you ran the pipelines together, you verified the output, and you saw the limits, what can go wrong.

Today you finalize the project and turn it into a portfolio project, then share your story. Three things:

Connect the three pipelines into one job and run it
Audit the whole project with the AI and fix the real issues
Add a README, then sit back and share your story
Open Genie Code in agent mode.

 

Step 1: Connect the pipelines into a job
So far you have a pipeline for each layer, and you have been running them one by one. A job connects those three pipelines in one place, so you can run all three in one go, and later schedule them, for example every day or every hour. That is exactly how it works in real projects: pipelines run in production on a schedule.

Ask the agent to build it:
Create a job that connects the three pipelines in order: the bronze pipeline first, then silver, then gold. Bronze must finish before silver, silver before gold. Plan it first.

When you review the plan, check the order — Bronze, then Silver, then Gold. If it is right:
The order is correct. Go and create the job.

Run the job, or tell the agent to run it. When it runs you should see the run details: start time, end time, duration, success, and green on all three pipelines. You may notice Bronze takes a few extra minutes compared to the others. That is normal — the first run needs time to start the serverless compute and initialize a few things.

Screenshot of verification window

If you want it to run automatically, add a schedule (for example, daily at 6 AM). You can leave it paused for now — the point is that it is there.

Step 2: Audit the whole project
Now review and audit the whole project. You can do this yourself, step by step, or ask the AI:
Read contracts.md and ai_rules.md and do a full audit and health check on the whole project: the structure, the code in all three layers, the schemas, the contract compliance, code quality. Review only, do not change anything. Give me a report.

It will check everything and draft an audit report.
Be careful with the report. Some findings will not be true. So before you act on it:
Review the audit report twice and make sure every finding is actually correct. Remove anything that is wrong.

I can tell you, once I did this, trusted the audit, said "let's go and fix everything", and I destroyed my project. So do not trust everything immediately. After a few iterations you will get a solid list. Then:
Go through the findings one by one. Fix only the real issues, then recheck.

 

Step 3: Add a README
This is your portfolio project, so add a README that explains what it is.
Add a README for the project: what it is, the architecture, the layers and tables, how to run it. Only use numbers you have verified by querying the actual tables. Do not add anything that is not part of the project.

Check the README yourself. Sometimes the numbers make no sense, for example a wrong row count, or it adds things that are not part of your project, which looks like lying. If people see that, it works against you. So verify the numbers, and remove anything that is not real.

 

It is okay if it gets messy
It is totally fine if the AI made a lot of chaos at your end, if your pipelines are not working and you keep getting errors. This is part of the process. You can always delete and try again.
The main goal of this challenge is not to build a Medallion architecture. It is about learning how to control the behavior of the AI: give it context, give it rules, make it plan, review the plan, execute, review the output. With iterations you understand exactly how to make the AI do what you want.
And this is not specific to Genie Code. It is the same for all agentic AIs, like Claude Code and OpenAI Codex. One is smarter than the other, but you always have to learn how to control the behavior.

What you should have at the end of Day 5
A job that runs Bronze, then Silver, then Gold, and finished green
An audit report you reviewed, with the real issues fixed
A README that describes the project, with verified numbers
A portfolio project you can show



