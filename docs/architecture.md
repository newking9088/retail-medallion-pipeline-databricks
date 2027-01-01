# Architecture

The project copies raw tables, cleans them, and builds one table for each business question. Each step is a separate pipeline, so you can find and fix a problem in one layer without touching the others.

![Source tables are copied to bronze, cleaned in silver, and combined into three gold tables](diagrams/architecture.svg)

## Layers

| Layer | Job | Why it is separate |
|---|---|---|
| Bronze | Copy each source table, and record when and from where each row came | If a later rule is wrong, the original rows are still there |
| Silver | Trim text, drop rows that break a rule, and keep the newest version of each customer and order | Every report starts from the same clean rows |
| Gold | Answer one question in each table | Revenue is defined once, as `l_extendedprice * (1 - l_discount)` |

[contracts.md](contracts.md) lists the rules for each layer, and the tests check three of them: what each layer reads, what kind of table it builds, and that each gold table has one row for each key.

## Customers and orders change

The other six tables only receive new rows. Customers and orders can be updated, so silver keeps the row with the latest load time for each key. This is a type 1 slowly changing dimension: the old values are replaced, and the history stays in bronze.

## Two ways to run

![The same pipeline files run on Databricks and on your computer](diagrams/two-ways-to-run.svg)

[`run_local.py`](../run_local.py) replaces two things and leaves the pipeline files alone: the Databricks pipelines module, and the source tables. It rejects a table name that lacks its catalog or schema, because such a name can read the wrong table on Databricks.

| | Databricks | Local |
|---|---|---|
| Tables | Kept in Unity Catalog, and updated with new rows | Held in memory, and built once |
| Quality rules | Counted in the pipeline's event log | Applied as filters |
| Order of the layers | A job with three tasks | A loop |

## From a demo to production

| Need | What to add |
|---|---|
| The same setup in every environment | A Declarative Automation Bundle with the pipelines, job, and schedule |
| To know when something breaks | Alerts on a failed task and on the share of dropped rows |
| To control who reads what | Unity Catalog grants for each schema. Most people need gold only |
