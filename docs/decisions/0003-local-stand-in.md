# Run the same files locally with a stand-in

Status: accepted, December 31, 2026

## Context

The pipelines ran only on Databricks. A visitor could not run them, CI could not test them, and two breaks of the project's own contract went unnoticed: gold used streaming tables and short table names.

## Options

| Option | Result |
|---|---|
| Test on a Databricks workspace | The real thing. It needs an account, a secret in CI, and money |
| Write a second, plain Spark version for tests | It can pass while the real files are wrong |
| **Run the real files with a stand-in for the pipelines module** | Chosen |

## Decision

`run_local.py` provides the few functions that the files use, builds each table as a batch, and generates TPC-H data with DuckDB.

## Consequences

- Anyone can run the project, and CI tests every change.
- The stand-in is about 100 lines to maintain. A pipeline that uses a new Databricks feature needs it added there.
- Streaming, incremental loads, and permissions are still tested only on Databricks.
