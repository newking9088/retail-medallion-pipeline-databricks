# Retail data pipeline on Databricks

Turns eight raw retail tables into three that answer business questions: revenue by region and month, the value of each customer, and the ranking of each product. Bad rows are dropped by named rules on the way, and every layer follows a [written contract](docs/contracts.md).

It is built for Databricks, and the same pipeline files also run on your computer.

![Source tables are copied to bronze, cleaned in silver, and combined into three gold tables](docs/diagrams/architecture.svg)

## Run it on your computer

You need [uv](https://docs.astral.sh/uv/) and Java 17 or 21. You do not need a Databricks account.

```bash
git clone https://github.com/newking9088/retail-medallion-pipeline-databricks.git
cd retail-medallion-pipeline-databricks
uv run python run_local.py
```

It generates a small copy of the data, runs bronze, silver, and gold, and prints the row counts and the first rows of two gold tables. The first run downloads Spark, about 450 MB. For more data, add `--scale 0.1`.

## Run it on Databricks

Follow [Deploying to Databricks](docs/deploying.md).

## Results

| | On Databricks | On your computer |
|---|---|---|
| Source | `samples.tpch` | TPC-H data from DuckDB, scale 0.01 |
| Rows in bronze | 43,299,825 | 86,805 |
| Rows dropped by a quality rule | 0 | 0 |
| Gold tables | 3 | 3 |

The Databricks figures were recorded in June 2026 and need a workspace to repeat. They come from before the gold tables became materialized views, a change that has not been run on Databricks yet ([#4](../../issues/4)).

The source data is clean, so no rule drops a row. To show that the rules work, the [tests](tests/test_pipelines.py) add a bad row for each of the 17 rules and check that it is dropped.

## Design choices

| Choice | Instead of | Record |
|---|---|---|
| Three layers, each reading only the one before | One job from source to report | [0001](docs/decisions/0001-three-layers.md) |
| Drop rows that break a rule, and count them | Stopping the run, or keeping the rows with a flag | [0002](docs/decisions/0002-drop-bad-rows.md) |
| Run the same files locally with a stand-in | A second version of the code for tests | [0003](docs/decisions/0003-local-stand-in.md) |

[Architecture](docs/architecture.md) explains how the parts fit together.

## Limits

- The data is TPC-H, a generated benchmark. Its revenue and customers say nothing about a real business.
- The local run builds each table once. It does not test streaming, incremental loads, or Unity Catalog permissions.
- Nothing sends an alert when a run fails or a rule drops many rows.
- The job has no schedule, and its settings are entered by hand.

The [open issues](../../issues) track the last three.

## Files

| Path | What it is |
|---|---|
| `pipelines/` | The three pipelines |
| `run_local.py` | The local runner |
| `tests/` | Checks of the results, the rules, and the contract |
| `docs/contracts.md` | What each layer may contain |
| `docs/ai_rules.md`, `docs/prompts.md` | The rules and prompts used to build the pipelines with a coding assistant |
| `scripts/metrics_for_readme.py` | The Databricks notebook that counted the rows |

See [Contributing](CONTRIBUTING.md), [how I run this repository](docs/how-i-work.md), the [changelog](CHANGELOG.md), and the [security policy](SECURITY.md). Licensed under the [MIT license](LICENSE).
