# Changelog

Changes you would notice as someone who uses this project. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Unreleased

### Added

- `run_local.py`, which runs the three pipelines on your computer without Databricks
- Tests for the results, for each of the 17 quality rules, and for the contract
- An architecture page, decision records, a deployment guide, CI, and a license

### Fixed

- Gold tables are materialized views, as the contract requires. They were streaming tables
- Gold reads tables by their full names, so it cannot read a table from another catalog
- The local run uses the installed PySpark when `SPARK_HOME` points to another Spark. It stopped with an error if that folder was missing
- The tests pass on Windows. Spark could not find the Python that it needed

### Removed

- Business conclusions drawn from generated benchmark data, and the IDs of a workspace
