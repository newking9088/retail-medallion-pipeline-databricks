# Drop rows that break a rule

Status: accepted. Written down on December 31, 2026, for a design from June 2026.

## Context

A row with no key cannot be joined, and a negative price makes revenue wrong. The pipeline must do something with such rows.

## Options

| Option | Result |
|---|---|
| Stop the run | Nothing wrong is published. One bad row blocks every report |
| Keep the row and count it | No data is lost. Every report must remember to exclude it |
| **Drop the row and count it** | Chosen |
| Move the row to a separate table | Best for finding causes. More tables to run, for data that has no bad rows today |

## Decision

Each of the 17 rules in silver drops the rows that break it. Bronze still has them.

## Consequences

- Reports are complete for valid rows, and stay available.
- A source that suddenly sends many bad rows makes totals too low without an error. An alert on the share of dropped rows is needed before real use.
- The source data is clean, so the rules are tested with rows that are broken on purpose.
