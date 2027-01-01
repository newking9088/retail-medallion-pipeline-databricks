# Build three layers, each reading only the one before

Status: accepted. Written down on December 31, 2026, for a design from June 2026.

## Context

Analysts need tables they can trust. The source has eight tables, no quality guarantee, and rows that change.

## Options

| Option | Result |
|---|---|
| One job from source to report | Less to run. A wrong rule means reading the source again, and each report cleans data its own way |
| Two layers: raw and report | Cleaning and business logic mix, so reports can disagree |
| **Three layers: bronze, silver, gold** | Chosen |

## Decision

Bronze copies the source. Silver reads only bronze and cleans it. Gold reads only silver and answers questions. Every table is read by its full name.

## Consequences

- A wrong rule is fixed by rebuilding silver and gold from bronze.
- The detail rows are stored twice, in bronze and silver.
- A test fails if a layer reads any other layer. Before it was added, gold read tables by short names, which can find the wrong table.
