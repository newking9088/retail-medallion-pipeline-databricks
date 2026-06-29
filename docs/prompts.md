# Reusable Prompt Template — Data Ingestion & Medallion Pipelines

A parameterized prompt kit for driving a Databricks coding assistant (Genie Code) through an ingestion / Medallion build **reliably**. It exists because agents do better with small, well-scoped prompts and a fixed loop than with one big "build the pipeline"
request.

**How to use it:** paste the [Guardrails preamble](#0-guardrails-preamble) once at the start of a
session, fill the [placeholders](#1-placeholder-glossary) for the thing you're building, then run
the [four loop-step prompts](#2-the-loop-four-reusable-step-prompts) (Plan → Review plan → Execute
→ Review output) for each [build unit](#3-build-unit-registry). Reuse the same four prompts every time — that is the whole point.

> The loop is **plan → review the plan → execute → review the output**. Never skip the two review
> steps. Most bad agent output comes from skipping them.

---

## 0. Guardrails preamble

> Paste this verbatim at the start of every session, before any build prompt.

```
Read docs/contracts.md and docs/ai_rules.md and follow them as the source of truth for all
schemas, table names, layer rules, and behavior. For everything we do together this session:

API (locked — do not deviate):
- Import the pipelines API as:  from pyspark import pipelines as dp
- NEVER use `import dlt` or any `dlt.*` call. The dlt module is deprecated; use pyspark.pipelines.
- Streaming tables:        @dp.table(...)
- Materialized views:      @dp.materialized_view(...)   (use for Gold aggregations)
- Intermediate views:      @dp.temporary_view()
- CDC target + flow:       dp.create_streaming_table(...) + dp.create_auto_cdc_flow(...)
- Data quality:            @dp.expect_or_drop("name", "<sql condition>")
- Reads:                   spark.read.table("<catalog>.<schema>.<table>")
                           spark.readStream.table("<catalog>.<schema>.<table>")
  Never use dlt.read() / dlt.read_stream().

File locations (locked):
- Pipeline code goes ONLY under ./pipelines/ . Docs go ONLY under ./docs/ .
- Never create or move files outside this project's root folder.
- State the full path of any file before you write it, and wait if it's outside ./pipelines or ./docs.

Behavior (from ai_rules.md — restated so it's not missed):
- Plan before you create anything. Do not act until I approve the plan.
- Stay in scope. Do not refactor, "improve", or touch anything I didn't ask for.
- No OVERWRITE / DELETE / DROP of any file, table, schema, or catalog without my explicit "yes".
- Never report "done" for empty or non-working code. Verify the target actually exists / ran.
- Never put an unverified number in any doc. Every count must come from a real query.
```

---

## 1. Placeholder glossary

Fill these for the unit you're building, then drop them into the step prompts below.

| Placeholder        | Meaning                                                   | Example (this repo)                          |
|--------------------|-----------------------------------------------------------|----------------------------------------------|
| `{PROJECT}`        | Project root folder                                       | `retail-medallion-pipeline-databricks`       |
| `{CATALOG}`        | Unity Catalog catalog                                     | `retail`                                      |
| `{LAYER}`          | `bronze` \| `silver` \| `gold`                            | `bronze`                                      |
| `{SCHEMA}`         | Target schema for the layer                               | `retail.bronze`                               |
| `{SOURCE}`         | Where this layer reads from                               | `samples.tpch` (bronze) / previous layer     |
| `{READS_FROM}`     | The **only** allowed input (previous layer)              | bronze→`samples.tpch`, silver→`retail.bronze`, gold→`retail.silver` |
| `{TABLE_PATTERN}`  | Naming rule for this layer's tables                      | `<source>_raw` / `<source>_clean` / `gold_<question>` |
| `{LAYER_FILE}`     | The pipeline file under `./pipelines/`                   | `bronze.py` / `silver.py` / `gold.py`        |
| `{AUDIT_COLS}`     | Audit columns to add (bronze)                            | `_ingest_ts`, `_source_table`                |
| `{GOAL}`           | One-line goal for the current build unit                 | "create the bronze schema per the contract"  |
| `{PRECONDITIONS}`  | What to check before building                            | "does the schema already exist?"             |
| `{SCOPE}`          | Hard boundary for execution                              | "only the schema — no tables, no pipeline"   |
| `{OUTPUT_PATH}`    | Where this unit's files may be written (from the registry)| `./pipelines/`                              |
| `{CONTRACT_CHECKS}`| The contract assertions to verify after building        | "naming, reads-from, audit cols, append-only"|

> To reuse this kit for a different project, change only the **example column** values — the step
> prompts and guardrails stay the same.

---

## 2. The loop — four reusable step prompts

Run these in order for **each** build unit. Each is intentionally small. Substitute the
placeholders before sending.

### STEP A — Plan (create nothing yet)
```
Read docs/contracts.md and docs/ai_rules.md. The goal is to {GOAL}.
Before writing or creating anything, produce a numbered plan.
Start by verifying preconditions: {PRECONDITIONS}.
Flag any contract conflicts, missing items, or risks you see.
Do not create or change anything yet — plan only.
```

### STEP B — Review the plan
```
Review your own plan. Find weaknesses, missing items, contract violations, and risks,
worst first (things that break a run or violate the contract before style/polish).
Return an improved numbered plan.
```

### STEP C — Execute
```
The plan is approved. Execute it now.
Use the locked API from the preamble (from pyspark import pipelines as dp; never dlt).
Write files only under {OUTPUT_PATH} — state each file's full path before writing it.
Stay strictly in scope: {SCOPE}. Do not start the next build unit or the next layer.
```

### STEP D — Review the output
```
Go through each step of the plan and confirm it actually happened — do not assume success.
Verify against the contract: {CONTRACT_CHECKS}.
List anything missing or wrong (worst first). If something is broken, fix only that, then recheck.
When everything checks out, stop.
```

> After STEP D, **also verify yourself** in the Catalog / UI — don't trust the agent's word.

---

## 3. Build-unit registry

For each layer, build these units **in order**, running the four steps on each. Fill the
placeholders from the row, then run STEP A→D.

| Unit            | `{GOAL}`                                              | `{OUTPUT_PATH}` | `{SCOPE}`                          | `{CONTRACT_CHECKS}` |
|-----------------|-------------------------------------------------------|-----------------|------------------------------------|---------------------|
| **Schema**      | create `{SCHEMA}` with a description                  | (catalog)       | only the schema                    | schema exists + has a description |
| **Layer code**  | write `pipelines/{LAYER_FILE}` per the contract       | `./pipelines/`  | only `{LAYER_FILE}`                | naming `{TABLE_PATTERN}`, reads from `{READS_FROM}` only, correct dataset type, DQ + CDC where required |
| **Pipeline**    | create a pipeline running `{LAYER_FILE}` → `{SCHEMA}` | (workspace)     | only this layer's pipeline         | default catalog `{CATALOG}` + default schema `{LAYER}` (never `default`), serverless, points at `./pipelines/{LAYER_FILE}`; after run, tables landed in `{SCHEMA}` not `{CATALOG}.default` |
| **Job**         | chain the pipelines bronze→silver→gold                | (workspace)     | only the job                       | order bronze→silver→gold, `ALL_SUCCESS`, each depends on the prior |
| **README**      | write `README.md` from verified numbers only          | `./` or `./docs/`| only the README                   | every number came from a real query; nothing not in the project |

### Per-layer code specifics to put in `{GOAL}` for the **Layer code** unit

- **Bronze** — one table per source table, named `{TABLE_PATTERN}` (`<source>_raw`). Keep every
  source column as-is (no casts/filters/joins/aggregations). Add audit cols `{AUDIT_COLS}`
  (`_ingest_ts = current_timestamp()`, `_source_table = "<fqn>"`). Streaming tables, append-only
  (`@dp.table` + `spark.readStream.table`).
- **Silver** — one `<source>_clean` per bronze table, reads from `retail.bronze` only. Trim
  strings, cast types, drop invalid rows. **State-tracking tables** (`customer`, `orders`) use
  Auto CDC (`dp.create_streaming_table` + `dp.create_auto_cdc_flow`, SCD-1, keyed on PK, sequenced
  by `_ingest_ts`) — no full rebuild, no window-function dedup. **Detail/reference tables** are
  streaming tables with `@dp.expect_or_drop` on key fields (not-null keys, valid ranges).
- **Gold** — one table per business question, reads from `retail.silver` **only** (never bronze,
  never source). Use `@dp.materialized_view` for aggregations. Each table's grain documented in its
  comment. Revenue defined consistently as `sum(l_extendedprice * (1 - l_discount))`.

---

## 4. Push-back snippets

When STEP D (or your own check) finds the agent went wrong, these correct the most common
mistakes. Each is a positive instruction ("do X"), which works better than "don't do Y".

- **Deprecated API crept in:**
  ```
  This uses the deprecated dlt API. Rewrite it to use `from pyspark import pipelines as dp` and the
  dp.* equivalents (@dp.table, @dp.materialized_view, dp.create_auto_cdc_flow, @dp.expect_or_drop).
  ```
- **File created outside the project:**
  ```
  That path is outside the project. Pipeline code lives only under ./pipelines/. Recreate it there
  and remove the stray file (after confirming with me).
  ```
- **Gold reading from the wrong layer:**
  ```
  The Gold layer must read from retail.silver only, never from bronze or the source. Fix it.
  ```
- **Wrong CDC choice for a state-tracking table:**
  ```
  We're on silver — we don't build fact tables here. `orders` tracks state, so it must use Auto CDC
  per the contract, not a full rebuild and not a window-function dedup. Fix it.
  ```
- **Low-quality / copy-pasted logic, and you're unsure of best practice:**
  ```
  Research the internet for the best practices for the {LAYER} layer this year, only from trusted
  sources. Compare them to pipelines/{LAYER_FILE} and list the issues. Then fix the findings and recheck.
  ```
- **Auditing the whole project (do this carefully — a bad audit can wreck the project):**
  ```
  Read docs/contracts.md and docs/ai_rules.md and do a full audit of the project — structure, all
  three layers, schemas, contract compliance, code quality. Review only, change nothing. Give a report.
  ```
  Then, before acting on it:
  ```
  Review the audit report twice and confirm every finding is actually correct. Remove anything
  wrong. Then fix only the real issues, one by one, and recheck after each.
  ```

---

## Appendix — the mindset

Senior engineers plan before they code; the same discipline makes agents reliable. The point of
this kit is **not** the Medallion architecture — it's learning to control the agent: give it
context, give it rules, make it plan, review the plan, execute, review the output. It's okay if it
gets messy; you can always delete and try again. The loop is what transfers to any agent and any
pipeline.
