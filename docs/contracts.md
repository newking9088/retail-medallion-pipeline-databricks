# Layer Contracts

The engineering rules for this Medallion pipeline. The AI reads this file before writing or changing any pipeline code. You enforce it when you verify the output.

Source data: `samples.tpch` — 8 tables: `customer`, `orders`, `lineitem`, `part`, `supplier`, `partsupp`, `nation`, `region`.
Catalog: `retail`. One schema per layer: `bronze`, `silver`, `gold`. Every schema has a description.

---

## Engineering standards (locked)

These apply to every layer. They are here because of real failures we have seen: deprecated APIs, files written outside the project, bare (non-qualified) table names that read the wrong data, and layers reading the wrong source.

**API — use the modern pipelines module only.**
- `from pyspark import pipelines as dp`. Never `import dlt` or any `dlt.*` call (deprecated).
- Streaming tables: `@dp.table`. Materialized views: `@dp.materialized_view`. Intermediate: `@dp.temporary_view`.
- CDC: `dp.create_streaming_table` + `dp.create_auto_cdc_flow`. Data quality: `@dp.expect_or_drop`.
- Read with `spark.read.table(...)` / `spark.readStream.table(...)` — never `dlt.read()` / `dlt.read_stream()`.

**Dataset type per layer — do not mix these up.**

| Layer  | Dataset type                                   | How to build it                                  |
|--------|------------------------------------------------|--------------------------------------------------|
| Bronze | streaming table, append-only                   | `@dp.table` + `spark.readStream.table(...)`      |
| Silver | streaming table (row-level), or Auto CDC (state tables) | `@dp.table` / `dp.create_auto_cdc_flow`  |
| Gold   | materialized view (aggregations)               | `@dp.materialized_view`                          |

Gold tables are pre-computed aggregations served to BI, not streaming ingestion — they must be materialized views, not streaming tables.

**Fully-qualified table names — always three levels.** Reference every table as `catalog.schema.table` (e.g. `retail.silver.orders_clean`). Never a bare `schema.table` or `table`: it resolves against the session's default catalog and can silently read the wrong data.

**Determinism / idempotency.** Re-running any pipeline must produce the same tables. Aggregations must be deterministic; CDC is sequenced by `_ingest_ts`. Never key, partition, or join on `current_timestamp()`.

**File layout.** Pipeline code lives only under `pipelines/`; docs only under `docs/`. Never write files outside the project root.

---

## Naming (locked)

| Layer  | Schema             | Table name pattern  | Example                          |
|--------|--------------------|---------------------|----------------------------------|
| Bronze | `retail.bronze` | `<source>_raw`      | `orders_raw`                     |
| Silver | `retail.silver` | `<source>_clean`    | `orders_clean`                   |
| Gold   | `retail.gold`   | `gold_<question>`   | `gold_customer_lifetime_value`   |

A Bronze table never lives in `silver` or `gold`. A Silver table never lives in `bronze` or `gold`. A Gold table never lives in `bronze` or `silver`.

### Where tables land (locked)

The hierarchy is always three levels: `catalog.schema.table` → `retail.<layer>.<table>`. A table must be created **inside its layer schema**, never in `retail.default`.

How publishing resolves: a dataset defined with a bare name (`@dp.table(name="customer_raw")`) publishes to the **pipeline's default catalog and schema**. So:

- Each pipeline sets its default catalog to `retail` and its default (target) schema to its own layer — `bronze`, `silver`, or `gold`. The Bronze pipeline's default schema is `bronze`, and so on. It is never left as `default`.
- If you cannot guarantee the pipeline default schema, fully-qualify the dataset name in code instead — `@dp.table(name="retail.bronze.customer_raw")` — so the table lands in the right schema regardless of pipeline configuration. Databricks recommends fully-qualified identifiers for any target other than the pipeline default.
- After every run, verify each table resolves to `retail.<layer>.<table>` and that **nothing landed in `retail.default`**. A table in `retail.default` is a contract violation, not an acceptable fallback.

---

## Bronze — `retail.bronze`

What it is: a raw, append-only landing zone. A faithful copy of the source, plus a couple of audit columns. No interpretation.

Rules:
- One Bronze table per source table. 8 tables total.
- Keep every source column exactly as it is. No renames, no casts, no filters, no joins, no aggregations.
- Add exactly two audit columns:
  - `_ingest_ts` — `current_timestamp()` at load time
  - `_source_table` — the fully qualified source name, e.g. `samples.tpch.orders`
- Append-only. Bronze tables are streaming tables; rows are added, never updated or rewritten.

---

## Silver — `retail.silver`

What it is: a clean, conformed copy of Bronze. Still detail grain — no business logic, no KPIs.

Rules:
- One Silver table per Bronze table, named `<source>_clean`.
- Reads from `retail.bronze` only, by fully-qualified name. Never from `samples.tpch`.
- Clean up: trim strings, cast columns to sensible types, drop rows that fail basic validity.
- Carry the audit columns (`_ingest_ts`, `_source_table`) through from Bronze so lineage is preserved.
- Tables that change over time — `customer` and `orders` — are loaded incrementally with **Auto CDC** (SCD type 1, keyed on the primary key, sequenced by `_ingest_ts`). Do not rebuild them from scratch each run, and do not dedup them with a window function — Auto CDC handles that.
- Detail and reference tables — `lineitem`, `part`, `supplier`, `partsupp`, `nation`, `region` — are streaming tables with **data quality expectations** on their key fields: not-null keys, valid ranges (e.g. `l_quantity > 0`, `l_discount` between 0 and 1), non-negative amounts. Rows that fail are dropped.

---

## Gold — `retail.gold`

What it is: business-ready tables, one per business question, shaped for analytics and BI.

Rules:
- Built as **materialized views** (`@dp.materialized_view`), not streaming tables.
- Reads from `retail.silver` only, by fully-qualified name (`retail.silver.<table>_clean`). Never from `retail.bronze`, never from `samples.tpch`. Never a mix of layers.
- One table per business question. Each table's grain is fixed and documented in its comment, and is **unique** — exactly one row per grain key (e.g. one row per customer, one row per region per month). No duplicate keys.
- Revenue is defined consistently everywhere as `sum(l_extendedprice * (1 - l_discount))`.

Required Gold tables:

| Table                              | Grain                          | Question it answers                                              |
|------------------------------------|--------------------------------|------------------------------------------------------------------|
| `gold_monthly_revenue_by_region`   | one row per region per month   | How much revenue did each region make each month?                |
| `gold_customer_lifetime_value`     | one row per customer           | Per customer: total orders, total revenue, average order value, first and last order date, and a value segment |
| `gold_top_products`                | one row per product            | Per product: total revenue, total quantity, order count, and a revenue rank |

If `gold.py` is missing any of these three tables, Gold is not done.

---

## Pipelines and the job

- One pipeline per layer. Each pipeline runs that layer's file (`bronze.py`, `silver.py`, `gold.py`) and targets that layer's schema in the `retail` catalog. Serverless compute.
- One job that runs the three pipelines in order: Bronze, then Silver, then Gold. Bronze must finish before Silver starts; Silver before Gold. The job can be scheduled (e.g. daily).
