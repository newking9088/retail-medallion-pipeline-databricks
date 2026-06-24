# Retail Analytics: Medallion Architecture Data Pipeline

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)](https://databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8?style=flat&logo=delta&logoColor=white)](https://delta.io)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)](https://python.org)

## Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [Key Metrics](#key-metrics)
- [Technologies](#technologies)
- [Project Structure](#project-structure)
- [Features](#features)
- [Data Quality](#data-quality)
- [Pipeline Configuration](#pipeline-configuration)
- [Setup & Usage](#setup--usage)
- [Results & Insights](#results--insights)
- [Lessons Learned](#lessons-learned)
- [Future Enhancements](#future-enhancements)

---

## Overview

A production-grade data engineering project implementing a **3-tier Medallion Architecture** (Bronze → Silver → Gold) on Databricks to process and analyze retail transaction data. The pipeline transforms raw TPCH data through multiple layers of refinement, culminating in business-ready analytics tables that power data-driven decision making.

**Processing Scale:** 43+ million records across 8 source tables

**Business Value:** Enables revenue analysis, customer segmentation, and product performance tracking across global retail operations

### What This Project Demonstrates

* **Enterprise Data Architecture** - Industry-standard medallion pattern  
* **Data Quality Engineering** - 17 validation rules + SCD Type 1 CDC  
* **Scalable Processing** - Databricks serverless with Photon acceleration  
* **Production Orchestration** - Multi-task job with dependency management  
* **Modern Data Stack** - Delta Lake, Unity Catalog, streaming pipelines  

---

## Architecture

### Medallion Architecture Flow

```
┌──────────────────────────────────────────────────────────────────┐
│                         SOURCE DATA                              │
│                      samples.tpch (8 tables)                     │
│              30M+ transactions, 750K customers                   │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│  BRONZE LAYER - Raw Data Landing Zone (retail.bronze)           │
│  ══════════════════════════════════════════════════════════════  │
│  • 8 streaming tables (append-only)                             │
│  • Preserves all source columns unchanged                        │
│  • Adds audit columns: _ingest_ts, _source_table                │
│  • Total: 43,299,825 rows                                        │
│                                                                  │
│  Tables: customer_raw, lineitem_raw, nation_raw, orders_raw,   │
│          part_raw, partsupp_raw, region_raw, supplier_raw       │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│  SILVER LAYER - Clean & Conformed (retail.silver)               │
│  ══════════════════════════════════════════════════════════════  │
│  • 8 clean tables with data quality enforcement                 │
│  • String trimming, type validation, deduplication              │
│  • Auto CDC for customer & orders (SCD Type 1)                  │
│  • 17 data quality expectations across 6 tables                 │
│  • Total: 43,299,825 rows (100% pass-through)                   │
│                                                                  │
│  Tables: customer_clean, lineitem_clean, nation_clean,          │
│          orders_clean, part_clean, partsupp_clean,              │
│          region_clean, supplier_clean                            │
└────────────────────────────┬─────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────┐
│  GOLD LAYER - Business Analytics (retail.gold)                  │
│  ══════════════════════════════════════════════════════════════  │
│  • 3 aggregated business tables                                 │
│  • Optimized for BI tools & analytics                           │
│  • Pre-calculated metrics and KPIs                              │
│  • Total: 1,500,389 rows                                         │
│                                                                  │
│  1. gold_monthly_revenue_by_region (400 rows)                   │
│     → Revenue trends across 5 regions, 80 months                │
│                                                                  │
│  2. gold_customer_lifetime_value (499,989 rows)                 │
│     → Customer segmentation & LTV analysis                       │
│                                                                  │
│  3. gold_top_products (1,000,000 rows)                          │
│     → Product performance rankings                               │
└──────────────────────────────────────────────────────────────────┘
```

### Pipeline Orchestration

```
Job: medallion_pipeline_orchestration

  ┌─────────────────┐
  │ run_bronze      │
  │  pipeline       │
  └────────┬────────┘
           │ depends_on
           ▼
  ┌─────────────────┐
  │ run_silver      │
  │  pipeline       │
  └────────┬────────┘
           │ depends_on
           ▼
  ┌─────────────────┐
  │ run_gold        │
  │  pipeline       │
  └─────────────────┘

Condition: ALL_SUCCESS (sequential execution)
```

---

## Key Metrics

### Data Volume

| Layer | Tables | Total Rows | Description |
|-------|--------|------------|-------------|
| **Bronze** | 8 | 43,299,825 | Raw ingestion layer |
| **Silver** | 8 | 43,299,825 | Clean, validated data |
| **Gold** | 3 | 1,500,389 | Business aggregations |
| **Total** | **19** | **88,100,039** | End-to-end pipeline |

### Business Insights

#### Revenue Analysis
- **Total Revenue Processed:** $1.09 trillion
- **Time Period:** 80 months (Jan 1992 - Aug 1998)
- **Geographic Coverage:** 5 global regions
- **Avg Monthly Revenue per Region:** $2.72 billion

**Top 3 Revenue Regions:**
1. **EUROPE** - $218.95B (20.1%)
2. **MIDDLE EAST** - $218.77B (20.1%)
3. **ASIA** - $218.45B (20.0%)

#### Customer Analytics
- **Total Active Customers:** 499,989
- **Average Customer LTV:** $2.18M
- **Average Orders per Customer:** 15
- **Customer Retention:** 66.7% (of 750K registered)

**Customer Segmentation:**
* **Premium (>$100K):** 499,917 customers (99.99%)
* **Standard ($50K-$100K):** 52 customers
* **Basic (<$50K):** 20 customers

**Top Customer:**
- Customer #000721180: $6.88M revenue, 38 orders, $181K avg order value

#### Product Performance
- **Total Products:** 1,000,000 SKUs
- **Total Units Sold:** 765 million units
- **Avg Revenue per Product:** $1.09M
- **Avg Units per Product:** 765 units

**Top Product:**
- "thistle blanched almond ivory white" - $2.92M revenue

---

## Technologies

### Core Stack

| Technology | Purpose |
|------------|----------|
| **Databricks** | Unified data analytics platform |
| **Apache Spark** | Distributed data processing engine |
| **Delta Lake** | ACID transactions, time travel, schema evolution |
| **Unity Catalog** | Unified governance for data & AI assets |
| **Python** | Pipeline development (PySpark) |
| **SQL** | Data transformation & analytics |

### Databricks Features

- **Serverless Compute** - Auto-scaling, zero-ops infrastructure
- **Photon Engine** - 3x faster query performance
- **Delta Live Tables** - Declarative ETL framework
- **Auto CDC** - Change Data Capture with SCD Type 1
- **Jobs Orchestration** - Multi-task workflow management
- **Streaming Tables** - Real-time data ingestion

---

## Project Structure

```
retail-medallion-pipeline-databricks/
├── README.md                          # This file
├── pipelines/                          # Pipeline source code
│   ├── bronze.py                       # Bronze layer ingestion (8 tables)
│   ├── silver.py                       # Silver layer transformations (8 tables)
│   └── gold.py                         # Gold layer aggregations (3 tables)
├── scripts/                            # Utility scripts
│   └── metrics_for_readme.ipynb        # Metrics collection notebook
└── docs/                               # Documentation
    ├── contracts.md                    # Data contracts & schema definitions
    └── ai_rules.md                     # Development guidelines
```

### File Details

#### `pipelines/bronze.py`
- **Lines of Code:** 151
- **Function:** Ingests raw data from `samples.tpch`
- **Pattern:** Streaming tables with audit columns
- **Tables Created:** 8 raw tables

#### `pipelines/silver.py`
- **Lines of Code:** 228
- **Function:** Data cleansing and quality enforcement
- **Pattern:** Streaming + Auto CDC (SCD Type 1)
- **Data Quality:** 17 expectations + 2 CDC flows

#### `pipelines/gold.py`
- **Lines of Code:** 132
- **Function:** Business aggregations and analytics
- **Pattern:** Batch materialized views
- **Tables Created:** 3 business tables

---

## Features

### 1. Robust Data Quality Framework

**17 Data Quality Expectations across Silver Layer:**

- **lineitem_clean** (6 checks)
  - Valid order key & line number
  - Positive quantity
  - Non-negative price
  - Discount between 0-1
  - Non-negative tax

- **part_clean** (3 checks)
  - Valid part key
  - Non-negative retail price
  - Positive size

- **supplier_clean** (1 check)
  - Valid supplier key

- **partsupp_clean** (4 checks)
  - Valid part & supplier keys
  - Non-negative availability
  - Non-negative supply cost

- **nation_clean** (2 checks)
  - Valid nation & region keys

- **region_clean** (1 check)
  - Valid region key

### 2. Change Data Capture (CDC)

**Auto CDC with SCD Type 1** for dimension tables:
- `customer_clean` - Keyed on `c_custkey`, sequenced by `_ingest_ts`
- `orders_clean` - Keyed on `o_orderkey`, sequenced by `_ingest_ts`

**Benefits:**
- Automatic deduplication
- Latest record wins (Type 1)
- Maintains referential integrity

### 3. Performance Optimizations

* **Serverless Compute** - Auto-scaling based on workload
* **Photon Acceleration** - Up to 3x faster queries
* **Streaming Processing** - Low-latency data ingestion (Bronze/Silver)
* **Batch Aggregations** - Optimized for analytics (Gold)
* **Delta Lake** - Fast reads with data skipping

### 4. Governance & Security

- **Unity Catalog Integration** - Centralized metadata & access control
- **Schema Descriptions** - All layers documented
- **Audit Columns** - Full lineage tracking (`_ingest_ts`, `_source_table`)
- **Data Contracts** - Enforced schema definitions

---

## Data Quality

### Validation Results

| Layer | Input Rows | Output Rows | Pass Rate | Quality Checks |
|-------|-----------|-------------|-----------|----------------|
| **Bronze → Silver** | 43,299,825 | 43,299,825 | 100% | 17 expectations |
| **Silver → Gold** | 43,299,825 | 1,500,389 | Aggregated | Business rules |

### Data Quality Approach

1. **Bronze Layer** - No rejection, accept all data
2. **Silver Layer** - Enforce quality with `expect_or_drop`
3. **Gold Layer** - Business logic validation
4. **Continuous Monitoring** - Pipeline metrics & alerts

---

## Pipeline Configuration

### Bronze Pipeline

```yaml
Name: bronze_pipeline
ID: 859a22e3-3b12-4c95-bb2b-d08b8ada93a4
Target: retail.bronze
Compute: Serverless
Photon: Enabled
Libraries:
  - /Workspace/.../pipelines/bronze.py
```

### Silver Pipeline

```yaml
Name: silver_pipeline
ID: e6ab4e93-8099-44d3-babd-07de23ef324d
Target: retail.silver
Compute: Serverless
Photon: Enabled
Libraries:
  - /Workspace/.../pipelines/silver.py
```

### Gold Pipeline

```yaml
Name: gold_pipeline
ID: ff56c3a1-ab6b-4108-a1d1-dcef99fb85b9
Target: retail.gold
Compute: Serverless
Photon: Enabled
Libraries:
  - /Workspace/.../pipelines/gold.py
```

### Orchestration Job

```yaml
Name: medallion_pipeline_orchestration
ID: 826882477782793
Format: MULTI_TASK
Max Concurrent Runs: 1
Queue: Enabled
Performance Target: PERFORMANCE_OPTIMIZED

Tasks:
  1. run_bronze_pipeline
     - Pipeline: bronze_pipeline
     - Dependencies: None
  
  2. run_silver_pipeline
     - Pipeline: silver_pipeline
     - Dependencies: [run_bronze_pipeline]
  
  3. run_gold_pipeline
     - Pipeline: gold_pipeline
     - Dependencies: [run_silver_pipeline]
```

---

## Setup & Usage

### Prerequisites

- Databricks Workspace (AWS/Azure/GCP)
- Unity Catalog enabled
- Access to `samples.tpch` dataset
- Serverless compute enabled

### Deployment Steps

1. **Clone the repository structure** in Databricks workspace:
   ```
   /Workspace/Users/<your-email>/DE-with-Genie/
   ```

2. **Create Unity Catalog schemas:**
   ```sql
   CREATE SCHEMA IF NOT EXISTS retail.bronze 
   COMMENT 'Bronze layer: raw, append-only landing zone';
   
   CREATE SCHEMA IF NOT EXISTS retail.silver 
   COMMENT 'Silver layer: clean, conformed data';
   
   CREATE SCHEMA IF NOT EXISTS retail.gold 
   COMMENT 'Gold layer: business-ready analytics';
   ```

3. **Create Delta Live Tables pipelines:**
   - Create `bronze_pipeline` pointing to `pipelines/bronze.py`
   - Create `silver_pipeline` pointing to `pipelines/silver.py`
   - Create `gold_pipeline` pointing to `pipelines/gold.py`
   - Enable Serverless & Photon for all

4. **Create orchestration job:**
   - Create multi-task job with 3 pipeline tasks
   - Configure dependencies: bronze → silver → gold
   - Set `run_if: ALL_SUCCESS`

5. **Run the pipeline:**
   ```bash
   # Via Databricks UI
   Jobs → medallion_pipeline_orchestration → Run Now
   
   # Or via CLI
   databricks jobs run-now <job-id>
   ```

### Execution Time

- **Bronze Layer:** ~2-3 minutes (streaming ingestion)
- **Silver Layer:** ~3-5 minutes (CDC + quality checks)
- **Gold Layer:** ~2-4 minutes (aggregations)
- **Total End-to-End:** ~7-12 minutes

---

## Results & Insights

### What the Data Reveals

1. **Revenue Distribution is Balanced**
   - Top 3 regions account for 60.2% of revenue
   - No single region dominates (all ~20% each)
   - Indicates healthy geographic diversification

2. **High-Value Customer Base**
   - 99.99% of customers are Premium tier (>$100K LTV)
   - Average LTV of $2.18M indicates B2B or enterprise sales
   - Low customer count (500K) but high value suggests wholesale/distribution model

3. **Customer Engagement**
   - 250K customers (33.3%) never placed orders
   - Opportunity for activation campaigns
   - Active customers average 15 orders (good retention)

4. **Product Catalog Scale**
   - 1M SKUs with average revenue of $1.09M each
   - Large catalog suggests multi-category retail
   - Consistent sales across products (avg 765 units each)

### Business Applications

- **BI Dashboards:** Connect Tableau/Power BI to gold layer
- **ML Features:** Customer LTV for churn prediction
- **Operational Reports:** Daily revenue & inventory tracking
- **Executive KPIs:** Regional performance, top customers

---

## Lessons Learned

### Technical Insights

1. **Delta Live Tables Best Practices**
   - Use `dp` (pipelines) instead of deprecated `dlt` API
   - Auto CDC simplifies SCD implementation dramatically
   - Streaming tables for append-only, CDC for changing dimensions

2. **Performance Optimization**
   - `.withColumns()` is faster than chaining `.withColumn()`
   - Serverless eliminates cluster management overhead
   - Photon accelerates aggregations significantly

3. **Data Quality**
   - `expect_or_drop` prevents bad data from propagating
   - Always validate business logic in gold layer
   - Audit columns enable complete data lineage

4. **Orchestration**
   - Multi-task jobs with `ALL_SUCCESS` ensure data consistency
   - Queue enables sequential execution without manual scheduling
   - Pipeline tasks automatically handle incremental updates

### Design Decisions

* **Chose Auto CDC over manual deduplication** - Less code, better performance  
* **Serverless over fixed clusters** - Lower cost, zero ops overhead  
* **Unity Catalog for governance** - Central metadata, fine-grained access control  
* **Medallion architecture** - Clear separation of concerns, reusable layers  

---

## Future Enhancements

### Short-term (Next Sprint)

- [ ] Add scheduled trigger (daily 8 AM)
- [ ] Configure email/Slack alerts on failures
- [ ] Add data quality metrics dashboard
- [ ] Implement table-level monitoring

### Medium-term (Next Quarter)

- [ ] Add more gold tables:
  - Customer churn prediction features
  - Inventory turnover metrics
  - Supplier performance analysis
- [ ] Implement Z-ordering on gold tables
- [ ] Add Liquid Clustering for partitioning
- [ ] Create Lakeview dashboards

### Long-term (Future Quarters)

- [ ] Add streaming endpoints for real-time queries
- [ ] Implement ML models for:
  - Demand forecasting
  - Customer lifetime value prediction
  - Product recommendation engine
- [ ] Add data quality ML (anomaly detection)
- [ ] Migrate to Declarative Automation Bundles (DABs)
- [ ] Add CI/CD with automated testing

---

## Contact

**Author:** Raj Paudel

**LinkedIn:** linkedin.com/in/nawarajpaudel

**GitHub:** github.com/newking9088

---

## License

This project is for portfolio demonstration purposes.

---

## Acknowledgments

- **TPCH Dataset:** Standard benchmark dataset for database performance testing
- **Databricks Community:** For excellent documentation and best practices
- **Delta Lake:** Open-source storage layer that makes this architecture possible

---

**If you found this project helpful, please consider starring the repository!**

---

*Last Updated: June 2026*
