# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,README Metrics Collection
# MAGIC %md
# MAGIC # README Metrics Collection
# MAGIC ## Medallion Architecture: Bronze → Silver → Gold
# MAGIC
# MAGIC This notebook collects comprehensive metrics for the project README.md. All metrics are based on actual data volumes and pipeline outputs.
# MAGIC
# MAGIC **Project:** TPCH Retail Data Processing  
# MAGIC **Architecture:** 3-tier medallion (Bronze/Silver/Gold)  
# MAGIC **Catalog:** retail  
# MAGIC **Compute:** Databricks Serverless with Photon

# COMMAND ----------

# DBTITLE 1,Section 1: Table Inventory
# MAGIC %md
# MAGIC ## 1. Table Inventory
# MAGIC Count of tables created across all three layers.

# COMMAND ----------

# DBTITLE 1,Table counts by layer
# Count tables in each schema
layers = [
    ('Bronze', 'retail.bronze'),
    ('Silver', 'retail.silver'),
    ('Gold', 'retail.gold')
]

results = []
for layer, schema in layers:
    tables = spark.sql(f"SHOW TABLES IN {schema}").filter("NOT tableName LIKE '%tmp%'")
    count = tables.count()
    results.append((layer, schema, count))

import pandas as pd
df = pd.DataFrame(results, columns=['Layer', 'Schema', 'Table Count'])
print("\n" + "=" * 50)
print("TABLE INVENTORY")
print("=" * 50)
print(df.to_string(index=False))
print(f"\nTotal Tables: {df['Table Count'].sum()}")
print("=" * 50)

# COMMAND ----------

# DBTITLE 1,Section 2: Data Volume
# MAGIC %md
# MAGIC ## 2. Data Volume Analysis
# MAGIC Row counts for all tables across the medallion architecture.

# COMMAND ----------

# DBTITLE 1,Bronze layer row counts
# MAGIC %sql
# MAGIC -- Bronze layer row counts
# MAGIC SELECT 
# MAGIC   'Bronze' as layer,
# MAGIC   'customer_raw' as table_name,
# MAGIC   COUNT(*) as row_count
# MAGIC FROM retail.bronze.customer_raw
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Bronze', 'lineitem_raw', COUNT(*) FROM retail.bronze.lineitem_raw
# MAGIC UNION ALL
# MAGIC SELECT 'Bronze', 'nation_raw', COUNT(*) FROM retail.bronze.nation_raw
# MAGIC UNION ALL
# MAGIC SELECT 'Bronze', 'orders_raw', COUNT(*) FROM retail.bronze.orders_raw
# MAGIC UNION ALL
# MAGIC SELECT 'Bronze', 'part_raw', COUNT(*) FROM retail.bronze.part_raw
# MAGIC UNION ALL
# MAGIC SELECT 'Bronze', 'partsupp_raw', COUNT(*) FROM retail.bronze.partsupp_raw
# MAGIC UNION ALL
# MAGIC SELECT 'Bronze', 'region_raw', COUNT(*) FROM retail.bronze.region_raw
# MAGIC UNION ALL
# MAGIC SELECT 'Bronze', 'supplier_raw', COUNT(*) FROM retail.bronze.supplier_raw
# MAGIC
# MAGIC ORDER BY table_name

# COMMAND ----------

# DBTITLE 1,Silver layer row counts
# MAGIC %sql
# MAGIC -- Silver layer row counts
# MAGIC SELECT 
# MAGIC   'Silver' as layer,
# MAGIC   'customer_clean' as table_name,
# MAGIC   COUNT(*) as row_count
# MAGIC FROM retail.silver.customer_clean
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver', 'lineitem_clean', COUNT(*) FROM retail.silver.lineitem_clean
# MAGIC UNION ALL
# MAGIC SELECT 'Silver', 'nation_clean', COUNT(*) FROM retail.silver.nation_clean
# MAGIC UNION ALL
# MAGIC SELECT 'Silver', 'orders_clean', COUNT(*) FROM retail.silver.orders_clean
# MAGIC UNION ALL
# MAGIC SELECT 'Silver', 'part_clean', COUNT(*) FROM retail.silver.part_clean
# MAGIC UNION ALL
# MAGIC SELECT 'Silver', 'partsupp_clean', COUNT(*) FROM retail.silver.partsupp_clean
# MAGIC UNION ALL
# MAGIC SELECT 'Silver', 'region_clean', COUNT(*) FROM retail.silver.region_clean
# MAGIC UNION ALL
# MAGIC SELECT 'Silver', 'supplier_clean', COUNT(*) FROM retail.silver.supplier_clean
# MAGIC
# MAGIC ORDER BY table_name

# COMMAND ----------

# DBTITLE 1,Gold layer row counts
# MAGIC %sql
# MAGIC -- Gold layer row counts
# MAGIC SELECT 
# MAGIC   'Gold' as layer,
# MAGIC   'gold_monthly_revenue_by_region' as table_name,
# MAGIC   COUNT(*) as row_count
# MAGIC FROM retail.gold.gold_monthly_revenue_by_region
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold', 'gold_customer_lifetime_value', COUNT(*) FROM retail.gold.gold_customer_lifetime_value
# MAGIC UNION ALL
# MAGIC SELECT 'Gold', 'gold_top_products', COUNT(*) FROM retail.gold.gold_top_products
# MAGIC
# MAGIC ORDER BY table_name

# COMMAND ----------

# DBTITLE 1,Section 3: Gold Metrics - Monthly Revenue
# MAGIC %md
# MAGIC ## 3. Gold Metrics: Monthly Revenue by Region
# MAGIC Business insights from the monthly revenue analysis table.

# COMMAND ----------

# DBTITLE 1,Monthly revenue - summary stats
# MAGIC %sql
# MAGIC -- Monthly Revenue Summary Statistics
# MAGIC SELECT 
# MAGIC   COUNT(DISTINCT region_name) as total_regions,
# MAGIC   COUNT(DISTINCT CONCAT(year, '-', LPAD(month, 2, '0'))) as total_months_covered,
# MAGIC   MIN(CONCAT(year, '-', LPAD(month, 2, '0'))) as earliest_month,
# MAGIC   MAX(CONCAT(year, '-', LPAD(month, 2, '0'))) as latest_month,
# MAGIC   ROUND(SUM(total_revenue), 2) as grand_total_revenue,
# MAGIC   ROUND(AVG(total_revenue), 2) as avg_monthly_revenue_per_region
# MAGIC FROM retail.gold.gold_monthly_revenue_by_region

# COMMAND ----------

# DBTITLE 1,Top 3 regions by revenue
# MAGIC %sql
# MAGIC -- Top 3 Regions by Total Revenue
# MAGIC SELECT 
# MAGIC   region_name,
# MAGIC   ROUND(SUM(total_revenue), 2) as total_revenue,
# MAGIC   COUNT(*) as months_with_data
# MAGIC FROM retail.gold.gold_monthly_revenue_by_region
# MAGIC GROUP BY region_name
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 3

# COMMAND ----------

# DBTITLE 1,Section 4: Gold Metrics - Customer LTV
# MAGIC %md
# MAGIC ## 4. Gold Metrics: Customer Lifetime Value
# MAGIC Customer value segmentation and top performers.

# COMMAND ----------

# DBTITLE 1,Customer LTV - summary and segmentation
# MAGIC %sql
# MAGIC -- Customer Lifetime Value Summary
# MAGIC SELECT 
# MAGIC   COUNT(*) as total_customers,
# MAGIC   COUNT(CASE WHEN value_segment = 'Premium' THEN 1 END) as premium_customers,
# MAGIC   COUNT(CASE WHEN value_segment = 'Standard' THEN 1 END) as standard_customers,
# MAGIC   COUNT(CASE WHEN value_segment = 'Basic' THEN 1 END) as basic_customers,
# MAGIC   ROUND(SUM(total_revenue), 2) as total_customer_revenue,
# MAGIC   ROUND(AVG(total_revenue), 2) as avg_customer_lifetime_value,
# MAGIC   ROUND(AVG(total_orders), 2) as avg_orders_per_customer
# MAGIC FROM retail.gold.gold_customer_lifetime_value

# COMMAND ----------

# DBTITLE 1,Top 3 customers by revenue
# MAGIC %sql
# MAGIC -- Top 3 Customers by Lifetime Value
# MAGIC SELECT 
# MAGIC   c_custkey,
# MAGIC   c_name,
# MAGIC   ROUND(total_revenue, 2) as total_revenue,
# MAGIC   total_orders,
# MAGIC   ROUND(avg_order_value, 2) as avg_order_value,
# MAGIC   value_segment,
# MAGIC   first_order_date,
# MAGIC   last_order_date
# MAGIC FROM retail.gold.gold_customer_lifetime_value
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 3

# COMMAND ----------

# DBTITLE 1,Section 5: Gold Metrics - Top Products
# MAGIC %md
# MAGIC ## 5. Gold Metrics: Top Products Performance
# MAGIC Product revenue rankings and performance metrics.

# COMMAND ----------

# DBTITLE 1,Product performance summary
# MAGIC %sql
# MAGIC -- Product Performance Summary
# MAGIC SELECT 
# MAGIC   COUNT(*) as total_products,
# MAGIC   ROUND(SUM(total_revenue), 2) as total_product_revenue,
# MAGIC   ROUND(AVG(total_revenue), 2) as avg_revenue_per_product,
# MAGIC   SUM(total_quantity) as total_units_sold,
# MAGIC   ROUND(AVG(total_quantity), 2) as avg_units_per_product
# MAGIC FROM retail.gold.gold_top_products

# COMMAND ----------

# DBTITLE 1,Top 5 products by revenue
# MAGIC %sql
# MAGIC -- Top 5 Products by Revenue
# MAGIC SELECT 
# MAGIC   revenue_rank,
# MAGIC   p_partkey,
# MAGIC   p_name,
# MAGIC   ROUND(total_revenue, 2) as total_revenue,
# MAGIC   total_quantity as units_sold,
# MAGIC   order_count as orders
# MAGIC FROM retail.gold.gold_top_products
# MAGIC WHERE revenue_rank <= 5
# MAGIC ORDER BY revenue_rank

# COMMAND ----------

# DBTITLE 1,Section 6: Data Quality Summary
# MAGIC %md
# MAGIC ## 6. Data Quality Summary
# MAGIC Data quality expectations implemented across the Silver layer.

# COMMAND ----------

# DBTITLE 1,Count data quality expectations
# Data Quality Expectations Count
# Based on silver.py implementation

quality_checks = {
    'lineitem_clean': 6,  # valid_orderkey, valid_linenumber, valid_quantity, valid_price, valid_discount, valid_tax
    'part_clean': 3,  # valid_partkey, valid_retailprice, valid_size
    'supplier_clean': 1,  # valid_suppkey
    'partsupp_clean': 4,  # valid_partkey, valid_suppkey, valid_availqty, valid_supplycost
    'nation_clean': 2,  # valid_nationkey, valid_regionkey
    'region_clean': 1,  # valid_regionkey
}

cdc_tables = {
    'customer_clean': 'SCD Type 1 with Auto CDC',
    'orders_clean': 'SCD Type 1 with Auto CDC'
}

total_expectations = sum(quality_checks.values())

print("=" * 60)
print("DATA QUALITY SUMMARY")
print("=" * 60)
print(f"\nTotal Expectations (expect_or_drop): {total_expectations}")
print(f"\nExpectations by Table:")
for table, count in sorted(quality_checks.items()):
    print(f"  • {table}: {count} expectations")

print(f"\nAuto CDC Tables (SCD Type 1):")
for table, desc in sorted(cdc_tables.items()):
    print(f"  • {table}: {desc}")

print(f"\nTotal Silver Tables with Data Quality: {len(quality_checks) + len(cdc_tables)}")
print("=" * 60)

# COMMAND ----------

# DBTITLE 1,Section 7: Technical Stack
# MAGIC %md
# MAGIC ## 7. Technical Stack Summary
# MAGIC Infrastructure and pipeline configuration details.

# COMMAND ----------

# DBTITLE 1,Technical stack details
# Technical Stack Summary

tech_stack = {
    "Compute": "Databricks Serverless",
    "Optimization": "Photon Engine Enabled",
    "Catalog": "Unity Catalog (retail)",
    "Storage Format": "Delta Lake",
    "Processing Type": "Streaming (Bronze/Silver) + Batch (Gold)",
    "CDC Method": "Auto CDC with SCD Type 1",
    "Data Quality": "17 expectations across 6 tables",
    "Orchestration": "Databricks Jobs (Multi-Task)"
}

pipeline_details = {
    "bronze_pipeline": {
        "id": "859a22e3-3b12-4c95-bb2b-d08b8ada93a4",
        "target_schema": "retail.bronze",
        "tables": 8,
        "type": "Streaming (append-only)"
    },
    "silver_pipeline": {
        "id": "e6ab4e93-8099-44d3-babd-07de23ef324d",
        "target_schema": "retail.silver",
        "tables": 8,
        "type": "Streaming + Auto CDC"
    },
    "gold_pipeline": {
        "id": "ff56c3a1-ab6b-4108-a1d1-dcef99fb85b9",
        "target_schema": "retail.gold",
        "tables": 3,
        "type": "Batch (aggregations)"
    }
}

job_details = {
    "name": "medallion_pipeline_orchestration",
    "id": "826882477782793",
    "tasks": 3,
    "dependency_flow": "bronze → silver → gold",
    "run_condition": "ALL_SUCCESS"
}

print("=" * 60)
print("TECHNICAL STACK")
print("=" * 60)
for key, value in tech_stack.items():
    print(f"{key:20s}: {value}")

print("\n" + "=" * 60)
print("PIPELINE CONFIGURATION")
print("=" * 60)
for pipeline, details in pipeline_details.items():
    print(f"\n{pipeline}:")
    for key, value in details.items():
        print(f"  {key:15s}: {value}")

print("\n" + "=" * 60)
print("JOB ORCHESTRATION")
print("=" * 60)
for key, value in job_details.items():
    print(f"{key:20s}: {value}")
print("=" * 60)

# COMMAND ----------

# DBTITLE 1,Section 8: README Export
# MAGIC %md
# MAGIC ## 8. README Export Instructions
# MAGIC
# MAGIC **How to use these metrics:**
# MAGIC
# MAGIC 1. **Run all cells** in this notebook to generate current metrics
# MAGIC 2. **Copy the outputs** from each section into your README.md
# MAGIC 3. **Format as needed** for markdown tables or bullet points
# MAGIC 4. **Update regularly** after pipeline runs to keep metrics current
# MAGIC
# MAGIC **Suggested README sections:**
# MAGIC - **Project Overview**: Use table inventory and technical stack
# MAGIC - **Data Volume**: Use row counts from bronze/silver/gold
# MAGIC - **Business Insights**: Use gold layer metrics (revenue, customers, products)
# MAGIC - **Data Quality**: Use expectations count and CDC details
# MAGIC - **Architecture**: Reference pipeline IDs and orchestration flow
