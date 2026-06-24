# Bronze Layer Pipeline
# 
# Purpose: Raw, append-only landing zone for TPCH data
# Source: samples.tpch (8 tables)
# Target: retail.bronze
# 
# Each table:
# - Keeps all source columns unchanged
# - Adds _ingest_ts (load timestamp)
# - Adds _source_table (fully qualified source name)
# - Streaming tables (append-only)

from pyspark import pipelines as dp
from pyspark.sql.functions import current_timestamp, lit

# ============================================================================
# Customer
# ============================================================================

@dp.table(
    name="customer_raw",
    comment="Raw customer data from samples.tpch.customer"
)
def customer_raw():
    return (
        spark.readStream.table("samples.tpch.customer")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.customer")
        })
    )

# ============================================================================
# Lineitem
# ============================================================================

@dp.table(
    name="lineitem_raw",
    comment="Raw lineitem data from samples.tpch.lineitem"
)
def lineitem_raw():
    return (
        spark.readStream.table("samples.tpch.lineitem")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.lineitem")
        })
    )

# ============================================================================
# Nation
# ============================================================================

@dp.table(
    name="nation_raw",
    comment="Raw nation data from samples.tpch.nation"
)
def nation_raw():
    return (
        spark.readStream.table("samples.tpch.nation")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.nation")
        })
    )

# ============================================================================
# Orders
# ============================================================================

@dp.table(
    name="orders_raw",
    comment="Raw orders data from samples.tpch.orders"
)
def orders_raw():
    return (
        spark.readStream.table("samples.tpch.orders")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.orders")
        })
    )

# ============================================================================
# Part
# ============================================================================

@dp.table(
    name="part_raw",
    comment="Raw part data from samples.tpch.part"
)
def part_raw():
    return (
        spark.readStream.table("samples.tpch.part")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.part")
        })
    )

# ============================================================================
# Partsupp
# ============================================================================

@dp.table(
    name="partsupp_raw",
    comment="Raw partsupp data from samples.tpch.partsupp"
)
def partsupp_raw():
    return (
        spark.readStream.table("samples.tpch.partsupp")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.partsupp")
        })
    )

# ============================================================================
# Region
# ============================================================================

@dp.table(
    name="region_raw",
    comment="Raw region data from samples.tpch.region"
)
def region_raw():
    return (
        spark.readStream.table("samples.tpch.region")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.region")
        })
    )

# ============================================================================
# Supplier
# ============================================================================

@dp.table(
    name="supplier_raw",
    comment="Raw supplier data from samples.tpch.supplier"
)
def supplier_raw():
    return (
        spark.readStream.table("samples.tpch.supplier")
        .withColumns({
            "_ingest_ts": current_timestamp(),
            "_source_table": lit("samples.tpch.supplier")
        })
    )
