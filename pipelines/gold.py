# Gold Layer Pipeline
# Reads from retail.silver, writes business-ready tables to retail.gold

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(
    comment="Monthly revenue by region from retail.silver"
)
def gold_monthly_revenue_by_region():
    """
    Calculate monthly revenue aggregated by region.
    Joins: lineitem_clean → orders_clean → customer_clean → nation_clean → region_clean
    """
    lineitem = spark.read.table("retail.silver.lineitem_clean")
    orders = spark.read.table("retail.silver.orders_clean")
    customer = spark.read.table("retail.silver.customer_clean")
    nation = spark.read.table("retail.silver.nation_clean")
    region = spark.read.table("retail.silver.region_clean")
    
    return (
        lineitem
        .join(orders, lineitem.l_orderkey == orders.o_orderkey)
        .join(customer, orders.o_custkey == customer.c_custkey)
        .join(nation, customer.c_nationkey == nation.n_nationkey)
        .join(region, nation.n_regionkey == region.r_regionkey)
        .withColumn("revenue", F.col("l_extendedprice") * (1 - F.col("l_discount")))
        .withColumn("year", F.year(F.col("o_orderdate")))
        .withColumn("month", F.month(F.col("o_orderdate")))
        .groupBy("r_name", "year", "month")
        .agg(F.sum("revenue").alias("total_revenue"))
        .select(
            F.col("r_name").alias("region_name"),
            "year",
            "month",
            "total_revenue"
        )
        .orderBy("region_name", "year", "month")
    )


@dp.materialized_view(
    comment="Customer lifetime value metrics from retail.silver"
)
def gold_customer_lifetime_value():
    """
    Calculate customer lifetime value metrics including total orders, revenue, and segmentation.
    Joins: customer_clean ← orders_clean ← lineitem_clean
    """
    customer = spark.read.table("retail.silver.customer_clean")
    orders = spark.read.table("retail.silver.orders_clean")
    lineitem = spark.read.table("retail.silver.lineitem_clean")
    
    # Calculate revenue and metrics per customer
    customer_metrics = (
        customer
        .join(orders, customer.c_custkey == orders.o_custkey)
        .join(lineitem, orders.o_orderkey == lineitem.l_orderkey)
        .withColumn("revenue", F.col("l_extendedprice") * (1 - F.col("l_discount")))
        .groupBy("c_custkey", "c_name")
        .agg(
            F.countDistinct("o_orderkey").alias("total_orders"),
            F.sum("revenue").alias("total_revenue"),
            F.min("o_orderdate").alias("first_order_date"),
            F.max("o_orderdate").alias("last_order_date")
        )
        .withColumn("avg_order_value", F.col("total_revenue") / F.col("total_orders"))
        .withColumn(
            "value_segment",
            F.when(F.col("total_revenue") > 100000, "Premium")
            .when(F.col("total_revenue") > 50000, "Standard")
            .otherwise("Basic")
        )
        .select(
            "c_custkey",
            "c_name",
            "total_orders",
            "total_revenue",
            "avg_order_value",
            "first_order_date",
            "last_order_date",
            "value_segment"
        )
        .orderBy(F.desc("total_revenue"))
    )
    
    return customer_metrics


@dp.materialized_view(
    comment="Product performance metrics from retail.silver"
)
def gold_top_products():
    """
    Calculate product performance metrics with revenue ranking.
    Joins: part_clean ← lineitem_clean
    """
    part = spark.read.table("retail.silver.part_clean")
    lineitem = spark.read.table("retail.silver.lineitem_clean")
    
    # Calculate product metrics
    product_metrics = (
        part
        .join(lineitem, part.p_partkey == lineitem.l_partkey)
        .withColumn("revenue", F.col("l_extendedprice") * (1 - F.col("l_discount")))
        .groupBy("p_partkey", "p_name")
        .agg(
            F.sum("revenue").alias("total_revenue"),
            F.sum("l_quantity").alias("total_quantity"),
            F.countDistinct("l_orderkey").alias("order_count")
        )
    )
    
    # Add revenue rank using window function
    window_spec = Window.orderBy(F.desc("total_revenue"))
    
    return (
        product_metrics
        .withColumn("revenue_rank", F.dense_rank().over(window_spec))
        .select(
            "p_partkey",
            "p_name",
            "total_revenue",
            "total_quantity",
            "order_count",
            "revenue_rank"
        )
        .orderBy("revenue_rank")
    )
