import os
import re
import sys
import tempfile
import unittest
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest import mock

import duckdb
from pyspark.sql import functions as F

import run_local

ROOT = Path(__file__).parents[1]


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.folder = Path(cls.temporary.name)
        run_local.generate(cls.folder, 0.01)
        # Another Spark on the computer must not replace the installed PySpark.
        with mock.patch.dict(os.environ, SPARK_HOME=str(cls.folder / "missing")):
            cls.spark = run_local.start_spark()
        cls.warehouse = run_local.build(cls.spark, cls.folder)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temporary.cleanup()

    def table(self, name):
        return self.warehouse.table(f"retail.{name}")

    def source(self, sql):
        """Ask the generated files directly, without Spark or the pipeline."""
        with duckdb.connect() as db:
            for table in run_local.SOURCES:
                path = (self.folder / f"{table}.parquet").as_posix()
                db.execute(f"CREATE VIEW {table} AS FROM '{path}'")
            return db.execute(sql).fetchall()

    def test_spark_uses_the_python_that_runs_the_tests(self):
        self.assertEqual(self.spark.sparkContext.pythonExec, sys.executable)

    def test_bronze_keeps_every_row_and_column(self):
        for table in run_local.SOURCES:
            raw = self.table(f"bronze.{table}_raw")
            source = self.warehouse.table(f"samples.tpch.{table}")
            self.assertEqual(raw.columns, [*source.columns, "_ingest_ts", "_source_table"])
            self.assertEqual(raw.count(), self.source(f"SELECT count(*) FROM {table}")[0][0])

    def test_silver_drops_nothing_from_clean_data(self):
        for table in run_local.SOURCES:
            self.assertEqual(self.warehouse.dropped(f"retail.silver.{table}_clean"), 0, table)

    def test_there_are_17_quality_rules(self):
        self.assertEqual(sum(len(rules) for rules in self.warehouse.rules.values()), 17)

    def test_gold_revenue_matches_the_source(self):
        expected = self.source("SELECT sum(l_extendedprice * (1 - l_discount)) FROM lineitem")[0][0]
        for name in (
            "gold_monthly_revenue_by_region",
            "gold_customer_lifetime_value",
            "gold_top_products",
        ):
            total = self.table(f"gold.{name}").agg(F.sum("total_revenue")).first()[0]
            self.assertEqual(total, expected, name)

    def test_gold_has_one_row_for_each_key(self):
        keys = {
            "gold_monthly_revenue_by_region": ["region_name", "year", "month"],
            "gold_customer_lifetime_value": ["c_custkey"],
            "gold_top_products": ["p_partkey"],
        }
        for name, columns in keys.items():
            frame = self.table(f"gold.{name}")
            self.assertEqual(frame.count(), frame.select(*columns).distinct().count(), name)

    def test_the_top_customer_matches_the_source(self):
        customers = self.table("gold.gold_customer_lifetime_value")
        row = customers.orderBy(F.desc("total_revenue")).first()
        expected = self.source(
            """SELECT o_custkey, count(DISTINCT o_orderkey),
                sum(l_extendedprice * (1 - l_discount)) AS revenue
            FROM orders JOIN lineitem ON l_orderkey = o_orderkey
            GROUP BY 1 ORDER BY revenue DESC LIMIT 1"""
        )[0]
        self.assertEqual((row.c_custkey, row.total_orders, row.total_revenue), expected)

    def test_each_layer_builds_the_kind_of_table_the_contract_asks_for(self):
        for name, kind in self.warehouse.kinds.items():
            expected = "materialized view" if ".gold." in name else "streaming table"
            self.assertEqual(kind, expected, name)

    def test_each_layer_reads_only_the_layer_before_it(self):
        allowed = {"bronze": "samples.tpch.", "silver": "retail.bronze.", "gold": "retail.silver."}
        for layer, prefix in allowed.items():
            code = (ROOT / "pipelines" / f"{layer}.py").read_text("utf-8")
            reads = re.findall(r'\.table\(\s*"([^"]+)"', code)
            self.assertTrue(reads)
            for name in reads:
                self.assertTrue(name.startswith(prefix), f"{layer} reads {name}")


class BadDataTest(unittest.TestCase):
    """Put bad and repeated rows in bronze, and run silver on them."""

    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        folder = Path(cls.temporary.name)
        run_local.generate(folder, 0.01)
        cls.spark = run_local.start_spark()
        cls.warehouse = run_local.Warehouse(cls.spark)
        for table in run_local.SOURCES:
            cls.warehouse.tables[f"samples.tpch.{table}"] = cls.spark.read.parquet(
                (folder / f"{table}.parquet").as_posix()
            )
        cls.warehouse.run("bronze")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.temporary.cleanup()

    def add(self, table, **changes):
        """Add a copy of one bronze row with some values changed."""
        name = f"retail.bronze.{table}_raw"
        frame = self.warehouse.tables[name]
        row = frame.limit(1).collect()[0].asDict()
        bad = self.spark.createDataFrame([{**row, **changes}], frame.schema)
        self.addCleanup(self.warehouse.tables.__setitem__, name, frame)
        self.warehouse.tables[name] = frame.unionByName(bad)
        return row

    def test_each_rule_drops_the_row_that_breaks_it(self):
        cases = [
            ("lineitem", "l_orderkey", None),
            ("lineitem", "l_linenumber", None),
            ("lineitem", "l_quantity", 0),
            ("lineitem", "l_extendedprice", -1),
            ("lineitem", "l_discount", 2),
            ("lineitem", "l_tax", -1),
            ("part", "p_partkey", None),
            ("part", "p_retailprice", -1),
            ("part", "p_size", 0),
            ("supplier", "s_suppkey", None),
            ("partsupp", "ps_partkey", None),
            ("partsupp", "ps_suppkey", None),
            ("partsupp", "ps_availqty", -1),
            ("partsupp", "ps_supplycost", -1),
            ("nation", "n_nationkey", None),
            ("nation", "n_regionkey", None),
            ("region", "r_regionkey", None),
        ]
        bad = {}
        for table, column, value in cases:
            kind = self.warehouse.tables[f"retail.bronze.{table}_raw"].schema[column].dataType
            if value is not None and kind.typeName() == "decimal":
                value = Decimal(value)
            self.add(table, **{column: value})
            bad[table] = bad.get(table, 0) + 1
        self.warehouse.run("silver")
        for table, count in bad.items():
            self.assertEqual(self.warehouse.dropped(f"retail.silver.{table}_clean"), count, table)

    def test_the_newest_version_of_a_customer_wins(self):
        name = "retail.bronze.customer_raw"
        first = self.warehouse.tables[name].limit(1).collect()[0]
        later = first._ingest_ts + timedelta(days=1)
        row = self.add("customer", c_address="  New address  ", _ingest_ts=later)
        self.warehouse.run("silver")
        clean = self.warehouse.table("retail.silver.customer_clean")
        found = clean.filter(F.col("c_custkey") == row["c_custkey"]).collect()
        self.assertEqual([r.c_address for r in found], ["New address"])


if __name__ == "__main__":
    unittest.main()
