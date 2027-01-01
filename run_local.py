"""Run the three pipeline files on this computer, without Databricks.

The files are run unchanged. Only two things are replaced: `pyspark.pipelines`, by the small
stand-in below, and `samples.tpch`, by TPC-H data that DuckDB generates. Every table is a batch
DataFrame here, so streaming, incremental refresh, and Unity Catalog are not exercised.
"""

import argparse
import os
import sys
import tempfile
import types
from pathlib import Path

import duckdb
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).parent
SOURCES = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
LAYERS = ["bronze", "silver", "gold"]


class Warehouse:
    """Holds the tables by full name, and counts what each quality rule drops."""

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.tables: dict[str, DataFrame] = {}
        self.kinds: dict[str, str] = {}
        self.rules: dict[str, dict[str, str]] = {}
        self.views: dict[str, object] = {}

    @property
    def read(self):
        return self

    readStream = read

    def table(self, name: str) -> DataFrame:
        if name.count(".") != 2:
            raise ValueError(f"{name}: use the full name, catalog.schema.table")
        return self.tables[name]

    def dropped(self, name: str) -> int:
        """Rows of a silver table's source that failed a rule."""
        source = name.replace("silver", "bronze").replace("_clean", "_raw")
        return self.tables[source].count() - self.tables[name].count()

    def run(self, layer: str) -> None:
        """Run one pipeline file, with `retail.<layer>` as its default schema."""
        path = ROOT / "pipelines" / f"{layer}.py"
        module = self._pipelines_module(layer)
        import pyspark

        before = getattr(pyspark, "pipelines", None), sys.modules.get("pyspark.pipelines")
        pyspark.pipelines = sys.modules["pyspark.pipelines"] = module
        try:
            exec(compile(path.read_text("utf-8"), str(path), "exec"), {"spark": self})
        finally:
            for holder, old in ((pyspark.__dict__, before[0]), (sys.modules, before[1])):
                key = "pipelines" if holder is pyspark.__dict__ else "pyspark.pipelines"
                if old is None:
                    holder.pop(key)
                else:
                    holder[key] = old

    def _pipelines_module(self, layer: str) -> types.ModuleType:
        dp = types.ModuleType("pyspark.pipelines")

        def dataset(kind):
            def decorate_with(name=None, comment=None):
                def decorate(function):
                    full = f"retail.{layer}.{name or function.__name__}"
                    rules = getattr(function, "rules", {})
                    frame = function()
                    for condition in rules.values():
                        frame = frame.filter(condition)
                    self.tables[full] = frame.cache()
                    self.kinds[full] = kind
                    self.rules[full] = rules
                    return function

                return decorate

            return decorate_with

        def expect_or_drop(rule, condition):
            def decorate(function):
                function.rules = {rule: condition, **getattr(function, "rules", {})}
                return function

            return decorate

        def temporary_view(name=None):
            def decorate(function):
                self.views[name or function.__name__] = function
                return function

            return decorate

        def create_streaming_table(name, comment=None):
            self.kinds[f"retail.{layer}.{name}"] = "streaming table"

        def create_auto_cdc_flow(target, source, keys, sequence_by, stored_as_scd_type):
            if stored_as_scd_type != 1:
                raise NotImplementedError("only SCD type 1 is supported here")
            newest = Window.partitionBy(*keys).orderBy(F.col(sequence_by).desc())
            self.tables[f"retail.{layer}.{target}"] = (
                self.views[source]()
                .withColumn("_place", F.row_number().over(newest))
                .filter("_place = 1")
                .drop("_place")
                .cache()
            )

        dp.table = dataset("streaming table")
        dp.materialized_view = dataset("materialized view")
        dp.expect_or_drop = expect_or_drop
        dp.temporary_view = temporary_view
        dp.create_streaming_table = create_streaming_table
        dp.create_auto_cdc_flow = create_auto_cdc_flow
        return dp


def start_spark() -> SparkSession:
    # PySpark prefers the Spark named here to its own, even if it is missing or another version.
    os.environ.pop("SPARK_HOME", None)
    # Spark starts "python3" by default, which a virtual environment on Windows does not have.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("retail-medallion")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def generate(folder: Path, scale: float) -> None:
    """Write the eight TPC-H tables as Parquet. The same scale always gives the same rows."""
    with duckdb.connect() as db:
        db.execute("INSTALL tpch; LOAD tpch")
        db.execute("CALL dbgen(sf = ?)", [scale])
        for table in SOURCES:
            db.execute(f"COPY {table} TO '{(folder / f'{table}.parquet').as_posix()}'")


def build(spark: SparkSession, folder: Path) -> Warehouse:
    warehouse = Warehouse(spark)
    for table in SOURCES:
        path = (folder / f"{table}.parquet").as_posix()
        warehouse.tables[f"samples.tpch.{table}"] = spark.read.parquet(path)
    for layer in LAYERS:
        warehouse.run(layer)
    return warehouse


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", type=float, default=0.01, help="TPC-H scale factor")
    scale = parser.parse_args().scale
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        generate(Path(folder), scale)
        spark = start_spark()
        warehouse = build(spark, Path(folder))
        print(f"{'Table':<48}{'Rows':>10}")
        for name, frame in warehouse.tables.items():
            if name.startswith("retail."):
                print(f"{name:<48}{frame.count():>10,}")
        for name in ("gold_monthly_revenue_by_region", "gold_top_products"):
            print(f"\n{name}")
            warehouse.table(f"retail.gold.{name}").show(5, truncate=False)
        spark.stop()


if __name__ == "__main__":
    main()
