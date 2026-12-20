"""Local SparkSession helpers. On Databricks you already have `spark`."""

import os
import sys

from pyspark.sql import SparkSession


def get_spark(app_name: str = "pyspark-scd", delta: bool = False) -> SparkSession:
    """Small local session. delta=True adds Delta Lake, needed for the SQL MERGEs."""
    # Workers must run the same Python minor version as the driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if delta:
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run_sql_file(spark: SparkSession, path: str) -> list:
    """Run a .sql file statement by statement. Returns the DataFrames of its SELECTs."""
    with open(path) as f:
        text = "\n".join(line.split("--", 1)[0] for line in f)
    results = []
    for stmt in filter(None, (s.strip() for s in text.split(";"))):
        df = spark.sql(stmt)
        if stmt.upper().startswith("SELECT"):
            results.append(df)
    return results
