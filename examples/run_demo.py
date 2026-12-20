"""Run every SCD type and the CDC helpers on the same tiny story and print the tables.

python examples/run_demo.py
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from scd import (  # noqa: E402
    apply_cdc,
    apply_scd0,
    apply_scd1,
    apply_scd2,
    apply_scd3,
    cdc_to_scd2,
    latest_per_key,
    lookup_sk,
    snapshot_diff,
    start_scd2,
    start_scd3,
)
from scd.sample_data import cdc_events, customers_day1, customers_day2, orders  # noqa: E402
from scd.spark import get_spark  # noqa: E402


def show(title, df, order):
    print(f"\n== {title}")
    df.orderBy(*order).show(truncate=False)


def main():
    spark = get_spark("scd-demo")
    day1, day2 = customers_day1(spark), customers_day2(spark)
    show("Day 1 source", day1, ["customer_id"])
    show(
        "Day 2 source (Asha moved, Ravi upgraded, Kabir is new)", day2, ["customer_id"]
    )

    show(
        "Type 0: retain original",
        apply_scd0(day1, day2, "customer_id"),
        ["customer_id"],
    )
    show("Type 1: overwrite", apply_scd1(day1, day2, "customer_id"), ["customer_id"])

    dim2 = start_scd2(day1, "customer_id", "2024-01-01")
    dim2 = apply_scd2(
        dim2, day2, "customer_id", "2024-02-01", tracked=["city", "segment"]
    )
    show("Type 2: add row", dim2, ["customer_id", "valid_from"])

    dim3 = start_scd3(day1, "city")
    dim3 = apply_scd3(dim3, day2, "customer_id", "city", "2024-02-01")
    show("Type 3: add column", dim3, ["customer_id"])

    fact = lookup_sk(orders(spark), dim2, "customer_id", "order_date")
    show(
        "Orders stamped with the Type 2 version valid on order_date", fact, ["order_id"]
    )
    as_was = fact.join(dim2, "customer_sk").groupBy("city").sum("amount")
    show("Revenue by city as it was when ordered", as_was, ["city"])

    events = cdc_events(spark)
    show("CDC events (arrival order is not lsn order)", events, ["lsn"])
    show("Latest event per key", latest_per_key(events, "customer_id"), ["customer_id"])
    empty = spark.createDataFrame(
        [], "customer_id INT, name STRING, city STRING, segment STRING, lsn BIGINT"
    )
    show(
        "apply_cdc: mirror of the source (103 deleted)",
        apply_cdc(empty, events, "customer_id"),
        ["customer_id"],
    )
    show(
        "cdc_to_scd2: full history from the log",
        cdc_to_scd2(events, "customer_id"),
        ["customer_id", "valid_from"],
    )
    show(
        "snapshot_diff(day1, day2)",
        snapshot_diff(day1, day2, "customer_id"),
        ["customer_id"],
    )

    spark.stop()


if __name__ == "__main__":
    main()
