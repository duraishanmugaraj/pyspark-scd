"""SCD Type 2: add a new row for every change.

Each version of a customer is its own row with its own surrogate key and a
validity window [valid_from, valid_to). The open version has
valid_to = 9999-12-31 and is_current = true.
Typical columns: city, segment, sales_region, anything you report "as it was".
"""

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

HIGH_DATE = "9999-12-31"


def _open_versions(
    rows: DataFrame, load_date: str, start_sk: int, key: str, sk_col: str
) -> DataFrame:
    # shortcut: a global row_number runs on one partition; fine for daily deltas,
    # switch to an IDENTITY column or xxhash64(key, valid_from) for very large loads.
    return rows.select(
        (F.lit(start_sk) + F.row_number().over(Window.orderBy(key)))
        .cast("bigint")
        .alias(sk_col),
        "*",
        F.lit(load_date).cast("date").alias("valid_from"),
        F.lit(HIGH_DATE).cast("date").alias("valid_to"),
        F.lit(True).alias("is_current"),
    )


def start_scd2(
    src: DataFrame, key: str, load_date: str, sk_col: str = "customer_sk"
) -> DataFrame:
    """First load: every row becomes version 1."""
    return _open_versions(src, load_date, 0, key, sk_col)


def apply_scd2(
    dim: DataFrame,
    src: DataFrame,
    key: str,
    load_date: str,
    tracked: list,
    sk_col: str = "customer_sk",
) -> DataFrame:
    current = dim.filter("is_current")

    # 1. Which keys changed? eqNullSafe is SQL's <=>, so NULL vs NULL counts as equal.
    d, s = current.alias("d"), src.alias("s")
    differs = reduce(
        or_, [~F.col(f"d.{c}").eqNullSafe(F.col(f"s.{c}")) for c in tracked]
    )
    changed_keys = d.join(s, key).filter(differs).select(key)

    # 2. Close the current version of every changed key.
    closed = (
        current.join(changed_keys, key, "left_semi")
        .withColumn("valid_to", F.lit(load_date).cast("date"))
        .withColumn("is_current", F.lit(False))
    )

    # 3. Open a new version for changed keys and for keys we have never seen.
    brand_new = src.join(current, key, "left_anti")
    incoming = src.join(changed_keys, key, "left_semi").unionByName(brand_new)
    max_sk = dim.agg(F.max(sk_col)).first()[0] or 0
    opened = _open_versions(incoming, load_date, max_sk, key, sk_col)

    # 4. Every other row (history + unchanged current rows) is kept as-is.
    kept = dim.join(closed.select(sk_col), sk_col, "left_anti")
    return kept.unionByName(closed).unionByName(opened.select(dim.columns))


def lookup_sk(
    fact: DataFrame,
    dim: DataFrame,
    key: str,
    date_col: str,
    sk_col: str = "customer_sk",
) -> DataFrame:
    """Stamp each fact row with the surrogate key of the version valid on its date."""
    v = dim.select(key, sk_col, "valid_from", "valid_to").alias("v")
    f = fact.alias("f")
    on = (
        (F.col(f"f.{key}") == F.col(f"v.{key}"))
        & (F.col(f"f.{date_col}") >= F.col("v.valid_from"))
        & (F.col(f"f.{date_col}") < F.col("v.valid_to"))
    )
    return f.join(v, on, "left").select("f.*", F.col(f"v.{sk_col}"))
