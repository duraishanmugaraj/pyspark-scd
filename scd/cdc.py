"""Change data capture (CDC): turn a stream of row changes into tables.

A CDC event says what happened to one row: op (c/u/d), the row's new values,
when it committed (ts) and its position in the source log (lsn).
"""

from functools import reduce
from operator import or_

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

HIGH_TS = "9999-12-31 00:00:00"


def latest_per_key(events: DataFrame, key: str, order_col: str = "lsn") -> DataFrame:
    """Keep only the last event per key. Order by the log position, never by arrival."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return (
        events.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    )


def apply_cdc(
    target: DataFrame, events: DataFrame, key: str, order_col: str = "lsn"
) -> DataFrame:
    """Mirror the source table: upserts overwrite (Type 1), deletes remove the row.

    The target keeps the lsn it last applied, so replaying an old batch is a no-op.
    """
    latest = latest_per_key(events, key, order_col)
    have = target.select(key, F.col(order_col).alias("_have"))
    fresh = (
        latest.join(have, key, "left")
        .filter(F.col("_have").isNull() | (F.col(order_col) > F.col("_have")))
        .drop("_have")
    )
    untouched = target.join(fresh, key, "left_anti")
    upserts = fresh.filter("op != 'd'").select(target.columns)
    return untouched.unionByName(upserts)


def snapshot_diff(old: DataFrame, new: DataFrame, key: str) -> DataFrame:
    """No CDC feed? Diff yesterday's full snapshot with today's to get c/u/d events."""
    cols = [c for c in new.columns if c != key]
    o = old.withColumn("_in_old", F.lit(True)).alias("o")
    n = new.withColumn("_in_new", F.lit(True)).alias("n")
    differs = reduce(or_, [~F.col(f"o.{c}").eqNullSafe(F.col(f"n.{c}")) for c in cols])
    op = (
        F.when(F.col("o._in_old").isNull(), "c")
        .when(F.col("n._in_new").isNull(), "d")
        .when(differs, "u")
    )
    return (
        o.join(n, key, "full_outer")
        .select(op.alias("op"), key, *[F.col(f"n.{c}").alias(c) for c in cols])
        .filter("op IS NOT NULL")
    )


def cdc_to_scd2(
    events: DataFrame, key: str, order_col: str = "lsn", sk_col: str = "customer_sk"
) -> DataFrame:
    """Rebuild full Type 2 history from the event log.

    Each event opens a version; the next event for the same key closes it.
    A delete closes the last version and opens nothing.
    """
    w = Window.partitionBy(key).orderBy(order_col)
    open_end = F.lit(HIGH_TS).cast("timestamp")
    return (
        events.withColumn("valid_to", F.lead("ts").over(w))
        .filter("op != 'd'")
        .withColumnRenamed("ts", "valid_from")
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn("valid_to", F.coalesce("valid_to", open_end))
        .withColumn(sk_col, F.xxhash64(key, "valid_from"))
        .drop("op", order_col)
    )
