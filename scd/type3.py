"""SCD Type 3: add a column for the previous value.

One row per key. The tracked column keeps its current value, previous_<col>
keeps the one before, <col>_changed_on records when. Older values are lost.
Other columns behave like Type 1 (overwrite).
Typical columns: sales_territory during a re-org, old vs new category.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def start_scd3(src: DataFrame, column: str) -> DataFrame:
    """First load: no previous value yet."""
    return src.withColumn(
        f"previous_{column}", F.lit(None).cast(src.schema[column].dataType)
    ).withColumn(f"{column}_changed_on", F.lit(None).cast("date"))


def apply_scd3(
    dim: DataFrame, src: DataFrame, key: str, column: str, load_date: str
) -> DataFrame:
    prev, changed_on = f"previous_{column}", f"{column}_changed_on"
    d = dim.alias("d")
    s = src.withColumn("_seen", F.lit(True)).alias("s")
    j = d.join(s, key, "left")

    # A key "moved" when the source sent it and the tracked value is different.
    moved = F.col("s._seen") & ~F.col(f"d.{column}").eqNullSafe(F.col(f"s.{column}"))
    others = [c for c in src.columns if c not in (key, column)]

    updated = j.select(
        key,
        *[
            F.when(F.col("s._seen"), F.col(f"s.{c}"))
            .otherwise(F.col(f"d.{c}"))
            .alias(c)
            for c in others
        ],
        F.when(moved, F.col(f"s.{column}"))
        .otherwise(F.col(f"d.{column}"))
        .alias(column),
        F.when(moved, F.col(f"d.{column}")).otherwise(F.col(f"d.{prev}")).alias(prev),
        F.when(moved, F.lit(load_date).cast("date"))
        .otherwise(F.col(f"d.{changed_on}"))
        .alias(changed_on),
    )

    new_rows = start_scd3(src.join(dim, key, "left_anti"), column)
    return updated.select(dim.columns).unionByName(new_rows.select(dim.columns))
