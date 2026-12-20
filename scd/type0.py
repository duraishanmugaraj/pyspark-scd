"""SCD Type 0: retain the original.

Once a row is in the dimension it never changes. Only unseen keys get added.
Typical columns: date_of_birth, original_signup_channel, first_order_date.
"""

from pyspark.sql import DataFrame


def apply_scd0(dim: DataFrame, src: DataFrame, key: str) -> DataFrame:
    # Keys the dimension has never seen are added. Everything else is frozen.
    new_rows = src.join(dim, on=key, how="left_anti")
    return dim.unionByName(new_rows.select(dim.columns))
