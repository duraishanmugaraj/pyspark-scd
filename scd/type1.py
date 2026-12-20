"""SCD Type 1: overwrite.

The dimension always shows the latest value. Old values are gone, so past
facts are reported against today's attributes.
Typical columns: email, phone, spelling fixes.
"""

from pyspark.sql import DataFrame


def apply_scd1(dim: DataFrame, src: DataFrame, key: str) -> DataFrame:
    # 1. Rows the source did not send stay exactly as they are.
    untouched = dim.join(src, on=key, how="left_anti")
    # 2. Rows the source did send win: changed keys are replaced, new keys are added.
    return untouched.unionByName(src.select(dim.columns))
