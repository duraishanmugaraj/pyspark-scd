"""Run the SQL scripts on a local Delta Lake and print every SELECT.

python examples/run_sql.py                      # all scripts
python examples/run_sql.py sql/03_scd_type2.sql # one script (setup runs first)
"""

import glob
import os
import sys

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, ROOT)

from scd.spark import get_spark, run_sql_file  # noqa: E402


def main(files):
    spark = get_spark("scd-sql", delta=True)
    setup = os.path.join(ROOT, "sql", "00_setup.sql")
    run_sql_file(spark, setup)
    files = files or sorted(glob.glob(os.path.join(ROOT, "sql", "0[1-9]_*.sql")))
    for path in files:
        if os.path.basename(path).startswith("07") and not spark.catalog.tableExists(
            "dim_customer_scd2"
        ):
            run_sql_file(spark, os.path.join(ROOT, "sql", "03_scd_type2.sql"))
        print(f"\n######## {os.path.basename(path)}")
        for df in run_sql_file(spark, path):
            df.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
