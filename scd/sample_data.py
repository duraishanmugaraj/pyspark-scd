"""One tiny story used everywhere: four customers, one day of changes.

Day 1 (2024-01-01) the warehouse loads 3 customers.
Day 2 (2024-02-01) the source system sends a fresh snapshot:
  101 Asha   moved Chennai -> Bengaluru      (city changed)
  102 Ravi   upgraded Gold -> Platinum        (segment changed)
  103 Meera  nothing changed
  104 Kabir  brand new customer
"""

from pyspark.sql import DataFrame, SparkSession

CUSTOMER_COLS = "customer_id INT, name STRING, city STRING, segment STRING"

DAY1 = [
    (101, "Asha", "Chennai", "Silver"),
    (102, "Ravi", "Mumbai", "Gold"),
    (103, "Meera", "Delhi", "Silver"),
]

DAY2 = [
    (101, "Asha", "Bengaluru", "Silver"),
    (102, "Ravi", "Mumbai", "Platinum"),
    (103, "Meera", "Delhi", "Silver"),
    (104, "Kabir", "Pune", "Bronze"),
]

# Change data capture feed from the source database log (Debezium style).
# op: c = create, u = update, d = delete.
# lsn = log sequence number, the strict commit order.
# The list is in *arrival* order, which is not commit order: lsn 8 arrives before lsn 4.
# Always order by lsn, never by arrival.
CDC_EVENTS = [
    ("c", 101, "Asha", "Chennai", "Silver", "2024-01-01 09:00:00", 1),
    ("c", 102, "Ravi", "Mumbai", "Gold", "2024-01-01 09:05:00", 2),
    ("c", 103, "Meera", "Delhi", "Silver", "2024-01-01 09:10:00", 3),
    ("u", 101, "Asha", "Hyderabad", "Silver", "2024-03-15 18:30:00", 8),
    ("u", 101, "Asha", "Bengaluru", "Silver", "2024-02-01 10:00:00", 4),
    ("u", 102, "Ravi", "Mumbai", "Platinum", "2024-02-01 11:00:00", 5),
    ("c", 104, "Kabir", "Pune", "Bronze", "2024-02-01 12:00:00", 6),
    ("d", 103, None, None, None, "2024-02-20 08:00:00", 7),
]
CDC_COLS = (
    "op STRING, customer_id INT, name STRING, city STRING, segment STRING, "
    "ts STRING, lsn BIGINT"
)

# Orders fact: which customer bought, when, how much.
ORDERS = [
    (1, 101, "2024-01-15", 1200.0),
    (2, 101, "2024-02-10", 800.0),
    (3, 102, "2024-01-20", 5000.0),
    (4, 102, "2024-02-05", 7000.0),
    (5, 104, "2024-02-12", 300.0),
]
ORDER_COLS = "order_id INT, customer_id INT, order_date STRING, amount DOUBLE"


def customers_day1(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(DAY1, CUSTOMER_COLS)


def customers_day2(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(DAY2, CUSTOMER_COLS)


def cdc_events(spark: SparkSession) -> DataFrame:
    df = spark.createDataFrame(CDC_EVENTS, CDC_COLS)
    return df.withColumn("ts", df.ts.cast("timestamp"))


def orders(spark: SparkSession) -> DataFrame:
    df = spark.createDataFrame(ORDERS, ORDER_COLS)
    return df.withColumn("order_date", df.order_date.cast("date"))
