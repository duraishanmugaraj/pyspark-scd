import datetime as dt

from scd import (
    apply_cdc,
    apply_scd0,
    apply_scd1,
    apply_scd2,
    apply_scd3,
    cdc_to_scd2,
    lookup_sk,
    snapshot_diff,
    start_scd2,
    start_scd3,
)
from scd.sample_data import cdc_events, customers_day1, customers_day2, orders

D = dt.date
HIGH = D(9999, 12, 31)


def rows(df, *cols):
    return sorted(tuple(r[c] for c in cols) for r in df.collect())


def test_type0_only_adds_new_keys(spark):
    out = apply_scd0(customers_day1(spark), customers_day2(spark), "customer_id")
    assert rows(out, "customer_id", "city", "segment") == [
        (101, "Chennai", "Silver"),
        (102, "Mumbai", "Gold"),
        (103, "Delhi", "Silver"),
        (104, "Pune", "Bronze"),
    ]


def test_type1_overwrites_and_keeps_unsent_rows(spark):
    day1 = customers_day1(spark)
    only_asha = customers_day2(spark).filter("customer_id = 101")
    out = apply_scd1(day1, only_asha, "customer_id")
    assert rows(out, "customer_id", "city") == [
        (101, "Bengaluru"),
        (102, "Mumbai"),
        (103, "Delhi"),
    ]


def test_type2_versions_and_windows(spark):
    dim = start_scd2(customers_day1(spark), "customer_id", "2024-01-01")
    dim = apply_scd2(
        dim,
        customers_day2(spark),
        "customer_id",
        "2024-02-01",
        tracked=["city", "segment"],
    )
    assert rows(
        dim,
        "customer_sk",
        "customer_id",
        "city",
        "segment",
        "valid_from",
        "valid_to",
        "is_current",
    ) == [
        (1, 101, "Chennai", "Silver", D(2024, 1, 1), D(2024, 2, 1), False),
        (2, 102, "Mumbai", "Gold", D(2024, 1, 1), D(2024, 2, 1), False),
        (3, 103, "Delhi", "Silver", D(2024, 1, 1), HIGH, True),
        (4, 101, "Bengaluru", "Silver", D(2024, 2, 1), HIGH, True),
        (5, 102, "Mumbai", "Platinum", D(2024, 2, 1), HIGH, True),
        (6, 104, "Pune", "Bronze", D(2024, 2, 1), HIGH, True),
    ]


def test_type2_rerun_same_snapshot_is_noop(spark):
    dim = start_scd2(customers_day1(spark), "customer_id", "2024-01-01")
    dim = apply_scd2(
        dim,
        customers_day2(spark),
        "customer_id",
        "2024-02-01",
        tracked=["city", "segment"],
    )
    again = apply_scd2(
        dim,
        customers_day2(spark),
        "customer_id",
        "2024-02-02",
        tracked=["city", "segment"],
    )
    assert again.count() == 6


def test_type2_null_to_null_is_not_a_change(spark):
    src = spark.createDataFrame(
        [(1, "A", None, "S")],
        "customer_id INT, name STRING, city STRING, segment STRING",
    )
    dim = start_scd2(src, "customer_id", "2024-01-01")
    assert (
        apply_scd2(dim, src, "customer_id", "2024-02-01", tracked=["city"]).count() == 1
    )


def test_lookup_sk_picks_version_valid_on_order_date(spark):
    dim = start_scd2(customers_day1(spark), "customer_id", "2024-01-01")
    dim = apply_scd2(
        dim,
        customers_day2(spark),
        "customer_id",
        "2024-02-01",
        tracked=["city", "segment"],
    )
    fact = lookup_sk(orders(spark), dim, "customer_id", "order_date")
    assert rows(fact, "order_id", "customer_sk") == [
        (1, 1),
        (2, 4),
        (3, 2),
        (4, 5),
        (5, 6),
    ]


def test_type3_keeps_one_previous_value(spark):
    dim = start_scd3(customers_day1(spark), "city")
    dim = apply_scd3(dim, customers_day2(spark), "customer_id", "city", "2024-02-01")
    hyd = spark.createDataFrame(
        [(101, "Asha", "Hyderabad", "Silver")],
        "customer_id INT, name STRING, city STRING, segment STRING",
    )
    dim = apply_scd3(dim, hyd, "customer_id", "city", "2024-03-15")
    assert rows(
        dim, "customer_id", "city", "previous_city", "city_changed_on", "segment"
    ) == [
        (101, "Hyderabad", "Bengaluru", D(2024, 3, 15), "Silver"),
        (102, "Mumbai", None, None, "Platinum"),
        (103, "Delhi", None, None, "Silver"),
        (104, "Pune", None, None, "Bronze"),
    ]


def test_apply_cdc_orders_by_lsn_deletes_and_ignores_replays(spark):
    events = cdc_events(spark)
    empty = spark.createDataFrame(
        [], "customer_id INT, name STRING, city STRING, segment STRING, lsn BIGINT"
    )
    out = apply_cdc(empty, events, "customer_id")
    expected = [(101, "Hyderabad", 8), (102, "Mumbai", 5), (104, "Pune", 6)]
    assert rows(out, "customer_id", "city", "lsn") == expected
    stale = events.filter("lsn = 4")
    assert (
        rows(apply_cdc(out, stale, "customer_id"), "customer_id", "city", "lsn")
        == expected
    )


def test_snapshot_diff(spark):
    out = snapshot_diff(
        customers_day1(spark),
        customers_day2(spark).filter("customer_id != 103"),
        "customer_id",
    )
    assert rows(out, "op", "customer_id") == [
        ("c", 104),
        ("d", 103),
        ("u", 101),
        ("u", 102),
    ]


def test_cdc_to_scd2_history(spark):
    out = cdc_to_scd2(cdc_events(spark), "customer_id")
    assert rows(out, "customer_id", "city", "is_current") == [
        (101, "Bengaluru", False),
        (101, "Chennai", False),
        (101, "Hyderabad", True),
        (102, "Mumbai", False),
        (102, "Mumbai", True),
        (103, "Delhi", False),
        (104, "Pune", True),
    ]
    delhi_closed = (
        out.filter("customer_id = 103")
        .selectExpr("CAST(valid_to AS STRING)")
        .first()[0]
    )
    assert delhi_closed == "2024-02-20 08:00:00"
