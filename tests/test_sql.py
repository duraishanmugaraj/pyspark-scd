import datetime as dt
import os

import pytest

from scd.spark import run_sql_file

SQL = os.path.join(os.path.dirname(__file__), "..", "sql")
D = dt.date
HIGH = D(9999, 12, 31)


@pytest.fixture(scope="module")
def run(spark):
    if not spark.has_delta:
        pytest.skip("delta-spark not installed")
    run_sql_file(spark, os.path.join(SQL, "00_setup.sql"))
    return lambda name: [
        sorted(tuple(r) for r in df.collect())
        for df in run_sql_file(spark, os.path.join(SQL, name))
    ]


def test_type0(run):
    (out,) = run("01_scd_type0.sql")
    assert [(r[0], r[2], r[3]) for r in out] == [
        (101, "Chennai", "Silver"),
        (102, "Mumbai", "Gold"),
        (103, "Delhi", "Silver"),
        (104, "Pune", "Bronze"),
    ]


def test_type1(run):
    (out,) = run("02_scd_type1.sql")
    assert [(r[0], r[2], r[3]) for r in out] == [
        (101, "Bengaluru", "Silver"),
        (102, "Mumbai", "Platinum"),
        (103, "Delhi", "Silver"),
        (104, "Pune", "Bronze"),
    ]


def test_type2(run):
    (out,) = run("03_scd_type2.sql")
    assert sorted(r[1:] for r in out) == sorted(
        [
            (101, "Asha", "Chennai", "Silver", D(2024, 1, 1), D(2024, 2, 1), False),
            (101, "Asha", "Bengaluru", "Silver", D(2024, 2, 1), HIGH, True),
            (102, "Ravi", "Mumbai", "Gold", D(2024, 1, 1), D(2024, 2, 1), False),
            (102, "Ravi", "Mumbai", "Platinum", D(2024, 2, 1), HIGH, True),
            (103, "Meera", "Delhi", "Silver", D(2024, 1, 1), HIGH, True),
            (104, "Kabir", "Pune", "Bronze", D(2024, 2, 1), HIGH, True),
        ]
    )
    assert len({r[0] for r in out}) == 6


def test_type3(run):
    (out,) = run("04_scd_type3.sql")
    assert [(r[0], r[2], r[3], r[4], r[5]) for r in out] == [
        (101, "Bengaluru", "Silver", "Chennai", D(2024, 2, 1)),
        (102, "Mumbai", "Platinum", None, None),
        (103, "Delhi", "Silver", None, None),
        (104, "Pune", "Bronze", None, None),
    ]


def test_cdc_apply(run):
    (out,) = run("05_cdc_apply.sql")
    assert [(r[0], r[2], r[4]) for r in out] == [
        (101, "Hyderabad", 8),
        (102, "Mumbai", 5),
        (104, "Pune", 6),
    ]


def test_cdc_to_scd2(run):
    (out,) = run("06_cdc_to_scd2.sql")
    assert [(r[0], r[1], r[5]) for r in out] == [
        (101, "Bengaluru", False),
        (101, "Chennai", False),
        (101, "Hyderabad", True),
        (102, "Mumbai", False),
        (102, "Mumbai", True),
        (103, "Delhi", False),
        (104, "Pune", True),
    ]


def test_point_in_time(run):
    run("03_scd_type2.sql")
    as_was, as_is, asha_jan = run("07_point_in_time.sql")
    assert as_was == [
        ("Bengaluru", 800.0),
        ("Chennai", 1200.0),
        ("Mumbai", 12000.0),
        ("Pune", 300.0),
    ]
    assert as_is == [("Bengaluru", 2000.0), ("Mumbai", 12000.0), ("Pune", 300.0)]
    assert asha_jan[0][3] == "Chennai"
