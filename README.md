<p align="center">
  <img src="assets/hero.svg" alt="Asha's city as each SCD type remembers it: Type 0 keeps Chennai, Type 1 shows only Hyderabad, Type 2 keeps Chennai, Bengaluru and Hyderabad as rows, Type 3 shows Hyderabad with previous_city Bengaluru" width="100%">
</p>

<p align="center">
  <b>Slowly changing dimensions 0 to 3 and change data capture, in PySpark and SQL.</b><br>
  The smallest correct implementation of each, one story to follow, and a visual guide.
</p>

<p align="center">
  <a href="https://duraishanmugaraj.github.io/pyspark-scd/"><b>Open the visual guide</b></a> ·
  <a href="#quick-start">Quick start</a> ·
  <a href="#the-four-types">The four types</a> ·
  <a href="#cdc">CDC</a> ·
  <a href="#code-map">Code map</a>
</p>

---

## The story

One customer, two moves. Every example in this repo uses the same data.

| Date | What happened |
| --- | --- |
| 1 Jan | **Asha** (customer 101) lives in **Chennai**. On 15 Jan she orders ₹1,200. |
| 1 Feb | She moves to **Bengaluru**. On 10 Feb she orders ₹800. |
| 15 Mar | She moves to **Hyderabad**. |

The question each SCD type answers differently: **which city gets credit for her January order?**

Ravi (102) upgrades from Gold to Platinum, Meera (103) never changes and later gets deleted in the CDC feed, and Kabir (104) shows up on 1 Feb as a brand-new customer.

## Facts, dimensions and keys

<img src="assets/star-schema.svg" alt="Star schema: fact_orders in the middle with keys to dim_customer, dim_product, dim_date and dim_store" width="60%" align="right">

A **fact** records something that happened: an order, with an amount and a date. It never changes.

A **dimension** describes who, what, where or when: the customer, product, store. Dimensions change slowly, and an SCD type is the rule for what to do with the old value when they do.

A **natural key** (`customer_id = 101`) identifies Asha. A **surrogate key** (`customer_sk`) identifies one *version* of Asha. Type 2 needs both, because 101 appears once per version.

<br clear="right">

## The four types

| | Type | On change | History | Asha's January order counts in |
| :-: | --- | --- | --- | --- |
| **0** | Keep the original | ignore it | first value only | Chennai, forever |
| **1** | Overwrite | update in place | none | wherever she lives today |
| **2** | Add a row | close old version, insert new | every version, with dates | Chennai, where it happened |
| **3** | Add a column | shift current into `previous_x` | one step back | today's city, previous city alongside |

Choose **per column**, not per table. `date_of_birth` can be Type 0, `email` Type 1 and `city` Type 2 in the same dimension.

<details>
<summary><b>Type 0: keep the original</b></summary>

New keys are inserted, existing rows never change. Use it for values that are fixed once set: date of birth, signup channel, first-order date.

```python
def apply_scd0(dim, src, key):
    new_rows = src.join(dim, on=key, how="left_anti")
    return dim.unionByName(new_rows.select(dim.columns))
```

SQL: [`sql/01_scd_type0.sql`](sql/01_scd_type0.sql), a `MERGE` with only `WHEN NOT MATCHED THEN INSERT`.
</details>

<details>
<summary><b>Type 1: overwrite</b></summary>

The source wins. Old values are gone, so past reports change when you rerun them. Use it for corrections and attributes nobody analyses historically: email, phone, a fixed typo.

```python
def apply_scd1(dim, src, key):
    untouched = dim.join(src, on=key, how="left_anti")
    return untouched.unionByName(src.select(dim.columns))
```

SQL: [`sql/02_scd_type1.sql`](sql/02_scd_type1.sql), `MERGE ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT`.
</details>

<details open>
<summary><b>Type 2: add a row</b> (the one you will use most)</summary>

Each version is a row with its own surrogate key and a validity window `[valid_from, valid_to)`. The open version ends on `9999-12-31` and has `is_current = true`.

| customer_sk | customer_id | city | valid_from | valid_to | is_current |
| --: | --: | --- | --- | --- | --- |
| 1 | 101 | Chennai | 2024-01-01 | 2024-02-01 | false |
| 4 | 101 | Bengaluru | 2024-02-01 | 9999-12-31 | true |

[`scd/type2.py`](scd/type2.py) does it in four steps:

1. Find keys whose tracked columns differ (`eqNullSafe`, so NULL to NULL is not a change).
2. Close their current version: `valid_to = load_date`, `is_current = false`.
3. Open a new version for changed keys and brand-new keys, numbered after the current max surrogate key.
4. Keep every other row as it is.

Rerunning the same snapshot changes nothing; a test checks this.

**In SQL**, one atomic `MERGE` can't both close and insert for the same key, so changed rows are staged twice: once with `merge_key = customer_id` (matches and closes) and once with `merge_key = NULL` (never matches, so it is inserted). See [`sql/03_scd_type2.sql`](sql/03_scd_type2.sql).

<img src="assets/merge-trick.svg" alt="Staged rows: changed customers appear twice, once with their id as merge_key to close the old row, once with NULL to insert the new version" width="80%">

**Facts point at versions.** At load time each order gets the surrogate key of the version valid on its order date (`lookup_sk`). After that, history is just a join.

<img src="assets/type2-keys.svg" alt="fact_orders rows with customer_sk 1 and 4 pointing at Asha's Chennai and Bengaluru versions" width="80%">

| Revenue by city | As it was (join on `customer_sk`) | As it is now (join on `customer_id`, current rows) |
| --- | --: | --: |
| Chennai | ₹1,200 | ₹0 |
| Bengaluru | ₹800 | ₹2,000 |

Point-in-time queries: [`sql/07_point_in_time.sql`](sql/07_point_in_time.sql).
</details>

<details>
<summary><b>Type 3: add a column</b></summary>

Keep the current value plus one previous value, side by side, in the same row. Good for a planned re-org where people want "new territory vs old territory" for one cycle. A second move loses the first city.

| customer_id | city | previous_city | city_changed_on |
| --: | --- | --- | --- |
| 101 | Bengaluru | Chennai | 2024-02-01 |

Code: [`scd/type3.py`](scd/type3.py) and [`sql/04_scd_type3.sql`](sql/04_scd_type3.sql).
</details>

<details>
<summary><b>Types 4 to 7, briefly</b></summary>

- **Type 4**: move fast-changing attributes into a separate history table or a mini-dimension (age band, credit band).
- **Type 5**: Type 4 plus a Type 1 "outrigger" key on the main dimension pointing at the current mini-dimension row.
- **Type 6**: Type 2 rows plus a `current_city` column overwritten on every version (1 + 2 + 3).
- **Type 7**: the fact carries both `customer_sk` and `customer_id`, so it can join to history or to current rows.
</details>

<p align="center"><img src="assets/decision.svg" alt="Decision tree: will anyone ask for the old value? No: can it legitimately change? No is Type 0, yes is Type 1. Yes: every past value is Type 2, only the one before is Type 3" width="70%"></p>

When unsure, pick Type 2. You can always derive Type 1 (current rows) and Type 3 (`LAG` over versions) from it. You can never rebuild history that Type 1 overwrote.

## CDC

<img src="assets/cdc-flow.svg" alt="CDC pipeline: source DB, transaction log, CDC connector, stream, bronze, then a silver mirror and a gold Type 2 history" width="100%">

Change data capture reads every insert, update and delete from the source database's log, in commit order, instead of comparing nightly snapshots. Each event carries `op` (`c`, `u`, `d`), the row, a timestamp and a log position (`lsn`).

| Helper | What it builds |
| --- | --- |
| `latest_per_key(events, key)` | the last event per key, ranked by `lsn`, never by arrival time |
| `apply_cdc(target, events, key)` | a mirror of the source: upserts overwrite, deletes remove, replayed batches are no-ops |
| `cdc_to_scd2(events, key)` | full Type 2 history: each event opens a version, the next event for that key closes it |
| `snapshot_diff(old, new, key)` | no CDC feed? diff two snapshots into `c`/`u`/`d` events |

SQL: [`sql/05_cdc_apply.sql`](sql/05_cdc_apply.sql) and [`sql/06_cdc_to_scd2.sql`](sql/06_cdc_to_scd2.sql).

<details>
<summary><b>CDC gotchas</b></summary>

- Order by `lsn`, not `ts` and not arrival. Two commits can share a millisecond, and events arrive out of order.
- Delivery is usually at-least-once. Store the last applied `lsn` and skip anything older.
- Deduplicate to one event per key before a `MERGE`, or it fails with "multiple source rows matched".
- Keep raw events append-only in bronze so you can rebuild silver and gold.
- Snapshot diffs miss changes that happen and revert between two snapshots, and see deletes only as absences.
</details>

## Quick start

Needs Python 3.9+ and Java 17 (Java 11 also works with Spark 3.5).

```bash
git clone https://github.com/duraishanmugaraj/pyspark-scd.git
cd pyspark-scd
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python examples/run_demo.py                        # every type + CDC in PySpark, prints each table
python examples/run_sql.py                         # every SQL script on a local Delta Lake
python examples/run_sql.py sql/03_scd_type2.sql    # one script
pytest -q                                          # 17 tests, about a minute
open docs/index.html                               # the visual guide (xdg-open on Linux)
```

`run_sql.py` writes Delta tables to `spark-warehouse/` in the current directory. It is git-ignored.

The PySpark functions need no Delta: they take DataFrames and return DataFrames, so you can write the result wherever you like. The SQL scripts use `MERGE INTO`, which needs Delta Lake (or Iceberg, or Databricks).

## Code map

```
scd/                 one small module per type, all pure DataFrame -> DataFrame
  type0.py type1.py type2.py type3.py cdc.py
  sample_data.py     the Asha story as DataFrames
  spark.py           local SparkSession (optionally with Delta) and a SQL file runner
sql/                 the same patterns as Spark SQL MERGE scripts, run in order
  00_setup.sql       staging tables
  01..04             Type 0 to 3
  05, 06             CDC mirror, CDC to Type 2 history
  07                 point-in-time and as-was vs as-is queries
examples/            run_demo.py (PySpark), run_sql.py (SQL)
tests/               pytest for every function and every SQL script
assets/              SVG diagrams, shared by this README and the guide
docs/index.html      the visual guide, one self-contained file
docs/build.py        copies the real code and SVGs into index.html
```

| Function | Signature |
| --- | --- |
| `apply_scd0` | `(dim, src, key)` |
| `apply_scd1` | `(dim, src, key)` |
| `start_scd2` / `apply_scd2` | `(src, key, load_date)` / `(dim, src, key, load_date, tracked)` |
| `lookup_sk` | `(fact, dim, key, date_col)` |
| `start_scd3` / `apply_scd3` | `(src, column)` / `(dim, src, key, column, load_date)` |
| `apply_cdc`, `latest_per_key`, `cdc_to_scd2`, `snapshot_diff` | see [CDC](#cdc) |

## The visual guide

[The visual guide](https://duraishanmugaraj.github.io/pyspark-scd/) ([`docs/index.html`](docs/index.html)) is a single file with tabs instead of a long scroll: the story with a month-by-month stepper, facts and dimensions, one panel per type (see it, build it, query it, watch out), a CDC section and a quiz. A switch in the top bar shows every snippet in PySpark or SQL.

It is live at **https://duraishanmugaraj.github.io/pyspark-scd/** (GitHub Pages, served from `main` / `docs`). You can also open the file locally; it needs no server.

The code on the page is copied from the real files. After editing anything in `scd/`, `sql/` or `assets/`, run:

```bash
python docs/build.py
```

## Tested with

PySpark 3.5.3, delta-spark 3.2.1, Java 17, Python 3.11, macOS. The SQL avoids Databricks-only syntax, so it should run there too, but that hasn't been tested.

## Changes from the original repo

The earlier `scd_type1.py`, `scd_type2.py`, `scd_type3.py`, `data_generator.py`, `salting.py` and notebook were replaced. The old Type 2 code dropped earlier history for every key in the update, added a new version even when nothing had changed, and had no surrogate key. Salting is a skew technique unrelated to SCDs.
