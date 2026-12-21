# AGENTS.md

Notes for AI coding agents and new contributors working on this repo.

## What this repo is

A teaching repo: SCD Types 0 to 3 and CDC, in PySpark and Spark SQL, with a single-file visual guide. Readability beats features. Every implementation should be the smallest code that is still correct (idempotent reruns, NULL-safe comparisons, ordered CDC).

## Layout

| Path | Contents |
| --- | --- |
| `scd/` | One module per type plus `cdc.py`. Pure functions, DataFrame in, DataFrame out, no I/O. |
| `scd/sample_data.py` | The shared story (Asha, Ravi, Meera, Kabir). All examples, tests and docs use it. |
| `scd/spark.py` | `get_spark(delta=...)` for local runs, `run_sql_file()` to run a `.sql` file. |
| `sql/` | Numbered Spark SQL scripts. `00_setup.sql` creates staging tables, the rest assume it ran. |
| `examples/` | `run_demo.py` (PySpark) and `run_sql.py` (SQL on local Delta). |
| `tests/` | `test_scd.py` covers the Python functions, `test_sql.py` runs each SQL script. |
| `assets/*.svg` | Hand-written diagrams, shared by `README.md` and `docs/index.html`. |
| `docs/index.html` | The visual guide. One file, inline CSS and JS, no build tooling. |
| `docs/build.py` | Copies code files and SVGs into `index.html`. Idempotent. |

## Commands

```bash
pip install -r requirements.txt
pytest -q                          # 17 tests, about a minute; needs Java 17 (or 11)
python examples/run_demo.py
python examples/run_sql.py [sql/03_scd_type2.sql]
python docs/build.py               # after ANY change to scd/, sql/ or assets/
ruff format --line-length 88 scd examples tests docs
```

If Java isn't on the PATH, set `JAVA_HOME`. `get_spark` sets `PYSPARK_PYTHON` to the current interpreter so workers match the driver's Python version.

## Rules

- **Keep functions tiny.** Prefer joins (`left_anti`, `left_semi`) and `unionByName` over clever window tricks. If a function grows past about 30 lines, it's probably doing too much for a teaching repo.
- **One story.** Don't add new sample customers or dates without updating `sample_data.py`, `sql/00_setup.sql`, the tests, the README tables and the numbers in `docs/index.html` together. The page quotes real outputs (Chennai ₹1,200, Bengaluru ₹800 as-was, and so on).
- **Compare with NULL safety.** Use `eqNullSafe` in PySpark and `IS DISTINCT FROM` / `<=>` in SQL.
- **Order CDC by `lsn`**, never by `ts` or arrival.
- **Type 2 windows are half-open**: `valid_from <= d < valid_to`. The open version ends on `9999-12-31`, not NULL.
- **Reruns must be no-ops.** A test checks this for Type 2. Keep it that way for anything new.
- **SQL scripts** are split on `;` after `--` comments are stripped, so never put `;` or `--` inside a string literal. Spark 3.5 has no `QUALIFY`; use a subquery with `ROW_NUMBER()`. Avoid Databricks-only syntax in the main scripts and mention it in comments instead.
- **Line length 88** for Python and SQL. Code blocks on the page are sized for it.
- **Docs follow code.** When a function or script changes, run `python docs/build.py`, then check that the hand-written excerpts in `docs/index.html` (CDC history, Type 2 query) and the README snippets still match.

## The HTML guide

- Panels: `start`, `model`, `type0` to `type3`, `cdc`, `choose`. Each has sub-tabs, routed as `#panel/sub` (for example `#type2/merge`).
- The PySpark/SQL switch sets `body[data-code]`. Elements with `.only-py` / `.only-sql` show for one language. `?code=sql` forces it from the URL.
- `<code data-src="path">` and `<div data-svg="path">` blocks are filled by `build.py`. Don't edit inside them by hand.
- Color means SCD type and nothing else: t0 `#64748B`, t1 `#2563C9`, t2 `#0E8A6A`, t3 `#8B46C1`, CDC `#C9731E`.
- Design goal: no long scrolls. A sub-tab should fit a 1440×900 screen.
- Below 860px (phones, portrait tablets) the page scrolls as a whole:
  - The left rail becomes a horizontal strip that sticks to the top, and the sub-tab bar sticks under it. In landscape, only the rail sticks.
  - Data tables and diagrams pan sideways inside their own box. The page itself must never scroll sideways.
  - Diagrams keep a minimum width so their text stays about 10px. Add `data-center` to a fig that should open centered, like the decision tree.
  - Tables with sentences in them need the `wide` class so their text wraps.
- Check mobile layout at 360, 390 and 768px with Playwright and device emulation (`is_mobile=True`, using the installed Chrome). Confirm `document.documentElement.scrollWidth` equals the viewport width on every `#panel/sub`.

## Don'ts

- Don't add dependencies. PySpark, delta-spark (for SQL only) and pytest are enough.
- Don't add salting, data generators or unrelated Spark tuning. They were removed on purpose.
- Don't commit `spark-warehouse/`, `metastore_db/` or `__pycache__/`.
