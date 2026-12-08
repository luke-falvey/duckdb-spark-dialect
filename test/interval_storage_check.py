"""Storage contract of Spark's interval ranges (decision D6).

Spark's interval ranges are extension alias types of INTERVAL (spark_interval_day, spark_interval_hour_to_second, ...).
In the Spark dialects a table column keeps its range: CTAS, CREATE TABLE ... (x INTERVAL DAY), nested types. The alias
names are a storage format and must never be renamed. A database file with such a column:

- WITH the extension loaded: the columns have their Spark types again (typeof, DESCRIBE), arithmetic, comparisons,
  UNION / IN, and inserts work; a write of the other interval family (a month into a day-time column) is a conversion
  error, from any dialect.
- WITHOUT the extension: the file opens, information_schema shows the alias names, SELECT, CAST(... AS VARCHAR), max,
  COPY TO, INSERT ... SELECT of the same column and CHECKPOINT work; arithmetic, comparisons, UNION, IN, CAST(... AS
  INTERVAL) and INSERT of a plain INTERVAL are clear binder / conversion errors (not crashes). DuckDB v2.0.1 has no hook
  to refuse such a file when it is opened.

DuckDB's own dialect still stores INTERVAL for the ranges it infers (its files stay portable), and tables created before
D6 keep their plain INTERVAL columns, which accept every interval as before.

usage: SPARK_EXTENSION=<path> python test/interval_storage_check.py [-v]   (default: build/spark_dialect.duckdb_extension)
Exit status 1 when a check fails.
"""
import datetime
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import extension_path  # noqa: E402

CONFIG = {"allow_unsigned_extensions": "true", "allow_extensions_metadata_mismatch": "true"}

# in a Spark dialect
CREATE = [
    "CREATE TABLE t USING parquet AS SELECT INTERVAL '1' DAY AS d, INTERVAL '2' HOUR AS h, INTERVAL '1-2' YEAR TO MONTH AS ym",
    "CREATE TABLE n USING parquet AS SELECT array(INTERVAL '1' DAY) AS a, named_struct('x', INTERVAL '3' MINUTE) AS s",
    "CREATE TABLE u (x INTERVAL DAY) USING parquet",
    "INSERT INTO u VALUES (INTERVAL '4' DAY)",
]

# in DuckDB's dialect, before D6's tables: a plain INTERVAL column (also what DuckDB's dialect stores for a range)
CREATE_PLAIN = [
    "CREATE TABLE p (x INTERVAL)",
    "INSERT INTO p VALUES (INTERVAL 1 MONTH)",
    "CREATE TABLE q AS SELECT CAST(INTERVAL 1 DAY AS system.spark.spark_interval_day) AS d",
]

COLUMN_TYPES = ("SELECT table_name, column_name, data_type FROM information_schema.columns "
                "WHERE table_name IN ('t', 'n', 'u', 'p', 'q') ORDER BY ALL")
STORED_TYPES = [("n", "a", "spark_interval_day[]"), ("n", "s", "STRUCT(x spark_interval_minute)"),
                ("p", "x", "INTERVAL"), ("q", "d", "INTERVAL"), ("t", "d", "spark_interval_day"),
                ("t", "h", "spark_interval_hour"), ("t", "ym", "spark_interval_year_to_month"),
                ("u", "x", "spark_interval_day")]

# (sql, expected rows, or "ERROR <prefix>") in DuckDB's dialect with the extension loaded
LOADED = [
    (COLUMN_TYPES, STORED_TYPES),
    ("SELECT d + INTERVAL 1 HOUR = INTERVAL 25 HOUR, d > h, CAST(ym + INTERVAL 1 MONTH AS VARCHAR) FROM t",
     [(True, True, "1 year 3 months")]),
    ("SELECT count(*) FROM t WHERE d IN (SELECT h + INTERVAL 22 HOUR FROM t)", [(1,)]),
    ("INSERT INTO u VALUES (INTERVAL 5 DAY)", [(1,)]),
    ("INSERT INTO u VALUES (INTERVAL 1 MONTH)", "ERROR Conversion Error: Could not convert interval '1 month' to "
                                                "spark_interval_day"),
    ("INSERT INTO u VALUES ('2 months')", "ERROR Conversion Error: Could not convert interval '2 months'"),
    ("UPDATE t SET ym = ym + INTERVAL 1 DAY", "ERROR Conversion Error: Could not convert interval"),
    ("INSERT INTO p VALUES (INTERVAL 2 HOUR)", [(1,)]),
    ("SELECT count(*) FROM u", [(2,)]),
    # a range with an interval of the other family: their common type is INTERVAL (no conversion error)
    ("SELECT d = INTERVAL 1 MONTH, d = ym, d IN (INTERVAL 1 MONTH, INTERVAL 1 DAY), "
     "list_contains([d], INTERVAL 1 MONTH) FROM t", [(False, False, True, False)]),
    ("SELECT count(*) FROM (SELECT d FROM t UNION ALL SELECT ym FROM t)", [(2,)]),
    ("SELECT TRY_CAST(INTERVAL 1 MONTH AS system.spark.spark_interval_day), TRY_CAST(ym AS "
     "system.spark.spark_interval_day), TRY_CAST('2 months' AS system.spark.spark_interval_day) FROM t",
     [(None, None, None)]),
    # the text a range converts to reads back
    ("SELECT CAST(CAST(d AS VARCHAR) AS system.spark.spark_interval_day) = d FROM t", [(True,)]),
]

# in the Spark dialect with the extension loaded
LOADED_SPARK = [
    ("SELECT typeof(d), typeof(h), typeof(ym), typeof(a), typeof(s) FROM t, n",
     [("interval day", "interval hour", "interval year to month", "array<interval day>",
       "struct<x:interval minute>")]),
    ("SELECT typeof(x), CAST(x AS STRING) FROM u ORDER BY x", [("interval day", "INTERVAL '4' DAY"),
                                                               ("interval day", "INTERVAL '5' DAY")]),
    ("SELECT typeof(d + h), CAST(d + h AS STRING) FROM t", [("interval day to hour", "INTERVAL '1 02' DAY TO HOUR")]),
    ("INSERT INTO u VALUES (INTERVAL '6' DAY)", [(1,)]),
    ("INSERT INTO u VALUES (INTERVAL '36' HOUR)", "ERROR Binder Error: [INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST]"),
    ("INSERT INTO p VALUES (INTERVAL '3' DAY)", [(1,)]),
]

# (sql, expected rows, or "ERROR <prefix>") in DuckDB's dialect without the extension
REOPENED = [
    (COLUMN_TYPES, STORED_TYPES),
    ("SELECT d, h FROM t", [(datetime.timedelta(days=1), datetime.timedelta(hours=2))]),
    ("SELECT CAST(d AS VARCHAR), CAST(ym AS VARCHAR), CAST(a[1] AS VARCHAR), CAST(s.x AS VARCHAR) FROM t, n",
     [("1 day", "1 year 2 months", "1 day", "00:03:00")]),
    ("SELECT CAST(max(x) AS VARCHAR), count(*) FROM u", [("6 days", 3)]),
    ("INSERT INTO u SELECT x FROM u", [(3,)]),
    ("SELECT x + INTERVAL 1 MONTH = INTERVAL 1 MONTH FROM p WHERE x = INTERVAL 1 MONTH", [(False,)]),
    ("INSERT INTO p VALUES (INTERVAL 4 DAY)", [(1,)]),
    ("SELECT d + INTERVAL 1 HOUR FROM t", "ERROR Binder Error: No function matches"),
    ("SELECT d > h FROM t", "ERROR Binder Error: No function matches"),
    ("SELECT d FROM t UNION SELECT h FROM t", "ERROR Binder Error: No function matches"),
    ("SELECT d FROM t ORDER BY d", "ERROR Binder Error: No function matches"),
    ("SELECT d, count(*) FROM t GROUP BY d", "ERROR Binder Error: No function matches"),
    ("SELECT count(*) FROM t a JOIN t b ON a.d = b.d", "ERROR Binder Error: No function matches"),
    ("SELECT count(*) FROM t WHERE d IN (SELECT h FROM t)", "ERROR Binder Error: No function matches"),
    ("SELECT CAST(d AS INTERVAL) FROM t", "ERROR Conversion Error: Unimplemented type for cast"),
    ("INSERT INTO u VALUES (INTERVAL 7 DAY)", "ERROR Conversion Error: Unimplemented type for cast"),
    ("CHECKPOINT", []),
]

# left in the write-ahead log (no checkpoint), then replayed by a connection without the extension
WAL_CREATE = [
    "CREATE TABLE w (x INTERVAL HOUR) USING parquet",
    "INSERT INTO w VALUES (INTERVAL '5' HOUR)",
    "CREATE TABLE wc USING parquet AS SELECT INTERVAL '2' DAY AS d, array(INTERVAL '1-2' YEAR TO MONTH) AS a",
    "ALTER TABLE w ADD COLUMNS (y INTERVAL MINUTE TO SECOND)",
    "INSERT INTO w VALUES (INTERVAL '6' HOUR, INTERVAL '1:02' MINUTE TO SECOND)",
]
WAL_ALTER_REJECTED = [
    "ALTER TABLE w ALTER COLUMN x TYPE INTERVAL DAY",
    "ALTER TABLE w CHANGE COLUMN x x INTERVAL DAY",
]
WAL_REPLAYED = [
    ("SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_name IN ('w', 'wc') "
     "ORDER BY ALL",
     [("w", "x", "spark_interval_hour"), ("w", "y", "spark_interval_minute_to_second"),
      ("wc", "a", "spark_interval_year_to_month[]"), ("wc", "d", "spark_interval_day")]),
    ("SELECT CAST(x AS VARCHAR), CAST(y AS VARCHAR) FROM w ORDER BY 1",
     [("05:00:00", None), ("06:00:00", "00:01:02")]),
    ("SELECT CAST(d AS VARCHAR), CAST(a AS VARCHAR) FROM wc", [("2 days", "[1 year 2 months]")]),
]

# reopened WITH the extension: the Spark types again
REOPENED_LOADED = [
    ("SELECT typeof(d), typeof(ym), CAST(d + h AS STRING) FROM t",
     [("interval day", "interval year to month", "INTERVAL '1 02' DAY TO HOUR")]),
    ("SELECT count(*), CAST(max(x) AS STRING) FROM u", [(6, "INTERVAL '6' DAY")]),
]


def run(con, sql, expected, failures, verbose, label):
    try:
        got = con.execute(sql).fetchall()
    except duckdb.Error as e:
        got = f"ERROR {str(e).splitlines()[0]}"
    ok = got.startswith(expected) if isinstance(expected, str) and isinstance(got, str) else got == expected
    if not ok:
        failures.append(f"[{label}] {sql}\n    expected {expected}\n    got      {got}")
    elif verbose:
        print(f"ok  [{label}] {sql}")


def main():
    verbose = "-v" in sys.argv
    failures = []
    for dialect in ("spark", "spark_strict"):
        with tempfile.TemporaryDirectory(prefix="ivr-") as tmp:
            db = str(Path(tmp) / "t.db")
            con = duckdb.connect(db, config=CONFIG)
            con.execute(f"LOAD '{extension_path()}'")
            for sql in CREATE_PLAIN:
                con.execute(sql)
            con.execute(f"SET current_dialect = '{dialect}'")
            for sql in CREATE:
                con.execute(sql)
            con.execute("RESET current_dialect")
            for sql, expected in LOADED:
                run(con, sql, expected, failures, verbose, f"{dialect} loaded")
            # a CSV round trip of range columns (COPY writes Spark's text of the range, COPY FROM reads it back)
            run(con, f"COPY u TO '{tmp}/u.csv'", [(2,)], failures, verbose, f"{dialect} loaded")
            run(con, f"COPY u FROM '{tmp}/u.csv'", [(2,)], failures, verbose, f"{dialect} loaded")
            run(con, "DELETE FROM u WHERE rowid >= 2", [(2,)], failures, verbose, f"{dialect} loaded")
            con.execute(f"SET current_dialect = '{dialect}'")
            for sql, expected in LOADED_SPARK:
                run(con, sql, expected, failures, verbose, f"{dialect} loaded")
            con.execute("RESET current_dialect")
            con.close()
            con = duckdb.connect(db, config=CONFIG)
            for sql, expected in REOPENED:
                run(con, sql, expected, failures, verbose, f"{dialect} without the extension")
            con.close()
            con = duckdb.connect(db, config=CONFIG)
            con.execute(f"LOAD '{extension_path()}'")
            con.execute(f"SET current_dialect = '{dialect}'")
            for sql, expected in REOPENED_LOADED:
                run(con, sql, expected, failures, verbose, f"{dialect} reopened with the extension")
            con.close()
        # the WAL: a table with a range column and its rows, replayed without the extension
        with tempfile.TemporaryDirectory(prefix="ivr-wal-") as tmp:
            db = str(Path(tmp) / "w.db")
            con = duckdb.connect(db, config=CONFIG)
            con.execute(f"LOAD '{extension_path()}'")
            con.execute("PRAGMA disable_checkpoint_on_shutdown")
            con.execute(f"SET current_dialect = '{dialect}'")
            for sql in WAL_CREATE:
                con.execute(sql)
            # Spark 3.5 changes no column type of these tables: the Spark dialects never write the ALTER COLUMN TYPE
            # record that DuckDB cannot replay without the extension
            for sql in WAL_ALTER_REJECTED:
                run(con, sql, "ERROR Binder Error: [NOT_SUPPORTED_CHANGE_COLUMN]", failures, verbose,
                    f"{dialect} WAL setup")
            con.execute("RESET current_dialect")
            con.close()
            con = duckdb.connect(db, config=CONFIG)
            for sql, expected in WAL_REPLAYED:
                run(con, sql, expected, failures, verbose, f"{dialect} WAL without the extension")
            con.close()
    for f in failures:
        print(f"FAIL {f}")
    print(f"interval_storage_check: {len(failures)} failure(s)")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
