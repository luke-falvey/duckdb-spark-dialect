"""Spark's interval ranges are extension alias types of INTERVAL (spark_interval_day, ...): a table must store
DuckDB's INTERVAL so the database file stays usable without the extension, and DuckDB's dialect must accept the alias
types where its binder casts with the built-in cast set only (the column of an IN subquery).

usage: SPARK_EXTENSION=<path> python test/interval_storage_check.py [-v]   (default: build/spark_dialect.duckdb_extension)

Creates tables with interval-range columns in both Spark dialects (CTAS, nested types, CREATE TABLE ... (x INTERVAL
DAY)), closes the database, reopens it WITHOUT the extension and runs +, -, comparisons, UNION, IN, CAST and INSERT.
Exit status 1 when a check fails.
"""
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import extension_path  # noqa: E402

CREATE = [
    "CREATE TABLE t USING parquet AS SELECT INTERVAL '1' DAY AS d, INTERVAL '2' HOUR AS h, INTERVAL '1-2' YEAR TO MONTH AS ym",
    "CREATE TABLE n USING parquet AS SELECT array(INTERVAL '1' DAY) AS a, named_struct('x', INTERVAL '3' MINUTE) AS s",
    "CREATE TABLE u (x INTERVAL DAY) USING parquet",
    "INSERT INTO u VALUES (INTERVAL '4' DAY)",
]

# (sql, expected rows) in DuckDB's dialect without the extension
REOPENED = [
    ("SELECT column_name, data_type FROM information_schema.columns WHERE table_name IN ('t', 'u') ORDER BY ALL",
     [("d", "INTERVAL"), ("h", "INTERVAL"), ("x", "INTERVAL"), ("ym", "INTERVAL")]),
    ("SELECT typeof(a), typeof(s) FROM n", [("INTERVAL[]", "STRUCT(x INTERVAL)")]),
    ("SELECT d + INTERVAL 1 HOUR = INTERVAL 25 HOUR, d - h = INTERVAL 22 HOUR, CAST(ym + INTERVAL 1 MONTH AS VARCHAR) FROM t",
     [(True, True, "1 year 3 months")]),
    ("SELECT d > INTERVAL 1 HOUR, h < d FROM t", [(True, True)]),
    ("SELECT CAST(x AS VARCHAR) FROM (SELECT d AS x FROM t UNION SELECT h FROM t) ORDER BY x",
     [("02:00:00",), ("1 day",)]),
    ("SELECT count(*) FROM t WHERE d IN (SELECT h + INTERVAL 22 HOUR FROM t)", [(1,)]),
    ("SELECT CAST(d AS INTERVAL) = INTERVAL 1 DAY, CAST(a[1] AS VARCHAR), CAST(s.x AS VARCHAR) FROM t, n",
     [(True, "1 day", "00:03:00")]),
    ("INSERT INTO t VALUES (INTERVAL 3 DAY, INTERVAL 4 HOUR, INTERVAL 5 MONTH)", [(1,)]),
    ("SELECT count(*), max(d) = INTERVAL 3 DAY FROM t", [(2, True)]),
    ("SELECT x = INTERVAL 4 DAY FROM u", [(True,)]),
]

# (sql, expected rows) in DuckDB's dialect with the extension loaded: values of the alias types
LOADED = [
    ("SELECT count(*) FROM (SELECT CAST(INTERVAL 1 DAY AS system.spark.spark_interval_day) AS d) WHERE d IN "
     "(SELECT CAST(INTERVAL 24 HOUR AS system.spark.spark_interval_hour))", [(1,)]),
    ("CREATE TABLE a AS SELECT CAST(INTERVAL 1 DAY AS system.spark.spark_interval_day) AS d", [(1,)]),
    ("SELECT typeof(d) FROM a", [("INTERVAL",)]),
]


def run(con, sql, expected, failures, verbose):
    try:
        got = con.execute(sql).fetchall()
    except duckdb.Error as e:
        got = f"ERROR {str(e).splitlines()[0]}"
    if got != expected:
        failures.append(f"{sql}\n    expected {expected}\n    got      {got}")
    elif verbose:
        print(f"ok  {sql}")


def main():
    verbose = "-v" in sys.argv
    failures = []
    config = {"allow_unsigned_extensions": "true", "allow_extensions_metadata_mismatch": "true"}
    for dialect in ("spark", "spark_strict"):
        with tempfile.TemporaryDirectory(prefix="ivr-") as tmp:
            db = str(Path(tmp) / "t.db")
            con = duckdb.connect(db, config=config)
            con.execute(f"LOAD '{extension_path()}'")
            con.execute(f"SET current_dialect = '{dialect}'")
            for sql in CREATE:
                con.execute(sql)
            con.execute("RESET current_dialect")
            for sql, expected in LOADED:
                run(con, sql, expected, failures, verbose)
            con.close()
            con = duckdb.connect(db)
            for sql, expected in REOPENED:
                run(con, sql, expected, failures, verbose)
            con.close()
    for f in failures:
        print(f"FAIL {f}")
    print(f"interval_storage_check: {len(failures)} failure(s)")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
