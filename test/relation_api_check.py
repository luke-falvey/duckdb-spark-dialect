"""The settings the pre-bind pass applies (src/spark_semantics.cpp) through every Python entry point (plan U7).

usage: SPARK_EXTENSION=<path> python test/relation_api_check.py [-v]   (default: build/spark_dialect.duckdb_extension)

`groupByOrdinal`, `orderByOrdinal` and `groupByAliases` are applied by a pass over the parsed statement that DuckDB
runs right before binding (PlannerExtension::pre_bind_function). `con.execute()` plans a statement through that
path. The relation API (`con.sql()`, `con.query()`, `duckdb.sql(..., connection=con)`) turns a SELECT into a relation
and binds it through another path, so each case is run through every entry point, in both Spark dialects.

The expected result of every case was taken from a live pyspark 3.5.10 run (Java 17):

    groupByOrdinal=false  SELECT x, count(*) ... GROUP BY 1   -> [MISSING_AGGREGATION]
    groupByOrdinal=false  SELECT 10 AS k, count(*) ... GROUP BY 1 -> [(10, 2)]
    orderByOrdinal=false  SELECT x ... ORDER BY 5              -> [(1,), (2,)]
    orderByOrdinal=true   SELECT x ... ORDER BY 5              -> [ORDER_BY_POS_OUT_OF_RANGE]
    groupByAliases=false  SELECT x + 1 AS y ... GROUP BY y     -> [UNRESOLVED_COLUMN.WITH_SUGGESTION]
    groupByAliases=true   SELECT x + 1 AS y ... GROUP BY y     -> [(2, 1), (3, 1)]

A case listed in KNOWN_GAPS is an expected failure: it must still fail (a pass is XPASS and fails the check, so the
entry is removed when the gap is closed). Exit status 1 on a failure or an XPASS.
"""
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import extension_path  # noqa: E402

ERROR = "ERROR"
VALUES = "FROM VALUES (1), (2) t(x)"

# (setting, value, sql, expected rows or ERROR)
CASES = [
    ("spark.sql.groupByOrdinal", "false", f"SELECT x, count(*) AS c {VALUES} GROUP BY 1", ERROR),
    ("spark.sql.groupByOrdinal", "false", f"SELECT 10 AS k, count(*) AS c {VALUES} GROUP BY 1", [(10, 2)]),
    ("spark.sql.groupByOrdinal", "true", f"SELECT x, count(*) AS c {VALUES} GROUP BY 1 ORDER BY x", [(1, 1), (2, 1)]),
    ("spark.sql.orderByOrdinal", "false", f"SELECT x {VALUES} ORDER BY 5", [(1,), (2,)]),
    ("spark.sql.orderByOrdinal", "true", f"SELECT x {VALUES} ORDER BY 5", ERROR),
    ("spark.sql.groupByAliases", "false", f"SELECT x + 1 AS y, count(*) AS c {VALUES} GROUP BY y", ERROR),
    ("spark.sql.groupByAliases", "true", f"SELECT x + 1 AS y, count(*) AS c {VALUES} GROUP BY y ORDER BY y",
     [(2, 1), (3, 1)]),
]

# How each entry point runs a query and fetches its rows.
ENTRY_POINTS = {
    "execute": lambda con, sql: con.execute(sql).fetchall(),
    "sql": lambda con, sql: con.sql(sql).fetchall(),
    "query": lambda con, sql: con.query(sql).fetchall(),
    "duckdb.sql": lambda con, sql: duckdb.sql(sql, connection=con).fetchall(),
}

GAP_REASON = ("plan U7: the relation API binds a SELECT without DuckDB's planner extensions, so the pre-bind pass "
              "(spark_semantics.cpp) that applies groupByOrdinal / orderByOrdinal / groupByAliases never runs and "
              "DuckDB's own GROUP BY / ORDER BY rules apply")

# (entry point, setting, value, case sql) -> reason; filled from the measured behaviour, see GAP_REASON
KNOWN_GAPS = {}


def connect(dialect):
    con = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                 "allow_extensions_metadata_mismatch": "true"})
    con.execute(f"LOAD '{extension_path()}'")
    con.execute(f"SET current_dialect = '{dialect}'")
    return con


def run_case(entry, dialect, key, value, sql):
    con = connect(dialect)
    try:
        con.execute(f"SET {key}={value}")
        try:
            return ENTRY_POINTS[entry](con, sql)
        except duckdb.Error as e:
            return f"{ERROR} {str(e).splitlines()[0]}"
    finally:
        con.close()


def main():
    verbose = "-v" in sys.argv[1:]
    failures, xfails, passes = [], 0, 0
    for dialect in ("spark", "spark_strict"):
        for entry in ENTRY_POINTS:
            for key, value, sql, expected in CASES:
                got = run_case(entry, dialect, key, value, sql)
                ok = got.startswith(ERROR) if expected == ERROR else got == expected
                gap = KNOWN_GAPS.get((entry, key, value, sql))
                label = f"[{dialect}] {entry}: SET {key}={value}; {sql}"
                if gap and ok:
                    failures.append(f"XPASS {label}\n    known gap no longer reproduces: remove it from KNOWN_GAPS")
                elif gap:
                    xfails += 1
                    if verbose:
                        print(f"XFAIL {label}\n    got {got}")
                elif not ok:
                    failures.append(f"FAIL  {label}\n    expected {expected}\n    got      {got}")
                else:
                    passes += 1
                    if verbose:
                        print(f"PASS  {label}")
    for f in failures:
        print(f)
    print(f"relation API settings: {passes} pass, {xfails} expected failures (U7), {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
