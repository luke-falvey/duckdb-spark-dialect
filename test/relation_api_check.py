"""The Python relation API against `con.execute()` for what the extension does around binding (plan U7).

usage: SPARK_EXTENSION=<path> python test/relation_api_check.py [-v]   (default: build/spark_dialect.duckdb_extension)

Two mechanisms run around DuckDB's binder:

- the pre-bind pass (PlannerExtension::pre_bind_function, src/spark_semantics.cpp) applies `groupByOrdinal`,
  `orderByOrdinal` and `groupByAliases` (and the other analysis settings) to the parsed statement;
- the rebind hook (ClientContextState::OnPlanningError, SparkErrorClassState in src/spark_functions.cpp) gives an
  unclassified type error of a `spark_strict` SELECT Spark's error class `[DATATYPE_MISMATCH]`.

`con.execute()` plans a statement through both. The relation API (`con.sql()`, `con.query()`,
`duckdb.sql(..., connection=con)`) turns a SELECT into a relation and binds it through another path, so every case is
run through every entry point.

Measured with duckdb 2.0.1: the pre-bind settings DO apply through the relation API (all setting cases pass); the
rebind hook does NOT run there, so a strict type error that only the rebind hook classifies reaches the user as DuckDB's
raw message without Spark's class (plan U7; no case of this file needs it any more, KNOWN_GAPS is empty).

The expected result of every case was taken from a live pyspark 3.5.10 run (Java 17):

    groupByOrdinal=false  SELECT x, count(*) ... GROUP BY 1       -> [MISSING_AGGREGATION]
    groupByOrdinal=false  SELECT 10 AS k, count(*) ... GROUP BY 1 -> [(10, 2)]
    orderByOrdinal=false  SELECT x ... ORDER BY 5                  -> [(1,), (2,)]
    orderByOrdinal=true   SELECT x ... ORDER BY 5                  -> [ORDER_BY_POS_OUT_OF_RANGE]
    groupByAliases=false  SELECT x + 1 AS y ... GROUP BY y         -> [UNRESOLVED_COLUMN.WITH_SUGGESTION]
    groupByAliases=true   SELECT x + 1 AS y ... GROUP BY y         -> [(2, 1), (3, 1)]
    timestampType=TIMESTAMP_NTZ  typeof(TIMESTAMP '...'), CAST(.. AS TIMESTAMP), to_timestamp, make_timestamp
                                                                   -> timestamp_ntz (4x); TIMESTAMP_LTZ -> timestamp
    SELECT sum(array(1))                                           -> [DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]
    SELECT flatten(array(1))                                       -> [DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]

Only the outcome (rows, or an error) is compared for the setting cases: the error text of those is the business of
the differential suite. sum(array(1)) is rejected when check_arg binds (Spark's declared input type of sum,
src/spark_arg_specs.inc), on every entry point, with Spark's class. flatten(array(1)) is rejected when flatten_input
binds (Flatten.checkInputDataTypes: an array of arrays), also on every entry point; the message must carry
`[DATATYPE_MISMATCH`. (It was DuckDB's own type error inside the dialect's flatten, which only the rebind hook
classified: an expected failure on the relation API until flatten_input.)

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
BOTH = ("spark", "spark_strict")

# (dialects, setting or None, value, sql, expected: rows, ERROR, or (ERROR, text the message must contain))
CASES = [
    (BOTH, "spark.sql.groupByOrdinal", "false", f"SELECT x, count(*) AS c {VALUES} GROUP BY 1", ERROR),
    (BOTH, "spark.sql.groupByOrdinal", "false", f"SELECT 10 AS k, count(*) AS c {VALUES} GROUP BY 1", [(10, 2)]),
    (BOTH, "spark.sql.groupByOrdinal", "true", f"SELECT x, count(*) AS c {VALUES} GROUP BY 1 ORDER BY x",
     [(1, 1), (2, 1)]),
    (BOTH, "spark.sql.orderByOrdinal", "false", f"SELECT x {VALUES} ORDER BY 5", [(1,), (2,)]),
    (BOTH, "spark.sql.orderByOrdinal", "true", f"SELECT x {VALUES} ORDER BY 5", ERROR),
    (BOTH, "spark.sql.groupByAliases", "false", f"SELECT x + 1 AS y, count(*) AS c {VALUES} GROUP BY y", ERROR),
    (BOTH, "spark.sql.groupByAliases", "true", f"SELECT x + 1 AS y, count(*) AS c {VALUES} GROUP BY y ORDER BY y",
     [(2, 1), (3, 1)]),
    (BOTH, "spark.sql.timestampType", "TIMESTAMP_NTZ",
     "SELECT typeof(TIMESTAMP '2024-01-01 00:00:00'), typeof(CAST('2024-01-01' AS TIMESTAMP)), "
     "typeof(to_timestamp('2024-01-01')), typeof(make_timestamp(2024, 1, 1, 0, 0, 0))",
     [("timestamp_ntz", "timestamp_ntz", "timestamp_ntz", "timestamp_ntz")]),
    (BOTH, "spark.sql.timestampType", "TIMESTAMP_LTZ",
     "SELECT typeof(TIMESTAMP '2024-01-01 00:00:00'), typeof(to_timestamp('2024-01-01'))", [("timestamp", "timestamp")]),
    (("spark_strict",), None, None, "SELECT sum(array(1))", (ERROR, "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]")),
    (("spark_strict",), None, None, "SELECT flatten(array(1))", (ERROR, "[DATATYPE_MISMATCH")),
]

# How each entry point runs a query and fetches its rows.
ENTRY_POINTS = {
    "execute": lambda con, sql: con.execute(sql).fetchall(),
    "sql": lambda con, sql: con.sql(sql).fetchall(),
    "query": lambda con, sql: con.query(sql).fetchall(),
    "duckdb.sql": lambda con, sql: duckdb.sql(sql, connection=con).fetchall(),
}

REBIND_GAP = ("plan U7: the relation API binds without ClientContextState::OnPlanningError, so SparkErrorClassState "
              "cannot classify the type error and DuckDB's raw 'No function matches' message is raised")

# (entry point, sql) -> reason
KNOWN_GAPS = {}  # (flatten(array(1)) was REBIND_GAP until flatten_input checked its input when binding)


def connect(dialect):
    con = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                 "allow_extensions_metadata_mismatch": "true"})
    con.execute(f"LOAD '{extension_path()}'").fetchall()
    con.execute(f"SET current_dialect = '{dialect}'").fetchall()
    return con


def run_case(entry, dialect, key, value, sql):
    con = connect(dialect)
    try:
        if key is not None:
            con.execute(f"SET {key}={value}").fetchall()
        try:
            return ENTRY_POINTS[entry](con, sql)
        except duckdb.Error as e:
            return f"{ERROR} {str(e).splitlines()[0]}"
    finally:
        con.close()


def matches(got, expected):
    if expected == ERROR:
        return isinstance(got, str)
    if isinstance(expected, tuple):
        return isinstance(got, str) and expected[1] in got
    return got == expected


# A Spark `ALTER TABLE ... ADD COLUMNS (...)` with several columns is ONE statement (the grammar's SpAlterAddColumns makes
# it a MultiStatement DuckDB runs in one transaction). It once was split into one ALTER per column, so `con.sql()`
# applied the first column and then raised "Expected exactly one SQL statement": a half-applied ALTER. Every entry
# point must add all the columns, and a failing column (a duplicate name) must add none.
ALTER_CASES = [
    ("ALTER TABLE t ADD COLUMNS (d INT, e STRING)", ["a", "d", "e"]),
    ("ALTER TABLE t ADD COLUMNS (d INT, e ARRAY<STRUCT<x: INT, y: STRING>> COMMENT 'c', f MAP<INT, STRING>)",
     ["a", "d", "e", "f"]),
    ("ALTER TABLE t ADD COLUMNS (d INT, a INT)", ERROR),
    ("ALTER TABLE t ADD COLUMNS (d INT)", ["a", "d"]),
    ("ALTER TABLE t ADD COLUMNS (d MAP<STRING, ARRAY<INT>>, e ARRAY<STRUCT<x: INT, y: INT>>, f INT)",
     ["a", "d", "e", "f"]),
    # a struct field (DuckDB's AddFieldInfo) next to a column
    ("ALTER TABLE t ADD COLUMNS (s.z INT, d INT)", ["a", "s", "d"]),
    # the follow-ups of DuckDB's single-column ALTER: a NOT NULL check on a table with rows fails and rolls back
    ("ALTER TABLE t ADD COLUMNS (d INT, e INT NOT NULL)", ERROR),
    ("ALTER TABLE t ADD COLUMNS (d BIGINT DEFAULT CAST(0 AS BIGINT), e INT DEFAULT 1)", ["a", "d", "e"]),
]


# A statement that is no query runs when the relation API is called (con.sql() returns None for it)
DDL_ENTRY_POINTS = {
    "execute": lambda con, sql: con.execute(sql).fetchall(),
    "sql": lambda con, sql: con.sql(sql),
    "query": lambda con, sql: con.query(sql),
    "duckdb.sql": lambda con, sql: duckdb.sql(sql, connection=con),
}


def run_alter(entry, dialect, sql):
    con = connect(dialect)
    try:
        con.execute("CREATE TABLE t (a INT, s STRUCT<x: INT>) USING parquet").fetchall()
        con.execute("INSERT INTO t VALUES (1, named_struct('x', 1))").fetchall()
        error = None
        try:
            DDL_ENTRY_POINTS[entry](con, sql)
        except duckdb.Error as e:
            error = str(e).splitlines()[0]
        columns = [d[0] for d in con.execute("SELECT * FROM t").description]
        if "s" in columns and sql.find("s.z") < 0:
            columns.remove("s")
        return error, columns
    finally:
        con.close()


# Spark catalog commands that become several DuckDB statements (the grammar's SpCommand, one MultiStatement) or a
# catalog table function: every entry point runs them as ONE statement in one transaction, and a failing check
# leaves nothing behind. (setup, command, check query, expected rows of the check or ERROR for the command)
COMMAND_SETUP = ["CREATE TABLE t (a INT, b STRING) USING parquet COMMENT 'c' TBLPROPERTIES ('x' = '1')",
                 "CREATE TABLE pt (a INT, p STRING) USING parquet PARTITIONED BY (p)",
                 "INSERT INTO pt VALUES (1, 'p1')"]
COMMAND_CASES = [
    ("ALTER TABLE t SET TBLPROPERTIES ('k' = 'v', 'comment' = 'new')", "SHOW TBLPROPERTIES t",
     [("k", "v"), ("x", "1")]),
    ("ALTER TABLE t SET TBLPROPERTIES ('k' = 'v', 'comment' = 'new')", "SHOW CREATE TABLE t",
     [("CREATE TABLE spark_catalog.default.t (\n  a INT,\n  b STRING)\nUSING parquet\nCOMMENT 'new'\n"
       "TBLPROPERTIES (\n  'k' = 'v',\n  'x' = '1')\n",)]),
    ("ALTER TABLE t UNSET TBLPROPERTIES ('x')", "SHOW TBLPROPERTIES t", []),
    # a key that is not set: the whole statement fails, nothing is written
    ("ALTER TABLE t UNSET TBLPROPERTIES ('x', 'nope')", "SHOW TBLPROPERTIES t", ERROR),
    ("ALTER TABLE t CHANGE COLUMN a a INT COMMENT 'the a'", "DESCRIBE t a", [("col_name", "a"), ("data_type", "int"),
                                                                           ("comment", "the a")]),
    ("ALTER TABLE t CHANGE COLUMN a a BIGINT COMMENT 'the a'", "DESCRIBE t a", ERROR),
    ("ALTER TABLE pt ADD PARTITION (p = 'p2') PARTITION (p = 'p3')", "SHOW PARTITIONS pt",
     [("p=p1",), ("p=p2",), ("p=p3",)]),
    # one existing partition: none is added
    ("ALTER TABLE pt ADD PARTITION (p = 'p2') PARTITION (p = 'p1')", "SHOW PARTITIONS pt", ERROR),
    ("ALTER TABLE pt PARTITION (p = 'p1') RENAME TO PARTITION (p = 'p4')", "SELECT a, p FROM pt", [(1, "p4")]),
    ("ALTER TABLE pt DROP PARTITION (p = 'p1')", "SELECT count(*) FROM pt", [(0,)]),
    ("INSERT INTO pt PARTITION (p = 'p5') SELECT 5", "SELECT a, p FROM pt ORDER BY a", [(1, "p1"), (5, "p5")]),
    # (INSERT OVERWRITE is not here: since phase 4 it is several statements, an INSERT of no rows, a DELETE and the
    # INSERT, which con.sql() rejects; with or without a partition)
    ("CREATE DATABASE db1 COMMENT 'x'", "DESCRIBE DATABASE db1",
     [("Catalog Name", "spark_catalog"), ("Namespace Name", "db1"), ("Comment", "x"),
      ("Location", "file:/spark-warehouse/db1.db"), ("Owner", "root")]),
]


def run_command(entry, dialect, command, check):
    con = connect(dialect)
    try:
        for sql in COMMAND_SETUP:
            con.execute(sql).fetchall()
        try:
            before = con.execute(check).fetchall()
        except duckdb.Error:
            before = None
        error = None
        try:
            result = DDL_ENTRY_POINTS[entry](con, command)
            if result is not None and hasattr(result, "fetchall"):
                result.fetchall()
        except duckdb.Error as e:
            error = str(e).splitlines()[0]
        return error, before, con.execute(check).fetchall()
    finally:
        con.close()


# DuckDB's Python relation API generates SQL with double-quoted DuckDB identifiers (WITH "__duckdb_s0" ... AS "x",
# SELECT * FROM "__duckdb_source_..." AS "df_<hash>"): spark_strict reads them as DuckDB's (Phase 8 audit D9), while a
# user's own `AS "x"` stays a Spark string (PARSE_SYNTAX_ERROR)
def _relation_chains():
    import pandas as pd
    return [
        ("set_alias + select", lambda con: con.sql("SELECT 1 AS a").set_alias("x").select("x.a").fetchall(), [(1,)]),
        ("join of aliased relations",
         lambda con: con.sql("SELECT 1 AS a").set_alias("l").join(con.sql("SELECT 1 AS a, 2 AS b").set_alias("r"),
                                                                    "l.a = r.a").fetchall(), [(1, 1, 2)]),
        ("from_df", lambda con: sorted(con.from_df(pd.DataFrame({"a": [2, 1]})).fetchall()), [(1,), (2,)]),
        # the expression API writes names as double-quoted identifiers ("a"), which must not read as strings
        ("select(ColumnExpression)", lambda con: _two(con).select(duckdb.ColumnExpression("a")).fetchall(),
         [(1,), (2,)]),
        ("filter(ColumnExpression)", lambda con: _two(con).filter(duckdb.ColumnExpression("a") > 1).fetchall(), [(2,)]),
        ("sort(ColumnExpression)", lambda con: _two(con).sort(duckdb.ColumnExpression("a")).fetchall(), [(1,), (2,)]),
        ("set_alias + qualified ColumnExpression",
         lambda con: _two(con).set_alias("x").select(duckdb.ColumnExpression("x", "a")).fetchall(), [(1,), (2,)]),
        ("qualified ColumnExpression under ansi.doubleQuotedIdentifiers",
         lambda con: _dq(con).sql("SELECT 1 AS a").set_alias("x").select(duckdb.ColumnExpression("x", "a")).fetchall(),
         [(1,)]),
        # spark_strict only: the generated SQL goes through the other strict rules (GENERATED_STRICT_GAP)
        ("describe()", lambda con: [row[0] for row in _two(con).describe().fetchall()],
         ["count", "mean", "stddev", "min", "max", "median"]),
        ("to_table()", lambda con: (_two(con).to_table("chain_t"), con.sql("SELECT a FROM chain_t ORDER BY a").fetchall())[1],
         [(1,), (2,)]),
        ("to_csv()", lambda con: _written(con, "csv"), True),
        ("to_parquet()", lambda con: _written(con, "parquet"), True),
        # a relation from con.table() / con.view() renders plain SQL (SELECT * FROM "t" AS "zz"), the text a user
        # could write, with no generated name to recognise it by (GENERATED_STRICT_GAP)
        ("view().set_alias()", lambda con: _table(con).set_alias("zz").fetchall(), [(1,)]),
        ("view().join(view().set_alias())",
         lambda con: _table(con).join(_table(con).set_alias("u"), "a").fetchall(), [(1,)]),
    ]


#: relation-API chains whose generated SQL spark_strict rejects with the rules for Spark SQL: the describe() stubs
#: cast with `::`, to_table() is a CREATE TABLE AS without USING (Spark's Hive CTAS check), to_csv() / to_parquet()
#: are COPY; a con.table() relation's alias is a double-quoted text after FROM "t" (SELECT * FROM "t" AS "zz"), which
#: user SQL can equally be. Expected failures under spark_strict only (a pass is XPASS); the upstream fix is draft U22 (the
#: relation API parses its SQL with the default grammar). Coordinator decision: no strict-rule exemption.
GENERATED_STRICT_GAP = {"describe()", "to_table()", "to_csv()", "to_parquet()", "view().set_alias()",
                        "view().join(view().set_alias())"}


def _written(con, kind):
    import os
    import tempfile
    path = os.path.join(tempfile.mkdtemp(), f"chain.{kind}")
    getattr(_two(con), f"to_{kind}")(path)
    return os.path.exists(path)


def _table(con):
    # (a temporary view: spark_strict's CREATE TABLE AS needs USING; con.view() renders like con.table())
    con.execute("CREATE OR REPLACE TEMP VIEW chain_src AS SELECT 1 AS a").fetchall()
    return con.view("chain_src")


def _two(con):
    return con.sql("SELECT 1 AS a UNION ALL SELECT 2 AS a")


def _dq(con):
    con.execute("SET spark.sql.ansi.enabled = true").fetchall()
    con.execute("SET spark.sql.ansi.doubleQuotedIdentifiers = true").fetchall()
    return con


def run_relation_chains(verbose, failures):
    passes = xfails = 0
    for dialect in BOTH:
        for label, chain, expected in _relation_chains():
            con = connect(dialect)
            try:
                try:
                    got = chain(con)
                except duckdb.Error as e:
                    got = "error: " + str(e).splitlines()[0]
            finally:
                con.close()
            gap = dialect == "spark_strict" and label in GENERATED_STRICT_GAP
            if gap and got != expected:
                xfails += 1
                if verbose:
                    print(f"XFAIL [{dialect}] relation {label}: {got}")
            elif gap:
                failures.append(f"XPASS [{dialect}] relation {label}: remove it from GENERATED_STRICT_GAP")
            elif got == expected:
                passes += 1
                if verbose:
                    print(f"PASS  [{dialect}] relation {label}")
            else:
                failures.append(f"FAIL  [{dialect}] relation {label}\n    expected {expected}\n    got      {got}")
    # user SQL keeps Spark's string reading: alone, next to a generated statement (either order), and with a name
    # that only looks generated
    generated = 'WITH "__duckdb_s0" AS NOT MATERIALIZED (SELECT 1 AS a) SELECT * FROM "__duckdb_s0" AS "y"'
    for sql in ['SELECT 1 AS "x"', f'SELECT 1 AS "x"; {generated}', f'{generated}; SELECT 1 AS "x"',
                'SELECT 1 AS "__duckdb_s01x", 2 AS "x"']:
        con = connect("spark_strict")
        try:
            con.execute(sql).fetchall()
            failures.append(f'FAIL  [spark_strict] user SQL {sql}: expected PARSE_SYNTAX_ERROR (a Spark string)')
        except duckdb.Error as e:
            if "PARSE_SYNTAX_ERROR" in str(e):
                passes += 1
            else:
                failures.append(f'FAIL  [spark_strict] user SQL {sql}: {str(e).splitlines()[0]}')
        finally:
            con.close()
    return passes, xfails


def main():
    verbose = "-v" in sys.argv[1:]
    failures, xfails, passes = [], 0, 0
    chain_passes, xfails = run_relation_chains(verbose, failures)
    passes += chain_passes
    for command, check, expected in COMMAND_CASES:
        for dialect in BOTH:
            for entry in ENTRY_POINTS:
                error, before, after = run_command(entry, dialect, command, check)
                label = f"[{dialect}] {entry}: {command}"
                if expected == ERROR:
                    ok = error is not None and after == before
                else:
                    ok = error is None and after == expected
                if ok:
                    passes += 1
                    if verbose:
                        print(f"PASS  {label}")
                else:
                    failures.append(f"FAIL  {label}\n    expected {expected}\n    got      error={error} rows={after}")
    for sql, expected in ALTER_CASES:
        for dialect in BOTH:
            for entry in ENTRY_POINTS:
                error, columns = run_alter(entry, dialect, sql)
                label = f"[{dialect}] {entry}: {sql}"
                if expected == ERROR:
                    ok = error is not None and columns == ["a"]
                elif "s.z" in sql:
                    ok = error is None and columns == expected
                else:
                    ok = error is None and columns == expected
                if ok:
                    passes += 1
                    if verbose:
                        print(f"PASS  {label}")
                else:
                    failures.append(f"FAIL  {label}\n    expected {expected}\n    got      error={error} "
                                    f"columns={columns}")
    for dialects, key, value, sql, expected in CASES:
        for dialect in dialects:
            for entry in ENTRY_POINTS:
                got = run_case(entry, dialect, key, value, sql)
                ok = matches(got, expected)
                gap = KNOWN_GAPS.get((entry, sql))
                label = f"[{dialect}] {entry}: {f'SET {key}={value}; ' if key else ''}{sql}"
                if gap and ok:
                    failures.append(f"XPASS {label}\n    known gap no longer reproduces: remove it from KNOWN_GAPS")
                elif gap:
                    xfails += 1
                    if verbose:
                        print(f"XFAIL {label}\n    [{gap}]\n    got {got}")
                elif not ok:
                    failures.append(f"FAIL  {label}\n    expected {expected}\n    got      {got}")
                else:
                    passes += 1
                    if verbose:
                        print(f"PASS  {label}")
    for f in failures:
        print(f)
    print(f"relation API: {passes} pass, {xfails} expected failures (U7, U22), {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
