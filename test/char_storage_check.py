"""Storage contract of CHAR(n) / VARCHAR(n) columns.

The columns have the types spark_char(n) / spark_varchar(n): a VARCHAR with that alias and n as its modifier. A database
file with such columns has them again in a new session, for every n and from any dialect: string functions take them,
and a write pads (CHAR) and checks the length. (Before the length was a modifier, one above 255 had its casts only in the first
database of a process that used it.)

usage: SPARK_EXTENSION=<path> python test/char_storage_check.py [-v]   (default: build/spark_dialect.duckdb_extension)
Exit status 1 when a check fails.
"""
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import extension_path  # noqa: E402

CONFIG = {"allow_unsigned_extensions": "true", "allow_extensions_metadata_mismatch": "true"}

CREATE = [
    "CREATE TABLE t (c CHAR(5), v VARCHAR(3), lc CHAR(300), lv VARCHAR(400), s STRUCT<x: CHAR(2)>) USING parquet",
    "INSERT INTO t VALUES ('ab', 'abc', 'x', 'y', named_struct('x', 'q'))",
    "CREATE VIEW w AS SELECT upper(c) AS u, CAST(length(lc) AS INT) AS n FROM t",
]

# (sql, expected rows, or "ERROR <text>") in a new session, in every dialect
REOPENED = [
    ("SELECT upper(c), length(c), length(v), length(lc), length(lv) FROM t", [("AB   ", 5, 3, 300, 1)]),
    ("SELECT u, n FROM w", [("AB   ", 300)]),
    ("SELECT data_type FROM information_schema.columns WHERE table_name = 't' ORDER BY ordinal_position",
     [("spark_char(5)",), ("spark_varchar(3)",), ("spark_char(300)",), ("spark_varchar(400)",),
      ("STRUCT(x spark_char(2))",)]),
    ("INSERT INTO t VALUES ('z', 'z', 'z', 'z', NULL)", [(1,)]),
    ("SELECT length(c), length(v), length(lc), length(lv) FROM t WHERE v = 'z'", [(5, 1, 300, 1)]),
    ("INSERT INTO t VALUES ('abcdef', 'z', 'z', 'z', NULL)", "ERROR length limitation: 5"),
    ("INSERT INTO t VALUES ('z', 'abcd', 'z', 'z', NULL)", "ERROR length limitation: 3"),
    ("INSERT INTO t VALUES ('z', 'z', repeat('a', 301), 'z', NULL)", "ERROR length limitation: 300"),
    ("INSERT INTO t VALUES ('z', 'z', 'z', repeat('a', 401), NULL)", "ERROR length limitation: 400"),
]


def connect(path):
    con = duckdb.connect(str(path), config=CONFIG)
    con.execute(f"LOAD '{extension_path()}'")
    return con


def main():
    verbose = "-v" in sys.argv[1:]
    failed = 0
    with tempfile.TemporaryDirectory() as directory:
        for dialect in ("duckdb", "spark", "spark_strict"):
            path = Path(directory) / f"{dialect}.db"
            con = connect(path)
            con.execute("SET current_dialect = 'spark'")
            for sql in CREATE:
                con.execute(sql)
            con.close()
            con = connect(path)
            if dialect != "duckdb":
                con.execute(f"SET current_dialect = '{dialect}'")
            for sql, expected in REOPENED:
                try:
                    got = con.execute(sql).fetchall()
                except duckdb.Error as e:
                    got = f"ERROR {e}"
                ok = got == expected if isinstance(expected, list) else \
                    isinstance(got, str) and expected.removeprefix("ERROR ") in got
                failed += not ok
                if verbose or not ok:
                    print(f"{'ok  ' if ok else 'FAIL'} {dialect}: {sql}\n     got {got}" + ("" if ok else f"\n     expected {expected}"))
            con.close()
    print(f"char storage: {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
