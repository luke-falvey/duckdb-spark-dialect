"""A database file whose tables have Spark column defaults opens before the extension is loaded, also when the
process that wrote it ended without a checkpoint (DuckDB replays the log, which binds the default of an added column)."""
import os
import subprocess
import sys

import duckdb
import pytest

EXTENSION = os.environ.get("SPARK_EXTENSION")

DEFAULTS = [
    ("INT", "5", 5),
    ("INT", "2 + 3", 5),
    ("BIGINT", "CAST('7' AS INT)", 7),
    ("STRING", "concat('a', 'b')", "ab"),
    ("DATE", "'2024-01-01'", "2024-01-01"),
    ("DATE", "DATE'2024-01-01'", "2024-01-01"),
    ("DOUBLE", "1.5", 1.5),
    ("DECIMAL(5,2)", "1", "1.00"),
    ("INT", "NULL", None),
]

WRITER = """
import os, sys, duckdb
con = duckdb.connect(sys.argv[1], config={"allow_unsigned_extensions": "true"})
con.execute("LOAD '" + sys.argv[2] + "'")
con.execute("SET current_dialect='spark_strict'")
for statement in sys.argv[3:]:
    con.execute(statement)
os._exit(0)  # no checkpoint
"""


@pytest.mark.skipif(not EXTENSION, reason="SPARK_EXTENSION is not set")
@pytest.mark.parametrize("type_name,default,expected", DEFAULTS)
def test_added_default_reopens(tmp_path, type_name, default, expected):
    path = str(tmp_path / "d.db")
    subprocess.run(
        [sys.executable, "-c", WRITER, path, EXTENSION, "CREATE TABLE t(id INT) USING parquet",
         "INSERT INTO t VALUES (1)", f"ALTER TABLE t ADD COLUMNS (c {type_name} DEFAULT {default})"],
        check=True)
    con = duckdb.connect(path, config={"allow_unsigned_extensions": "true"})
    con.execute(f"LOAD '{EXTENSION}'")
    con.execute("SET current_dialect='spark_strict'")
    con.execute("INSERT INTO t(id) VALUES (2)")
    rows = con.execute("SELECT c FROM t ORDER BY id").fetchall()
    con.close()
    assert [None if r[0] is None else type(expected)(r[0]) for r in rows] == [expected, expected]
