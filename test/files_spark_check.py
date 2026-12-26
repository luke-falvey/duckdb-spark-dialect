"""Spark reads the files the dialect writes (src/spark_write.cpp), with the values the dialect's query has in Spark.

The case files (test/cases/files_write*.sql) compare what each engine reads from its own files. Here the dialect writes
and Spark reads: Parquet files of row counts around the limits of a page (Spark 3.5.10 refuses the padded runs DuckDB's
writer leaves in pages of fewer than 249 values), every type, partitions; CSV and JSON files must be Spark's byte for
byte.

Needs SPARK_EXTENSION (the built extension) and pyspark.
"""
import glob
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import extension_path  # noqa: E402

ZONE = "America/New_York"
ROWS = (1, 2, 7, 8, 9, 100, 247, 248, 249, 250, 256, 257, 2049, 122880, 122881, 123000, 250000)
TYPES = """SELECT CAST(id AS TINYINT) i, CAST(id AS SMALLINT) s, id l, CAST(id/7 AS FLOAT) f, id/7 d,
  CAST(id/7 AS DECIMAL(20,3)) e, CAST(id/7 AS DECIMAL(7,2)) e7, CAST(id AS DECIMAL(38,0)) e38,
  CAST(CAST(id AS STRING) AS BINARY) b, date_add(date'1500-01-01', CAST(id*1000 AS INT)) dt,
  timestamp'1880-01-01 01:02:03.123456' + make_dt_interval(CAST(id*365 AS INT)) ts,
  timestamp_ntz'2024-03-10 02:30:00' n, named_struct('x', id, 't', timestamp'2024-07-01 00:00:00', 'z',
  array(named_struct('q', CAST(NULL AS INT)))) st, array(timestamp'2024-01-01 00:00:00', NULL) ar,
  map('k', date'2024-01-02', 'j', NULL) m, make_dt_interval(CAST(id AS INT), 1, 2, 3.5) iv,
  make_ym_interval(CAST(id AS INT), 2) ym, id % 2 = 0 bo, CASE WHEN id % 3 = 0 THEN NULL ELSE 'é' || id END str,
  id % 4 k, date_add(date'2024-01-01', CAST(id % 2 AS INT)) pd FROM range({rows})"""
NESTED = """SELECT id, CASE WHEN id%3=1 THEN NULL ELSE id%5 END a, CASE WHEN id%3=1 THEN NULL ELSE 's'||(id%7) END b,
  CASE id%4 WHEN 0 THEN array() WHEN 1 THEN NULL WHEN 2 THEN array(id, NULL, 7) ELSE array(id) END c,
  CASE WHEN id%2=0 THEN map('k'||(id%3), CASE WHEN id%4=0 THEN array('x'||(id%9), NULL) END) END d,
  named_struct('p', CASE WHEN id%6=0 THEN named_struct('q', CASE WHEN id%12=0 THEN 1.5 END) END, 'r', id%2=0) e
  FROM range({rows})"""
LARGE = "SELECT id, CASE WHEN id%3=0 THEN NULL ELSE repeat('ab'||id, 50000) END v FROM range({rows})"
TEXT = """SELECT id, CAST(id/7 AS FLOAT) f, id/7 d, id*1e300*1e10 inf, 'a"b\\\\,' || id s,
  CASE WHEN id%2=0 THEN '' END em, timestamp'1880-01-01 01:02:03.123456' ts, timestamp_ntz'2024-03-10 02:30:00' n,
  'l1\\nl2' nl, array(timestamp'2024-07-01 00:00:00') ar FROM range({rows})"""


def main():
    from pyspark.sql import SparkSession
    failures = []

    def check(name, ok, detail=""):
        print(("ok   " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
        if not ok:
            failures.append(name)

    with tempfile.TemporaryDirectory(prefix="spark_dialect_files_") as root:
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        con.execute(f"LOAD '{extension_path()}'")
        con.execute("SET current_dialect='spark_strict'")
        con.execute(f"SET spark.sql.session.timeZone={ZONE}")
        parquet = [(f"types_{rows}", TYPES.format(rows=rows), "k, pd") for rows in (5, 100)]
        parquet += [(f"nested_{rows}", NESTED.format(rows=rows), None) for rows in ROWS]
        parquet.append(("large_600", LARGE.format(rows=600), None))
        for name, query, partitions in parquet:
            partitioned = f"PARTITIONED BY ({partitions})" if partitions else ""
            con.execute(f"CREATE TABLE {name} USING parquet {partitioned} LOCATION '{root}/{name}' AS {query}")
        for name in ("csv", "json"):
            query = TEXT.format(rows=3000) if name == "json" else TEXT.format(rows=3000).replace(
                ", array(timestamp'2024-07-01 00:00:00') ar", "")
            con.execute(f"INSERT OVERWRITE DIRECTORY '{root}/{name}' USING {name} {query}")
        con.close()

        spark = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "3g")
                 .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", ZONE)
                 .config("spark.sql.warehouse.dir", f"{root}/warehouse").getOrCreate())
        spark.sparkContext.setLogLevel("OFF")
        for name, query, _ in parquet:
            try:
                want = spark.sql(query)
                got = spark.read.parquet(f"{root}/{name}").select(*want.columns)
                kinds = [(a.name, a.dataType.simpleString(), b.dataType.simpleString())
                         for a, b in zip(want.schema, got.schema)
                         if a.dataType.simpleString() != b.dataType.simpleString() and a.name != "k"]
                text = [f"hash(CAST({c} AS STRING)) {c}" for c in want.columns]
                want, got = want.selectExpr(*text), got.selectExpr(*text)
                missing, other = want.exceptAll(got).count(), got.exceptAll(want).count()
                check(name, not kinds and not missing and not other, f"types {kinds}, rows {missing} / {other}")
            except Exception as error:  # noqa: BLE001: Spark's reader refuses the file
                check(name, False, [line for line in str(error).split("\n") if "Exception" in line][-1:])
        for name in ("csv", "json"):
            query = TEXT.format(rows=3000) if name == "json" else TEXT.format(rows=3000).replace(
                ", array(timestamp'2024-07-01 00:00:00') ar", "")
            spark.sql(f"INSERT OVERWRITE DIRECTORY '{root}/spark_{name}' USING {name} {query}")

            def lines(directory):
                content = b"".join(Path(p).read_bytes() for p in sorted(glob.glob(f"{root}/{directory}/part-*")))
                return sorted(content.split(b"l1\nl2" if name == "csv" else b"\n"))
            mine, theirs = lines(name), lines(f"spark_{name}")
            different = [(a, b) for a, b in zip(mine, theirs) if a != b][:1]
            check(name, len(mine) == 3001 and mine == theirs, different)
        spark.stop()
    print(f"FAIL={len(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
