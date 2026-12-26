#!/usr/bin/env python3
"""Writes the data files of the test cases (test/fixtures/files; `@FILES@` in a case) with Spark 3.5 and pyarrow.

    python test/fixtures/make_files.py [name ...]

The files are committed: the cases compare what Spark and the dialects read from the same bytes. Names are fixed (Spark
names its files at random), so input_file_name() and the order of the files are too."""
import glob
import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
FILES = Path(__file__).resolve().parent / "files"

LEGACY_ROWS = """SELECT * FROM VALUES
  (1, date'1500-01-01', timestamp'1500-01-01 01:02:03.5'), (2, date'1500-03-01', timestamp'1500-03-01 00:00:00'),
  (3, date'0001-01-01', timestamp'0001-01-01 00:00:00'), (4, date'1582-10-15', timestamp'1582-10-15 00:00:00'),
  (5, date'1582-10-04', timestamp'1582-10-04 23:59:59'), (6, date'2024-02-29', timestamp'2024-02-29 12:00:00'),
  (7, NULL, NULL), (8, date'1000-02-28', timestamp'1899-12-31 23:59:59.999999') t(id, d, t)"""


class Writer:
    def __init__(self):
        self.oracle = None

    def spark(self, sql, target, **conf):
        """The rows of `sql` as the single file `target` that Spark writes"""
        from engines import SparkOracle, scratch_dir
        if self.oracle is None:
            self.oracle = SparkOracle()
        session = self.oracle.spark
        for key, value in conf.items():
            session.conf.set(key.replace("__", "."), value)
        folder = os.path.join(scratch_dir(), "out")
        session.sql(sql).coalesce(1).write.option("compression", "uncompressed").parquet(folder)
        for key in conf:
            session.conf.unset(key.replace("__", "."))
        (part,) = glob.glob(folder + "/part-*")
        self.move(part, target)

    @staticmethod
    def move(source, target):
        path = FILES / target
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, path)

    @staticmethod
    def arrow(target, **columns):
        """A file of another writer (no Spark metadata): name=(type, values)"""
        import pyarrow as pa
        import pyarrow.parquet as pq
        path = FILES / target
        path.parent.mkdir(parents=True, exist_ok=True)
        table = pa.table({k: pa.array(v, type=t) for k, (t, v) in columns.items()})
        pq.write_table(table, path, compression="none")


def parquet(w):
    import datetime as dt

    import pyarrow as pa
    w.spark("""SELECT 1 i, 2L l, 3S s, 4Y y, true b, 1.5F f, 2.5D d, 1.25BD dec, 'Grüße' str, X'00ff' bin,
        date'2024-02-29' dat, timestamp'2024-07-01 10:00:00.123456' ts, timestamp_ntz'2024-07-01 10:00:00' ntz,
        INTERVAL 1 DAY IS NULL n, array(1, NULL) arr, map('k', named_struct('X', 1, 'y', array('z'))) m,
        named_struct('d', date'2024-01-01', 't', timestamp'2024-01-01 00:00:00', 'n', timestamp_ntz'2024-01-01 00:00:00') st,
        cast('a' as char(3)) c, 12345678901234567890.123BD big
        UNION ALL SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, false, NULL, NULL, NULL,
        NULL, NULL""", "types/a.parquet")
    w.spark("SELECT id, concat('v', id) v FROM range(3) t", "part/k=1/a.parquet")
    w.spark("SELECT id, concat('w', id) v FROM range(2) t", "part/k=2/a.parquet")
    w.spark("SELECT 5L id, 'null' v", "part/k=__HIVE_DEFAULT_PARTITION__/a.parquet")
    one = "one/a.parquet"
    w.spark("SELECT 1 id, 'x' v", one)
    for target in ("infer/int/p=1", "infer/int/p=02", "infer/long/p=1", "infer/long/p=3000000000", "infer/num/p=1",
                   "infer/num/p=2.5", "infer/date/p=2024-01-01", "infer/date/p=2024-01-02", "infer/ts/p=2024-01-01 10%3A00%3A00",
                   "infer/ts/p=2024-01-02", "infer/str/p=1", "infer/str/p=a%2Fb", "infer/two/p=1/q=x", "infer/two/p=2/q=y",
                   "infer/col/id=7", "infer/bad/p=1", "infer/bad/q=1", "nested", "nested/sub", "hidden", "hidden/_sub"):
        w.move(FILES / one, target + "/a.parquet")
    w.move(FILES / one, "hidden/_b.parquet")
    w.move(FILES / one, "hidden/.c.parquet")
    # the hybrid calendar of Spark 2
    legacy = dict(spark__sql__parquet__datetimeRebaseModeInWrite="LEGACY", spark__sql__parquet__int96RebaseModeInWrite="LEGACY")
    w.spark(LEGACY_ROWS, "legacy/int96/a.parquet", **legacy)
    w.spark(LEGACY_ROWS, "legacy/micros/a.parquet", spark__sql__parquet__outputTimestampType="TIMESTAMP_MICROS", **legacy)
    corrected = {k: "CORRECTED" for k in legacy}
    w.spark(LEGACY_ROWS, "legacy/corrected/a.parquet", **corrected)
    w.move(FILES / "legacy/corrected/a.parquet", "legacy/mixed/a.parquet")
    w.move(FILES / "legacy/int96/a.parquet", "legacy/mixed/b.parquet")
    w.spark("SELECT 1 id, timestamp'1800-01-01 00:00:00' t", "legacy/zone/a.parquet",
            spark__sql__session__timeZone="America/New_York", **legacy)
    # files of other writers
    w.arrow("other/ancient.parquet", id=(pa.int32(), [1, 2]), d=(pa.date32(), [dt.date(1500, 2, 20), dt.date(2024, 1, 1)]))
    w.arrow("other/modern.parquet", id=(pa.int32(), [1]), d=(pa.date32(), [dt.date(1600, 1, 1)]),
            t=(pa.timestamp("ms", tz="UTC"), [dt.datetime(2024, 1, 1)]), n=(pa.timestamp("us"), [dt.datetime(2024, 1, 1)]))
    w.arrow("other/types.parquet", u8=(pa.uint8(), [200]), u16=(pa.uint16(), [60000]), u32=(pa.uint32(), [4000000000]),
            u64=(pa.uint64(), [2 ** 64 - 1]), i8=(pa.int8(), [-5]), dic=(pa.dictionary(pa.int32(), pa.string()), ["a"]))
    w.arrow("other/nanos.parquet", t=(pa.timestamp("ns"), [dt.datetime(2024, 1, 1)]))
    w.arrow("other/time.parquet", t=(pa.time64("us"), [dt.time(1, 2, 3)]))
    # different schemas
    w.arrow("merge/ok/a.parquet", a=(pa.int32(), [1]), b=(pa.string(), ["x"]), s=(pa.struct({"p": pa.int32()}), [{"p": 1}]))
    w.arrow("merge/ok/b.parquet", a=(pa.int32(), [2]), c=(pa.int32(), [5]), s=(pa.struct({"q": pa.int32()}), [{"q": 2}]))
    w.arrow("merge/ok/c.parquet", d=(pa.int32(), [9]), A=(pa.int32(), [3]))
    w.arrow("merge/bad/a.parquet", a=(pa.int32(), [1]))
    w.arrow("merge/bad/b.parquet", a=(pa.int64(), [2]))
    # declared types
    w.arrow("declared.parquet", i=(pa.int32(), [70000, None]), j=(pa.int32(), [300, -200]), s=(pa.int16(), [1000, -1]),
            b=(pa.binary(), [b"ab", None]), v=(pa.string(), ["x", "long"]),
            st=(pa.struct({"a": pa.int32(), "B": pa.string()}), [{"a": 1, "B": "z"}, None]),
            ls=(pa.list_(pa.struct({"a": pa.int32()})), [[{"a": 1}, None], None]),
            m=(pa.map_(pa.string(), pa.int32()), [[("k", 1)], None]),
            n=(pa.timestamp("us"), [dt.datetime(2024, 1, 1), None]), de=(pa.decimal128(5, 2), [1, None]))
    w.arrow("dup.parquet", a=(pa.int32(), [1]), A=(pa.int32(), [2]))
    (FILES / "notparquet").mkdir(parents=True, exist_ok=True)
    (FILES / "notparquet/a.txt").write_text("not a Parquet file\n")


def text(w):
    """CSV, JSON, text and binary files, byte for byte"""
    from text_files import TEXT_FILES
    for name, data in TEXT_FILES.items():
        path = FILES / "text" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


if __name__ == "__main__":
    parts = {"parquet": parquet, "text": text}
    writer = Writer()
    for name in sys.argv[1:] or parts:
        parts[name](writer)
