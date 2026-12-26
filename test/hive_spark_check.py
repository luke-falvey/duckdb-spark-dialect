"""Hive tables (SET spark_hive_support = true, src/spark_hive.cpp) against Spark with enableHiveSupport().

Every statement of test/hive/*.sql (or of the files given) runs in both engines, each with its own copy of the files. The
results, the errors and, for `LS <directory>`, the files are compared; then random lines are read, and random values
written, through LazySimpleSerDe and OpenCSVSerde.

In a statement `$W` is the engine's directory. `-- differs: <why>` before a statement: its result is printed only.
Needs SPARK_EXTENSION (the built extension) and pyspark. Options: --seed N, --lines N, --no-random, --show
"""
import argparse
import datetime
import decimal
import random
import re
import sys
import tempfile
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from engines import extension_path  # noqa: E402

# what the dialect has no equal of: the owner, the statistics, the metastore's counters
SKIPPED_ROWS = {"Owner", "Statistics", "Partition Parameters", "Partition Statistics", "Created Time", "Last Access",
                "Created By"}


def split(text):
    """The statements, each with the reason why its result may differ"""
    result, lines, why = [], [], None
    for line in text.splitlines():
        if not lines and (not line.strip() or line.startswith("--")):
            if line.startswith("-- differs:"):
                why = line[11:].strip()
            continue
        lines.append(line)
        if line.endswith(";"):
            result.append(("\n".join(lines)[:-1], why))
            lines, why = [], None
    if lines:
        raise SystemExit("a statement without `;`: " + lines[0])
    return result


def plain(value):
    if isinstance(value, dict):
        if set(value) == {"key", "value"} and isinstance(value["key"], list):
            value = dict(zip(value["key"], value["value"]))
        return dict(sorted(((str(plain(k)), plain(v)) for k, v in value.items()), key=lambda x: str(x[0])))
    if hasattr(value, "asDict"):
        return {k: plain(v) for k, v in value.asDict().items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        return re.sub("\ufffd+", "\ufffd", value)  # (the clients replace a cut off character differently)
    return value


def masked(text, work):
    text = text.replace(f"file:{work}/wh/", "WAREHOUSE/").replace("file:/spark-warehouse/", "WAREHOUSE/")
    text = re.sub(r"WAREHOUSE/\w+\.db/", "WAREHOUSE/", text)
    text = text.replace(str(work), "$W")
    text = re.sub(r"(transient_lastDdlTime\W+)\d+", r"\1T", text)
    text = re.sub(r"^Storage Properties: \[(.*)\]$", lambda m: ", ".join(sorted(m[1].split(", "))), text, flags=re.M)
    text = re.sub(r"^(Created Time|Last Access|Created By|Owner|Statistics): .*\n", "", text, flags=re.M)
    return text


def rows_text(rows, work):
    result = []
    for row in rows:
        row = tuple(plain(v) for v in row)
        if len(row) == 3 and row[0] in SKIPPED_ROWS:
            continue
        if len(row) == 3 and row[0] == "Storage Properties":
            row = (row[0], ", ".join(sorted(row[1][1:-1].split(", "))), "")  # (a map without an order)
        if row and row[0] == "transient_lastDdlTime":
            row = (row[0], "T")
        result.append(masked(repr(row).replace("\\n", "\n"), work))
    return result


def error_text(error, work):
    text = str(error)
    if "Py4JJavaError" in type(error).__name__:
        text = str(error.java_exception.toString())
    text = re.split(r"\n== SQL|\nJVM stack|; line \d+ pos|\nIf you did not|\n\nLINE|\(line \d+, pos|\nTo tolerate|\n;", text)[0]
    # (the client shows the message without its class for the classes without a name: _LEGACY_ERROR_TEMP)
    text = re.sub(r"^((\w+ )+(Error|Exception): |[\w.]+(Exception|Error): )+", "", text.strip())
    text = re.sub(r"\[_LEGACY_ERROR_TEMP_\d+\] ", "", text)
    return "error: " + masked(re.sub(r"\s+", " ", text), work).strip(" .")


def listing(directory):
    result = []
    for path in sorted(directory.rglob("*")):
        if path.is_file() and not path.name.endswith(".crc"):
            name = re.sub(r"part-\d+-[0-9a-f-]{36}", "part", str(path.relative_to(directory)))
            name = re.sub(r"c\d{3}", "c", name)
            text = path.suffix != ".parquet"
            result.append((name, tuple(sorted(path.read_bytes().split(b"\n"))) if text else None))
    # (how many files a query writes depends on the engine's tasks)
    merged = {}
    for name, lines in result:
        merged.setdefault(name, []).extend(lines or ())
    return [f"{name}: {sorted(x for x in lines if x)}" for name, lines in sorted(merged.items())]


class Engine:
    def __init__(self, work):
        self.work = work
        (work / "wh").mkdir(parents=True)
        for source in sorted((HERE / "hive" / "files").iterdir()):
            target = work / "files" / source.name
            target.mkdir(parents=True)
            for file in source.iterdir():
                (target / file.name).write_bytes(file.read_bytes())

    def statement(self, sql):
        sql = sql.replace("$W", str(self.work))
        if sql.startswith("LS "):
            return listing(Path(sql[3:].strip()))
        try:
            return rows_text(self.rows(sql), self.work)
        except Exception as error:  # noqa: BLE001
            return [error_text(error, self.work)]


class Spark(Engine):
    def __init__(self, work):
        super().__init__(work)
        from pyspark.sql import SparkSession
        self.session = (SparkSession.builder.master("local[2]").enableHiveSupport()
                        .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                        .config("spark.sql.shuffle.partitions", "1")
                        .config("spark.sql.warehouse.dir", f"{work}/wh")
                        .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                                f"jdbc:derby:;databaseName={work}/meta;create=true")
                        .config("spark.driver.extraJavaOptions",
                                f"-Dderby.system.home={work} -Duser.timezone=UTC").getOrCreate())
        self.session.sparkContext.setLogLevel("OFF")

    def rows(self, sql):
        return [tuple(row) for row in self.session.sql(sql).collect()]


class Dialect(Engine):
    def __init__(self, work, dialect):
        super().__init__(work)
        self.con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        self.con.execute(f"LOAD '{extension_path()}'")
        self.con.execute("SET spark_hive_support=true")
        self.con.execute(f"SET current_dialect='{dialect}'")
        self.con.execute("SET spark.sql.session.timeZone=UTC")

    def rows(self, sql):
        rows = self.con.execute(sql).fetchall()
        word = sql.split()[0].upper()
        if word in ("INSERT", "CREATE", "DROP", "ALTER", "LOAD", "TRUNCATE", "MSCK"):
            return []
        return rows


COLUMNS = {
    "TINYINT": "int", "INT": "int", "BIGINT": "int", "DOUBLE": "float", "FLOAT": "float", "BOOLEAN": "word",
    "DECIMAL(7,2)": "float", "DECIMAL(38,10)": "float", "DATE": "date", "TIMESTAMP": "time", "STRING": "text",
    "CHAR(3)": "text", "VARCHAR(2)": "text", "BINARY": "text", "ARRAY<INT>": "nest", "ARRAY<STRING>": "nest",
    "MAP<STRING,INT>": "nest", "MAP<INT,ARRAY<STRING>>": "nest", "STRUCT<x:INT,y:ARRAY<STRING>>": "nest",
}
ALPHABET = {
    "int": "0123456789+-. e", "float": "0123456789+-.eEdfxpNaIity ", "date": "0123456789-- +", "time": "0123456789-:. T",
    "text": "ab9+/=\\ é'\"\t;NrntA_", "nest": "ab19\\N|:#-\x04", "word": "trueFALSE ",
}
SEEDS = {
    "int": ["12", "-7", "127", "128", "2147483648", "9223372036854775807", "-9223372036854775808", "1.9", "+5", ""],
    "float": ["1.5", "1e10", "-0", "NaN", "Infinity", "1e-400", "0x1p3", "99999.995", "12345678901234567890.12345678905"],
    "date": ["2024-02-29", "1582-10-10", "0001-01-01", "2023-02-29", "9999-12-31", "2024-1-5", "2024-01-01 00:00:00"],
    "time": ["2024-02-29 12:34:56.123456789", "1500-02-29 00:00:00", "2024-1-5 1:2:3", "2024-01-01 24:60:60"],
    "text": ["\\N", "abc", "YWJj", "\\\\N", "a\\,b", "", "NULL"],
    "nest": ["1|2|3", "a:1|b:2", "\\N", "", "1:a#b|2", "5|a:b"],
    "word": ["true", "FALSE", "t", "1", ""],
}


def random_field(rng, kind):
    text = rng.choice(SEEDS[kind]) if rng.random() < 0.7 else "".join(
        rng.choice(ALPHABET[kind]) for _ in range(rng.randrange(8)))
    for _ in range(rng.choice((0, 0, 1, 1, 2))):
        at = rng.randrange(len(text) + 1)
        change = rng.randrange(3)
        if change == 0:
            text = text[:at] + rng.choice(ALPHABET[kind]) + text[at:]
        elif change == 1:
            text = text[:at] + text[at + 1:]
        else:
            text = text[:at] + rng.choice(ALPHABET[kind]) + text[at + 1:]
    return text


def random_reads(rng, lines):
    """(name, definition, file content)"""
    names = ", ".join(f"c{i} {t}" for i, t in enumerate(COLUMNS))
    content = "\n".join(",".join(random_field(rng, kind) for kind in COLUMNS.values()) for _ in range(lines))
    delimited = "ROW FORMAT DELIMITED FIELDS TERMINATED BY ','"
    nested = "COLLECTION ITEMS TERMINATED BY '|' MAP KEYS TERMINATED BY ':'"
    yield "lazy", f"(n BIGINT, {names}) {delimited} {nested}", content
    yield "lazy_escaped", f"(n BIGINT, {names}) {delimited} ESCAPED BY '\\\\' {nested}", content
    quoted = ["".join(rng.choice('ab ,,""\\é\t') for _ in range(rng.randrange(14))) for _ in range(lines)]
    csv = "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'"
    columns = "(n STRING, a STRING, b STRING, c STRING, d STRING)"
    yield "csv", f"{columns} {csv} STORED AS TEXTFILE", "\n".join(quoted)
    yield ("csv_options", f"{columns} {csv} WITH SERDEPROPERTIES ('separatorChar'=' ', 'quoteChar'='a', 'escapeChar'='b') "
           "STORED AS TEXTFILE", "\n".join(quoted))


WRITTEN = """SELECT CAST(id - 100 AS TINYINT) a, id * 1000003 b, id / 7 c, CAST(id * 1e7 / 3 AS FLOAT) d,
  CAST(id / 7 AS DECIMAL(20,5)) e, id % 3 = 0 f, date_add(date'1500-01-01', CAST(id * 997 AS INT)) g,
  timestamp'1880-01-01 01:02:03' + make_dt_interval(CAST(id * 365 AS INT), 0, 0, id / 8) h,
  concat(substring('a,b|c:d\\\\e"f N', CAST(id % 11 AS INT) + 1), 'é') i, CAST(CAST(id AS STRING) AS BINARY) j,
  CASE id % 4 WHEN 0 THEN array() WHEN 1 THEN NULL WHEN 2 THEN array(id, NULL) ELSE array(id) END k,
  map(concat('k|', id), array('x,', CAST(NULL AS STRING))) l, map(CAST(id AS INT), NULL) n,
  named_struct('x', id, 'y', named_struct('z', 'q:', 'w', array(1.5, 2))) m, CAST(NULL AS INT) o FROM range(200)"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("files", nargs="*")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--lines", type=int, default=3000)
    parser.add_argument("--no-random", action="store_true")
    parser.add_argument("--only-random", action="store_true")
    parser.add_argument("--show", action="store_true", help="print every result")
    parser.add_argument("--dialect", default="spark_strict")
    args = parser.parse_args()
    failures = 0
    with tempfile.TemporaryDirectory(prefix="spark_dialect_hive_") as root:
        spark, ours = Spark(Path(root) / "spark"), Dialect(Path(root) / "duck", args.dialect)
        count = 0
        files = args.files or sorted(str(p) for p in (HERE / "hive").glob("*.sql"))
        for file in [] if args.only_random else files:
            for engine in (spark, ours):
                for sql in ("RESET", "SET spark.sql.session.timeZone=UTC", f"CREATE DATABASE {Path(file).stem}", f"USE {Path(file).stem}"):
                    engine.rows(sql)
            for sql, why in split(Path(file).read_text()):
                count += 1
                want, got = spark.statement(sql), ours.statement(sql)
                if not sql.upper().startswith(("DESC", "SHOW")):
                    want, got = sorted(want), sorted(got)
                same = want == got
                if same and why:
                    failures += 1
                    print(f"SAME  {sql}\n   (no longer differs: {why})")
                if args.show or (not same and not why):
                    print(("ok    " if same else "DIFF  ") + sql)
                    if same:
                        print("   ", *want, sep="\n    ")
                    else:
                        failures += not why
                        for line in [x for x in want if x not in got] or want:
                            print("    spark:", line)
                        for line in [x for x in got if x not in want] or got:
                            print("    ours: ", line)
        print(f"{count} statements")
        if not args.no_random:
            rng = random.Random(args.seed)
            texts = ", ".join(["n"] + [
                f"CAST(c{i} AS STRING) c{i}" if t in ("DATE", "TIMESTAMP") else f"hex(c{i}) c{i}" if t == "BINARY" else f"c{i}"
                for i, t in enumerate(COLUMNS)])
            for name, definition, content in random_reads(rng, args.lines):
                content = "\n".join(f"{i},{line}" for i, line in enumerate(content.split("\n")))
                if name == "csv_options":
                    content = re.sub(r"^(\d+),", r"\1 ", content, flags=re.M)
                result, select = [], texts if name.startswith("lazy") else "*"
                for engine in (spark, ours):
                    directory = engine.work / f"r_{name}"
                    directory.mkdir()
                    (directory / "f").write_bytes(content.encode())
                    done = engine.statement(f"CREATE TABLE r_{name} {definition} LOCATION '{directory}'")
                    if done:
                        print("    ", done)
                    result.append(dict((r[0], r) for r in engine.rows(f"SELECT {select} FROM r_{name}")))
                bad = 0
                for i, line in enumerate(content.split("\n")):
                    key = i if name.startswith("lazy") else str(i)
                    want, got = (plain(x.get(key)) for x in result)
                    if want != got:
                        bad += 1
                        if bad <= 5:
                            print(f"  {line!r}")
                            for a, b in zip(want or ["no row"], got or ["no row"]):
                                if a != b:
                                    print(f"    spark: {a!r}  ours: {b!r}")
                print(f"{'FAIL' if bad else 'ok  '} random lines {name}: {bad} of {args.lines} differ")
                failures += bad > 0
            for name, clause in (("plain", ""), ("escaped", "ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ESCAPED BY '\\\\' "
                                                 "COLLECTION ITEMS TERMINATED BY '|' MAP KEYS TERMINATED BY ':'")):
                sql = f"INSERT OVERWRITE DIRECTORY '$W/w_{name}' {clause} {WRITTEN}"
                results = [engine.statement(sql) + engine.statement(f"LS $W/w_{name}") for engine in (spark, ours)]
                same = results[0] == results[1]
                failures += not same
                print(f"{'ok  ' if same else 'FAIL'} written lines {name}")
                if not same:
                    print("  ", *(str(x)[:3000] for x in results), sep="\n  ")
        spark.session.stop()
    print("FAILED" if failures else "ok", failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
