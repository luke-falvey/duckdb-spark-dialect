"""Engine runners shared by the differential tests, the fuzzers and the benchmarks.

  SparkOracle   one long-lived local SparkSession (the reference engine)
  DuckRunner    DuckDB with the extension, in a separate worker process, so that a crash or a hang
                is reported as a result instead of killing the caller
  ShellRunner   the `duckdb` shell binary (used with the AddressSanitizer build)

Every run returns a Result. Result.status is one of:
  ok        rows holds the normalized rows
  error     an ordinary error (error holds the first line)
  internal  DuckDB raised an INTERNAL error (the database is invalidated; the worker is restarted)
  crash     the worker process died (error holds the signal)
  timeout   the statement did not finish in time (the worker is restarted)
  sanitizer the ASan / UBSan build reported an error (ShellRunner only)
"""
import datetime
import multiprocessing as mp
import os
import resource
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

TEST_DIR = Path(__file__).resolve().parent
PROJECT = TEST_DIR.parent
if str(TEST_DIR) not in sys.path:
    sys.path.insert(0, str(TEST_DIR))

DEFAULT_EXTENSION = PROJECT / "build" / "spark_dialect.duckdb_extension"


def extension_path():
    return Path(os.environ.get("SPARK_EXTENSION", DEFAULT_EXTENSION)).resolve()


def use_utc():
    os.environ["TZ"] = "UTC"
    time.tzset()


_SCRATCH = []


def _remove_scratch():
    for path in _SCRATCH:
        shutil.rmtree(path, ignore_errors=True)


def scratch_dir(prefix="spark-dialect-"):
    """A fresh working directory, so statements that write files (COPY, EXPORT DATABASE, ...) never
    write into the repository. It is removed when the process that created it exits."""
    import atexit
    if not _SCRATCH:
        atexit.register(_remove_scratch)
    path = tempfile.mkdtemp(prefix=prefix)
    _SCRATCH.append(path)
    return path


@dataclass
class Result:
    status: str
    rows: list = None
    error: str = None
    phase: str = None   # Spark only: "analysis" (spark.sql) or "runtime" (collect)
    schema: str = None
    seconds: float = 0.0
    extra: dict = field(default_factory=dict)

    @property
    def ok(self):
        return self.status == "ok"


def first_line(e, limit=300):
    """The first non-empty line of an exception message (PySpark messages often start with a blank line)."""
    for line in str(e).split("\n"):
        if line.strip():
            return line.strip()[:limit]
    return ""


ERROR_CLASS = re.compile(r"\[([A-Z_][A-Z0-9_]*(?:\.[A-Z][A-Z0-9_]*)*)\]")


def error_class_of(text, exc=None):
    """The error class of a Spark (or extension) error: `getErrorClass()` when the exception has one, else the
    first bracketed upper-case token of the message (`[DIVIDE_BY_ZERO]`, `[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES]`)."""
    if exc is not None and hasattr(exc, "getErrorClass"):
        try:
            cls = exc.getErrorClass()
            if cls:
                return cls
        except Exception:  # noqa: BLE001
            pass
    m = ERROR_CLASS.search(text or "")
    return m.group(1) if m else None


# ----------------------------------------------------------------------------------------------
# Spark

class FileFixtures:
    """`@FILES@` in a statement: the path of the engine's own copy of test/fixtures/files, so that a statement can read
    data files by their absolute path and write next to them. The path is `@FILES@` again in results and errors."""
    MARK = "@FILES@"
    SOURCE = Path(__file__).resolve().parent / "fixtures" / "files"

    def __init__(self):
        self.path = None

    def expand(self, sql):
        if self.MARK not in sql:
            return sql
        if self.path is None:
            self.path = os.path.join(os.path.realpath(scratch_dir("spark-files-")), "files")
            self.restore()
        return sql.replace(self.MARK, self.path)

    def restore(self):
        """Undo what statements wrote."""
        if self.path is not None:
            shutil.rmtree(self.path, ignore_errors=True)
            shutil.copytree(self.SOURCE, self.path)

    def _mask(self, value):
        if isinstance(value, str):
            return value.replace(self.path, self.MARK)
        if type(value) in (list, tuple):
            return type(value)(self._mask(v) for v in value)
        if type(value) is dict:
            return {self._mask(k): self._mask(v) for k, v in value.items()}
        return value

    def mask(self, result):
        if self.path is not None:
            if isinstance(result.rows, list):
                result.rows = self._mask(result.rows)
            result.error = self._mask(result.error)
        return result


class SparkOracle:
    files = FileFixtures()  # (one Spark session in a process)

    def __init__(self, warehouse=None):
        use_utc()
        # The oracle is the pip-installed PySpark on the local file system: a SPARK_HOME would launch another Spark
        # build, and a HADOOP_CONF_DIR would put the warehouse on that cluster's default file system.
        for var in ("SPARK_HOME", "HADOOP_CONF_DIR", "YARN_CONF_DIR", "SPARK_CONF_DIR"):
            os.environ.pop(var, None)
        import pyspark
        from pyspark.sql import SparkSession
        self.warehouse = warehouse or scratch_dir("spark-warehouse-")
        self.spark = (SparkSession.builder.master("local[2]")
                      .config("spark.ui.enabled", "false")
                      .config("spark.sql.session.timeZone", "UTC")
                      .config("spark.hadoop.fs.defaultFS", "file:///")
                      .config("spark.sql.warehouse.dir", Path(self.warehouse).resolve().as_uri())
                      .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
                      .getOrCreate())
        self.spark.sparkContext.setLogLevel("ERROR")
        assert self.spark.version == pyspark.__version__ and self.spark.version.startswith("3.5"), \
            (self.spark.version, pyspark.__version__)
        if not hasattr(self, "replay"):
            self.replay = []
            self.restarts = 0
            # settings applied with set_conf, applied again to the new session of a restart (a JVM killed by one
            # statement must not leave the rest of a file recorded under the default settings)
            self.conf = {}
        for key, value in self.conf.items():
            self.spark.conf.set(key, value)

    def set_conf(self, key, value):
        self.spark.conf.set(key, value)
        self.conf[key] = value

    def unset_conf(self, key):
        self.spark.conf.unset(key)
        self.conf.pop(key, None)

    DEAD_MARKERS = ("Connection refused", "Py4JNetworkError", "SparkContext was shut down",
                    "Cannot call methods on a stopped SparkContext", "Answer from Java side is empty",
                    "java.lang.OutOfMemoryError")

    def _restart(self):
        try:
            self.spark.stop()
        except Exception:  # noqa: BLE001
            pass
        # forget the dead JVM so that getOrCreate() launches a new one
        from pyspark import SparkContext
        from pyspark.sql import SparkSession
        SparkContext._active_spark_context = None
        SparkContext._gateway = None
        SparkContext._jvm = None
        SparkSession._instantiatedSession = None
        SparkSession._activeSession = None
        self.__init__(self.warehouse)
        for sql in self.replay:
            self.run(sql)
        self.restarts += 1

    def run(self, sql, _retry=True):
        r = self._run(sql)
        if r.extra.pop("fatal", False) or (not r.ok and (r.error or "").startswith("An error occurred while calling")
                                            and not self._alive()):
            self._restart()
            return r
        if not r.ok and any(m in (r.error or "") for m in self.DEAD_MARKERS):
            # the JVM died (usually out of memory on a huge result): restart and try once more, so a dead
            # session is not recorded as "Spark rejects this query" for every following query
            self._restart()
            if _retry:
                r = self.run(sql, _retry=False)
                if not r.ok and any(m in (r.error or "") for m in self.DEAD_MARKERS):
                    self._restart()
                    r.status = "crash"
        return r

    def _alive(self):
        """False when the JVM is gone or going (a raw Py4J error, not a Spark error, can mean it is exiting: an
        out-of-memory error in an executor thread exits the JVM shortly after the statement failed)."""
        time.sleep(0.3)
        try:
            return self.spark.sql("SELECT 1").collect()[0][0] == 1
        except Exception:  # noqa: BLE001
            return False

    def _run(self, sql):
        return self.files.mask(self._run_sql(self.files.expand(sql)))

    def _run_sql(self, sql):
        from harness import normalize
        start = time.perf_counter()
        try:
            df = self.spark.sql(sql)
        except Exception as e:  # noqa: BLE001
            text = first_line(e)
            return Result("error", error=text, phase="analysis", seconds=time.perf_counter() - start,
                          extra={"error_class": error_class_of(str(e), e)})
        try:
            try:
                rows = df.collect()
                out = [[normalize(v) for v in row] for row in rows]
            except Exception as e:  # noqa: BLE001
                if _calendar_interval_schema(e):
                    # PySpark has no Python type for Spark's CalendarIntervalType: it cannot even read the schema
                    out, types, names = collect_calendar_intervals(df)
                    return Result("ok", rows=out, schema=df._jdf.schema().simpleString(),
                                  seconds=time.perf_counter() - start, extra={"types": types, "names": names})
                if not _client_side(e):
                    raise
                # the query ran; PySpark's client could not turn a value into a Python object (a year outside
                # 1..9999, a map key Python cannot hash). Collect again without that conversion.
                out = collect_without_client_conversion(df)
            fields = df.schema.fields
            return Result("ok", rows=out, schema=df.schema.simpleString(), seconds=time.perf_counter() - start,
                          extra={"types": [f.dataType.simpleString() for f in fields],
                                 "names": [f.name for f in fields]})
        except Exception as e:  # noqa: BLE001
            # str() of a Py4J error asks the JVM for the Java stack trace: once, and it fails when the JVM is gone
            try:
                full = str(e)
            except Exception as gone:  # noqa: BLE001
                full = f"{type(e).__name__}\nPy4JNetworkError: {gone}"
            text = first_line(full)
            # a fatal JVM error (out of memory on a huge result) can surface as a Py4J wrapper whose first line
            # names no dead marker; the JVM then exits while the next statement runs, which would record that
            # statement as rejected by Spark. Keep this statement's error and start a new JVM for the next one.
            fatal = any(m in full for m in self.DEAD_MARKERS) and not any(m in text for m in self.DEAD_MARKERS)
            try:
                error_class = error_class_of(full, e)
            except Exception:  # noqa: BLE001
                error_class = error_class_of(full)
            return Result("error", error=text, phase="runtime", seconds=time.perf_counter() - start,
                          extra={"error_class": error_class, **({"fatal": True} if fatal else {})})

    def setup(self, statements):
        for sql in statements:
            r = self.run(sql)
            if not r.ok:
                raise RuntimeError(f"spark setup failed: {sql[:200]}: {r.error}")
            self.replay.append(sql)

    def reset(self):
        """Drop every table and view, so the next file / run starts from a clean catalog."""
        self.replay = []
        self.files.restore()
        for sql in ("USE default", "CLEAR CACHE"):
            try:
                self.spark.sql(sql)
            except Exception:  # noqa: BLE001
                pass
        for db in self.spark.catalog.listDatabases():
            if db.name != "default":
                try:
                    self.spark.sql(f"DROP DATABASE IF EXISTS `{db.name}` CASCADE")
                except Exception:  # noqa: BLE001
                    pass
        for t in self.spark.catalog.listTables():
            try:
                if t.isTemporary:
                    self.spark.catalog.dropTempView(t.name)
                elif t.tableType == "VIEW":
                    self.spark.sql(f"DROP VIEW IF EXISTS `{t.name}`")
                else:
                    self.spark.sql(f"DROP TABLE IF EXISTS `{t.name}`")
            except Exception:  # noqa: BLE001
                pass
        for fn in self.spark.catalog.listFunctions():
            if fn.isTemporary and fn.className and not fn.className.startswith("org.apache.spark"):
                try:
                    self.spark.sql(f"DROP TEMPORARY FUNCTION IF EXISTS `{fn.name}`")
                except Exception:  # noqa: BLE001
                    pass

    def stop(self):
        self.spark.stop()


def _spark_error_types(*names):
    """PySpark's (and Py4J's) exception classes, or none when they are not installed (the harness unit tests run
    without pyspark): an error cannot then be one of them."""
    types = []
    for name in names:
        module, _, cls = name.rpartition(".")
        try:
            types.append(getattr(__import__(module, fromlist=[cls]), cls))
        except ImportError:
            pass
    return tuple(types)


def _client_side(e):
    """True for an error PySpark raised in Python while converting the collected rows (not an error of the query)."""
    spark_errors = _spark_error_types("py4j.protocol.Py4JError", "pyspark.errors.PySparkException")
    return isinstance(e, (ValueError, TypeError, OverflowError)) and not isinstance(e, spark_errors)


def _calendar_interval_schema(e):
    """True for PySpark's error reading a schema that holds a CalendarIntervalType (make_interval, interval
    arithmetic on one): the query ran, the client has no Python type for the value."""
    value_error = _spark_error_types("pyspark.errors.PySparkValueError")
    return (bool(value_error) and isinstance(e, value_error)
            and "CANNOT_PARSE_DATATYPE" in str(e) and "interval" in str(e))


_INTERVAL_UNITS = {"years": ("months", 12), "months": ("months", 1), "weeks": ("days", 7), "days": ("days", 1),
                   "hours": ("micros", 3_600_000_000), "minutes": ("micros", 60_000_000),
                   "seconds": ("micros", 1_000_000), "milliseconds": ("micros", 1000), "microseconds": ("micros", 1)}


def parse_calendar_interval(text):
    """A CalendarInterval rendered by CAST(... AS STRING) ('1 years 2 months 25 days 5 hours 7.008009 seconds') as
    the harness's exact interval value (months, days, microseconds)."""
    from decimal import Decimal
    from harness import IntervalParts, normalize
    parts = {"months": 0, "days": 0, "micros": 0}
    tokens = text.split()
    for amount, unit in zip(tokens[0::2], tokens[1::2]):
        field, scale = _INTERVAL_UNITS[unit]
        parts[field] += int(Decimal(amount) * scale)
    return normalize(IntervalParts(parts["months"], parts["days"], parts["micros"]))


def _calendar_to_string(json_type, expr, counter):
    """A Spark expression for `expr` (of the JSON data type `json_type`) with every CalendarInterval inside it as its
    string, or None when the type holds none."""
    if json_type == "interval":
        return f"CAST({expr} AS STRING)"
    if not isinstance(json_type, dict):
        return None
    kind = json_type.get("type")
    if kind == "array":
        counter[0] += 1
        x = f"__iv{counter[0]}"
        inner = _calendar_to_string(json_type["elementType"], x, counter)
        return None if inner is None else f"transform({expr}, {x} -> {inner})"
    if kind == "map":
        counter[0] += 1
        x = f"__iv{counter[0]}"
        k = _calendar_to_string(json_type["keyType"], f"{x}.key", counter)
        v = _calendar_to_string(json_type["valueType"], f"{x}.value", counter)
        if k is None and v is None:
            return None
        return (f"map_from_entries(transform(map_entries({expr}), {x} -> named_struct('key', {k or x + '.key'}, "
                f"'value', {v or x + '.value'})))")
    if kind == "struct":
        parts = []
        changed = False
        for f in json_type["fields"]:
            name = f["name"].replace("`", "``")
            inner = _calendar_to_string(f["type"], f"{expr}.`{name}`", counter)
            changed = changed or inner is not None
            parts.append((f["name"], inner or f"{expr}.`{name}`"))
        if not changed:
            return None
        args = ", ".join(f"'{n.replace(chr(39), chr(92) + chr(39))}', {e}" for n, e in parts)
        return f"if({expr} IS NULL, NULL, named_struct({args}))"
    return None


def _parse_calendar_strings(value, json_type):
    """A collected value whose CalendarIntervals were rendered by _calendar_to_string, normalized, with the
    intervals parsed back into exact parts."""
    from harness import normalize
    if value is None:
        return None
    if json_type == "interval":
        return parse_calendar_interval(value)
    if isinstance(json_type, dict):
        kind = json_type.get("type")
        if kind == "array":
            return ("list", [_parse_calendar_strings(v, json_type["elementType"]) for v in value])
        if kind == "map":
            items = value.items() if isinstance(value, dict) else value
            return ("map", sorted(((_parse_calendar_strings(k, json_type["keyType"]),
                                    _parse_calendar_strings(v, json_type["valueType"])) for k, v in items), key=repr))
        if kind == "struct":
            return ("struct", [_parse_calendar_strings(v, f["type"]) for v, f in zip(value, json_type["fields"])])
    return normalize(value)


def collect_calendar_intervals(df):
    """Collect `df` whose columns hold CalendarIntervalType values (also inside arrays, maps and structs): those
    values are rendered as strings in Spark and parsed back. Returns (rows, types, names)."""
    import json
    schema = json.loads(df._jdf.schema().json())
    fields = schema["fields"]
    jfields = list(df._jdf.schema().fields())
    names = [f["name"] for f in fields]
    types = [f.dataType().simpleString() for f in jfields]
    cols = [f"__c{i}" for i in range(len(fields))]
    counter = [0]
    exprs = []
    for c, f in zip(cols, fields):
        converted = _calendar_to_string(f["type"], c, counter)
        exprs.append(f"{converted} AS {c}" if converted else c)
    rows = df.toDF(*cols).selectExpr(*exprs).collect()
    out = [[_parse_calendar_strings(v, f["type"]) for v, f in zip(row, fields)] for row in rows]
    return out, types, names


def _spark_map_free(dtype):
    """The expression that turns every map inside a value of `dtype` into an array of (key, value) structs, as a
    function of the input expression, or None when the type holds no map."""
    from pyspark.sql import types as T
    counter = [0]

    def build(t):
        if isinstance(t, T.MapType):
            k, v = build(t.keyType), build(t.valueType)
            if k is None and v is None:
                return lambda e: f"map_entries({e})"
            counter[0] += 1
            x = f"__kv{counter[0]}"
            kf, vf = (k or (lambda e: e)), (v or (lambda e: e))
            return lambda e: (f"transform(map_entries({e}), {x} -> named_struct('key', {kf(x + '.key')}, "
                              f"'value', {vf(x + '.value')}))")
        if isinstance(t, T.ArrayType):
            el = build(t.elementType)
            if el is None:
                return None
            counter[0] += 1
            x = f"__el{counter[0]}"
            return lambda e: f"transform({e}, {x} -> {el(x)})"
        if isinstance(t, T.StructType):
            parts = [(f.name, build(f.dataType)) for f in t.fields]
            if all(b is None for _, b in parts):
                return None

            def struct(e):
                args = ", ".join(f"'{n.replace(chr(39), chr(92) + chr(39))}', "
                                 + (b or (lambda x: x))(f"{e}.`{n.replace('`', '``')}`") for n, b in parts)
                return f"if({e} IS NULL, NULL, named_struct({args}))"
            return struct
        return None
    return build(dtype)


def _normalize_spark(value, dtype):
    """normalize() of a value collected by collect_without_client_conversion, read with the column's original type
    (maps arrive as lists of (key, value) rows)."""
    from harness import normalize
    from pyspark.sql import types as T
    if value is None:
        return None
    if isinstance(dtype, T.MapType) and isinstance(value, list):
        return ("map", sorted(((_normalize_spark(kv[0], dtype.keyType), _normalize_spark(kv[1], dtype.valueType))
                               for kv in value), key=repr))
    if isinstance(dtype, T.ArrayType) and isinstance(value, list):
        return ("list", [_normalize_spark(v, dtype.elementType) for v in value])
    if isinstance(dtype, T.StructType) and isinstance(value, tuple):
        return ("struct", [_normalize_spark(v, f.dataType) for v, f in zip(value, dtype.fields)])
    return normalize(value)


def collect_without_client_conversion(df):
    """Collect `df` (normalized rows) when PySpark's own conversion fails: DATE / TIMESTAMP values outside Python's
    datetime range are kept as their internal number (harness.OutOfRange: days / microseconds since the epoch), and
    maps are collected as arrays of (key, value) entries, so keys need not be hashable in Python. Values that convert
    normally come out exactly as from df.collect()."""
    from harness import OutOfRange
    from pyspark.sql import types as T
    schema = df.schema
    names = [f"__c{i}" for i in range(len(schema.fields))]
    exprs = []
    for name, f in zip(names, schema.fields):
        build = _spark_map_free(f.dataType)
        exprs.append(f"{build(name)} AS {name}" if build else name)
    safe = df.toDF(*names).selectExpr(*exprs)

    patched = []

    def patch(cls, kind):
        original = cls.fromInternal

        def from_internal(self, v):
            if v is None:
                return None
            try:
                return original(self, v)
            except (ValueError, OverflowError):
                return OutOfRange(kind, v)
        patched.append((cls, original))
        cls.fromInternal = from_internal

    patch(T.DateType, "date_days")
    patch(T.TimestampType, "ts_micros")
    patch(T.TimestampNTZType, "ts_micros")
    try:
        rows = safe.collect()
    finally:
        for cls, original in patched:
            cls.fromInternal = original
    return [[_normalize_spark(v, f.dataType) for v, f in zip(row, schema.fields)] for row in rows]


# Spark error classes that mean "the query is not valid Spark SQL" (parse or analysis time).
SPARK_ANALYSIS_PREFIXES = ("[PARSE_SYNTAX_ERROR]", "[UNRESOLVED_", "[DATATYPE_MISMATCH", "[WRONG_NUM_ARGS",
                           "[UNSUPPORTED_", "[INVALID_", "[NOT_SUPPORTED_", "[TABLE_OR_VIEW_NOT_FOUND]",
                           "[AMBIGUOUS_", "[MISSING_", "[INCOMPATIBLE_")


def spark_rejects_statically(result):
    """True if Spark rejected the query at parse / analysis time (not a runtime failure)."""
    return (not result.ok) and result.phase == "analysis"


# ----------------------------------------------------------------------------------------------
# DuckDB worker process

def _address_space_bytes():
    """The virtual memory size of this process (Linux), 0 where it is not known."""
    try:
        with open("/proc/self/status") as status:
            for line in status:
                if line.startswith("VmSize:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def _has_interval(dtype):
    if getattr(dtype, "id", None) == "interval":
        return True
    try:
        children = dtype.children
    except Exception:  # noqa: BLE001
        return False
    return any(_has_interval(child) for _, child in children)


def _child_types(dtype):
    try:
        return dict(dtype.children)
    except Exception:  # noqa: BLE001
        return {}


def _total_micros(td):
    return (td.days * 86400 + td.seconds) * 1_000_000 + td.microseconds


def _merge_interval_parts(value, arrow_value, dtype):
    """A value from fetchall() with its intervals replaced by IntervalParts: months and days from Arrow, the
    microseconds the rest of the timedelta (Arrow's nanoseconds overflow past ~106 days)."""
    from harness import IntervalParts
    if value is None or arrow_value is None or not _has_interval(dtype):
        return value
    kind = dtype.id
    if kind == "interval":
        m, d = arrow_value.months, arrow_value.days
        return IntervalParts(m, d, _total_micros(value) - (30 * m + d) * 86_400_000_000)
    children = _child_types(dtype)
    if kind in ("list", "array"):
        child = children.get("child")
        return [_merge_interval_parts(v, a, child) for v, a in zip(value, arrow_value)]
    if kind == "struct" and isinstance(value, dict) and isinstance(arrow_value, dict):
        return {k: _merge_interval_parts(v, arrow_value.get(k), children.get(k)) for k, v in value.items()}
    if kind == "map" and isinstance(value, dict) and "key" not in value:
        vt = children.get("value")
        return {k: _merge_interval_parts(v, a[1], vt) for (k, v), a in zip(value.items(), arrow_value)}
    return value


def _arrow_interval_value(arrow_value, dtype):
    """A value of an interval-holding column from Arrow alone (when fetchall() cannot convert an interval)."""
    from harness import IntervalParts
    if arrow_value is None:
        return None
    kind = getattr(dtype, "id", None)
    children = _child_types(dtype)
    if kind == "interval":
        return IntervalParts(arrow_value.months, arrow_value.days, arrow_value.nanoseconds // 1000)
    if kind in ("list", "array"):
        return [_arrow_interval_value(v, children.get("child")) for v in arrow_value]
    if kind == "struct" and isinstance(arrow_value, dict):
        return {k: _arrow_interval_value(v, children.get(k)) for k, v in arrow_value.items()}
    if kind == "map":
        return {k: _arrow_interval_value(v, children.get("value")) for k, v in arrow_value}
    return arrow_value


def fetch_with_interval_parts(rel, types, con=None):
    """rel.fetchall(), except that intervals (also inside lists, structs and maps) come back as
    harness.IntervalParts (months, days, microseconds): DuckDB's Python client turns an interval into a timedelta
    with 30-day months, which cannot tell 1 month from 30 days. Months and days are read through Arrow
    (month_day_nano_interval); pyarrow is required for results with intervals."""
    interval_columns = [i for i, t in enumerate(types) if _has_interval(t)]
    if not interval_columns:
        return rel.fetchall()
    try:
        import pyarrow  # noqa: F401
    except ImportError as e:
        raise RuntimeError("the comparison of interval results needs pyarrow (pip install pyarrow)") from e
    try:
        rows = rel.fetchall()
    except OverflowError:
        rows = None  # an interval beyond Python's timedelta: Arrow alone below
    table = rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.fetch_arrow_table()
    if rows is not None and table.num_rows != len(rows):
        return rows  # a nondeterministic query: keep the first execution
    parts = {i: table.column(i).to_pylist() for i in interval_columns}
    if rows is None:
        others = [i for i in range(table.num_columns) if i not in interval_columns]
        if others:
            renamed = table.rename_columns([f"c{i}" for i in range(table.num_columns)])
            rest = con.from_arrow(renamed.select([f"c{i}" for i in others])).fetchall()
        else:
            rest = [()] * table.num_rows
        rows = []
        for r in range(table.num_rows):
            it = iter(rest[r])
            rows.append(tuple(_arrow_interval_value(parts[i][r], types[i]) if i in parts else next(it)
                              for i in range(table.num_columns)))
        return rows
    return [tuple(_merge_interval_parts(v, parts[i][r], types[i]) if i in parts else v for i, v in enumerate(row))
            for r, row in enumerate(rows)]


#: statements that only read: binding them again cannot change any state
#: statements that only read: queries, and DESCRIBE / SHOW, which DuckDB binds as a query over the catalog
READ_ONLY = re.compile(r"\s*\(*\s*(SELECT|WITH|VALUES|FROM|DESC|DESCRIBE|SHOW)\b", re.I)


class ApiInconsistency(Exception):
    """con.sql() raised a bind error for a statement that execute() runs: reported as a FAIL (harness.judge)."""


def bind_error_fallback(sql, stage, error, execute):
    """The error compared for a statement whose con.sql() failed.

    The Python relation API (con.sql()) binds without DuckDB's rebind hook (ClientContextState::OnPlanningError), which
    spark_strict uses to report DuckDB's type errors as Spark's DATATYPE_MISMATCH; the CLI and execute() honour it. So
    when con.sql() raises a BinderException, a NotImplementedException (DuckDB's "Cannot combine types" of a VALUES
    list), a ConversionException ("Unimplemented type for cast") or a CatalogException (a table that does not exist:
    Spark's TABLE_OR_VIEW_NOT_FOUND) at bind time for a read-only statement (a query, DESCRIBE or SHOW), the statement is run with
    `execute` and the error that raises is the one compared (whatever its type). If execute() succeeds instead, that is
    an API inconsistency: stage "api_inconsistency", a FAIL. Anything else is returned unchanged. Set
    DUCK_NO_EXECUTE_FALLBACK=1 to disable the fallback (to count the cases it changes).
    A statement run without values for its parameter markers (SELECT ?, SELECT :p) is run with `execute` too, from either
    stage: the relation API checks the values when it binds (?) or executes ($name), outside the hook that reports
    Spark's UNBOUND_SQL_PARAMETER; DuckDB checks them before the statement binds, so the error is an analysis one.
    Returns (stage, error)."""
    def parameter_error(e):
        text = str(e)
        return (type(e).__name__ in ("InvalidInputException", "BinderException")
                and ("Values were not provided for the following parameters" in text or "[UNBOUND_SQL_PARAMETER]" in text))

    # (not for a statement already run with execute(): "multi")
    if (stage in ("bind", "exec") and parameter_error(error) and READ_ONLY.match(sql)
            and os.environ.get("DUCK_NO_EXECUTE_FALLBACK") != "1"):
        try:
            execute(sql)
        except Exception as again:  # noqa: BLE001
            return ("bind" if parameter_error(again) else stage), again
        return "api_inconsistency", ApiInconsistency(f"con.sql() raised but execute() succeeded: {first_line(error)}")
    if (stage != "bind" or type(error).__name__ not in ("BinderException", "NotImplementedException", "ConversionException",
                                                       "CatalogException")
            or not READ_ONLY.match(sql)
            or os.environ.get("DUCK_NO_EXECUTE_FALLBACK") == "1"):
        return stage, error
    try:
        execute(sql)
    except Exception as again:  # noqa: BLE001
        return stage, again
    return "api_inconsistency", ApiInconsistency(f"con.sql() raised but execute() succeeded: {first_line(error)}")


def _duck_worker(conn, extension, dialect, load_extension, workdir, memory_mb=None):
    use_utc()
    os.chdir(workdir)
    import duckdb
    from harness import duck_internal_error, duck_type_to_spark, normalize_typed

    try:
        con = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                     "allow_extensions_metadata_mismatch": "true"})
        if load_extension:
            con.execute(f"LOAD '{extension}'")
        con.execute("SET TimeZone = 'UTC'")
        if memory_mb:
            # DuckDB's own limit, below the process limit, so large operators spill or fail cleanly
            con.execute(f"SET memory_limit = '{max(256, memory_mb // 2)}MB'")
        if dialect:
            con.execute(f"SET current_dialect = '{dialect}'")
        if memory_mb:
            # a runaway statement fails with an allocation error instead of exhausting the machine's memory. The
            # limit is on top of the address space the started worker already reserves (DuckDB's threads and
            # allocator reserve several GB of it, more with more cores), not an absolute size
            import resource
            limit = _address_space_bytes() + memory_mb * 1024 * 1024
            resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
        conn.send(("ready", None))
    except Exception as e:  # noqa: BLE001
        conn.send(("failed", first_line(e)))
        return

    while True:
        try:
            msg = conn.recv()
        except MemoryError:
            # the statement never reached DuckDB (a 1 MB statement in a worker near its limit, nightly seed 9203)
            os._exit(WORKER_RECEIVE_OOM)
        if msg is None:
            return
        sql, timeout, want_rows = msg
        timer = threading.Timer(timeout, con.interrupt) if timeout else None
        if timer:
            timer.daemon = True
            timer.start()
        start = time.perf_counter()
        stage = "bind"
        try:
            try:
                rel = con.sql(sql)
                stage = "exec"
                types = rel.types if rel is not None else []
                rows = fetch_with_interval_parts(rel, types, con) if rel is not None else []
                names = list(rel.columns) if rel is not None else []
            except duckdb.InvalidInputException as e:
                if "Expected exactly one SQL statement" not in str(e):
                    raise
                # token rewrites such as INSERT OVERWRITE produce several statements; a binder or parser error of
                # one of them is still an analysis error
                stage = "multi"
                rows = con.execute(sql).fetchall()
                types = []
                names = []
            elapsed = time.perf_counter() - start
            if want_rows:
                out = [[normalize_typed(v, types[i] if i < len(types) else None) for i, v in enumerate(row)]
                       for row in rows]
            else:
                out = len(rows)
            info = {"spark_types": [duck_type_to_spark(t) for t in types], "names": names}
            reply = ("ok", out, None, [str(t) for t in types], elapsed, info)
        except Exception as e:  # noqa: BLE001
            elapsed = time.perf_counter() - start
            stage, e = bind_error_fallback(sql, stage, e, con.execute)
            # (a Python MemoryError while the rows are converted has no message: name it)
            text = first_line(e) or f"{type(e).__name__} (no message; stage {stage})"
            if isinstance(e, duckdb.InterruptException) or "INTERRUPT" in text.upper():
                status = "timeout"
            elif duck_internal_error(text, type(e).__name__):
                status = "internal"
            else:
                status = "error"
            if stage == "multi":
                stage = "bind" if isinstance(e, (duckdb.BinderException, duckdb.ParserException)) else "exec"
            reply = (status, None, text, None, elapsed, {"exc": type(e).__name__, "stage": stage})
        finally:
            if timer:
                timer.cancel()
        conn.send(reply)
        if reply[0] == "internal":
            return  # the database is invalidated after an internal error


#: exit code of a worker whose Python side had no memory left to receive a statement
WORKER_RECEIVE_OOM = 86


class DuckRunner:
    """DuckDB (+ extension) in a worker process. dialect=None keeps DuckDB's default dialect."""

    def __init__(self, dialect="spark", load_extension=True, timeout=10.0, extension=None, workdir=None,
                 memory_mb=None):
        self.dialect = dialect
        # virtual memory a worker process may add after it started
        self.memory_mb = memory_mb or int(os.environ.get("DUCK_WORKER_MEMORY_MB", "4096"))
        self.load_extension = load_extension
        self.timeout = timeout
        self.extension = str(extension or extension_path())
        self.workdir = workdir or scratch_dir("duck-work-")
        self.replay = []          # statements re-run after a restart (setup state)
        self.restarts = 0
        self.files = FileFixtures()
        self._ctx = mp.get_context("spawn")
        self._proc = None
        self._conn = None

    # -- process management
    def _start(self):
        # the worker's RLIMIT_AS counts glibc's per-thread malloc arenas (64 MB of address space each): with the
        # default arenas the limit was reached late in long runs (c6_function_args) and a failed mmap surfaced as a
        # SIGSEGV / exit 1 in unrelated statements (window / session_window, slice, equal_null, ...)
        # (glibc reads it when the worker starts, so it is set in the environment the spawn inherits and only there)
        parent, child = self._ctx.Pipe()
        self._proc = self._ctx.Process(target=_duck_worker, daemon=True,
                                       args=(child, self.extension, self.dialect, self.load_extension, self.workdir,
                                             self.memory_mb))
        previous = os.environ.get("MALLOC_ARENA_MAX")
        os.environ["MALLOC_ARENA_MAX"] = previous or "1"
        try:
            self._proc.start()
        finally:
            if previous is None:
                del os.environ["MALLOC_ARENA_MAX"]
        child.close()
        self._conn = parent
        if not parent.poll(120):
            raise RuntimeError("duckdb worker did not start")
        try:
            kind, err = parent.recv()
        except EOFError:
            self._proc.join(5)
            raise RuntimeError(f"duckdb worker died while starting (exit code {self._proc.exitcode}); "
                               "a too small DUCK_WORKER_MEMORY_MB can cause this") from None
        if kind != "ready":
            raise RuntimeError(f"duckdb worker failed to start: {err}")
        self.files.restore()
        for sql in self.replay:
            self._send(sql, self.timeout, False)

    def _kill(self):
        if self._proc is not None:
            if self._proc.is_alive():
                self._proc.kill()
            self._proc.join(5)
        self._proc = None
        self._conn = None

    def restart(self):
        self._kill()
        self.restarts += 1
        self._start()

    def close(self):
        if self._conn is not None:
            try:
                self._conn.send(None)
            except (BrokenPipeError, OSError):
                pass
        if self._proc is not None:
            self._proc.join(5)
        self._kill()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # -- running
    def _send(self, sql, timeout, want_rows):
        return self.files.mask(self._send_sql(self.files.expand(sql), timeout, want_rows))

    def _send_sql(self, sql, timeout, want_rows):
        self._conn.send((sql, timeout, want_rows))
        # the worker interrupts itself at `timeout`; give it a grace period before killing it
        wait = (timeout or 3600) + 3
        if not self._conn.poll(wait):
            return Result("timeout", error=f"no answer after {wait:.0f}s (killed)", seconds=wait)
        try:
            status, rows, error, types, elapsed, info = self._conn.recv()
        except (EOFError, ConnectionResetError):
            # a worker that dumps core or is reaped by the OOM killer can take longer than a few seconds to exit;
            # wait for it, so that the finding names the signal instead of "exit None"
            self._proc.join(60)
            code = self._proc.exitcode
            if code == WORKER_RECEIVE_OOM:
                return Result("worker_oom", error="the test worker ran out of memory receiving the statement")
            sig = -code if code is not None and code < 0 else None
            name = signal.Signals(sig).name if sig else f"exit {code}"
            return Result("crash", error=f"worker died: {name}")
        extra = {"types": types}
        extra.update(info or {})
        if error:
            extra["error_class"] = error_class_of(error)
        return Result(status, rows=rows, error=error, seconds=elapsed, extra=extra)

    def run(self, sql, timeout=None, want_rows=True):
        if self._proc is None:
            self._start()
        r = self._send(sql, timeout or self.timeout, want_rows)
        if r.status == "worker_oom":
            # not a finding: DuckDB has not seen the statement. A fresh worker has its whole allowance
            self.restart()
            r = self._send(sql, timeout or self.timeout, want_rows)
            if r.status == "worker_oom":
                self.restart()
                r = Result("error", error=r.error)
        if r.status in ("crash", "timeout", "internal"):
            # crash: the process is gone; internal: the database is invalidated;
            # timeout: the interrupt may not have been honoured
            if r.status == "timeout" and self._proc is not None and self._proc.is_alive() and "killed" not in (r.error or ""):
                pass  # interrupted cleanly; the connection is still usable
            else:
                self.restart()
        return r

    def setup(self, statements):
        for sql in statements:
            r = self.run(sql)
            if not r.ok:
                raise RuntimeError(f"duckdb setup failed: {sql[:200]}: {r.error}")
            # (a statement run again, e.g. the fuzz tables re-created under a new time zone, moves to the end)
            if sql in self.replay:
                self.replay.remove(sql)
            self.replay.append(sql)

    def set_setting(self, key, value):
        """`SET key = value`, kept for a restart: the worker replays it in order with the setup statements (an
        internal error restarts the worker; without it the queries after one ran under the default settings,
        conf-fuzz seed 9164)."""
        sql = f"SET {key} = {value}"
        r = self.run(sql)
        if r.ok:
            self._forget_setting(key)
            self.replay.append(sql)
        return r

    def reset_setting(self, key):
        """`RESET key`: a restarted worker starts from the default, so the kept `SET key` is dropped."""
        r = self.run(f"RESET {key}")
        self._forget_setting(key)
        return r

    def _forget_setting(self, key):
        self.replay = [sql for sql in self.replay if not re.fullmatch(rf"SET {re.escape(key)} = .*", sql, re.S)]


# ----------------------------------------------------------------------------------------------
# DuckDB shell binary (sanitizer builds)

SANITIZER_MARKERS = ("ERROR: AddressSanitizer", "runtime error:", "ERROR: LeakSanitizer",
                     "SUMMARY: UndefinedBehaviorSanitizer", "SUMMARY: AddressSanitizer")


def _abs_if_path(binary):
    binary = str(binary)
    return str(Path(binary).resolve()) if os.sep in binary or Path(binary).exists() else binary


def process_group_rss(pgid):
    """The resident set size, in bytes, of every process in a process group (Linux /proc; 0 where unavailable)."""
    total = 0
    page = os.sysconf("SC_PAGE_SIZE") if hasattr(os, "sysconf") else 4096
    try:
        entries = os.listdir("/proc")
    except OSError:
        return 0
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat", "rb") as f:
                stat = f.read().decode("ascii", "replace")
        except OSError:
            continue  # the process exited
        # the command name is in parentheses and may hold spaces: the fields after it are space-separated
        fields = stat[stat.rfind(")") + 2:].split()
        # fields[0] is the state (field 3 of stat(5)): pgrp is field 5, rss (pages) field 24
        if len(fields) > 21 and fields[2] == str(pgid):
            total += int(fields[21]) * page
    return total


class ShellRunner:
    """Runs statements through a `duckdb` shell binary that has the extension statically linked.

    run_batch() sends many statements in one process, each followed by a marker query, and reports
    the first statement after which the process crashed or the sanitizer complained."""

    def __init__(self, binary, dialect="spark", timeout=60.0, workdir=None, extension=None):
        # the shell runs in a scratch working directory, so paths given relative to the caller's directory
        # (CI passes asan/duckdb) are made absolute; a bare name like "duckdb" is still looked up on PATH
        self.binary = _abs_if_path(binary)
        # the extension built with the same sanitizer flags as the shell (build-asan/extension/...)
        self.extension = str(Path(extension).resolve()) if extension else None
        self.dialect = dialect
        self.timeout = timeout
        self.workdir = workdir or scratch_dir("duck-shell-")
        self.files = FileFixtures()
        self.env = dict(os.environ, TZ="UTC",
                        ASAN_OPTIONS="detect_leaks=0:abort_on_error=1:symbolize=1",
                        UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=1")

    #: the main thread's stack (RLIMIT_STACK, KB) of the shell process. DuckDB bounds nesting with
    #: max_expression_depth = 1000, a depth its binder reaches within the default 8 MB in a release build; an
    #: AddressSanitizer build's frames are several times larger, so 500 nested NOTs overflowed the 8 MB stack in native
    #: DuckDB and in the dialect alike (nightly 47979892028; with a 1 MB stack both crash past about 650 levels in a release
    #: build). The sanitizer shell gets the stack that keeps DuckDB's own limit reachable; deeper input is still refused
    #: by that limit, and an unbounded recursion still overflows and is reported.
    stack_kb = 64 * 1024

    def _preexec(self):
        try:
            soft, hard = resource.getrlimit(resource.RLIMIT_STACK)
            want = self.stack_kb * 1024
            if hard != resource.RLIM_INFINITY:
                want = min(want, hard)
            if soft != resource.RLIM_INFINITY and soft < want:
                resource.setrlimit(resource.RLIMIT_STACK, (want, hard))
        except (ValueError, OSError):
            pass

    @staticmethod
    def _terminate(sql):
        sql = sql.rstrip()
        # an unterminated comment / string would swallow the marker; the shell needs a ';'
        return sql if sql.endswith(";") else sql + ";"

    def _script(self, statements):
        lines = [".bail off"]
        if self.extension:
            lines.append(f"LOAD '{self.extension}';")
        lines.append("SET TimeZone = 'UTC';")
        if self.memory_limit:
            lines.append(f"SET memory_limit = '{self.memory_limit}';")
        if self.max_temp_directory_size:
            lines.append(f"SET max_temp_directory_size = '{self.max_temp_directory_size}';")
        if self.dialect:
            lines.append(f"SET current_dialect = '{self.dialect}';")
        for i, sql in enumerate(statements):
            lines.append(self._terminate(self.files.expand(sql)))
            # reset the dialect-independent part of the input state: close any open quote / comment
            lines.append(f"SELECT 'MARK_{i}';")
        return "\n".join(lines) + "\n"

    # a statement can print without bound (a huge range(), repeat(), explode()); the shell's output goes to files in the
    # working directory instead of memory, and the shell is stopped once they grow past this many bytes
    max_output = 256 << 20
    # ... or grow without bound in memory: a non-terminating recursive CTE (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL
    # SELECT + 1 FROM r WHERE n < 3) ..., native DuckDB behaviour) grew ~14 MB/s in release and several times that
    # under AddressSanitizer, until the runner itself was starved (nightly seed 9166, mutate-sanitizer). RLIMIT_AS is
    # unusable with ASan's shadow memory, so the runner reads the process group's resident set from /proc and stops
    # the batch past this many bytes, reported like a timeout (not a finding)
    # (3 GB: a hosted runner has 7 GB, shared with the Python harness; repeat('a', 2147483646) peaks at 2.4 GB in release
    # and finishes)
    max_rss = 3 << 30
    # DuckDB's own buffer limit in the shell (an ordinary error past it, which the shell pass does not report), and its
    # spill limit: past memory_limit a recursive CTE's ColumnDataCollection spills to the temp directory instead
    memory_limit = "2GB"
    max_temp_directory_size = "2GB"
    _rss_interval = 0.5
    # how much of each output the runner keeps as text: the start and the end (a sanitizer report is at the end)
    _EXCERPT = 1 << 20

    def run_batch(self, statements, timeout=None):
        """Returns (status, index, detail): status ok | crash | sanitizer | timeout | internal.

        A batch that runs past the timeout or prints more than max_output is stopped and reported as a timeout."""
        script = self._script(statements).encode("utf-8", "surrogateescape")
        limit = timeout or self.timeout
        os.makedirs(self.workdir, exist_ok=True)
        with tempfile.TemporaryFile(dir=self.workdir) as out_f, tempfile.TemporaryFile(dir=self.workdir) as err_f:
            # -no-agent: the shell switches to an agent output format when AI_AGENT is set
            p = subprocess.Popen([self.binary, "-unsigned", "-no-agent", "-batch", "-noheader", "-csv", ":memory:"],
                                 stdin=subprocess.PIPE, stdout=out_f, stderr=err_f, cwd=self.workdir, env=self.env,
                                 start_new_session=True, preexec_fn=self._preexec)
            feeder = threading.Thread(target=self._feed, args=(p, script), daemon=True)
            feeder.start()
            stopped = None
            deadline = time.monotonic() + limit
            next_rss = time.monotonic() + self._rss_interval
            while p.poll() is None:
                if time.monotonic() > deadline:
                    stopped = "batch timed out"
                elif os.fstat(out_f.fileno()).st_size + os.fstat(err_f.fileno()).st_size > self.max_output:
                    stopped = f"batch output passed {self.max_output >> 20} MB"
                elif self.max_rss and time.monotonic() >= next_rss:
                    next_rss = time.monotonic() + self._rss_interval
                    if process_group_rss(p.pid) > self.max_rss:
                        stopped = f"batch passed {self.max_rss / (1 << 30):g} GB RSS"
                if stopped:
                    # the whole process group, so nothing it started keeps writing to the output files
                    try:
                        os.killpg(p.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    p.wait()
                    break
                time.sleep(0.02)
            feeder.join(timeout=5)
            last, out_internal, _ = self._scan(out_f)
            _, err_internal, err = self._scan(err_f)
        if any(m in err for m in SANITIZER_MARKERS):
            return "sanitizer", last + 1, self._sanitizer_summary(err)
        if stopped:
            return "timeout", last + 1, stopped
        if p.returncode < 0:
            return "crash", last + 1, f"signal {signal.Signals(-p.returncode).name}"
        internal = err_internal or out_internal
        if internal:
            return "internal", self._internal_index(None, None, last), internal[:300]
        return "ok", None, None

    @staticmethod
    def _feed(p, data):
        try:
            p.stdin.write(data)
            p.stdin.close()
        except OSError:  # the shell exited (or was stopped) before reading all of its input
            pass

    @classmethod
    def _scan(cls, f):
        """Reads an output file in chunks: (last MARK_n, first INTERNAL Error line, excerpt of the text)."""
        f.seek(0, os.SEEK_END)
        size = f.tell()
        f.seek(0)
        last, internal, tail = -1, None, b""
        head = b""
        while True:
            chunk = f.read(4 << 20)
            if not chunk:
                break
            # keep a little of the previous chunk so a match split across two chunks is still found
            text = (tail + chunk).decode("utf-8", "replace")
            marks = re.findall(r"MARK_(\d+)", text)
            if marks:
                last = max(last, int(marks[-1]))
            if internal is None:
                m = re.search(r"INTERNAL Error[^\n]*", text)
                if m:
                    internal = m.group(0)
            if len(head) < cls._EXCERPT:
                head += chunk[: cls._EXCERPT - len(head)]
            tail = chunk[-256:]
        if size <= 2 * cls._EXCERPT:
            f.seek(0)
            excerpt = f.read()
        else:
            f.seek(size - cls._EXCERPT)
            excerpt = head + b"\n...\n" + f.read()
        return last, internal, excerpt.decode("utf-8", "replace")

    @staticmethod
    def _internal_index(out, err, last):
        return last + 1

    @staticmethod
    def _sanitizer_summary(err):
        lines = [ln for ln in err.splitlines() if any(m in ln for m in SANITIZER_MARKERS) or re.match(r"\s+#\d+ ", ln)]
        return "\n".join(lines[:12])[:2000]

    def run(self, sql, timeout=None):
        status, _, detail = self.run_batch([sql], timeout)
        return Result(status, error=detail)


def find_shell(build_dir):
    for cand in (Path(build_dir) / "duckdb", Path(build_dir) / "tools" / "shell" / "duckdb"):
        if cand.exists():
            return cand
    found = shutil.which("duckdb")
    return Path(found) if found else None
