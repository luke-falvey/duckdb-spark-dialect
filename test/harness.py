"""Shared helpers for the Spark-vs-DuckDB differential tests.

Case files (test/cases/*.sql) hold one statement per block; blocks are separated by blank lines.
Comment lines starting with `-- @` are directives for the block that follows:

  -- @setup          run in both engines before the checks, results not compared
  -- @nondeterministic  only check that both engines succeed (rand(), now(), ...)
  -- @ordered        compare rows in order (default: in order iff the query has a top-level ORDER BY)
  -- @unordered      compare rows as a multiset even with ORDER BY (ties in sort keys)
  -- @skip <reason>  do not run in DuckDB (documented gap)
  -- @set key=value  (repeatable) set before the case in both engines and restore afterwards; in DuckDB this is
                     `SET key = value` / `RESET key`, so the case also tests the dialect's RESET
  -- @xfail <id> <reason>  the case is expected to fail (XFAIL); if it passes it is XPASS, which fails the run

File-level directive, in the leading comment lines of a case file (before the first statement):

  -- @config spark.sql.ansi.enabled=true   Spark conf for the whole file: make_golden.py sets it in Spark
                                           (and unsets it afterwards), run_duckdb.py runs `SET key = value`
                                           in the dialect before the file's cases. Repeat for several confs.
  -- @matrix key=v1,v2[,v3]                the file is recorded and compared once per combination of the values
                                           of all `@matrix` lines (repeatable; the product), on top of `@config`
  -- @exact                                floats compare bit for bit (-0.0 differs from 0.0, NaN equals NaN) and
                                           decimals compare exactly; used by the generated type matrices
  -- @strict_error_class                   require exact Spark error classes in spark_strict

Besides the rows, a case compares the column types (Spark's `simpleString` against DuckDB's type mapped by
`duck_type_to_spark`), the number of columns and the names of aliased / plain columns, and for errors the phase
(analysis = DuckDB parse / bind, runtime = DuckDB execution).
"""
import datetime
import decimal
import math
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent


class Case:
    def __init__(self, file, index, sql, directives):
        self.file = file
        self.index = index
        self.sql = sql
        self.directives = directives

    @property
    def id(self):
        return f"{self.file}:{self.index}"

    def has(self, name):
        return name in self.directives

    @property
    def sets(self):
        return list(getattr(self, "set_list", []))

    @property
    def xfail(self):
        """(id, reason) from `-- @xfail <id> <reason>`, or None."""
        if "xfail" not in self.directives:
            return None
        parts = self.directives["xfail"].split(None, 1)
        return (parts[0] if parts else "xfail", parts[1] if len(parts) > 1 else "")

    @property
    def ordered(self):
        if self.has("unordered"):
            return False
        if self.has("ordered"):
            return True
        # crude top-level ORDER BY detection: last ORDER BY outside parentheses
        depth = 0
        lowered = re.sub(r"'[^']*'", "''", self.sql.lower())
        found = False
        i = 0
        while i < len(lowered):
            c = lowered[i]
            if c == "(":
                depth += 1
            elif c == ")":
                depth -= 1
            elif depth == 0 and lowered.startswith("order by", i):
                found = True
            i += 1
        return found


def order_by_only_ordinals(sql):
    """Whether the statement's last top-level ORDER BY lists only integer literals (`ORDER BY 2 DESC, 1`): under
    spark.sql.orderByOrdinal=false those sort by constants, which Spark's optimizer removes, so the rows have no
    order to compare."""
    lowered = re.sub(r"'[^']*'", "''", sql.lower())
    depth, start = 0, None
    for i, c in enumerate(lowered):
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        elif depth == 0 and lowered.startswith("order by", i):
            start = i + len("order by")
    if start is None:
        return False
    clause = re.split(r"\b(?:limit|offset)\b", lowered[start:])[0].strip().rstrip(";").strip()
    items = [item.strip() for item in clause.split(",")]
    key = re.compile(r"[0-9]+(\s+(asc|desc))?(\s+nulls\s+(first|last))?")
    return bool(items) and all(key.fullmatch(item) for item in items)


def file_config(path):
    """The `-- @config key=value` settings in the leading comment lines of a case file, in order."""
    conf = []
    for line in Path(path).read_text().splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not stripped.startswith("--"):
            break
        m = re.match(r"--\s*@config\s+([\w.]+)\s*=\s*(.*)", stripped)
        if m:
            conf.append((m.group(1), m.group(2).strip()))
    return conf


def file_directives(path):
    """`@config` (list of (key, value)), `@matrix` (list of (key, [values])) and `@exact` (bool) from the leading
    comment lines of a case file."""
    matrix, exact, strict_error_class = [], False, False
    for line in Path(path).read_text().splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not stripped.startswith("--"):
            break
        m = re.match(r"--\s*@matrix\s+([\w.]+)\s*=\s*(.*)", stripped)
        if m:
            matrix.append((m.group(1), [v.strip() for v in m.group(2).split(",") if v.strip() != ""]))
        elif re.match(r"--\s*@exact\b", stripped):
            exact = True
        elif re.match(r"--\s*@strict_error_class\b", stripped):
            strict_error_class = True
    return {"config": file_config(path), "matrix": matrix, "exact": exact, "strict_error_class": strict_error_class}


def matrix_combinations(matrix):
    """The product of all `@matrix` lines: a list of tuples of (key, value); [()] when there is no matrix."""
    combos = [()]
    for key, values in matrix:
        combos = [c + ((key, v),) for c in combos for v in values]
    return combos


def config_slug(pairs):
    """A short file-name-safe name of a configuration (a sequence of (key, value))."""
    if not pairs:
        return ""
    return "_".join(re.sub(r"[^A-Za-z0-9_.=+-]", "-", f"{k.replace('spark.sql.', '')}={v}") for k, v in pairs)


def case_file_name(path):
    """Name of a case file under test/cases, with directories folded in (`types/c1.sql` -> `types__c1.sql`)."""
    path = Path(path).resolve()
    try:
        rel = path.relative_to(ROOT / "cases")
    except ValueError:
        return path.name
    return "__".join(rel.parts)


def load_cases(paths):
    cases = []
    for path in paths:
        path = Path(path)
        text = path.read_text()
        blocks = re.split(r"\n\s*\n", text)
        index = 0
        for block in blocks:
            directives = {}
            set_list = []
            sql_lines = []
            for line in block.strip().splitlines():
                stripped = line.strip()
                m = re.match(r"--\s*@(\w+)\s*(.*)", stripped)
                if m:
                    if m.group(1) == "set":
                        kv = re.match(r"([\w.]+)\s*=\s*(.*)", m.group(2).strip())
                        if kv:
                            set_list.append((kv.group(1), kv.group(2).strip()))
                    else:
                        directives[m.group(1)] = m.group(2).strip()
                elif stripped.startswith("--") and not sql_lines:
                    continue
                else:
                    sql_lines.append(line)
            sql = "\n".join(sql_lines).strip().rstrip(";").strip()
            if not sql:
                continue
            index += 1
            case = Case(case_file_name(path), index, sql, directives)
            case.set_list = set_list
            cases.append(case)
    return cases


FLOAT_REL = 1e-9
FLOAT_ABS = 1e-12


class OutOfRange(tuple):
    """A DATE / TIMESTAMP that Python's datetime cannot hold (year 0, negative years, years after 9999): normalized
    to `("date_days", days since 1970-01-01)` or `("ts_micros", microseconds since 1970-01-01 00:00:00)`, the internal
    value of both engines (proleptic Gregorian calendar). Built by the Spark collector's fallback (engines.py) and from
    the text DuckDB's client returns for such values (`duck_out_of_range`)."""

    def __new__(cls, kind, value):
        return super().__new__(cls, (kind, int(value)))


def days_from_civil(year, month, day):
    """Days since 1970-01-01 of a proleptic Gregorian date with an astronomical year (1 BC = year 0)."""
    year -= month <= 2
    era = year // 400  # floor division: the 400-year era of negative years too
    yoe = year - era * 400
    doy = (153 * (month + (-3 if month > 2 else 9)) + 2) // 5 + day - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


DUCK_TEMPORAL_TEXT = re.compile(r"(\d+)-(\d\d)-(\d\d)( \(BC\))?(?: (\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?)?"
                                r"(?:([+-])(\d\d)(?::?(\d\d))?(?::?(\d\d))?)?")


def duck_out_of_range(text, kind):
    """DuckDB's client returns a DATE / TIMESTAMP outside Python's range as text (`0001-01-01 (BC)`,
    `10000-01-01 00:00:00`, `... +00` for TIMESTAMP WITH TIME ZONE): the OutOfRange value, or None."""
    m = DUCK_TEMPORAL_TEXT.fullmatch(text.strip())
    if not m:
        return None
    year = int(m.group(1))
    if m.group(4):
        year = 1 - year
    days = days_from_civil(year, int(m.group(2)), int(m.group(3)))
    if kind == "date":
        return OutOfRange("date_days", days)
    seconds = int(m.group(5) or 0) * 3600 + int(m.group(6) or 0) * 60 + int(m.group(7) or 0)
    if m.group(9):
        offset = int(m.group(10)) * 3600 + int(m.group(11) or 0) * 60 + int(m.group(12) or 0)
        seconds -= offset if m.group(9) == "+" else -offset
    micros = int((m.group(8) or "").ljust(6, "0")[:6] or 0)
    return OutOfRange("ts_micros", (days * 86400 + seconds) * 1_000_000 + micros)


def normalize(value):
    """Map engine-specific Python values onto a common, comparable representation."""
    if value is None:
        return None
    if isinstance(value, OutOfRange):
        # a value Python can hold after all (PySpark's fromtimestamp fails for 0001-01-01 00:00:00 too) is normalized
        # like any other, so both engines produce the same form
        kind, n = value
        try:
            if kind == "date_days":
                return ("date", datetime.date(1970, 1, 1) + datetime.timedelta(days=n))
            return ("ts", datetime.datetime(1970, 1, 1) + datetime.timedelta(microseconds=n))
        except OverflowError:
            return (kind, n)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, int):
        return ("num", decimal.Decimal(value))
    if isinstance(value, decimal.Decimal):
        if value.is_nan():
            return ("nan",)
        return ("num", value.normalize() if value != 0 else decimal.Decimal(0))
    if isinstance(value, float):
        if math.isnan(value):
            return ("nan",)
        if math.isinf(value):
            return ("inf", value > 0)
        return ("float", value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return ("bytes", bytes(value))
    if isinstance(value, str):
        return ("str", value)
    if isinstance(value, datetime.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        return ("ts", value)
    if isinstance(value, datetime.date):
        return ("date", value)
    if isinstance(value, datetime.time):
        return ("time", value)
    if isinstance(value, IntervalParts):
        return ("interval_parts", (value.months, value.days, value.micros))
    if isinstance(value, datetime.timedelta):
        return ("interval", value)
    if isinstance(value, dict):
        return ("map", sorted(((normalize(k), normalize(v)) for k, v in value.items()), key=repr))
    if hasattr(value, "asDict"):  # pyspark Row (struct)
        return ("struct", [normalize(v) for v in value])
    if isinstance(value, tuple):
        return ("struct", [normalize(v) for v in value])
    if isinstance(value, list):
        return ("list", [normalize(v) for v in value])
    return ("other", repr(value))


def normalize_typed(value, dtype):
    """Normalize a DuckDB value using its column type (DuckDB returns both STRUCT and MAP as dict)."""
    if value is None or dtype is None:
        return normalize(value)
    kind = getattr(dtype, "id", None)
    if isinstance(value, str) and kind in ("date", "timestamp", "timestamp with time zone"):
        # outside Python's datetime range DuckDB's client returns the value as text
        out = duck_out_of_range(value, "date" if kind == "date" else "timestamp")
        return normalize(out if out is not None else value)
    if kind not in ("struct", "map", "list", "array"):
        return normalize(value)
    children = dtype.children
    if kind == "struct" and isinstance(value, dict):
        return ("struct", [normalize_typed(value.get(name), t) for name, t in children])
    if kind == "map" and isinstance(value, dict):
        kt, vt = children[0][1], children[1][1]
        if getattr(kt, "id", None) in ("struct", "map", "list", "array", "union"):
            # keys that Python cannot hash: DuckDB's client returns {'key': [keys], 'value': [values]}
            pairs = zip(value.get("key") or [], value.get("value") or [])
        else:
            pairs = value.items()
        return ("map", sorted(((normalize_typed(k, kt), normalize_typed(v, vt)) for k, v in pairs), key=repr))
    if kind in ("list", "array") and isinstance(value, (list, tuple)):
        ct = children[0][1] if children else None
        return ("list", [normalize_typed(v, ct) for v in value])
    return normalize(value)


class IntervalParts(tuple):
    """An interval's exact fields (months, days, microseconds), as Spark's CalendarInterval and DuckDB's INTERVAL
    keep them."""
    __slots__ = ()

    def __new__(cls, months, days, micros):
        return super().__new__(cls, (int(months), int(days), int(micros)))

    months = property(lambda self: self[0])
    days = property(lambda self: self[1])
    micros = property(lambda self: self[2])


EXACT = False  # set by the runners for `@exact` files; see exact_mode()


class exact_mode:
    """Context manager: compare floats bit for bit and decimals exactly inside the block."""

    def __init__(self, on=True):
        self.on = on

    def __enter__(self):
        global EXACT
        self.previous, EXACT = EXACT, self.on

    def __exit__(self, *exc):
        global EXACT
        EXACT = self.previous


def _exact_equal(a, b):
    """`@exact` comparison of two scalar tags: floats by bit pattern (NaN equals NaN), numbers by exact value."""
    if a[0] == "float" or b[0] == "float":
        if a[0] != b[0]:
            return False
        return a[1] == b[1] and math.copysign(1.0, a[1]) == math.copysign(1.0, b[1])
    if a[0] == "num" and b[0] == "num":
        return a[1] == b[1]
    return None


def values_equal(a, b):
    if EXACT and a is not None and b is not None and a[0] in ("num", "float") and b[0] in ("num", "float"):
        return bool(_exact_equal(a, b))
    if a == b:
        return True
    if a is None or b is None:
        return False
    # numbers: int / decimal / float compare numerically
    numeric = ("num", "float")
    if EXACT and a[0] == "float" and b[0] == "float":
        return _exact_equal(a, b)
    # exact interval parts (months, days, microseconds): a CalendarInterval compares all three; a day-time interval
    # (timedelta) has no months and compares its total time; a year-month interval (a number of months) only months
    if a[0] == "interval_parts" or b[0] == "interval_parts":
        parts, other = (a, b) if a[0] == "interval_parts" else (b, a)
        months, days, micros = parts[1]
        if other[0] == "interval_parts":
            return parts[1] == other[1]
        if other[0] == "interval":
            # a day-time interval has no months
            return months == 0 and isinstance(other[1], datetime.timedelta) and \
                datetime.timedelta(days=days, microseconds=micros) == other[1]
        if other[0] == "num":
            return days == 0 and micros == 0 and other[1] == months
        return False
    # PySpark returns year-month intervals as a number of months; DuckDB's client as 30-day months
    if a[0] == "num" and b[0] == "interval":
        return b[1] == datetime.timedelta(days=30 * int(a[1])) and a[1] == int(a[1])
    if b[0] == "num" and a[0] == "interval":
        return values_equal(b, a)
    if a[0] == "num" and b[0] == "num":
        return False  # integers and decimals are exact (equal ones returned above)
    if a[0] in numeric and b[0] in numeric:
        fa, fb = float(a[1]), float(b[1])
        if fa == fb:
            return True
        # relative tolerance, plus an absolute one for results that should be zero but carry rounding noise
        # from a different summation order (e.g. covar_pop of values that cancel: 0.0 vs 1.1e-16)
        return abs(fa - fb) <= FLOAT_REL * max(abs(fa), abs(fb)) or abs(fa - fb) <= FLOAT_ABS
    if a[0] != b[0]:
        return False
    if a[0] in ("list", "struct"):
        return len(a[1]) == len(b[1]) and all(values_equal(x, y) for x, y in zip(a[1], b[1]))
    if a[0] == "map":
        return len(a[1]) == len(b[1]) and all(
            values_equal(ka, kb) and values_equal(va, vb) for (ka, va), (kb, vb) in zip(a[1], b[1]))
    return False


def rows_equal(ra, rb):
    return len(ra) == len(rb) and all(values_equal(x, y) for x, y in zip(ra, rb))


def sort_key(row):
    return repr([("~", repr(v)) if v is not None else ("", "") for v in row])


def results_equal(expected, actual, ordered):
    if len(expected) != len(actual):
        return False
    if not ordered:
        expected = sorted(expected, key=sort_key)
        actual = sorted(actual, key=sort_key)
        if all(rows_equal(a, b) for a, b in zip(expected, actual)):
            return True
        # float rounding can change the sort order; fall back to greedy matching
        remaining = list(actual)
        for row in expected:
            for i, cand in enumerate(remaining):
                if rows_equal(row, cand):
                    del remaining[i]
                    break
            else:
                return False
        return True
    return all(rows_equal(a, b) for a, b in zip(expected, actual))


# ----------------------------------------------------------------------------------------------
# Column types

def duck_type_to_spark(dtype):
    """Spark's `DataType.simpleString()` for a DuckDB type object (`duckdb.DuckDBPyType`).

    The mapping is the one the extension documents (see `SparkTypeName` in src/spark_functions.cpp). Rules:
      * `CHAR(n)` / `VARCHAR(n)` columns are `VARCHAR` in DuckDB and `string` in Spark query results.
      * An untyped NULL is `void`.
      * DuckDB `TIMESTAMP` is `timestamp`, `TIMESTAMP WITH TIME ZONE` is `timestamp` too, `INTERVAL` is `interval`
        (Spark's CalendarIntervalType); the extension's alias types `spark_interval_<range>` are Spark's interval
        ranges (`interval day to second`), and the alias type `spark_timestamp_ntz` is `timestamp_ntz`. A plain `TIMESTAMP`
        is NOT widened to match: a case whose Spark type is `timestamp_ntz` where the dialect lost the alias (or an
        interval range the dialect does not type yet) fails on its type and carries an `@xfail types-ntz` /
        `@xfail types-interval` entry.
      * `HUGEINT` stays `hugeint` (no Spark type); the extension returns `BIGINT` for `sum` of integers.
      * `UNION` and other DuckDB-only types keep their DuckDB name in lower case.
    """
    alias = str(dtype)
    if str(getattr(dtype, "id", "")).lower() == "interval" and alias.startswith("spark_interval_"):
        # the extension's alias types of Spark's interval ranges (spark_interval_day_to_second)
        return "interval " + alias[len("spark_interval_"):].replace("_", " ")
    if str(getattr(dtype, "id", "")).lower() == "timestamp" and alias == "spark_timestamp_ntz":
        # the extension's alias type of TIMESTAMP_NTZ (plan 9.3 step 1)
        return "timestamp_ntz"
    kind = str(getattr(dtype, "id", dtype)).lower()
    simple = {"boolean": "boolean", "tinyint": "tinyint", "smallint": "smallint", "integer": "int",
              "bigint": "bigint", "float": "float", "double": "double", "varchar": "string", "blob": "binary",
              "date": "date", "timestamp": "timestamp", "timestamp with time zone": "timestamp",
              "interval": "interval", "null": "void", "hugeint": "hugeint", "uhugeint": "uhugeint",
              "utinyint": "utinyint", "usmallint": "usmallint", "uinteger": "uinteger", "ubigint": "ubigint",
              "time": "time", "uuid": "uuid"}
    if kind in simple:
        return simple[kind]
    children = []
    try:
        children = list(dtype.children)
    except Exception:  # noqa: BLE001
        pass
    if kind == "decimal":
        params = dict(children)
        return f"decimal({params.get('precision')},{params.get('scale')})"
    if kind in ("list", "array"):
        return f"array<{duck_type_to_spark(children[0][1])}>"
    if kind == "map":
        return f"map<{duck_type_to_spark(children[0][1])},{duck_type_to_spark(children[1][1])}>"
    if kind == "struct":
        return "struct<" + ",".join(f"{name}:{duck_type_to_spark(t)}" for name, t in children) + ">"
    return kind


def normalize_spark_type(text):
    """A Spark type string with `char(n)` / `varchar(n)` folded to `string` (Spark reports `string` in results)."""
    return re.sub(r"\b(?:var)?char\(\d+\)", "string", text)


def types_equal(spark_types, duck_types):
    """Column types of Spark (simpleString list) and DuckDB (already mapped by duck_type_to_spark)."""
    if spark_types is None or duck_types is None:
        return True
    return [normalize_spark_type(t) for t in spark_types] == [normalize_spark_type(t) for t in duck_types]


# ----------------------------------------------------------------------------------------------
# Column names

PLAIN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def gating_names(spark_names, sql=""):
    """Indexes of the columns whose name is compared strictly: explicit aliases (`AS name`) and plain column
    references (`SELECT a, b FROM ...`). A name that Spark generates from an expression (`(1 + 1)`, `count(1)`, `1`, and
    `x` for `CAST(x AS INT)`) is report-only. Detected from the statement text, which is approximate on purpose: a
    name counts only if it is a plain identifier that follows `AS` or stands alone between `SELECT` / `,` and `,` /
    `FROM` / the end."""
    flat = re.sub(r"'(?:[^']|'')*'", "''", sql)
    gating = []
    for i, name in enumerate(spark_names):
        if not PLAIN_NAME.match(name) or spark_names.count(name) > 1:
            # duplicates cannot all be aliases or references (Spark names `CAST(ts AS STRING)` as `ts`)
            continue
        quoted = re.escape(name)
        alias = re.search(rf"\bAS\s+`?{quoted}`?(?![A-Za-z0-9_])", flat, re.I)
        bare = re.search(rf"(?:\bSELECT\s+(?:DISTINCT\s+)?|,\s*)(?:\w+\.)?`?{quoted}`?\s*(?:,|\bFROM\b|$)", flat, re.I)
        if alias or bare:
            gating.append(i)
    return gating


def names_status(spark_names, duck_names, sql=""):
    """('ok', None) / ('count', detail) / ('gating', detail) / ('report', detail)."""
    if spark_names is None or duck_names is None:
        return ("ok", None)
    if len(spark_names) != len(duck_names):
        return ("count", f"{len(spark_names)} columns in Spark, {len(duck_names)} in DuckDB")
    gating = set(gating_names(spark_names, sql))
    bad_gating = [(i, spark_names[i], duck_names[i]) for i in gating if spark_names[i] != duck_names[i]]
    if bad_gating:
        return ("gating", f"column names differ: " + ", ".join(f"{s!r} vs {d!r}" for _, s, d in bad_gating))
    bad = [(spark_names[i], duck_names[i]) for i in range(len(spark_names)) if spark_names[i] != duck_names[i]]
    if bad:
        return ("report", "generated names differ: " + ", ".join(f"{s!r} vs {d!r}" for s, d in bad[:3]))
    return ("ok", None)


# ----------------------------------------------------------------------------------------------
# Judging one case

GATED_ERROR_CLASSES = (
    "DATATYPE_MISMATCH", "CAST_INVALID_INPUT", "CAST_OVERFLOW", "CANNOT_CAST_DATATYPE", "ARITHMETIC_OVERFLOW",
    "DIVIDE_BY_ZERO", "INTERVAL_DIVIDED_BY_ZERO", "NUMERIC_VALUE_OUT_OF_RANGE", "INVALID_ARRAY_INDEX",
    "INVALID_ARRAY_INDEX_IN_ELEMENT_AT", "DUPLICATED_MAP_KEY", "NULL_MAP_KEY", "INCOMPATIBLE_DATA_FOR_TABLE",
    "INVALID_CONF_VALUE", "CANNOT_MODIFY_CONFIG", "WRONG_NUM_ARGS", "UNRESOLVED_COLUMN", "UNRESOLVED_ROUTINE")

COMMANDS = ("INSERT", "CREATE", "DROP", "ALTER", "TRUNCATE", "USE", "CACHE", "UNCACHE", "REFRESH", "DELETE",
            "UPDATE", "MERGE", "CLEAR", "ADD", "MSCK", "ANALYZE", "SET", "RESET", "COMMENT", "REPAIR")


SCHEMA_EXEMPT = ("EXPLAIN",)

CATALOG_COMMANDS = ("SHOW", "DESCRIBE", "DESC")

#: rows of Spark's catalog output that depend on the machine or the clock (SQLQueryTestSuite masks the same ones):
#: the value of these keys is not compared
CATALOG_MASKED_KEYS = ("Created Time", "Last Access", "Location", "Owner")
#: values masked inside a catalog value, as Spark 3.5.10's SQLQueryTestHelper.replaceNotIncludedMsg does
#: (SQLQueryTestHelper.scala:51, :56): the writer-dependent byte count of `Partition Statistics` (the row count after it
#: is compared) and the wall-clock transient_lastDdlTime
CATALOG_MASKED_PATTERNS = ((re.compile(r"^\d+(?= bytes)"), "<masked>", "Partition Statistics"),
                           (re.compile(r"transient_lastDdlTime=\d+"), "transient_lastDdlTime=<masked>", None))


def is_schema_exempt(sql):
    """Statements whose output schema is an engine detail (EXPLAIN): rows are compared, the column types and names
    are not."""
    words = sql.lstrip("( ").split(None, 1)
    return bool(words) and words[0].upper() in SCHEMA_EXEMPT


def is_catalog_command(sql):
    """SHOW / DESCRIBE: Spark's output shape (column names and types, row order) is compared, with the
    machine-dependent values of CATALOG_MASKED_KEYS masked."""
    words = sql.lstrip("( ").split(None, 2)
    return bool(words) and words[0].upper() in CATALOG_COMMANDS


def catalog_rows_ordered(sql):
    """Spark sorts every listing (SHOW TBLPROPERTIES by key, SHOW TABLES per section, ...): rows compare in order."""
    return True


def mask_catalog_rows(rows):
    """The rows of a catalog command with the values of CATALOG_MASKED_KEYS replaced (a row `key, value, ...`, and
    the `Key: value` lines inside SHOW TABLE EXTENDED's information text)."""
    def text(v):
        if isinstance(v, (list, tuple)) and len(v) == 2 and v[0] == "str":
            return v[1]
        return v if isinstance(v, str) else None

    def masked_lines(value):
        lines = value.split("\n")
        out = [f"{line.split(':', 1)[0]}: <masked>" if line.split(":", 1)[0] in CATALOG_MASKED_KEYS else line
               for line in lines]
        return "\n".join(out)

    out = []
    for row in rows:
        row = list(row)
        first = text(row[0]) if row else None
        if first in CATALOG_MASKED_KEYS and len(row) > 1:
            row[1] = ("str", "<masked>") if isinstance(row[1], (list, tuple)) else "<masked>"
        for pattern, replacement, key in CATALOG_MASKED_PATTERNS:
            for i, v in enumerate(row):
                t = text(v)
                if t is not None and (key is None or (i == 1 and first == key)):
                    masked = pattern.sub(replacement, t)
                    if masked != t:
                        row[i] = ("str", masked) if isinstance(v, (list, tuple)) else masked
        for i, v in enumerate(row):
            t = text(v)
            if t is not None and "\n" in t and any(f"\n{k}: " in "\n" + t for k in CATALOG_MASKED_KEYS):
                row[i] = ("str", masked_lines(t)) if isinstance(v, (list, tuple)) else masked_lines(t)
        out.append(row)
    return out


def is_command(sql):
    words = sql.lstrip("( ").split(None, 1)
    if bool(words) and words[0].upper() == "WITH":
        # WITH ... INSERT: a DML statement with a CTE
        return re.search(r"\)\s*INSERT\s+(INTO|OVERWRITE)\b", sql, re.I) is not None
    if bool(words) and words[0].upper() == "FROM":
        # FROM t INSERT INTO a SELECT ... [INSERT INTO b SELECT ...]: Spark's multi-insert, a DML statement
        unquoted = re.sub(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`", "''", sql)
        return re.search(r"\bINSERT\s+(INTO|OVERWRITE)\b", unquoted, re.I) is not None
    return bool(words) and words[0].upper() in COMMANDS


def duck_internal_error(text, exc):
    # Spark can reject a query during analysis with [INTERNAL_ERROR]. A tagged
    # BinderException is not a DuckDB internal error and does not invalidate the worker.
    if exc == "BinderException" and text.startswith("Binder Error: [INTERNAL_ERROR] "):
        text = text.removeprefix("Binder Error: [INTERNAL_ERROR] ")
    return "INTERNAL" in text


def error_class_matches(spark_class, duck_class):
    """Spark's error class against the extension's: equal, or equal up to the first `.` when the extension does
    not emit the sub-class. Both without a class agree (Spark expert ruling: Spark 3.5 raises many errors whose
    getErrorClass() is null, and a user observes null from both); one side without a class does not."""
    if not spark_class and not duck_class:
        return True
    if not spark_class or not duck_class:
        return False
    if spark_class == duck_class:
        return True
    if "." in duck_class:
        return False
    return spark_class.split(".")[0] == duck_class


_ERROR_CLASSES = None


def spark_error_classes():
    """Spark 3.5.10's error classes (test/spark35_error_classes.json, scripts/gen_error_classes.py)."""
    global _ERROR_CLASSES
    if _ERROR_CLASSES is None:
        _ERROR_CLASSES = json.loads((ROOT / "spark35_error_classes.json").read_text())["classes"]
    return _ERROR_CLASSES


def is_spark_error_class(error_class):
    """A class (or class.sub-class) that Spark 3.5.10 defines."""
    main, _, sub = error_class.partition(".")
    entry = spark_error_classes().get(main)
    return entry is not None and (not sub or sub in entry["subClass"])


def sqlstate_of(error_class):
    """Spark 3.5's getSqlState() for an error class: the SQLSTATE of its main class, None for no class or a class
    without one. A class Spark does not define has no SQLSTATE either (`?` marks it, so it never agrees)."""
    if not error_class:
        return None
    if not is_spark_error_class(error_class):
        return "?"
    return spark_error_classes()[error_class.split(".")[0]]["sqlState"]


def sqlstate_matches(spark_class, duck_class):
    """Both engines raise and the dialect's error has the SQLSTATE Spark's has (getSqlState(), null included)."""
    return sqlstate_of(spark_class) == sqlstate_of(duck_class)


def class_is_gated(spark_class, relative_file):
    """Plan 9.6: gating in spark_strict for these classes in files under types/ and settings/."""
    if not spark_class or not (relative_file.startswith("types__") or relative_file.startswith("settings__")):
        return False
    return spark_class.split(".")[0] in GATED_ERROR_CLASSES


class Outcome:
    """kind: PASS, LENIENT, PHASE, FAIL (never XFAIL / XPASS: those are applied by the runner).
    notes: report-only observations (`names`, `class`)."""

    def __init__(self, kind, detail="", notes=None):
        self.kind = kind
        self.detail = detail
        self.notes = notes or {}

    def __iter__(self):
        yield self.kind
        yield self.detail

    def __repr__(self):
        return f"Outcome({self.kind!r}, {self.detail!r})"


def zone_from_spark(zone_id):
    """A tzinfo for a Spark session time zone id (region ids, `Z`, `+h`, `+hh:mm`, `UTC+05:30`, short ids), or None for
    UTC / an id this helper does not know."""
    import datetime as dt
    import re as _re
    import zoneinfo
    if not zone_id or zone_id in ("UTC", "Z", "GMT", "UT"):
        return None
    short = {"EST": "-05:00", "MST": "-07:00", "HST": "-10:00", "PST": "America/Los_Angeles", "IST": "Asia/Kolkata",
             "JST": "Asia/Tokyo", "CST": "America/Chicago", "AET": "Australia/Sydney"}
    zone_id = short.get(zone_id, zone_id)
    offset = _re.sub(r"^(UTC|GMT|UT)(?=[+-])", "", zone_id)
    m = _re.fullmatch(r"([+-])(\d{1,2})(?::?(\d{2}))?(?::?(\d{2}))?", offset)
    if m:
        seconds = int(m.group(2)) * 3600 + int(m.group(3) or 0) * 60 + int(m.group(4) or 0)
        return dt.timezone(dt.timedelta(seconds=-seconds if m.group(1) == "-" else seconds))
    try:
        return zoneinfo.ZoneInfo(zone_id)
    except Exception:  # noqa: BLE001
        return None


def parse_spark_type(text):
    """A Spark `simpleString` as a tree: ("array", t), ("map", k, v), ("struct", [(name, t)]) or the atomic name."""
    def parse(i):
        for kind in ("array<", "map<", "struct<"):
            if text.startswith(kind, i):
                i += len(kind)
                if kind == "array<":
                    t, i = parse(i)
                    return ("array", t), i + 1
                if kind == "map<":
                    k, i = parse(i)
                    v, i = parse(i + 1)
                    return ("map", k, v), i + 1
                fields = []
                while text[i] != ">":
                    colon = text.index(":", i)
                    name = text[i:colon]
                    t, i = parse(colon + 1)
                    fields.append((name, t))
                    if text[i] == ",":
                        i += 1
                return ("struct", fields), i + 1
        j = i
        depth = 0
        while j < len(text) and (depth or text[j] not in ",>"):
            depth += text[j] == "("
            depth -= text[j] == ")"
            j += 1
        return text[i:j], j
    try:
        return parse(0)[0]
    except (ValueError, IndexError):
        return text


def instants(rows, spark_types, zone):
    """DuckDB returns a Spark TIMESTAMP as the wall clock time in the session zone (one naive TIMESTAMP type);
    PySpark returns the instant as a naive datetime in the process time zone (UTC in the tests). For the values whose
    Spark type is `timestamp` (top-level columns and inside arrays, maps and structs) convert the wall clock time to the
    instant, so that equal instants compare equal."""
    if zone is None or not spark_types or not any("timestamp" in t for t in spark_types):
        return rows
    import datetime as dt
    epoch = dt.datetime(1970, 1, 1)

    def instant(v):
        if v[0] == "ts":
            wall = v[1]
            micros = (wall - epoch) // dt.timedelta(microseconds=1)
        elif v[1] < 0:  # ts_micros before 0001: the local mean time
            wall = dt.datetime(1, 1, 2)
            micros = v[1]
        else:  # ts_micros after 9999: the zone's last rules recur yearly (java.time ZoneRules extrapolates them), and
            # 400 Gregorian years (146097 days) repeat the dates and weekdays, so the offset is the one of the same
            # wall clock 400 * k years earlier (not the winter offset of 9999-12-30: DST applies after 9999 too)
            micros = v[1]
            cycle = 146097 * 86400 * 1_000_000
            limit = (dt.datetime(9999, 12, 30) - epoch) // dt.timedelta(microseconds=1)
            shifted = micros - cycle * ((micros - limit) // cycle + 1)
            wall = epoch + dt.timedelta(microseconds=shifted)
        offset = wall.replace(tzinfo=zone).utcoffset()
        return normalize(OutOfRange("ts_micros", micros - offset // dt.timedelta(microseconds=1)))

    def convert(v, t):
        if v is None:
            return v
        if t == "timestamp" and v[0] in ("ts", "ts_micros"):
            return instant(v)
        if isinstance(t, tuple):
            if t[0] == "array" and v[0] == "list":
                return ("list", [convert(x, t[1]) for x in v[1]])
            if t[0] == "map" and v[0] == "map":
                return ("map", sorted(((convert(k, t[1]), convert(x, t[2])) for k, x in v[1]), key=repr))
            if t[0] == "struct" and v[0] == "struct" and len(v[1]) == len(t[1]):
                return ("struct", [convert(x, ft) for x, (_, ft) in zip(v[1], t[1])])
        return v
    types = [parse_spark_type(t) for t in spark_types]
    return [[convert(v, types[i]) if i < len(types) else v for i, v in enumerate(row)] for row in rows]


TYPE_NAME_TEXT = re.compile(
    r"interval(?: (?:year|month|day|hour|minute|second)(?: to (?:month|hour|minute|second))?)?"
    r"|(?:boolean|tinyint|smallint|int|integer|bigint|hugeint|float|double|string|binary|date|timestamp|timestamp_ntz"
    r"|timestamp_ltz|void|time|uuid|u?(?:tiny|small|big|huge)?int|uinteger)"
    r"|(?:decimal|char|varchar)\(\d+(?:,\s*-?\d+)?\)|(?:array|map|struct)<[A-Za-z0-9_<>,:() `]*>")
TYPE_FAMILIES = {
    "interval": lambda t: re.sub(r"\binterval (?:year|month|day|hour|minute|second)(?: to (?:month|hour|minute|second))?",
                                 "interval", t),
    "timestamp_ntz": lambda t: re.sub(r"\btimestamp_ntz\b", "timestamp", t),
}


def _erase_type_names(rows, erase):
    """Rows with every string value that is a type name (a `typeof()` column) passed through `erase`."""
    def one(v):
        if v is not None and v[0] == "str" and TYPE_NAME_TEXT.fullmatch(v[1]):
            return ("str", erase(v[1]))
        return v
    return [[one(v) for v in row] for row in rows]


def type_names_only(spark_rows, duck_rows, spark_types, duck_types, ordered, sql=""):
    """For a FAIL on rows or column types: ' [only type names differ: <family>]' when the difference disappears once the
    type names of a family are erased (Spark's interval ranges -> `interval`, `timestamp_ntz` -> `timestamp`, `other`:
    any type name), in the column types and in `typeof()` values, the rest of the rows being equal; '' otherwise. The
    xfail classifier keys on it: `types-interval` / `types-ntz` / `ansi-implicit-cast` are only for these cases."""
    if spark_types is None or duck_types is None:
        return ""
    with_typeof = "typeof" in sql.lower()
    if spark_rows is not None and not with_typeof:
        return ""
    families = [("interval", [TYPE_FAMILIES["interval"]]), ("timestamp_ntz", [TYPE_FAMILIES["timestamp_ntz"]]),
                ("interval, timestamp_ntz", list(TYPE_FAMILIES.values())), ("other", None)]
    for name, erasers in families:
        if erasers is None:
            erase = lambda t: "<type>"  # noqa: E731
            types_same = len(spark_types) == len(duck_types)
        else:
            def erase(t, erasers=erasers):
                for e in erasers:
                    t = e(t)
                return t
            types_same = types_equal([erase(t) for t in spark_types], [erase(t) for t in duck_types])
        if not types_same:
            continue
        if spark_rows is not None and not results_equal(_erase_type_names(spark_rows, erase),
                                                        _erase_type_names(duck_rows, erase), ordered):
            continue
        return f" [only type names differ: {name}]"
    return ""


def judge(sql, ordered, directives, expected, result, dialect="spark", relative_file="", exact=False, session_zone=None,
          strict_error_class=False):
    """Compare Spark's recorded result with one DuckDB result.

    expected: golden entry (ok, rows, types, names, error, phase, error_class).
    result:   engines.Result of the dialect run (status, rows, error, extra{types? spark_types, names, stage,
              error_class}).
    Outcomes: FAIL for crashes / internal errors, an error where Spark succeeds, different rows, column types,
    column count or aliased column names; for a Spark error: PASS ("both error") when the phase matches, PHASE
    (FAIL in spark_strict) when it does not; when DuckDB succeeds, LENIENT (FAIL in spark_strict) if Spark rejected
    the query at parse / analysis time (the lenient dialect accepts more SQL), FAIL if Spark failed at run time (the
    query is valid Spark SQL and Spark raises an error for these values: rows instead of that error are a different
    result, in both dialects).
    The error class (and the SQLSTATE Spark gives it) is a FAIL in spark_strict when it differs; generated column names
    are a FAIL in both dialects when they differ (phase 7: both were report-only before; notes keep both measures)."""
    strict = dialect == "spark_strict"
    notes = {}
    duck_error = None if result.status == "ok" else result.error
    extra = result.extra or {}
    if result.status in ("crash", "timeout", "internal") or (
            duck_error and duck_internal_error(duck_error, extra.get("exc"))):
        return Outcome("FAIL", f"duckdb internal error: ({result.status}) {duck_error}")
    if extra.get("stage") == "api_inconsistency":
        return Outcome("FAIL", f"duckdb API inconsistency: {duck_error}")
    if not expected["ok"]:
        if duck_error is None:
            if expected.get("phase") == "runtime":
                return Outcome("FAIL", f"rows where Spark raises a run-time error [{expected.get('error_class')}]: "
                                       f"{expected['error'][:120]}")
            if strict:
                return Outcome("FAIL", f"LENIENT in strict mode; spark error: {expected['error'][:120]}")
            return Outcome("LENIENT", f"spark error: {expected['error'][:120]}")
        spark_phase = expected.get("phase")
        duck_phase = {"bind": "analysis", "exec": "runtime"}.get(extra.get("stage"))
        spark_class = expected.get("error_class")
        duck_class = extra.get("error_class")
        notes["class"] = error_class_matches(spark_class, duck_class)
        notes["classes"] = (spark_class, duck_class)
        notes["sqlstate"] = sqlstate_matches(spark_class, duck_class)
        if spark_phase and duck_phase and spark_phase != duck_phase:
            detail = (f"error phase: spark {spark_phase} [{spark_class}], duckdb {duck_phase} ({extra.get('exc')}); "
                      f"{duck_error[:100]}")
            return Outcome("FAIL" if strict else "PHASE", detail, notes)
        if strict and (strict_error_class and spark_class != duck_class or
                       not notes["class"] and class_is_gated(spark_class, relative_file)):
            return Outcome("FAIL", f"error class: spark {spark_class}, duckdb {duck_class}; {duck_error[:100]}", notes)
        if strict and (not notes["class"] or not notes["sqlstate"]):
            # phase 7: spark_strict reports Spark's error class (and so its SQLSTATE) for every error
            return Outcome("FAIL", f"spark_strict error class: spark {spark_class} ({sqlstate_of(spark_class)}), duckdb "
                                   f"{duck_class} ({sqlstate_of(duck_class)}); {duck_error[:100]}", notes)
        return Outcome("PASS", "both error", notes)
    if duck_error is not None:
        return Outcome("FAIL", f"duckdb error: {duck_error}")
    command = is_command(sql)
    if command and expected["rows"] == []:
        # DDL / DML: Spark returns no rows, DuckDB a row count; the data is checked by later queries
        return Outcome("PASS", "")
    catalog = is_catalog_command(sql)
    expected_rows = expected["rows"]
    if "nondeterministic" not in directives:
        actual_rows = instants(result.rows, expected.get("types"), zone_from_spark(session_zone))
        if catalog:
            ordered = catalog_rows_ordered(sql)
            expected_rows = mask_catalog_rows(expected_rows)
            actual_rows = mask_catalog_rows(actual_rows)
        with exact_mode(exact):
            same = results_equal(expected_rows, actual_rows, ordered)
        if not same:
            with exact_mode(exact):
                tag = type_names_only(expected_rows, actual_rows, expected.get("types"), extra.get("spark_types"),
                                      ordered, sql)
            return Outcome("FAIL", f"rows differ{tag}\n      spark:  {expected['rows'][:5]}\n      duckdb: {result.rows[:5]}")
    if not command and not is_schema_exempt(sql):
        duck_types = extra.get("spark_types")
        if not types_equal(expected.get("types"), duck_types):
            tag = type_names_only(None, None, expected.get("types"), duck_types, ordered, sql)
            return Outcome("FAIL", f"column types differ{tag}\n      spark:  {expected.get('types')}\n"
                                   f"      duckdb: {duck_types}")
        status, detail = names_status(expected.get("names"), extra.get("names"), sql)
        notes["names"] = status
        if status == "report":
            notes["names_detail"] = [(s, d) for s, d in zip(expected["names"], extra["names"]) if s != d]
        if status in ("count", "gating", "report") or (catalog and status != "ok"):
            # phase 7: generated names (`(a + 1)`, `count(1)`) are compared like the names the user chose; a catalog
            # command's column names are part of its output shape
            return Outcome("FAIL", detail, notes)
    return Outcome("PASS", "", notes)


# ----------------------------------------------------------------------------------------------
# Golden files

import gzip  # noqa: E402
import pickle  # noqa: E402


def golden_dir(extra=()):
    d = ROOT / "golden"
    slug = config_slug(extra)
    return d / slug if slug else d


def golden_candidates(path, extra=()):
    name = case_file_name(path)
    d = golden_dir(extra)
    return [d / (name + ".pkl"), d / (name + ".pkl.gz")]


def golden_exists(path, extra=()):
    return any(p.exists() for p in golden_candidates(path, extra))


def load_golden(path, extra=()):
    for p in golden_candidates(path, extra):
        if p.exists():
            data = p.read_bytes()
            return pickle.loads(gzip.decompress(data) if p.suffix == ".gz" else data)
    raise FileNotFoundError(f"no golden file for {case_file_name(path)} {config_slug(extra)}: run make_golden.py")


def uses_gz(path):
    """Generated files (types/, settings/, spark_corpus/) are stored compressed."""
    name = case_file_name(path)
    return name.startswith(("types__", "settings__", "spark_corpus__"))


def save_golden(path, extra, golden):
    name = case_file_name(path)
    d = golden_dir(extra)
    d.mkdir(parents=True, exist_ok=True)
    for p in golden_candidates(path, extra):
        p.unlink(missing_ok=True)
    if uses_gz(path):
        (d / (name + ".pkl.gz")).write_bytes(gzip.compress(pickle.dumps(golden), 6, mtime=0))
    else:
        (d / (name + ".pkl")).write_bytes(pickle.dumps(golden))


# ----------------------------------------------------------------------------------------------
# Expected failures (test/xfail.toml)

import fnmatch  # noqa: E402
import tomllib  # noqa: E402

XFAIL_FILE = ROOT / "xfail.toml"


RUN_COMBOS = set()  # (case file name, configuration slug) pairs that run in this process, for the stale-entry check


class XfailEntry:
    """An entry of test/xfail.toml: `id`, `reason`, `file` (glob on the case file name, `types/*.sql` style paths
    are written with `__`), optional `config` (glob on the configuration slug; "" = default configuration),
    `dialects` (default both), and which cases: `sql` (regular expression), `cases` (indexes or "a-b" ranges)."""

    def __init__(self, raw):
        self.id = raw["id"]
        self.reason = raw.get("reason", "")
        self.file = raw["file"].replace("/", "__")
        self.config = raw.get("config")
        self.dialects = raw.get("dialects", ["spark", "spark_strict"])
        self.sql = re.compile(raw["sql"], re.S) if raw.get("sql") else None
        self.cases = None
        if raw.get("cases") is not None:
            self.cases = set()
            for c in raw["cases"]:
                if isinstance(c, int):
                    self.cases.add(c)
                else:
                    lo, _, hi = str(c).partition("-")
                    self.cases.update(range(int(lo), int(hi or lo) + 1))
        self.hits = 0

    def applies_to_file(self, name, slug):
        if not fnmatch.fnmatchcase(name, self.file):
            return False
        return self.config is None or fnmatch.fnmatchcase(slug, self.config)

    def matches(self, case, slug, dialect):
        if dialect not in self.dialects or not self.applies_to_file(case.file, slug):
            return False
        if self.cases is not None and case.index not in self.cases:
            return False
        return self.sql is None or bool(self.sql.search(case.sql))


def load_xfail(path=XFAIL_FILE):
    if not Path(path).exists():
        return []
    return [XfailEntry(e) for e in tomllib.loads(Path(path).read_text()).get("xfail", [])]


def apply_xfail(case, slug, dialect, outcome, entries):
    """XFAIL / XPASS for a case marked with `-- @xfail` or matched by an entry; the outcome otherwise.
    Only FAIL counts as failing: a marked case with another outcome is XPASS (the marker is stale)."""
    marker = case.xfail
    ident = marker[0] if marker else None
    reason = marker[1] if marker else ""
    for entry in entries:
        if entry.matches(case, slug, dialect):
            if ident is None:
                ident, reason = entry.id, entry.reason
            entry.hits += 1
            if outcome.kind == "FAIL":
                entry.fails = getattr(entry, "fails", 0) + 1
            break
    if ident is None:
        return outcome
    if outcome.kind == "FAIL":
        return Outcome("XFAIL", f"[{ident}] {reason}; {outcome.detail}", dict(outcome.notes, xfail=ident))
    return Outcome("XPASS", f"[{ident}] expected to fail but {outcome.kind}", dict(outcome.notes, xfail=ident))
