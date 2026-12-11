"""Classify one query's results in Spark, `spark` and `spark_strict` (shared by the differential fuzzers).

Outcomes (finding kinds):
  pass             same rows, or both engines raised an error
  mismatch         both succeed, rows differ
  duck_error       Spark succeeds, DuckDB raises an ordinary error
  lenient          Spark rejects at parse / analysis time, `spark` succeeds (recorded, not a failure)
  lenient_runtime  Spark fails at run time, DuckDB returns rows (review: often a missing runtime check)
  local_relation_only  a mismatch / duck_error / strict_reject that Spark under the other ConvertToLocalRelation
                   setting does not reproduce: the dialect agrees with one of Spark's two plans (differential.py; not a
                   failure)
  strict_reject    Spark succeeds, `spark` succeeds, `spark_strict` raises an error
  strict_lenient   Spark rejects at parse / analysis time, `spark_strict` succeeds
  strict_mismatch  `spark` and `spark_strict` both succeed with different rows
  crash, timeout, internal
  slow_parse       parsing or planning (not running) the query in a dialect takes longer than the parse budget
                   (differential.py --parse-budget, parse_budget.py)
"""
import fnmatch
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corpus  # noqa: E402,F401
from harness import results_equal, types_equal, values_equal  # noqa: E402

FAILING = {"mismatch", "duck_error", "strict_reject", "strict_lenient", "strict_mismatch", "crash", "timeout",
           "internal", "slow_parse"}
# compared since plan E.5 but reported only: the type and error-phase gaps are the xfail ids of the case matrices
REPORT_ONLY = {"type_mismatch", "phase_mismatch"}
KNOWN_FILE = Path(__file__).resolve().parent / "known_differences.toml"

# Spark error messages that are run-time failures even though they surface from spark.sql()
# (constant folding evaluates expressions during analysis)
RUNTIME_MARKERS = ("Exception: ", "[ARITHMETIC_OVERFLOW]", "[DIVIDE_BY_ZERO]", "[CAST_INVALID_INPUT]",
                   "[INVALID_ARRAY_INDEX", "[INVALID_PARAMETER_VALUE", "[CANNOT_PARSE", "[INVALID_FRACTION",
                   "[DATETIME_", "[USER_RAISED_EXCEPTION]", "[INVALID_URL]", "[MALFORMED_", "[SQL_CONF_NOT_FOUND]",
                   "[CONVERSION_INVALID_INPUT]", "[ILLEGAL_DAY_OF_WEEK]", "[NUMERIC_VALUE_OUT_OF_RANGE]",
                   "[INVALID_FORMAT", "[COLLECTION_SIZE_LIMIT", "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT]",
                   "[INVALID_PATTERN", "[INVALID_REGEX")


def spark_static_error(spark):
    """Spark rejected the query as invalid SQL (parse or analysis), not a run-time failure."""
    if spark.ok:
        return False
    err = spark.error or ""
    if spark.phase == "runtime":
        return False
    if err.startswith("An error occurred while calling") or "java.lang." in err:
        return False
    return not any(m in err for m in RUNTIME_MARKERS)


def describe_difference(expected, actual):
    if len(expected) != len(actual):
        return "row_count"
    for er, ar in zip(expected, actual):
        if len(er) != len(ar):
            return "column_count"
        for e, a in zip(er, ar):
            if values_equal(e, a):
                continue
            if e is None or a is None:
                return "null_vs_value"
            if e[0] != a[0]:
                return f"type:{e[0]}/{a[0]}"
            return f"value:{e[0]}"
    return "order"


def classify_one(spark, duck, ordered, command=False):
    """Outcome for one DuckDB dialect against Spark; returns (kind, difference). The result rows of a command
    (`harness.is_command`: INSERT, CREATE, TRUNCATE, ...) are not compared: Spark returns none, and DuckDB's Python
    relation API (duckdb 2.0.1) returns a `Count` row for DML and CREATE TABLE AS."""
    if duck.status in ("crash", "timeout", "internal"):
        return duck.status, None
    if spark.ok:
        if not duck.ok:
            return "duck_error", None
        if command:
            return "pass", None
        if results_equal(spark.rows, duck.rows, ordered):
            # workstream A: the column types are part of the result
            spark_types = (spark.extra or {}).get("types")
            duck_types = (duck.extra or {}).get("spark_types")
            if spark_types and duck_types and not types_equal(spark_types, duck_types):
                return "type_mismatch", "types:" + ",".join(f"{a}/{b}" for a, b in zip(spark_types, duck_types) if a != b)[:80]
            return "pass", None
        return "mismatch", describe_difference(spark.rows, duck.rows)
    if not duck.ok:
        # both fail: Spark's analysis errors are DuckDB's bind errors, run-time errors are execution errors
        spark_phase = spark.phase
        duck_phase = {"bind": "analysis", "exec": "runtime"}.get((duck.extra or {}).get("stage"))
        if spark_phase and duck_phase and spark_phase != duck_phase:
            return "phase_mismatch", f"phase:{spark_phase}/{duck_phase}"
        return "pass", None
    return ("lenient", None) if spark_static_error(spark) else ("lenient_runtime", None)


def classify(spark, lenient, strict, ordered, command=False):
    """Findings (kind, dialect, difference) for one query. `strict` may be None."""
    out = []
    k, diff = classify_one(spark, lenient, ordered, command)
    if k != "pass":
        out.append((k, "spark", diff))
    if strict is None:
        return out
    ks, diffs = classify_one(spark, strict, ordered, command)
    if ks in ("crash", "timeout", "internal"):
        out.append((ks, "spark_strict", None))
    elif ks == "duck_error":
        # only a strict-mode finding if the lenient dialect handled it; otherwise it is the same bug
        if k != "duck_error":
            out.append(("strict_reject", "spark_strict", None))
    elif ks == "lenient":
        out.append(("strict_lenient", "spark_strict", None))
    elif ks == "mismatch" and k != "mismatch":
        out.append(("mismatch", "spark_strict", diffs))
    if (lenient.ok and strict.ok and not command and not results_equal(lenient.rows, strict.rows, ordered)
            and k != "mismatch"):
        out.append(("strict_mismatch", "spark_strict", describe_difference(lenient.rows, strict.rows)))
    return out


# ---- known differences ---------------------------------------------------------------------------

def load_known():
    if not KNOWN_FILE.exists():
        return []
    import tomllib
    return tomllib.loads(KNOWN_FILE.read_text()).get("difference", [])


def _numeric_cell_diffs(expected, actual):
    """The (expected, actual) floats of the cells that differ, for two results of the same shape that differ only in
    numbers; None otherwise (a NULL against a value, another type, a different row count, a non-finite number)."""
    import math
    if expected is None or actual is None or len(expected) != len(actual):
        return None
    pairs = []
    for er, ar in zip(expected, actual):
        if len(er) != len(ar):
            return None
        for e, a in zip(er, ar):
            if values_equal(e, a):
                continue
            if e is None or a is None or e[0] not in ("num", "float") or a[0] not in ("num", "float"):
                return None
            try:
                ev, av = float(e[1]), float(a[1])
            except (TypeError, ValueError):
                return None
            if not (math.isfinite(ev) and math.isfinite(av)):
                return None
            pairs.append((ev, av))
    return pairs


def max_rel_diff(expected, actual):
    """For two results of the same shape that differ only in numbers (the cells that are not equal are all
    numbers): the largest relative difference |a - e| / max(|a|, |e|) of those cells. None otherwise (a NULL against a
    value, another type, a different row count, a non-finite number), so a tolerance never covers those."""
    pairs = _numeric_cell_diffs(expected, actual)
    if pairs is None:
        return None
    worst = 0.0
    for ev, av in pairs:
        scale = max(abs(ev), abs(av))
        worst = max(worst, abs(ev - av) / scale if scale else 0.0)
    return worst


def max_abs_diff(expected, actual):
    """As max_rel_diff, the largest absolute difference |a - e| of the differing cells (None when not numbers only)."""
    pairs = _numeric_cell_diffs(expected, actual)
    if pairs is None:
        return None
    return max((abs(ev - av) for ev, av in pairs), default=0.0)


def input_scale(sql):
    """The largest magnitude of a numeric literal in a query (0.0 without one): the scale a moment aggregate's
    cancellation error is relative to (an `input_abs_tol` entry)."""
    import re
    scale = 0.0
    for m in re.finditer(r"(?<![\w.])\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", sql or ""):
        try:
            scale = max(scale, abs(float(m.group(0))))
        except ValueError:
            continue
    return scale


def rel_diff_of(kind, spark, duck, ordered=False):
    """max_rel_diff of a mismatch finding (rows compared in a canonical order unless the query orders them)."""
    if kind != "mismatch" or not spark.ok or not duck.ok:
        return None
    e, a = spark.rows, duck.rows
    if not ordered:
        e, a = sorted(e, key=repr), sorted(a, key=repr)
    return max_rel_diff(e, a)


def abs_diff_of(kind, spark, duck, ordered=False):
    """max_abs_diff of a mismatch finding (as rel_diff_of)."""
    if kind != "mismatch" or not spark.ok or not duck.ok:
        return None
    e, a = spark.rows, duck.rows
    if not ordered:
        e, a = sorted(e, key=repr), sorted(a, key=repr)
    return max_abs_diff(e, a)


def _dst_fold_pair(expected, actual, zone):
    """A dialect TIMESTAMP that is the earlier of the two instants Spark's instant shares its session wall clock with
    (a DST fall-back hour of `zone`): Spark's value is the later (fold=1) instant, the dialect's the earlier (fold=0)
    one of the same wall clock. Values are the harness's normalized ("ts", naive UTC datetime) pairs."""
    import datetime as dt
    if not (isinstance(expected, tuple) and isinstance(actual, tuple) and expected[:1] == ("ts",) == actual[:1]):
        return False
    instant = expected[1].replace(tzinfo=dt.timezone.utc)
    wall = instant.astimezone(zone).replace(tzinfo=None)
    early, late = wall.replace(tzinfo=zone, fold=0), wall.replace(tzinfo=zone, fold=1)
    if early.utcoffset() == late.utcoffset():
        return False  # not an ambiguous wall clock
    return (late.astimezone(dt.timezone.utc).replace(tzinfo=None) == expected[1]
            and early.astimezone(dt.timezone.utc).replace(tzinfo=None) == actual[1])


def _dst_fold_value(expected, actual, zone):
    """`actual` equals `expected` except for TIMESTAMP values that are _dst_fold_pair (also inside lists, maps and
    structs); returns None when they differ otherwise, else whether such a pair was seen."""
    if expected == actual:
        return False
    if _dst_fold_pair(expected, actual, zone):
        return True
    if (isinstance(expected, tuple) and isinstance(actual, tuple) and len(expected) == 2 == len(actual)
            and expected[0] == actual[0] and isinstance(expected[1], list) and isinstance(actual[1], list)
            and len(expected[1]) == len(actual[1])):
        seen = False
        for e, a in zip(expected[1], actual[1]):
            r = _dst_fold_value(e, a, zone)
            if r is None:
                return None
            seen = seen or r
        return seen
    return None


def dst_fold_only(kind, spark, duck, zone_id, ordered=False):
    """Whether a mismatch is only the dialect's DST fall-back collapse: under a session zone with daylight saving, the
    dialect represents a TIMESTAMP as the session wall clock, so an instant in the repeated hour comes back as the
    earlier instant of that wall clock (docs: known_differences.md). Every differing value must be such a pair, row
    for row; any other difference (a value, a count, a missing row) is not covered."""
    from harness import zone_from_spark
    zone = zone_from_spark(zone_id) if zone_id else None
    if kind != "mismatch" or zone is None or not spark.ok or not duck.ok or len(spark.rows) != len(duck.rows):
        return False
    e, a = spark.rows, duck.rows
    if not ordered:
        # pair rows by their non-timestamp columns first, so a shifted instant does not reorder them
        def key(row):
            return repr([v if not (isinstance(v, tuple) and v[:1] == ("ts",)) else None for v in row])
        e, a = sorted(e, key=key), sorted(a, key=key)
    seen = False
    for er, ar in zip(e, a):
        if len(er) != len(ar):
            return False
        for ev, av in zip(er, ar):
            r = _dst_fold_value(ev, av, zone)
            if r is None:
                return False
            seen = seen or r
    return seen


def conf_matches(entry_conf, conf):
    """An entry's optional `conf` table holds for a finding drawn under `conf` (a {key: value} dict, or None for the
    default settings): every key is set to that value (compared as lower-case strings, so TOML true and "true" agree).
    An entry without one holds under any settings."""
    if not entry_conf:
        return True
    conf = conf or {}
    return all(k in conf and str(conf[k]).lower() == str(v).lower() for k, v in entry_conf.items())


def is_known(signature, known, sql=None, rel_diff=None, conf=None, abs_diff=None, dst_fold=False):
    """The known difference that covers a finding: its `signature` glob matches, its optional `sql` regular
    expression is found in the query, for an entry with a `rel_tol` the finding differs from Spark only in numbers, by
    at most that relative difference (`rel_diff`, from rel_diff_of), for an entry with an `input_abs_tol` the finding
    differs only in numbers, by at most that fraction of the query's largest numeric literal (`abs_diff`, from
    abs_diff_of; input_scale: a cancellation error scales with the inputs, not with the result, which can be 0), and
    for an entry with a `conf` table the finding's settings (`conf`, the --conf-fuzz draw) hold each of its key/values
    (conf_matches), and for an entry with `dst_fold = true` the finding is only the DST fall-back collapse
    (`dst_fold`, from dst_fold_only)."""
    import re
    for k in known:
        if not fnmatch.fnmatchcase(signature, k["signature"]):
            continue
        if k.get("sql") and not (sql and re.search(k["sql"], sql)):
            continue
        if "rel_tol" in k and (rel_diff is None or rel_diff > k["rel_tol"]):
            continue
        if "input_abs_tol" in k and (abs_diff is None or abs_diff > k["input_abs_tol"] * input_scale(sql)):
            continue
        if not conf_matches(k.get("conf"), conf):
            continue
        if k.get("dst_fold") and not dst_fold:
            continue
        return k
    return None
