"""Which (function, arity) calls Spark 3.5.10 accepts that no seed of test/fuzz/args_sweep.py exercises.

Every function SHOW SYSTEM FUNCTIONS lists is called with 0..8 NULL arguments in a live Spark session; an arity
counts as accepted unless analysis fails with an arity error (a window function is retried with OVER). The seeds are
the documented examples (test/spark35_function_docs.json) plus test/fuzz/manual_seeds.sql. A gap means the sweep
cannot vary that call form: add a seed to manual_seeds.sql.

usage: python scripts/dev/arity_coverage.py [--probe-cache FILE]   (needs pyspark; exit 1 when there is a gap)
"""
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "test" / "fuzz"))
import args_sweep  # noqa: E402

MAX_ARGS = 8
ARITY_ERROR = re.compile(r"WRONG_NUM_ARGS|INVALID_NUMBER_OF_ARGUMENTS|REQUIRED_PARAMETER_NOT_FOUND|number of arguments|"
                         r"requires \d+ arguments?|expects? (at least |at most )?\d+ (argument|parameter)|"
                         r"_LEGACY_ERROR_TEMP_1042", re.I)
NOT_CALLABLE = re.compile(r"ROUTINE_NOT_FOUND|UNRESOLVED_ROUTINE|PARSE_SYNTAX_ERROR")
# accepted by analysis but no call a user writes: current_date(x) and friends fail with INTERNAL_ERROR
NOT_A_CALL_FORM = re.compile(r"INTERNAL_ERROR")
# never swept: the sweep's nondeterministic set, error raisers, JVM reflection, and window functions whose
# argument-less form only analysis accepts
EXCLUDED = set(args_sweep.NONDETERMINISTIC) | {"reflect", "java_method", "try_reflect"}
EXCLUDED_PAIRS = {("lag", 0), ("lead", 0)}


def probe():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("OFF")

    def error(sql):
        try:
            spark.sql(sql)
            return None
        except Exception as e:  # noqa: BLE001 - any analysis failure
            return str(e)

    names = sorted(r[0] for r in spark.sql("SHOW SYSTEM FUNCTIONS").collect() if re.match(r"^[a-z_][a-z0-9_]*$", r[0]))
    accepted = {}
    for name in names:
        arities, uncallable = [], 0
        for k in range(MAX_ARGS + 1):
            sql = f"SELECT `{name}`({', '.join(['NULL'] * k)})"
            err = error(sql)
            if err and "WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE" in err:
                err = error(sql + " OVER (ORDER BY 1)")
            if err is None:
                arities.append(k)
            elif NOT_CALLABLE.search(err):
                uncallable += 1
            elif not ARITY_ERROR.search(err) and not NOT_A_CALL_FORM.search(err):
                arities.append(k)
        if uncallable <= MAX_ARGS:
            accepted[name] = arities
    return accepted


def call_arity(sql, name):
    """Number of arguments of the first call of `name` in `sql`; None for keyword forms (trim(x FROM y))."""
    m = re.search(r"(?<![\w.])`?" + re.escape(name) + r"`?\s*\(", sql, re.I)
    if not m:
        return None
    i, depth, commas, quote, empty = m.end(), 1, 0, None, True
    while i < len(sql) and depth:
        c = sql[i]
        if quote:
            quote = None if c == quote else quote
        elif c in "'\"":
            quote, empty = c, False
        elif c in "([":
            depth, empty = depth + 1, False
        elif c in ")]":
            depth -= 1
        elif c == "," and depth == 1:
            commas += 1
        elif not c.isspace():
            empty = False
        i += 1
    if re.search(r"\b(FROM|BOTH|LEADING|TRAILING|PLACING)\b", sql[m.end():i], re.I):
        return None
    return 0 if empty else commas + 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe-cache", help="read the probe from this JSON file, or write it there when missing")
    args = ap.parse_args()
    cache = Path(args.probe_cache) if args.probe_cache else None
    if cache and cache.exists():
        accepted = json.loads(cache.read_text())
    else:
        accepted = probe()
        if cache:
            cache.write_text(json.dumps(accepted, indent=0))
    seeded = {}
    for fn, sql in args_sweep.load_seeds():
        a = call_arity(sql, fn)
        if a is not None:
            seeded.setdefault(fn, set()).add(a)
    gaps = []
    for name, arities in sorted(accepted.items()):
        if name in EXCLUDED or not arities:
            continue
        have = seeded.get(name, set())
        # any number of arguments from the first accepted one on, one at a time or in pairs (map, named_struct)
        variadic = len(arities) >= 3 and arities[-1] >= MAX_ARGS - 1 and any(
            arities == list(range(arities[0], MAX_ARGS + 1, step)) for step in (1, 2))
        if variadic:
            if not any(k >= arities[0] for k in have):
                gaps.append((name, f">={arities[0]}"))
            continue
        gaps += [(name, k) for k in arities if k not in have and (name, k) not in EXCLUDED_PAIRS]
    print(f"{len(accepted)} functions callable by name; {len(gaps)} accepted (function, arity) pairs without a seed")
    for name, k in gaps:
        print(f"  {name} {k}")
    return 1 if gaps else 0


if __name__ == "__main__":
    sys.exit(main())
