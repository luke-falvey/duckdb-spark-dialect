"""Dialect isolation: DuckDB SQL must behave the same with the extension loaded (after a Spark dialect was
selected and reset) as without the extension.

Statements come from DuckDB's own sqllogictest files (duckdb/test/sql/**/*.test in a DuckDB checkout).
Each file runs, statement by statement, in two fresh connections:
  plain     DuckDB without the extension
  loaded    DuckDB with the extension, after SET current_dialect = 'spark'; RESET current_dialect
Results must be identical (status ok/error and rows). Nondeterministic statements are skipped.

Expected catalog footprint (round 44): any extension registers objects, so a catalog listing shows the extension's own
rows: its schema `spark` (information_schema.schemata, duckdb_schemas()), its settings (spark_ansi_enabled, ...), its
functions and types. The footprint is enumerated from the loaded connection itself (what duckdb_schemas(),
duckdb_settings(), duckdb_functions() and duckdb_types() list there and not in plain DuckDB) and checked against the
expected one (EXTENSION_SCHEMAS, settings named spark_*, the 9 MAIN_SCHEMA_FUNCTIONS, no type in main): anything else
is a finding. In a statement that
reads a catalog listing (CATALOG) a row holding one of those names is dropped from both results before they are
compared; everything else in the listing is still compared. A count over a listing (CATALOG_COUNT) cannot be filtered
and is skipped (counted as skipped_catalog_count). duckdb_* functions and the pg_catalog views stay skipped as a whole
(NONDETERMINISTIC: their OIDs shift with every entry an extension registers).

usage: python test/fuzz/isolation.py [--duckdb-src /path/to/duckdb] [--budget FILES] [--seed N]
"""
import argparse
import json
import os
import random
import re
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corpus  # noqa: E402
import triage  # noqa: E402
from engines import DuckRunner, scratch_dir, use_utc  # noqa: E402

# duckdb_* and the pg_catalog views over them (pg_attribute, pg_class, pg_type, ...) show catalog OIDs, which shift
# with every entry an extension registers: the rows are the same objects under other numbers
NONDETERMINISTIC = re.compile(
    r"\b(random|rand|setseed|uuid|gen_random_uuid|now|current_\w+|get_current\w*|today|epoch_ms\(\s*\)|"
    r"txid_current|version|pragma_version|duckdb_\w+|pg_(?!typeof\b)\w+|pragma|which_secret|getenv|sqlsmith|enable_profiling|"
    r"memory_limit|threads|temp_directory|checkpoint|database_size|pragma_database_size|duckdb_memory)\b",
    re.I)
# A sample without a seed (USING SAMPLE 5, TABLESAMPLE 10%) draws different rows in every connection, plain DuckDB
# too; the sqllogictest files seed it with the runner's `set seed` directive, which is not SQL. A sample with a
# seed ((reservoir, 42) or REPEATABLE (42)) is compared. Isolation seed 9131: set_seed_for_sample.test. The summary counts the skipped statements
# (skipped_unseeded_sample).
SAMPLE = re.compile(r"\b(using\s+sample|tablesample)\b", re.I)
SAMPLE_SEED = re.compile(r"\brepeatable\s*\(|\(\s*\w+\s*,\s*\d+\s*\)", re.I)


def unseeded_sample(sql):
    return bool(SAMPLE.search(sql) and not SAMPLE_SEED.search(sql))


def nondeterministic(sql):
    return bool(NONDETERMINISTIC.search(sql) or unseeded_sample(sql))


# statements that read a catalog listing, whose rows the extension's footprint is filtered from
CATALOG = re.compile(r"\binformation_schema\b|^\s*(SHOW|DESCRIBE|SUMMARIZE)\b", re.I | re.M)
# ... and those that count or aggregate a listing: no row to drop (documented skip list)
CATALOG_COUNT = re.compile(r"(?is)\b(count|sum|max|min|string_agg|list|array_agg)\s*\(.*\binformation_schema\b")

# The extension's expected catalog footprint. Anything else it adds to DuckDB's catalog is a finding
# (catalog-footprint), so a function leaked into main fails isolation even though the duckdb_* listings are skipped.
EXTENSION_SCHEMAS = {"spark"}
# the 9 aggregates that stay in main: DuckDB 2.0.1 rebinds an exported aggregate state by its bare name in system.main
# only (ROLLUP cascades, partial aggregate pushdown, aggregate reuse); listed by name, not by a spark_ prefix
MAIN_SCHEMA_FUNCTIONS = {"spark_avg", "spark_avg_exact", "spark_mean", "spark_sum", "spark_sum_exact", "spark_try_avg",
                         "spark_try_avg_exact", "spark_try_sum", "spark_try_sum_exact"}
SETTING_PREFIX = "spark_"
FOOTPRINT_QUERIES = {"schemas": "SELECT schema_name FROM duckdb_schemas()",
                     "settings": "SELECT name FROM duckdb_settings()",
                     "main functions": "SELECT DISTINCT function_name FROM duckdb_functions() WHERE schema_name = 'main'",
                     "main types": "SELECT DISTINCT type_name FROM duckdb_types() WHERE schema_name = 'main'"}


def cell(value):
    """A normalized value's plain form (strings are normalized as ('str', s))."""
    if isinstance(value, tuple) and len(value) == 2 and value[0] == "str":
        return value[1]
    return value


def extension_footprint(plain, loaded):
    """(names, unexpected): what the loaded extension adds to the catalog, listed in `loaded` and not in `plain` (two
    fresh connections). `names` is the expected part, whose rows are dropped from catalog listings; `unexpected` lists
    what lies outside the expected footprint (a finding)."""
    names, unexpected = set(), []
    for what, sql in FOOTPRINT_QUERIES.items():
        a, b = plain.run(sql, timeout=30), loaded.run(sql, timeout=30)
        if not (a.ok and b.ok):
            unexpected.append(f"{what}: cannot list ({a.error or b.error})")
            continue
        added = {cell(r[0]) for r in b.rows} - {cell(r[0]) for r in a.rows}
        expected = {"schemas": EXTENSION_SCHEMAS, "main functions": MAIN_SCHEMA_FUNCTIONS, "main types": set()}.get(what)
        if expected is None:  # settings
            expected = {n for n in added if isinstance(n, str) and n.startswith(SETTING_PREFIX)}
        names |= added & expected
        unexpected += [f"{what}: {n}" for n in sorted(map(str, added - expected))]
    return names, unexpected


def drop_footprint(result, footprint):
    """`result` without the rows that hold a name of the extension's footprint."""
    if result.status == "ok" and result.rows:
        def named(v):
            v = cell(v)
            return isinstance(v, str) and v in footprint
        result.rows = [row for row in result.rows if not any(named(v) for v in row)]
    return result


UNSUPPORTED = re.compile(r"\b(EXPLAIN|INSTALL|LOAD|ATTACH|DETACH|COPY|EXPORT|IMPORT|read_\w+|glob|parquet_\w+|"
                         r"\w+_scan|__TEST_DIR__|\$\{|\{[a-z_]+\})", re.I)

# functions the extension defines in its own schema: DuckDB's versions must win in the default dialect
SHADOW_CHECKS = ["SELECT add(1, 2)", "SELECT concat('a', NULL)", "SELECT length('é日本')", "SELECT size([1, 2])",
                 "SELECT cast_value(1, 2)", "SELECT typeof(1::HUGEINT)", "SELECT array_sort([3, 1, 2])",
                 "SELECT split('a,b', ',')", "SELECT substr('abc', 0, 1)", "SELECT '1' + 1", "SELECT 7 // 2",
                 "SELECT 1 / 0", "SELECT [1, 2][1]", "SELECT {'a': 1}.a", "SELECT 2147483647::INT + 1::INT",
                 "SELECT 'a' || NULL", "SELECT hash('a')", "SELECT format('{}', 1)", "SELECT 1 <=> NULL"]


def parse_test_file(path):
    """Yield SQL statements (query / statement ok|error blocks) from a sqllogictest file."""
    lines = path.read_text(errors="replace").splitlines()
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        if line.startswith(("require ", "loop ", "foreach ", "concurrentloop", "mode skip", "load ")):
            if line.startswith(("require ", "load ")):
                return  # needs an extension or a database file
            if line.startswith(("loop", "foreach", "concurrentloop")):
                return  # templated statements
        if line.startswith(("statement ", "query ")):
            i += 1
            sql = []
            while i < len(lines) and lines[i].strip() and lines[i].strip() != "----":
                sql.append(lines[i])
                i += 1
            # skip expected results
            if i < len(lines) and lines[i].strip() == "----":
                while i < len(lines) and lines[i].strip():
                    i += 1
            text = "\n".join(sql).strip()
            if text:
                yield text
        i += 1


# DuckDB v2.0.1 returns an uninitialized row count for CREATE [UNIQUE] INDEX IF NOT EXISTS of an index that exists
# (plain DuckDB too, a different number each process: test/sql/catalog/test_catalog_errors.test, isolation seed 9123),
# so only the outcome of a CREATE INDEX is compared
CREATE_INDEX = re.compile(r"(?is)^\s*CREATE\s+(UNIQUE\s+)?INDEX\b")


def same(a, b, sql=""):
    if a.status != b.status:
        return False
    if a.status != "ok" or CREATE_INDEX.match(sql):
        return True
    return a.rows == b.rows or sorted(map(repr, a.rows)) == sorted(map(repr, b.rows))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duckdb-src", default=os.environ.get("DUCKDB_SRC", "/home/user/duckdb"))
    ap.add_argument("--budget", type=int, default=300, help="number of test files")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", default=None)
    ap.add_argument("--files", nargs="*", default=None,
                    help="test files (relative to the DuckDB source) to run instead of a seeded sample")
    args = ap.parse_args()
    use_utc()
    out_dir = Path(args.out or (corpus.FUZZ_DIR / "out" / (time.strftime("%Y%m%d-%H%M%S") + f"-isolation-{args.seed}"))).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    duckdb_src = Path(args.duckdb_src).resolve()
    os.chdir(scratch_dir("isolation-"))

    files = sorted((duckdb_src / "test" / "sql").rglob("*.test"))
    rng = random.Random(args.seed)
    rng.shuffle(files)
    if args.files:
        files = [duckdb_src / f for f in args.files]
        args.budget = len(files)
    findings, counts = [], Counter()

    footprint = set()

    def check(plain, loaded, sql, label):
        a = plain.run(sql, timeout=10, want_rows=True)
        b = loaded.run(sql, timeout=10, want_rows=True)
        if CATALOG.search(sql):
            counts["catalog_filtered"] += 1
            drop_footprint(a, footprint)
            drop_footprint(b, footprint)
        counts["statements"] += 1
        if a.status in ("crash", "internal", "timeout") or b.status in ("crash", "internal", "timeout"):
            counts["skipped_unstable"] += 1 if a.status == b.status else 0
        if not same(a, b, sql):
            rec = {"kind": "isolation", "dialect": "duckdb", "sql": sql, "file": label, "seed": args.seed,
                   "plain": {"status": a.status, "rows": repr(a.rows)[:300], "error": a.error},
                   "duck": {"status": b.status, "rows": repr(b.rows)[:300], "error": b.error}}
            rec["signature"] = f"isolation|{a.status}/{b.status}|{triage.mask_message(b.error or a.error)[:80]}"
            findings.append(rec)
            with open(out_dir / "findings.jsonl", "a") as f:
                f.write(json.dumps(rec) + "\n")

    def connections():
        plain = DuckRunner(dialect=None, load_extension=False, timeout=10)
        loaded = DuckRunner(dialect=None, load_extension=True, timeout=10)
        for sql in ("SET threads = 1",):
            plain.setup([sql])
            loaded.setup([sql])
        loaded.setup(["SET current_dialect = 'spark'", "RESET current_dialect"])
        return plain, loaded

    plain, loaded = connections()
    names, unexpected = extension_footprint(plain, loaded)
    footprint |= names
    counts["footprint_names"] = len(footprint)
    if unexpected:
        rec = {"kind": "isolation", "dialect": "duckdb", "sql": "; ".join(FOOTPRINT_QUERIES.values()),
               "file": "catalog-footprint", "seed": args.seed, "plain": {"status": "ok"},
               "duck": {"status": "ok", "rows": repr(unexpected)[:300]},
               "signature": "isolation|catalog-footprint|" + ", ".join(unexpected)[:80]}
        findings.append(rec)
        with open(out_dir / "findings.jsonl", "a") as f:
            f.write(json.dumps(rec) + "\n")
    for sql in SHADOW_CHECKS:
        check(plain, loaded, sql, "shadow-checks")
    plain.close()
    loaded.close()

    used = 0
    for path in files:
        if used >= args.budget:
            break
        stmts = []
        for s in parse_test_file(path):
            if NONDETERMINISTIC.search(s) or UNSUPPORTED.search(s):
                continue
            if unseeded_sample(s):
                counts["skipped_unseeded_sample"] += 1
                continue
            if CATALOG_COUNT.search(s):
                counts["skipped_catalog_count"] += 1
                continue
            stmts.append(s)
        if not stmts:
            continue
        used += 1
        counts["files"] += 1
        plain, loaded = connections()
        label = str(path.relative_to(duckdb_src))
        for sql in stmts[:200]:
            check(plain, loaded, sql, label)
        plain.close()
        loaded.close()
    summary = triage.summarize(findings, counts, title=f"isolation seed={args.seed} files={used}")
    print("\n".join(summary.splitlines()[:50]))
    triage.report_gate(out_dir, summary, findings, title="Gate-failing findings (isolation: every difference)")
    sys.exit(1 if findings else 0)


if __name__ == "__main__":
    main()
