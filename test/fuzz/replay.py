"""Re-run crash / hang / internal-error regressions (and, with --findings, a fuzz run's findings).

Every statement in test/fuzz/crash_regressions.sql must finish in every dialect without a crash,
an INTERNAL error or a timeout. Ordinary errors are fine. Directives (see test/harness.py):
  -- @dialect spark,spark_strict   only these dialects (default: spark, spark_strict, duckdb)
  -- @timeout 30                   seconds (default 10)
  -- @upstream <reason>            a DuckDB bug that also happens without the extension: skipped
  -- @headroom 256                 run in a fresh process whose address space (RLIMIT_AS) is used up but for this
                                   many KB (Linux only), like a fuzz worker after a statement that ran out of memory:
                                   a thread stack that cannot grow then crashes instead of failing
  -- @stack 512                    run in a fresh process whose main thread has this stack limit (RLIMIT_STACK, KB;
                                   Linux only), with or without @headroom

With --known, instead check known_differences.toml: the `example` of every entry is run in Spark and in both
dialects and must still differ from Spark; an entry whose example now matches is stale and fails.

usage: python test/fuzz/replay.py [--findings test/fuzz/out/<run>] [--shell asan/duckdb] [--known]
"""
import argparse
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corpus  # noqa: E402,F401
from engines import DuckRunner, ShellRunner, use_utc  # noqa: E402
from harness import load_cases  # noqa: E402
import compare  # noqa: E402
import triage  # noqa: E402

REGRESSIONS = Path(__file__).resolve().parent / "crash_regressions.sql"
ALL = ("spark", "spark_strict", "duckdb")

# Runs one statement (stdin) after reserving the process's address space down to `headroom` KB. The first statements
# run before that, as in a worker that started normally; the reservations are inaccessible (PROT_NONE) mappings, which count against
# RLIMIT_AS like the memory a failed statement leaves mapped. Prints the outcome; a crash is the exit status.
_HEADROOM_WORKER = r"""
import ctypes, mmap, resource, sys
sys.path.insert(0, sys.argv[4])
import duckdb
from engines import _address_space_bytes, first_line
extension, dialect, headroom = sys.argv[1], sys.argv[2], int(sys.argv[3]) * 1024  # < 0: no reservation
sql = sys.stdin.read()
con = duckdb.connect(config={"allow_unsigned_extensions": "true", "allow_extensions_metadata_mismatch": "true"})
con.execute(f"LOAD '{extension}'")
con.execute("SET TimeZone = 'UTC'")
if dialect != "duckdb":
    con.execute(f"SET current_dialect = '{dialect}'")
con.execute("SELECT abs(abs(1)), 'a' LIKE 'a%'").fetchall()
libc = ctypes.CDLL(None, use_errno=True)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
limit = _address_space_bytes() + (1 << 30)
if headroom >= 0:
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
chunk = 1 << 28 if headroom >= 0 else 0
while chunk >= mmap.PAGESIZE:
    while _address_space_bytes() + chunk + headroom <= limit:
        if libc.mmap(None, chunk, 0, mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS, -1, 0) in (None, 2**64 - 1):
            break
    chunk //= 2
try:
    con.execute(sql).fetchall()
    print("ok", flush=True)
except Exception as e:
    print("error", first_line(e), flush=True)
"""


def run_with_headroom(sql, dialect, headroom_kb, timeout, stack_kb=None):
    """(status, detail) of `sql` in a fresh process with `headroom_kb` KB of address space left (None: no limit)
    and a main thread stack limit of `stack_kb` KB (None: inherited)."""
    import resource

    def limit_stack():
        if stack_kb is not None:
            resource.setrlimit(resource.RLIMIT_STACK, (stack_kb * 1024, resource.getrlimit(resource.RLIMIT_STACK)[1]))

    from engines import extension_path, scratch_dir
    test_dir = str(Path(__file__).resolve().parent.parent)
    try:
        p = subprocess.run([sys.executable, "-c", _HEADROOM_WORKER, str(extension_path()), dialect,
                            str(-1 if headroom_kb is None else headroom_kb), test_dir], preexec_fn=limit_stack,
                           input=sql.encode("utf-8", "surrogateescape"), capture_output=True,
                           timeout=timeout, cwd=scratch_dir("duck-headroom-"),
                           env=dict(os.environ, TZ="UTC", MALLOC_ARENA_MAX="1"))
    except subprocess.TimeoutExpired:
        return "timeout", f"no answer after {timeout:.0f}s"
    out = p.stdout.decode(errors="replace").strip()
    if p.returncode < 0:
        import signal
        return "crash", f"worker died: {signal.Signals(-p.returncode).name}"
    if p.returncode != 0 or not out:
        return "crash", f"exit {p.returncode}: {p.stderr.decode(errors='replace').strip()[-300:]}"
    status, _, detail = out.partition(" ")
    if status == "error" and "INTERNAL" in detail.upper():
        return "internal", detail
    return status, detail


def run_example(entry, spark, lenient, strict):
    """Spark's, the lenient and the strict result of an entry's example, under the entry's optional `conf` table
    (set in Spark and in both dialects for this example only) and `spark_conf` table (Spark only). A setting a dialect
    rejects is a ValueError."""
    conf = {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in (entry.get("conf") or {}).items()}
    # `spark_conf`: settings for Spark alone while replaying the example (the plan the fuzzers' Spark runs with, e.g.
    # spark.sql.optimizer.excludedRules without ConvertToLocalRelation); never used to match findings
    spark_only = {k: str(v) for k, v in (entry.get("spark_conf") or {}).items()}
    applied, spark_applied = [], []
    try:
        for key, value in spark_only.items():
            spark_applied.append(key)
            spark.set_conf(key, value)
        for key, value in conf.items():
            applied.append(key)
            spark.set_conf(key, value)
            for runner in (lenient, strict):
                r = runner.run(f"SET {key} = {value}")
                if not r.ok:
                    raise ValueError(f"cannot set {key}={value} in the dialect: {r.error}")
        sql = entry["example"]
        return spark.run(sql), lenient.run(sql), strict.run(sql)
    finally:
        for key in spark_applied:
            spark.unset_conf(key)
        for key in applied:
            spark.unset_conf(key)
            for runner in (lenient, strict):
                runner.run(f"RESET {key}")


def check_known():
    from engines import SparkOracle
    spark = SparkOracle()
    lenient = DuckRunner(dialect="spark", timeout=30.0)
    strict = DuckRunner(dialect="spark_strict", timeout=30.0)
    stale = 0
    entries = compare.load_known()
    for entry in entries:
        sql = entry.get("example")
        if not sql:
            stale += 1
            print(f"FAIL entry without an example: {entry['signature']} {entry['reason'][:60]!r}")
            continue
        try:
            s, d, t = run_example(entry, spark, lenient, strict)
        except ValueError as e:
            stale += 1
            print(f"FAIL {e}: {sql}")
            continue
        zone_id = (entry.get("conf") or {}).get("spark.sql.session.timeZone")
        if entry.get("dst_fold") and zone_id and s.ok:
            # as differential.py: compare the dialect's session wall clock as instants in the entry's zone
            from harness import instants, zone_from_spark
            for r in (d, t):
                if r.ok:
                    r.rows = instants(r.rows, (s.extra or {}).get("types"), zone_from_spark(zone_id))
        findings = compare.classify(s, d, t, ordered=False)
        if not findings:
            stale += 1
            print(f"STALE example no longer differs from Spark{' under ' + str(entry['conf']) if entry.get('conf') else ''}: {sql}")
        elif entry.get("dst_fold"):
            # the example must be only the DST fall-back collapse, which is all the entry covers
            for kind, dialect, _ in findings:
                if not compare.dst_fold_only(kind, s, d if dialect == "spark" else t, zone_id):
                    stale += 1
                    print(f"FAIL example is not only the DST fall-back collapse: {sql}")
                    break
        elif "rel_tol" in entry:
            # the example must be covered by its own tolerance: a difference above it is a bug, not this entry
            for kind, dialect, _ in findings:
                rel = compare.rel_diff_of(kind, s, d if dialect == "spark" else t)
                if rel is None or rel > entry["rel_tol"]:
                    stale += 1
                    print(f"FAIL example differs by more than rel_tol {entry['rel_tol']} ({rel}): {sql}")
                    break
        elif "input_abs_tol" in entry:
            # the same for a tolerance relative to the inputs: within input_abs_tol x the largest literal
            bound = entry["input_abs_tol"] * compare.input_scale(sql)
            for kind, dialect, _ in findings:
                absd = compare.abs_diff_of(kind, s, d if dialect == "spark" else t)
                if absd is None or absd > bound:
                    stale += 1
                    print(f"FAIL example differs by more than input_abs_tol {entry['input_abs_tol']} x the inputs "
                          f"({absd} > {bound}): {sql}")
                    break
    for r in (lenient, strict):
        r.close()
    spark.stop()
    print(f"known differences: {len(entries)} entries, {stale} stale")
    return 1 if stale else 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--findings", help="a fuzz output directory: replay its crash/internal/timeout findings")
    ap.add_argument("--shell", help="also replay through this (sanitizer) duckdb shell")
    ap.add_argument("--shell-extension", help="the extension built with the same sanitizer flags as --shell")
    ap.add_argument("--known", action="store_true", help="check that known_differences.toml has no stale entry")
    args = ap.parse_args()
    use_utc()
    if args.known:
        sys.exit(check_known())

    items = []  # (label, sql, dialects, timeout, headroom KB or None)
    for case in load_cases([REGRESSIONS]):
        if case.has("upstream"):
            continue
        dialects = tuple(case.directives.get("dialect", ",".join(ALL)).replace(" ", "").split(","))
        headroom = int(case.directives["headroom"]) if case.has("headroom") else None
        stack = int(case.directives["stack"]) if case.has("stack") else None
        if (headroom is not None or stack is not None) and not sys.platform.startswith("linux"):
            continue
        items.append((case.id, case.sql, dialects, float(case.directives.get("timeout", 10)), headroom, stack))
    if args.findings:
        for i, f in enumerate(triage.load_findings(args.findings)):
            if f["kind"] in ("crash", "internal", "timeout"):
                items.append((f"finding {i} [{f['signature']}]", f["sql"], (f["dialect"],), 10.0, None, None))

    runners = {}
    failed = 0
    for label, sql, dialects, timeout, headroom, stack in items:
        for d in dialects:
            if headroom is not None or stack is not None:
                status, detail = run_with_headroom(sql, d, headroom, timeout, stack)
                if status in ("crash", "internal", "timeout"):
                    failed += 1
                    where = ", ".join(x for x in (f"{headroom} KB of address space" if headroom is not None else "",
                                                  f"{stack} KB of stack" if stack is not None else "") if x)
                    print(f"FAIL {label} [{d}, {where}] {status}: {detail}\n  {sql[:300]}")
                continue
            if d not in runners:
                runners[d] = DuckRunner(dialect=None if d == "duckdb" else d, timeout=timeout)
            r = runners[d].run(sql, timeout=timeout, want_rows=False)
            bad = r.status in ("crash", "internal", "timeout")
            if bad:
                failed += 1
                print(f"FAIL {label} [{d}] {r.status}: {r.error}\n  {sql[:300]}")
            if args.shell:
                s, _, detail = ShellRunner(args.shell, dialect=None if d == "duckdb" else d,
                                           timeout=timeout * 10, extension=args.shell_extension).run_batch([sql])
                if s != "ok":
                    failed += 1
                    print(f"FAIL {label} [{d}, shell] {s}: {(detail or '')[:500]}\n  {sql[:300]}")
    for r in runners.values():
        r.close()
    print(f"replay: {len(items)} statements, {failed} failures")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
