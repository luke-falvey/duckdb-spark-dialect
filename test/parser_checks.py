"""DuckDB-side parser checks that have no Spark golden (plan items 11, 12).

usage: python test/parser_checks.py [--dialect spark|spark_strict] [-k substring] [-v]

Each check runs in a fresh worker process (a crash is reported as CRASH, not lost) that loads the extension in
DuckDB's dialect, optionally sets DuckDB's `max_expression_depth` (spark_strict's SET only stores a Spark conf,
so the limit is set before the dialect is selected), selects the dialect and runs one statement. A check expects
either rows or an error whose text contains a substring. Exit status 1 when a check fails.
"""
import argparse
import multiprocessing as mp
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import extension_path, first_line, use_utc  # noqa: E402

N = 100_000  # "very deep": far beyond any limit, must fail cleanly


def chain(op, n, term="1"):
    return "SELECT " + f" {op} ".join([term] * n)


def nest(prefix, n, inner, suffix=""):
    return "SELECT " + prefix * n + inner + suffix * n


MAX_DEPTH = "Max expression depth limit of"
TOO_DEEP = "Expression is nested too deeply"

# (name, max_expression_depth or None for the default 1000, sql, expected rows or ("error", substring))
CHECKS = [
    # ---- item 11: max_expression_depth is enforced while parsing, in both directions ----
    ("limit20_chain50_add", 20, chain("+", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_cmp", 20, chain("=", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_concat", 20, chain("||", 50, "'a'"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_mul", 20, chain("*", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_bitor", 20, chain("|", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_subscript50", 20, "SELECT x" + "[0]" * 50 + " FROM (SELECT array(1) AS x)",
     ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_parens50", 20, nest("(", 50, "1", ")"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_unary50", 20, nest("- ", 50, "1"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_not50", 20, nest("NOT ", 50, "true"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_array50", 20, nest("array(", 50, "1", ")"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    # within the limit
    ("limit20_parens10", 20, nest("(", 10, "1", ")"), [[1]]),
    ("limit20_chain8_add", 20, chain("+", 8), [[8]]),
    # AND / OR chains are flattened (ConjunctionExpression), like in DuckDB's dialect: not limited
    ("limit20_chain50_and", 20, chain("AND", 50, "true"), [[True]]),
    ("limit20_chain50_or", 20, chain("OR", 50, "false"), [[False]]),
    # a raised limit is honoured (the Spark dialect used to cap it at 1000)
    ("limit5000_chain3000_add", 5000, chain("+", 3000), [[3000]]),
    ("limit5000_chain3000_cmp", 5000, "SELECT " + chain("+", 2999)[7:] + " = 2999", [[True]]),
    ("limit5000_unary3000", 5000, nest("- ", 3000, "1"), [[1]]),
    ("limit5000_not3000", 5000, nest("NOT ", 3000, "true"), [[True]]),
    ("limit5000_parens3000", 5000, nest("(", 3000, "1", ")"), [[1]]),
    ("limit5000_abs1500", 5000, nest("abs(", 1500, "-1", ")"), [[1]]),
    # the default limit
    ("default_chain1200_add", None, chain("+", 1200), ("error", "Parser Error: " + MAX_DEPTH + " 1000")),
    ("default_parens900", None, nest("(", 900, "1", ")"), [[1]]),
    # very deep input: a clean error, no crash, also on the large-stack helper thread
    ("deep_parens", None, nest("(", N, "1", ")"), ("error", MAX_DEPTH + " 1000")),
    ("deep_unary", None, nest("- ", N, "1"), ("error", MAX_DEPTH + " 1000")),
    ("deep_not", None, nest("NOT ", N, "true"), ("error", MAX_DEPTH + " 1000")),
    ("deep_abs", None, nest("abs(", N, "1", ")"), ("error", MAX_DEPTH + " 1000")),
    ("deep_case", None, nest("CASE WHEN true THEN ", N, "1", " END"), ("error", MAX_DEPTH + " 1000")),
    ("deep_lambda", None, nest("x -> ", N, "1"), ("error", MAX_DEPTH + " 1000")),
    ("deep_chain_add", None, chain("+", N), ("error", MAX_DEPTH + " 1000")),
    ("deep_chain_and", None, chain("AND", N, "true"), [[True]]),
    ("deep_subscript", None, "SELECT x" + "[0]" * N + " FROM (SELECT array(1) AS x)", ("error", MAX_DEPTH + " 1000")),
    ("deep_in", None, "SELECT 1 " + "IN (1 " * N + ")" * N, ("error", MAX_DEPTH + " 1000")),
    # nesting deeper than the helper thread's stack budget fails cleanly even when the limit allows it
    ("limit1e6_deep_parens", 1_000_000, nest("(", N, "1", ")"), ("error", TOO_DEEP)),
    ("limit1e6_deep_unary", 1_000_000, nest("- ", N, "1"), ("error", TOO_DEEP)),
]


def _worker(conn, extension, dialect, limit, sql):
    use_utc()
    import duckdb
    try:
        con = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                     "allow_extensions_metadata_mismatch": "true"})
        con.execute(f"LOAD '{extension}'")
        if limit is not None:
            con.execute(f"SET max_expression_depth = {limit}")
        con.execute(f"SET current_dialect = '{dialect}'")
    except Exception as e:  # noqa: BLE001
        conn.send(("setup", first_line(e)))
        return
    try:
        conn.send(("ok", [list(row) for row in con.execute(sql).fetchall()]))
    except Exception as e:  # noqa: BLE001
        conn.send(("error", first_line(e, 500)))


def run_check(extension, dialect, limit, sql, timeout=120):
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=_worker, args=(child, extension, dialect, limit, sql), daemon=True)
    proc.start()
    child.close()
    try:
        if not parent.poll(timeout):
            proc.kill()
            return "timeout", f"no answer after {timeout}s"
        return parent.recv()
    except EOFError:
        proc.join(5)
        return "crash", f"worker died (exit code {proc.exitcode})"
    finally:
        proc.join(5)
        if proc.is_alive():
            proc.kill()


def judge(expected, status, value):
    if isinstance(expected, tuple) and expected[0] == "error":
        return status == "error" and expected[1] in value
    return status == "ok" and value == expected


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dialect", action="append", choices=["spark", "spark_strict"])
    ap.add_argument("-k", "--keyword")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    extension = str(extension_path())
    failed = 0
    total = 0
    for dialect in args.dialect or ["spark", "spark_strict"]:
        for name, limit, sql, expected in CHECKS:
            if args.keyword and args.keyword not in name:
                continue
            total += 1
            status, value = run_check(extension, dialect, limit, sql)
            ok = judge(expected, status, value)
            failed += not ok
            if not ok or args.verbose:
                shown = value if isinstance(value, str) else repr(value)[:200]
                print(f"{'ok  ' if ok else 'FAIL'} {dialect} {name}: {status} {shown[:300]}"
                      + ("" if ok else f"  (expected {expected!r})"), flush=True)
    print(f"TOTAL checks={total} FAIL={failed}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
