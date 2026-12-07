"""Run every case in DuckDB (spark dialect) and compare with the Spark 3.5 golden results.

usage: python test/run_duckdb.py [-v] [-k substring] [--dialect spark|spark_strict] [--config key=value]
                                 [--duck-set key=value] [files...]

Outcome per case:
  PASS      same rows, column types and names (or both engines raise an error in the same phase, or
            nondeterministic and both succeed)
  LENIENT   Spark rejects the query at parse / analysis time, DuckDB returns a result (DuckDB accepts more than
            Spark); FAIL in `spark_strict`. Rows where Spark raises a run-time error are a FAIL in both dialects
  PHASE     both raise an error, but at different phases (Spark analysis vs DuckDB execution or the reverse);
            counted, not failing, in `spark`; FAIL in `spark_strict`
  FAIL      DuckDB raises an error where Spark succeeds, the rows / column types / names differ, or an error
            phase / gated error class differs in `spark_strict`
  XFAIL     a FAIL that is expected: `-- @xfail <id> <reason>` or an entry of test/xfail.toml
  XPASS     an expected failure that passed: fails the run, remove the marker
  SKIP      `-- @skip`

--config key=value   run every file under an extra Spark setting (golden files in test/golden/<slug>/); repeatable.
--duck-set key=value set a DuckDB setting in the dialect process only (the Spark golden is unchanged); used to check
                     that DuckDB's own settings do not leak into the Spark dialects; repeatable.
Files with `-- @matrix` lines run once per combination of the values.
"""
import argparse
import re
import fnmatch
import json
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path

from engines import DuckRunner, extension_path, scratch_dir, use_utc  # noqa: E402
import harness  # noqa: E402
from harness import (ROOT, apply_xfail, config_slug, file_directives, is_command, judge, load_cases,  # noqa: E402
                     load_golden, load_xfail, matrix_combinations)

EXTENSION = extension_path()
CASE_TIMEOUT = 60.0
KINDS = ("PASS", "LENIENT", "PHASE", "FAIL", "XFAIL", "XPASS", "SKIP")


def parse_pairs(items):
    pairs = []
    for item in items or []:
        key, _, value = item.partition("=")
        pairs.append((key.strip(), value.strip()))
    return tuple(pairs)


def selected_cases(path, index):
    cases = load_cases([path])
    if index is None:
        return cases
    if not 1 <= index <= len(cases):
        raise SystemExit(f"{path}: case {index} is out of range (1..{len(cases)})")
    if cases[index - 1].has("setup"):
        raise SystemExit(f"{path}:{index} is setup, not an assertion")
    # Keep earlier catalog/session commands, including WITH ... INSERT and
    # PREPARE/EXECUTE. Ordinary SELECT assertions in type matrices need no replay.
    prefix = [c for c in cases[:index - 1] if c.has("setup") or c.sql.split(None, 1)[0].upper() != "SELECT"]
    return [*prefix, cases[index - 1]]


def run_file(path, verbose, keyword, dialect="spark", extra=(), duck_sets=(), xfail=(), index=None):
    """Run one case file under one configuration; returns [(case, kind, detail, notes)]."""
    directives = file_directives(path)
    cases = selected_cases(path, index)
    golden = load_golden(path, extra)
    slug = config_slug(extra)
    harness.RUN_COMBOS.add((harness.case_file_name(path), slug))
    duck = DuckRunner(dialect=dialect, timeout=CASE_TIMEOUT, extension=EXTENSION)
    # file-level `-- @config key=value`, matrix values and --config: the same setting in the dialect (Spark's SET)
    # as in the golden run
    conf_error = None
    for key, value in [*directives["config"], *extra, *duck_sets]:
        if (key, value) in duck_sets and not re.fullmatch(r"-?[0-9.]+|true|false", value, re.I):
            value = "'" + value.replace("'", "''") + "'"  # DuckDB keywords such as desc are not valid unquoted
        r = duck.run(f"SET {key} = {value}")
        if r.ok:
            duck.replay.append(f"SET {key} = {value}")
        elif conf_error is None:
            # the dialect rejects the setting (plan 9.1): every case of this configuration reports that error, so
            # that test/xfail.toml can expect it (`conf-rejected`)
            conf_error = r
    results = []
    for case in cases:
        expected = golden.get(case.index)
        if expected is None or expected["sql"] != case.sql or expected.get("sets", []) != case.sets:
            raise SystemExit(f"golden file out of date for {case.id} {slug}; run make_golden.py")
        if keyword and keyword not in case.sql and not case.has("setup"):
            continue
        replay_only = index is not None and case.index != index
        if case.has("skip"):
            if not replay_only:
                results.append((case, "SKIP", case.directives["skip"], {}))
            continue
        # per-case settings: `SET key = value` before, `RESET key` after (also tests the dialect's RESET)
        set_error = None
        for key, value in case.sets:
            r = duck.run(f"SET {key} = {value}")
            if not r.ok:
                set_error = r
                break
        if conf_error is not None:
            r = conf_error
            r.extra = dict(r.extra or {}, stage="bind")
        elif set_error is not None:
            r = set_error
            r.extra = dict(r.extra or {}, stage="bind")
        else:
            r = duck.run(case.sql)
        for key, _ in case.sets:
            duck.run(f"RESET {key}")
        if r.ok and (case.has("setup") or is_command(case.sql)) and not case.sets:
            duck.replay.append(case.sql)  # restored if the worker has to restart
        if case.has("setup"):
            # a setup statement Spark rejects too (a witness whose setup only works under one setting value) is a match
            if not r.ok and conf_error is None and expected.get("ok", True):
                outcome = apply_xfail(case, slug, dialect, harness.Outcome("FAIL", f"setup failed: {r.error}"), xfail)
                results.append((case, outcome.kind, outcome.detail, outcome.notes))
            continue
        if replay_only:
            continue
        zone = None
        for key, value in [*directives["config"], *extra, *case.sets]:
            if key == "spark.sql.session.timeZone":
                zone = value
        ordered = case.ordered
        if ordered and not case.has("ordered") and harness.order_by_only_ordinals(case.sql) and any(
                key == "spark.sql.orderByOrdinal" and value.lower() == "false"
                for key, value in [*directives["config"], *extra, *case.sets]):
            ordered = False
        outcome = judge(case.sql, ordered, case.directives, expected, r, dialect, case.file,
                        exact=directives["exact"], session_zone=zone, strict_error_class=directives["strict_error_class"])
        outcome = apply_xfail(case, slug, dialect, outcome, xfail)
        results.append((case, outcome.kind, outcome.detail, outcome.notes))
        if verbose and (index is not None or outcome.kind not in ("PASS", "LENIENT", "PHASE")):
            print(f"{outcome.kind} {case.id}{'[' + slug + ']' if slug else ''}: {case.sql[:200]}\n      {outcome.detail}")
    duck.close()
    return results


def configurations(path, cli_extra):
    """The configurations a file runs under: its matrix combinations on top of the command line settings."""
    directives = file_directives(path)
    return [combo + cli_extra for combo in matrix_combinations(directives["matrix"])]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("-v", "--verbose", action="store_true")
    select = parser.add_mutually_exclusive_group()
    select.add_argument("-k", "--keyword")
    select.add_argument("--case", type=int, metavar="N", help="run one numbered assertion in one file, with its setup")
    parser.add_argument("--dialect", choices=["spark", "spark_strict"], default="spark")
    parser.add_argument("--config", action="append", default=[])
    parser.add_argument("--duck-set", action="append", default=[])
    parser.add_argument("--no-xfail", action="store_true", help="ignore test/xfail.toml (to regenerate it from the failures)")
    parser.add_argument("--results", help="write the result files here instead of test/results/ (parallel runs)")
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    if args.case is not None and len(args.files) != 1:
        parser.error("--case requires exactly one case file")
    files = [Path(f).resolve() for f in args.files] or sorted((ROOT / "cases").rglob("*.sql"))
    cli_extra = parse_pairs(args.config)
    duck_sets = parse_pairs(args.duck_set)
    use_utc()
    # statements that write files (COPY, EXPORT DATABASE, ...) must not write into the repository
    os.chdir(scratch_dir("duck-cases-"))

    xfail = () if args.no_xfail else load_xfail()
    total = Counter()
    by_function = defaultdict(Counter)
    failures = []
    summary_lines = []
    records = []
    for path in files:
        for extra in configurations(path, cli_extra):
            results = run_file(path, args.verbose, args.keyword, args.dialect, extra, duck_sets, xfail, args.case)
            counts = Counter(r[1] for r in results)
            total.update(counts)
            label = harness.case_file_name(path) + (f"[{config_slug(extra)}]" if extra else "")
            line = f"{label:44} " + "  ".join(f"{k}={counts[k]}" for k in KINDS if k != "SKIP" or counts[k])
            print(line)
            summary_lines.append(line)
            for case, outcome, detail, notes in results:
                if "function" in case.directives:
                    by_function[case.directives["function"]][outcome] += 1
                records.append({"file": case.file, "config": config_slug(extra), "index": case.index,
                                "outcome": outcome, "xfail": notes.get("xfail"), "names": notes.get("names"),
                                "class": notes.get("class"), "sqlstate": notes.get("sqlstate"),
                                **({"classes": notes["classes"]} if "classes" in notes else {}),
                                **({"names_detail": notes["names_detail"]} if "names_detail" in notes else {})})
                if outcome in ("FAIL", "LENIENT", "SKIP", "XPASS", "PHASE", "XFAIL"):
                    failures.append(f"{outcome} {case.id} {config_slug(extra)}\n  sql: {case.sql}\n  {detail}\n")
    total_line = f"{'TOTAL':44} " + "  ".join(f"{k}={total[k]}" for k in KINDS if k != "SKIP" or total[k])
    print(total_line)
    summary_lines.append(total_line)
    out = Path(args.results).resolve() if args.results else ROOT / "results"
    out.mkdir(parents=True, exist_ok=True)
    suffix = "" if args.dialect == "spark" else "_" + args.dialect
    (out / f"failures{suffix}.txt").write_text("\n".join(failures))
    (out / f"cases{suffix}.json").write_text(json.dumps(records))
    if not args.files and not args.keyword and not cli_extra and not duck_sets:
        (out / f"summary{suffix}.txt").write_text("\n".join(summary_lines) + "\n")
    if by_function:
        (out / "functions.json").write_text(json.dumps(by_function, indent=1, sort_keys=True))
        bad = sorted(f for f, c in by_function.items() if c["FAIL"])
        print(f"functions with a failing example: {len(bad)} of {len(by_function)}")
    # an xfail entry that matched no failing case is stale (only judged for files that were run, never with -k)
    stale = []
    run_names = {harness.case_file_name(p) for p in files}
    for entry in xfail:
        if args.keyword or args.case is not None or args.dialect not in entry.dialects:
            continue
        if (any(entry.applies_to_file(n, slug) for n, slug in harness.RUN_COMBOS)
                and not getattr(entry, "fails", 0)):
            stale.append(entry)
    for entry in stale:
        print(f"STALE xfail entry (matched no failing case): id={entry.id} file={entry.file} reason={entry.reason}")
    sys.exit(1 if total["FAIL"] or total["XPASS"] or stale else 0)


if __name__ == "__main__":
    main()
