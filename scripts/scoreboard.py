"""The parity scoreboard (docs/plans/full-parity-then-performance.md, phase 0): one generated file with the counts every
phase of the plan is measured by.

  docs/plans/spark-parity/scoreboard.json   machine-readable, the reference `--check` compares against
  docs/plans/spark-parity/scoreboard.md     the same numbers as tables

Sources, none of them recomputed here:

  test/xfail.toml        expected-failure entries and cases per xfail id (counted as scripts/xfail_summary.py does),
                         summed per group A-F of the plan's section 1. An id that no group pattern matches, or that
                         two groups match, is an error: add it to GROUPS below.
  COVERAGE.md            the last full differential run (written by scripts/coverage_report.py): XFAIL / FAIL / XPASS
                         totals per dialect, generated-column-name match, spark_strict error-class agreement, built-in
                         functions with a failing documentation example.
  Spark corpus           test/fuzz/spark_corpus.py writes no committed report, so the numbers are carried over from
                         the committed scoreboard.json. Update them from a run directory with --corpus-run DIR
                         (its summary.md and findings.jsonl), or set them with --corpus-counts and --corpus-source.

usage: python scripts/scoreboard.py                 regenerate both files
       python scripts/scoreboard.py --check         fail (exit 1) if any count is higher than in the committed json;
                                                    also fails on an unmapped xfail id. Needs no engine and no run.
       python scripts/scoreboard.py --corpus-run test/fuzz/out/<run>
       python scripts/scoreboard.py --corpus-counts statements=3734,duck_error=512,mismatch=156,strict_lenient=147,strict_reject=3 \
                                    --corpus-source "README.md"
"""
import argparse
import fnmatch
import json
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
from xfail_summary import expand, load_entries  # noqa: E402

OUT_JSON = ROOT / "docs" / "plans" / "spark-parity" / "scoreboard.json"
OUT_MD = ROOT / "docs" / "plans" / "spark-parity" / "scoreboard.md"
COVERAGE = ROOT / "COVERAGE.md"

# Plan section 1: the six groups of expected failures. Patterns are fnmatch globs over xfail ids; the ids the plan's
# table leaves to "..." are listed by name with the phase that closes them.
GROUPS = [
    ("A", "Analyzer leniency", [
        "types-open-c*", "strict-array-function-types", "foldable-arguments",
        "strict-names-*",                      # spark_strict output-name checks (phase 2 / 7)
        "lenient-in-subquery-aggregate",       # accepted where Spark's analysis fails
        "lenient-timestamp-binary-format",     # function argument coercion (phase 2)
        "plain-timestamp-format",              # function argument coercion (phase 2)
        "named-struct-unresolved-column",      # analysis error class (phase 2 / 7)
        "offset-window-frame", "offset-window-lenient-default", "offset-window-missing-column-class",
        # promoted Spark corpus: function arguments (phase 2a), names and analysis errors (phase 7)
        "corpus-function-args", "corpus-function-results", "macro-aggregate", "corpus-analysis-errors",
        "corpus-names-star", "corpus-group-by-all-names", "corpus-join-column-order", "corpus-view-alias",
        "corpus-pivot-names",
    ]),
    ("B", "Type identity", ["interval-*", "ntz-*", "types-interval", "types-ntz", "tz-dst-gap-cast"]),
    ("C", "ANSI mode", [
        "ansi-implicit-cast", "runtime-cast-error", "runtime-error-other",
        "offset-window-lenient-null-offset",   # missing run-time error (phase 3)
        "corpus-store-assignment",             # NaN into DECIMAL on INSERT (phase 3, D6)
        "corpus-ansi",                         # PostgreSQL-derived corpus inputs under ANSI (phase 3)
    ]),
    ("D", "Settings", ["conf-rejected", "settings-*", "corpus-settings"]),
    ("E", "Commands and catalog", [
        "corpus-describe", "corpus-open", "grammar-*",
        # Spark syntax the dialect's grammar cannot take or must leave to DuckDB's clients (phase 3 parser rules)
        "table-argument", "strict-unbound-parameters", "strict-double-quoted-relation",
        "join-keyword-alias",                  # POSITIONAL stays DuckDB's join in the lenient dialect
    ]),
    ("F", "Engine limits", [
        "regex-lookbehind", "struct-empty-field-name", "union-struct-field-names", "subquery-argument",
        "types-struct-field-names", "elt-*", "collect-set-*", "membership-*", "insert-nested-by-name",
        "date-subtract-right-subquery",        # lazy evaluation of right subqueries (phase 6)
        "decimal-sum-distinct-partitions",     # depends on Spark's partition layout
        "decimal-sum-distinct-one-distinct-plan",  # Spark's one-distinct plan: emulation at a cost, decision D10
        "named-struct-filtered-value",         # depends on Spark's optimizer folding
        "union-struct-typeof-pushdown",        # depends on Spark's optimizer (PushProjectionThroughUnion)
        "union-unused-column-cast",            # DuckDB keeps column 0 of an unreferenced UNION ALL (phase 3)
        "float-signed-zero-ties",              # order of -0.0 / 0.0 ties depends on Spark's sorter
        "timestamp-extreme-instants",          # DuckDB's TIMESTAMP infinity and wall-clock range
        "tz-zone-names",                       # zone abbreviations / long names need the time zone database
        # promoted Spark corpus (phase 6)
        "corpus-random", "corpus-grouping-analytics", "corpus-subquery-semantics", "range-frame-bounds",
        "regex-lookahead-count", "central-moment-partitions", "strict-filter-nondeterministic",
        "window-bool-aggregates",              # every / some / any as window functions (phase 6)
        "duckdb-*",                            # DuckDB limits: no empty STRUCT type, no zero-length identifier,
                                               # unique STRUCT field names
        "spark-defect-*",                      # ruled a Spark 3.5.10 defect, not a target (INTERNAL_ERROR, wrong NULL)
        "histogram-numeric-partitions",        # depends on Spark's partition layout (merge keeps equal bins apart)
        "spark-jvm-identity-hash",             # Spark prints a per-run JVM object hash ([B@1c064fe4)
        "strict-routine-before-relation",      # function names are checked while parsing, before any relation (U19)
        "parquet-file-statistics",             # parquet-mr's file sizes, not reproducible
        "plan-dependent-join-deferral",        # depends on Spark's physical plan (lazy column on a broadcast join probe side)
        "statistics-pruned-fallible-subtree",  # DuckDB statistics propagation prunes a fallible column Spark evaluates
    ]),
    # phase 7: the two measures that became gates (generated column names, spark_strict error classes / SQLSTATE)
    ("G", "Names and error classes", ["names-*", "error-class-*"]),
]

CORPUS_KEYS = ("statements", "duck_error", "mismatch", "strict_lenient", "strict_reject")

# Counts --check holds down: (json path, label). Totals that may grow with coverage (compared statements, matches)
# are reported but not checked.
CHECKED = ([(f"groups.{g}.cases", f"group {g} cases") for g, _, _ in GROUPS]
           + [(f"groups.{g}.ids", f"group {g} ids") for g, _, _ in GROUPS]
           + [("xfail.entries", "xfail entries"), ("xfail.ids", "xfail ids"), ("xfail.cases", "xfail cases"),
              ("run.spark.XFAIL", "XFAIL (spark)"), ("run.spark_strict.XFAIL", "XFAIL (spark_strict)"),
              ("run.spark.FAIL", "FAIL (spark)"), ("run.spark_strict.FAIL", "FAIL (spark_strict)"),
              ("run.spark.XPASS", "XPASS (spark)"), ("run.spark_strict.XPASS", "XPASS (spark_strict)"),
              ("functions.failing", "built-in functions with a failing example"),
              ("names.differ", "statements whose generated column names differ"),
              ("error_class.disagree", "spark_strict error classes that disagree"),
              ("sqlstate.disagree", "spark_strict SQLSTATEs that disagree")]
           + [(f"corpus.{k}", f"Spark corpus {k}") for k in CORPUS_KEYS if k != "statements"])


def group_of(ident):
    """The group letter an xfail id belongs to; ValueError if none or several match."""
    hits = [g for g, _, patterns in GROUPS if any(fnmatch.fnmatchcase(ident, p) for p in patterns)]
    if len(hits) != 1:
        raise ValueError(f"xfail id {ident!r} matches {'no group' if not hits else 'groups ' + ', '.join(hits)}: "
                         "map it in GROUPS of scripts/scoreboard.py")
    return hits[0]


def xfail_counts(entries):
    """Entries, ids and cases (scripts/xfail_summary.py's count: the case indexes of every entry) per group."""
    by_id = Counter()
    entries_by_id = Counter()
    for e in entries:
        by_id[e["id"]] += len(expand(e.get("cases", [])))
        entries_by_id[e["id"]] += 1
    groups = {g: {"name": name, "entries": 0, "ids": 0, "cases": 0, "by_id": {}} for g, name, _ in GROUPS}
    errors = []
    for ident in sorted(by_id):
        try:
            g = groups[group_of(ident)]
        except ValueError as exc:
            errors.append(str(exc))
            continue
        g["entries"] += entries_by_id[ident]
        g["ids"] += 1
        g["cases"] += by_id[ident]
        g["by_id"][ident] = by_id[ident]
    if errors:
        raise ValueError("\n".join(errors))
    xfail = {"entries": len(entries), "ids": len(by_id), "cases": sum(by_id.values())}
    return groups, xfail


TOTAL_RE = re.compile(r"^TOTAL\s+(.*)$", re.M)
STRICT_MARK = "`SET current_dialect = 'spark_strict'`"


def parse_coverage(text):
    """The numbers coverage_report.py writes into COVERAGE.md (raises ValueError if a line is missing)."""
    def totals(part):
        m = TOTAL_RE.search(part)
        if not m:
            raise ValueError("COVERAGE.md: no TOTAL line")
        return {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", m.group(1))}

    if STRICT_MARK not in text:
        raise ValueError("COVERAGE.md: no spark_strict totals")
    lenient_part, strict_part = text.split(STRICT_MARK, 1)
    run = {"spark": totals(lenient_part), "spark_strict": totals(strict_part)}

    m = re.search(r"^- \*\*(\d+)\*\* pass every example", text, re.M)
    f = re.search(r"^- \*\*(\d+)\*\* have at least one failing example", text, re.M)
    t = re.search(r"^## Built-in functions \((\d+) in Spark", text, re.M)
    if not (m and f and t):
        raise ValueError("COVERAGE.md: no built-in function counts")
    functions = {"total": int(t.group(1)), "passing": int(m.group(1)), "failing": int(f.group(1))}

    n = re.search(r"Generated column names .*?: (\d+) of (\d+) statements", text)
    if not n:
        raise ValueError("COVERAGE.md: no generated column name line")
    same, compared = int(n.group(1)), int(n.group(2))
    names = {"compared": compared, "match": same, "differ": compared - same}

    e = re.search(r"Error class agreement in `spark_strict` .*?: (\d+) of (\d+) compared cases", text)
    if not e:
        raise ValueError("COVERAGE.md: no error class agreement line")
    agree, compared = int(e.group(1)), int(e.group(2))
    error_class = {"compared": compared, "agree": agree, "disagree": compared - agree}

    q = re.search(r"SQLSTATE agreement in `spark_strict` .*?: (\d+) of (\d+) compared cases", text)
    sqlstate = ({"compared": int(q.group(2)), "agree": int(q.group(1)), "disagree": int(q.group(2)) - int(q.group(1))}
                if q else None)
    oracle = re.search(r"Apache Spark (\d+\.\d+\.\d+)", text)
    return {"run": run, "functions": functions, "names": names, "error_class": error_class, "sqlstate": sqlstate,
            "oracle": oracle.group(1) if oracle else None}


def corpus_from_run(run_dir):
    """Corpus counts from a `spark_corpus.py run` directory: statements from summary.md, the failing finding kinds
    (not matched by test/fuzz/known_differences.toml) from findings.jsonl."""
    run_dir = Path(run_dir)
    m = re.search(r"^\| statements \| (\d+) \|", (run_dir / "summary.md").read_text(), re.M)
    if not m:
        raise ValueError(f"{run_dir}/summary.md: no statements count")
    kinds = Counter()
    for p in sorted(run_dir.glob("findings*.jsonl")):
        for line in p.read_text().splitlines():
            if line.strip():
                rec = json.loads(line)
                if not rec.get("known"):
                    kinds[rec["kind"]] += 1
    out = {"statements": int(m.group(1))}
    out.update({k: kinds.get(k, 0) for k in CORPUS_KEYS if k != "statements"})
    return out


def build(entries, coverage_text, corpus):
    groups, xfail = xfail_counts(entries)
    cov = parse_coverage(coverage_text)
    return {"generated_by": "scripts/scoreboard.py", "oracle": cov.pop("oracle"), "groups": groups, "xfail": xfail,
            **cov, "corpus": corpus}


def lookup(data, path):
    for part in path.split("."):
        if not isinstance(data, dict) or part not in data:
            return None
        data = data[part]
    return data


def compare(fresh, committed):
    """(rises, changes): checked counts higher than committed, and every checked count that differs."""
    rises, changes = [], []
    for path, label in CHECKED:
        new, old = lookup(fresh, path), lookup(committed, path)
        if new is None or old is None or new == old:
            continue
        changes.append(f"{label}: {old} -> {new}")
        if new > old:
            rises.append(f"{label} rose from {old} to {new} ({path})")
    return rises, changes


def pct(a, b):
    return f"{100 * a / b:.1f}%" if b else "-"


def render(s):
    c = s["corpus"]
    lines = ["# Parity scoreboard", "",
             "Generated by `scripts/scoreboard.py` (do not edit). CI runs `python scripts/scoreboard.py --check`, which "
             "fails if any count below rises above the committed `scoreboard.json`. Lower is better everywhere except "
             "the match and agreement rates. Groups are those of section 1 of "
             "[the plan](../full-parity-then-performance.md).", "",
             "## Expected failures by group", "",
             "Cases are counted as in [known_differences.md](known_differences.md): the case indexes of every "
             "`test/xfail.toml` entry, one per configuration the entry names.", "",
             "| group | | ids | entries | cases |", "|---|---|---|---|---|"]
    for g, name, _ in GROUPS:
        d = s["groups"][g]
        lines.append(f"| {g} | {name} | {d['ids']} | {d['entries']} | {d['cases']} |")
    x = s["xfail"]
    lines += [f"| | **total** | **{x['ids']}** | **{x['entries']}** | **{x['cases']}** |", ""]
    for g, name, _ in GROUPS:
        ids = s["groups"][g]["by_id"]
        lines.append(f"- **{g}** ({name}): " + ", ".join(f"`{k}` {v}" for k, v in sorted(ids.items(), key=lambda kv: (-kv[1], kv[0]))))
    r = s["run"]
    lines += ["", "## Differential run", "",
              f"From the committed `COVERAGE.md` (last full run of `test/run_duckdb.py`, every group and configuration; "
              f"goldens recorded with Spark {s['oracle']} according to that report).", "",
              "| dialect | PASS | LENIENT | PHASE | FAIL | XFAIL | XPASS |", "|---|---|---|---|---|---|---|"]
    for dialect in ("spark", "spark_strict"):
        t = r[dialect]
        lines.append(f"| `{dialect}` | " + " | ".join(str(t.get(k, 0)) for k in ("PASS", "LENIENT", "PHASE", "FAIL", "XFAIL", "XPASS")) + " |")
    n, e, f = s["names"], s["error_class"], s["functions"]
    lines += ["", "| measure | value | rate |", "|---|---|---|",
              f"| generated column names equal to Spark's (gate, `names-open`) | {n['match']} of {n['compared']} statements "
              f"({n['differ']} differ) | {pct(n['match'], n['compared'])} |",
              f"| `spark_strict` error class agreement (gate, `error-class-*`) | {e['agree']} of {e['compared']} cases "
              f"({e['disagree']} disagree) | {pct(e['agree'], e['compared'])} |"] + ([
              f"| `spark_strict` SQLSTATE agreement (gate) | {s['sqlstate']['agree']} of {s['sqlstate']['compared']} cases "
              f"({s['sqlstate']['disagree']} disagree) | {pct(s['sqlstate']['agree'], s['sqlstate']['compared'])} |"]
              if s.get("sqlstate") else []) + [
              f"| built-in functions passing every documented example | {f['passing']} of {f['total']} "
              f"({f['failing']} with a failing example) | {pct(f['passing'], f['total'])} |",
              "", "## Spark's own SQL tests (finding source, not a gate)", "",
              f"Source: {c.get('source', 'unknown')}.", "",
              "| statements | DuckDB errors | wrong results | strict leniencies | strict false rejects |",
              "|---|---|---|---|---|",
              f"| {c.get('statements')} | {c.get('duck_error')} | {c.get('mismatch')} | {c.get('strict_lenient')} | "
              f"{c.get('strict_reject')} |", ""]
    return "\n".join(lines)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--check", action="store_true", help="compare with the committed json instead of writing")
    ap.add_argument("--corpus-run", help="a spark_corpus.py run directory to take the corpus numbers from")
    ap.add_argument("--corpus-counts", help="comma-separated key=value corpus numbers (" + ", ".join(CORPUS_KEYS) + ")")
    ap.add_argument("--corpus-source", help="where --corpus-counts / --corpus-run numbers come from (shown in the report)")
    ap.add_argument("--json", default=str(OUT_JSON.relative_to(ROOT)), help=argparse.SUPPRESS)
    ap.add_argument("--md", default=str(OUT_MD.relative_to(ROOT)), help=argparse.SUPPRESS)
    ap.add_argument("--coverage", default=str(COVERAGE), help=argparse.SUPPRESS)
    ap.add_argument("--xfail", default=str(ROOT / "test" / "xfail.toml"), help=argparse.SUPPRESS)
    args = ap.parse_args(argv)

    json_path = Path(args.json) if Path(args.json).is_absolute() else ROOT / args.json
    md_path = Path(args.md) if Path(args.md).is_absolute() else ROOT / args.md
    committed = json.loads(json_path.read_text()) if json_path.exists() else None
    corpus = dict((committed or {}).get("corpus", {}))
    if args.corpus_run:
        corpus = corpus_from_run(args.corpus_run)
        corpus["source"] = args.corpus_source or f"`spark_corpus.py run` output {Path(args.corpus_run).name}"
    elif args.corpus_counts:
        corpus = {k: int(v) for k, v in (kv.split("=", 1) for kv in args.corpus_counts.split(","))}
        unknown = set(corpus) - set(CORPUS_KEYS)
        if unknown:
            ap.error(f"unknown corpus keys: {', '.join(sorted(unknown))}")
        corpus["source"] = args.corpus_source or "set by hand"
    elif args.corpus_source:
        corpus["source"] = args.corpus_source

    try:
        fresh = build(load_entries(args.xfail), Path(args.coverage).read_text(), corpus)
    except ValueError as exc:
        print(f"scoreboard: {exc}", file=sys.stderr)
        return 1

    if args.check:
        if committed is None:
            print(f"scoreboard: {json_path} is missing; run python scripts/scoreboard.py", file=sys.stderr)
            return 1
        rises, changes = compare(fresh, committed)
        for r in rises:
            print(f"scoreboard: {r}", file=sys.stderr)
        if rises:
            print("A count of the parity scoreboard rose. Fix the regression; if the rise is agreed (plan section 3, "
                  "rule 3), regenerate with python scripts/scoreboard.py and commit it.", file=sys.stderr)
            return 1
        if changes or fresh != committed:
            print("scoreboard: counts went down or the inputs changed; regenerate with python scripts/scoreboard.py "
                  "and commit the result:\n  " + "\n  ".join(changes))
        else:
            print("scoreboard: up to date")
        return 0

    json_path.write_text(json.dumps(fresh, indent=2, sort_keys=False) + "\n")
    md_path.write_text(render(fresh))
    print(f"wrote {args.json} and {args.md}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
