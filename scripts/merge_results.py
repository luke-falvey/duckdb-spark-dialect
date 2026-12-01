"""Merge the result directories of several `test/run_duckdb.py` runs (CI runs the case files by group) into the
files `scripts/coverage_report.py` reads: test/results/summary.txt, summary_spark_strict.txt, cases*.json,
failures*.txt and functions.json.

usage: python scripts/merge_results.py DIR [DIR ...] [--out test/results]

Each DIR holds the files one run wrote (`--results DIR`, or test/results/ of a CI job's artifact). The per-file
summary lines are rebuilt from cases*.json, so they match what a single run over all files writes.
"""
import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
KINDS = ("PASS", "LENIENT", "PHASE", "FAIL", "XFAIL", "XPASS", "SKIP")


def summary_lines(records):
    by_label = defaultdict(Counter)
    for r in records:
        label = r["file"] + (f"[{r['config']}]" if r.get("config") else "")
        by_label[label][r["outcome"]] += 1
    total = Counter()
    lines = []
    # the order of a full run: case files sorted by path (types__c1.sql is types/c1.sql)
    for label in sorted(by_label, key=lambda s: s.replace("__", "/")):
        counts = by_label[label]
        total.update(counts)
        lines.append(f"{label:44} " + "  ".join(f"{k}={counts[k]}" for k in KINDS if k != "SKIP" or counts[k]))
    lines.append(f"{'TOTAL':44} " + "  ".join(f"{k}={total[k]}" for k in KINDS if k != "SKIP" or total[k]))
    return lines


def merge(dirs, out):
    out.mkdir(parents=True, exist_ok=True)
    functions = defaultdict(Counter)
    for suffix in ("", "_spark_strict"):
        records, failures, seen = [], [], set()
        for d in dirs:
            path = d / f"cases{suffix}.json"
            if not path.exists():
                continue
            for r in json.loads(path.read_text()):
                key = (r["file"], r.get("config", ""), r["index"])
                if key in seen:  # the same file and configuration in two runs: keep the first
                    continue
                seen.add(key)
                records.append(r)
            fpath = d / f"failures{suffix}.txt"
            if fpath.exists() and fpath.read_text().strip():
                failures.append(fpath.read_text().strip())
        if not records:
            continue
        (out / f"cases{suffix}.json").write_text(json.dumps(records))
        (out / f"failures{suffix}.txt").write_text("\n\n".join(failures) + "\n")
        (out / f"summary{suffix}.txt").write_text("\n".join(summary_lines(records)) + "\n")
        print(f"merged {len(records)} cases{suffix} from {len(dirs)} directories")
    for d in dirs:
        path = d / "functions.json"
        # a run writes functions.json in both dialects; the report counts the `spark` run's
        if path.exists() and (d / "cases.json").exists():
            for name, counts in json.loads(path.read_text()).items():
                functions[name].update(counts)
    if functions:
        (out / "functions.json").write_text(json.dumps(functions, indent=1, sort_keys=True))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="+", type=Path)
    ap.add_argument("--out", type=Path, default=ROOT / "test" / "results")
    args = ap.parse_args()
    merge([d.resolve() for d in args.dirs if d.is_dir()], args.out.resolve())


if __name__ == "__main__":
    main()
