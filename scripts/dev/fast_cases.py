"""Run changed SQL case files and a few implementation-specific regressions against committed goldens."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
CASES = ROOT / "test/cases"
SMOKE = {
    "spark_grammar": "parse_order", "spark_tokenizer": "parse_order", "spark_semantics": "rewrite_positions",
    "spark_functions": "arithmetic_regressions", "spark_aggregates": "having_errors", "spark_types": "common_types",
    "spark_datetime": "interval_ntz_zones", "spark_conf": "conf_fuzz_findings",
}


def affected(changes):
    paths = {CASES / "regressions.sql"}  # also cover shared headers and sources without a specific smoke file
    for path in changes:
        if path.is_relative_to("test/cases") and path.suffix == ".sql" and (ROOT / path).is_file():
            paths.add(ROOT / path)
        if path.is_relative_to("src") and path.stem in SMOKE:
            paths.add(CASES / (SMOKE[path.stem] + ".sql"))
    return sorted(paths)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", help="base commit of the pull request")
    base = parser.parse_args().base
    # the pull request's base.sha is recorded when the PR is opened and is not fetched once the base branch has moved
    # (the checkout has the merge commit and its parents only): the merge commit's first parent is the base tip then
    if subprocess.run(["git", "cat-file", "-e", f"{base}^{{commit}}"], cwd=ROOT, capture_output=True).returncode != 0:
        base = "HEAD^1"
    names = subprocess.check_output(["git", "diff", "--no-renames", "--name-only", "-z", base, "HEAD", "--"], cwd=ROOT)
    paths = affected(Path(os.fsdecode(name)) for name in names.split(b"\0") if name)
    print("Fast comparison:", ", ".join(str(p.relative_to(CASES)) for p in paths), flush=True)
    with tempfile.TemporaryDirectory() as out:
        for dialect in ("spark_strict", "spark"):
            subprocess.run([sys.executable, ROOT / "test/run_duckdb.py", "--dialect", dialect,
                            "--results", Path(out) / dialect, *paths], check=True)
