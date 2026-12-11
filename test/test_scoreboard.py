"""Unit tests of scripts/scoreboard.py (no engines needed): python -m pytest test/test_scoreboard.py"""
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import scoreboard  # noqa: E402
from xfail_summary import load_entries  # noqa: E402

COVERAGE = """# Spark 3.5 compatibility report

Expected results are recorded by `test/make_golden.py` with Apache Spark 3.5.10 on Java 17.

`SET current_dialect = 'spark'` (lenient):

```
a.sql                                        PASS=1  LENIENT=0  PHASE=0  FAIL=0  XFAIL=2  XPASS=0
TOTAL                                        PASS=10  LENIENT=3  PHASE=1  FAIL=0  XFAIL=5  XPASS=0
```

`SET current_dialect = 'spark_strict'` (a LENIENT result counts as a failure):

```
TOTAL                                        PASS=12  LENIENT=0  PHASE=0  FAIL=1  XFAIL=7  XPASS=0
```

## Built-in functions (438 in Spark 3.5)

- **421** pass every example from Spark's own documentation
- **2** have at least one failing example: `a`, `b`

## Column names

Generated column names (`(1 + 1)`, `count(1)`; report-only, plan 9.5): 40 of 100 statements with a result have all column names equal to Spark's (40.0%).

Error class agreement in `spark_strict` (report only): 30 of 50 compared cases.
"""


def entry(ident, cases, **kw):
    return {"id": ident, "reason": "r", "file": "f.sql", "cases": cases, **kw}


def test_every_committed_xfail_id_has_exactly_one_group():
    for ident in {e["id"] for e in load_entries()}:
        assert scoreboard.group_of(ident) in "ABCDEFG"


def test_group_of_rejects_unmapped_id():
    with pytest.raises(ValueError, match="no group"):
        scoreboard.group_of("brand-new-difference")


def test_xfail_counts_sum_cases_per_group_and_fail_on_unmapped():
    groups, xfail = scoreboard.xfail_counts([
        entry("types-open-c6", [1, 2, "5-7"]), entry("types-open-c6", [9], config="ansi.enabled=true"),
        entry("conf-rejected", [3]), entry("elt-eager-choices", ["1-2"])])
    assert groups["A"]["cases"] == 6 and groups["A"]["entries"] == 2 and groups["A"]["ids"] == 1
    assert groups["D"]["cases"] == 1 and groups["F"]["cases"] == 2 and groups["B"]["cases"] == 0
    assert xfail == {"entries": 4, "ids": 3, "cases": 9}
    with pytest.raises(ValueError, match="unknown-id"):
        scoreboard.xfail_counts([entry("unknown-id", [1])])


def test_parse_coverage():
    cov = scoreboard.parse_coverage(COVERAGE)
    assert cov["run"]["spark"]["XFAIL"] == 5 and cov["run"]["spark_strict"]["XFAIL"] == 7
    assert cov["run"]["spark_strict"]["FAIL"] == 1
    assert cov["functions"] == {"total": 438, "passing": 421, "failing": 2}
    assert cov["names"] == {"compared": 100, "match": 40, "differ": 60}
    assert cov["error_class"] == {"compared": 50, "agree": 30, "disagree": 20}
    assert cov["oracle"] == "3.5.10"


def test_parse_coverage_reads_the_committed_report():
    """COVERAGE.md is written by scripts/coverage_report.py: a change of its wording must not silently drop a count."""
    cov = scoreboard.parse_coverage((ROOT / "COVERAGE.md").read_text())
    assert cov["names"]["compared"] > 0 and cov["error_class"]["compared"] > 0


def test_parse_coverage_missing_line():
    with pytest.raises(ValueError, match="error class"):
        scoreboard.parse_coverage(COVERAGE.replace("Error class agreement", "Something else"))


def test_corpus_from_run(tmp_path):
    (tmp_path / "summary.md").write_text("# run\n\n## Inputs\n\n| outcome | count |\n|---|---|\n| statements | 12 |\n")
    recs = [{"kind": "duck_error"}, {"kind": "duck_error", "known": True}, {"kind": "mismatch"},
            {"kind": "strict_lenient"}, {"kind": "strict_reject"}, {"kind": "lenient"}]
    (tmp_path / "findings.jsonl").write_text("\n".join(json.dumps(r) for r in recs) + "\n")
    assert scoreboard.corpus_from_run(tmp_path) == {"statements": 12, "duck_error": 1, "mismatch": 1,
                                                    "strict_lenient": 1, "strict_reject": 1}


def _setup(tmp_path, entries_toml):
    (tmp_path / "xfail.toml").write_text(entries_toml)
    (tmp_path / "COVERAGE.md").write_text(COVERAGE)
    return ["--json", str(tmp_path / "s.json"), "--md", str(tmp_path / "s.md"),
            "--coverage", str(tmp_path / "COVERAGE.md"), "--xfail", str(tmp_path / "xfail.toml")]


TOML = '[[xfail]]\nid = "types-open-c6"\nreason = "r"\nfile = "f.sql"\ncases = [1, 2]\n'


def test_check_fails_only_when_a_count_rises(tmp_path, capsys):
    args = _setup(tmp_path, TOML)
    assert scoreboard.main(args + ["--corpus-counts", "statements=10,duck_error=3,mismatch=2,strict_lenient=1,strict_reject=0"]) == 0
    assert "| A | Analyzer leniency | 1 | 1 | 2 |" in (tmp_path / "s.md").read_text()
    assert scoreboard.main(args + ["--check"]) == 0
    # fewer cases: passes, asks for a regeneration
    (tmp_path / "xfail.toml").write_text(TOML.replace("[1, 2]", "[1]"))
    assert scoreboard.main(args + ["--check"]) == 0
    assert "regenerate" in capsys.readouterr().out
    # more cases: fails
    (tmp_path / "xfail.toml").write_text(TOML.replace("[1, 2]", "[1, 2, 3]"))
    assert scoreboard.main(args + ["--check"]) == 1
    assert "group A cases rose from 2 to 3" in capsys.readouterr().err
    # a worse report: fails
    (tmp_path / "xfail.toml").write_text(TOML)
    (tmp_path / "COVERAGE.md").write_text(COVERAGE.replace("30 of 50 compared", "29 of 50 compared"))
    assert scoreboard.main(args + ["--check"]) == 1
    # an unmapped id: fails
    (tmp_path / "COVERAGE.md").write_text(COVERAGE)
    (tmp_path / "xfail.toml").write_text(TOML.replace("types-open-c6", "nobody-knows"))
    assert scoreboard.main(args + ["--check"]) == 1


def test_committed_scoreboard_is_not_exceeded():
    assert scoreboard.main(["--check"]) == 0
