"""SparkNullable (src/spark_functions.cpp, rows in src/spark_nullability_rows.inc) against live Spark 3.5.10.

test/golden/spark_nullability.json holds, for every Spark function's documented call (and hand-written operator, cast
and higher-order-function calls), in both ANSI modes, with every input a non-nullable column and with each input
nullable in turn: whether Spark's optimizer folds isnull(<call>) to false (the nullability Spark's rules act on after
NullPropagation / SimplifyConditionals), and the analyzed schema.nullable where that form does not analyze.
Regenerate with scripts/probe_spark_nullability.py.

Each call is replayed through the dialect's test hooks (registered only with SPARK_DIALECT_TEST_HOOKS set when the
extension loads): spark_test_not_null marks the non-nullable inputs, spark_test_nullable reads the model.

The model may be MORE nullable than Spark (it then evaluates where Spark folds: a documented gap,
docs/plans/spark-parity/spark_nullable.md), never LESS (it would fold where Spark evaluates, and drop an error or a
value Spark returns).

Needs SPARK_EXTENSION (the built extension).
"""
import json
import os
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
GOLDEN = ROOT / "test" / "golden" / "spark_nullability.json"
HOOK = "system.spark.spark_test_"
# the agreeing checks when this test was written: the model may only get closer to Spark
MIN_AGREE = 4332

pytestmark = pytest.mark.skipif(not os.environ.get("SPARK_EXTENSION"), reason="needs SPARK_EXTENSION")


def _connect(ansi):
    os.environ["SPARK_DIALECT_TEST_HOOKS"] = "1"
    import duckdb

    con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
    con.execute(f"LOAD '{os.environ['SPARK_EXTENSION']}'")
    con.execute("SET current_dialect='spark'")
    con.execute(f"SET spark.sql.ansi.enabled={'true' if ansi else 'false'}")
    return con


def _inputs(expr, nullable):
    return re.sub(r"\b__n(\d+)\b",
                  lambda m: f"__u{m.group(1)}" if int(m.group(1)) == nullable else f"{HOOK}not_null(__n{m.group(1)})",
                  expr)


def _replay():
    golden = json.loads(GOLDEN.read_text())
    cons = {"default": _connect(False), "ansi": _connect(True)}
    agree, wrong, errors = 0, [], 0
    for rec in golden["records"]:
        m = re.match(r"(?is)^\s*SELECT\s+(.*)\s+FROM\s+__pv\s*$", rec.get("sql") or "")
        if not m or not rec.get("view_sql"):
            continue
        expr = m.group(1)
        for mode, spark in rec["modes"].items():
            if mode not in cons or spark.get("base") is None:
                continue
            con = cons[mode]
            opt_if = spark.get("opt_isnull_false_if") or {}
            checks = [(None, spark["base"] if spark.get("opt_isnull_false") is None else not spark["opt_isnull_false"])]
            for pos, analyzed in (spark.get("nullable_if") or {}).items():
                checks.append((int(pos), analyzed if opt_if.get(pos) is None else not opt_if[pos]))
            for pos, spark_nullable in checks:
                e = _inputs(expr, pos)
                try:
                    con.execute(f"CREATE OR REPLACE TEMPORARY VIEW __pv AS {rec['view_sql']}")
                    got = con.sql(f"SELECT {HOOK}nullable({e}) FROM __pv LIMIT 1").fetchall()[0][0]
                except Exception:  # noqa: BLE001 (a call the dialect does not bind is not a nullability answer)
                    errors += 1
                    continue
                if got == spark_nullable:
                    agree += 1
                elif not got:
                    wrong.append(f"{mode}: {e}")
    return agree, wrong, errors


def test_model_is_never_less_nullable_than_spark():
    agree, wrong, _ = _replay()
    assert not wrong, "SparkNullable folds where Spark evaluates:\n" + "\n".join(wrong[:40])
    assert agree >= MIN_AGREE
