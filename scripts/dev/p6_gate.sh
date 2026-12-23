#!/bin/bash
# WIP (P6 combiner): full per-round gate on a trial worktree.
# usage: p6_gate.sh <ext-dir-name sNNN> <run-name rNNN> <goldens-base-commit>
# env: P6_WORK (default /home/user/work), P6_TRIAL (default $P6_WORK/wt-r38), P6_VERIFY (default this dir/p6_verify_goldens.sh)
# Prints: parser_checks x2, nullable, pytest, replay --known, parse_budget, run_all_configs TOTAL lines, golden re-record result.
# Runs everything with SPARK_EXTENSION set explicitly; restores bench/history, test/golden and known_differences.md after.
W=${P6_WORK:-/home/user/work}; T=${P6_TRIAL:-$W/wt-r38}; V=${P6_VERIFY:-$(dirname "$0")/p6_verify_goldens.sh}
EXT=$W/ext/$1/spark_dialect.duckdb_extension; R=$2; B=$3
cd "$T" && test -f "$EXT" || { echo "no ext $EXT"; exit 1; }
source "$W/venv/bin/activate" && export SPARK_EXTENSION=$EXT
{ for d in spark spark_strict; do python test/parser_checks.py --dialect $d 2>&1 | tail -1; done
  SPARK_DIALECT_TEST_HOOKS=1 python -m pytest -q test/test_spark_nullable.py 2>&1 | tail -1
  python -m pytest -q test 2>&1 | tail -1
  python test/fuzz/replay.py --known 2>&1 | grep -E 'STALE|known differences:'
  python test/fuzz/parse_budget.py --depth 25 --budget 1 2>&1 | grep -E '^summary|^SLOW'; } > "$W/runs/$R.quick" 2>&1
bash scripts/dev/run_all_configs.sh "$W/runs/$R" > "$W/runs/$R.log" 2>&1
git checkout -- bench/history 2>/dev/null
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
bash "$V" "$T" "$B" > "$W/runs/$R.goldens" 2>&1
git checkout -- test/golden docs/plans/spark-parity/known_differences.md && git clean -fdq test/golden
cat "$W/runs/$R.quick"; grep -h TOTAL "$W/runs/$R.log" | sort -u; grep -E 'same|DIFFER|differ' "$W/runs/$R.goldens"; git status --porcelain | head -3
