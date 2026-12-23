#!/bin/bash
# WIP (P6 combiner): assemble a gated round on the combiner branch, regenerate reports, commit, and check the recipe
# reproduces the tree.  usage: p6_assemble.sh <round-number> <run rNNN> <ext sNNN> <integration-sha> <tip>...
# Run from the main checkout on claude/parity-p6-engine-limits after `git merge origin/claude/nifty-ride-i8o4v3`
# (branch tree must already equal the integration tree). Does NOT push; push with
# `git push -u origin claude/parity-p6-engine-limits` once the printed trees match.
set -e
N=$1; R=$2; S=$3; BASE=$4; shift 4
W=${P6_WORK:-/home/user/work}; REPRO=${P6_REPRO:-$W/wt-repro}
REPORTS="COVERAGE.md docs/plans/spark-parity/known_differences.md docs/plans/spark-parity/scoreboard.json docs/plans/spark-parity/scoreboard.md"
for c in "$@"; do
  git merge-base --is-ancestor $c HEAD && { echo "$c already"; continue; }
  if ! git merge --no-ff --no-edit -m "Merge $c into round $N" $c >/dev/null 2>&1; then
    for f in $(git diff --name-only --diff-filter=U); do
      case " $REPORTS " in *" $f "*) git checkout --ours -- $f; git add $f;; *) echo "SOURCE CONFLICT $f: send back to its owner"; exit 1;; esac
    done
    git commit --no-edit -q
  fi
  echo "$c merged"
done
export SPARK_EXTENSION=$W/ext/$S/spark_dialect.duckdb_extension JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
source "$W/venv/bin/activate"
cp -r "$W/runs/$R/def/." test/results/
python scripts/coverage_report.py >/dev/null
python scripts/scoreboard.py >/dev/null
python scripts/xfail_summary.py > docs/plans/spark-parity/known_differences.md
python scripts/scoreboard.py --check
python test/settings/check_inventory.py | tail -1
timeout 1800 python test/fuzz/differential.py --seed 1 --budget 150 --reduce-limit 5 2>&1 | grep -v WARN | tail -2
git checkout -- bench/history 2>/dev/null || true
git add -A && git commit -q -m "Round $N reports: regenerate coverage and scoreboard

Regenerated from runs/$R (extension $S) after merging the round-$N tips in order: $*."
H=$(git rev-parse HEAD); echo "head $H tree $(git rev-parse HEAD^{tree})"
( cd "$REPRO" && git checkout -q --detach $BASE && for c in "$@"; do git merge -q --no-edit $c >/dev/null 2>&1 || { for f in $(git diff --name-only --diff-filter=U); do git checkout --ours -- $f; git add $f; done; git commit -q --no-edit; }; done
  git checkout $H -- $REPORTS && git commit -qm repro && echo "repro tree $(git rev-parse HEAD^{tree})" )
