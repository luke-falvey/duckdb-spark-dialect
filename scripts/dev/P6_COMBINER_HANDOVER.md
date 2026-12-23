# P6 combiner hand-over (WIP)

The combiner merges each owner's gated, engine-reviewed tip onto integration (`claude/nifty-ride-i8o4v3`) in a trial worktree. It gates the combined tree, assembles it on its own branch with regenerated reports, and pushes a draft PR. It reports "green <sha>" once CI passes, and the coordinator lands the round only if its rebuild gives the same tree.

## State at hand-over

- **Integration:** b9252aad, tree 84817446. This is round 49 landed; PR #146 is closed after landing.
- **Combiner branch:** `claude/parity-p6-engine-limits` = 2f20ef2f, which is integration merged in (same tree) plus this WIP commit. Nothing else is unpushed.
- **Round 50:** nothing staged. These tips were announced but never handed over:
  - P4b's size(map)/NULL bundle (e0757e18 merged onto b9252aad)
  - P7's round-50 tips (slice, division, ...)
  - 2c's pre-run fixes
- **Baseline for the next outcome diff:** run r157, round 49, extension built at 31cc7c51. Baseline PASS counts, all with FAIL=0, XPASS=0, stale=0:

  | config | spark | spark_strict |
  |---|---|---|
  | def  | 89001 | 96313 |
  | ansi | 56474 | 62610 |
  | tz   | 14066 | 17545 |
  | apl  | 3956  | 3967  |

  Other r157 results:
  - parser_checks: 248/0 (spark) and 337/0 (strict)
  - pytest: 112 passed
  - replay --known: 42 entries, 0 stale
  - parse_budget: ok=262, SLOW=0, XSLOW=2
  - goldens: 0 differ

## Environment (/home/user/work)

- **DuckDB:** a source checkout at `duckdb/` (v2.0 / 2.0.1, 8d78114e). It is configured once with Ninja, Release, and `DUCKDB_EXTENSION_CONFIGS=/home/user/duckdb-spark-dialect/extension_config.cmake` into `build/`. There is no ccache.
- **Build:** `cmake --build build --target spark_dialect_loadable_extension -j8`. This builds whatever the main checkout has checked out. So detach the main checkout at the trial commit, build, then copy `build/extension/spark_dialect/spark_dialect.duckdb_extension` to `ext/sNNN/` and write `ext/sNNN/BUILD_COMMIT`. Afterwards check the branch out again.
- **venv:** `venv/` (Python 3.13) with pyspark 3.5.10, py4j 0.10.9.9, duckdb 2.0.1 and pytest.
- **JDK:** Spark runs need `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`. JDK 21 is also installed but don't use it for goldens.
- **SPARK_EXTENSION:** always set it explicitly to the `ext/sNNN` build under test.
- **Worktrees:** `wt-r38` is the trial worktree, and `wt-repro` checks that a round's recipe reproduces its tree.
- **Concurrency:** the machine has 4 cores. Never run two full gates at once, because some checks are timing-sensitive.

## Gate (scripts/dev/p6_gate.sh sNNN rNNN <integration-sha>)

The gate runs these steps on the trial worktree:

1. `python test/parser_checks.py --dialect spark` and `... --dialect spark_strict`: FAIL=0.
2. `SPARK_DIALECT_TEST_HOOKS=1 python -m pytest -q test/test_spark_nullable.py`, then `python -m pytest -q test`.
3. `python test/fuzz/replay.py --known`: must be 0 stale. A stale entry means a tip fixed a known difference, and its owner must retire the entry in `test/fuzz/known_differences.toml` and `scripts/xfail_summary.py`.
4. `python test/fuzz/parse_budget.py --depth 25 --budget 1`: SLOW=0. Two XSLOW are known (a lambda form).
5. `bash scripts/dev/run_all_configs.sh runs/rNNN`: the 4 configs × 2 dialects. FAIL, XPASS and stale must all be 0.
6. `git checkout -- bench/history` after every run.
7. Goldens: `scripts/dev/p6_verify_goldens.sh <worktree> <integration-sha>` re-records every golden that changed since integration, on JDK 17, and compares it with the committed pickle. Rows of queries without ORDER BY are compared as multisets.
   - A DIFFER that comes and goes on repeated re-records is a nondeterministic Spark case. It goes back to its owner to be made deterministic (see P7's f07b8e34, statement 8).
   - Afterwards run `git checkout -- test/golden && git clean -fdq test/golden`.
8. Outcome diff: `scripts/dev/p6_outcome_diff.py runs/<previous round> runs/rNNN`. Any change away from PASS, such as PASS→LENIENT, is a demotion and blocks the round.
   - PHASE→PASS is a promotion.
   - Newly added cases are expected.
   - Check that the deltas add up to the owners' own gate deltas.

## Round procedure

1. **Stage.** When an owner hands over a gated, reviewed tip, merge it onto the current trial in `wt-r38` (`git merge --no-edit <tip>`), build a new `ext/sNNN`, and run the gate.
   - If a better tip arrives mid-gate, stop that gate and restart on the combined tree.
   - **Conflicts.** Resolve only report conflicts yourself:
     - `COVERAGE.md`, `scoreboard.json` and `scoreboard.md`: take ours, then regenerate.
     - `docs/plans/spark-parity/known_differences.md`: regenerate it.
     - `scripts/xfail_summary.py` bullets: keep both sides.
   - Any source conflict goes back to the owner unresolved.
   - **Grammar.** A change to a PEG rule, a GrammarChange or a .gram file needs a PEG review GO. Transformer-only edits in `src/spark_grammar.cpp` don't.
2. **Wait for the go.** Push only on the coordinator's go, or under a standing go they state.
3. **Assemble.** Use `scripts/dev/p6_assemble.sh <N> rNNN sNNN <integration> <tips in order>`. It does the following:
   - merges the tips onto the branch, which already contains integration;
   - checks that the non-report tree equals the trial (`git diff --stat <trial> HEAD` should be empty);
   - copies `runs/rNNN/def` to `test/results/`, then runs `coverage_report.py`, `scoreboard.py`, `xfail_summary.py > known_differences.md`, `scoreboard.py --check`, `check_inventory.py` and `differential.py --seed 1 --budget 150 --reduce-limit 5`;
   - commits;
   - rebuilds in `wt-repro` and compares the tree.
4. **Commit message.** The repo's commit trailer and attribution lines are added by the session; the script's commit message doesn't carry them.
5. **Publish.**
   - Push.
   - Open a draft PR into `claude/nifty-ride-i8o4v3` with the gate summary.
   - Subscribe to the PR.
   - Send the coordinator the head, the tree, the exact merge order, the recipe (integration, then the tips in order taking ours on report conflicts, then check out the 4 report files from the head and commit) and the gate summary.
6. **Green.** When CI is green (65 success and 1 skipped "Fast PR comparison") and `test_spark_nullable` shows PASSED in both "Compare DuckDB (spark, base)" job logs, send "green <sha>".
7. **After landing.** Close the PR, merge integration into the branch and push.

## Rules

- Push only to `claude/parity-p6-engine-limits`. Never force-push or rebase.
- Never skip tests, widen tolerances or hide regressions.
- Trials are kept free of report files, so a gate's diff is product-only. Assembly always starts from the landed integration.
