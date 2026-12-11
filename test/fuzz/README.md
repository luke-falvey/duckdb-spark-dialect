# Fuzzing the Spark dialects

The case files in `test/cases/` check behaviour someone thought of. The tools here look for what nobody wrote
down: crashes, hangs and internal errors on odd input, wrong results on generated queries, SQL that
`spark_strict` should reject, and side effects on DuckDB's own dialect. Spark 3.5 is the reference throughout.

| tool | finds | needs Spark |
|---|---|---|
| `mutate.py` | crashes, hangs, `INTERNAL` errors, sanitizer reports | no |
| `args_sweep.py` | wrong results and errors for edge-case arguments of every Spark function | yes |
| `differential.py` | wrong results for generated queries (`gen.py`); strict-mode accept/reject differences; slow parse / plan | yes |
| `parse_budget.py` | exponential parse / plan time on nested input (every SpAtom keyword function and predicate form) | no |
| `isolation.py` | changes to DuckDB's default dialect caused by loading the extension | no |
| `spark_corpus.py` | differences on Spark's own SQL test inputs (a finding source, not a gate) | yes |
| `replay.py` | re-runs `crash_regressions.sql` (and the crash findings of a run) | no |

Setup is as for the tests (see the top-level README): `duckdb==2.0.1`, `pyspark==3.5.*`, Java 17+, and the
extension at `build/spark_dialect.duckdb_extension` or `$SPARK_EXTENSION`.

## Running

```bash
python test/fuzz/replay.py                                     # crash regressions, every dialect
python test/fuzz/mutate.py --seed 1 --budget 20000 --jobs 3    # mutation fuzzing
python test/fuzz/args_sweep.py --seed 1                        # ~14,000 queries, ~10 minutes
python test/fuzz/differential.py --seed 1 --budget 2000        # ~10 queries/s (Spark is the bottleneck)
python test/fuzz/differential.py --seed 1 --budget 2000 --conf-fuzz   # each batch of 100 queries under a random assignment
                                                               # of the emulated semantic settings (recorded in the finding;
                                                               # ansi.enabled included; under a session time zone the fuzz
                                                               # tables are created again and timestamps compare as instants)
python test/fuzz/differential.py --conf "spark.sql.legacy.sizeOfNull=false,spark.sql.mapKeyDedupPolicy=LAST_WIN" --sql-file q.sql
                                                               # replay under fixed settings
python test/fuzz/args_sweep.py --types --emit                  # write test/cases/types/c6_function_args.sql (plan C6):
python test/make_golden.py test/cases/types/c6_function_args.sql   # every slot of every documented example x every type,
python test/fuzz/args_sweep.py --types --record                # summarized in test/golden/signatures.json.gz
python scripts/check_int_parameters.py                         # compare the INT_PARAMETERS table with Spark's answers
python test/fuzz/isolation.py --duckdb-src /path/to/duckdb --budget 300   # or --files test/sql/... to pick files
python test/fuzz/parse_budget.py                               # nested-input timing check, ~1 minute (below)
python test/fuzz/spark_corpus.py fetch && python test/fuzz/spark_corpus.py run
```

With an AddressSanitizer / UBSan build (`-DENABLE_SANITIZER=TRUE -DENABLE_UBSAN=TRUE -DFORCE_ASSERT=1`, shell and
loadable extension built from the same tree), mutation fuzzing also runs batches through the instrumented shell:

```bash
python test/fuzz/mutate.py --budget 0 --shell build-asan/duckdb \
  --shell-extension build-asan/extension/spark_dialect/spark_dialect.duckdb_extension --shell-budget 20000
```

Every run writes `test/fuzz/out/<run>/findings*.jsonl` and `summary.md` (gitignored). A finding records the SQL,
the dialect, the seed, both engines' results, and a `signature` that groups findings with the same cause
(`triage.py <run dir>` re-summarizes a run). The differential runner shrinks a few findings per signature with
`reduce.py` (`reduced_sql`); `reduce.py "<sql>"` shrinks one query by hand.

Everything is reproducible from the seed: the same seed and budget generate the same inputs.

The fuzz tables `t` and `u` are views of VALUES. The Spark oracle excludes `ConvertToLocalRelation`, so it plans them
as tables (the default before round 42 and again from round 43; `--local-relation` keeps the rule, round 42's default).
Both plans are Spark's, and the rule cuts both ways (it can make Spark evaluate less: a filter no row passes leaves an
empty LocalRelation, so a failing constant above it is never folded, seed 9167). A `mismatch`, `duck_error` or
`strict_reject` is therefore run again in Spark under the other setting of the rule; where that result agrees with the
dialect the finding is `local_relation_only` (reported with its count, never gating). A finding gates only when the
dialect disagrees with both of Spark's plans.
`tables_fixture.py` runs the same differential with `t` and `u` as parquet tables in both engines (same arguments);
there Spark has only the table plan, and the nightly `tables` part gates on it (diff and conf-fuzz, budget 16,000 each,
since round 43).

## Outcomes

`compare.py` classifies a query's results in Spark, `spark` and `spark_strict`:

- `mismatch`: both succeed with different rows; `duck_error`: DuckDB errors where Spark succeeds
- `strict_reject`: Spark and `spark` succeed, `spark_strict` errors
- `strict_lenient`: Spark rejects the query at parse / analysis time, `spark_strict` accepts it
- `lenient` / `lenient_runtime`: `spark` accepts what Spark rejects (allowed for the lenient dialect)
- `local_relation_only`: a `mismatch` / `duck_error` / `strict_reject` that Spark under the other
  ConvertToLocalRelation setting does not reproduce (reported, not a failure)
- `crash`, `timeout`, `internal`: never acceptable
- `slow_parse`: parsing or planning the query (not running it) took longer than `--parse-budget` seconds
  (default 1, `0` turns it off) in a dialect; the finding records `stage` (`parse` or `plan`) and both times

## Parse-time budget

An ordered choice re-parses the input an alternative consumed before it failed. When that input can contain the
same alternative again and the rule is not memoized, nesting makes parse time grow as 2^depth (P#1:
`position(position(...), 'x')`). A SQL macro that repeats a parameter does the same to the bound expression.
`parse_budget.py` times statements without running them (`extract_statements` in the dialect, then `con.sql()`
of a single SELECT, which binds but does not execute), in a worker process that is killed after `--hard-timeout`
seconds because the parser does not check for interrupts. `differential.py` uses it for every generated query.

Run standalone, it nests every form in `FORMS` (each SpAtom alternative and keyword function, every predicate,
NOT, CASE, CAST, lambdas, subscripts) 25 levels deep in the operand an alternative parses before it can fail, in
`spark` and `spark_strict`, once as is and once around a syntax error (`form!`: a stray `{` in the innermost level,
so every enclosing level fails; a syntax error inside 48 nested `position(...)` calls took minutes to report while
the valid statement parsed in milliseconds), and reports each over the 1 s budget:

```bash
python test/fuzz/parse_budget.py                         # depth 25, budget 1 s, both dialects
python test/fuzz/parse_budget.py --forms position_comma_first --depth 16 --hard-timeout 60
python test/fuzz/parse_budget.py --list                  # the forms at depth 2
python test/fuzz/parse_budget.py --sql "SELECT ..."      # time one statement
```

`ok` is within budget; `SLOW` is over budget and fails the run; `XSLOW` is over budget and listed in
`KNOWN_SLOW` with its stage and cause; `XPASS` is a `KNOWN_SLOW` form now within budget, which also fails the run:
the change that fixes it removes the entry. Known today: `lambda` (plan: DuckDB's binder, nested lambdas in
DuckDB's own dialect grow the same way). All other forms parse and plan in about 10 ms or less at depth 25. A
macro (src/spark_macros.cpp) that uses a parameter more than once copies a nested argument into every use, so
nesting it grows as k^depth: give such functions a kernel or a body that uses each parameter once.

## When a fuzzer finds something

1. Reduce it (`reduce.py`, or by hand) and fix the extension. Don't change the generator to avoid it.
2. Add the reduced query to `test/cases/fuzz_regressions.sql` and record its Spark result:
   `python test/make_golden.py test/cases/fuzz_regressions.sql`. Crashes, hangs and internal errors go in
   `crash_regressions.sql` instead (no Spark result needed; `-- @upstream <reason>` for DuckDB's own bugs;
   `-- @headroom <KB>` runs the statement in a process whose address space is used up but for that much, for a
   crash that needs a worker that ran out of memory before; `-- @stack <KB>` runs it with that main thread stack
   limit).
3. Run the whole suite in both dialects, then commit the fix with its regression case.

## Known differences

`known_differences.toml` lists the differences that are deliberately not fixed, each with a reason and an example.
An entry matches findings by a `signature` glob, an optional `sql` regular expression and an optional `conf` table of
settings (`conf = { "spark.sql.ansi.enabled" = "true" }`: only findings drawn under those settings by `--conf-fuzz`
match, and `replay.py --known` runs the example under them; an optional `spark_conf` table is set in Spark alone
while the example replays, e.g. to exclude ConvertToLocalRelation as the fuzzers did before round 42, and never takes part in matching); matched findings are reported as `known` and do not fail
a run. A numeric tolerance narrows an entry to mismatches in numbers alone: `rel_tol` bounds the relative difference
of the results, `input_abs_tol` bounds the absolute difference by that fraction of the query's largest numeric literal
(for cancellation noise whose exact result can be 0); `replay.py --known` also fails an example outside its tolerance. Add an entry only when a fix would need a disproportionate amount of
new code, and keep the list short.

## Isolation: the expected catalog footprint

Any extension registers objects, so with it loaded a catalog listing shows its own rows: the schema `spark`
(`information_schema.schemata`, `duckdb_schemas()`), its settings (`spark_ansi_enabled`), its functions and types.
`isolation.py` enumerates that footprint from the loaded connection itself (what `duckdb_schemas()`, `duckdb_settings()`,
`duckdb_functions()` and `duckdb_types()` list there and plain DuckDB does not) and checks it against the expected one:
the schema `spark`, settings named `spark_*`, the 9 aggregates that stay in `main` (`spark_avg`, `spark_avg_exact`,
`spark_mean`, `spark_sum`, `spark_sum_exact`, `spark_try_avg`, `spark_try_avg_exact`, `spark_try_sum`,
`spark_try_sum_exact`: DuckDB 2.0.1 rebinds an exported aggregate state by bare name in `system.main` only), listed by
name, and no type in `main`. Anything else is a `catalog-footprint` finding. It drops the rows holding one of those names from both results of a statement that reads a listing
(`information_schema`, `SHOW`, `DESCRIBE`, `SUMMARIZE`); the rest of the listing is still compared. A count or other
aggregate over a listing cannot be filtered and is skipped (`skipped_catalog_count`). `duckdb_*` table functions and the
`pg_catalog` views stay skipped as a whole: their OIDs shift with every entry an extension registers (round 44; nightly
seed 9168, `test/sql/table_function/information_schema.test`).
