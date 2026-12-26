# Plan: close out Spark 3.5 compatibility, then improve performance

Written 2026-12-06 against `29fdaf0`. This is the top-level plan. It does not replace the detailed handoffs
it builds on: [spark-parity-testing.md](spark-parity-testing.md) (harness, settings, type matrices),
[performance-testing.md](performance-testing.md) (benchmark method) and [../perf-backlog.md](../perf-backlog.md).

Order is fixed: **Part 1 (compatibility) finishes before Part 2 (performance) starts.** Parity work changes
kernels, result types and binding, and the last round of it cost TPC-H about 5% (`docs/PERFORMANCE.md`,
suspect 11). Tuning before the semantics are final would be tuned twice.

## 1. Where things stand

Measured 2026-12-06 at `59124c1` (phase 0 re-baseline): DuckDB v2.0.1 build, `duckdb==2.0.1`, every golden
re-recorded with pyspark 3.5.10 on OpenJDK 17.0.21. Performance and settings rows were not re-measured.

| | state | source |
|---|---|---|
| Differential suite | 0 FAIL, 0 XPASS, 0 stale entries in both dialects under all four configurations (default, ANSI, `America/Los_Angeles`, `allowPrecisionLoss=false`). Default + ANSI (`COVERAGE.md`): `spark_strict` 136,396 PASS and **4,156 XFAIL**; `spark` 118,385 PASS, 14,424 LENIENT, 1,553 XFAIL. All four: `spark_strict` 157,787 PASS, 4,285 XFAIL; `spark` 135,798 PASS, 18,213 LENIENT, 1,638 XFAIL | `COVERAGE.md`, `scripts/dev/run_all_configs.sh` |
| Expected failures | **334 entries** in `test/xfail.toml`, 72 ids | `known_differences.md` |
| Built-in functions | 421 of 438 pass every documented example; the other 17 are operators and cast functions with no examples | `COVERAGE.md` |
| Spark's own SQL tests | inputs at v3.5.10, 242 non-ANSI files, 11,089 statements: **602** DuckDB errors, **190** wrong results, **159** strict leniencies, 2 strict false rejects (`--ansi`, 22 files, 1,268 statements: 22, 1, 15, 0). A finding source, not a gate. Not comparable with the earlier 3,734 / 512 / 156 / 147 / 3: the runner now inlines `--IMPORT` and no longer counts DuckDB's `Count` row of a command as a wrong result | `spark-parity/scoreboard.md` |
| Settings | 478 classified; of 66 semantic ones, **28 rejected** by `SET`, 2 partial (`caseSensitive`, `variable.substitute`) | `test/settings/inventory.toml` |
| Error class agreement (`spark_strict`) | 33,731 of 57,908 (58.2%), report only | `COVERAGE.md` |
| Generated column names | 26,834 of 60,453 statements match (44.4%), report only | `COVERAGE.md` |
| Performance | TPC-H SF1 1.10x native, TPC-DS SF1 1.08x, 104 function pairs 1.15x, **parsing 3.2x** (target 2x, not met) | `docs/PERFORMANCE.md` |

The expected failures fall into six groups. Counts are distinct cases per xfail id, as `scripts/xfail_summary.py`
counts them (4,273 in total, measured as above); the exact, enforced numbers are in `spark-parity/scoreboard.md`.

| group | xfail ids | cases | what is missing |
|---|---|---|---|
| A. Analyzer leniency | `types-open-c1..c16`, `strict-array-function-types`, `foldable-arguments` | 2,602 | `spark_strict` accepts implicit casts Spark's analyzer refuses; foldable-argument rules |
| B. Type identity | `interval-*`, `ntz-*`, `types-interval`, `types-ntz`, `tz-dst-gap-cast` | 668 | one DuckDB `INTERVAL` and one `TIMESTAMP` stand in for several Spark types |
| C. ANSI mode | `ansi-implicit-cast`, `runtime-cast-error`, `runtime-error-other` | 411 | `AnsiTypeCoercion` outside arithmetic and comparisons; missing run-time errors |
| D. Settings | `conf-rejected`, `settings-*` | 315 | 28 rejected settings, 2 partial |
| E. Commands and catalog | `corpus-describe`, `corpus-open` | 146 gated, with the grammar audit's `grammar-*` ids (most of the 602 corpus errors are here, ungated) | `DESCRIBE`, `SHOW`, partitions, catalog metadata |
| F. Engine limits | `regex-lookbehind`, `struct-empty-field-name`, `union-struct-field-names`, `subquery-argument`, `types-struct-field-names`, `elt-*`, `collect-set-*`, `membership-*`, `insert-nested-by-name`, ... | 131 | behaviour DuckDB's engine or extension API does not offer today |

Three doc inconsistencies to fix in phase 0, because they hide which oracle and which engine a claim was
checked against:

- The README and `COVERAGE.md` say goldens come from Spark **3.5.9**; CI records with **3.5.10**.
- The PEG expert says the repository pins DuckDB **v2.0.0**; CI builds **v2.0.1**. `docs/PERFORMANCE.md` was
  measured on `duckdb==2.0.0`.
- TPC-H is 1.10x in the PERFORMANCE summary, 1.12x in the README and 1.16x to 1.18x in PERFORMANCE suspect 11.

## 2. What "full compatibility" means here

A decision is needed (section 7, D1). The plan assumes this definition:

**In scope.** The Spark SQL language as Spark 3.5.10 runs it in one session: every statement the 3.5 grammar
accepts that is meaningful without a cluster, every built-in function, all type coercion (default and ANSI),
every semantic setting, result rows, result types, column names, and for errors the phase, error class and
SQLSTATE.

**Out of scope** (file-based tables and Hive tables were added later, see D1). The DataFrame API, Spark Connect,
Structured Streaming, MLlib, Hive SerDes, JVM UDFs
(`CREATE FUNCTION ... USING JAR`, `ADD JAR`), cluster and execution settings, and error message text beyond the
class. Statements in these areas must raise a named `UNSUPPORTED_FEATURE` error in both dialects, never
succeed with a different meaning.

**Decided by Spark's own behaviour, not left open** (Spark expert review, checked at `v3.5.10`):

- Parameter markers (`?`, `:name`) are bound through DuckDB prepared statements, since Spark binds them only
  through its API. An unbound marker raises `UNBOUND_SQL_PARAMETER`.
- `UPDATE`, `MERGE INTO`, `DELETE` and `CREATE INDEX`: stock Spark 3.5 rejects them on session-catalog tables.
  `spark_strict` must raise Spark's error where DuckDB would succeed. D1 asks whether the lenient dialect keeps
  DuckDB's behaviour.
- File-based tables (`USING parquet | csv | json ... LOCATION`, `LOAD DATA`, `INSERT OVERWRITE DIRECTORY`,
  `CREATE TEMPORARY VIEW ... USING`), script `TRANSFORM`, and `reflect` / `java_method`: see D1.
- Results that depend on Spark's partition layout cannot be equal by construction: `rand(seed)`, `shuffle`,
  `TABLESAMPLE ... REPEATABLE`, `monotonically_increasing_id`, `spark_partition_id`. They are compared for
  type and distribution only and go on the residual list as a class.
- `global_temp`, `spark_catalog` and namespace commands are in scope (phase 5). JDK-dependent locale and
  Unicode behaviour (`upper` / `lower` / `initcap`, `format_number`) is in scope and gets its own sweep in
  phase 6. Errors that depend on Spark's optimizer (a pruned `raise_error`, folding at optimize time) are
  ruled on case by case by the Spark expert.

**Done means:**

1. `test/xfail.toml` is empty, or holds only entries on a signed-off *residual list*: each names a DuckDB
   upstream issue that blocks it, and is approved by both experts and by the maintainer.
2. All 264 Spark `sql-tests` inputs are gates (today 54 are promoted), with the same rule.
3. Column names and `spark_strict` error classes are gated at 100%, not reported.
4. `differential.py --conf-fuzz` and `args_sweep.py --types` run a nightly budget for seven consecutive nights
   with no new finding.
5. The README "Limitations" section is the residual list and nothing else.

## 3. How work is judged

The branch carries two reviewers in `.github/agents/`:

- **Spark 3.5 Expert**: rules on what Spark 3.5.10 does. Evidence order: live `pyspark==3.5.10` run, then the
  golden files in the Spark source at `v3.5.10`, then source reading.
- **DuckDB PEG Parser Expert**: rules on grammar, tokenizer and transformer changes.

Rules for every change in this plan:

1. A behaviour claim is settled by the Spark expert **before** code is written. Its verdict and evidence go in
   the PR description. A golden recording alone is not enough where the case depends on partitioning,
   constant folding or optimizer rules: the expert states whether a real cluster would agree.
2. Any change to `src/spark_grammar.cpp` or `src/spark_tokenizer.cpp` gets a PEG expert review and an
   interleaved `bench/parse_bench.py` number. Parse time must not grow in Part 1.
3. An xfail entry is removed only when the case passes in both dialects under every configuration it runs in.
   A new xfail entry needs the Spark expert's agreement that the difference is real and a reason it cannot be
   fixed now.
4. Each phase ends with both experts reading the phase diff against its exit criteria. Their findings are
   fixed or recorded on the residual list before the next phase starts.

Three gaps in the reviewers, fixed in phase 0:

- They are GitHub Copilot agent files. A Claude Code session does not load them as subagents. Mirror them to
  `.claude/agents/` (same text, Claude frontmatter) so every session can call them.
- There is **no DuckDB engine expert**. Groups A, B and F and all of Part 2 are binder, type system, optimizer
  and execution work, which the PEG expert does not cover. Add a third agent for DuckDB v2.0.1 internals:
  binder, `LogicalType` aliases, function binding and statistics propagation, aggregate state export,
  optimizer rules, vector execution.
- The PEG expert's version pin is stale (v2.0.0).

## 4. Part 1: compatibility

Phases run in this order. Sizes are estimates in agent sessions of focused work (S: 1 to 3, M: 4 to 10,
L: 10 to 25, XL: more), to be corrected after phase 0.

### Phase 0: re-baseline and tooling (S)

- Build against DuckDB v2.0.1. Run the full suite in both dialects under every CI and nightly configuration.
- Re-record every golden with Spark 3.5.10 and Java 17. Fix whatever moves.
- Re-run `spark_corpus.py run` and all fuzzers. Refresh the numbers in section 1.
- Add a **scoreboard**: one generated file with the count per group A to F, corpus errors, name match and
  error class match. CI fails if any count rises. Every later phase is measured by it.
- Fix the three doc inconsistencies. Add the agent mirror and the DuckDB engine expert.
- Audit `SqlBaseParser.g4` at `v3.5.10` rule by rule against the dialect: supported, rejected with a named
  error, or missing. The spot check for this plan found no case for `IDENTIFIER(...)`, parameter markers,
  `ANALYZE TABLE` or `CLUSTERED BY`. The audit output is the work list for phase 5.
- File the upstream DuckDB requests of section 6 now, after trying U8 from the extension. They have the longest lead time.

Exit: scoreboard committed, all goldens from 3.5.10, upstream issues filed.

### Phase 1: type identity for intervals and `TIMESTAMP_NTZ` (L, group B)

First, because every coercion table in phases 2 and 3 depends on which types exist.

- Carry `TIMESTAMP_NTZ` and interval ranges inside nested type strings (`ARRAY<TIMESTAMP_NTZ>`, `from_json`
  schemas). Removes `types-ntz` and part of `ntz-values`.
- Make the dialect's casts known to subquery planning (`TIMESTAMP IN (SELECT <NTZ>)`).
- **Decide the table-metadata store here.** The interval-range record, `CHAR` / `VARCHAR` lengths, column
  defaults, provider and table properties all need a place DuckDB's catalog does not have. Phase 2's store
  assignment matrix (`c7`) and phases 4 and 5 read from it, so it is designed once, now.
- Keep the interval range of a table column. DuckDB serializes a column type's alias, and `TIMESTAMP_NTZ`
  already keeps its alias through storage that way. Intervals lose their range only because this project
  stores plain `INTERVAL` on purpose, so that a database file opens without the extension
  (`test/interval_storage_check.py`). Storing the alias type is the fix; it needs decision D6, not an upstream
  change. A side record read by the pre-bind pass is the fallback: it does not see view bodies and costs
  pushdown.
- Close `interval-typing` (434 cases): accept and reject the operations and casts Spark does, per range.
- `tz-dst-gap-cast`, then `spark.sql.timestampType` and `spark.sql.legacy.interval.enabled`, which both depend
  on the above.

Exit: zero cases in group B (given D6).

### Phase 2: analyzer parity in `spark_strict` (XL, group A)

The largest group, and one mechanism: Spark's `TypeCoercion` rules and each function's `inputTypes` decide what
is accepted. Today the strict dialect checks this case by case.

- Build one table-driven check from Spark's source (extend `scripts/gen_arg_type_rules.py`): per function and
  argument slot, the accepted type classes and the implicit cast applied. Apply it in the pre-bind pass, so the
  error is raised at analysis time with Spark's class.
- `types-open-c6` (1,524) is function arguments, `c5` common types, `c11` boolean contexts, `c7` store
  assignment, `c14` equality and ordering. Work the matrices in that order. Each has a generator, so progress
  is the scoreboard.
- Foldable arguments (`foldable-arguments`, 174): in Spark `foldable` is a structural property of each
  expression class, not the result of optimizer folding. Generate the property per expression from Spark's
  source and evaluate foldable arguments at analysis time; reject the rest.
- `strict-array-function-types`, struct field name rules in `UNION` and `IN`.

Exit: zero cases in group A; the 147 strict leniencies of the Spark corpus are zero.

### Phase 3: ANSI mode (M to L, group C)

- `AnsiTypeCoercion` everywhere, reusing phase 2's table with the ANSI rule set: set operations, function
  arguments, `IN`, `CASE`.
- Missing run-time errors: malformed and out-of-range casts (explicit and implicit), casts to interval types,
  missing map keys, overflow in `avg`, `pmod` and date and timestamp arithmetic, `to_date` and `to_timestamp`
  without a pattern.
- Promote all 22 ANSI corpus files to gates.

Exit: zero cases in group C.

### Phase 4: settings (M, group D)

Of the 28 rejected settings:

- **Implementable now** (16; the Spark expert confirmed each is a self-contained switch):
  `legacy.lpadRpadAlwaysReturnString`, `legacy.exponentLiteralAsDecimal.enabled`,
  `legacy.integerGroupingId`, `legacy.parser.havingWithoutGroupByAsWhere`, `legacy.percentileDiscCalculation`,
  `legacy.allowNegativeScaleOfDecimal`, `legacy.createEmptyCollectionUsingStringType`,
  `legacy.literal.pickMinimumPrecision`, `legacy.histogramNumericPropagateInputType`,
  `legacy.fromDayTimeString.enabled`, `legacy.allowNullComparisonResultInArraySort`,
  `legacy.typeCoercion.datetimeToString.enabled`, `json.enablePartialResults`, `columnNameOfCorruptRecord`
  (for `from_json` / `from_csv`), `view.maxNestedViewDepth`, and `legacy.storeAnalyzedPlanForView`, which is
  observable in one session: a view over a temporary view that is later replaced reads the old definition
  when the setting is true.
- **Needs the metadata store of phase 1**: `defaultColumn.*`, `legacy.charVarcharAsString`.
- **With phase 7**: `stableDerivedColumnAlias.enabled` (it only swaps the alias generator).
- **Hard**: `crossJoin.enabled`. Spark checks for cartesian products after predicate pushdown, join reordering
  and empty-relation propagation, so the check needs DuckDB's optimized plan and a rule for where the two
  optimizers differ. Likely a residual-list entry.
- **After phase 1**: `timestampType`, `legacy.interval.enabled`.
- **After phase 5** (need partitions and table properties): `legacy.keepPartitionSpecAsStringLiteral`,
  `legacy.parseNullPartitionSpecAsStringLiteral`, `sources.partitionOverwriteMode`, `legacy.notReserveProperties`.
- **Blocked on DuckDB**: `variable.substitute` outside string literals and the rest of
  `ansi.doubleQuotedIdentifiers` (U1), `caseSensitive` for names that differ only in case (U2),
  `parser.quotedRegexColumnNames` (needs the regex engine of phase 6).

Exit: `conf-rejected` only for settings on the residual list.

### Phase 5: statements, commands and the Spark corpus (L, group E)

- Work the grammar audit of phase 0: implement or name-reject every rule.
- Catalog commands with Spark's output shape: `DESCRIBE [EXTENDED | FORMATTED]`, `DESC FUNCTION`,
  `SHOW CREATE TABLE`, `SHOW TABLES / COLUMNS / FUNCTIONS / TBLPROPERTIES / PARTITIONS`,
  `ALTER TABLE ... CHANGE COLUMN`. Needs a place to keep Spark metadata DuckDB's catalog has no field for
  (provider, properties, `CHAR` lengths, partition columns). Decide the store with the DuckDB expert.
- Partitioned tables: static partition `INSERT`, partition specs.
- Promote the remaining 210 corpus files. Each becomes a gate with zero failures or residual-list entries.

Exit: corpus numbers 0 / 0 / 0 / 0 outside the residual list.

### Phase 6: engine limits (L, group F)

Each item is small in case count and large in mechanism. Do them last so the bulk is not held up.

- **Java regular expressions.** RE2 has no lookbehind, possessive quantifiers or backreferences. Vendor a
  backtracking engine with Java-compatible syntax behind the existing RE2 fast path. Also unblocks
  `quotedRegexColumnNames`. Needs a licence and binary-size decision (D4).
- **Regex error classes** (`error-class-regex-pattern`, done). Spark expert ruling (3.5.10, reproduced on
  PySpark): `regexp_extract`, `regexp_extract_all`, `regexp_replace` and `regexp_instr` wrap a pattern that
  does not compile as `INVALID_PARAMETER_VALUE.PATTERN` in every mode. `split` never wraps it (a bare
  `PatternSyntaxException`). `rlike` / `regexp` / `regexp_like` wrap it only when the `RLike` node is
  interpreted:
  - by constant folding;
  - by `ConvertToLocalRelation` (a projection over `VALUES`);
  - by the codegen-to-interpreter fallback, which a foldable bad pattern triggers in a projection that is not
    whole-stage compiled, as with a lambda in the subject.

  Generated code throws the bare exception. The dialect raises the bare exception when the pattern contains a
  lambda function and the query does not read from `VALUES`. The grammar flags the call, because the binder can
  fold the lambda away, and the semantics pass clears the flag over `VALUES`. Otherwise the dialect raises
  PATTERN. A column pattern is checked row by row: `rlike_value` (a NULL subject is NULL) and, for
  `regexp_instr`, `regex_pattern_value`.

  Residual, not covered by the corpus and depending on the physical plan: under whole-stage codegen (a column
  from a table or `range`, not `VALUES`), Spark's `rlike` with a bad column pattern, or with a bad literal
  pattern and a computed subject, is the bare exception; the dialect raises PATTERN.
- **Lambdas**: struct field names in lambda results, scalar subqueries in lambda bodies.
- **Lazy evaluation**: `elt`, map membership (`membership-*`), the left-NULL guard around right subqueries.
- **`collect_set`** as a real aggregate (`DISTINCT`, `FILTER`, `OVER`, calendar intervals).
- **Approximate aggregates.** `approx_count_distinct` is deterministic in Spark for any partitioning
  (register-wise max over `XxHash64`), so port HyperLogLog++ and gate on equality. `percentile_approx` is
  partition- and order-dependent beyond about 5,000 rows at the default accuracy, and `histogram_numeric` even
  for tiny inputs. For those two, port the algorithms and gate on equality only inside the exact range;
  elsewhere equality could only mean "equal to the golden's partitioning", which is not a property of Spark.
- **`array_sort` with a comparator**: Spark calls `java.util.Arrays.sort`, which is TimSort. Port it,
  including the "Comparison method violates its general contract" error Java raises for some inconsistent
  comparators. This also removes the O(n²) path listed in the performance backlog.
- **JDK locale and Unicode sweep**: case mapping and number formatting against Java 17's tables.
- **Structs**: empty field names (U4). By-position matching in `UNION` and `IN`: probe the types with a
  scratch binder before binding, as `src/spark_semantics.cpp` already does for `caseSensitive`, and add
  explicit casts; the cost is a second bind of those statements. By-name matching of nested fields in `INSERT`
  with a column list: the pre-bind pass already visits `INSERT` statements and can read the column list there.
- `-0.0` map keys, `NULL` map keys that Spark's optimizer folds away, date arithmetic past DuckDB's range.

Exit: every remaining entry is on the residual list with an upstream issue.

### Phase 7: names and error classes (M; can run beside phases 2 to 6)

- Generated column names: 43.9% to 100%, then gate. Spark derives the name from the analyzed expression, so
  this reuses phase 2's knowledge of default arguments and implicit casts.
- Error classes in `spark_strict`: 57.5% to 100%, then gate. Add SQLSTATE to the comparison.
- The Python relation API (`con.sql()`) binds through a path that runs neither the rebind hook nor the
  pre-bind pass (U7). Checked in phase 0 (`test/relation_api_check.py`, in CI): the pre-bind settings
  (`groupByOrdinal`, `orderByOrdinal`, `groupByAliases`) do apply through `con.sql()`, `con.query()` and
  `duckdb.sql()`; the rebind hook does not, so a strict type error there lacks Spark's class
  (`SELECT sum(array(1))`, three expected failures in that check).

### Phase 8: sign-off (S)

Both experts review the whole residual list. Seven clean nightly fuzz runs: by the owner's decision of 2026-12-08,
seven parallel `nightly.yml` runs with seven different seeds on the final commit, all clean, replace seven
consecutive nights (the freeze checklist is in [spark-parity/signoff.md](spark-parity/signoff.md)). README "Limitations" rewritten
from the residual list. Tag the commit: Part 2 measures against it.

**Gate result (2026-12-24): passed** on `88c71e8d`, second round, under the owner's sign-off rule of 2026-12-23 (wrong
results, crashes and internal errors fail it). Seeds 9201 to 9207: runs 51486613867, 51486639526, 51486664340,
51486690814, 51486719410, 51486746495, 51486772160. Two jobs were red without such a finding (a test worker out of
memory, one statement over the planning budget); details in [spark-parity/signoff.md](spark-parity/signoff.md).

## 5. Part 2: performance

Starts from the Part 1 tag. Method, noise rules and A/B tooling are those of
[performance-testing.md](performance-testing.md): every decision by interleaved `bench/ab.py` with a bootstrap
interval, and the full differential suite after every change. Correctness never trades for speed: a change
that needs a new xfail entry is dropped.

During Part 1 the existing `bench-smoke` CI thresholds stay on, so Part 1 cannot regress catastrophically.

### Phase P0: re-baseline (S)

Re-run every benchmark on the Part 1 tag with `duckdb==2.0.1` and regenerate `PERFORMANCE_RESULTS.md`.
Extend `bench/func_pairs.toml` from 104 pairs to every built-in function (generate from
`test/spark35_functions.txt`), so outliers are found by measurement. Run `bench/plan_diff.py` over all 121
TPC-H and TPC-DS queries and list every query whose plan shape differs from native.

### Phase P1: parsing, 3.2x to at most 2x (L)

The one target missed so far, and 73% of tiny-statement latency. 95% of parse time is in DuckDB's PEG matcher.
The DuckDB review of this plan found that the levers tried so far are spent (the predicate prefix is already
factored, for 0.97x to 1.02x) and that the listed target is not reachable by grammar tuning alone. The order
is therefore:

1. **FIRST sets and list chains for dialect grammars (U8).** DuckDB's own grammar is compiled with
   `ComputeFirstSets` and `MatcherAllocator::InitializeListChains`; the `DialectExtension` path calls neither,
   so the Spark grammar is matched with no first-token pruning. Both functions are public. Try calling them
   from a `CreateMatcherFactory` override first; if that does not work from an extension, it is an upstream
   request. This is the only lever that could plausibly reach 2x, and it is untested: measure before
   committing to the target. **Done, from the extension (`SparkMatcherFactory`): 3.8x to 1.9x, so steps 2 to 4
   were not needed.**
2. **Packrat memoization of the Spark rules** that are re-entered at the same token
   (`MatcherFactory::AddPackratMemoizedRule`, unused today).
3. Order `SpAtom` alternatives by frequency over the case corpus (small).
4. Tokenizer passes merged into one (at most 5%).

Removing the second parse that the two lexer settings need (U1) helps only sessions that turn them on. Each
step is reviewed by the PEG expert. If steps 1 and 2 do not reach 2x, the target is restated with the measured
floor.

### Phase P2: plan quality (M)

Usually worth more than kernel work, because one lost pushdown costs more than any kernel.

- Statistics propagation. The dispatchers are rewritten away at bind time, so statistics belong on the
  kernels they bind to. Today only the ANSI integral arithmetic kernels have a statistics callback
  (`src/spark_functions.cpp`); the default-mode kernels, casts and the rest have none. Add
  `SetStatisticsCallback` to every kernel where min / max carry through, and the filter-prune callback so zone
  maps work for `kernel(column) <op> constant` filters.
- Second fallibility audit, after Part 1 added run-time errors: a kernel that cannot raise for its bound
  arguments must not be marked fallible.
- TPC-H Q10 and Q11: choose aggregate state export by cost, not always (today +13 to 22%).
- TPC-DS Q02 (1.6x) and Q44 (1.46x).

### Phase P3: kernels (L)

In order of end-to-end weight:

1. Decimals: `sum` / `avg` state width chosen from input precision at bind time; TPC-H Q01 (2.1x);
   `add_decimal_wide` (2.0x).
2. Datetime patterns: compile a Java pattern once into a step program. `to_timestamp` 2.2x, `date_format`
   1.9x, `unix_timestamp` 1.8x, string to date cast 1.8x, the date bucketing workload 1.41x.
3. JSON: `get_json_object` 1.85x, `to_json` of nested types (still the `Value` path), `from_json`.
4. Arrays and lambdas: `aggregate` 1.9x, `explode` 1.65x, `split` 1.8x.
5. Whatever P0's full pair coverage finds above 1.5x.

### Phase P4: latency and scale (M)

- `LOAD` takes 40 ms: register functions lazily.
- Tiny statements (1.55x): follows P1, then profile dispatcher binding.
- TPC-H and TPC-DS at SF10 and SF100, larger than memory, 16 and more threads. Not run so far.

### Targets

| measure | today | target |
|---|---|---|
| Parsing | 3.2x | ≤ 2.0x |
| TPC-H SF1 geomean / worst query | 1.10x / 2.1x | ≤ 1.05x / ≤ 1.5x |
| TPC-DS SF1 geomean / worst query | 1.08x / 1.6x | ≤ 1.05x / ≤ 1.3x |
| Function pairs, all built-ins | 1.15x over 104 | ≤ 1.15x over all, none above 2x unexplained |
| Tiny statements | 1.55x | ≤ 1.3x |
| SF10 / SF100 | not measured | geomean within 5% of the SF1 ratio |

A ratio that stays above target because Spark's semantics cost more (128-bit decimal results, HALF_UP
rescaling) is recorded with the Spark expert's confirmation that the semantics are required.

## 6. Upstream DuckDB dependencies

These cannot be finished inside an extension on DuckDB v2.0.1. Each needs an upstream change, a patched DuckDB
(D2), or a place on the residual list.

| id | need | unblocks |
|---|---|---|
| U1 | the dialect tokenizer (or a pre-parse hook) can read the `ClientContext`, and input is tokenized per statement, not once for a whole multi-statement string | `variable.substitute` outside literals, `doubleQuotedIdentifiers`, no second parse |
| U2 | case-sensitive identifier resolution in the binder (its name maps are case-insensitive) | `caseSensitive=true` |
| U4 | struct fields with empty names (an all-unnamed struct becomes a tuple) | `struct-empty-field-name` |
| U7 | the relation bind path runs `OnPlanningError` and the planner extension's pre-bind function | strict error classes and pre-bind settings from `con.sql()` |
| U8 | FIRST sets and list chains computed for dialect grammars, if it cannot be done from the extension (it can: not needed) | parsing at 2x |
| U9 | a zero-length identifier as a column name or alias (tokenizer and binder) | `duckdb-zero-length-identifier` |
| U10 | a MAP whose floating-point keys are unique by bitwise equality (0.0 and -0.0 both kept) | `map-float-signed-zero-keys` |
| U11 | RANGE frames: a bound behind the current row is an empty frame, a NULL bound sorts like a NULL key | `range-frame-bounds` |
| U12 | duplicate column names of a derived table kept (ambiguous only when referenced) | `in-multiple-columns` case 8 |
| U13 | STRUCT field names may repeat (first match on lookup) | `duckdb-struct-duplicate-field-names` |
| U14 | the TIMESTAMP infinity sentinels as ordinary values | `timestamp-extreme-instants` |
| U15 | DECIMAL with a negative scale (and its arithmetic result types) | `spark.sql.legacy.allowNegativeScaleOfDecimal` |
| U16 | a star / COLUMNS expansion of zero columns and a zero-column result | `duckdb-zero-column-result` (`quotedRegexColumnNames`) |
| U22 | the Python relation API parses its generated SQL with the dialect, not the default grammar (U7 family; see also U18) | none (worked around by D9 option (a); trade-off in `known_differences.md`) |

Issue drafts for U1, U2, U4, U9 to U16 and U22 are in `docs/plans/spark-parity/upstream_drafts.md`; every group F id, with its ruling, is in `docs/plans/spark-parity/engine_limits.md`. Reviewed against the v2.0.1
source by the DuckDB expert. Three items of the first draft were removed because
they are solvable in the extension: the interval range of stored columns (D6), by-position struct matching and
the `INSERT` column list (both phase 6). The two boolean lexer settings of U1 could also be done today as
extra sibling dialects, at the price of more compiled grammars and visible dialect names; not planned.

## 7. Access and decisions needed

Checked from this cloud session on 2026-12-06.

**Works today, nothing needed:** cloning `duckdb/duckdb` and `apache/spark` at their tags; PyPI
(`duckdb==2.0.1`, `pyspark==3.5.10`); Maven Central; `archive.apache.org`. The edit-test loop against committed
goldens runs here.

**Access to add:**

| # | what | why | without it |
|---|---|---|---|
| A1 | A cloud environment with a setup script: `openjdk-17-jdk-headless`, `ccache`, the Python packages, a DuckDB v2.0.1 checkout and build | The container has Java 21 only. Goldens and the JDK-derived tables (`scripts/GenJdk17Fold.java`, `gen_zone_names.py`) must come from Java 17. A fresh session otherwise rebuilds DuckDB from nothing | every session spends its first half hour on setup; goldens recorded on Java 21 risk time zone and locale drift |
| A2 | Network: `extensions.duckdb.org` | `INSTALL tpch` / `tpcds` for the benchmarks (blocked: proxy 403) | build both extensions from the DuckDB tree instead; works, slower |
| A3 | Network: `issues.apache.org`, `spark.apache.org` | the Spark expert's JIRA and release-note lookups (blocked) | the expert relies on source and live runs only; acceptable |
| A4 | GitHub: a fork of `duckdb/duckdb` this session can push to, or the maintainer files the section 6 items | this session's GitHub scope is `luke-falvey/duckdb-spark-dialect` only | the five upstream items stay on the residual list |
| A5 | A dedicated benchmark machine: 16+ cores, 64+ GB, nothing else running, `perf` usable | this container has 4 vCPU and 15 GB, single runs are good to ±10 to 15%, and `perf` is not installed | Part 2 phases P0 to P3 are possible here with A/B runs; P4 (SF10+, thread scaling) is not |
| A6 | Permission to trigger and read the weekly live-oracle workflow (`workflow_dispatch`) | the full matrix with a live Spark recording is too long for one session | wait for the weekly run |

**Decisions for the maintainer:**

- **D1. Scope.** Is section 2 the right definition of "full"? In particular:
  - Are catalog commands (`DESCRIBE FORMATTED`, `SHOW CREATE TABLE`) and partitioned tables in, and is error
    message text out?
  - Are file-based tables in (`USING parquet ... LOCATION`, with Spark's options, schema inference and Parquet
    datetime rebase)? This is a large area that no test covers today. The plan assumes **out**, with a named
    error, until you say otherwise. **Changed on 26 December 2026: in** (Parquet, CSV, JSON, text, writing files and
    Hive tables; Parquet reads are done, see README "Files"). JVM UDFs and script `TRANSFORM` stay out.
  - Should the lenient `spark` dialect keep DuckDB's `UPDATE` / `MERGE` / `DELETE` where Spark 3.5 raises an
    error? The plan assumes yes; `spark_strict` raises.
- **D2. Patched DuckDB.** May the extension require a patched DuckDB build for the section 6 items while upstream decides,
  or must it always load into stock `duckdb==2.0.1`? This decides whether "full" can be reached without
  upstream.
- **D3. DuckDB version.** Stay on v2.0.1 through Part 1, or follow new releases? A newer release may deliver
  some of the section 6 items and parser speed, at the price of a port.
- **D4. Regex engine.** Is vendoring a second regular expression engine acceptable (licence, binary size)?
- **D5. Approximate aggregates.** Is "within the documented error" enough for `percentile_approx` and
  `histogram_numeric` outside their exact range? Spark's own result there depends on partitioning, so the plan
  assumes yes.
- **D6. Interval storage.** May tables store Spark's interval ranges as alias types? It closes the largest
  type-identity gap without upstream help, but a database file with such a column then needs the extension
  loaded to read it. Today the project deliberately stores plain `INTERVAL` to avoid that.

Added by the phase 8 audit ([spark-parity/signoff.md](spark-parity/signoff.md)):

- **D7. Spark defects in `spark_strict`.** Spark 3.5.10 sometimes fails with an exception that has no error class,
  or with `INTERNAL_ERROR`, deterministically and with a trigger the source enumerates. Examples: `get` /
  `schema_of_*` of a wrong type, a short `aes_decrypt` input, a window function inside a generator,
  `to_timestamp(<number>, <format>)`, `range(nvl(...))`, a subquery in `VALUES`. Should `spark_strict` reproduce
  that outcome, as it already does for SPARK-47070, or raise the class Spark intends? 159 cases. The Spark expert recommends reproducing it, in
  strict only.
- **D8. Default-plan results.** Some results are deterministic under Spark's default configuration but come from
  its physical plan or sorter: the order of `-0.0` / `0.0` ties, and parquet file sizes and `transient_lastDdlTime`,
  which Spark's own test suite masks. Emulate them, or mask them in the harness?
- **D9. `spark_strict` and the Python relation API.** duckdb-python writes the user's names double-quoted, so
  `set_alias`, `join` and `from_df` fail in `spark_strict`. Document it, special-case the relation layer's
  statement shapes, or file it against duckdb-python (U18)?

- **D10. A decimal sum beside one DISTINCT.** A decimal `sum` / `avg` beside one DISTINCT column set of an ungrouped
  aggregate: Spark sums per distinct key first, checked on every row (ARITHMETIC_OVERFLOW / NULL), then adds the
  partials exactly (NUMERIC_VALUE_OUT_OF_RANGE), which is deterministic for each input. Emulating it with a keyed
  aggregate (reference `c59daa5`) is 6 to 38 times slower and holds every key in memory; Spark's two-stage plan is a
  large rewrite. Emulate it, or keep the residual `decimal-sum-distinct-one-distinct-plan`? (From phase 6; details in
  [spark-parity/signoff.md](spark-parity/signoff.md).)

- **D11. Leniency of the `spark` dialect.** Should the lenient dialect reject what Spark's analyzer rejects? The
  README promises leniency (implicit casts, DuckDB functions and syntax). An unconfirmed coordinator ruling says it
  should reject what Spark rejects. 8,144 statements of the differential run are affected, in tiers: semantic 395,
  function argument types 3,082, casts / DuckDB syntax 4,511, other 156; a short list of them actively mislead a Spark
  user. Options: keep the leniency, reject tier 1, reject tiers 1 and 2, or full parity; each may add the misleading
  shortlist. No lenient rejection is added until this is decided (phase 2c, `spark-parity/lenient_gaps.md`).

**Decided by the owner (2026-12-08, relayed by the coordinator):**

| # | decision | follow-up |
|---|---|---|
| D1 | scope as this plan assumes: file-based tables raise a named error; the lenient dialect keeps DuckDB's `UPDATE` / `MERGE` / `DELETE` | `grammar-out-of-scope`, `grammar-lenient-dml` are accepted residuals |
| D2 | stock DuckDB only | engine limits stay residuals until upstream |
| D3 | stay on v2.0.1 until sign-off, then port | |
| D4 | no second regex engine | the regex ids are accepted residuals |
| D5 | "within the documented error" is enough | |
| D6 | yes: store interval ranges as alias types | phase 6 session |
| D7 | yes: `spark_strict` reproduces deterministic Spark defects (not the plan-dependent join-condition one) | phase 7 session |
| D8 | accepted residual (11 cases): Spark's own suite does not mask them; the harness applies only Spark's two masks | phase 2c (`float-signed-zero-ties`, `parquet-file-statistics`) |
| D9 | a known difference, with upstream U22 | |
| D10 | parked (reference PR #56) | |
| D11 | the boundary approved by the owner: the lenient dialect raises Spark's class for: ambiguous names; case-insensitive duplicate CTAS / view columns; LATERAL with NATURAL / USING; non-constant `ntile` / `nth_value` arguments; a non-integer or NULL LIMIT / OFFSET; BOOLEAN for a numeric parameter (an IN subquery included); ARRAY / MAP / STRUCT / INTERVAL where text, binary or a number is required (shape rule); mixed-type `greatest` / `least` / `if` / CASE / `coalesce`; non-boolean WHERE / ON / FILTER / AND-OR / CASE WHEN / NOT / `if` / lambda conditions; non-date arguments to DATE / TIMESTAMP-only parameters (shape rule). About 1,930 corpus statements; everything else stays lenient by design. Phase 2c implements it (`spark-parity/lenient_gaps.md`); rejections already landed stay | phase 2c |

The README's Limitations section follows as each assigned item lands.

## 8. Review record

This plan was reviewed on 2026-12-06 by the two expert agents of section 3, each against source (Spark
`v3.5.10`, DuckDB `v2.0.1`); neither ran code. Their corrections are applied above. The main ones:

- Spark expert: scope rulings for DML, parameter markers and partition-dependent results; `crossJoin.enabled`
  moved to hard, three settings moved to later phases, `legacy.storeAnalyzedPlanForView` ruled observable;
  `percentile_approx` and `histogram_numeric` are partition-dependent in Spark itself; the metadata store
  moved to phase 1; foldability is structural.
- DuckDB expert: three upstream items were solvable in the extension; the parsing levers of the first draft
  were spent or small and the first-set gap (U8) was missing; statistics belong on kernels, and almost none
  have them.
