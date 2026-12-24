# Phase 8 sign-off: audit of the residual list

Audit of every id left in `test/xfail.toml` against plan phase 8
([full-parity-then-performance.md](../full-parity-then-performance.md), sections 2 to 4). Written 2026-12-08 on the
integration branch at `d6a1e7b` (740 cases, 41 ids). The two ids that phase 2c added at `014e391` were then audited the same way, and the counts below are those of the merged base (747 cases, 44 ids), DuckDB v2.0.1, pyspark 3.5.10 on OpenJDK 17.0.21.

**Sign-off passed on 2026-12-24**, on `88c71e8d` (round 2 under "Nightly fuzz status"). The tables below are the audit
of 2026-12-08, kept as the record of each ruling. At sign-off 26 ids with 201 cases were left, all accepted residuals:
[scoreboard.md](scoreboard.md) counts them and [known_differences.md](known_differences.md) lists them.

## Method

The audit ran six expert reviews, each from the cases (SQL and Spark's golden), not from the recorded ruling:

| reviewer | ids | evidence |
|---|---|---|
| Spark 3.5 expert, three runs | every id (error classes and Spark defects; partition- and plan-dependent ids; engine and grammar ids) | live pyspark 3.5.10 / Java 17. Partition-dependent claims were tested under `local[1]`, `local[2]` and `local[4]` × AQE on / off × `shuffle.partitions` 200 / 1 / 3 × ANSI on / off. Then Spark source at `v3.5.10`, and `branch-4.0` / `branch-4.1` / `master` for "fixed in" |
| DuckDB engine expert, two runs | engine limits: names and structs; types, binder and errors | DuckDB v2.0.1 source and stock `duckdb==2.0.1` runs; asked to find any extension hook before calling an id impossible |
| PEG parser expert | grammar, tokenizer and pre-parse ids | DuckDB v2.0.1 parser source and DuckDB's query log of the Python relation API |

Where a finding needed the built extension, the audit checked it on the build of this branch. JIRA could not be
reached (issues.apache.org returns 403 from this environment). A "fixed in" below was read from the branch sources,
and a SPARK-number is given only where an earlier ruling or the source names it.

The ids under the owner's decisions (D1, D4, D6) and the ids other sessions are closing are listed for completeness
and were not audited.

**Classification.**

- **CONFIRMED**: a residual whose recorded kind holds.
- **FIXABLE**: the ruling is wrong, or a workable approach exists. The size is given, in hours of focused work.
- **DECISION**: the id needs an owner decision.

## Summary

| classification | ids | cases |
|---|---:|---:|
| CONFIRMED residual | 15 | 76 |
| FIXABLE (the whole id, or the part named in its row) | 5 | 11 |
| DECISION (D7 / D8 / D10; decided 2026-12-08: D7 assigned, D8 accepted residual, D10 parked) | 8 | 196 |
| owner decision D1 / D4 (accepted residuals since 2026-12-08) and D6 (assigned to phase 6) | 7 | 280 |
| in flight in other sessions (not audited) | 5 | 100 |
| **total** | **40** | **663** |

Counts are those of the integration branch at `dc0fd8d`. Since the audit:

- phase 4b closed `corpus-settings`, `settings-ansi_doubleQuotedIdentifiers` and `settings-caseSensitive`;
- phase 6 closed `duckdb-zero-length-identifier`, `duckdb-lateral-alias-before-outer-reference` and `range-frame-bounds`,
  15 of the 16 `duckdb-derived-duplicate-names` cases, and `float-signed-zero-ties` 599 (2 cases). It added 1
  `struct-empty-field-name` case (`empty_names.sql` 8, `struct(1 AS ``)`: the same engine limit, U4);
- phase 6 (PR #58) moved `decimal-sum-distinct-partitions` 220 / 221 into the new id
  `decimal-sum-distinct-one-distinct-plan` (33 cases, owner decision D10);
- phase 3b closed `from-json-invalid-datetime-pattern`;
- phase 7 reduced the `names-*` ids.

An id that is split across classes is counted once per class, so the ids add up to more than the 38 ids of the
scoreboard. The cases add up to its 663.

The audit changes:

- **Fixed here**, with Spark-recorded regression cases:
  - the lenient `SET hivevar:x` (1 case of `corpus-settings`);
  - a crash the nightly fuzz found in `parse_url`, together with its key semantics (no xfail id).
- **Re-filed**: 4 cases of `corpus-settings`, which never depended on substitution, move to the new id
  `grammar-lenient-dml` (D1).

## Residual table

The "Spark" and "DuckDB" columns give each expert's verdict. The PEG parser expert's verdict appears in the DuckDB
column for grammar ids, marked "PEG:". U-numbers refer to [upstream_drafts.md](upstream_drafts.md).

### Group G: names and error classes

| id | cases | recorded kind | Spark expert (live 3.5.10) | DuckDB / PEG experts | upstream | classification |
|---|---:|---|---|---|---|---|
| `error-class-spark-classcast-defect` | 118 | Spark defect | Confirmed: a deterministic `ClassCastException` at analysis with no error class, with ANSI on or off. **`get`**: `Get` is replaced by `GetArrayItem` (`collectionOperations.scala:2262`), whose `inputTypes` take `AnyDataType` (`complexTypeExtractors.scala:247`), and whose `dataType` casts the child to `ArrayType` (`:255`). It triggers for any non-array first argument with an integral or NULL second argument. **`schema_of_csv` / `schema_of_json`**: `checkInputDataTypes` evaluates the child as `UTF8String` (`csvExpressions.scala:183/186`, `jsonExpressions.scala:794/797`). It triggers for a foldable, non-null, non-string argument. Fixed on `branch-4.1`, still present on `branch-4.0`. The recorded "before its type check" is wrong: `get` has no child type check, and `schema_of_*` fails inside its check | n/a (dialect only) | none | **DECISION D7**: once decided, FIXABLE in spark_strict (2 to 3 h). Reproduce the unclassified analysis error for exactly these trigger sets, and keep `get`'s ordinal DATATYPE_MISMATCH and `schema_of_*`'s UNEXPECTED_NULL / NON_FOLDABLE_INPUT precedence |
| `error-class-spark-unwrapped-jdk` | 18 | Spark defect | Confirmed, deterministic for these cases (case 984's other row decrypts). `new GCMParameterSpec` throws `IllegalArgumentException` (`ExpressionImplUtils.java:167`), and the catch at `:238` takes only `GeneralSecurityException`. Boundaries: GCM input under 12 bytes raises an IAE; 12 to 27 bytes a `ProviderException` (inferred from 12 and 13); CBC under 16 bytes an IAE; ECB is classed. Fixed on `branch-4.1` / `master` | n/a | none | **DECISION D7**: once decided, FIXABLE in strict (about 2 h) |
| `error-class-spark-internal-error` | 4 | Spark defect | **Split.** The 3 `explode` / `posexplode` of an array holding a window function: deterministic INTERNAL_ERROR at analysis (`CheckAnalysis.scala:826`, an unresolved operator). The 1 `array_sort` comparator case (`settings__legacy_allowNullComparisonResultInArraySort.sql` 17): an NPE at `higherOrderFunctions.scala:456`. It is INTERNAL_ERROR only because `ConvertToLocalRelation` evaluates the `VALUES` plan in the optimizer; a `range()` input gives an unclassified job abort. **Plan-dependent** | n/a | none | 3 cases: **DECISION D7**, then FIXABLE (1 to 2 h). 1 case: **CONFIRMED** (plan-dependent; kind corrected) |
| `names-open`, `names-analyzer-type-coercion`, `names-resolution-annotations`, `names-subquery-outer-references`, `error-class-open` | 35 / 38 / 11 / 1 / 60 | open work | in flight (phase 7 / 3b sessions) | | | not audited. Catch-alls: `names-open` and `error-class-open` (in flight) |

### Group F: engine limits, Spark defects, partition- and plan-dependent results

| id | cases | recorded kind | Spark expert | DuckDB / PEG experts | upstream | classification |
|---|---:|---|---|---|---|---|
| `duckdb-zero-length-identifier` | 44 | engine limit | Confirmed genuine, but three naming paths and one error, not one mechanism. **42 cases** (`int('')`, `SELECT ''`, ...): `FunctionRegistry.castAlias` builds an untagged `Cast`, which `usePrettyExpression` drops (`package.scala:95-110`), so the name is the literal's empty text. **Case 7**: the name of a real column ``` `` ```. **Case 79**: PARSE_EMPTY_STATEMENT (`ParseException.withCommand`) | **FIXABLE**, about 1 day (engine). The transformer gives Spark-empty names a private placeholder name. The planner extension's post-bind hook (already used for `SparkResultNames`) then sets the result name to `""`. Nothing after binding rejects or renames an empty name. PEG: the tokenizer side is fixable too (`PushToken` / `IsEmptyQuotedIdentifier` is the only check; mask ``` `` ``` in `PreScan`). Not verified end to end: the Python `description` showing `""` | U9 (corrected, narrowed) | **FIXABLE** (about 1 day; needs the next row's fix for duplicate empty names). Now: **closed by phase 6** (`88d437e`) |
| `duckdb-derived-duplicate-names` | 16 | engine limit | Confirmed. Spark never deduplicates output names. In `types__c18` 44-51 and `user_feedback` 16, the duplicates are top-level join columns, and the derived table is the dialect's own rewrite | **FIXABLE**, names only, 1 to 1.5 days (engine). The renaming happens in `AliasColumnNames` and in `BindCTE` → `QueryResult::DeduplicateColumns`; the top level keeps duplicates. Post-bind: trace each result column to its source and undo only `name_<n>`. For alias lists with duplicates, mark them before binding. A reference `s.x` stays DuckDB-resolved (Spark: AMBIGUOUS_REFERENCE) | U12 (corrected) | **FIXABLE** (1 to 1.5 days). Now: 15 of 16 cases **closed by phase 6**; `join-lateral.sql` 40 is left (FIXABLE) |
| `spark-jvm-identity-hash` | 14 | "partition-dependent" (engine_limits.md) | Confirmed **not reproducible**: 18 different hashes over 6 sessions, and two runs in one session differ. Only the shape `[B@<hex>` is stable. `to_csv` goes through `UnivocityGenerator.scala:90-92`, not `FormatString` | n/a | none | **CONFIRMED** (kind corrected to "not reproducible") |
| `timestamp-extreme-instants` | 12 | engine limit | Confirmed: deterministic, genuine Spark. `Cast.scala:680` `SECONDS.toMicros` saturates. Identical on every master, in UTC and LA, with ANSI on or off | **PARTIAL.** INT64_MAX in UTC is DuckDB's `infinity` sentinel (`timestamp_base.hpp`), and the Python client maps it to `datetime.max`: an engine limit. INT64_MIN west of UTC is a limit of the dialect's own wall-clock design; the only remedy, a TIMESTAMPTZ remap, was rejected for speed (perf-log). **1027 and 1028 under `America/Los_Angeles` are fixable**: saturate in int64 and apply the offset in the dialect's kernel instead of going through a TIMESTAMPTZ infinity (3 to 5 h) | U14 (accurate; note added) | 2 cases **FIXABLE** (3 to 5 h); 10 **CONFIRMED** |
| `spark-defect-to-timestamp-numeric-format` | 11 | Spark defect | Confirmed: deterministic INTERNAL_ERROR at analysis, with ANSI on or off. The cause is `datetimeExpressions.scala:2151`; the check is at `CheckAnalysis.scala:331-332` (not 330). Fixed only on `master`, which casts the number to a string the way the dialect does. `to_timestamp_ltz(n, fmt)` fails the same way | n/a | none | **DECISION D7** (Spark expert leans towards reproducing it in strict; lenient keeps master's semantics) |
| `histogram-numeric-partitions` | 9 | partition-dependent | Confirmed: `local[1]` gives the dialect's merged bins, `local[2]` / `[4]` the golden. AQE has no effect. Source references are correct. Only the type, the total count and bins ≤ nbins hold for every partitioning | n/a | none | **CONFIRMED** (D5 asks whether "within error" is enough) |
| `spark-defect-in-subquery-in-aggregate` | 7 | Spark defect | Confirmed: deterministic `IllegalStateException` (Couldn't find exists#..). `branch-4.0` adds `spark.sql.optimizer.wrapExistsInAggregateFunction` (`subquery.scala:342`), consistent with SPARK-47070 fixed in 4.0.0 (the JIRA itself was not reachable) | n/a | none | **CONFIRMED** (strict reproduces it; lenient returns the intended rows) |
| `parquet-file-statistics` | 7 | not reproducible | Confirmed. The parquet byte counts depend on the writer and the task count (`hr=11`: 684 bytes on `local[1]`, 1330 on `local[2]`); row counts are stable. **Case 54 is a JSON CTAS**: its `numFiles=1, totalSize=15` is stable, and what cannot be reproduced is `transient_lastDdlTime`, a wall-clock value. Spark's own suite masks both (`SQLQueryTestHelper.scala:51-53`) | n/a | none | **CONFIRMED** (reason text corrected). Option for the owner: mask these two values in the harness as Spark's suite does (D8) |
| `float-signed-zero-ties` | 6 | partition-dependent | **Partly wrong.** **599** (`min` / `max`) is always `(NaN, 0.0)`: ties keep the first value seen (`Least.eval`, `arithmetic.scala:1245`), and the merge is ordered, so the result holds for every partitioning. The dialect keeps the last value: checked on this branch, `min` over `(-0.0), (0.0)` gives `0.0` where Spark gives `-0.0`. **600** (window) is always `-0.0` before `0.0`. **595** (ORDER BY) depends on AQE and the partition count, never on the master. The mechanism is the radix sorter's NULL swap (`UnsafeInMemorySorter.insertRecord:243-253`) | n/a | none | **599: closed by phase 6** (2 cases, default + ANSI; a floating-point `min` / `max` that keeps the first of equal values, a few hours with a plan-cost check). **595 / 600: DECISION D8** (emulate the sorter's tie order under the default configuration?) |
| `duckdb-struct-duplicate-field-names` | 6 | engine limit | Confirmed: `CreateNamedStruct.checkInputDataTypes` (`complexTypeCreator.scala:462`) does not check uniqueness. A reference to a duplicated field is AMBIGUOUS_REFERENCE_TO_FIELDS (U13 said "the first field") | **PARTIAL**, 4 to 8 h plus harness work, medium risk. A release build accepts `STRUCT(a, a)` (the check is DEBUG-only), but `::VARCHAR` rejects it, a name lookup returns the first field, and Python's dict collapses the duplicates. A raw `__spark_named_struct` could set the type. It relies on a non-guaranteed invariant, and a DEBUG build would abort | U13 (corrected) | **CONFIRMED** (engine limit: the workaround relies on behaviour DuckDB does not guarantee) |
| `decimal-sum-distinct-partitions` | 5 | plan-dependent | **Partly wrong.** 892 / 211 / 212 vary with AQE and `shuffle.partitions`, never with the master: confirmed. **220 is always NUMERIC_VALUE_OUT_OF_RANGE and 221 always ARITHMETIC_OVERFLOW** in all 54 settings; the logical plan (DISTINCT on `x` versus `y`) fixes where the overflow happens. The recorded mechanism is also wrong: update and merge never throw (`DecimalAddNoOverflowCheck`, `Sum.scala:89-92`). Both classes come from `CheckOverflowInSum` at final evaluation (`decimalExpressions.scala:157-197`): a NULL buffer gives ARITHMETIC, `toPrecision` gives NUMERIC | n/a | none | 892 / 211 / 212: **CONFIRMED**. **220 / 221: FIXABLE.** Checked on this branch: the dialect raises the opposite classes, because it decides by "grouped or not". Spark's class here depends on whether the DISTINCT column is the summed one. 2 to 4 h |
| `spark-defect-range-runtime-replaceable` | 5 | Spark defect | Confirmed, deterministic. `Range.castAndEval` (`basicLogicalOperators.scala:948-956`) evaluates before `RuntimeReplaceable` is replaced. Spark 4.0 raises NON_FOLDABLE_ARGUMENT (SPARK-46818 not verified) | n/a | none | **DECISION D7** (expert leans towards reproducing INTERNAL_ERROR in strict) |
| `strict-routine-before-relation` | 4 | engine limit | Confirmed. `LookupFunctions` (`Analyzer.scala:2078`) does not descend into subqueries | **FIXABLE**, 8 to 12 h (engine). `Binder::BindNode(SelectNode&)` binds FROM first. Defer the parse-time name check for names inside an expression subquery to a marker whose bind raises UNRESOLVED_ROUTINE. Open question for the Spark expert: do CTE bodies count as top level? | U19 **withdrawn** | **FIXABLE** (8 to 12 h) |
| `struct-empty-field-name` | 4 | engine limit | Confirmed (same function as above; an empty name is allowed) | **PARTIAL**, as for duplicates. Only an *all*-empty struct becomes a tuple; a mixed one works in release builds, but `struct_extract(s, '')` rejects it and Arrow output renames the field | U4 (corrected) | **CONFIRMED** (as for duplicates) |
| `range-frame-bounds` | 3 | engine limit | Confirmed genuine. **Text error**: the key is INT (`f_numeric int`), not DECIMAL. The bound is cast to INT (`'NaN'` becomes NULL), and a NULL end bound under NULLS FIRST gives an empty frame | **FIXABLE for these cases**, 12 to 20 h (engine). The cases fail in `BindRangeExpression` (an overflow in the catalog `+`, and "cannot be NULL"). Wrap the window in a CASE with an empty-frame predicate built on the existing `range_offset` pre-bind rewrite. A wrap onto far-away rows stays impossible. Open: Spark's ANSI behaviour (ARITHMETIC_OVERFLOW?) | U11 (corrected, narrowed) | **FIXABLE** (12 to 20 h). Now: **closed by phase 6** (`88d437e`) |
| `central-moment-partitions` | 2 | partition-dependent | Confirmed partition-dependent: `local[2]` (two 2-row partitions) gives 2.5, while `local[1]` and `local[4]` give 2.5000000049670534. The recorded mechanism is wrong: single-row partitions are *not* the exact case. The dialect's 2.5000000055879354 matches **no** Spark partitioning, so its update does not follow CentralMomentAgg even for one partition | n/a | none | **CONFIRMED** for the xfail. New dialect finding: the update formula differs from Spark's sequential one. Fixing it would not close the xfail |
| `duckdb-zero-column-result` | 2 | engine limit | Confirmed (`UnresolvedRegex.expand`, `unresolved.scala:508-515`) | **ENGINE LIMIT confirmed**. `bind_select_node.cpp:552`. `ExpressionExecutor::Execute` asserts a non-empty list, and `DataChunk::DeriveSize` is 0 without columns. `LogicalDummyScan` adds a column, and table functions and Arrow scans need one | U16 (accurate, additions) | **CONFIRMED** |
| `duckdb-lateral-alias-before-outer-reference` | 1 | engine limit | Confirmed genuine. **Text error**: Spark prefers a lateral alias over an outer reference (`Analyzer.scala:1672-1677`). The point is that an item's own alias is not visible to itself (`ColumnResolutionHelper.scala:312-324`) | **FIXABLE**, 4 to 6 h (engine). `SelectBinder::TryResolveAliasReference` throws for a self or forward alias. On exactly that error, `OnPlanningError` renames the alias and binds again. Also needs the duplicate-names fix (names c1, c2, c1, c1) | U17 (rewritten) | **FIXABLE** (4 to 6 h, after `duckdb-derived-duplicate-names`). Now: **closed by phase 6** (`88d437e`) |
| `spark-defect-element-at-ansi-null-index` | 1 | Spark defect | **Kind wrong: plan-dependent.** The nullability bug is real (`complexTypeExtractors.scala:349` ignores `ordinal.nullable`), but the value depends on the plan: `0` from the golden's `VALUES` (`ConvertToLocalRelation`), `3` without it, `3` on a `range()` codegen plan, and `NULL` without codegen | n/a | none | **CONFIRMED** (kind corrected; the dialect keeps NULL) |
| `spark-defect-values-subquery` (added by 2c) | 4 | Spark defect | Confirmed, deterministic at analysis on every master and setting. `ResolveSubquery` (`Analyzer.scala:2538-2556`) has no case for `UnresolvedInlineTable`, so CheckAnalysis checks the raw subquery plan (`CheckAnalysis.scala:382-383` → `checkSubqueryExpression` `:941` → `:1008`). Spark's outcome depends on the subquery's syntax: a subquery reading a table gives TABLE_OR_VIEW_NOT_FOUND (even when the table exists); an unknown column gives UNRESOLVED_COLUMN; any other unresolved node (an unaliased item, a function, a cast, a TVF) gives INTERNAL_ERROR, which is cases 72-75; a subquery already resolved as parsed (`(SELECT 1 AS a)`) gives `INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE`, the dialect's answer (an `IN` gives UNSUPPORTED_IN_EXISTS_SUBQUERY). `branch-4.0` rejects a scalar subquery in VALUES (SCALAR_SUBQUERY_IN_VALUES). The recorded text implied every subquery is INTERNAL_ERROR | n/a | none | **DECISION D7**: once decided, FIXABLE with the four-way rule above |
| `spark-defect-join-condition-correlated-subquery` (added by 2c) | 5 | Spark defect | Confirmed, but the **error is plan-dependent**. Every correlated `EXISTS` / `IN` in an `ON` clause fails, for any join type and setting, but how it fails varies: with codegen, INTERNAL_ERROR "Cannot generate code" (the predicate is pushed into one side); without codegen, a stage failure ("Cannot evaluate expression"); with a broadcast, an `awaitResult` failure; and an unclassified `ClassCastException` while planning when the predicate stays in the join condition (FULL JOIN, or a LEFT JOIN whose subquery reads both sides, not only FULL JOIN as recorded). The optimizer cause is `PullupCorrelatedPredicates` / `RewritePredicateSubquery` ignoring `Join`. Fixed in `branch-4.0` (`decorrelatePredicateSubqueriesInJoinPredicate.enabled`) | n/a | none | **CONFIRMED** (not a D7 candidate; the dialect's standard-semantics result is Spark 4.0's) |
| `regex-lookbehind`, `regex-lookahead-count` | 7 / 1 | decision | not audited (D4) | | | owner decision **D4** |

### Group E: commands and catalog

| id | cases | recorded kind | Spark expert | DuckDB / PEG experts | upstream | classification |
|---|---:|---|---|---|---|---|
| `grammar-out-of-scope` | 71 | decision | not audited (D1) | | | owner decision **D1** |
| `grammar-lenient-dml` (new) | 4 | decision | Spark rejects `UPDATE` / `MERGE INTO` on a v1 table (goldens 13-15, `_LEGACY_ERROR_TEMP_2096`, `UNSUPPORTED_FEATURE.TABLE_OPERATION`); the lenient dialect runs them, so later reads differ | n/a | none | owner decision **D1** (moved out of `corpus-settings`, where it was filed by mistake) |
| `strict-double-quoted-relation` | 3 | engine limit | Confirmed (`SqlBaseParser.g4:1216/1247`) | **LIMIT confirmed** (PEG). duckdb-python 2.0.1's `_relation.py` double-quotes the names the user chose (`con.table("t")` is `SELECT * FROM "t"`, and likewise for `set_alias`, joins, `from_df`, `insert_into`, `create`, `update`). No hook tells them from typed SQL. A shape heuristic would take about 2 h and is brittle. **New finding (checked on this branch)**: in spark_strict, `rel.set_alias(..)`, `rel.join(..)` and `con.from_df(..)` already fail with PARSE_SYNTAX_ERROR, because the strict rule rejects any `AS "x"` | U18 (retargeted to duckdb-python) | **CONFIRMED**. New owner decision **D9** for the relation API breakage |
| `strict-unbound-parameters` | 2 | engine limit | Confirmed (`CheckAnalysis.scala:394`) | **Disputed.** Both experts agree the grammar side is fixable: `:p` → `$p` (PEG, 1 to 2 h). On the error side, the engine expert says FIXABLE (3 to 5 h): `ClientContextState::QueryEnd` receives a mutable `ErrorData` for the `VerifyParameters` failure. The PEG expert says no hook exists. A prototype decides | U21 (reduced) | **FIXABLE, pending a prototype** (4 to 7 h) |
| `table-argument` | 2 | engine limit | Confirmed (`FunctionTableSubqueryArgumentExpression.scala:36`) | **FIXABLE**, 3 to 4 h (PEG). Add `TABLE id / TABLE(id) / TABLE(query)` alternatives (`TABLE` is reserved) to `TableFunctionArguments`, then a marker the pre-bind pass rejects with Spark's class | U20 **withdrawn** | **FIXABLE** (3 to 4 h) |

### Group D: settings

| id | cases | recorded kind | Spark expert | DuckDB / PEG experts | upstream | classification |
|---|---:|---|---|---|---|---|
| `corpus-settings` | 1 (was 6) | U1 | Confirmed: `VariableSubstitution` is on by default. **Case 1** (`SET hivevar:colname`) was a lenient-only bug: the key went to DuckDB's `SET` and failed to parse. **Fixed here.** **Cases 16-19** are the D1 DML cascade (now `grammar-lenient-dml`). **Case 2** (`IDENTIFIER(${colname} \|\| '_1')`) remains. Spark also stores `hivevar:x` under `x`, which neither dialect emulates | **FIXABLE** (PEG, 4 to 6 h). `ParserExtension::parser_override` sees the `ClientContext` before tokenizing, but needs the global setting `allow_parser_override_extension`. Without it, a partial approach: tokenize `${x}` as a placeholder identifier and parse again in `StatementPost` | U1 (reframed) | **closed** by phase 4b (PR #51, `0b725ff`) |
| `settings-caseSensitive` | 2 | U2 | Confirmed (AMBIGUOUS_REFERENCE with `false`; columns `a`, `A` with `true`) | **PARTIAL**, 16 to 30 h (engine): mangle case-variant syntactic names before binding and restore them in the result names. Catalog columns that differ only in case stay impossible (U2) | U2 (accurate) | **closed** by phase 4b (PR #51, `0b725ff`) |
| `conf-rejected` | 1 | engine limit | Confirmed live: `decimal(1,-10)`, `decimal(3,-50)` past 10^38, `'1E+10'` | **ENGINE LIMIT confirmed** (`DecimalTypeInfo`, `IsValidWidthScale`, `TryGetPhysicalType`) | U15 (accurate) | **CONFIRMED** |
| `settings-ansi_doubleQuotedIdentifiers` | 1 | U1 | Confirmed. Note: `doubleQuotedIdentifiers` is effective only with ANSI on (`SQLConf.scala:5160`); the case file sets both | **FIXABLE**, about 3 h (PEG). Turn the existing "pending quoted name" handling (`spark_tokenizer.cpp`, used for `"f"(`) into `"a"."b"` chains in both dialects. The first parse then succeeds, and `StatementPost` parses again with the flag, or raises PARSE_SYNTAX_ERROR when the flag is off | U1 (reframed) | **closed** by phase 4b (PR #51, `0b725ff`) |

### Groups A and B

| id | cases | classification |
|---|---:|---|
| `from-json-invalid-datetime-pattern` | 2 | in flight (phase 3b session) |
| `interval-typing`, `interval-values`, `types-interval` | 176 / 16 / 5 | owner decision **D6** |

## FIXABLE list for the coordinator

The coordinator schedules these: each is larger than an hour, and none is started here. Sizes are the experts'
estimates.

| id | cases | approach | size |
|---|---:|---|---|
| `duckdb-zero-length-identifier` | 44 | placeholder name for Spark-empty names, set back to `""` in post-bind; tokenizer mask for ``` `` ```; case 79's class | about 1 day. Now: **closed by phase 6** (`88d437e`) |
| `duckdb-derived-duplicate-names` | 16 | post-bind: trace result columns and undo `_<n>`; mark alias lists with duplicates before binding | 1 to 1.5 days. Now: 15 of 16 cases **closed by phase 6**; `join-lateral.sql` 40 is left (FIXABLE) |
| `duckdb-lateral-alias-before-outer-reference` | 1 | `OnPlanningError`: rename the self-referenced alias and bind again (after the row above) | 4 to 6 h. Now: **closed by phase 6** (`88d437e`) |
| `range-frame-bounds` | 3 | CASE wrapper with an empty-frame predicate on the `range_offset` rewrite | 12 to 20 h. Now: **closed by phase 6** (`88d437e`) |
| `strict-routine-before-relation` | 4 | marker function for names inside expression subqueries | 8 to 12 h |
| `strict-unbound-parameters` | 2 | `:p` → `$p` in the tokenizer; prototype the `QueryEnd` error rewrite | 4 to 7 h |
| `table-argument` | 2 | grammar alternatives plus a pre-bind error | 3 to 4 h |
| `settings-ansi_doubleQuotedIdentifiers` | 1 | pending quoted-name chains in both dialects | about 3 h (done by phase 4b, PR #51) |
| `corpus-settings` | 1 | `${var}` substitution before tokenizing (`parser_override`, or a placeholder plus a second parse) | 4 to 6 h (done by phase 4b, PR #51) |
| `settings-caseSensitive` | 2 | mangle case-variant derived names | 16 to 30 h (done by phase 4b, PR #51) |
| `timestamp-extreme-instants` (1027, 1028 under LA) | 2 | saturate in int64 and apply the offset in the kernel | 3 to 5 h |
| `float-signed-zero-ties` 599 | 2 | floating-point `min` / `max` that keep the first of equal values | a few hours, plus a plan-cost check |
| `decimal-sum-distinct-partitions` 220 / 221 | 2 | decide the overflow class by whether the DISTINCT column is the summed one | 2 to 4 h (superseded: phase 6 found the emulation costly; owner decision **D10**) |
| after D7 is decided: `error-class-spark-classcast-defect`, `error-class-spark-unwrapped-jdk`, the 3 generator cases of `error-class-spark-internal-error`, and possibly `spark-defect-to-timestamp-numeric-format` / `spark-defect-range-runtime-replaceable` / `spark-defect-values-subquery` (four-way rule) | 139 (+20) | reproduce Spark's actual outcome in spark_strict for the enumerated trigger sets | 1 day in all |

Not on the xfail list:

- `var_pop` / `stddev` do not follow CentralMomentAgg's sequential update (`central-moment-partitions`). A fix brings
  the dialect to Spark's `local[1]` value but does not close the xfail.
- spark_strict breaks the Python relation API (D9 below).

## Owner decisions

All eleven were decided by the owner on 2026-12-08 (relayed by the coordinator). README Limitations follows as each
assigned item lands.

| # | question | ids | decided |
|---|---|---|---|
| D1 | scope: file sources, Hive, JVM UDFs; whether the lenient dialect keeps DuckDB's `UPDATE` / `MERGE` / `DELETE` | `grammar-out-of-scope` (71), `grammar-lenient-dml` (4) | **out of scope as the plan assumes**: file-based tables raise a named error; the lenient dialect keeps DuckDB's `UPDATE` / `MERGE` / `DELETE`. The ids are accepted residuals |
| D2 | may the extension require a patched DuckDB for section 6 items | every engine limit below | **stock DuckDB only**: no patched build; the engine limits stay residuals until upstream |
| D3 | stay on DuckDB v2.0.1 or follow releases | same | **stay on v2.0.1 until sign-off**, then port |
| D4 | a second, Java-compatible regex engine | `regex-lookbehind` (7), `regex-lookahead-count` (1) | **no second regex engine**: the regex ids are accepted residuals |
| D5 | approximate and partition-dependent aggregates: is "within error / for some partitioning" enough? The audit adds that `var_pop` and `histogram_numeric` are not approximate aggregates, so D5 as written does not cover them | `histogram-numeric-partitions` (9), `central-moment-partitions` (2) | **within the documented error is enough** |
| D6 | store interval ranges as alias types | `interval-typing` (176), `interval-values` (16), `types-interval` (5) | **yes**, store interval ranges as alias types (assigned to the phase 6 session) |
| **D7 (new)** | Where Spark 3.5.10 fails with an unclassified exception or INTERNAL_ERROR, deterministically and with a trigger the source enumerates, should spark_strict reproduce that outcome or raise the class Spark intends? Precedent: strict already reproduces SPARK-47070. The Spark expert recommends reproducing it, in strict only, and not for plan-dependent cases. The harness counts "both without a class" as agreement | `error-class-spark-classcast-defect` (118), `error-class-spark-unwrapped-jdk` (18), `error-class-spark-internal-error` (3 of 4), `spark-defect-to-timestamp-numeric-format` (11), `spark-defect-range-runtime-replaceable` (5), `spark-defect-values-subquery` (4) | **yes**, reproduce the deterministic Spark defects in `spark_strict` only (assigned to the phase 7 session); not `spark-defect-join-condition-correlated-subquery`, which is plan-dependent |
| **D8 (new)** | Results that are deterministic under Spark's *default* configuration but depend on the physical plan or the sorter: emulate the default plan's outcome, or mask the values as Spark's own suite does? | `float-signed-zero-ties` 595 / 600 (4), `parquet-file-statistics` (7; Spark's `SQLQueryTestHelper` masks bytes and `transient_lastDdlTime`) | **accepted residual** (11 cases), as settled by phase 2c with the Spark expert: Spark's own suite does not mask these. `SQLQueryTestHelper.replaceNotIncludedMsg` (v3.5.10, :42-61) masks `transient_lastDdlTime` and the byte count of `Partition Statistics`, but not `numFiles`, `totalSize` or table statistics. `QueryTest.compare` tells `-0.0` from `0.0` by bits and compares sorted results in order, with no allowance for ties; Spark's tests avoid ties instead (SPARK-45599). The harness applies Spark's two masks (phase 2c); the cases still differ because the dialect prints no Partition Statistics / Parameters row, and file-based tables are out of scope (D1) |
| **D9 (new; option (a) taken by phase 4b for the generated-relation case, upstream U22)** | spark_strict and the Python relation API. duckdb-python generates `AS "<user name>"` / `FROM "<user name>"`, which strict rejects as Spark's lexer would. Options: document it (strict is for SQL text); exempt the relation layer's exact statement shapes (brittle); or file the change against duckdb-python (U18) | `strict-double-quoted-relation` (3), plus `set_alias`, `join`, `from_df` with no test case | **a known difference**, with upstream U22 for the generated-relation case |
| **D10 (new, from phase 6; PR #58 landed at `dc0fd8d`)** | A decimal `sum` / `avg` beside one DISTINCT column set in an ungrouped aggregate. Spark's `planAggregateWithOneDistinct` sums per distinct key first, checking every row (ARITHMETIC_OVERFLOW / NULL), then adds the partials exactly (NUMERIC_VALUE_OUT_OF_RANGE), so the result is deterministic for each input. Emulation is available but not enabled. A keyed aggregate (reference PR #56, commit `c59daa5`) is 6 to 38 times slower on `sum(DECIMAL(38))` + `count(DISTINCT)` with a map that does not spill (20M keys: 37.8 s / 3.2 GB against 0.98 s / 442 MB). Spark's two-stage plan would be a large rewrite. The owner decides | `decimal-sum-distinct-one-distinct-plan`: `ansi__values_exact_ansi.sql` 220-221, `values_exact.sql` 378, `decimal_sum_beside_distinct.sql` (23) | **parked**; the keyed emulation stays in reference PR #56 |
| **D11 (new, from phase 2c)** | How far should the lenient `spark` dialect follow Spark's analysis-time rejections? The README's "Leniency by design" (it accepts implicit casts, DuckDB functions and syntax) conflicts with the coordinator's earlier ruling that the lenient dialect rejects what Spark rejects. The owner has not confirmed that ruling. Data: 8,144 statements Spark 3.5.10 rejects at analysis and the lenient dialect accepts (full run of `88d437e`). Tier 1, semantic: 395 (maps in ORDER BY / DISTINCT, non-boolean conditions, IN-subquery type mismatch, case-insensitive duplicate names, LIMIT types, LATERAL with NATURAL / USING). Tier 2, function argument types: 3,082. Tier 3, casts, column types, DuckDB syntax and functions: 4,511. Other: 156. A shortlist of results that actively mislead a Spark user: ORDER BY over two `a` columns sorts by the second, CTAS of `a, A` renames to `A_1`, `ntile(b)` per row, `LIMIT 1.5` returns 2 rows, `round(2.5, true)`, `format_number(true, 4)`, `months_between(true, ...)`, silent NULLs from date functions given a number. Options: (1) keep the leniency; (2) reject tier 1; (3) reject tiers 1 and 2; (4) full parity, which ends the lenient dialect's purpose. Any option can also reject the misleading shortlist. Until D11 is decided, no lenient-dialect rejection is added. Evidence: `docs/plans/spark-parity/lenient_gaps.md` / `.tsv` (phase 2c, `f6bff65`, landing pending) | the LENIENT outcome of the differential run (not xfail entries) | **an exact boundary**: the lenient dialect raises Spark's class for: ambiguous names; case-insensitive duplicate CTAS / view columns; LATERAL with NATURAL / USING; non-constant `ntile` / `nth_value` arguments; a non-integer or NULL LIMIT / OFFSET; BOOLEAN for a numeric parameter (an IN subquery included); ARRAY / MAP / STRUCT / INTERVAL where text, binary or a number is required (shape rule); mixed-type `greatest` / `least` / `if` / CASE / `coalesce`; non-boolean WHERE / ON / FILTER / AND-OR / CASE WHEN / NOT / `if` / lambda conditions; non-date arguments to DATE / TIMESTAMP-only parameters (shape rule). 1,932 cases (`lenient_gaps.md`, "Decision (D11, owner)"); everything else stays lenient by design. Phase 2c implements it (`lenient_gaps.md`); the lenient rejections already landed stay |

## Known gaps without a test case

Gathered from the README, the PR descriptions (#19, #36, #39, #41, #46) and `test/fuzz/known_differences.toml`. None
of them is an xfail entry, so a regression in them would not fail CI.

| gap | source |
|---|---|
| spark_strict fails `rel.set_alias()` / `rel.join()` on relations from `con.table()` / `con.view()` (their SQL names no generated relation, so phase 4b's U22 recognition does not apply), and `describe()` / `to_table()` / `to_csv()` / `to_parquet()` (D9; the `con.sql()` and `from_df` cases now work and are tested) | this audit, re-checked on `0b725ff` |
| A regex that needs the `std::regex` fallback (lookaround, backreferences) and is longer than 4,096 characters raises a PatternSyntaxException-style error; Spark evaluates it. Before this branch, such a pattern overflowed the stack in `split()` and `parse_url` (SIGSEGV; regression in `test/fuzz/crash_regressions.sql`). A long *subject* matched by the fallback is not bounded | this audit |
| `parse_url` with a key that has regex metacharacters and is too large for RE2 (about 1 MB) raises `pattern too large`; Spark returns NULL. A plain key of any size works | this audit |
| A map with both `0.0` and `-0.0` as keys: Spark keeps two keys (checked live: `map_keys` is `[-0.0, 0.0]`), the dialect raises `DUPLICATED_MAP_KEY` (U10). `known_differences.toml` said the opposite and is corrected | README, U10 |
| `INSERT` into a `USING parquet` table: CTAS is not checked for ancient datetimes, and `LEGACY` rebase is not emulated | PR #39, README |
| `decorrelateSubqueryLegacyIncorrectCountHandling.enabled`: three shapes the rewrite does not cover | PR #36 |
| `quotedRegexColumnNames`: further gaps listed in `test/settings/inventory.toml` | PR #41 |
| A window function inside a window definition in a query with `GROUP BY` / `HAVING` raises UNSUPPORTED_FEATURE; a correlated subquery over a join in that rewrite | README |
| `agg(*)` (e.g. `collect_set(*)`) is not expanded to the table's columns | README |
| `(x AS n, y)` row constructors are not parsed; `INSERT ... BY NAME` matches nested structs by position | README |
| A view body's `IN` subquery takes the ANSI string widening only when the outer statement has it too | README |
| Under `legacy.timeParserPolicy=LEGACY`: Julian-calendar week fields before 1582-10-15 | README |
| `CHAR` padding in an `IN` list that mixes CHAR columns with other strings pads per pair | README |
| `stack` evaluates only literal and flat `coalesce` row counts | README |
| Date arithmetic onto DuckDB's three reserved `DATE` values fails; Spark wraps | README, `known_differences.toml` |
| Seeded `rand` / `randn` match Spark only for a single partition, read in order | README |
| **Deferred, Part 2 (owner's choice):** exact moment / covariance aggregates over window frames. Spark's WindowExec applies updateExpressions in frame order (reproducible: `var_pop(x) OVER ()` of the 7-row large-mean VALUES is 26.12244902111237, a running frame's third row 14.222222222222223); the dialect's DuckDB segment tree merges states (26.122449021112367, 14.222222222222221). Needs a custom window callback (O(n) growing frames, O(n·w) sliding as in Spark) and a bench check. Until then covered by the `rel_tol` 1e-7 known difference | round 4, `engine_limits.md` |
| Under whole-stage codegen, Spark's `rlike` with a bad column pattern (or a computed subject) is a bare exception; the dialect raises PATTERN | plan, phase 6 |
| A truly volatile map in the NULL-map guard (`rand() >= 0.5`) is looked up eagerly | engine_limits.md |
| A prepared statement keeps the parser settings of its `PREPARE`; the Python relation API binds without the rebind hook or post-bind names (U7) | README |

Catch-all ids: `names-open` and `error-class-open` are catch-alls, both in flight. No other id is a catch-all after
this audit. `corpus-settings` was one, and its 1 remaining case is now one mechanism.

## Residuals after round 50

Accepted under the sign-off rule of 2026-12-23 ("Nightly fuzz status"). None of them is an xfail entry.

**Can return a different value.** Spark's `CombineConcats` is not emulated in two shapes: a `WHERE` pushed through a
join into a subquery, and a window function's input read from a subquery column. In these the dialect can return
`'[1, 2]'` where Spark returns `'[1][2]'`.

**Errors, error classes, names and planning time.**

- Planning time, per level of nesting: `array_insert` through its position about 70x (0.3 s at depth 2, 20 s at 3) and
  through its value about 20x, `slice` through its start 10x, the right side of `array_intersect` / `array_except` 6x. `array_intersect(array(si, id),
  array_insert(ai, 2, pmod(pmod(st.a, 3L), st.a)))` (seed 9204: 1.2 to 1.7 s) was fixed after sign-off: `pmod` binds its
  operands once.
- ANSI: `pmod(NULL, <FLOAT>)` and `pmod(<FLOAT>, NULL)` are DOUBLE, in Spark FLOAT. spark_strict
  `pmod(<DECIMAL>, <integer>)` returns a value where Spark raises when remainder + divisor overflows the type.
- A subquery NULL column next to a shared nested `array_insert` over-raises.
- `concat(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>))` under-raises.
- `concat(ai, NULL)` with an untyped NULL is accepted in spark_strict; Spark raises
  `DATATYPE_MISMATCH.DATA_DIFF_TYPES`.
- Planning time: nested `array_repeat` costs about 2x per level (0.15 s at depth 8, was 0.01 s); nested
  `map_zip_with`, `arrays_zip` and `map_concat` cost 4-6x per level (unchanged).
- Generated column names differ for: `zip_with` / `map_filter` with a two-parameter lambda that reads a field;
  `transform(sa, v -> v.n.z)`; `b.k` nested in an expression; a scalar subquery holding such a lambda.
- spark_strict `transform(array(1), v -> v.k)` fails as in Spark but without the class
  `INVALID_EXTRACT_BASE_FIELD_TYPE`.
- `if(c, k + 1, 1 + k)`: Spark never evaluates `c`; the dialect does, and raises if `c` fails.
- ANSI `some(b AND x)` and `some(b AND x AND k > 1)` with `x = id + st.a > 1` raise; Spark returns rows.
- ANSI, inside a branch: `split('a,b', ',')[5]`, and `[5]` of `if(true, array(..), y)`, `if(NULL, y, array(..))` or
  `nvl2(1, array(..), y)`, return NULL; Spark raises.

**Open wrong value (ANSI only, found while fixing sign-off seed 109204).** Spark declares `array(vc)[2]` (an
out-of-range literal item of the array constructor) not nullable although it is NULL, so `coalesce(upper(array(vc)[2]), g)`
is NULL and `count(upper(array(vc)[2]))` counts every row. The dialect does the same for the item itself, a cast of it,
arithmetic and comparisons, but not when a string or date function reads it (`upper`, `lower`, `length`, `trim`, `concat`,
`reverse`, `substr`, `ascii`, `LIKE`, `year`) or beside a scalar subquery (`array(2, bi)[5] + (SELECT 1)`): there `coalesce` gives its next argument and `count` gives 0. Not a known
difference: a nightly that finds it fails.

**Dropped from scope:** `slice` count, division operand order, `INTERSECT` scoping, higher-order-function hoisting,
the remaining phase 4b leftovers.

## Third-party code

`THIRD_PARTY_NOTICES.md` (with `third_party/openjdk/LICENSE`, since round 6) lists the code taken from elsewhere so
that results match Spark on Java 17 bit for bit:

| code | origin | licence | status |
|---|---|---|---|
| `src/include/jdk_floating_decimal.hpp` | C++ translation of OpenJDK 17 `jdk/internal/math/FloatingDecimal.java` (`BinaryToASCIIBuffer.dtoa`, `getChars`); the `FDBigInteger.java` operations it needs are reimplemented on a fixed-size integer. Taken from `openjdk/jdk17u` master on 2026-12-08 (no tag pinned) | GPL v2 with the Classpath exception; both Oracle headers kept verbatim, licence text in `third_party/openjdk/LICENSE` | landed with the owner's approval (round 6) |
| `src/include/spark_fdlibm_atan.hpp`, `src/include/spark_fdlibm_math.hpp`, `FdlibmCbrt` in `src/spark_functions.cpp` | fdlibm 5.3 (Sun Microsystems), what `java.lang.StrictMath` computes; written from fdlibm's algorithms and checked bit for bit against Java 17, not copied from OpenJDK | Sun's notice ("Permission to use, copy, modify, and distribute this software is freely granted, provided that this notice is preserved."), kept in each file | landed (rounds 4 and 6) |
| `JavaTimSort` in `src/include/jdk_timsort.hpp` (`array_sort` with a comparator) | C++ translation of OpenJDK 17 `java/util/TimSort.java`: compared on 2026-12-24, the methods, their names and the order of their steps are the same | GPL v2 with the Classpath exception; header kept verbatim, listed in the notices | done (owner's decision of 2026-12-24) |

The reference data in `test/fdlibm/` (`fdlibm_reference.txt`, `dtoa_reference.txt`) is output of Java 17 and its
generators are in the same directory. `NOTICE` names the Spark corpus statements (Apache License 2.0).

## Freeze checklist

What the final commit needs, so that the freeze takes minutes. Run on the frozen integration head, in order:

1. **Merge state.** Every landing of the train is merged; `git log` of the head names the D6 (interval values and
   types), D7 and D11 landings, or this file says which were not landed and why.
2. **Gates** (`source /home/user/venv/bin/activate`):
   - `scripts/dev/run_all_configs.sh`: 0 FAIL / 0 XPASS / 0 stale in all eight configurations;
   - `python -m pytest -q test/test_harness.py test/test_scoreboard.py test/test_agents.py`;
   - `python test/parser_checks.py --dialect <d>` for each dialect: 0 FAIL;
   - `python test/fuzz/replay.py` (`crash_regressions.sql`, no failure), and the assertion sweep
     with a FORCE_ASSERT shell in `spark` and `spark_strict` if the train landed C++ changes to casts or kernels.
3. **Regenerate** (never by hand):
   - `python scripts/xfail_summary.py` → `known_differences.md` (and the COVERAGE.md table);
   - `python scripts/scoreboard.py` → `scoreboard.json` / `scoreboard.md`, then `--check` passes;
   - COVERAGE.md from the CI coverage job of the frozen head (artifact `COVERAGE.md`).
4. **This file.** The Summary table and the residual table recounted from `test/xfail.toml` (ids and cases per
   class), the date and the head SHA in the opening paragraph, every DECISION row marked with its outcome, and the
   "Known gaps without a test case" list rechecked against the landings.
5. **README "Limitations".** One item per residual id or known gap and nothing else (plan section 2, done-means 5):
   each "planned" item that landed is removed; each remaining item names upstream / owner / none. The D6, D7 and D11
   paragraphs change from "planned" to their landed state.
6. **upstream_drafts.md / engine_limits.md.** Every group F id in the residual table has its U-number and ruling;
   U-numbers whose ids closed are marked closed; no draft cites a line of a file the train changed without being
   rechecked.
7. **Plan.** Phase 8 of `full-parity-then-performance.md` records the gate result (the seven run ids and seeds).
8. **The gate.** The coordinator dispatches the seven seeded `nightly.yml` runs on the frozen head; their ids, seeds
   and conclusions go under "Nightly fuzz status" below. A wrong result, crash or internal error fails sign-off
   ("Sign-off rule" below): fix, re-run step 2, and
   dispatch again.
9. **Third-party code.** `THIRD_PARTY_NOTICES.md` lists every file the train took from elsewhere, each with its
   origin's header kept, and the `JavaTimSort` decision (section "Third-party code") is recorded.
10. The tag and the merge to `main` are the owner's.

## Nightly fuzz status

`.github/workflows/nightly.yml` runs on a `schedule` (03:17 UTC) and on `workflow_dispatch`. GitHub runs scheduled
workflows only on the default branch (`main`), so the integration branch gets a nightly run only when it is
dispatched by hand. Runs read through the REST API on 2026-12-08:

- **Integration branch `claude/nifty-ride-i8o4v3`**: dispatched by hand since 2026-12-08 (nights 1 and 2, and the
  sign-off rounds, below).
- **`main`**: the last 5 scheduled runs (2026-12-03 to 2026-12-07, all on `7864277`) failed, each in "Mutation
  fuzzing (release build)". Run 47831647149 found a SIGSEGV in `parse_url` with a 1 MB key. The `std::regex` compiler
  overflowed the stack; this is **fixed on this branch** with regression cases. The same run had 105 timeout
  findings, which the workflow reports but does not fail on. The last green scheduled run was 2026-11-30.
- The last green dispatched run was 2026-12-02, on a phase branch (`claude/charming-pasteur-ayn2e0`).

**The sign-off gate (owner decision, 2026-12-08, relayed by the coordinator).** The rule of seven consecutive clean
nights is replaced by **seven parallel `nightly.yml` runs on the final commit, each with a different seed, all
clean**. The coordinator dispatches them when the code freeze is reached. A run is clean when both builds, the "Fuzz
gate" job and the typing-settings job succeed. The fuzz work runs as five parallel jobs with the run's one seed
(`mutate-release`, `mutate-sanitizer`, `sweep-differential`, `conf-fuzz`, `isolation-budget`; round 12): in one
sequential job it did not fit in the 300-minute limit (canary 48206496124 spent 58 min in release mutation alone).
Each part uploads `nightly-fuzz-<part>` and gates its own comparison steps; "Fuzz gate" fails unless all five
succeeded. Commands, counts and what gates are unchanged. Clean means:

- mutation fuzzing (release and AddressSanitizer / UBSan builds): no crash, sanitizer report or internal error
  (timeouts are reported and ruled on, never gating);
- the parse / plan budget (`parse_budget.py`, depth 25, 1 s): no form over budget;
- the function-argument sweep, the differential fuzzer, the differential fuzzer under random settings and the
  dialect isolation check: no finding of a failing kind (`test/fuzz/compare.py` `FAILING`: mismatch, duck_error,
  strict_reject, strict_lenient, strict_mismatch, crash, timeout, internal, slow_parse) that
  `test/fuzz/known_differences.toml` does not cover. `lenient`, `lenient_runtime`, `type_mismatch` and
  `phase_mismatch` are reported only (the lenient dialect's leniency, D11, and the case matrices' xfail ids).
  Isolation fails on any difference.

These four comparison steps used to be `continue-on-error` and did not gate; since `e3b2429` they run to the end
(also after an earlier failure) and a final step of each fuzz job fails unless the comparison steps it ran are clean. A known difference
needs a reason, a Spark-checked example that `replay.py --known` keeps reproducing, and a signature as narrow as the
difference (a value difference is `mismatch|...`, never `*`, so that crashes and internal errors keep gating).
Runs before the freeze (below) are tracked as findings, not counted toward the gate.

**Sign-off rule (owner decision, 2026-12-23).** After round 50 only wrong results, crashes and internal errors are
fixed. Everything else (an error raised where Spark succeeds or the reverse, a different error class, plan-dependent
cases) is documented as a narrow known difference. One more nightly (seed 9185) follows, then the freeze and the
seven sign-off seeds 9201-9207, judged by the same rule: a wrong result, crash or internal error fails sign-off.
This rule decides what fails sign-off; where "Clean means" above is stricter, the rule applies.

**Nightly seed 9185 (run 51432611951, on round 50's 51816991).** Clean: isolation-budget, mutate-sanitizer,
sweep-differential. mutate-release: one internal error in the set functions' NULL short-circuit
(`array_union(CAST(NULL AS INT), ' ')`), fixed in 8b626e5d with its queries in `crash_regressions.sql`. tables (seed
109185) and conf-fuzz (seed 209185): three findings, each an error where Spark has a value, documented as known
differences (lpad / rpad over a non-string column, fixed after sign-off, `right(x, -1)` under ANSI, `size(map(..))` above a join next to a
constant `if`). No wrong result.

**Sign-off round 1 (seeds 9201-9207, on 131656e7, runs 51448980072, 51449007468, 51449035323, 51449063705,
51449096893, 51449125813, 51449154971).** Failed. Two internal errors and eight wrong values, all fixed:

- `if(true, map_contains_key(map(NULL, 1), 'a'), false)`: an assertion of a debug build (9204, mutate-sanitizer).
- `SHOW TABLES '<a pattern of about 1 MB>'` with little memory for a thread stack: an INTERNAL error (9204,
  mutate-release).
- A FLOAT cast of an integer column lost its rounding inside a second cast, `CAST(CAST(i AS FLOAT) AS INT)`, and in
  the ANSI remainder (109201, 409203). `test/cases/simplify_casts.sql`.
- ANSI `coalesce(CAST(array(2, bi)[5] AS BOOLEAN), x)` gave `x` instead of NULL (109204).
  `test/cases/extract_value_ops.sql`; see "Open wrong value" above for what is left.
- A `CHAR(n)` column of a stored table compared inside a lambda body was not padded, so `transform(ai, x -> ch = 'ab')`
  was false and `array_distinct(CASE ch WHEN 'ab' THEN ai END)` was `[]` (109206; a regression of December).
  `test/cases/char_column_in_lambda.sql`.
- `try_cast(<2^63 as FLOAT or DOUBLE> AS BIGINT)` was NULL; it is the largest BIGINT (209202).
  `test/cases/simplify_casts.sql`.
- `NULL / <DECIMAL>` was a DECIMAL; it is a DOUBLE, so `string(if(c, NULL / 2.25, id))` is '1.0', not '1.000000'
  (209207). `test/cases/null_type_argument_coercion.sql`.
- `aggregate(<NULL array>, z, m, f)` applied `f`; it is NULL (found while checking 109206).
  `test/cases/char_column_in_lambda.sql`.
- `'ABC' IN (repeat(s, 5), ch)`: a `CHAR` column in a list with an item that can fail was compared padded (409207).
  `test/cases/char_column_in_lambda.sql`.
- A checked cast (ANSI or `try_cast`) of a `DECIMAL` of more than 18 digits to `INT` or less goes through a double in
  Spark, so -0.999999999999999999919 is -1; the dialect gave 0 (209206). `test/cases/simplify_casts.sql`. Left: an
  18-digit value just computed (not stored) also goes through a double in Spark, `CAST(CAST('9.99999999999999999' AS
  DECIMAL(18,17)) AS INT)` is 10, here 9.

The other findings are an error where Spark has a value, or a missing analysis error, and are documented in
`test/fuzz/known_differences.toml`: seeds 9204 and 409205 (`regexp_extract` group index), 109205 and 209201 (items of
`array()`), 109201 (`CASE` in `array_union`; `right(.., 0)`), 109204 (`count(map(NULL, x))`), 109203
(`count` of a CASE of maps with a NULL key; `CAST(s AS TINYINT) IN (<out of range>, NULL)`), 309202
(`sequence(NULL, NULL)`), 209203 (`count(map_filter(map(NULL, x), ..))`), 409206 (`size(map(to_timestamp(s), x))`
above a join), 109206 (`CASE pmod(1, 0) WHEN NULL`),
209206 (`power(NULL, mod(x, 0)) || tn`).

**Sign-off round 2 (seeds 9201-9207, on 88c71e8d, runs 51486613867, 51486639526, 51486664340, 51486690814,
51486719410, 51486746495, 51486772160, 2026-12-24).** Passed under the sign-off rule: no wrong result, no crash or
internal error of the extension. 40 of the 42 fuzz jobs were clean. The two others leave their runs (9203, 9204) red:

- 9203, mutate-release, reported as a crash: the Python test worker ran out of its memory limit while it received a
  statement of 1 MB (`MemoryError` in `conn.recv()`, `test/engines.py`), before DuckDB saw it. Statements of that shape
  give a syntax error in all three dialects, with and without the limit. Fixed after sign-off: the runner
  retries such a statement in a fresh worker.
- 9204, tables: one statement over the 1 s planning budget, see "Residuals after round 50".

Landing is a merge train: each session pushes a gated head, and the coordinator merges it into the integration
branch. CI on the integration merge is the gate.

Each comparison step and the mutation passes print every gate-failing finding in full (kind, signature, settings,
SQL, both outcomes; at most 50, each field capped at 2,000 characters) to the job log and the step summary
(`triage.gate_section`, round 13), so a red run can be diagnosed from `gh api .../actions/jobs/<id>/logs` alone; the
findings artifacts are not readable from every session.

### Run time of the parallel layout (verification run 48224163523 on `d20edf5`, seed 9131, 2026-12-09)

Every part reached its gate well inside its 300-minute limit; the run took about 2.5 h from the start of the builds
(about 2 h 34 min from dispatch), bounded by the sanitizer build plus conf-fuzz. "Fuzz gate" failed because parts
failed, and each part uploaded its own artifact.

| job | duration | result (cause) |
|---|---|---|
| Build (release) | 25 min 36 s | success |
| Build (asan) | 56 min 4 s | success |
| Fuzz (mutate-release) | 41 min 13 s (step 40 min 22 s) | failure: harness `OverflowError` in `mutate.cap_range` (fixed, `be2864c`) |
| Fuzz (mutate-sanitizer) | 33 min 34 s | success |
| Fuzz (sweep-differential) | 37 min 51 s (sweep 6 min 44 s, differential 30 min 12 s) | failure: `try_avg` over values past 2^53 (D7 entry, `89b5db3`); `if(x NOT IN (..., NULL), ...)` raising inside the list (p3b fix, ReplaceNullWithFalseInPredicate) |
| Fuzz (conf-fuzz) | 1 h 34 min 7 s (step 1 h 32 min 37 s, 20,000 queries, about 3.6/s) | failure: 8 findings in 7 signatures, identified by the next run (this one predates the gate section) |
| Fuzz (isolation-budget) | 6 min 10 s (isolation 5 min 4 s, parse budget 13 s) | failure: unseeded `USING SAMPLE` drawing different rows per connection (harness, `5158eda`) |
| Fuzz gate | 3 s | failure (parts failed) |
| Typing settings (workstream D) | 29 min 14 s | success |
| Benchmarks | 17 min 58 s | success |

For comparison, the last sequential run (canary 48206496124, seed 9130) spent 58 min 8 s in release mutation, 28 min
44 s in sanitizer mutation, 8 min 28 s in the sweep and 34 min 57 s in the differential before conf-fuzz, which had
about 167 minutes of the job's 300 left.

### Night 1 (run 47964260624 on `7e0b9f1`, 2026-12-08)

Failed. Benchmarks and Fuzz failed; the typing-settings job passed. Fixed on `claude/parity-p8-signoff` (PR #53):

| finding | cause | ruling / fix |
|---|---|---|
| Benchmarks exit 1 | `tpcds_bench.py` exits 1 on any error. Eight TPC-DS texts quote column aliases in double quotes, and `spark_strict` rejects that as Spark does | bench fix: the Spark dialects get backquoted aliases, as in Spark's own TPC-DS set |
| scaling `format_string_10000_args` error | the grammar's per-argument check key accepted at most 4 digits, so a call with 10,000 or more arguments failed to bind | fixed (up to 9 digits), with a Spark-recorded case |
| scaling `array_repeat_1G` OOM, `nested_parens` depth 1000 | the bench's own 1 GB memory limit; DuckDB's `max_expression_depth`, also in its native dialect | expected rows, not findings |
| Fuzz: INTERNAL `Attempted to access index 0 within vector of size 0` (×2) | GROUP BY ALL arrives as the lone column `all` in DuckDB's Spark mode, which converts it only after filling the group map, so a reference to `all` binds a stale group | fixed in the pre-bind pass for every query node (engine expert review); a PIVOT with data-dependent columns is left to DuckDB (upstream U23) |
| Fuzz: INTERNAL `BindingAlias is not set` | `TRUNCATE ... PARTITION (= 'v')` became a DELETE with a zero-length column | an empty partition-spec key is PARSE_SYNTAX_ERROR, as in Spark |

The 21 fuzz timeouts are reported, never gating: `mutate.py` exits 1 on crash or internal findings only. Ruling per
signature:

| signature | ruling |
|---|---|
| `range(9223372036854775807L)` with a scalar subquery and ORDER BY; `range(1e38)` in a CTAS or `approx_count_distinct`; `range(999…992)` with ORDER BY | unbounded by construction. Spark accepts the decimal bounds too; `count(*)` over the last two ran for more than 150 s in live Spark 3.5.10. Phase 2c's empty result for 2^63 or more elements (`RangeExec` codegen, emulated at `dba5a99`) does not apply to these |
| `WITH RECURSIVE ... SELECT v, + 1 ...` (the mutation deleted the counter) | infinite recursion; native DuckDB times out too |
| `lpad('hi', 2147483647, '??')` | native DuckDB, a 2 GB string; also times out without the extension |
| `SET` with a huge backquoted key (DuckDB's own dialect) | the log truncated the statement; a 300-character version fails at once; not reproducible |
| `encode(-1, 'no-such-charset')` | fails in 0.1 s here; not reproducible (load on the runner) |

### Night 1 re-run (run 47979892028 on `48c498d`, 2026-12-08)

Failed in the sanitizer phase of Fuzz:

| finding | cause | ruling / fix |
|---|---|---|
| AddressSanitizer stack overflow, 500 nested `NOT`s | native DuckDB overflows at the same depth under ASan with the shell's default stack | the sanitizer shell gets a 64 MB stack (`test/engines.py`), so `max_expression_depth` = 1000 stays reachable; crash regression |
| assertion `result.GetType() == expr.GetReturnType()` (execute_function.cpp) | replayed from seed 2984927180 with a FORCE_ASSERT build: `cast(array(1) as array<timestamp_ntz>)`. The element conversion of a nested cast returned `TIMESTAMP` into the list kernel's `TIMESTAMP_NTZ` child | fixed in `ConvertNested`; crash regression |

The coordinator asked for the whole class, not one finding. Every case-file statement was run through a FORCE_ASSERT
shell (with UBSan) in `spark` and `spark_strict`, and the engine expert reviewed the fixes and looked for the same
class. Found and fixed, each with a crash regression and, where the value is new, a Spark-recorded case:

| finding | where | fix |
|---|---|---|
| `Vector::Reference` between `TIMESTAMP_NTZ` and `TIMESTAMP` (vector.cpp assertion) for a DST-gap wall clock in a non-UTC zone | `ShiftGapWalls`, the wall-only lambda | `Reinterpret` |
| the same for an order key of a nested value with an NTZ or interval-range leaf (`max` of a struct, `ORDER BY` an array, `sort_array`, `array_max`) | `OrderKeyConvert` (engine review) | `Reinterpret` for a scalar leaf |
| UBSan signed `__int128` overflow: a 38-digit decimal times the unit's microseconds | `NumberToIntervalRange` | an exact unsigned split with HALF_UP, saturating into CAST_OVERFLOW |
| UBSan index 39 of `Hugeint::POWERS_OF_TEN`: `DECIMAL(38,38) * DECIMAL(38,38)` drops 39 digits of scale | `SparkWideDecimalMultiply` | the 256-bit rounding path for every product past a 10^38 divisor |
| `cast(-9223372036854.775808 as interval second)` failed with `basic_string::_M_create` | `AnsiIntervalString` | the -2^63 magnitude printed |

The review also found older wrong results on the same paths, now fixed with Spark-recorded cases
(`test/cases/nested_cast_leaves.sql`):

- a number or string cast into an interval range inside an array, struct or map took DuckDB's cast (`[NULL]`,
  `{a: NULL}`, `[0 DAY]`); the leaves now take the top-level interval-range rules, which also truncate an interval
  of another range element by element (the old known gap from PR #19);
- `INSERT` of a struct value into a `STRUCT<x: TIMESTAMP_NTZ>` column failed ("Type with name spark_timestamp_ntz does
  not exist"): the INSERT rewrites cast to the column type with its nested alias types qualified.

A number cast to `TIMESTAMP_NTZ` inside an array differs from the top-level cast in a non-UTC zone only in the lenient
dialect: Spark rejects both (CAST_WITHOUT_SUGGESTION), as `spark_strict` does, so this is the leniency of D11.

A third sweep with the earlier fixes was void (the extension copy it used did not load; the sweep script now checks
that the dialect is active). The final sweep, on the tree with every fix and `930ead2` merged, is clean in both
dialects.

### Night 2 (runs 48014137444 on `cdfaa64` and 48022185960 on the integration branch at `cf9b36b`)

Both failed. The findings, re-run locally with the same seeds where the artifact could not be read here:

| run / step | finding | ruling / fix |
|---|---|---|
| 48014137444, parse / plan budget (gating) | `window(...)` nested in its own argument and `width_bucket`'s upper bound planned 2^depth (over 5 s at depth 25): each macro used a parameter twice. Not new: the step had not run since mutation fuzzing failed first in every earlier night | `window` binds its arguments once through `invoke(lambda ...)`, `width_bucket` is built at bind time (`a775d50`); `parse_budget.py` now also runs in CI (`e3b2429`) |
| 48022185960, mutation fuzzing | "worker died: exit None" on a 1 MB `CREATE TABLE ... (c I<invalid UTF-8>NTERVAL) '<1M a>'` | not reproducible: the statement, rebuilt exactly from the seed and replayed with its worker's 406 preceding statements, never reaches DuckDB (the Python client rejects the invalid UTF-8). The worker was killed from outside; the harness now waits 60 s for a dead worker so that a crash names its signal (`a775d50`), and mutated `range()` calls are capped at 10^6 rows (`e3b2429`), the likely source of the memory pressure |
| 48014137444, sweep: 4 internal errors | `percentile(col, CAST(NULL AS ARRAY<INT>))` read a NULL list | fixed by phase 7 (`f723690`): UNEXPECTED_NULL / UNEXPECTED_INPUT_TYPE as in Spark |
| sweep: 107 failing findings in 54 signatures (and 3 more seeds: 95 / 88 / 87) | real differences from Spark that no case file covered | fanned out by area. Fixed here: the xpath family on a zero-length document or path (`c16b4b5`); an integer literal beyond INT next to a TINYINT / SMALLINT typed as INT (`ef36467`). The sweep's own crash on large `sequence` results was the worker's address-space limit (a fresh worker passes): such results are confirmed in a fresh worker (`00cd790`) |
| differential: 51 failing findings in 21 signatures | 24 were `HAVING sort_array(...)`: the macros' lambdas read `e.v`, which the HAVING binder took for a column | fixed for every macro lambda (`55ccb84`); an aggregate's argument is evaluated only for the rows its FILTER passes (`81b86f3`); a DISTINCT aggregate over a map and `map(k, v)['x']` with a NULL key are plan-dependent in Spark and became known differences; the rest fanned out |
| conf-fuzz | aborted: `spark.sql.legacy.createEmptyCollectionUsingStringType=true` made Spark type the fixture's `array()` as `ARRAY<STRING>` | the fixture's empty collections are typed (`a775d50`) |
| isolation | `SELECT * FROM pg_attribute` differs | catalog OIDs shift with the extension's entries; the `pg_*` catalog views are skipped like `duckdb_*` (`a775d50`) |
| 48688679950 (seed 9168), isolation | `SELECT * FROM information_schema.schemata` has one more row (`system`, `spark`) | the expected catalog footprint of an extension (coordinator's ruling, round 44): isolation drops the rows naming the extension's own schemas and settings, enumerated from the loaded connection, from both results of a catalog listing and compares the rest; counts over a listing are skipped (`test/fuzz/README.md`, "Isolation: the expected catalog footprint") |

On the D11 build the sweep's report-only lenient findings barely change (265 to 256): 172 of them are
`NON_FOLDABLE_INPUT`, a column where Spark requires a constant (formats, `mask`'s characters, xpath paths), which the
D11 boundary leaves lenient except for `ntile` / `nth_value`. An xpath path that Spark's Xalan rejects as invalid
(`a b`, `a\b`, `1e3`, a top-level comma) still returns a value in the dialect (report-only, `lenient_runtime`).

### Seed 9180 on `b9252aa` (round 49)

7 findings, all addressed in round 50.

### The differential's oracle plans the fuzz tables as tables (`ConvertToLocalRelation` excluded)

The differential fuzzer's tables `t` and `u` are views of VALUES. Over them Spark's `ConvertToLocalRelation` (the
"LocalRelation early" batch) evaluates projections and filters while optimizing, with the interpreted path and before
`ConstantFolding`. A user's table never takes that path, and the fixture hid or invented differences (found by phase
3b): a failing constant under a WHERE no row passes raised nothing; `size(map(...))` and `map(...)['x']` were not
simplified as over a table; interpreted `Concat` / `EqualTo` / `IN` evaluated every child where generated code stops at
the first NULL. Since the next round the oracle's session sets
`spark.sql.optimizer.excludedRules=org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation` (checked live in
3.5.10: the exclusion takes effect, and `SparkOracle` re-applies it after a restart); `--local-relation` keeps the old
behaviour. The function-argument sweep keeps Spark's default: its VALUES are inline literals, as a user writes them.
Users who query a VALUES view directly still get the early, interpreted evaluation; that narrow case is not what the
fuzzer measures.

Before / after on the build at `b89a0eb` (Java 17, budget 3,000): the CI smoke seed stays at 0 failing findings; seed
9004 goes from 3 to 2 failing findings; seed 9003 from 1 to 2, the new one being a `Concat` that generated code stops at
a NULL child before an invalid `regexp_extract` group index (phase 3b's NULL short-circuit work). Of phase 3b's shapes,
a literal fold error under an emptying WHERE now raises in Spark as in the dialect (a fixture artefact gone), and
`CASE ti WHEN element_at(ai, 0) THEN bin ELSE bin END` now shows the table behaviour (SimplifyConditionals), handled in
round 4.

**Reverted in round 42.** The dialect models default Spark over a VALUES table (`OverLocalRelation`: the early,
interpreted evaluation and its SimplifyCasts / InferFiltersFromConstraints ordering), so with the rule excluded in the
oracle alone the two modelled different plans by construction, and the nightly seeds kept hitting that class (conf-fuzz
seed 9164 #7 `NULL_MAP_KEY`, differential seed 9165 FLOAT up-casts; known_differences entries with a `spark_conf`).
An experiment on the round-41 build (seeds 9164 / 9165, differential and conf-fuzz, budget 3,000) gave the same gate
failures with the rule kept as with it excluded (0 / 0 / 0 / 1 both ways) and removed the oracle-setting mismatches, so
the oracle now keeps Spark's default (`--table-semantics` restores the exclusion). Table semantics are measured with
real tables instead: `test/fuzz/tables_fixture.py` runs the differential over parquet tables in both engines (not
gating yet; its first runs found a CHAR / VARCHAR column class the views cannot reach).

**Round 42's flip reverted in round 43; table semantics are the default again.** Keeping the rule opened the opposite
class: over a VALUES view the rule also makes Spark evaluate *less* (a filter no row passes leaves an empty
LocalRelation, so ConstantFolding never meets a failing constant above it, e.g. `map(NULL, 5)`, `CAST('' AS SMALLINT)`,
`make_date(0, 0, 3)`). Nightly seed 9167 had 9 would-gate findings of that kind (1 differential, 8 conf-fuzz), against 4
VALUES-view classes over about 15 seeds with the rule excluded (coordinator's decision). Both plans are Spark's, so the
oracle now excludes the rule again (`--local-relation` keeps it), and a `mismatch` / `duck_error` / `strict_reject` is
run once more in Spark under the other setting: a finding gates only when the dialect disagrees with both plans;
otherwise it is `local_relation_only`, reported with its count. The known_differences entries for the VALUES-view
classes stay. Table semantics proper are gated by the nightly `tables` part (`tables_fixture.py` over parquet tables,
differential and conf-fuzz), new in round 43.

### Every fuzz-table column is nullable

A second fixture artefact (phase 3b, seed 9017): Spark's `ResolveInlineTables` marks a `VALUES` column that holds no
NULL as not nullable, and `NullPropagation` then rewrites `count(<expression of that column>)` to `count(1)`, so an
argument that raises (`count(regexp_extract(s2, '1', 2))`) is never evaluated; over a table, whose columns are always
nullable, Spark raises as the dialect does. Since round 7 `gen.setup_statements()` ends each `VALUES` with an
all-NULL row that `WHERE c0 IS NOT NULL` removes again, so `t` and `u` keep their 12 and 8 rows and no column is
non-nullable (live 3.5.10, analyzed and optimized plans); the dialect reads the same views. Phase 3b's other
nullability-driven rewrites (`coalesce` truncation, `IS NULL` folding) were checked to give the same answers. Before /
after on the build of round 7 (budget 3,000): CI smoke seed 1 has 0 failing findings both ways, seed 9003 1 and seed
9004 3, the same signatures and statements both ways.

### A lookup in a map written in place (SimplifyExtractValueOps)

Phase 2c's nightly differential reported 8 `NULL_MAP_KEY` findings (seeds 9011 / 9012), all `map(k, v, ...)['x']`
where Spark returns a value or NULL. Over a table Spark's `SimplifyExtractValueOps` turns the lookup into
`CaseKeyWhen(key, k1, v1, k2, v2, ...)`: the first equal key wins and no map is built, so a NULL or repeated key
raises nothing. The dialect now does the same when it binds a subscript of a map constructor (`MapConstructorLookup`
in `spark_functions.cpp`), with the value typed as the map's value type and the key cast to the map's key type. Two
plans still build the map in Spark, and the dialect follows them where it can: a lookup made only of literals is
constant-folded first (`ConstantFolding` runs earlier in the batch), so `map('x', 1, 'x', 2)['x']` raises
`DUPLICATED_MAP_KEY` in both; a projection read directly from a `VALUES` table is evaluated by
`ConvertToLocalRelation` and raises in Spark, while the dialect returns the table answer (a residual of the kind
above, not a fuzz target). All 8 statements and 8 hand-written shapes (NULL key, repeated keys, a later key, key
casts, a missing key) match live Spark 3.5.10; four Spark-recorded cases went into `fuzz_regressions.sql`, and the
`map(...)['x']` known difference is gone.

### Call forms the documented examples never show

Phase D6b found `trim(trimStr, str)` (and `ltrim` / `rtrim`) reaching DuckDB's `trim(string, characters)` with
the arguments swapped. No sweep could see it: `args_sweep.py` varies the values of the documented examples, never
their arity, and no example has the 2-argument form. To close the class, every function `SHOW SYSTEM FUNCTIONS`
lists was called in live 3.5.10 with 0 to 8 NULL arguments; an arity counts as accepted unless analysis fails with
an arity error (`WRONG_NUM_ARGS`, `REQUIRED_PARAMETER_NOT_FOUND`, ...; every other error class was checked to be a
type error; window functions retried with `OVER`). Of the 414 functions callable by name, 56 had about 80 accepted
(function, arity) pairs no seed exercised. `test/fuzz/manual_seeds.sql` (named by the sweep, never created) now holds
70 seeds for them: 2-argument `trim` / `ltrim` / `rtrim`, 1-argument `round` / `bround` / `log` / `sort_array`,
the optional arguments of the `regexp_*` functions, `sentences`, `percentile`, `make_*_interval`, the cast aliases
(`int(x)`, `date(x)`, ...), `and` / `or` / `not` / `div` / `extract` / `overlay` called as functions, the `hll_*`
options, `lag` / `lead` / `ntile`, `map` / `named_struct` sizes, `try_aes_decrypt` modes and the 4-argument
`window`. What stays unswept is excluded on purpose: nondeterministic or session-dependent functions, error raisers
and `reflect`. The seeds feed the value sweep only; `--types --emit` keeps the documented examples, so the C6 case
file is unchanged. Their first sweep (seed 7, both dialects) found, besides D6b's trim: `regexp_instr(s, re, NULL)`
returned the position instead of NULL and `sentences(s, NULL[, country])` returned NULL where Spark uses
`Locale.US` (both fixed here, Spark-recorded cases in `fuzz_regressions.sql`); `unbase64` raises on characters
outside the alphabet that Spark's MIME decoder skips (routed to D6b); `and` / `or` / `not` do not exist as
functions and the 4-argument `window` does not bind (routed to P7). The differential generator gets the 2-argument
trim signatures together with D6b's fix, so that the CI smoke seed stays green.
`scripts/dev/arity_coverage.py` repeats the probe and lists any accepted (function, arity) without a seed (none
now); run it after adding a function or moving to another Spark release.

### An aggregate's FILTER and the subexpressions Spark evaluates first (round 8)

Coordinator ruling (c), with phase 3b: Spark's whole-stage HashAggregate eliminates the common subexpressions of all
the operator's update expressions together (`subexpressionEliminationForWholeStageCodegen`, not gated by
`spark.sql.subexpressionElimination.enabled`) and evaluates them for every row before it applies each aggregate's
FILTER (`AggregateCodegenSupport.generateEvalCodeForAggFuncs`). An input that raises therefore still raises under a
FILTER no row passes when it occurs twice among the operator's update expressions (`sum(f(x)) FILTER (WHERE p),
max(f(x)) FILTER (WHERE p)`), or once in an aggregate whose update expressions use it twice: `avg` / `try_avg`,
`stddev` / `variance` / `skewness` / `kurtosis`, a decimal `sum` or `try_sum` of an integral, `first` / `last`
IGNORE NULLS, `corr` / `covar_*` / `regr_*`, `max_by` / `min_by`'s ordering. The Spark expert verified each
aggregate's update expressions against the v3.5.10 source and live. `FilteredAggregateInputsPlan` builds those
always-evaluated fragments (`SparkUpdateFragments`), counts them with phase 3b's `CseCount`, and keeps the repeated
subexpressions that can raise evaluated on the rows the FILTER drops (`CASE WHEN p THEN arg ELSE
spark_eval_discard(NULL, h...) END`; the argument stays unwrapped when it is itself hoisted). An operator Spark runs
without whole-stage code keeps every FILTER protective: an imperative aggregate (`collect_list`, `percentile`,
`approx_count_distinct`, ...), a min / max / first / last / max_by buffer of a string, binary or nested type, a
DISTINCT aggregate, or one the table does not know. 37 hand shapes match live 3.5.10;
`test/cases/aggregate_filter_hoisting.sql` (22 statements over a parquet table, default and ANSI goldens) pins
them. Not emulated (plan-dependent): `spark.sql.codegen.wholeStage=false`, more than `spark.sql.codegen.maxFields`
fields, a CodegenFallback expression in the operator, `spark.sql.execution.replaceHashWithSortAgg`.

### The sweep worker's memory (round 10)

A full seed-9125 sweep failed 15 `rank(b) OVER (...)` statements with `Out of Memory Error: Failed to allocate
block of 262144 bytes`, which pass alone. Measured with one sweep worker (`DuckRunner`: `memory_limit` 2048 MB,
`RLIMIT_AS` its start plus 4096 MB) running the sweep's 14,259 statements in order, VmSize / VmRSS sampled every 100:

| statements | VmSize (MB) | VmRSS (MB) | |
|---|---:|---:|---|
| 0 | 373 | 95 | start |
| 2,000 - 8,300 | 810 - 821 | 158 - 175 | flat over about 6,000 statements |
| 8,351 - 8,355 | 4,386 - 4,453 | 2,244 - 2,353 | `range(100, 9223372036854775807L)` and two others: a genuine out-of-memory |
| 8,400 - 9,400 | 4,453 | about 2,244 | stays at the allocator's high-water mark, next to the limit: `rank` cannot allocate |
| 9,500 - 14,259 | 378 - 719 | 100 - 173 | after a worker restart, flat |

Per function, `range` accounts for 3,632 MB of the growth, `approx_percentile` 283, `try_divide` 264, the rest at
most 52, each a single step: no function grows linearly, so no leak. The sweep reruns an out-of-memory statement in
a fresh worker before it records it, and restarts the worker after one that fails there too (round 10), so a size
argument no longer leaves the worker unable to allocate for the statements after it.
