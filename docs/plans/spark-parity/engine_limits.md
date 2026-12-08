# Group F: the remaining engine limits (phase 8 record)

Each id left in group F of `scripts/scoreboard.py` (`test/xfail.toml`), with its ruling and, for an engine limit,
the upstream draft (`upstream_drafts.md`). An id is in one of these kinds:

- **engine limit**: DuckDB v2.0.1 cannot represent or evaluate it from an extension. There is an upstream draft.
- **Spark defect**: Spark 3.5.10 fails internally or gives a wrong result. It is not a target, and the dialect
  gives the intended result.
- **partition-dependent**: Spark's result depends on its partitioning or plan, so it is not a property of Spark.
  Equality would only mean "equal to the golden's layout" (plan section 6).
- **decision**: blocked on a decision in plan section 7.

**Phase 8 audit (2026-12-08).** Every row was re-checked: the Spark expert worked live on pyspark 3.5.10, varying
the master, AQE, the shuffle partitions and ANSI, and the DuckDB engine and PEG parser experts worked from v2.0.1
source. The table shows the corrected kinds; [signoff.md](signoff.md) has the evidence. Two more kinds are used:

- **not reproducible**: the result changes from run to run, or with the writer.
- **fixable**: the earlier "engine limit" ruling was wrong, and an extension-side approach exists (size in
  signoff.md).

| id | cases | kind (after the audit) | ruling | upstream / decision |
|---|---:|---|---|---|
| `range-frame-bounds` | 3 | **fixable** (these cases); engine limit in general | Spark casts the bound to the INT key (`'NaN'` becomes NULL) and wraps `Add(key, offset)` without ANSI. A wrapped bound, or a NULL end bound under NULLS FIRST, gives an empty frame. DuckDB fails earlier than recorded, in `BindRangeExpression` (overflow in its checked `+`; a NULL offset). A CASE wrapper with an empty-frame predicate covers the listed cases. | U11 (narrowed) |
| `duckdb-derived-duplicate-names` | 16 | **fixable** (names only) | Spark keeps duplicate names. DuckDB renames them in `AliasColumnNames` and `BindCTE`, but not at the top level, and the planner extension's post-bind hook can restore Spark's names. A reference to a duplicate (AMBIGUOUS_REFERENCE) stays DuckDB's. | U12 (corrected, low priority) |
| `duckdb-zero-length-identifier` | 44 | **fixable** | Three naming paths: 42 untagged casts and literals named by their empty text, case 7 named after a real column, and case 79, which is PARSE_EMPTY_STATEMENT. The fix: a placeholder name, set to `""` in post-bind, plus a tokenizer mask for ``` `` ```. | U9 (narrowed) |
| `struct-empty-field-name` | 4 | engine limit | A release build accepts a mixed empty / named STRUCT, but the invariant is asserted only in DEBUG builds, `struct_extract(s, '')` rejects the empty key, and Arrow output renames the field: a workaround would rely on behaviour DuckDB does not guarantee. | U4 (corrected) |
| `duckdb-struct-duplicate-field-names` | 6 | engine limit | As above. Also: Spark rejects a reference to a duplicated field (AMBIGUOUS_REFERENCE_TO_FIELDS), and Python's dict drops duplicates. | U13 (corrected) |
| `timestamp-extreme-instants` | 12 | engine limit (10); **fixable** (2) | Spark saturates at INT64 microseconds (`Cast.scala:680`), deterministically. INT64_MAX in UTC is DuckDB's `infinity`, and INT64_MIN west of UTC overflows the dialect's wall clock. Cases 1027 and 1028 under `America/Los_Angeles` have a finite wall clock, and a kernel that saturates in int64 reaches them. | U14 |
| `duckdb-zero-column-result` | 2 | engine limit | Confirmed. Also blocked in execution (`ExpressionExecutor`, `DataChunk::DeriveSize`, `LogicalDummyScan`). | U16 |
| `duckdb-lateral-alias-before-outer-reference` | 1 | **fixable** | Spark prefers a lateral alias, but an item's own alias is not visible to it. DuckDB's `TryResolveAliasReference` throws for a self or forward alias; `OnPlanningError` can rename it and bind again. | U17 (rewritten) |
| `strict-double-quoted-relation` | 3 | engine limit (client) | duckdb-python quotes user-chosen names in the SQL it generates (`FROM "t"`, `AS "zz"`). No hook tells them from typed SQL. Strict already breaks `set_alias`, `join` and `from_df` (decision D9). | U18 (retargeted to duckdb-python) |
| `strict-routine-before-relation` | 4 | **fixable** | DuckDB binds FROM before expressions. Defer the check of a name inside an expression subquery to a marker whose bind raises UNRESOLVED_ROUTINE. | U19 withdrawn |
| `table-argument` | 2 | **fixable** | Grammar alternatives for `TABLE ...` in table-function arguments, plus a pre-bind error. | U20 withdrawn |
| `strict-unbound-parameters` | 2 | **fixable** (pending a prototype) | `:p` → `$p` in the tokenizer. The experts disagree on whether `ClientContextState::QueryEnd` can rewrite the missing-values error. | U21 (reduced) |
| `parquet-file-statistics` | 7 | not reproducible | The parquet byte counts depend on the writer and the task count. Case 54 is a JSON CTAS whose `transient_lastDdlTime` is a wall-clock value. Spark's own suite masks both. | D1, D8 |
| `regex-lookbehind` | 7 | decision | Java regex lookbehind. Not audited. | D4 |
| `regex-lookahead-count` | 1 | decision | Java regex lookahead in `regexp_count`. Not audited. | D4 |
| `central-moment-partitions` | 2 | partition-dependent | `local[2]`, two 2-row partitions, gives 2.5; `local[1]` and `local[4]` give 2.5000000049670534. The dialect's 2.5000000055879354 matches neither: its update is not Spark's sequential one. | D5 |
| `decimal-sum-distinct-partitions` | 5 | plan-dependent (3); **fixable** (2) | `CheckOverflowInSum` raises at final evaluation. The class depends on whether the sum went through an UnsafeRow buffer: AQE and the shuffle partitions decide, never the master. 220 and 221 are deterministic, and the dialect raises the opposite classes. | none |
| `histogram-numeric-partitions` | 9 | partition-dependent | `local[1]` gives the dialect's bins, `local[2]` and `[4]` the golden's. | D5 |
| `float-signed-zero-ties` | 6 | plan-dependent (595); default-plan deterministic (600); **fixable** (599) | `min` / `max` keep the first of equal values for every partitioning, and the dialect keeps the last. The order of an ORDER BY tie depends on AQE and the partition count; a window's tie order is stable. | D8 |
| `spark-jvm-identity-hash` | 14 | not reproducible | `[B@` plus the identity hash, different in every run, even within one session. | none |
| `spark-defect-range-runtime-replaceable` | 5 | Spark defect | Deterministic INTERNAL_ERROR (`Range.castAndEval`). | D7 |
| `spark-defect-to-timestamp-numeric-format` | 11 | Spark defect | Deterministic INTERNAL_ERROR (`CheckAnalysis.scala:331-332`). Fixed only on `master`, which matches the dialect. | D7 |
| `spark-defect-element-at-ansi-null-index` | 1 | plan-dependent Spark defect | `0` over `VALUES`, `3` with codegen, `NULL` without. | none |
| `spark-defect-in-subquery-in-aggregate` | 7 | Spark defect | SPARK-47070, fixed in 4.0.0 (`wrapExistsInAggregateFunction`). spark_strict reproduces it. | none |
| `spark-defect-values-subquery` | 4 | Spark defect (added by phase 2c after the audit; Spark-checked in signoff.md) | Spark expert (3.5.10 source): `ResolveSubquery` (Analyzer.scala:2538-2556) does not visit `UnresolvedInlineTable`, so a subquery in `VALUES` is never analysed and CheckAnalysis raises INTERNAL_ERROR "Found the unresolved operator". `ResolveInlineTables` requires foldable rows, and a subquery is not foldable; Spark 4.0/4.1 reject a scalar subquery (SCALAR_SUBQUERY_IN_VALUES). The dialect raises INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE. | D7 |
| `spark-defect-join-condition-correlated-subquery` | 5 | Spark defect (added by phase 2c after the audit; Spark-checked in signoff.md) | Spark expert (3.5.10 source): `PullupCorrelatedPredicates` and `RewritePredicateSubquery` (optimizer/subquery.scala) ignore `Join`, so a correlated EXISTS / IN in an ON clause keeps its outer reference and fails at codegen or planning (INTERNAL_ERROR, a ClassCastException for FULL JOIN) although CheckAnalysis accepts it. Spark 4.0 rewrites it into an ExistenceJoin. The dialect runs the join with standard semantics. | D7 |

Group G keeps three Spark-defect ids outside this table, all under decision D7:

- `error-class-spark-classcast-defect` (118);
- `error-class-spark-unwrapped-jdk` (18);
- `error-class-spark-internal-error` (4). Its `array_sort` case is plan-dependent, not deterministic.

Phase 3 residuals outside group F: `from-json-invalid-datetime-pattern` (2, group A, open dialect work): Spark's JSON /
CSV readers fail a record whose datetime pattern the formatter rejects (`Q`) or cannot match (`VV`): null under
PERMISSIVE, MALFORMED_RECORD_IN_PARSING under FAILFAST (Spark expert, live 3.5.10). The dialect raises the pattern
error when the first row is parsed, and its reader converts datetime fields after the malformed-record check, so
FAILFAST cannot see them yet.

Fixed during the phase 8 review: `membership-null-map-evaluation`. Spark expert ruling (3.5.10, live): MapContainsKey
is `ArrayContains(MapKeys(m), k)`, a BinaryExpression that skips the lookup for a NULL map, interpreted and in
codegen. Spark's OptimizeRand also folds `rand() >= 0` to true, so `if(rand() >= 0, m, NULL)` is just `m`. The dialect's
NULL-map guard now treats a map whose only volatility is such a comparison as safe to evaluate twice
(`VolatileAfterOptimizeRand` in `src/spark_functions.cpp`). It does not fold the comparison, because Spark's analysis
checks still see `rand()` (a FILTER with `rand(5) >= 0` is `_LEGACY_ERROR_TEMP_1024`). A truly
volatile map (`rand() >= 0.5`) would still evaluate the lookup eagerly. No case covers that, and Spark's own
subexpression elimination can hoist a repeated lookup out of the guard too (expert caveat).

No `corpus-*` id remains in group F. The renamed ids:

- `corpus-window-frames` → `range-frame-bounds` (U11)
- `corpus-numeric-precision` → `central-moment-partitions`
- `corpus-regex-engine` → `regex-lookahead-count` (D4)

Group D (settings) also keeps one engine limit, outside group F (confirmed by the phase 8 audit): `conf-rejected` for
`spark.sql.legacy.allowNegativeScaleOfDecimal` (1 case). Spark expert (live 3.5.10): under true `1E10BD` is
`decimal(1,-10)`, arithmetic keeps negative scales (`decimal(3,-20)`), values pass 10^38 and print as `1E+10`.
Engine expert: DuckDB's DECIMAL scale is unsigned and at most the width, 38 digits (`DecimalTypeInfo`,
`Decimal::IsValidWidthScale`), and an alias or a STRUCT carrier changes `typeof` and the client's values. Upstream U15.
