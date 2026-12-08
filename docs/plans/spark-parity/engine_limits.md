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
| `duckdb-derived-duplicate-names` | 1 | engine limit (names) | Spark keeps duplicate names; DuckDB renames them in `AliasColumnNames` and `BindCTE`. The dialect's post-bind undoes a `_<n>` suffix (UndoDuplicateNameSuffixes: an earlier result column is the stem, the statement and the views it reads never spell the name outside literals and comments, the column is not a table column of that name, and no aggregate or set operation sits between). Left: `join-lateral` 40, a column of an aggregate. A reference to a duplicate (AMBIGUOUS_REFERENCE) stays DuckDB's. | U12 (corrected, low priority) |
| `struct-empty-field-name` | 5 | engine limit | A release build accepts a mixed empty / named STRUCT, but the invariant is asserted only in DEBUG builds, `struct_extract(s, '')` rejects the empty key, and Arrow output renames the field: a workaround would rely on behaviour DuckDB does not guarantee. | U4 (corrected) |
| `duckdb-struct-duplicate-field-names` | 6 | engine limit | As above. Also: Spark rejects a reference to a duplicated field (AMBIGUOUS_REFERENCE_TO_FIELDS), and Python's dict drops duplicates. | U13 (corrected) |
| `timestamp-extreme-instants` | 12 | engine limit | Spark saturates at INT64 microseconds (`Cast.scala:680`), deterministically. INT64_MAX is DuckDB's `infinity` (NULL in the dialect), and INT64_MIN west of UTC overflows the dialect's wall clock. Integral seconds now go through a saturating kernel in every zone, so 1027 / 1028 under `America/Los_Angeles` are NULL as in UTC instead of DuckDB's range error; they still differ from Spark by the `infinity` sentinel. | U14 |
| `duckdb-zero-column-result` | 2 | engine limit | Confirmed. Also blocked in execution (`ExpressionExecutor`, `DataChunk::DeriveSize`, `LogicalDummyScan`). | U16 |
| `strict-double-quoted-relation` | 3 | engine limit (client) | duckdb-python quotes user-chosen names in the SQL it generates (`FROM "t"`, `AS "zz"`). No hook tells them from typed SQL. Strict already breaks `set_alias`, `join` and `from_df` (decision D9). | U18 (retargeted to duckdb-python) |
| `strict-routine-before-relation` | 4 | **fixable** | DuckDB binds FROM before expressions. Defer the check of a name inside an expression subquery to a marker whose bind raises UNRESOLVED_ROUTINE. | U19 withdrawn |
| `table-argument` | 2 | **fixable** | Grammar alternatives for `TABLE ...` in table-function arguments, plus a pre-bind error. | U20 withdrawn |
| `strict-unbound-parameters` | 2 | **fixable** (pending a prototype) | `:p` → `$p` in the tokenizer. The experts disagree on whether `ClientContextState::QueryEnd` can rewrite the missing-values error. | U21 (reduced) |
| `parquet-file-statistics` | 7 | not reproducible | The parquet byte counts depend on the writer and the task count. Case 54 is a JSON CTAS whose `transient_lastDdlTime` is a wall-clock value. Spark's own suite masks both. | D1, D8 |
| `regex-lookbehind` | 7 | decision | Java regex lookbehind. Not audited. | D4 |
| `regex-lookahead-count` | 1 | decision | Java regex lookahead in `regexp_count`. Not audited. | D4 |
| `central-moment-partitions` | 2 | partition-dependent | `local[2]`, two 2-row partitions, gives 2.5 (the golden); `local[1]` and `local[4]` give 2.5000000049670534. `var_pop` / `stddev_pop` now use the dialect's CentralMomentAgg (as `var_samp`) and give 2.5000000049670534, Spark's `local[1]` value. | D5 |
| `decimal-sum-distinct-partitions` | 3 | plan-dependent | `CheckOverflowInSum` raises at final evaluation. The class depends on whether the sum went through an UnsafeRow buffer: AQE and the shuffle partitions decide, never the master. (220 and 221 fixed: a sum beside one DISTINCT column set is summed per distinct key.) | none |
| `histogram-numeric-partitions` | 9 | partition-dependent | `local[1]` gives the dialect's bins, `local[2]` and `[4]` the golden's. | D5 |
| `float-signed-zero-ties` | 4 | plan-dependent (595); default-plan deterministic (600) | `min` / `max` keep the first of equal values for every partitioning; the dialect's float `max` / `min` now do too (599 fixed: a first-wins aggregate keeping DuckDB's name and statistics). The order of an ORDER BY tie depends on AQE and the partition count; a window's tie order is stable. | D8 |
| `spark-jvm-identity-hash` | 14 | not reproducible | `[B@` plus the identity hash, different in every run, even within one session. | none |
| `spark-defect-range-runtime-replaceable` | 5 | Spark defect | Deterministic INTERNAL_ERROR (`Range.castAndEval`). | D7 |
| `spark-defect-to-timestamp-numeric-format` | 11 | Spark defect | Deterministic INTERNAL_ERROR (`CheckAnalysis.scala:331-332`). Fixed only on `master`, which matches the dialect. | D7 |
| `spark-defect-element-at-ansi-null-index` | 1 | plan-dependent Spark defect | `0` over `VALUES`, `3` with codegen, `NULL` without. | none |
| `spark-defect-in-subquery-in-aggregate` | 7 | Spark defect | SPARK-47070, fixed in 4.0.0 (`wrapExistsInAggregateFunction`). spark_strict reproduces it. | none |
| `spark-defect-values-subquery` | 4 | Spark defect | `ResolveSubquery` skips `UnresolvedInlineTable`, so CheckAnalysis checks the raw subquery plan. The outcome is deterministic and decided by the subquery's syntax: TABLE_OR_VIEW_NOT_FOUND, UNRESOLVED_COLUMN, INTERNAL_ERROR (these cases), or the dialect's INVALID_INLINE_TABLE for an already-resolved subquery. | D7 |
| `spark-defect-join-condition-correlated-subquery` | 5 | plan-dependent Spark defect | A correlated EXISTS / IN in ON always fails (fixed in 4.0), but the error depends on pushdown, the join strategy and codegen: INTERNAL_ERROR, a stage failure, or an unclassified ClassCastException. The dialect gives the 4.0 semantics. | none |

Group G keeps three Spark-defect ids outside this table, all under decision D7:

- `error-class-spark-classcast-defect` (118);
- `error-class-spark-unwrapped-jdk` (18);
- `error-class-spark-internal-error` (4). Its `array_sort` case is plan-dependent, not deterministic.

Fixed after the phase 8 audit (phase 6): `range-frame-bounds` (a CASE over the window with an empty-frame predicate,
`range_frame_empty`: Spark's bound wrapped at the key type's width without ANSI, or a NULL bound from a `'NaN'` offset;
DuckDB is given offset 0 for those rows), `duckdb-zero-length-identifier` (a placeholder name for ``` `` ```,
`IDENTIFIER('``')` and empty generated names, renamed to `""` after binding, in DESCRIBE, SHOW COLUMNS, type text and
generated names too; only a struct field's name in a result type keeps the placeholder, `struct-empty-field-name`) and `duckdb-lateral-alias-before-outer-reference` (an item of a derived table
without FROM that reads its own alias's name gets a placeholder alias; the derived table's column list restores it).
Also fixed: the two deterministic `decimal-sum-distinct-partitions` cases (220, 221). Spark plans an ungrouped
aggregate with one DISTINCT column set and no FILTER on it as hash aggregates grouped by the distinct columns, so a
decimal sum / avg beside it is summed per distinct key first, checked on every row (ARITHMETIC_OVERFLOW under ANSI,
NULL otherwise, once a key's partial passes the sum width), and the partials are then added exactly
(NUMERIC_VALUE_OUT_OF_RANGE for a total that does not fit). The plan pass gives such a DECIMAL(29-38) sum / avg the
distinct columns as more arguments and a keyed aggregate (`KeyedDecimalImpl`, `src/spark_aggregates.cpp`); Spark expert
ruling, live 3.5.10 under COALESCE(1) (`test/cases/decimal_sum_beside_distinct.sql` and its ANSI twin). With more
partitions, AQE or interpreted aggregation Spark's class for a total overflow can change, which stays plan-dependent.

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
