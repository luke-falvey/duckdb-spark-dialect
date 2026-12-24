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
| `struct-empty-field-name` | 3 | engine limit (result type only) | A release build accepts a mixed empty / named STRUCT, but the invariant is asserted only in DEBUG builds, `struct_extract(s, '')` rejects the empty key, and Arrow output renames the field: a workaround would rely on behaviour DuckDB does not guarantee. The dialect names such a field `__spark_empty_name`; values, field access, `to_json` and `typeof` show the empty name, only the result column's type keeps the placeholder (`named_struct('', v)` 2 cases fixed in phase 7). | U4 (corrected) |
| `duckdb-struct-duplicate-field-names` | 2 | engine limit (result type only) | As above. The dialect names each repeated field `__spark_dup_<position>_<name>`: `to_json`, `to_csv`, `typeof`, `s.*`, `inline` and field access (AMBIGUOUS_REFERENCE_TO_FIELDS) behave as Spark's; only the result column's type keeps the placeholders (4 cases fixed in phase 7). A column reference `s.a` binds through DuckDB's struct_extract, so its error is DuckDB's. | U13 (corrected) |
| `timestamp-extreme-instants` | 16 | engine limit | Spark saturates at INT64 microseconds (`Cast.scala:680`), deterministically. INT64_MAX is DuckDB's `infinity` (NULL in the dialect), and INT64_MIN west of UTC overflows the dialect's wall clock. Integral seconds now go through a saturating kernel in every zone, so 1027 / 1028 under `America/Los_Angeles` are NULL as in UTC instead of DuckDB's range error; they still differ from Spark by the `infinity` sentinel. Giving them the finite wall clock that Spark's instant has west of UTC was tried and reverted (phase 6): that wall clock's instant is still `infinity`, so every ICU conversion between wall clocks and instants (casts, interval arithmetic, `to_utc_timestamp` / `from_utc_timestamp`, `window`, `date_format`'s zone offset, which prints `Z` / `PDT` for such a far-future value) would need its own saturated branch. `types__timestamp_far_values.sql` 2, 10, 11 and 13 are the same limit: a DOUBLE cast, a decimal or double `timestamp_seconds` and `timestamp_micros` that reach INT64_MAX. The negative side is the same limit: -INT64_MAX microseconds is DuckDB's `-infinity`, so `timestamp_seconds` of exactly -9223372036854.775807 raises "Timestamp microseconds out of range" where Spark gives Long.MinValue + 1 (INT64_MIN itself is a valid DuckDB value and works). | U14 |
| `duckdb-zero-column-result` | 2 | engine limit | Confirmed. Also blocked in execution (`ExpressionExecutor`, `DataChunk::DeriveSize`, `LogicalDummyScan`). | U16 |
| `strict-double-quoted-relation` | 3 | engine limit (client) | duckdb-python quotes user-chosen names in the SQL it generates (`FROM "t"`, `AS "zz"`). No hook tells them from typed SQL. Strict already breaks `set_alias`, `join` and `from_df` (decision D9). | U18 (retargeted to duckdb-python) |
| `strict-routine-before-relation` | 0 | **fixed** (phase 3) | A name inside an expression subquery (scalar, EXISTS, IN) that is no Spark function is not rejected while parsing: the subquery's leftmost query block gets `FROM spark_bind_error(<message>)`, which raises UNRESOLVED_ROUTINE when DuckDB binds that block (after the enclosing FROM, before the subquery's own relations). Top-level names are still rejected while parsing (LookupFunctions). | U19 withdrawn |
| `table-argument` | 0 | **fixed** (phase 3) | `TABLE t` / `TABLE(t)` as an argument of `range` or a generator in FROM: the call becomes `spark_table_command_error(<relation>, <message>)`, which resolves the relation (TABLE_OR_VIEW_NOT_FOUND) and raises Spark's UNEXPECTED_INPUT_TYPE / DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE. `TABLE(query)` stays a syntax error (no case). | U20 withdrawn |
| `strict-unbound-parameters` | 0 | **fixed** (phase 3) | `:p` where an operand starts becomes DuckDB's `$p` (tokenizer); `ClientContextState::QueryEnd` rewrites DuckDB's missing-values error to UNBOUND_SQL_PARAMETER in spark_strict (prototyped: the CLI and `execute()` see it; the Python relation API raises `?`'s before the query starts). | U21 resolved in the dialect |
| `parquet-file-statistics` | 7 | not reproducible | The parquet byte counts depend on the writer and the task count. Case 54 is a JSON CTAS whose `transient_lastDdlTime` is a wall-clock value. Spark's own suite masks both. | D1, D8 |
| `regex-lookbehind` | 7 | decision | Java regex lookbehind. Not audited. | D4 |
| `regex-lookahead-count` | 1 | decision | Java regex lookahead in `regexp_count`. Not audited. | D4 |
| `central-moment-partitions` | 2 | partition-dependent | `local[2]`, two 2-row partitions, gives 2.5 (the golden); `local[1]` and `local[4]` give 2.5000000049670534. `var_pop` / `stddev_pop` now use the dialect's CentralMomentAgg (as `var_samp`) and give 2.5000000049670534, Spark's `local[1]` value. | D5 |
| `decimal-sum-distinct-partitions` | 3 | plan-dependent | `CheckOverflowInSum` raises at final evaluation. The class depends on whether the sum went through an UnsafeRow buffer: AQE and the shuffle partitions decide, never the master. (220 and 221 moved to `decimal-sum-distinct-one-distinct-plan`.) | none |
| `decimal-sum-distinct-one-distinct-plan` | 33 | decision (D10) | Deterministic per input, shaped by Spark's one-distinct plan: next to one DISTINCT column set (after EliminateDistinct), a decimal sum / avg is summed per distinct key first, checked on every row (ARITHMETIC_OVERFLOW / NULL), then the partials are added exactly (NUMERIC_VALUE_OUT_OF_RANGE). Emulation is available at a cost, not enabled: a keyed aggregate (PR #56, c59daa5) is 6-38x slower on `sum(DECIMAL(38)), count(DISTINCT)` and its map does not spill (20M keys: 37.8 s / 3.2 GB against 0.98 s / 442 MB); Spark's two-stage plan (inner aggregate by the distinct columns) is parked. | D10 |
| `histogram-numeric-partitions` | 9 | partition-dependent | `local[1]` gives the dialect's bins, `local[2]` and `[4]` the golden's. | D5 |
| `float-signed-zero-ties` | 4 | plan-dependent (595); default-plan deterministic (600) | `min` / `max` keep the first of equal values for every partitioning; the dialect's float `max` / `min` now do too (599 fixed: a first-wins aggregate keeping DuckDB's name and statistics). The order of an ORDER BY tie depends on AQE and the partition count; a window's tie order is stable. | D8 |
| `spark-jvm-identity-hash` | 14 | not reproducible | `[B@` plus the identity hash, different in every run, even within one session. | none |
| `spark-defect-range-runtime-replaceable` | 5 | Spark defect | Deterministic INTERNAL_ERROR (`Range.castAndEval`). | D7 |
| `spark-defect-to-timestamp-numeric-format` | 11 | Spark defect | Deterministic INTERNAL_ERROR (`CheckAnalysis.scala:331-332`). Fixed only on `master`, which matches the dialect. | D7 |
| `spark-defect-element-at-ansi-null-index` | 1 | plan-dependent Spark defect | `0` over `VALUES`, `3` with codegen, `NULL` without. | none |
| `spark-defect-in-subquery-in-aggregate` | 7 | Spark defect | SPARK-47070, fixed in 4.0.0 (`wrapExistsInAggregateFunction`). spark_strict reproduces it. | none |
| `spark-defect-values-subquery` | 4 | Spark defect | `ResolveSubquery` skips `UnresolvedInlineTable`, so CheckAnalysis checks the raw subquery plan. The outcome is deterministic and decided by the subquery's syntax: TABLE_OR_VIEW_NOT_FOUND, UNRESOLVED_COLUMN, INTERNAL_ERROR (these cases), or the dialect's INVALID_INLINE_TABLE for an already-resolved subquery. | D7 |
| `spark-defect-join-condition-correlated-subquery` | 5 | plan-dependent Spark defect | A correlated EXISTS / IN in ON always fails (fixed in 4.0), but the error depends on pushdown, the join strategy and codegen: INTERNAL_ERROR, a stage failure, or an unclassified ClassCastException. The dialect gives the 4.0 semantics. | none |

Known differences of the fuzzers that are no xfail ids (`test/fuzz/known_differences.toml`) and are engine-plan
differences: a DOUBLE `avg` / `sum` under GROUPING SETS / ROLLUP / CUBE whose partial sums pass 2^53 rounds otherwise
than Spark, which aggregates each set from the rows; DuckDB combines the finest groups' states (U24).

**Without an xfail id: float aggregates follow Spark's partition layout.** Spark 3.5.10 updates each input
partition's rows with an aggregate's update formula and merges the partial buffers with its merge formula, so the
last bits of a DOUBLE result depend on how the rows were split. For a VALUES table (LocalTableScan,
`parallelize(rows, min(rows, parallelism))`) `local[1]` and `local[2]` give different answers to the same query:
`var_pop` of 2147483664, 2147483664, 2147483672, 2147483672, 2147483656, 2147483664, 2147483664 is 26.12244902111237
on `local[1]` and 26.122448771989273 on `local[2]` (the harness; a Python model of the two slices reproduces both to
the bit). The dialect uses Spark's CentralMomentAgg / Covariance / PearsonCorrelation formulas but merges every row
as a one-row state, which is Spark whenever no partition holds more than one row: 26.122449021112367 here. A DuckDB
aggregate cannot see Spark's row-to-partition layout (it follows the global row position, joins and shuffles), so
this is a known difference of the fuzzers bounded to a relative difference of 1e-7 (`rel_tol` in
`test/fuzz/known_differences.toml`; covar_pop / covar_samp / corr / regr_* differ the same way, around 1e-9), with
`moment_partition_layout.sql` (`@exact`) pinning the cases that agree: two rows, exact arithmetic, ROLLUP and
window frames over exact inputs. A DOUBLE `sum` / `avg` reassociates the same way (1e16 and six 1.0 sum to
1.0000000000000004E16 on `local[2]`, 1.0E16 in the dialect and on `local[1]`); that is within the harness's 1e-9
relative float tolerance unless the sum cancels.

**Without an xfail id: a huge list is killed, not refused (U26).** DuckDB builds a list's elements outside
`memory_limit` (about 90 bytes per element in `generate_series` / `range`, and in the dialect's `sequence`), so a list
under Spark's array size limit of 2147483632 elements but above roughly the free memory / 90 elements (for example
`sequence` over 2.15e9 seconds) kills the process for lack of memory, where Spark's JVM throws OutOfMemoryError. The
dialect raises Spark's `_LEGACY_ERROR_TEMP_2161` above the limit and the boundary and granularity errors of
TemporalSequenceImpl; it adds no lower cap of its own (coordinator decision, 2026-12-08).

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

Decided after the phase 8 audit (phase 6, D10): `decimal-sum-distinct-one-distinct-plan` above. Spark expert ruling (live
3.5.10, COALESCE(1)): the per-key partial is checked after every row and merge and stays NULL once it overflows;
try_sum / try_avg are NULL; NULL keys are a key, -0.0 / 0.0 and NaNs one key; duplicate-agnostic DISTINCT aggregates
(max, min, bit_and, bit_or, collect_set, first, last, any_value) are not distinct column sets (EliminateDistinct), an
unused DISTINCT aggregate is pruned, a volatile DISTINCT argument is an analysis error. The dialect's choice between the
grouped and the exact ungrouped decimal sum now ignores duplicate-agnostic DISTINCT aggregates. The grouped variant's
per-row check runs per DuckDB thread-local state and at every merge, so with a scan split into several states an
excursion that Spark's serial COALESCE(1) run never sees can be flagged (and the reverse): the order is DuckDB's
scheduling, not the input's.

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
