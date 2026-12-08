# Group F: the remaining engine limits (phase 8 record)

Each id left in group F of `scripts/scoreboard.py` (`test/xfail.toml`), with its ruling and, for an engine limit,
the upstream draft (`upstream_drafts.md`). An id is in one of these kinds:

- **engine limit**: DuckDB v2.0.1 cannot represent or evaluate it from an extension. There is an upstream draft.
- **Spark defect**: Spark 3.5.10 fails internally or gives a wrong result. It is not a target, and the dialect
  gives the intended result.
- **partition-dependent**: Spark's result depends on its partitioning or plan, so it is not a property of Spark.
  Equality would only mean "equal to the golden's layout" (plan section 6).
- **decision**: blocked on a decision in plan section 7.

| id | cases | kind | ruling | upstream / decision |
|---|---:|---|---|---|
| `range-frame-bounds` | 3 | engine limit | Spark expert (3.5.10 source): a RANGE bound is `Add(key, offset)`. Without ANSI it wraps past INT64, and a NULL bound sorts like a NULL key. Both give empty frames. DuckDB raises for a bound behind the current row and reads a NULL bound as the peer group. | U11 |
| `duckdb-derived-duplicate-names` | 16 | engine limit | Spark expert: Spark keeps duplicate names through a subquery alias (ambiguous only when referenced). DuckDB's `BindContext::AliasColumnNames` renames them. Reclassified from `names-duplicate-columns` (phase 7): the generated names of a derived table or CTE with two columns of one name (`x`, `x_1`), the same renaming (DuckDB expert: `BindContext::AddSubquery`, `QueryResult::DeduplicateColumns`). | U12 |
| `duckdb-zero-length-identifier` | 43 | engine limit | Spark expert: Spark accepts the empty identifier. DuckDB's tokenizer and binder reject or rename it. Reclassified from `names-empty-alias` (phase 7): Spark names a column by the empty text of an empty literal (`SELECT ''`); DuckDB reads an empty alias as no alias (`ParsedExpression::GetAlias().empty()`), so the column keeps DuckDB's name. | U9 |
| `struct-empty-field-name` | 4 | engine limit | `named_struct('', v)`: DuckDB reads empty field names as an unnamed ROW and cannot mix them with named fields. | U4 |
| `duckdb-struct-duplicate-field-names` | 6 | engine limit | Spark's CreateNamedStruct keeps duplicate field names. DuckDB's STRUCT field names are unique, case-insensitively (`LogicalType::Verify`, `struct_pack`, struct casts). | U13 |
| `timestamp-extreme-instants` | 12 | engine limit | Spark saturates at INT64 microseconds. DuckDB reserves INT64_MAX for `infinity`, and the dialect's session wall clock overflows past INT64_MIN west of UTC. | U14 |
| `duckdb-zero-column-result` | 2 | engine limit | Spark expert (live 3.5.10): a quoted regex column (`quotedRegexColumnNames=true`) that matches no column selects zero columns: an empty schema, one empty row per input row. Engine expert: no v2.0.1 path gives a zero-column result (parser `SELECT FROM`, binder empty select list and `ExpandStarExpression`, table functions, Arrow input, the C API all need a column). | U16 |
| `duckdb-lateral-alias-before-outer-reference` | 1 | engine limit | DuckDB engine expert: inside a LATERAL subquery Spark resolves a name as an outer reference before a lateral column alias of its own select list; DuckDB v2.0.1 tries the lateral alias first (`bind_columnref_expression.cpp`, `TryResolveAliasReference` before `BindInEnclosingScope`) with no hook to reorder, and the parser cannot know which outer relation (a view) has the name (`spark_corpus__join-lateral.sql` case 39). | U17 |
| `strict-double-quoted-relation` | 3 | engine limit | Spark expert (live 3.5.10): `FROM "t"` is PARSE_SYNTAX_ERROR when `spark.sql.ansi.doubleQuotedIdentifiers` is off. DuckDB's clients generate `FROM "<relation>"` statements through the dialect, so spark_strict keeps a relation name a name. | U18 |
| `strict-routine-before-relation` | 4 | engine limit | Spark expert (live 3.5.10): `LookupFunctions` does not look into subqueries, which are analyzed after the enclosing relations resolve, so a missing table wins over an unknown function in a subquery. spark_strict checks function names while parsing (no binder hook per query node). | U19 |
| `table-argument` | 2 | engine limit | Spark expert (live 3.5.10): `TABLE(t)` is a table argument passed as a struct of the table's columns (UNEXPECTED_INPUT_TYPE). DuckDB's grammar has no table argument. | U20 |
| `strict-unbound-parameters` | 2 | engine limit | Spark expert (live 3.5.10): `SELECT ?` / `SELECT :p` without arguments are UNBOUND_SQL_PARAMETER. DuckDB's client API binds parameters, with no hook to classify a missing one; `:p` is not DuckDB syntax. | U21 |
| `parquet-file-statistics` | 7 | not reproducible | Spark expert (live 3.5.10): DESCRIBE ... PARTITION prints the total length of the partition's parquet-mr files (after ANALYZE TABLE; Partition Parameters for CTAS / MSCK REPAIR partitions), which depends on the writer version, footer metadata, compression and task count; Spark's own golden masks the bytes. | none |
| `regex-lookbehind` | 7 | decision | Java regex lookbehind. RE2 has no lookaround, and the std::regex fallback (ECMAScript) has no lookbehind. | D4 (regex engine) |
| `regex-lookahead-count` | 1 | decision | Java regex lookahead in `regexp_count`. RE2 has no lookaround, and `regexp_count` has no std::regex fallback. | D4 (regex engine) |
| `central-moment-partitions` | 2 | partition-dependent | `var_pop` / `var_samp` / `stddev` follow Spark's CentralMomentAgg. Spark's last digits depend on the partition split and merge order (4 VALUES rows scanned as single-row partitions merge exactly to 2.5; one partition in order gives 2.5000000055879354). | none (plan section 6) |
| `decimal-sum-distinct-partitions` | 5 | partition-dependent | Spark expert: an overflowing decimal `sum` / `avg(DISTINCT)` raises ARITHMETIC_OVERFLOW within a partition and NUMERIC_VALUE_OUT_OF_RANGE while merging. Which one depends on AQE and the plan (`types__c12_aggregates_windows.sql` 892; `ansi__values_exact_ansi.sql` 211-212, 220-221). | none |
| `histogram-numeric-partitions` | 9 | partition-dependent | `NumericHistogram.merge` keeps equal values from different partitions in separate bins. `local[1]` gives the dialect's bins. | none |
| `float-signed-zero-ties` | 6 | partition-dependent | Spark expert: the order of -0.0 / 0.0 ties and the first equal value kept by `min` / `max` depend on Spark's sorter and merge order. | none |
| `spark-jvm-identity-hash` | 14 | partition-dependent | `%s` of a BINARY prints `[B@` plus the JVM's per-run identity hash. It differs in every run. | none |
| `spark-defect-range-runtime-replaceable` | 5 | Spark defect | `range(nvl(1, 1))` and similar raise INTERNAL_ERROR (Range evaluates before RuntimeReplaceable is replaced; fixed in Spark 4, SPARK-46818). | none |
| `spark-defect-to-timestamp-numeric-format` | 11 | Spark defect | `to_timestamp(n, fmt)` raises INTERNAL_ERROR (GetTimestamp rejects the numeric input that ParseToTimestamp admits). | none |
| `spark-defect-element-at-ansi-null-index` | 1 | Spark defect | Under ANSI, `element_at(array(1, 2, 3), NULL)` returns 0 (nullability taken from the array). | none |
| `spark-defect-in-subquery-in-aggregate` | 7 | Spark defect | SPARK-47070 (fixed in 4.0.0, not backported; Spark expert, live 3.5.10): an IN / EXISTS subquery over grouping columns in the select list of an aggregate query passes analysis, then planning fails (IllegalStateException: Couldn't find exists#..). spark_strict reproduces the failure; the lenient dialect returns the rows the query means. | none |
| `spark-defect-values-subquery` | 4 | Spark defect | Spark expert (3.5.10 source): `ResolveSubquery` (Analyzer.scala:2538-2556) does not visit `UnresolvedInlineTable`, so a subquery in `VALUES` is never analysed and CheckAnalysis raises INTERNAL_ERROR "Found the unresolved operator". `ResolveInlineTables` requires foldable rows, and a subquery is not foldable; Spark 4.0/4.1 reject a scalar subquery (SCALAR_SUBQUERY_IN_VALUES). The dialect raises INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE. | none |
| `spark-defect-join-condition-correlated-subquery` | 5 | Spark defect | Spark expert (3.5.10 source): `PullupCorrelatedPredicates` and `RewritePredicateSubquery` (optimizer/subquery.scala) ignore `Join`, so a correlated EXISTS / IN in an ON clause keeps its outer reference and fails at codegen or planning (INTERNAL_ERROR, a ClassCastException for FULL JOIN) although CheckAnalysis accepts it. Spark 4.0 rewrites it into an ExistenceJoin. The dialect runs the join with standard semantics. | none |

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

Group D (settings) also keeps one engine limit, outside group F: `conf-rejected` for
`spark.sql.legacy.allowNegativeScaleOfDecimal` (1 case). Spark expert (live 3.5.10): under true `1E10BD` is
`decimal(1,-10)`, arithmetic keeps negative scales (`decimal(3,-20)`), values pass 10^38 and print as `1E+10`.
Engine expert: DuckDB's DECIMAL scale is unsigned and at most the width, 38 digits (`DecimalTypeInfo`,
`Decimal::IsValidWidthScale`), and an alias or a STRUCT carrier changes `typeof` and the client's values. Upstream U15.
