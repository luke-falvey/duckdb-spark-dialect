# spark_dialect: Spark SQL for DuckDB v2

[![CI](https://github.com/luke-falvey/duckdb-spark-dialect/actions/workflows/ci.yml/badge.svg)](https://github.com/luke-falvey/duckdb-spark-dialect/actions/workflows/ci.yml)

A DuckDB 2.0 extension that adds a selectable **Spark SQL (3.5)** dialect, built on DuckDB v2's
extensible PEG parser (`DialectExtension`).

```sql
LOAD 'spark_dialect.duckdb_extension';
SET current_dialect = 'spark';      -- also sets dialect_compatibility_mode = 'spark'

SELECT id, skill FROM emp LATERAL VIEW OUTER explode(skills) t AS skill SORT BY id;
SELECT 2147483647 + 1, 7 div 2, 1 / 0, ARRAY(10, 20)[0], 1 <=> NULL, 12 ^ 10, "a string";
-- -2147483648, 3, NULL, 10, false, 6, 'a string'
RESET current_dialect;              -- back to DuckDB SQL; nothing else is affected
```

## Two dialects: `spark` and `spark_strict`

| | `spark` (lenient) | `spark_strict` |
|---|---|---|
| Valid Spark 3.5 SQL | Spark's results | Spark's results |
| DuckDB-only SQL | still works (the dialect is built on DuckDB's grammar and catalog) | raises an error |

`SET current_dialect = 'spark_strict'` raises an error for SQL that Spark 3.5 rejects. It is for checking
that a query is portable to Spark. `spark` stays the default recommendation: it also lets you reach for
a DuckDB feature when you want one. They are separate dialects (not a setting) because DuckDB compiles a
dialect's grammar once.

`spark_strict` rejects:

- **Functions** that are not Spark 3.5 built-ins (`[UNRESOLVED_ROUTINE]`): `list_transform`, `strftime`,
  `unnest`, `string_agg`, `count_star`, `generate_series`, `read_csv`, ... The extension's internal helpers
  (`add`, `cast_value`, `subscript`, ...) cannot be called by name in either dialect. Table functions in
  `FROM` are limited to `range`, `explode`, `explode_outer`, `inline`, `inline_outer`, `posexplode`,
  `posexplode_outer`, `stack`, `json_tuple` and `sql_keywords`.
  In a `json_tuple` projection or non-outer lateral view, field names are literal top-level keys,
  even when empty or containing quotes or backslashes. Duplicate-member selection and value
  rendering still follow DuckDB's JSON extraction, not necessarily Spark's.
- **Literals** Spark lexes as identifiers: `0x1F`, `1_000`, `0b101`, `1L2`, `1e` (`[UNRESOLVED_COLUMN]`).
- **Expression syntax**: `[1, 2]`, `{'a': 1}`, `MAP {...}`, `x::T`, `#1`, `alias: expr`, `lambda x: ...`,
  `TRY()`, `COLUMNS()`, `UNPACK()`, `ROW()`, `* EXCLUDE / EXCEPT / REPLACE / RENAME`, list comprehensions,
  DuckDB operators (`//`, `**`, `^@`, `~`, `GLOB`, `SIMILAR TO`, `->>`), `E'...'` and `$$...$$` strings.
- **Type errors Spark's analyzer raises** (`[DATATYPE_MISMATCH]`): casts Spark refuses (`CAST(true AS BINARY)`,
  `CAST(1 AS DATE)`; Spark's `Cast.canCast`, and the stricter `canAnsiCast` for `TRY_CAST` and under ANSI),
  argument types a function rejects (`date_add(true, 1)`, `md5(1)`: a table generated from Spark's answers by
  `scripts/gen_arg_type_rules.py`), operand types of `/ % div` and unary `+ ~` (`true / 1`, `1 div 1.5D`, `+(true)`),
  `concat` / `concat_ws` of maps, structs and nested arrays, `sort_array` with a non-literal order, inline tables and
  `CASE` / `coalesce` / `IN` / `greatest` / `least` arguments without a common type (`VALUES (1), (true)`,
  `CASE WHEN c THEN true ELSE 'x' END`), `UNION` / `INTERSECT` / `EXCEPT` inputs without one (`INCOMPATIBLE_COLUMN_TYPE`),
  `JOIN ... USING` keys Spark cannot compare, and conditions that are not booleans in `WHERE`, `JOIN ... ON`, an
  aggregate's `FILTER` and `filter(array, x -> ...)`, array functions over elements without a tightest common type
  (`array_remove(array('a'), 3)`: `ARRAY_FUNCTION_DIFF_TYPES`); DuckDB's own type errors inside the extension's
  functions carry the class too.
  So do DuckDB's type errors raised while a `SELECT` binds (a list function, a bitwise operator, ... inside a function
  of the dialect): the statement is bound again to report `[DATATYPE_MISMATCH] <DuckDB's message>`. That uses DuckDB's
  rebind hook, which the CLI and `execute()` honour; the Python relation API (`con.sql()`) binds without it and shows
  DuckDB's message.
  The same hook gives other analysis errors DuckDB raises without a class Spark's: a column neither grouped nor
  aggregated is `MISSING_AGGREGATION` in the select list but `UNRESOLVED_COLUMN` when only `ORDER BY` / `HAVING` read
  it (`UNSUPPORTED_IN_EXISTS_SUBQUERY` when an `IN` / `EXISTS` subquery of that `HAVING` comes first), an aggregate of
  outer columns in a subquery is `CORRELATED_REFERENCE`, a subquery in `HAVING` reading an ungrouped column
  `MISSING_ATTRIBUTES`, `RANGE` frames without / with several `ORDER BY` keys, a window in `GROUP BY` or in an
  aggregate, nested aggregates, a lateral alias in `GROUP BY`, a star of a missing struct column, scalar / `IN`
  subqueries of several columns, a name among `PIVOT` values (bound against the pivot's input: `NON_LITERAL_PIVOT_VALUES`
  or `UNRESOLVED_COLUMN`), `range` / `json_tuple` argument counts. An aggregate's `FILTER` is checked (1024 / 1025)
  before the aggregate's own inputs, `INSERT` into a relation no catalog has is `TABLE_OR_VIEW_NOT_FOUND` before
  anything in its query, and `WINDOW` / `OVER` names and `NATURAL` / `USING` with `JOIN LATERAL` are checked when the
  statement is parsed, as Spark's parser does. `X'1'` (an odd number of digits) is `0x01` in both dialects.
- **Query clauses**: `QUALIFY`, `ASOF` / `POSITIONAL` / `NEAREST` / `JOIN BY`, `USING SAMPLE`,
  `TABLESAMPLE` methods and `<n>%`, `LIMIT <n>%`, statement-level `PIVOT ... ON` / `UNPIVOT ... ON`.
- **Recursive CTEs** (`WITH RECURSIVE`: a `[PARSE_SYNTAX_ERROR]` in Spark 3.5).
- **Errors in a CTE nothing references**: Spark analyzes every CTE of a `SELECT`, so
  `WITH a AS (SELECT no_such_col FROM t) SELECT 1` fails with `[UNRESOLVED_COLUMN.WITH_SUGGESTION]` (before any error
  of the main query). DuckDB binds only referenced CTEs; `spark_strict` binds the others in a separate probe (the
  statement and its plan are unchanged). Not done for a CTE inside a scalar / `EXISTS` / correlated subquery, for a
  command (`CTAS`, `INSERT`: Spark inlines their CTEs too) or under `spark.sql.legacy.ctePrecedencePolicy=LEGACY`.
- **Window aggregates** with `FILTER` or `DISTINCT` (Spark: "Window aggregate function with filter predicate is not
  supported yet", `[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]`).
- **Statements**: `PRAGMA`, `CALL`, `COPY`, `EXPORT` / `IMPORT`, `ATTACH` / `DETACH`, `INSTALL` / `LOAD`,
  `CHECKPOINT`, `VACUUM`, `BEGIN` / `COMMIT`, `PREPARE` / `EXECUTE`, `SUMMARIZE`, `CREATE MACRO / SEQUENCE /
  TYPE / INDEX / SECRET / TRIGGER`, `INSERT OR REPLACE`, `ON CONFLICT`, `RETURNING`.
- **Types** other than Spark's: `HUGEINT`, `UBIGINT`, `UUID`, `JSON`, `BLOB`, `TIME`, `TIMESTAMPTZ`, `UNION`,
  `ENUM`, `T[]`, DuckDB's `STRUCT(...)` / `MAP(...)`.
- **Spark restrictions** that the lenient dialect relaxes: `CREATE TABLE` (also `... AS SELECT`) needs a
  `USING` clause, like Spark without Hive support (`[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]`), and
  `SET key=value` only stores the pair like Spark and never changes a DuckDB setting; a `CHAR` / `VARCHAR(n)` type
  in a `from_json` / `from_csv` schema string (`[UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING]`); an `INTERVAL` (calendar
  interval) or `VOID` column of a `parquet` / `orc` / `csv` table (`json`: `INTERVAL` only,
  `[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE]`); a generator (`explode`, `posexplode`) over a window function.

Rejections carry the error class Spark raises for the construct (`[PARSE_SYNTAX_ERROR]`, `[UNRESOLVED_ROUTINE]`,
...) and point at it (DuckDB's `LINE 1:` caret); a statement the Spark grammar does not accept is
`[PARSE_SYNTAX_ERROR] Syntax error at or near '...'` in both Spark dialects. Limits of strict mode: it only
rejects what the corpus in `test/cases/non_spark.sql` and the rules above cover, not every possible
DuckDB extension (a loaded DuckDB extension's own functions are rejected by name, but its syntax is not
audited).
In `spark_strict` the classes also cover statements other than queries: a relation no catalog has in `CREATE VIEW` /
`CREATE TABLE ... AS` / `INSERT ... SELECT`, `DESCRIBE` and `SHOW` is `TABLE_OR_VIEW_NOT_FOUND`; `IDENTIFIER(...)` of
an empty name is `PARSE_EMPTY_STATEMENT`, of an expression that is not a constant string `NOT_A_CONSTANT_STRING.*`, of
a function name of more than two parts `IDENTIFIER_TOO_MANY_NAME_PARTS`; a table name of more than two parts in the
session catalog is `REQUIRES_SINGLE_PART_NAMESPACE`. A `from_json` / `from_csv` schema string Spark cannot parse is
`UNSUPPORTED_DATATYPE` when it is one unknown type name, else `PARSE_SYNTAX_ERROR` (Spark reports `parseDataType`'s
error), and `to_json`'s options must be a `map()` of strings (`INVALID_OPTIONS.*`).
`spark_strict` also applies the rules of Spark's parser that DuckDB's grammar does not have: a double-quoted text
where Spark wants a name (a string unless `spark.sql.ansi.doubleQuotedIdentifiers`), a multi-unit `INTERVAL` literal
with a from-to unit (`_LEGACY_ERROR_TEMP_0024`), typed literals of other types (`UNSUPPORTED_TYPED_LITERAL`),
`TABLESAMPLE` forms and fractions (`_LEGACY_ERROR_TEMP_0015` / `0064`), `PARTITION BY a, ORDER BY b`,
`GROUP BY WITH ROLLUP`, `()` in `ROLLUP` / `CUBE` (`_LEGACY_ERROR_TEMP_0051`), a frame bound that is not a literal,
`[...]` array syntax and `` `a-b` `` names; and the commands Spark rejects for a datasource table once the table
resolves (`INSERT ... REPLACE WHERE`, `ALTER TABLE ... REPLACE COLUMNS` / `SET SERDE`, `LOAD DATA`, `CREATE` /
`DROP INDEX`, time travel). Names in statements DuckDB's clients generate (`"unnamed_relation_..."`) stay names.

## How it works

| Layer | File | What it does |
|---|---|---|
| Tokenizer | `src/spark_tokenizer.cpp` | Spark lexical rules (`"strings"`, `\` escapes, `r'raw'`, adjacent literals, `10L`/`1.5BD`, `!`, `X 'ff'`), then token rewrites for pure syntax sugar: `SORT/CLUSTER/DISTRIBUTE BY`, `LEFT SEMI/ANTI`, `MINUS`, `WITH ROLLUP/CUBE`, `LATERAL VIEW`, `INSERT OVERWRITE`, multi-insert `FROM t INSERT ... INSERT ...` (one statement, one transaction), `CREATE TABLE ... LIKE`, table options (`USING`, `TBLPROPERTIES`, …), `CACHE`/`REFRESH`, Spark `SET`, `ALTER TABLE ADD COLUMNS`, interval literals, `FROM VALUES` column names, generators in `FROM`, the `window` grouping column |
| Grammar | `src/spark_grammar.cpp` | Replaces DuckDB's `Expression` rule with Spark's precedence ladder (from `SqlBaseParser.g4`); Spark types (`ARRAY<T>`, `MAP<K,V>`, `STRUCT<a: T>`, `STRING`, `LONG`, …); constructors; lambdas; hooks on DuckDB's function, cast, CASE and ORDER BY rules (Spark NULL ordering, type coercion, function routing, parse-time rewrites of variadic and higher-order functions) |
| Catalog | `src/spark_catalog.cpp` | Spark's table metadata and catalog commands (below) |
| Functions | `src/spark_*.cpp` | ~400 Spark functions in a dedicated `system.spark` schema (not on the search path, so DuckDB SQL is unaffected): SQL macros (`spark_macros.cpp`) plus C++ for type-dependent dispatch (Spark arithmetic/casts/overflow, 0-based subscripts), Java datetime patterns, hashes (Murmur3/XXH64 bit-exact), AES, count-min sketch, XPath, JSON/CSV schemas, … |

**Spark catalog metadata.** DuckDB's catalog has no field for much of what Spark keeps about a table (provider,
`OPTIONS`, `TBLPROPERTIES`, partition and bucket columns, `LOCATION`, the text of a view, database properties). The
dialects keep it in three places: comments of tables, views and columns are DuckDB's own comments; what is fixed when
an object is created is in its catalog entry's tags (`spark.id`, `spark.provider`, `spark.partition_columns`, ...:
stored with the entry, kept by every `ALTER` and `RENAME`, also DuckDB's own, and gone with `DROP`); what changes
later (`SET` / `UNSET TBLPROPERTIES`, registered partitions, `ALTER DATABASE ... SET DBPROPERTIES`, `COMMENT ON
DATABASE`) is a row of a hidden table `<database>.__spark.meta`, keyed by the entry's `spark.id` and written in the same
statement as the change (one `MultiStatement`, one transaction). A database file stays readable without the extension.
The catalog commands are table functions of `system.spark` that read this: `DESCRIBE [EXTENDED | FORMATTED]` table /
column / `PARTITION (...)` / `QUERY`, `DESC FUNCTION [EXTENDED]` (rows recorded from Spark 3.5.10), `DESCRIBE
DATABASE [EXTENDED]`, `SHOW TABLES / VIEWS / DATABASES / COLUMNS / TBLPROPERTIES / PARTITIONS / CREATE TABLE /
TABLE EXTENDED / FUNCTIONS / CURRENT NAMESPACE / CATALOGS`, with Spark's column names, types and row order. A
`PARTITIONED BY` table keeps its partition columns last; `INSERT INTO t PARTITION (k = 'v') ...` (also `INSERT
OVERWRITE` of one partition), `ALTER TABLE ... ADD / DROP / RENAME PARTITION`, `TRUNCATE TABLE ... PARTITION` and
`SHOW PARTITIONS` follow Spark's session catalog (a partition exists when the table has rows of it or it was
added). Global temporary views are temporary views named `__spark_global_temp.<name>` that `global_temp.<name>`
reads.

Operators compile to calls such as `system.spark.add(a, b)` whose bind step picks a kernel for the
argument types, so `int + int` wraps on overflow like Spark (non-ANSI), `/` by zero is `NULL`,
decimals follow Spark's precision rules, and `CAST` has Spark's non-ANSI semantics.

## Testing: differential against Apache Spark 3.5

```
test/cases/*.sql            the queries (operators, literals/types, query syntax, DDL/DML,
                            + 868 examples taken from Spark's own DESCRIBE FUNCTION docs)
test/cases/settings/        one file per Spark setting that changes results (74 files, run once per legal value),
                            SET / RESET, interactions between settings, session behaviour
test/cases/types/           the type conversion matrices C1-C18 (generated by scripts/gen_type_cases.py and
                            test/fuzz/args_sweep.py --types): about 64,000 statements; C18 crosses the
                            query features that rewrite a FROM with every shape of FROM (scripts/gen_from_shape_cases.py)
test/cases/spark_corpus/    all 264 inputs of Apache Spark's own SQL tests at v3.5.10 (12,474 statements; generated
                            by scripts/promote_spark_corpus.py): a difference is a named expected failure with
                            the plan phase that owns it. The 41 PostgreSQL-derived inputs also run with
                            spark.sql.ansi.enabled=true, the ANSI half of the configuration Spark's suite gives them;
                            the other half, spark.sql.legacy.interval.enabled=true, is emulated but the goldens are
                            recorded without it
test/settings/inventory.toml  all 478 Spark settings, classified (check_inventory.py) with the tier of their emulation
test/make_golden.py         runs every case in Spark (CI: pyspark 3.5.10, Java 17) and stores the results (test/golden/);
                            --only-errors REGEX re-records only the cases whose recorded error matches
test/run_duckdb.py          runs the same SQL in DuckDB with the dialect and compares
test/xfail.toml             expected failures, by id, case numbers and configuration
scripts/coverage_report.py  writes COVERAGE.md
```

Per case the harness compares the **rows**, the **column types** (through `duck_type_to_spark`), the number of
columns and the names the user chose, and for statements that fail in Spark the **phase** of the error
(analysis versus run time; a different phase is `PHASE`, a failure in `spark_strict`). Rows where Spark rejects the query
at analysis time are `LENIENT` in `spark` (a failure in `spark_strict`); rows where Spark raises a run-time error
(`DIVIDE_BY_ZERO`, `CAST_INVALID_INPUT`, `CANNOT_PARSE_TIMESTAMP`, ...) are a failure in both. Values that PySpark's
client cannot convert (dates and timestamps outside years 1-9999, map keys Python cannot hash) are collected without
that conversion and compared by their internal value. In `spark_strict` the **error class** is compared for every
case where both engines raise (equal, or equal up to the sub-class when the dialect reports none; both without a class
agree, as Spark 3.5 raises many errors without one), and with it the **SQLSTATE** Spark 3.5 assigns to the class
(`test/spark35_error_classes.json`, generated from Spark's `error-classes.json` by `scripts/gen_error_classes.py`; a
class Spark 3.5 does not define never agrees). The **generated column names** of unaliased expressions are compared in
both dialects like the names the user chose. Differences of either kind that remain are expected failures with the
ids `names-open` / `error-class-open` (group G of the scoreboard). Files marked `-- @exact` compare numbers exactly (no tolerance, `-0.0`
and `NaN` apart). Settings apply per file (`-- @config k=v`), per case (`-- @set`), as a product (`-- @matrix`) or
for a whole run (`--config k=v`); every setting is set in Spark and, with the same `SET`, in the dialect. A case that
fails in a known way is an expected failure (`XFAIL`, an entry of `test/xfail.toml`); a case that starts to pass is an
`XPASS` and fails the run until its entry is removed, as does an entry that matches nothing.

**Settings.** `SET` / `RESET` / `SET TIME ZONE` work like Spark's: validated, case-sensitive keys, one stored value per
connection. A semantic setting is *emulated* (`spark.sql.ansi.enabled` partly, `session.timeZone`,
`mapKeyDedupPolicy`, `legacy.sizeOfNull`, `jsonGenerator.ignoreNullFields`, `function.concatBinaryAsString`,
`function.eltOutputAsString`, `chunkBase64String.enabled`, `decimalOperations.allowPrecisionLoss`,
`legacy.statisticalAggregate`, `legacy.negativeIndexInArrayInsert`, `legacy.followThreeValuedLogicInArrayExists`,
`legacy.timeParserPolicy`, `storeAssignmentPolicy`, `variable.substitute`: `${name}` in a string literal or a `SET`
value only, substituted when the statement is parsed: not in `SELECT ${x}`, identifiers or typed literals; the
`${system:...}` JVM properties are not emulated; the parser switches, read when a statement is parsed:
`parser.escapedStringLiterals`, `ansi.doubleQuotedIdentifiers` (not where Spark's grammar takes only an identifier:
a qualifier, a table or view name, a column list, a table alias), `ansi.enforceReservedKeywords`,
`ansi.relationPrecedence`, `legacy.setopsPrecedence.enabled`, `allowNamedFunctionArguments` (`mask`, `explode`,
`explode_outer` take named arguments), `legacy.allowParameterlessCount`,
`legacy.allowStarWithSingleTableIdentifierInCount`, `legacy.allowZeroIndexInFormatString`,
`legacy.exponentLiteralAsDecimal.enabled`, `legacy.fromDayTimeString.enabled`,
`legacy.parser.havingWithoutGroupByAsWhere`, `legacy.percentileDiscCalculation`;
the settings read when a function or operator is bound: `legacy.lpadRpadAlwaysReturnString`,
`legacy.literal.pickMinimumPrecision`, `legacy.integerGroupingId`, `legacy.createEmptyCollectionUsingStringType`,
`legacy.histogramNumericPropagateInputType`, `legacy.allowNullComparisonResultInArraySort` (a port of Java's TimSort
decides which pairs are compared), `legacy.typeCoercion.datetimeToString.enabled`, `columnNameOfCorruptRecord`
(`from_json` / `from_csv`); `json.enablePartialResults`, read when the query runs; the view settings
`view.maxNestedViewDepth` and `legacy.storeAnalyzedPlanForView` (a temporary view keeps the views it reads as they
were when it was created);
and the settings that decide how a statement is analyzed, applied
by a pass over the parsed statement right before DuckDB binds it (`src/spark_semantics.cpp`): `groupByOrdinal`,
`orderByOrdinal`, `groupByAliases`, `lateralColumnAlias.enableImplicitResolution`, `legacy.ctePrecedencePolicy`,
`charAsVarchar`, `legacy.nullInEmptyListBehavior`, `legacy.createHiveTableByDefault`,
`legacy.allowAutoGeneratedAliasForView`, `legacy.allowHashOnMapType`, `legacy.castComplexTypesToString.enabled`,
`legacy.useCurrentConfigsForView`, `defaultColumn.enabled` / `defaultColumn.useNullsForMissingDefaultValues`,
`sources.partitionOverwriteMode` (`DYNAMIC` replaces only the partitions an `INSERT OVERWRITE` writes; the table's
`partitionOverwriteMode` option wins), `crossJoin.enabled` (Spark's cartesian product check after its join
reordering, raised when the query runs; a column the pass cannot place before binding leaves the query unchecked),
and `caseSensitive` partly: a reference in another case than its column, alias,
relation or struct field is unresolved, but columns that differ only in case are not supported); further
`timestampType` (`TIMESTAMP_NTZ`: the `TIMESTAMP` type keyword, a `TIMESTAMP '...'` literal without a zone, schema
strings, `to_timestamp` / `try_to_timestamp` / `make_timestamp`, read when the statement is parsed, so a view keeps
it), `legacy.keepPartitionSpecAsStringLiteral` and `legacy.parseNullPartitionSpecAsStringLiteral` (parser switches of
partition specs), `legacy.notReserveProperties`, `stableDerivedColumnAlias.enabled` (the name of an unaliased select
item is its text without white space, keywords upper-cased as Spark's parse tree does) and
`legacy.charVarcharAsString` (no padding or length check when a value is written or compared),
`legacy.interval.enabled` (interval literals and date / timestamp differences are CalendarIntervals) and, partly,
`parser.quotedRegexColumnNames` (a backquoted select item with a regex character selects the matching columns); the rest is
**rejected with an error** (`SPARK_DIALECT_UNSUPPORTED_CONF`, SQLSTATE `0A000`, a class of the dialect: Spark accepts
these `SET`s): a `SET` never silently has no effect. The one rejected semantic setting,
`legacy.allowNegativeScaleOfDecimal` (DuckDB's DECIMAL has no negative scale: upstream U15), is listed
with the reason in `test/settings/inventory.toml`. DuckDB's own settings do not leak into the Spark dialects
(`scripts/check_duckdb_leaks.py` runs three base files with 14 DuckDB settings at non-default values).

**Current result.** `python test/run_duckdb.py [--dialect spark_strict]` over `test/cases/` ends with 0 failures in
both dialects (CI runs both, in shards, and the files again under `spark.sql.ansi.enabled=true`; the nightly workflow
adds the time zone and decimal precision configurations). The 3,601 statements of the base files (documented
examples, operators, literals, query syntax, DDL/DML, TPC-H, fuzz and limitation reproducers, ANSI runtime, exact-value
regressions, parser alternative order, column names, generated names, corpus and sweep findings, and the regression files
of the common-type, function-type, arithmetic, interval / NTZ and ANSI work): in `spark_strict` 3,563 pass and 38 are
expected failures; under `spark` 166 are `LENIENT` (queries that Spark rejects at analysis time and the lenient dialect
accepts).
The matrices find what the dialect does not do yet: **the cases that still differ are listed as expected failures,
grouped by id, with a reproducing example, in
[docs/plans/spark-parity/known_differences.md](docs/plans/spark-parity/known_differences.md)**, and counted in
[COVERAGE.md](COVERAGE.md). The ids are given by the failure's signature (`scripts/xfail_from_failures.py`). Settings
the dialect rejects (`conf-rejected`); DuckDB's one `INTERVAL` and one `TIMESTAMP` type: `types-interval` / `types-ntz`
where only the type names differ (column types, `typeof`), `interval-values` / `ntz-values` where a value differs and
`interval-typing` / `ntz-typing` where the two engines accept, reject or fail on different statements; ANSI mode's
implicit casts (`ansi-implicit-cast`, only where a case that passes without ANSI gets another result type or a
`DATATYPE_MISMATCH`); rows where Spark raises a run-time error (`runtime-cast-error`, `runtime-interval-string`,
`runtime-datetime-error`, `runtime-arithmetic-error`, ...); and the open work the matrices found (`types-open-c1` ...
`types-open-c18`: implicit conversions of function arguments, common types inside array / map functions, store
assignment, and others). `strict` rejects less than Spark does: the strict dialect
still accepts many implicit casts that Spark's analyzer refuses, and those leniencies are the bulk of the expected
failures of `spark_strict`. Run `python scripts/xfail_summary.py` for the table.

### Fuzzing

`test/fuzz/` holds fuzzers that look for what the case files miss (details in
[test/fuzz/README.md](test/fuzz/README.md)):

- `mutate.py`: mutated and structurally extreme SQL in every dialect, also through an AddressSanitizer / UBSan
  build; any crash, hang or `INTERNAL` error is a finding
- `args_sweep.py`: every documented Spark function example with edge-case arguments (as constants and as
  columns), compared with Spark; `--types` replaces each argument slot with a value of every type (the matrix C6)
- `differential.py`: random typed queries (joins, grouping sets, windows, `LATERAL VIEW`, `PIVOT`, subqueries,
  ...) over tables of edge-case values (including `TIMESTAMP_NTZ`, intervals, `CHAR`, `DECIMAL(38,0)`) and mixed
  kinds, compared with Spark in both dialects, with automatic reduction; `--conf-fuzz` also draws a random
  assignment of the emulated settings per batch
- `isolation.py`: DuckDB's own sqllogictest statements must behave the same with the extension loaded
  and a Spark dialect selected and reset
- `spark_corpus.py`: Spark's own `sql-tests` inputs (all 242 non-ANSI files, `--ansi` for the 22 ANSI ones), as a
  source of findings

Fixed bugs keep a reproducer in `test/cases/fuzz_regressions.sql` (compared with Spark) or
`test/fuzz/crash_regressions.sql` (must not crash). Differences that are deliberately not fixed are listed with
reasons in `test/fuzz/known_differences.toml`. CI runs a fixed-seed smoke of each fuzzer on every push; a nightly
workflow runs them longer with random seeds and the sanitizer build.

### Performance

`bench/` measures the cost of the dialect against equivalent native DuckDB SQL: TPC-H SF1 (geometric mean of the
22 queries), TPC-DS, each function and operator, and parsing (about 3x). The single source for these ratios is
[docs/PERFORMANCE_RESULTS.md](docs/PERFORMANCE_RESULTS.md), generated by `bench/report.py`; it was measured with
`duckdb==2.0.0` and is pending re-measurement on v2.0.1 (phase P0 of
[the plan](docs/plans/full-parity-then-performance.md)). See [docs/PERFORMANCE.md](docs/PERFORMANCE.md) for the
method and analysis.

### Limitations (behaviour the tests do not exercise)

- Settings: only the emulated settings listed above change behaviour; every other semantic setting is rejected by `SET`
  (the inventory note says why: `legacy.allowNegativeScaleOfDecimal` needs a DECIMAL with a negative scale). A prepared statement keeps the parser settings (`timestampType`, `stableDerivedColumnAlias.enabled`, the
  partition spec switches) of its `PREPARE`. A view keeps the Spark settings and ANSI mode of its creation like Spark's (its stored query is wrapped in
  `spark_view_settings(...)`, so a database with such a view needs the extension loaded to query it); the settings
  Spark reads when a query runs (`mapKeyDedupPolicy`, `jsonGenerator.ignoreNullFields`, `legacy.timeParserPolicy`,
  `json.enablePartialResults`, `view.maxNestedViewDepth`,
  `legacy.castComplexTypesToString.enabled`) and the session time zone follow the session, and
  `legacy.nullInEmptyListBehavior` is applied when the view is created (Spark: when it is queried). A cached table
  (`CACHE TABLE ... AS`) is a temporary view and captures its settings the same way.
  The dialect's tokenizer has no
  connection to read settings from: a statement that `parser.escapedStringLiterals` or `ansi.doubleQuotedIdentifiers`
  changes is parsed a second time with the switch on, which needs the default parse to succeed (so a double-quoted
  table name or qualifier still fails), and `${x}` outside a string literal is a syntax error (Spark substitutes the
  text before parsing). `parser.quotedRegexColumnNames` translates Spark's Java regular expressions to RE2 (a
  leading possessive quantifier is matched like Java's; backreferences, lookaround and a later possessive or atomic
  group raise `INVALID_PARAMETER_VALUE.PATTERN`); a regex that matches no column is an error, where Spark selects zero
  columns (DuckDB has no zero-column result: upstream U16), and the other gaps are in the inventory note.
- In `spark_strict`, the two-argument `to_timestamp_ltz` and `try_to_timestamp` validate the format
  before parsing the value. Spark 3.5.10 rejects an array, map or struct format during analysis; with a string-coercible
  format it rejects a numeric value (even a typed NULL) during analysis with `INTERNAL_ERROR`. This label is a binder
  diagnostic, not a DuckDB internal failure. Plain `to_timestamp` is excluded: its parser coerces the format before
  binding, so the original type is unavailable for this check. It retains its prior inferred column names and may
  accept calls Spark rejects. Neither rule changes the one-argument casts or the NTZ parser.
- `TIMESTAMP_NTZ` is the alias type `spark_timestamp_ntz` of DuckDB's `TIMESTAMP` (a `CREATE TABLE` column, a typed
  literal, `CAST(x AS TIMESTAMP_NTZ)`, `to_timestamp_ntz`, `make_timestamp_ntz`, NTZ +/- an interval, `timestampadd`
  of an NTZ); it keeps the alias through storage, views, CTAS, subqueries, CTEs, UNION, `VALUES`, `CASE` / `if` /
  `coalesce` / `array` of NTZ values (with `NULL` or a `DATE` too), so `typeof` says `timestamp_ntz`, `unix_timestamp`
  reads it as UTC and `CAST` / `try_cast` of it to a number or boolean is rejected like Spark. Query result columns
  have the alias type too (the harness reports them as `timestamp_ntz`), and so does a TIMESTAMP_NTZ inside a nested type
  written as a type string (`CAST(x AS ARRAY<TIMESTAMP_NTZ>)`, `MAP<..., TIMESTAMP_NTZ>`, `STRUCT<a: TIMESTAMP_NTZ>`, a
  `from_json` / `from_csv` schema), whose values keep their wall clock; Spark's rules of what converts to and from a
  TIMESTAMP_NTZ (no number, boolean or binary) also hold for nested casts. `DESCRIBE table` reports
  `timestamp_ntz`, and `SHOW COLUMNS IN table` lists names only. `greatest` and `least` compare an NTZ with a
  `DATE` as wall clocks, returning an NTZ. Under ANSI a string in a union with an NTZ must convert to NTZ. Spark's
  interval ranges are alias types of `INTERVAL` (`spark_interval_day_to_second`, ...),
  produced by typed literals, `CAST(x AS INTERVAL <range>)`, `make_ym_interval` /
  `make_dt_interval`, date and timestamp differences, interval arithmetic, `sum` / `avg` and the common type of
  `UNION`, `CASE`, `coalesce`, `array`, and kept inside nested type strings (`ARRAY<INTERVAL DAY>`, `from_json` / `from_csv` schemas); they render as `INTERVAL '1 02:03:04' DAY TO SECOND`. Values from other
  known calendar sources (`make_interval`, a string cast to `INTERVAL` without a range, mixed-unit legacy literals)
  have a separate `spark_calendar_interval` alias. They cannot be ordered or passed to `sum` / `avg`, even when
  their value contains only months or only days. Tables store plain DuckDB `INTERVAL` so database files work without
  the extension (`test/interval_storage_check.py`). After storage the original range is unknown
  (`interval-range-table-column`): comparisons, ordering and aggregates accept the column, but cannot distinguish
  year-month from day-time or reproduce the original Spark result type. Spark 3.5.9 keeps the range in a parquet
  table's schema. A column comment or table tag alone cannot restore this behaviour: DuckDB 2.0's
  `Binder::Bind(BaseTableRef &)` takes the types for both the scan and column binding directly from
  `ColumnDefinition::Type()`, and there is no dialect callback at that point.
  An implicit conversion Spark's analyzer refuses between an interval range or TIMESTAMP_NTZ and another type (a UNION,
  `IN`, a comparison or a boolean context with a boolean, a number, a date, ...) is a `DATATYPE_MISMATCH` when the
  statement is bound, not a run-time error. A remap of Spark's `TIMESTAMP` to DuckDB's `TIMESTAMPTZ` was measured and not
  kept (DuckDB's calendar functions on `TIMESTAMPTZ` are 9 to 22 times slower; [docs/perf-log.md](docs/perf-log.md)), so
  `spark.sql.timestampType=TIMESTAMP_NTZ` is emulated with the dialect's TIMESTAMP_NTZ type, not by a remap.
  DST gaps (a session zone with a spring-forward gap, e.g. `America/Los_Angeles` 2024-03-10 02:30): a `TIMESTAMP` wall
  clock in a gap is moved forward when it is created (a `TIMESTAMP '...'` literal is converted with Spark's string cast
  when the statement is bound, `spark.timestamp_literal`, so a column default or view with one needs the extension
  loaded) and by an explicit `CAST` / `try_cast` to `TIMESTAMP`, a `TIMESTAMP_NTZ` is not. `sum` / `avg` of a
  `TIMESTAMP` add the seconds of its instant, `format_string` / `printf` print its instant's microseconds (a
  `TIMESTAMP_NTZ`'s wall clock as UTC), and `to_json` writes it with the session zone's offset. Every implicit `TIMESTAMP_NTZ` -> `TIMESTAMP` coercion moves it forward like Spark's cast:
  comparisons (also with a `TIMESTAMP` literal and in filters), joins, `IN`, `coalesce`, `greatest` / `least`, `CASE`,
  `array` / map values, `UNION`, `VALUES` rows and `INSERT` into a `TIMESTAMP` column, and `to_timestamp(<NTZ>)`,
  `date_trunc(.., <NTZ>)`, `date_format(<NTZ>, ...)` (03:30); functions that read the NTZ value itself (`hour`,
  `unix_timestamp`, `CAST AS STRING`) see the stored wall clock (02:30), as in Spark. NTZ arithmetic (`x - y` with a
  `TIMESTAMP`, which Spark casts to NTZ, NTZ +/- interval, `timestampadd` / `dateadd`) uses wall clocks. `IN` / `NOT IN`
  with a subquery of the other kind casts the NTZ side like a comparison does (DuckDB binds the subquery column's cast
  with its built-in casts only; the pre-optimizer pass rebinds it with the dialect's).
  The instant remembered by `timestamp_seconds` / `timestamp_millis` / `timestamp_micros` / `from_unixtime` (and the
  later offset of an overlap that `to_timestamp(s, fmt)` takes under `spark.sql.legacy.timeParserPolicy=LEGACY`) is
  read by `unix_timestamp`, `unix_seconds`, `date_format(.., 'XXX')`, `CAST(.. AS BIGINT)` of the value itself and
  through `CAST(x AS TIMESTAMP)`. In Spark queries, derived-table projections, CTEs, `UNION`, `max` / `min` and
  `coalesce` can carry the instant without changing the displayed wall clock. For example, a subquery returning
  `timestamp_seconds(1730626200)` in America/Los_Angeles retains the later 01:30 (PST). This does not extend to
  `greatest` or to a stored `TIMESTAMP` column: the wall clock alone cannot distinguish the two instants.
- In UTC, casting integral seconds to `TIMESTAMP` saturates on negative overflow at `-9223372036854775808`
  microseconds, as in Spark (also for `try_cast` and under ANSI). `9223372036854` seconds still fits exactly.
  From `9223372036855` seconds upward, Spark saturates to a finite `INT64_MAX` microseconds, reserved for
  positive infinity in DuckDB. The dialect preserves its existing behavior: `CAST` returns `NULL` with ANSI
  off and raises `CAST_INVALID_INPUT` at runtime with ANSI on; `TRY_CAST` returns `NULL` in either mode. In a session
  time zone west of UTC the saturated `-9223372036854775808` microseconds has no wall clock in DuckDB's `TIMESTAMP`
  either (`timestamp-extreme-instants`).
  UTC `TIMESTAMP` arithmetic with Spark day-time intervals returns `NULL` when a finite result lands exactly
  on either DuckDB infinity (`±9223372036854775807` microseconds). It does not clamp to an adjacent instant.
  A result outside signed 64-bit microseconds is arithmetic overflow (`try_add` / `try_subtract` return `NULL`).
- Column names Spark generates for unaliased expressions (`toPrettySQL` of the analyzed expression) are reproduced
  at parse time by one name builder (`SparkNameText`): operators (`(x + 1)`, `(NOT (a = b))` for `!=`), literals as
  Spark prints them (`a` for `'a'`, `0.001`, `X'AB'`, `INTERVAL '05' HOUR`, `TIMESTAMP_NTZ '...'`), casts with Spark's
  type spelling (`CAST(x AS DECIMAL(10,0))`, `ARRAY<INT>`), `CASE`, `(IF(...))`, constructors, subqueries
  (`scalarsubquery()`), lambdas (`lambdafunction(..., namedlambdavariable())`), window functions with the frame Spark
  resolves, and functions with the default arguments Spark's analyzer fills in and their pretty names (`substr(s, 2,
  2147483647)`, `unix_timestamp(s, yyyy-MM-dd HH:mm:ss)`, `LOG(E(), x)`, `collect_list` for `array_agg`), from a table
  of Spark 3.5.10's live names. A table or view created from such a query can be queried by those names
  (`generated_names.sql`); rewritten higher-order functions (`transform_keys`, `map_zip_with`, `array_sort` with a
  comparator), `percentile_disc`, shorthand casts (`int(x)` is named `x`) and casts to complex types are named as Spark
  names them (`generated_name_rules.sql`). Names that depend on what binding finds are corrected after the statement
  is bound, in the result's names only (the plan is unchanged): a `RANGE` frame offset against the `ORDER BY` key's
  type, the zero-byte pad of `lpad` / `rpad` on a binary column, a `DATE` column plus or minus a day interval, a bare
  `CURRENT_DATE` / `USER` that resolves to the function, `count(t.*)`, and a `TIMESTAMP` literal in a session zone other
  than UTC (its instant shown in the session zone, out of a DST gap). The Python relation API (`con.sql(...).columns`)
  binds without that step and reports the names as parsed (U7); `CREATE TABLE / VIEW ... AS` keeps them too. Names that
  still differ are expected failures under `names-*` ids: engine limits (an empty name, duplicate names of a derived
  table), names Spark derives from resolution (bare outer references, `outer(...)`, implicit casts of columns), and
  the remaining forms of `names-open`. A
  generated name that is a plain identifier is an alias like any other: as in DuckDB, a `WHERE` clause can refer to
  it, where Spark raises `UNRESOLVED_COLUMN` (only for a name no column of the `FROM` clause has). Plain column references are named as written in the query,
  like Spark (`SELECT A FROM t(a)` is column `A`; `column_names.sql`); with `GROUPING SETS`, `ROLLUP` or `CUBE` a
  grouping column is named as `GROUP BY` writes it. `spark_strict` raises `COLUMN_ALREADY_EXISTS` for duplicate
  output names of `CREATE TABLE / VIEW ... AS` (with `SELECT *`, from the names the query has once bound alone) and,
  for an `ORDER BY` name that two select-list aliases have, resolves it in the `FROM` clause like Spark
  (`UNRESOLVED_COLUMN` when no relation there has it).

- `elt` converts its one-based index to `INT` before selection: fractions truncate, and a `BIGINT` wraps in
  non-ANSI mode. For ordinary scalar choices, the result is binary if all choices are binary and
  `spark.sql.function.eltOutputAsString` is false, and string otherwise. Only the selected choice is evaluated (a
  `CASE` on the index); a scalar subquery that Spark's `OptimizeOneRowRelationSubquery` inlines (`(SELECT e)`, also
  `FROM (SELECT ...)`) is inlined the same way, other subqueries run before the query as in Spark. An index that is
  not deterministic (`rand()`) evaluates the choices first, as before.
  `spark_strict` rejects array, map and struct choices during analysis even when the index selects another choice.

- Scalar subqueries follow Spark's optimizer: a subquery over a one-row projection (`(SELECT e)`, `(SELECT x FROM
  (SELECT e AS x))`, correlated or not) is inlined where it is used (lazily inside `CASE` / `if` / `coalesce` /
  `elt`, per row for `rand()`, inside lambda bodies), unless `spark.sql.optimizer.optimizeOneRowRelationSubquery` is
  false; the analyzer still sees a subquery (`(SELECT 1) * 1.5` is `decimal(13,1)`, not foldable). A NULL literal
  operand of a NULL-intolerant operator (`+`, `-`, comparisons, ...) makes the result NULL without running a subquery
  operand. Other scalar subqueries in a lambda body run once, before the lambda. A subquery cannot read a lambda's
  variable (Spark: `UNRESOLVED_COLUMN`; the dialect: DuckDB's binder error).

- `collect_set` is an aggregate (`DISTINCT`, `FILTER`, `OVER` with frames); its elements are compared like Spark's (a
  CalendarInterval by months, days and microseconds, also nested) and returned in ascending order. Spark returns them
  in its hash set's order, which depends on the partitioning.

- A row constructor `(a, b)` is a struct with Spark's field names (`(x, y + 1)` is `struct<x, col2>`, `(m['k'], 2)` is
  `struct<k, col2>`), also in lambda bodies. Rows that repeat a field name (`(x, x)`) or have an empty one stay
  DuckDB's unnamed row (fields `col1`, `col2`, ...): a DuckDB STRUCT cannot repeat or omit a field name. `(x AS n, y)`
  is not parsed.

- A table `USING parquet` rejects, while the rows are written, a DATE before 1582-10-15 or a TIMESTAMP before the
  instant 1900-01-01T00:00:00Z, also nested (`TASK_WRITE_FAILED`, Spark's `WRITE_ANCIENT_DATETIME`), as Spark 3.5
  does under the default `spark.sql.parquet.datetimeRebaseModeInWrite` (DATE) and `int96RebaseModeInWrite`
  (TIMESTAMP, written as INT96 unless `outputTimestampType` says otherwise) = `EXCEPTION`; `CORRECTED` writes them,
  and `LEGACY` writes them as they are (the rebase to the hybrid calendar is not emulated). `TIMESTAMP_NTZ`, NULL and
  other providers (ORC, JSON, CSV) are not checked. CREATE TABLE ... AS SELECT is not checked.
- `lag` / `lead` (both dialects): a default is converted with Spark's cast to the value's type (`lead(v, 1, 2.6D)` of
  an INT truncates, a malformed string is NULL, CAST_INVALID_INPUT under ANSI), and a window frame written for them is
  `_LEGACY_ERROR_TEMP_1035` unless it is Spark's own offset frame, `ROWS BETWEEN k FOLLOWING AND k FOLLOWING` for k
  rows ahead. An IN / EXISTS subquery over grouping columns in the select list of an aggregate query returns its rows
  in the lenient dialect; Spark 3.5 fails to plan it (SPARK-47070), which `spark_strict` reproduces.
- Run-time errors Spark raises whatever `spark.sql.ansi.enabled` says: `getbit` / `bit_get` of a position outside the
  input type's bits (an IllegalArgumentException, no error class; NULL arguments are NULL), `LIKE` / `ILIKE` with an
  `ESCAPE` character before anything but `_`, `%` or itself (`INVALID_FORMAT.ESC_IN_THE_MIDDLE` / `ESC_AT_THE_END`),
  `to_number` of an input whose digit groups do not match the format's (`INVALID_FORMAT.MISMATCH_INPUT`, Spark's
  ToNumberParser), `url_decode` of a malformed escape (`CANNOT_DECODE_URL`; `+` is a space and invalid UTF-8 becomes
  U+FFFD, as java.net.URLDecoder), `assert_true(NULL)`, and an HLL function given a binary that is not a sketch (no
  error class, as DataSketches' exception). The dialect's sketches are its own format, not DataSketches': a sketch
  written by Spark is not read, and the empty binary is the dialect's empty sketch.
- ANSI mode (`SET spark.sql.ansi.enabled = true`, which sets the DuckDB setting `spark_ansi_enabled`; `RESET` and
  `SET ... = false` turn it off) covers runtime errors: integer overflow of `+ - * -x abs` and of `sum`, decimal
  overflow of `+ - *` and `sum`, division by zero (`/ % div mod`), invalid and out-of-range `CAST` (strings must be
  integers: `'1.5'` is not), array index out of bounds (`[]`, `element_at`), invalid fields of `make_date` /
  `make_timestamp*` (java.time's message, `INVALID_FRACTION_OF_SECOND` for second 60 with a fraction) and an unknown
  `next_day` weekday (all NULL without ANSI), `elt` out of range (`INVALID_ARRAY_INDEX`) and `size(NULL)` returning
  NULL; the `try_*` functions stay lenient. ANSI's implicit casts are emulated for arithmetic, comparisons, common
  types and the numeric parameters of functions: a string next to an integer is a BIGINT (`'1.0' = 1` fails), next to
  a fraction or a decimal a DOUBLE, next to a boolean or a datetime that type, and fails with `CAST_INVALID_INPUT` when
  it does not convert (`abs('a')`, `sqrt('x')`, `1 < 'abc'`); a boolean compared with a number, a binary or a date and
  a string with an untyped NULL in arithmetic are analysis errors; an integer with FLOAT widens to DOUBLE.
  ANSI `TIMESTAMP - STRING` parses the right operand in the session time zone and subtracts wall clocks.
  A NULL left operand skips the right scalar expression; a foldable `epoch` denotes the UTC epoch instant.
  An optional zone suffix (including JDK 17 `SystemV` region IDs) is validated but does not shift that instant.
  This path does not cover `TIMESTAMP_NTZ`, `STRING - TIMESTAMP`, `try_subtract`, or
  query-relative text such as `now` and `today`. Set operations and `x IN (subquery)` widen with
  `AnsiTypeCoercion` (`src/spark_type_coercion.cpp`, the ANSI rule set): a string next to an integer is a BIGINT, next
  to a fraction a DOUBLE, next to a boolean, a binary or a datetime that type, and the rows are converted with ANSI
  casts (`SELECT 'abc' UNION ALL SELECT 1` raises `CAST_INVALID_INPUT` when the row is read); an integer with FLOAT
  is a DOUBLE; a map key a cast could make NULL is no common key type (`CASE ... map('a', 1) ELSE map(1, 'a')` is
  `DATA_DIFF_TYPES`). Nested values with strings (`array(array(1), array('a'))`, an `IN` list, `coalesce`), an
  interval multiplied or divided by a string, the argument of `try_sum` / `try_avg` and `to_date` /
  `to_timestamp` without a pattern (also of a boolean, a binary or an interval, read as a string) convert with ANSI
  casts; a TIMESTAMP cast to TINYINT / SMALLINT / INT is `CAST_OVERFLOW` when its seconds do not fit. As in Spark
  3.5.10, an explicit ANSI `CAST` reads a nondeterministic input once (`CAST(IF(rand() < 0.5, NULL, '1') AS BIGINT)` is
  NULL or 1, never an error), a cell of an inline table (`VALUES`, also of an `INSERT`) that fails to evaluate is
  `INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION` at analysis (`VALUES (CAST('nan' AS INT))`; Spark's
  ResolveInlineTables evaluates the cells, in either mode), a missing map key is NULL (`m[k]`, `element_at`), `pmod` raises only `DIVIDE_BY_ZERO`, and `avg` of
  BIGINT does not overflow (it sums doubles); `avg` of decimals raises when the result does not fit. Overflow of
  date arithmetic does not depend on this setting (DuckDB's own range error where Spark wraps or raises
  `ARITHMETIC_OVERFLOW`, plan phase 6). A UNION ALL that nothing reads a column of (`SELECT count(*) FROM (SELECT
  'abc' UNION ALL SELECT 1)`, a `typeof(v)` over it) does not evaluate its inputs' casts, as Spark's ColumnPruning
  drops them. Not emulated: a view body's IN subquery takes the ANSI string widening only when the outer statement has
  one too. A
  prepared statement (`PREPARE`, or a client API's) is bound again when it runs under another value of this setting,
  of the session time zone or of any Spark setting than it was prepared with.
- `spark.sql.legacy.timeParserPolicy` (datetime functions with a pattern, and the `dateFormat` / `timestampFormat`
  options of `from_json` / `from_csv` / `to_csv`): `EXCEPTION` raises `PARSE_DATETIME_BY_NEW_PARSER` where only the
  legacy parser reads the string, `CORRECTED` returns NULL, `LEGACY` parses like a non-lenient `SimpleDateFormat`
  (the lenient `FastDateFormat` in `from_json` / `from_csv`) and formats like `SimpleDateFormat` (milliseconds).
  Pattern letters only the legacy formatter knows (`YYYY`, `u`, `aa`, `w`) raise `DATETIME_PATTERN_RECOGNITION`
  unless `LEGACY`. Under `LEGACY` a local time in a DST gap is rejected (NULL, the ANSI error under ANSI) and the later offset
  `SimpleDateFormat` takes in an overlap is used: both are reproduced for `unix_timestamp(string[, format])`,
  `to_timestamp(string, format)` (the TIMESTAMP remembers its instant, so `unix_timestamp(to_timestamp(...))` takes the later offset; the instant survives only direct nesting, and is lost through a derived table, CTE, `max()`, `UNION` or `coalesce`, after which the earlier offset is used) and
  `to_date(string, format)`. Not reproduced under `LEGACY`: the Julian
  calendar's week and day-of-week fields before 1582-10-15. Zone letters read zone ids and names (`VV`, `z`, `zzzz`: the
  zone's rules, from tables generated out of the JDK by `scripts/gen_zone_names.py`), localized offsets (`O`) and the
  exact `X` / `x` / `Z` shapes; `LEGACY` reads a name as its fixed offset. A `DATE` / `TIMESTAMP` field of `from_json` /
  `from_csv` without a `dateFormat` / `timestampFormat` option is read leniently first, then with `yyyy-MM-dd` /
  `yyyy-MM-dd HH:mm:ss` (so `EXCEPTION` raises for `2024-02-30`, `LEGACY` rolls it to `2024-03-01`); not for fields
  inside arrays or maps, nor does `TIMESTAMP_NTZ` stay exempt (it is one type with `TIMESTAMP`). Datetime values
  nested in arrays, structs and maps read the `dateFormat` / `timestampFormat` / `timestampNTZFormat` options
  (a `TIMESTAMP_NTZ` position of the schema takes no zone: a text with one is NULL, as is any `timestampNTZFormat` with
  zone letters; under `EXCEPTION` an explicit `timestampNTZFormat` raises like `timestampFormat` where only the legacy
  parser reads the text); a nested `TIMESTAMP` reads `timestampFormat` (zone letters applied) and moves a DST gap
  time forward like a top-level field.
- A window function inside a window definition (`rank() OVER (ORDER BY sum(x) OVER (PARTITION BY g))`, also through
  a named `WINDOW`) is computed in a derived table first, like Spark. Over a join, the table-qualified references of the
  query (`t.c`, `t.*`, also in `QUALIFY` and `ORDER BY`) are read through hidden columns of the derived table. Not
  supported: the same in a query with `GROUP BY` / `HAVING` (raises `[UNSUPPORTED_FEATURE]`; compute the inner window
  in a subquery), and, over a join, a correlated subquery that references the joined tables.
- Regular expressions are DuckDB's RE2 (with a `std::regex` fallback for lookahead and backreferences in `split`):
  Java's lookbehind (`(?<=...)`, `(?<!...)`) is not supported (`regex-lookbehind`). A constant pattern that does not
  compile raises `INVALID_PARAMETER_VALUE.PATTERN` only for a non-NULL subject, like Spark.
- A struct field with an empty name (`named_struct('', 1)`) is not supported: DuckDB reads empty field names as an
  unnamed `ROW` (`struct-empty-field-name`).
- `stack` accepts a positive `INT` literal row count, or a flat `coalesce` of two or more literal operands.
  The supported integral operands are bare integers, `Y`/`S`/`L` suffixed literals, NULL and NULL cast to
  an integral type. Their **common type must be `INT`**, not merely the type of the first non-NULL operand:
  `coalesce(2Y, 1)` gives two rows, but `coalesce(2, 1L)` and `coalesce(0, -0.5)` are type errors. An
  all-NULL `INT` count or a selected nonpositive `INT` is a range error. This is not general Spark constant
  folding: expressions such as `if(true, 2, 2)` and `greatest(2, 2)` are not evaluated. Large outputs are
  materialized as lists, not streamed.
- Catalog commands (see *How it works*): what Spark derives from the files it writes is not reproduced: `Location`
  is `file:/spark-warehouse/<table>`, partition and table statistics (`numFiles`, `totalSize`, bytes after `ANALYZE
  TABLE`) are absent (`parquet-file-statistics`). Session-catalog (v1) tables reject what Spark's reject, in both
  dialects: `RENAME COLUMN`, `DROP COLUMN`, `ALTER COLUMN ... TYPE` to another type, a `NOT NULL` change, a column
  position, partition transforms, generated columns, Hive tables (`STORED AS`, `ROW FORMAT`); `spark_strict` also
  rejects `UPDATE`, `DELETE` and `MERGE`, which the lenient dialect runs as DuckDB's. Partition existence checks
  (`DESC ... PARTITION`, `ADD` / `DROP` / `RENAME PARTITION`) read the table through a connection of their own (a bind
  cannot query its own context): inside an open explicit transaction they do not see its uncommitted rows. Out of
  scope (plan section 2) and rejected with `[UNSUPPORTED_FEATURE]` in both dialects: `CREATE FUNCTION`, `ADD` /
  `LIST JAR | FILE | ARCHIVE`, `ALTER ... SET LOCATION / SERDE`, `INSERT OVERWRITE DIRECTORY`, `LOAD DATA`, a
  temporary view over files, script `TRANSFORM`.
- `window(...)` / `session_window(...)` are supported as `GROUP BY` keys, also over joins (the tables keep their
  names and aliases; for `session_window` over `JOIN ... USING`, a query cannot both qualify a column with a joined
  table, `b.s`, and refer to the `USING` column unqualified, `k`: that `k` is then ambiguous).
- `INSERT` converts values with Spark's ANSI store assignment whatever `spark.sql.ansi.enabled` says: fractions are
  truncated into integer columns (`1.5` -> 1, `-2.7D` -> -2), decimals rounded HALF_UP, DOUBLE -> FLOAT overflows to
  infinity, a value out of the column's range (also NaN and infinities into integers) raises
  `CAST_OVERFLOW_IN_TABLE_INSERT`, wrapped in `TASK_WRITE_FAILED` where Spark converts the value in the write task
  rather than folding it on the driver (a value read from a relation, or an array element or map key / value of a
  query; a constant or a `VALUES` list raises it as is) (NaN and infinities into a DECIMAL column are NULL, as Spark's cast makes them in
  every mode; a row into a MAP column or into a STRUCT of another size is Spark's store assignment error under every
  policy, also where DuckDB refuses the cast while it binds the INSERT), other values are rendered as strings into STRING columns. Both dialects reject
  what Spark cannot safely cast (`INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST`: a string, boolean or date into a
  number, ...), naming the field or element that fails (`` `s`.`x` ``, `` `a`.`element` ``, `` `m`.`value` ``); a struct
  of another arity is `STRUCT_MISSING_FIELDS` / `EXTRA_STRUCT_FIELDS`. `spark.sql.storeAssignmentPolicy=STRICT` allows
  only Spark's up-casts (a `DECIMAL(10,0)` does not fit an INT, BIGINT <-> TIMESTAMP is allowed, a NULL literal,
  `array()` or `map()` is VOID and rejected); `LEGACY` converts like `CAST` (a struct into STRING is `{1, 2024-01-01}`,
  an interval into a number counts its units) and rejects what `CAST` rejects (an array into a BIGINT,
`DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`, in both dialects). `INSERT OVERWRITE` runs as an `INSERT` of no rows
(so that an analysis error leaves the table as it was), a `DELETE` and the `INSERT`: an error raised while the rows are
written comes after the `DELETE`, and a query that reads the table it overwrites sees it empty. `VALUES` rows are converted one by one, without Spark's common type of the inline table first (a NULL row
  is VOID only when every row is NULL). With a column list (`INSERT INTO t (a, b) ...`) the top-level struct fields
  are matched by position and the structs inside arrays and maps by name, like Spark (`CANNOT_FIND_DATA`,
  `EXTRA_STRUCT_FIELDS`, `AMBIGUOUS_COLUMN_NAME`); without one, by position at every level. `INSERT ... BY NAME` still
  matches nested structs by position.
- `CAST(interval AS integral / DECIMAL)` gives the number of units of the interval's end field (Spark: `INTERVAL 1 DAY`
  -> 1, `INTERVAL '3' MONTH` -> 3, `INTERVAL '1 02:00:00' DAY TO SECOND` -> 93600), taken from the interval's range
  type; for a plain `INTERVAL` the dialect takes it from the value: months (years when whole years), days alone, the
  largest of hours / minutes / seconds that divides a time, seconds for days with a time. An overflow is
  `CAST_OVERFLOW` (`NUMERIC_VALUE_OUT_OF_RANGE` for a decimal) whatever `spark.sql.ansi.enabled` says.
- `DATE '...'` / `TIMESTAMP '...'` literals take Spark's forms (`date'0015'`, `date'2015-3'`, `date'-0001-1-28'`,
  `timestamp'2015-03-18 12'`, text after a space or `T` of a date, zones); a literal Spark rejects raises
  `INVALID_TYPED_LITERAL` when the statement is planned (Spark: while parsing). Dates outside years 0-9999 render as
  strings like Spark (`+999999-03-18`, `-0001-01-28`).
- Struct values are matched to struct columns by position (like Spark) in `INSERT ... VALUES` and `INSERT ... SELECT`
  when the value is written with `struct(...)` or `named_struct(...)`, in `CAST`, in `IN (...)` lists and in
  `UNION` / `INTERSECT` / `EXCEPT`: an input whose struct column differs from the first input's only in field names is
  cast by position to the first input's type (`spark_strict` rejects the names for `INTERSECT` / `EXCEPT`, like
  Spark). The set operation's input types are found by binding the first input on its own before the statement is
  bound (and the later inputs when the first has a struct column); an input that cannot be bound on its own (a
  prepared statement's parameter `?`, a reference to an outer query) keeps DuckDB's by-name rule. Spark's optimizer
  evaluates `typeof` / `to_json` over a `UNION ALL` in each input (`union-struct-typeof-pushdown`); the dialect
  reports the first input's type for every row. Everywhere else Spark rejects structs with different field names,
  which the lenient dialect accepts.
- Common types follow one implementation of Spark's `TypeCoercion` / `DecimalPrecision` rules
  (`src/spark_type_coercion.cpp`): two decimals widen to `widerDecimalType` (the fraction digits are kept and integer
  digits beyond precision 38 dropped; a value that does not fit is NULL, as Spark's non-ANSI cast), `array_union` /
  `array_intersect` / `array_except` / `arrays_overlap` take the tightest common element type, and `IN (subquery)`
  `findWiderTypeForTwo`. `-0.0` and `0.0` are equal in Spark's ordering; which of them comes first in `ORDER BY` and
  which one `min` / `max` return depend on Spark's sorter (`float-signed-zero-ties`).
- `array_sort` with a comparator: comparators of the form `CASE WHEN f(l) < f(r) THEN -1 WHEN f(l) > f(r) THEN 1
  ELSE 0 END` (also reversed, for a descending sort) over numbers, strings, booleans, dates and timestamps without
  NULL keys use a stable sort (O(n log n)). Other comparators are evaluated for every pair of elements (O(n²) time and
  memory) and the order is a port of Java's TimSort over those results, so an inconsistent comparator orders like
  Spark's.
- DuckDB's `max_expression_depth` (default 1000) is enforced while parsing: nesting and operator chains (`+`,
  comparisons, subscripts; not `AND` / `OR`, which are flattened) count, and a deeper statement fails with a
  Parser Error. spark_strict's `SET` only stores a Spark conf, so set the limit before selecting the dialect.
  Expressions nested deeper than about 60 levels are transformed on a helper thread with a 64 MB stack (Linux and
  macOS), enough for several thousand levels; deeper nesting (with a raised limit, or beyond 60 on other platforms)
  fails with "Expression is nested too deeply". On Linux the main thread commits stack up front (half its stack
  limit, up to 4 MB, where it fits) the first time it parses an expression: the 1 MB the nested transform may use,
  plus room for binding and the extension's walks of the statement at the default limit. A process that later
  reaches its address space limit (`RLIMIT_AS`) then gets that error (or an out-of-memory error) instead of a
  SIGSEGV from a stack that cannot grow; without the extension, DuckDB's own dialect can still crash that way. A limit
  raised far beyond 1000 is not safe: DuckDB's binder itself overflows the stack at several thousand levels (`NOT`
  x 6000, `+` x 8000), also in DuckDB's own dialect.
- `var_samp` / `variance` / `stddev(_samp)` / `std` / `skewness` / `kurtosis` / `covar_samp` / `corr` use Spark's
  update and merge formulas (doubles) and `median` / `percentile` Spark's exact interpolation, so they are aggregates
  with `OVER`, `DISTINCT` and `FILTER`. Spark's floating-point result depends on how its partitions split the rows;
  the dialect merges row by row, which equals Spark's answer for its single-row partitions and is within rounding
  otherwise. `median` / `percentile` keep every value of a group in memory (as Spark does); as a window function
  they also accept `ORDER BY` / a frame, which Spark rejects (`INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC`).
- In `spark_strict`, DuckDB's type errors raised while a `SELECT` binds are reported as `[DATATYPE_MISMATCH]` through
  DuckDB's rebind hook (`ClientContextState::OnPlanningError`). The CLI and `execute()` honour it; the Python relation
  API (`con.sql()` / `duckdb.sql()`) binds without it and shows DuckDB's raw error. The differential harness compares
  the error `execute()` gives for a read-only statement whose `con.sql()` bind failed (`test/engines.py`,
  `bind_error_fallback`; an `execute()` that succeeds there is a FAIL).
- More differences found by the fuzzers that are not fixed: see `test/fuzz/known_differences.toml` (8 entries). Spark's
  own SQL test inputs (`python test/fuzz/spark_corpus.py run`, inputs at v3.5.10 with `--IMPORT` inlined) still
  show, out of 11,089 statements, 272 DuckDB errors where Spark succeeds, 181 wrong results, 153 leniencies of
  `spark_strict` and 9 strict rejects of valid queries (measured 2026-12-07; 2026-12-06: 602 / 190 / 159 / 2; the 9
  strict rejects are `strict-filter-nondeterministic` and `corpus-view-alias`). Every one of these inputs is also a
  gate (`test/cases/spark_corpus/`), each difference a named expected failure with its owning phase.
- `CHAR(n)` comparisons follow Spark's `ApplyCharTypePadding`: two CHAR columns of different lengths compare with the
  shorter one blank-padded, a string literal is padded to the column's length, and a CHAR column next to any other
  string (a STRING / VARCHAR column, an expression) is compared as it is. One difference: an IN list that mixes CHAR
  columns with other strings (`c7 IN (c8, s)`) pads per pair, where Spark pads nothing, because DuckDB expands a short
  IN list into comparisons first.
- `STRUCT<>` (a struct type without fields) and `IDENTIFIER('``')` (a column with the empty name) are rejected: DuckDB
  has no empty STRUCT type and no zero-length identifiers.
- `CHAR(n)` / `VARCHAR(n)` columns: the padding and length-check casts for `n` > 255 are added when such a type is
  first used in a session; a database file that was created with one and is opened in a new session pads (and checks
  lengths) again only after the type is used.
- Statements are rewritten at the token level in places (see the table above). Error positions point at the
  original text. Of the 1,019 errors that Spark's own SQL test inputs produce here, 2 name an internal function
  (`to_json_impl` and `mask_impl`, for arguments of a type they do not accept); `python test/fuzz/spark_corpus.py
  names` measures this.
- Results that are not a property of Spark (Spark expert, plan phase 6), kept as residual xfail entries:
  `float-signed-zero-ties` (the order of -0.0 / 0.0 ties in `ORDER BY` / a window, and which of them `min` / `max`
  keep, depends on how Spark's sorter and merges receive the rows) and `decimal-sum-distinct-partitions` (an
  overflowing decimal `sum` / `avg(DISTINCT)` is `ARITHMETIC_OVERFLOW` or `NUMERIC_VALUE_OUT_OF_RANGE` depending on
  whether it overflows within a partition or while merging partial buffers; the dialect raises the latter).
- Approximate aggregates: `approx_count_distinct` is Spark's HyperLogLog++ over its XxHash64, equal for any input.
  `percentile_approx` / `approx_percentile` answer with the exact rank `sorted[max(1, ceil(p * n))]` of the values as
  doubles: Spark's own answer while `2 * (n - 1) < accuracy`, and within Spark's error bound beyond it, where Spark's
  answer depends on the partitioning. `histogram_numeric` is Spark's NumericHistogram, equal to Spark's for input
  that reaches it in one partition (one thread); over several, both engines' bins depend on the split.
- A map with both `0.0` and `-0.0` as keys: Spark keeps two keys (`Double.equals`), DuckDB's `MAP` holds them as one
  (its key check, `MapVector::CheckMapValidity`, runs again on casts), so the dialect raises `DUPLICATED_MAP_KEY`
  (`LAST_WIN` keeps one entry).
- Dates: Spark's `DATE` is the whole `INT` range of days; DuckDB's holds all but its two infinities and the minimum
  `INT`, so `date_add` / `date_sub` wrap like Spark's except onto those three days, which fail.
- `typeof` over a `UNION ALL` reports each input's struct field names (Spark's PushProjectionThroughUnion);
  `to_json` there still writes the union's (the first input's) names.
- `lower`'s Final_Sigma follows the JDK's word-break rules for the characters around the sigma (letters, digits,
  marks, the mid-word and mid-number punctuation), checked against Java 17 on random strings rather than derived
  from `java.text.BreakIterator`'s full rules.
- Errors Spark's ConstantFolding raises while optimizing (an ANSI cast of a bad literal, `1/0`) are raised for the
  select list's read columns and for `WHERE` / `HAVING` conditions (And / Or left-associative as Spark parses them);
  foldable parts of join conditions, `GROUP BY` / `ORDER BY` keys and aggregate arguments still fail only when a row
  reaches them, and a SQL `PREPARE` leaves them to `EXECUTE`.
- `agg(*)` (for example `collect_set(*)`) is not expanded to the table's columns as Spark does.
- Seeded `rand` / `randn` draw from Spark's `XORShiftRandom(hashSeed(seed + partitionIndex))` (`java.util.Random`'s
  `nextDouble` / `nextGaussian`), so a query whose rows reach the expression in one partition, in order (one
  thread), gets Spark's values; Spark's values depend on the partition and the row's position in it, and every
  thread here draws the partition-0 stream.
- `var_pop` / `var_samp` / `stddev` / `skewness` / `kurtosis` follow Spark's CentralMomentAgg, whose last digits
  depend on how rows are split into partitions and merged (`central-moment-partitions`).

## Build

The extension builds against DuckDB **v2.0.1** sources:

```bash
git clone https://github.com/duckdb/duckdb && cd duckdb && git checkout v2.0.1
GEN=ninja EXTENSION_CONFIGS=/path/to/duckdb-spark/extension_config.cmake make release
# -> build/release/extension/spark_dialect/spark_dialect.duckdb_extension
```

To load it into the `duckdb==2.0.1` Python package from a source checkout without tags (version
`v2.0.1-dev1`), open the connection with `allow_unsigned_extensions` and
`allow_extensions_metadata_mismatch`.

### Fast edit-test loop

Configure a DuckDB v2.0.1 build **once per worktree**, with that worktree's absolute
`extension_config.cmake` path as above. Activate the Python environment with `duckdb==2.0.1`,
`pandas`, `pytz` and `pyarrow`. From the extension repo:

```bash
export BUILD_DIR=/path/to/duckdb/build/release
scripts/dev/test-one sweep_findings.sql:16
```

`test-one` incrementally builds just the loadable extension, checks that the build belongs to this worktree,
and runs one assertion against the committed Spark result. **No Java or PySpark is needed.** The number is
the harness case index, not a SQL line number. The default dialect is `spark_strict`; pass `--dialect spark`
or a harness `--config key=value` if needed. File matrices still run their declared combinations.
Earlier setup and catalog/session commands run first; ordinary SELECT assertions are skipped. Mark a
side-effecting SELECT that later cases depend on with `-- @setup`. `XPASS` is useful feedback that a known
difference may now be fixed; run the whole file before removing its expectation.

To widen the check without starting Spark:

```bash
export SPARK_EXTENSION="$BUILD_DIR/extension/spark_dialect/spark_dialect.duckdb_extension"
python test/run_duckdb.py --dialect spark_strict --results "$(mktemp -d)" test/cases/sweep_findings.sql &&
python test/run_duckdb.py --dialect spark --results "$(mktemp -d)" test/cases/sweep_findings.sql
```

The [CI workflow](.github/workflows/ci.yml) reports a fast PR comparison as soon as the extension is built:
changed case files and a small source-specific smoke set, in both dialects, against **committed** goldens.
This does not replace the full comparison. The full jobs compare against **Spark 3.5.10 recordings**;
CI reuses a recording only on an exact cache hit for that group's cases, shared oracle inputs and CI recipe.
A cold cache records from Spark. Weekly and manual CI runs bypass the cache and record every group live.
The build artifact and coverage report are still published.

When changing a case, record and commit its updated golden (including the ANSI variant if that file is in
the ANSI group). This step, unlike running a comparison, needs `pyspark==3.5.10` and Java 17:

```bash
python test/make_golden.py test/cases/sweep_findings.sql
python test/run_duckdb.py -v    # full default comparison, not the inner loop
python scripts/coverage_report.py
```
