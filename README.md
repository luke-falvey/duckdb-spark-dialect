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
  `get_json_object`, `json_tuple`, `json_array_length` and `json_object_keys` follow Spark's own path grammar, reader and
  output text. One difference: a member with an unpaired surrogate escape (`"\ud800"`) makes the whole `json_tuple` row
  NULL in Spark, here only that column.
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
  statement is parsed, as Spark's parser does. `X'1'` (an odd number of digits) is `0x01` in both dialects. A function name that is no Spark
  function is rejected while the statement is parsed (Spark's LookupFunctions), except inside an expression subquery,
  where it is reported when the subquery binds (after the enclosing relations: a missing table is reported first).
  `TABLE(t)` as an argument of `range` or a generator in FROM raises Spark's type error once `t` resolves. `:name`
  is a named parameter, and a statement run without its parameter values is `UNBOUND_SQL_PARAMETER` (`execute()` and
  the CLI; the Python relation API checks `?` values itself).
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
  `USING` clause, like Spark without Hive support (`[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]`; with
  `SET spark_hive_support = true` it makes a Hive table, see "Files"), and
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

## Database files with interval columns (decision D6)

In the Spark dialects a table column of an interval range type (`INTERVAL DAY`, `INTERVAL HOUR TO SECOND`,
`INTERVAL YEAR TO MONTH`, ..., also inside `ARRAY` / `MAP` / `STRUCT`) is stored with the extension's alias type
(`spark_interval_day`, ...), so the column keeps its Spark type. **Such a database file needs the extension to use
that column.** Without the extension the file still opens, and DuckDB cannot refuse it up front: the failures come
per query, as binder or conversion errors (never a crash).

| without the extension | |
|---|---|
| works | opening the file (also replaying its write-ahead log), `information_schema` / `DESCRIBE` (the alias names), `SELECT` of the column, `CAST(x AS VARCHAR)`, `max` / `min`, `COPY ... TO` (Parquet `INTERVAL`, CSV text), `INSERT ... SELECT` of the same column, `CHECKPOINT`, everything on the other columns |
| fails (binder / conversion error) | arithmetic (`x + INTERVAL 1 HOUR`), comparisons, `ORDER BY` / `GROUP BY` / `UNION` / `IN` / joins on the column, `CAST(x AS INTERVAL)`, `INSERT` of a plain `INTERVAL` value |

With the extension loaded (any dialect) everything works, and a value of the other interval family (a month into a
day-time column) is rejected. DuckDB's own dialect keeps storing plain `INTERVAL`, and tables created before D6 keep
their plain `INTERVAL` columns. Details: *Interval ranges in tables* in `docs/behaviour-notes.md`; the contract is
checked by `test/interval_storage_check.py`.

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
statement as the change (one `MultiStatement`, one transaction). A database file stays readable without the extension,
except for what decision D6 stores: a table column of a Spark interval range type (see *Interval ranges in tables* in
`docs/behaviour-notes.md`).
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

## Files

The Spark dialects read local Parquet, CSV, JSON, text and binary files the way Spark does, and write all but binary
files:

```sql
SELECT * FROM parquet.`/data/events`;                        -- a file, a directory or a glob
CREATE TEMPORARY VIEW v USING parquet OPTIONS (path '/data/events', mergeSchema 'true');
CREATE TABLE t USING parquet LOCATION '/data/events';        -- the schema comes from the files
MSCK REPAIR TABLE t;                                         -- registers the partition directories, as in Spark
CREATE TABLE u (id INT, v STRING) USING parquet LOCATION '/data/other';
SELECT * FROM json.`/data/log.json`;                         -- also csv, text and binaryFile
CREATE TEMPORARY VIEW c USING csv OPTIONS (path '/data/in.csv', header 'true', inferSchema 'true');
INSERT INTO u VALUES (1, 'x');
CREATE TABLE w USING json PARTITIONED BY (day) LOCATION '/data/out' AS SELECT * FROM t;
INSERT OVERWRITE DIRECTORY '/data/report' USING csv OPTIONS (header 'true') SELECT * FROM w;
```

- `key=value` directories become columns, with Spark's type inference; a partitioned table reads its registered
  partitions only. Names that start with `_` or `.` are skipped.
- CSV and JSON have parsers of their own that follow Spark's (univocity, Jackson), not DuckDB's: the same options,
  modes (`PERMISSIVE` with its corrupt record column, `DROPMALFORMED`, `FAILFAST`), encodings, inferred types and
  errors. `.gz` files are decompressed.
- The schema of Parquet files is the first file's, or all files' with `mergeSchema`. Columns are matched by name; a declared type that
  Spark's reader accepts is converted as Spark does (`INT` to `TINYINT` keeps the low bits, a missing column is `NULL`).
- Dates and timestamps of Spark 2 (the hybrid calendar) are converted, by the files' metadata or the `datetimeRebaseMode`
  option and settings. Files of other writers that hold dates before 1582-10-15 raise Spark's `READ_ANCIENT_DATETIME`.
- `input_file_name()` gives the file's name, above filters, projections, sorts and limits of a scan.
- A table is a definition: DuckDB stores no rows for it, and its files are listed again for every query.
- `INSERT` writes new files (`part-00000-<uuid>-c000.snappy.parquet`, `_SUCCESS`) below `_temporary` and moves them into
  place at the end. `INSERT OVERWRITE` deletes what it replaces first, as Spark does; with
  `spark.sql.sources.partitionOverwriteMode=dynamic` only the partitions it writes. Partitions are registered, renamed,
  dropped (their files stay) and moved (`ALTER TABLE t [PARTITION (...)] SET LOCATION`) as in Spark.
- CSV, JSON and text lines are Spark's byte for byte, with the options of its writers (`compression`: none or `gzip`).
  Parquet files hold Spark's types and its schema (`org.apache.spark.sql.parquet.row.metadata`), so Spark reads back
  `CHAR(n)` and interval columns. A file of fewer than 249 rows is not compressed. How many files a query writes is DuckDB's choice, not Spark's: one for each thread.
- Files are outside DuckDB's transactions: `ROLLBACK`, or a later `INSERT` of the same `FROM ... INSERT ... INSERT ...`
  that fails, does not remove files already written.

These raise `UNSUPPORTED_FEATURE` instead of a result that could differ: other formats (ORC, Avro), other file systems than
the local one, CSV and JSON files in a `timeZone` other than the session's, compression other than gzip, CSV and JSON
files without any column, `input_file_name()` above a join or an aggregate, `input_file_block_start()`, timestamps before 1900 that
Spark 2 wrote in a time zone other than UTC, partition directories whose names differ in case, a table without
`PARTITIONED BY` over partition directories whose last columns are not the partition columns, and a declared type where
Spark's reader fails too (`INT` as `BIGINT`), `INSERT OVERWRITE` of some partitions of a managed table by a query that
reads that table, writing Parquet files with `lz4` or `lzo` and text files with a codec other than `gzip`,
`SET LOCATION` of a table whose rows DuckDB stores, and writing outside the Spark dialects or with the optimizer disabled.

### Hive tables

`SET spark_hive_support = true` (a DuckDB setting, off by default) gives the dialects what `enableHiveSupport()` gives Spark
(`spark.sql.catalogImplementation` is then `hive`):

```sql
SET spark_hive_support = true;
CREATE EXTERNAL TABLE logs (id INT, tags ARRAY<STRING>) PARTITIONED BY (day DATE)
  ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' COLLECTION ITEMS TERMINATED BY '|' LOCATION '/data/logs';
CREATE TABLE q (a STRING, b STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' LOCATION '/data/q';
CREATE TABLE p STORED AS PARQUET AS SELECT * FROM logs;
LOAD DATA LOCAL INPATH '/data/in' INTO TABLE logs PARTITION (day = '2024-01-01');
INSERT OVERWRITE LOCAL DIRECTORY '/data/out' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' SELECT * FROM p;
```

- Text files are read and written by the rules of Hive's `LazySimpleSerDe` (delimiters, `ESCAPED BY`, `NULL DEFINED AS`,
  nested types) and `OpenCSVSerde`; `STORED AS PARQUET` uses the Parquet reader and writer. Partitions, the strict mode
  of dynamic partitions, `SHOW CREATE TABLE [AS SERDE]`, `ALTER TABLE ... SET SERDE / SERDEPROPERTIES` and `CREATE TABLE LIKE`
  follow Spark.
- A Hive table without a `LOCATION` is a DuckDB table: it keeps the values themselves, not their text, it has no files, and
  `LOAD DATA` reads the files into it (`LOAD DATA INPATH` leaves them in place).
- There is no Hive metastore: tables of an existing one are not visible.
- `UNSUPPORTED_FEATURE`: reading and writing other SerDes and formats (ORC, Avro, SequenceFile, RCFile, `RegexSerDe`,
  `JsonSerDe`), `SET SERDE` / `SERDEPROPERTIES` of a table with partitions or of a managed table with rows, and `INSERT
  OVERWRITE` of a managed text table by a query that reads it.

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
ids `names-*` / `error-class-open` (group G of the scoreboard). Files marked `-- @exact` compare numbers exactly (no tolerance, `-0.0`
and `NaN` apart). Settings apply per file (`-- @config k=v`), per case (`-- @set`), as a product (`-- @matrix`) or
for a whole run (`--config k=v`); every setting is set in Spark and, with the same `SET`, in the dialect. A case that
fails in a known way is an expected failure (`XFAIL`, an entry of `test/xfail.toml`); a case that starts to pass is an
`XPASS` and fails the run until its entry is removed, as does an entry that matches nothing.

**Settings.** `SET` / `RESET` / `SET TIME ZONE` work like Spark's: validated, case-sensitive keys, one stored value per
connection. A semantic setting is *emulated* (`spark.sql.ansi.enabled` partly, `session.timeZone`,
`mapKeyDedupPolicy`, `legacy.sizeOfNull`, `jsonGenerator.ignoreNullFields`, `function.concatBinaryAsString`,
`function.eltOutputAsString`, `chunkBase64String.enabled`, `decimalOperations.allowPrecisionLoss`,
`legacy.statisticalAggregate`, `legacy.negativeIndexInArrayInsert`, `legacy.followThreeValuedLogicInArrayExists`,
`legacy.timeParserPolicy`, `storeAssignmentPolicy`, `variable.substitute` (`${name}` in a string literal or a `SET`
value, and outside literals: a name, an expression or a relation, substituted when the statement is parsed;
`SET hivevar:name` sets `name`, and a `SET` / `RESET` key may be written with `${...}`; the `${system:...}` JVM properties are not emulated, nor a reference where the
placeholder cannot stand: inside a name (`t_${x}`, `` `${x}` ``), a keyword or number (`ORDER BY c ${dir}`,
`DECIMAL(${p}, 2)`, `TABLESAMPLE (${n} PERCENT)`) or `IDENTIFIER((${x}))`); the parser switches, read
when a statement is parsed: `parser.escapedStringLiterals`, `ansi.doubleQuotedIdentifiers` (also a double-quoted
qualifier, table or view name, column list or table alias), `ansi.enforceReservedKeywords`,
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
relation or struct field is unresolved; columns that differ only in case (`t(a, A)`, a subquery or CTE's
`SELECT 1 AS x, 2 AS X`, or two relations of a join) are distinct columns with `true` and `AMBIGUOUS_REFERENCE` with
`false`, but not a table's or a view's); further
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
adds the time zone and decimal precision configurations). The 4,448 statements of the 88 base files (documented
examples, operators, literals, query syntax, DDL/DML, TPC-H, fuzz and limitation reproducers, ANSI runtime, exact-value
regressions, parser alternative order, column names, generated names, corpus and sweep findings, and the regression files
of the common-type, function-type, arithmetic, interval / NTZ and ANSI work): in `spark_strict` 4,368 pass and 80 are
expected failures (default configuration, measured in phase 8); under `spark` 235 are `LENIENT` (queries that Spark rejects at analysis time and the lenient dialect
accepts).
The cases that still differ are listed as expected failures, grouped by id with a reproducing example, in
[docs/plans/spark-parity/known_differences.md](docs/plans/spark-parity/known_differences.md). They are counted by
group in [docs/plans/spark-parity/scoreboard.md](docs/plans/spark-parity/scoreboard.md): about 740 cases, down from
4,273 at the start of the parity plan. CI fails when a group's count rises.

Each id was audited in phase 8 ([signoff.md](docs/plans/spark-parity/signoff.md)). Every id falls in one of four
kinds:

- **a Spark-side issue**: a Spark defect, or a result that depends on Spark's partitioning or plan;
- **a DuckDB limit**, with an upstream draft;
- **an owner decision**: the scope, interval storage;
- **planned dialect work**.

The user-facing summary is [Limitations](#limitations-where-the-dialects-differ-from-spark-3510) below. Run
`python scripts/xfail_summary.py` for the table.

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
22 queries), TPC-DS, each function and operator, and parsing (about 2x). The single source for these ratios is
[docs/PERFORMANCE_RESULTS.md](docs/PERFORMANCE_RESULTS.md), generated by `bench/report.py`; it was measured with
`duckdb==2.0.1`. See [docs/PERFORMANCE.md](docs/PERFORMANCE.md) for the
method and analysis.

### Limitations: where the dialects differ from Spark 3.5.10

The list comes from the residual expected failures, audited case by case in phase 8
([docs/plans/spark-parity/signoff.md](docs/plans/spark-parity/signoff.md)), and from the gaps that have no test.
Each item names what would close it:

- **upstream**: a DuckDB change, drafted in [upstream_drafts.md](docs/plans/spark-parity/upstream_drafts.md);
- **owner**: a decision of the plan's section 7 (D1 to D11, decided 2026-12-08);
- **planned**: work the extension can do and has not done yet;
- **none**: nothing can, because Spark itself gives no single answer.

How each feature behaves in detail is in [docs/behaviour-notes.md](docs/behaviour-notes.md).

**Results Spark itself does not fix.** Spark's answer here depends on its partitioning, its physical plan or the run,
so no other engine can match it in general. The dialect gives one of Spark's possible answers, usually the one for
a single partition read in order. Closed by: none. The owner accepted these as residuals (D5: within the documented
error is enough; D8).

- `rand(seed)`, `randn`, `shuffle`, `TABLESAMPLE ... REPEATABLE`, `monotonically_increasing_id`,
  `spark_partition_id`, the element order of `collect_set`.
- The last digits of `var_pop`, `var_samp`, `stddev`, `skewness` and `kurtosis`. Those of
  `skewness` and `kurtosis` can differ from Spark's over a single partition too (planned).
- `histogram_numeric` bins, and `percentile_approx` beyond its exact range.
- The order of `-0.0` / `0.0` ties in `ORDER BY` (D8).
- Whether an overflowing decimal `sum` / `avg` is `ARITHMETIC_OVERFLOW` or `NUMERIC_VALUE_OUT_OF_RANGE`.
- `element_at(array, NULL)` under ANSI, and an `array_sort` comparator over a NULL element.
- File sizes and `transient_lastDdlTime` in `DESCRIBE ... PARTITION` of file-based tables.
- A map with a NULL or repeated key that Spark never builds, or builds only in some plans. A lookup in a map written in
  place, `map(k1, v1, ...)[key]`, is `CASE key WHEN k1 THEN v1 ... END` in the dialect, as in Spark over a table
  (SimplifyExtractValueOps); a projection read directly from a `VALUES` table builds the map in Spark
  (ConvertToLocalRelation) and raises `NULL_MAP_KEY`. `size(map(...))` of columns and literals is its number of pairs,
  as in Spark (also through `nvl` / `coalesce`), and so is `count` of a constructor; `count(x)` of another `x` Spark
  proves not nullable still builds the map in the dialect, which Spark does not.
- `%s` of a binary in `format_string` / `printf` / `to_csv`, which Spark prints as the JVM's `[B@<hash>`.

**Keywords as names.** Spark reserves no word unless `spark.sql.ansi.enforceReservedKeywords` is on, and the dialects read
an unquoted keyword as a name wherever the statement parses no other way (`SELECT order, to FROM table`). In `spark`,
`array[0]` is an element of the column `array`, as in Spark; DuckDB's list literal keeps `ARRAY[1, 2]` and `ARRAY[]`.
Where `t` has no alias, Spark reads `FROM t WHERE (flag)`, a list of plain column names in parentheses at the end of the clause, as the table alias
`where` with column names, and does not filter. `spark_strict` does the same; `spark` filters by `flag`. Spark refuses an
alias before `TABLESAMPLE (...)` and after `PIVOT (...)`; `spark` accepts both. Closed by: not planned.

**Repeated column names.** A derived table may have two columns of one name (`SELECT a FROM (SELECT 1 a, 2 a)`). Reading
such a name is `AMBIGUOUS_REFERENCE` in Spark and `spark_strict`; `spark` reads the first. Closed by: not planned.

**Repeated `PIVOT` values.** Spark casts each value to the pivot column's type, so `IN ('2', '02')` over an `INT` column
names one value twice. When every aggregate is a number or `BOOLEAN`, Spark 3.5 then fills the wrong column, or none; the
dialects give the same result. With several aggregates it writes past its aggregation buffer, and the numbers it returns
are other data's bytes: the dialects refuse that statement. Closed by: not planned.

**Spark 3.5.10 bugs.** Where Spark 3.5.10 fails deterministically with an unclassified exception or `INTERNAL_ERROR`,
`spark_strict` reproduces the failure (owner decision D7) and the lenient dialect gives the result or error Spark
intends:

- `get`, `schema_of_csv` and `schema_of_json` of an argument of the wrong type (`ClassCastException`);
- `aes_decrypt` of input too short for its mode (`IllegalArgumentException`);
- a window function inside `explode` / `posexplode`'s argument, `to_timestamp(<number>, <format>)`, and `range()`
  with `nvl`, `ifnull`, `nvl2`, `nullif` or a scalar subquery as a bound (`INTERNAL_ERROR`);
- an `IN` / `EXISTS` subquery over grouping columns in an aggregate's select list (SPARK-47070, fixed in 4.0).
- `format_number` with a malformed literal pattern: Spark swallows the first such error in a query while it builds the
  plan description and formats with what the failed pattern left behind; both dialects do the same.

Not reproduced, because Spark's failure depends on its plan (closed by: none): a correlated `EXISTS` / `IN` in a
join's `ON` clause, which the dialect runs with standard semantics.

**Types DuckDB cannot represent.** Closed by: upstream, except where noted.

- `spark.sql.legacy.allowNegativeScaleOfDecimal=true` is rejected: DuckDB's DECIMAL has no negative scale (U15).
- A `TIMESTAMP` at Spark's saturated extremes: INT64 microseconds is DuckDB's `infinity` (U14), and in a session zone
  west of UTC the minimum has no wall clock.
- Structs with duplicate field names, or an empty field name (`named_struct('a', 1, 'a', 2)`,
  `named_struct('', 1, 'b', 2)`): values, field access, `to_json`, `to_csv` and `typeof` follow Spark, but the
  result column's type keeps a placeholder field name (U13, U4).
- A map with both `0.0` and `-0.0` as keys: Spark keeps two keys, and the dialect raises `DUPLICATED_MAP_KEY` (U10).
- A query that selects no column: `` SELECT `(e|f)` `` under `quotedRegexColumnNames`, when no column matches,
  raises an error (U16).
- `DATE` arithmetic that lands on DuckDB's three reserved day numbers fails; Spark wraps. The same holds for
  `date_from_unix_date` of `-2147483648`, `-2147483647` or `2147483647`, which Spark returns as dates (U14).
- A DOUBLE `avg` / `sum` under `GROUPING SETS` / `ROLLUP` / `CUBE` whose partial sums pass 2^53 rounds differently:
  DuckDB combines the finest groups' states, Spark aggregates each set from the rows (U24).
- A `BINARY` cast to `STRING` whose bytes are not valid UTF-8: Spark's string keeps the bytes, DuckDB's `VARCHAR`
  must be valid UTF-8, so each malformed byte becomes U+FFFD. `hex`, `length`, `octet_length`, `bit_length`, `md5`,
  `sha1`, `sha2`, `crc32`, `base64`, `hash`, `xxhash64` and a cast back to `BINARY` of the cast read the original
  bytes, also when the cast is a branch of `CASE`, `IF` or `COALESCE` (not when that argument holds an `IN` / `EXISTS`
  subquery); comparisons, grouping, set operations and other string functions see the replacement characters (U25).

**Column names.** Spark's generated names are reproduced (all but 2 of 51,773 tested statements), except:

- Duplicate output names of a derived table are kept (`x`, `x`) except in one shape: a `LATERAL` join of subqueries
  that repeat a name through `*` (`join-lateral.sql` 40; upstream U12). A struct field with the empty name keeps a
  placeholder name in the result type (`struct(1 AS ``)`; upstream U4).

**Name resolution and error classes.**

- Columns that differ only in case follow `spark.sql.caseSensitive` (distinct columns with `true`,
  `AMBIGUOUS_REFERENCE` with `false`) in a relation's column list (`t(a, A)`), a subquery's or CTE's select list and
  across the relations of a join, but not in a table or a view (a stored view's columns are known only by binding),
  and `CREATE VIEW / TABLE` with them does not raise Spark's `COLUMN_ALREADY_EXISTS` under `false` (upstream U2).
- `SELECT ?` / `SELECT :p` without parameters raise `UNBOUND_SQL_PARAMETER` in `spark_strict`; the lenient dialect has
  DuckDB's missing-parameter error and does not parse `:p`.
- `arr.f` of an array of structs (the array of each element's field) works for the columns of tables, views,
  subqueries, CTEs and `VALUES`, also read from a correlated or `LATERAL` subquery, or beside a table function.
- `spark_strict` error classes differ from Spark's in 16 of 42,884 tested cases.
- Errors that depend on the shape of the query: rare combinations raise where Spark returns a value, or the reverse.
  Those found have a Spark-checked example in [known_differences.toml](test/fuzz/known_differences.toml) or are listed
  under "Residuals" in [signoff.md](docs/plans/spark-parity/signoff.md).

**Wrong results that are known.** One rare shape is left: under ANSI or in `try_cast`, a value that a CTE, a side of a join
or an `array(...)` widens from at most 18 digits to a `DECIMAL` of more than 18, cast to `INT` or less by the query around it.
Spark truncates it, the dialect rounds it through a double (9.99999999999999999 is 9 or 10). In a `UNION ALL` branch with
`ORDER BY ... LIMIT` below a `WHERE` it is the reverse.

**Syntax and settings.**

- `${var}` is substituted outside string literals too (`SET hivevar:x` stores `x`), except where a placeholder cannot
  stand: inside a name (`t_${x}`, `` `${x}` ``), in place of a keyword or a number (`ORDER BY c ${dir}`,
  `DECIMAL(${p}, 2)`, `TABLESAMPLE (${n} PERCENT)`) and `IDENTIFIER((${x}))`. Spark substitutes the text before
  parsing (upstream U1 would allow the same).
- `spark.sql.ansi.doubleQuotedIdentifiers` applies to qualified names too (`"t"."a"`, `t."a"`, `"t".*`).
- With that setting off, `spark_strict` still accepts a double-quoted name after `FROM` / `JOIN` / `INTO` /
  `TABLE`, because DuckDB's Python client generates such statements (upstream U18, a duckdb-python change).
- `NOT NULL` of a `USING` table is kept for its partition columns only: Spark stores the other columns as nullable and
  accepts a `NULL`.
- `\N{NAME}` (a Unicode character by its name) in a regular expression is a syntax error: it needs the table of all
  33,000 names. Everything else of `java.util.regex` is supported: a pattern RE2 runs with Java's meaning runs in RE2,
  any other (lookaround, back references, possessive quantifiers, `\G`, character class intersections, ...) in the
  extension's own matcher (`src/spark_java_regex.cpp`).
- Every semantic setting the dialect does not emulate is rejected by `SET` with `SPARK_DIALECT_UNSUPPORTED_CONF`
  (SQLSTATE `0A000`). After the phase 4 work, only `legacy.allowNegativeScaleOfDecimal` is left (see types above).

**Out of scope** (plan section 2; owner: D1). These raise `UNSUPPORTED_FEATURE` in both dialects:

- files of other formats than Parquet, CSV, JSON, text and binary files (see "Files");
- Hive's metastore, and SerDes other than those of text, CSV and Parquet (see "Hive tables");
- running JVM code: `CREATE FUNCTION f AS 'class' [USING JAR ...]` is recorded (`SHOW`, `DESCRIBE`, `REFRESH` and
  `DROP FUNCTION` work) and a call of it raises `CANNOT_LOAD_FUNCTION_CLASS`; `ADD ARCHIVE` does not unpack an archive.

Script `TRANSFORM` (also `MAP` and `REDUCE ... USING 'script'`) runs the script with `/bin/bash -c`, as Spark does without
Hive, on Linux and macOS. So SQL text can run any shell command with the rights of the DuckDB process: do not run
untrusted SQL without `SET enable_external_access = false`, which turns scripts and `ADD FILE | JAR` off. One process
reads the whole input (Spark: one per partition). The files of `ADD FILE` are in the
script's directory.

`UPDATE`, `DELETE` and `MERGE INTO`, which Spark 3.5 rejects for session-catalog tables, raise Spark's error in
`spark_strict` and run as DuckDB's in the lenient dialect.

**Leniency by design.** The lenient `spark` dialect accepts DuckDB SQL, and many statements Spark's analyzer rejects
(implicit casts, DuckDB functions and syntax). `CREATE TABLE ... USING` a data source Spark does not include (`delta`,
`iceberg`, ...) makes an ordinary table. Use `spark_strict` to check portability.

The rule (owner decision D11): the lenient dialect rejects, with Spark's error class, only the statements whose lenient
result would mislead a Spark user. Everything else Spark rejects, it accepts. The rejected shapes are listed in
[docs/behaviour-notes.md](docs/behaviour-notes.md#statements-the-lenient-dialect-rejects-d11). In short:

- ambiguous names: an ORDER BY name that two FROM tables give the select list, `a` / `A` in one relation's column list;
- duplicate (case-insensitive) output columns of CREATE TABLE ... AS / CREATE VIEW ... AS;
- LATERAL with NATURAL or USING;
- a non-constant `ntile` / `nth_value` argument;
- LIMIT / OFFSET of NULL, a boolean, a fraction or a string;
- a boolean where a number is required (`round(2.5, true)`), also against a number in `IN (subquery)`;
- an array, map, struct or interval where text, binary or a number is required (`ascii(array(1, 2))`), and `concat` of
  an array with text;
- anything but a date, timestamp or string where only a date / timestamp is accepted (`date_add(true, 1)`);
- values without a common type in `greatest` / `least` / `if` / CASE / `coalesce` (`greatest('abc', 1)`);
- a condition that is not a boolean: WHERE, JOIN ON, an aggregate's FILTER, CASE WHEN, IF, NOT, AND / OR, a `filter`
  lambda, `every` / `some` / `bool_and` / `bool_or`, `assert_true`.

Some other rejections apply in both dialects too:

- the store-assignment checks of `INSERT`;
- the commands a datasource table does not support;
- the `NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT` rule (without `spark_hive_support`), for a `CREATE TABLE` without any
  clause of Hive in `spark_strict` only.

**Client APIs.**

- The Python relation API (`con.sql()`, `duckdb.sql()`) binds without DuckDB's rebind hook and without the post-bind
  step. In `spark_strict`, a type error there shows DuckDB's message without Spark's class, and generated column
  names are reported as parsed (upstream U7).
- In `spark_strict`, the relation API's generated SQL goes through Spark's rules. Relations built from `con.sql()` and
  `con.from_df()` chain (`set_alias`, joins): the dialect reads the double-quoted names of a statement that names a
  relation DuckDB generates as names (D9, upstream U22). `rel.set_alias()` / `rel.join()` on `con.table()` /
  `con.view()`, whose SQL names no generated relation, still fail with `PARSE_SYNTAX_ERROR`, as do `rel.describe()`,
  `rel.to_table()` and `rel.to_csv()` / `to_parquet()`. Use the lenient dialect for those (`test/relation_api_check.py`).
- A prepared statement keeps the parser settings of its `PREPARE`.
- Nine internal aggregates (`spark_sum`, `spark_avg`, `spark_mean`, `spark_try_sum`, `spark_try_avg` and the four
  `*_exact` variants) are also registered in schema `main`, so they show in `duckdb_functions()` there and resolve in
  the default DuckDB dialect. DuckDB re-binds an exported aggregate state (the ROLLUP / CUBE cascade, partial aggregate
  pushdown below joins, aggregate reuse) by name in `main` only. Closed by: upstream (U27).

Other gaps without a test case are listed in the [sign-off](docs/plans/spark-parity/signoff.md#known-gaps-without-a-test-case).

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
