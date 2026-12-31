# Behaviour notes

Details of how the Spark dialects behave in areas where the emulation has edges. They used to be the README's
"Limitations" section. The differences from Spark 3.5.10 are summarized in the README's
[Limitations](../README.md#limitations-where-the-dialects-differ-from-spark-3510), and audited case by case in
[plans/spark-parity/signoff.md](plans/spark-parity/signoff.md).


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
  their value contains only months or only days. Tables keep the range (decision D6; see *Interval ranges in tables*).
  An implicit conversion Spark's analyzer refuses between an interval range or TIMESTAMP_NTZ and another type (a UNION,
  `IN`, a comparison or a boolean context with a boolean, a number, a date, ...) is a `DATATYPE_MISMATCH` when the
  statement is bound, not a run-time error. A remap of Spark's `TIMESTAMP` to DuckDB's `TIMESTAMPTZ` was measured and not
  kept (DuckDB's calendar functions on `TIMESTAMPTZ` are 9 to 22 times slower; [perf-log.md](perf-log.md)), so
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
  table), and names Spark derives from resolution (bare outer references, `outer(...)`, implicit casts of columns). A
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
  query (`t.c`, `t.*`, also in `QUALIFY` and `ORDER BY`) are read through hidden columns of the derived table. In a
  query with `GROUP BY` (also `ROLLUP`, `CUBE`, `GROUPING SETS`) or aggregates, the grouping moves into a derived table
  below the windows; its `HAVING` reads grouping columns and aliases, an aggregate call in it is an error, like in
  Spark. Not supported: a select alias as the grouping expression (raises `[UNSUPPORTED_FEATURE]`) and, over a join, a
  correlated subquery that references the joined tables.
- `HAVING` over `GROUPING SETS`, `ROLLUP` or `CUBE` in a query with window functions: a condition on grouping columns
  only filters after the windows (`sum(sum(x)) OVER (ORDER BY g) ... GROUP BY ROLLUP(g) HAVING g > 1` counts the removed
  rows), one that reads an aggregate or `grouping_id()` before them, like in Spark 3.5.10.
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
  position, partition transforms, generated columns, and without `spark_hive_support` Hive tables (`STORED AS`, `ROW FORMAT`,
  `USING hive`);
  `spark_strict` also rejects a data source Spark does not include (`USING delta`: `DATA_SOURCE_NOT_FOUND`) and `UPDATE`, `DELETE` and `MERGE`, which the lenient dialect runs as DuckDB's. Partition existence checks
  (`DESC ... PARTITION`, `ADD` / `DROP` / `RENAME PARTITION`) read the table through a connection of their own (a bind
  cannot query its own context): inside an open explicit transaction they do not see its uncommitted rows. `CREATE FUNCTION
  ... AS 'class'` records the name only (no JVM: a call raises `CANNOT_LOAD_FUNCTION_CLASS`).
- Script `TRANSFORM`, `ADD` / `LIST JAR | FILE | ARCHIVE` (`src/spark_script.cpp`): the tokenizer writes the script as
  `spark_script_transform`, which starts `/bin/bash -c <script>` once, writes the rows as tab-separated text and reads
  the output back. `enable_external_access = false` turns it off; Windows and wasm raise `UNSUPPORTED_FEATURE`.
- Parquet files (`src/spark_files.cpp`, README "Files"): a query over files is rewritten to `read_parquet` with one
  `SELECT` for each schema and calendar of the files, below a projection that gives Spark's types. The files' metadata
  is read when the query is bound, through a connection of its own. DuckDB's `hive_partitioning` only supplies the text
  of the directories; the listing, the hidden files and the partition types are the extension's.
- CSV, JSON, text and binary files (`src/spark_text_files.cpp`): the table function `system.spark.spark_read_records`
  reads them, one file per thread, with the parsers of `from_csv` and `from_json` (`src/spark_csv.cpp`, a port of
  univocity's parser as Spark configures it; `SparkJsonSanitizer`). DuckDB's `read_csv` / `read_json` are not used:
  they split records, trim, infer types and treat bad records by other rules. Known differences: schema inference
  always reads every record (`samplingRatio` only decides in Spark which records are looked at); an option given twice
  takes the last value (Spark: `DUPLICATE_KEY`); a file without any column (an empty CSV file) raises
  `UNSUPPORTED_FEATURE`, since DuckDB has no relation without columns.
- Writing files (`src/spark_write.cpp`): the pre-optimizer pass replaces the `INSERT` / `CREATE TABLE AS` of a table
  with a `LOCATION`, and the `COPY` that `INSERT OVERWRITE DIRECTORY` is rewritten to, by an operator of the extension.
  Each thread writes a file of its own below `<path>/_temporary/<uuid>` (Parquet with DuckDB's writer, text lines from
  `to_csv` / `to_json`); the last step moves them to `<path>[/k=v]` and registers the partitions. `INSERT OVERWRITE` is
  a `DELETE` and an `INSERT` in the dialect: the `DELETE` of a table over files deletes nothing, it leaves its scope
  (static partition values, dynamic or not) for the `INSERT`, whose operator deletes the replaced files. Known
  differences: the number of files; a file is not written for a task without rows except the first; the error of a
  failing row is that row's, not wrapped in Spark's `TASK_WRITE_FAILED`; an `INSERT` that leaves out a `VARCHAR(n)`
  column of a Parquet table works (Spark 3.5.10: `IllegalStateException: Unsupported data type VarcharType`).
- Hive tables (`src/spark_hive.cpp`, README "Hive tables"): the storage of a table (SerDe, formats, properties) is kept in its
  tags. `LOAD DATA` is rewritten to an `INSERT` whose source is `system.spark.spark_load_data`; for a table with a `LOCATION`
  the operator copies or moves the files. `test/hive_spark_check.py` runs `test/hive/*.sql` and random lines in Spark with
  Hive support and in the dialect. Known differences (marked `-- differs:` in those files): Spark reads a timestamp in the
  JVM's time zone and shows it in the session's, the dialect uses the session's for both; `SHOW CREATE TABLE` of a `CREATE
  TABLE AS` does not print the query's `NOT NULL`; `NULL` partition values of a managed table stay `NULL`
  (`__HIVE_DEFAULT_PARTITION__` for a STRING column in Spark); the wording of some errors.
- `default` in `default.t` is DuckDB's schema `main`. An existing DuckDB schema named `default` cannot be reached from the
  Spark dialects.
- Spark 3.5.10's vectorized reader refuses a Parquet page whose last bit-packed run is padded by more than seven values;
  DuckDB's writer pads it to 256. So the extension cuts the row groups itself (a remainder of fewer than 249 rows joins
  the row group before it), and a file of fewer than 249 rows, or of very large values, is written uncompressed whatever
  the codec, with the run lengths corrected in place (`ParquetPages`). `test/files_spark_check.py` has Spark read files
  of many sizes. Files of DuckDB's own `COPY` are not touched.
- `CREATE TABLE ... USING` drops `NOT NULL` from all but the partition columns (`CreateDataSourceTableCommand` stores the
  schema `asNullable`), so `SHOW CREATE TABLE` does not print it and a `NULL` is accepted.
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
- `CHAR(n)` / `VARCHAR(n)` columns are stored as `spark_char(n)` / `spark_varchar(n)`. Database files written by builds
  from before 25 December 2026 have `spark_char_n` / `spark_varchar_n` instead; they work the same way and need no
  conversion. `test/char_storage_check.py` checks both.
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
- Seeded `rand` / `randn` draw from Spark's `XORShiftRandom(hashSeed(seed + partitionIndex))` (`java.util.Random`'s
  `nextDouble` / `nextGaussian`), so a query whose rows reach the expression in one partition, in order (one
  thread), gets Spark's values; Spark's values depend on the partition and the row's position in it, and every
  thread here draws the partition-0 stream.
- `var_pop` / `var_samp` / `stddev` / `skewness` / `kurtosis` follow Spark's CentralMomentAgg, whose last digits
  depend on how rows are split into partitions and merged (`central-moment-partitions`).


## Operator operand types: the lenient dialect rejects what Spark rejects

Before this change the lenient dialect (`spark`) kept DuckDB's implicit casts for several operand types of the comparison and arithmetic
operators, and ran statements that Spark 3.5.10's analyzer rejects. It now raises Spark's error class at analysis for
exactly the pairs Spark rejects; the strict dialect already did for most of them, and now also for the map comparisons
and collection arithmetic below. Nothing Spark accepts is rejected.

Evidence: a sweep of `=`, `<>`, `<`, `<=`, `>`, `>=`, `<=>`, `+`, `-`, `*`, `/`, `%` over 14 operand types (INT, BIGINT,
DOUBLE, DECIMAL, STRING, BOOLEAN, DATE, TIMESTAMP, BINARY, INTERVAL, ARRAY, MAP, STRUCT, NULL; 2352 statements of the form
`SELECT <literal> <op> <literal>`), run through Spark 3.5.10's analyzer and both dialects, with
`spark.sql.ansi.enabled` false and true. Both dialects now agree with Spark on every one of the 2352 x 4 statements.
Regression cases: `test/cases/operator_types.sql` (recorded from Spark).

### Statements that ran in the lenient dialect and are now an analysis error

`spark.sql.ansi.enabled=false` (the default): 64 operand pairs.

| operator | Spark's error class | pairs | left/right operand types |
|---|---|---:|---|
| `%` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | double/boolean, string/boolean, boolean/double, boolean/string |
| `+` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 1 | array/array |
| `+` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 2 | bigint/date, date/bigint |
| `-` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 1 | date/bigint |
| `/` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 18 | int/boolean, bigint/boolean, double/boolean, decimal/boolean, string/boolean, boolean/int, boolean/bigint, boolean/double, boolean/decimal, boolean/string, boolean/null, null/boolean, null/date, null/timestamp, null/binary, null/array, null/map, null/struct |
| `/` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 1 | boolean/boolean |
| `<` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `<` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `<=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>=` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `>=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |

`spark.sql.ansi.enabled=true`: 48 operand pairs (a boolean ordered against a number was already rejected under ANSI).

| operator | Spark's error class | pairs | left/right operand types |
|---|---|---:|---|
| `%` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 2 | double/boolean, boolean/double |
| `%` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 2 | string/boolean, boolean/string |
| `+` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 1 | array/array |
| `+` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 2 | bigint/date, date/bigint |
| `-` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 1 | date/bigint |
| `/` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 16 | int/boolean, bigint/boolean, double/boolean, decimal/boolean, boolean/int, boolean/bigint, boolean/double, boolean/decimal, boolean/null, null/boolean, null/date, null/timestamp, null/binary, null/array, null/map, null/struct |
| `/` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 3 | string/boolean, boolean/string, boolean/boolean |
| `<` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |

Examples: `SELECT 1 <= true`, `SELECT 1 / true`, `SELECT DATE'2020-01-01' + 1L` (use `+ 1`: Spark's date_add takes an
INT), `SELECT map(1, 1) = map(1, 1)`, `SELECT array(1) + array(1)` (DuckDB concatenated the lists; use `concat`).

### Statements that failed at execution and now fail at analysis

138 more pairs (`/`: 114, `%`: 24, in both ANSI modes), such as `DATE'2020-01-01' / DATE'2020-01-01'` or
`'a' % array(1)`, were already errors in the lenient dialect, but only when executed (a DuckDB conversion or binder
error during execution); they are now Spark's DATATYPE_MISMATCH at analysis, like the strict dialect.

### Cost

The checks compare the two operand types once when the operator is bound; nothing runs per row. Latency A/B of the
build before and after (bench/latency_bench.py, tiny statements, median of 300 runs, three alternating rounds, warm
connection): no measurable change; the geometric mean of the after/before ratios is 0.94 in the lenient dialect and
0.96 in the strict one (run-to-run noise).

TPC-H at scale factor 0.1 in the lenient dialect (bench/ab.py, the two builds interleaved): the geometric mean of the
after/before ratios over the 22 queries is 1.013. The two queries outside noise on the first pass did not reproduce:
Q02 (1.18) measured 1.006 over 25 runs and Q01 (1.06) measured 1.000 [0.980, 1.025] over 41 runs. PREPARE of Q01 and
Q02 takes the same time in both builds (2.5 ms and 5.0–5.3 ms), so the bind-time checks add no visible cost.

## Interval ranges in tables (decision D6)

In the Spark dialects a table column keeps Spark's interval range, as Spark does (`CREATE TABLE t (x INTERVAL DAY)`, a
CTAS of `INTERVAL '2' HOUR`, `ARRAY<INTERVAL DAY>`, struct fields, `ALTER TABLE ADD COLUMNS`): the column is stored with
the extension's alias type (`spark_interval_day`, `spark_interval_hour_to_second`, ...), as `TIMESTAMP_NTZ` columns
keep `spark_timestamp_ntz`. Its type, `CAST` to a string, `extract`, store assignment (`spark.sql.storeAssignmentPolicy`:
ANSI accepts the exact range only, STRICT any range of the family, LEGACY Spark's cast, which truncates to the target's
end field) and result types follow the range. The stored value is never truncated by the range (a day-time interval
is DuckDB's days and microseconds, a year-month one its months).

**File compatibility.** A database file with such a column needs the extension for most uses of that column:

- with the extension loaded (any dialect) everything works, and a write of the other interval family (a month into a
  day-time column, by `INSERT`, `UPDATE` or `COPY FROM`) is a conversion error;
- without it the file still opens: `information_schema` shows the alias names, and `SELECT`, `CAST(x AS VARCHAR)`,
  `max`, `COPY ... TO`, `INSERT ... SELECT` of the same column and `CHECKPOINT` work, but arithmetic, comparisons,
  `UNION`, `IN`, `CAST(x AS INTERVAL)` and inserting a plain `INTERVAL` are binder or conversion errors. DuckDB v2.0.1
  has no hook to refuse such a file when it is opened, so these errors come per query;
- `ALTER TABLE ... ALTER COLUMN ... TYPE <interval range>` (DuckDB's dialect; Spark 3.5 has no type change for these
  tables) left in the write-ahead log cannot be replayed without the extension, and Python's `duckdb.connect` replays
  the log before any `LOAD`: such a file does not open until it is attached from a connection that loaded the extension
  (`ATTACH` after `LOAD`), or checkpointed first. This is not new with D6;
- `COPY ... TO` Parquet writes Parquet's `INTERVAL` (milliseconds; DuckDB's own limit) and reads back as plain
  `INTERVAL`; CSV writes DuckDB's interval text.

DuckDB's own dialect stores `INTERVAL` for the ranges it infers, so its files stay portable. Tables created before D6
keep their plain `INTERVAL` columns: they accept any interval as before, but their columns read as calendar intervals
(recreate the table to get the range). The alias names are a storage format and are never renamed.
`test/interval_storage_check.py` checks this contract.


## Behaviour changes

Changes to what a dialect accepts, made under owner decision D11: the lenient dialect rejects what Spark rejects (confirmed by the owner; the earlier lenient rejections stay).

- **The lenient dialect rejects `SET key = 'a;b'`** (a `;` in the value outside backquotes, also `'a'';'`,
  `concat('a', ';')`, `E'a;b'`) with `INVALID_SET_SYNTAX`, and with `INVALID_PROPERTY_VALUE` when the key is
  backquoted. Before, it stored the value as written, quotes included.
  - Spark 3.5.10 (live) parses the whole input as one SET, whose value may hold a `;` only in backquotes
    (`SparkSqlAstBuilder.visitSetConfiguration`).
  - `spark_strict` raises the same errors.
  - Decision D11 (confirmed).
  - No corpus case depends on the old behaviour. The backquoted form (``SET key = `a;b` ``) stores `a;b` in both
    dialects.

## Statements the lenient dialect rejects (D11)

Owner decision D11: the lenient `spark` dialect rejects, with Spark 3.5.10's error class, the statement shapes whose
lenient result would mislead a Spark user. Everything else Spark rejects stays accepted, as "Leniency by design" in the
README says. The evidence and the boundary are in
[plans/spark-parity/lenient_gaps.md](plans/spark-parity/lenient_gaps.md). Each check reuses the one `spark_strict`
has for the same shape, and runs once when the statement is bound.

| shape | Spark class | example | lenient result before |
|---|---|---|---|
| an ORDER BY name two FROM tables give the select list; duplicate aliases | UNRESOLVED_COLUMN.WITH_SUGGESTION | `SELECT t.a, u.a FROM t, t AS u ORDER BY a` | sorted by one of the two |
| `a` / `A` in one relation's column list (caseSensitive=false) | AMBIGUOUS_REFERENCE | `SELECT A FROM VALUES (1, 2) AS t(a, A)` | the first column |
| duplicate (case-insensitive) output columns of CREATE TABLE ... AS / CREATE VIEW ... AS | COLUMN_ALREADY_EXISTS | `CREATE TABLE d USING parquet AS SELECT a, b AS A FROM t` | the second renamed `A_1` |
| LATERAL with NATURAL / USING | INCOMPATIBLE_JOIN_TYPES / UNSUPPORTED_FEATURE.LATERAL_JOIN_USING | `t NATURAL JOIN LATERAL (SELECT ...)` | rows |
| non-constant `ntile` / `nth_value` argument | DATATYPE_MISMATCH.NON_FOLDABLE_INPUT | `ntile(b) OVER (ORDER BY b)` | a bucket per row |
| LIMIT / OFFSET of NULL, BOOLEAN, FLOAT / DOUBLE / DECIMAL, STRING | INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE | `LIMIT 1.5D`, `LIMIT NULL` | 2 rows; every row |
| BOOLEAN where the parameter is numeric | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | `round(2.5, true)`, `lpad('hi', true, '?')`, `+true` | `true` read as 1 |
| BOOLEAN against a number in IN (subquery) | DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH | `1 IN (SELECT true)` | `true` |
| ARRAY / MAP / STRUCT / INTERVAL where text, binary or a number is required | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | `ascii(array(1, 2))`, `startswith(map(...), 'a')`, `char(INTERVAL '65' MONTH)` | the value's text form |
| `concat` of an array with text (or a map / struct) | DATATYPE_MISMATCH.DATA_DIFF_TYPES / UNEXPECTED_INPUT_TYPE | `concat(array(1, 2), 'x')` | `[1, 2]x` |
| anything but a date, timestamp or string where only a date / timestamp is accepted | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | `date_add(true, 1)`, `datediff(1, '2009-07-30')`, `lag(d, 1, 0)` over a DATE | NULL, or the number read as a date |
| values without a common type in `greatest` / `least` / `if` / CASE / `coalesce` | DATATYPE_MISMATCH.DATA_DIFF_TYPES | `greatest('abc', 1)`, `coalesce(true, 1Y)` | compared or returned as strings |
| a condition that is not a boolean: WHERE, JOIN ON | DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN / JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE | `WHERE 1`, `ON 1.5D` | the number cast to BOOLEAN |
| an aggregate's FILTER (also over a window) | _LEGACY_ERROR_TEMP_1025 | `count(*) FILTER (WHERE 7)` | |
| CASE WHEN / IF / NOT, a `filter` lambda, `every` / `some` / `bool_and` / `bool_or`, `assert_true` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | `CASE WHEN 1.5D THEN ...`, `NOT 1`, `filter(a, x -> 1)` | |
| AND / OR with an operand that is not a boolean | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | `WHERE a > 0 AND 1` | |

Still accepted (lenient by design), next to these shapes:
- LIMIT of an integral type other than INT (`LIMIT 1L`);
- mixed types in IN lists, `array()`, `width_bucket` and `overlay`;
- numeric / string argument mixes (`date_add('2011-11-11', 1.5)`);
- a non-boolean flag argument (`sort_array(a, 1)`, `hll_union_agg(s, 1)`);
- a struct or interval default of `lag` / `lead` whose fields or range differ from the input's;
- `concat` of two arrays with different element types;
- every cast, union widening and inline-table type Spark rejects, and DuckDB's functions and syntax.

Cost: the checks look at types the binder has already computed, once per statement, and add no work per row.
- **Interleaved latency A/B.** The build before D11 against the build after, 4 rounds of 2,000 executions of 7 statement shapes (WHERE, JOIN ON, CASE / coalesce / greatest, function arguments, LIMIT, aggregate FILTER). The geometric mean of after/before is 0.955 in the lenient dialect and 1.004 in spark_strict, i.e. run-to-run noise.
- **TPC-H at scale factor 0.1, lenient dialect** (`bench/ab.py`, 15 runs): the geometric mean of after/before is 1.017 over the 22 queries. Q04 and Q17 measured slower on that pass. Their plans are identical, their PREPARE times are equal, and with 41 runs they measured 0.977 and 1.046 ("no change").
- **`CREATE TABLE ... AS SELECT * FROM read_csv(...)`.** No second bind of the query: a lone `*` over one table or table function is not probed for duplicate names.

Side effects of the D11 checks:
- QUALIFY (DuckDB syntax) with a condition that is not a boolean is FILTER_NOT_BOOLEAN in both dialects, like WHERE.
- Under ANSI, a string operand of AND / OR now gets Spark's ANSI cast to BOOLEAN in the lenient dialect too, so
  `'x' AND true` raises CAST_INVALID_INPUT when it runs, as in Spark.
- A JOIN ON condition in a view created in the lenient dialect is stored inside `spark.join_condition(...)`, as
  `spark_strict` stores it, so querying that view needs the extension loaded (already true of argument checks).
