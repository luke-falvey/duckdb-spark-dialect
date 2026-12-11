# Lenient-dialect gaps: statements Spark 3.5.10 rejects that the `spark` dialect accepts

Evidence for decision **D11**: how far the lenient `spark` dialect should follow Spark's analysis-time rejections.

The README's "Leniency by design" says the lenient dialect accepts DuckDB SQL and many statements Spark's analyzer rejects (implicit casts, DuckDB functions and syntax). An earlier parity ruling said the lenient dialect rejects what Spark rejects. The two collide on the cases below.

## Decision (D11, owner)

The lenient dialect rejects, with Spark's error class, only the statement shapes whose lenient result misleads a Spark user (the shortlist below, with the owner's two additions). Everything else stays lenient by design. Rejections that had already landed stay.

The rows are shape rules, defined by the argument's type and the type its parameter requires. They are not lists of functions. Counts are from the full run of the 916af9c merge.

**Rejected (D11):** 1,932 cases.

| # | shape | Spark class | cases | example |
|---|---|---|---:|---|
| 1 | ambiguous name: ORDER BY over two same-named columns or duplicate aliases, `a` / `A` in one relation | UNRESOLVED_COLUMN.WITH_SUGGESTION / AMBIGUOUS_REFERENCE | 10 | `SELECT cn_t.a, u.a FROM cn_t, cn_t AS u ORDER BY a` |
| 2 | duplicate (case-insensitive) columns in CTAS / CREATE VIEW | COLUMN_ALREADY_EXISTS | 8 | `CREATE TABLE d USING parquet AS SELECT a, bc AS A FROM cn_t` |
| 3 | LATERAL with NATURAL / USING | INCOMPATIBLE_JOIN_TYPES / UNSUPPORTED_FEATURE.LATERAL_JOIN_USING | 4 | `... NATURAL LEFT JOIN LATERAL (SELECT a + b AS a)` |
| 4 | non-constant `ntile` / `nth_value` argument | DATATYPE_MISMATCH.NON_FOLDABLE_INPUT | 13 | `nth_value(b, ifnull(2, 2)) OVER (...)` |
| 5 | LIMIT / OFFSET of NULL, BOOLEAN, FLOAT / DOUBLE / DECIMAL, STRING | INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE | 6 | `LIMIT 1.5D`, `LIMIT NULL` |
| 6 | BOOLEAN where the parameter is numeric | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 101 | `round(2.5, true)`, `format_number(true, 4)` |
| 6b | BOOLEAN vs number in IN (subquery) | DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH | 10 | `1 IN (SELECT true)` |
| 7 | ARRAY / MAP / STRUCT / INTERVAL where text, binary or a number is required | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 608 | `ascii(array(1, 2))`, `char(INTERVAL '65' MONTH)` |
| 7b | concat of an array / map with text | DATATYPE_MISMATCH.DATA_DIFF_TYPES | 30 | `concat(array(1, 2), 'x')` |
| 8 | mixed-type greatest / least / if, CASE, coalesce | DATATYPE_MISMATCH.DATA_DIFF_TYPES | 263 | `greatest('abc', 1)`, `coalesce(true, CAST(1 AS TINYINT))` |
| 9 | non-boolean WHERE / JOIN ON / aggregate FILTER, CASE WHEN / NOT / if / lambda condition | FILTER_NOT_BOOLEAN / JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE / _LEGACY_ERROR_TEMP_1025 / UNEXPECTED_INPUT_TYPE | 233 | `WHERE 1`, `ON 1.5D`, `CASE WHEN 1.5D THEN ...` |
| 9b | non-boolean AND / OR operand | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 87 | `WHERE rand() > 0.5 AND 1` |
| 10 | non-date argument (number, boolean, binary, nested, interval) to a DATE / TIMESTAMP-only parameter | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 559 | `date_add(true, 1)`, `datediff(1, '2009-07-30')` |

**As implemented**, from the full run of the D11 change in the default configuration: 1,963 cases are rejected and 6,210 stay lenient. Each case's status is in the `d11` column of [`lenient_gaps.tsv`](lenient_gaps.tsv).
- **Not rejected after all (43 cases).** The first classification put them in the table above, but they are not the approved shapes:
  - 35 `sort_array` / `hll_union_agg` flag arguments: a number or string where a BOOLEAN flag is required. These are not conditions.
  - 5 `lag` / `lead` defaults where a struct or interval of other fields or range is required.
  - 3 `concat` of two arrays of different element types.
- **Rejected beyond the table (74 cases).** The same shapes, which that classification missed:
  - `concat(map(...), 'x')` and `+named_struct(...)`;
  - decimal conditions;
  - `a AND b` of two integers;
  - 7 statements whose VALUES column DuckDB types as an integer or array, where Spark rejects the inline table first.

**Lenient by design:** everything else, 6,210 cases in the full run (6,241 by the table above).
- Mixed types in IN lists (45), `array()` (13), `width_bucket` (7), `overlay` (2).
- LIMIT of an integral non-INT type (4).
- The other UNEXPECTED_INPUT_TYPE pairs, numeric and string mixes such as `date_add('2011-11-11', 1.5)` (640).
- All of Tier 3: casts, union widening, inline tables, DuckDB functions and syntax.
- The other Tier 1 / 2 classes not named above.

## Source

- **Run.** Full run of the 916af9c merge (`run_all_configs.sh`), default configuration including the case files' own config matrices: 8,173 cases are `LENIENT`. That means Spark raises an analysis-time error and the lenient dialect returns a result.
- **Raw list.** [`lenient_gaps.tsv`](lenient_gaps.tsv) has one row per case: file, config, index, Spark error class (or the message, when Spark gives no class) and the statement.
- **Tiers.** Assigned by error class:
  - Tier 1: semantic rejections, where the statement has no meaning in Spark.
  - Tier 2: argument types of built-in functions.
  - Tier 3: casts, column types, DuckDB syntax and functions. This is the leniency the README promises.
  - Other: the remainder.

| tier | cases |
|---|---:|
| 1: semantic | 416 |
| 2: function-argument types | 3,086 |
| 3: casts, types, DuckDB syntax | 4,511 |
| other | 160 |
| **total** | **8,173** |

## spark_strict on the same statements

`spark_strict` raises Spark's error class on 8,076 of the 8,173 cases. That includes `NATURAL JOIN LATERAL` / `JOIN LATERAL ... USING` (raised in the tokenizer since phase 3b) and `AND` / `OR` with non-boolean operands (3b's check applies to `spark_strict` only, so those 73 cases stay in Tier 1 here).

The other 97 are expected failures under other ids:
- `interval-typing` 76 (plan 9.4).
- `spark-defect-to-timestamp-numeric-format` 10.
- `spark-defect-range-runtime-replaceable` 5.
- `error-class-spark-internal-error` 3.
- `error-class-spark-classcast-defect` 2.
- `strict-double-quoted-relation` 1.

## Lenient results a Spark user would be misled by

Each row below is a result the lenient dialect returns for a statement Spark rejects. The answer looks plausible but means something other than what the statement suggests. This is a report only: nothing here is changed while D11 is open.

| area | statement | lenient result | why it misleads |
|---|---|---|---|
| ambiguous name, case-insensitive | `SELECT cn_t.a, u.a FROM cn_t, cn_t AS u ORDER BY a` | sorted by `u.a`, the second `a` | Spark: UNRESOLVED_COLUMN (ambiguous). The lenient dialect silently picks one of the two columns. |
| duplicate output alias | `SELECT a AS y, bc AS y FROM p3c_o ORDER BY y` | sorted by `bc` | the second `y` wins without notice |
| duplicate columns in CTAS / view | `CREATE TABLE cn_dup2 USING parquet AS SELECT a, bc AS A FROM cn_t` | table created, one column renamed | Spark: COLUMN_ALREADY_EXISTS. A later `SELECT A` reads another column than written. |
| LATERAL with NATURAL / USING | `SELECT * FROM t1 NATURAL JOIN LATERAL (SELECT c1 + c2 AS c2)` | rows | Spark forbids the combination; the join columns DuckDB picks are not what either clause implies |
| non-constant window argument | `SELECT b, ntile(b) OVER (ORDER BY b) FROM VALUES (1),(2),(3),(4) t(b)` | buckets 1, 1, 2, 4 | Spark needs a constant bucket count (NON_FOLDABLE_INPUT); a per-row count gives buckets with no meaning |
| non-constant window argument | `nth_value(b, b) OVER (...)` | a per-row offset | Spark: NON_FOLDABLE_INPUT |
| LIMIT type | `LIMIT 1.5D` | 2 rows | Spark: INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE; DuckDB rounds |
| LIMIT type | `LIMIT NULL` | every row | Spark rejects; no limit at all |
| boolean as a number | `SELECT round(2.5, true)` | `2.5` | `true` read as scale 1 |
| boolean as a number | `SELECT lpad('hi', true, '??')` | `h` | `true` read as length 1 |
| boolean as a number | `SELECT log(true, 100)` | `Infinity` | base 1 |
| boolean as a number | `SELECT months_between(true, '1996-10-30')` | `-321.93…` | `true` read as a date near 1970 |
| boolean as a number | `SELECT 1 IN (SELECT x FROM VALUES (true) AS t(x))` | `true` | Spark: IN_SUBQUERY_DATA_TYPE_MISMATCH |
| text rendering of other types | `SELECT format_number(true, 4)` | `t,rue.0000` | the formatter runs over the string `true` |
| text rendering of other types | `SELECT ascii(array(1, 2))`, `SELECT left(array(1, 2), 3)` | `91`, `[1,` | the array's DuckDB text form `[1, 2]` |
| text rendering of other types | `SELECT char(INTERVAL '65' MONTH)` | `A` | an interval read as a code point |
| mixed-type `greatest` / `if` | `SELECT greatest('abc', 1)` | `abc` | compared as strings (`'10' < '9'`); Spark: DATA_DIFF_TYPES |
| mixed-type `greatest` / `if` | `SELECT if(1 < 2, true, 'b')` | the string `true` | Spark: DATA_DIFF_TYPES |
| non-boolean conditions | `... JOIN ... ON 1.5D`, `WHERE CAST(1 AS TINYINT)`, `1.5D AND true` | the number cast to BOOLEAN | Spark: JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE / FILTER_NOT_BOOLEAN / BINARY_OP_DIFF_TYPES |
| silent NULL | `SELECT datediff(true, '2009-07-30')`, `SELECT next_day(CAST(1 AS TINYINT), 'TU')`, `SELECT to_binary('abc', fmtField)` | `NULL` | an analysis error becomes a NULL that looks like missing data |

Not misleading, kept for completeness:
- Nested CTE shadowing (`AMBIGUOUS_ALIAS_IN_NESTED_CTE`): the lenient dialect gives the inner definition, which is Spark's own result under `ctePrecedencePolicy=CORRECTED` (the 4.0 default).
- Map ordering, DISTINCT, hashing and set operations: deterministic results under DuckDB's map order.
- Interval families compared in IN: `false`.

## By error class

### Tier 1: semantic rejections: 416 cases

| Spark error class | cases | files | example |
|---|---:|---:|---|
| `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE` | 98 | 10 | `SELECT m FROM VALUES (map('a', 1)) AS t(m) ORDER BY m` |
| `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES` | 90 | 6 | `SELECT * FROM VALUES (CAST(1 AS INT)) AS l(k) NATURAL JOIN VALUES (true) AS r(k)` |
| `(no class) FILTER expression is not of type boolean. It cannot be used in an aggregate func` | 40 | 3 | `select max_by(1, map(1, 2)) filter (where 7)` |
| `DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN` | 26 | 3 | `SELECT count(*) FROM bo_t WHERE 1` |
| `JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE` | 24 | 2 | `SELECT a.x FROM VALUES (1) AS a(x) JOIN VALUES (1) AS b(y) ON 1.5D` |
| `DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH` | 21 | 4 | `SELECT 'abc' IN (SELECT x FROM VALUES (X'41') AS t(x))` |
| `UNRESOLVED_COLUMN.WITH_SUGGESTION` | 17 | 6 | `SELECT cn_t.a, u.a FROM cn_t, cn_t AS u ORDER BY a` |
| `AMBIGUOUS_ALIAS_IN_NESTED_CTE` | 14 | 2 | `WITH t AS (SELECT 1 AS x), t2 AS (WITH t AS (SELECT 2 AS x) SELECT * FROM t) SELECT * FROM t2` |
| `UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE` | 12 | 3 | `SELECT DISTINCT m FROM VALUES (map('a', 1)) AS t(m)` |
| `DATATYPE_MISMATCH.HASH_MAP_TYPE` | 12 | 2 | `SELECT hash(map(1, 2))` |
| `(no class) Window aggregate function with filter predicate is not supported yet.` | 10 | 4 | `SELECT sum(x) FILTER (WHERE x > 1) OVER () FROM VALUES (1), (2), (3) AS t(x)` |
| `INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE` | 10 | 1 | `SELECT * FROM sql_keywords ( ) LIMIT NULL` |
| `DISTINCT_WINDOW_FUNCTION_UNSUPPORTED` | 9 | 3 | `SELECT sum(DISTINCT x) OVER () FROM VALUES (1), (1), (2) AS t(x)` |
| `COLUMN_ALREADY_EXISTS` | 8 | 2 | `CREATE TABLE cn_dup1 USING parquet AS SELECT cn_t.a, u.A FROM cn_t, cn_t AS u` |
| `WRONG_NUM_ARGS.WITH_SUGGESTION` | 8 | 2 | `SELECT count() FROM VALUES (1) t(x)` |
| `INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE` | 8 | 2 | `select * from int8_tbl limit (case when random() < 0.5 then bigint(null) end)` |
| `AMBIGUOUS_REFERENCE` | 5 | 1 | `SELECT a, A FROM VALUES (1, 2) AS t(a, A)` |
| `INCOMPATIBLE_JOIN_TYPES` | 2 | 2 | `SELECT * FROM eco_t NATURAL LEFT JOIN LATERAL (SELECT a + b AS a)` |
| `UNSUPPORTED_FEATURE.LATERAL_JOIN_USING` | 2 | 2 | `SELECT * FROM eco_t LEFT JOIN LATERAL (SELECT a + b AS a) s USING (a)` |

### Tier 2: function-argument types (FunctionRegistry / checkInputDataTypes): 3,086 cases

| Spark error class | cases | files | example |
|---|---:|---:|---|
| `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` | 2051 | 36 | `SELECT approx_percentile(col, array(0.5, 0.4, NULL), 100) FROM VALUES (0), (1), (2), (10) AS tab(col)` |
| `DATATYPE_MISMATCH.DATA_DIFF_TYPES` | 360 | 11 | `SELECT concat(array(1, 2), 'x')` |
| `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT` | 221 | 9 | `SELECT to_binary('abc', fmtField) FROM fmtTable` |
| `DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES` | 124 | 8 | `SELECT array_position(array(1.0, 2.0), 2)` |
| `DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES` | 95 | 4 | `SELECT array_union(array(CAST(1 AS SMALLINT)), array(CAST(1.5 AS DECIMAL(5,2))))` |
| `DATATYPE_MISMATCH.NON_STRING_TYPE` | 67 | 4 | `SELECT json_tuple('{"a":1}', INTERVAL '1' MINUTE)` |
| `DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES` | 48 | 5 | `select map_contains_key(map(1, 'a', 2, 'b'), '1')` |
| `DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES` | 28 | 3 | `select * from stack(2, 1, '1.1', 'a', 2, 2.2, 'b')` |
| `DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE` | 28 | 2 | `select collect_set(map(1, 'a'))` |
| `DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES` | 19 | 2 | `SELECT sequence(TIMESTAMP_NTZ'2024-01-01 10:00:00', 5)` |
| `DATATYPE_MISMATCH.NULL_TYPE` | 11 | 3 | `SELECT array_contains(NULL, NULL)` |
| `INVALID_SCHEMA.NON_STRING_LITERAL` | 11 | 2 | `SELECT from_csv ( '1, 0.8' , ifnull('a INT, b DOUBLE', 'a INT, b DOUBLE') )` |
| `DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE` | 7 | 2 | `SELECT regexp_replace('healthy, wealthy, and wise', '\\w+thy', 'something', -2)` |
| `(no class) The 'field' parameter of function 'date_part' needs to be a string literal.; lin` | 6 | 2 | `SELECT date_part ( ifnull('YEAR', 'YEAR') , TIMESTAMP '2019-08-12 01:00:00.123456' )` |
| `UNEXPECTED_INPUT_TYPE` | 5 | 2 | `select * from range(1, null)` |
| `(no class) The 'field' parameter of function 'datepart' needs to be a string literal.; line` | 5 | 1 | `SELECT datepart ( ifnull('YEAR', 'YEAR') , TIMESTAMP '2019-08-12 01:00:00.123456' )` |

### Tier 3: casts, column types, DuckDB syntax and functions: 4,511 cases

| Spark error class | cases | files | example |
|---|---:|---:|---|
| `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION` | 3469 | 15 | `SELECT TRY_CAST(1 AS BINARY)` |
| `INCOMPATIBLE_COLUMN_TYPE` | 418 | 4 | `SELECT v FROM (SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('x', 1.5D) AS v)` |
| `INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE` | 230 | 5 | `SELECT * FROM VALUES (1), (true) AS t(x)` |
| `UNSUPPORTED_DATATYPE` | 160 | 3 | `SELECT CAST(1 AS UUID)` |
| `DATATYPE_MISMATCH.CAST_WITH_FUNC_SUGGESTION` | 66 | 1 | `SELECT typeof(TRY_CAST(CAST(1 AS TINYINT) AS DATE)), TRY_CAST(CAST(1 AS TINYINT) AS DATE)…` |
| `PARSE_SYNTAX_ERROR` | 63 | 9 | `SELECT mode() WITHIN GROUP (ORDER BY p) FROM ag_b` |
| `INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST` | 40 | 1 | `INSERT INTO sa19 VALUES (INTERVAL '1 02:03:04.5' DAY TO SECOND)` |
| `UNRESOLVED_ROUTINE` | 16 | 3 | `SELECT strftime(DATE '2024-01-01', '%Y')` |
| `DATATYPE_MISSING_SIZE` | 12 | 2 | `CREATE TABLE c17_t11 (c char) USING parquet` |
| `DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION` | 10 | 2 | `SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING DATE'2024-02-29'` |
| `CAST_OVERFLOW` | 8 | 1 | `INSERT INTO sa19 VALUES (CAST(123456789012345.12345 AS DECIMAL(20,5)))` |
| `UNSUPPORTED_FEATURE.TABLE_OPERATION` | 7 | 3 | `CREATE OR REPLACE TABLE rt_new (a INT) USING parquet` |
| `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` | 7 | 2 | `CREATE TABLE ps_iv (c INTERVAL) USING parquet` |
| `UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING` | 5 | 3 | `SELECT from_json('{"a":"abcd"}', 'a VARCHAR(3)')` |

### Other: 160 cases

| Spark error class | cases | files | example |
|---|---:|---:|---|
| `(no class) An error occurred while calling o34.sql.` | 56 | 6 | `SELECT explode(array(rank() OVER (ORDER BY x))) FROM VALUES (1) t(x)` |
| `TABLE_OR_VIEW_NOT_FOUND` | 8 | 4 | `WITH a AS (SELECT * FROM no_such_t_p7) SELECT 1` |
| `(no class) count(t.*) is not allowed. Please use count(*) or expand the columns manually, e` | 6 | 2 | `SELECT count(t.*) FROM VALUES (1) AS t(a)` |
| `(no class) FILTER expression is non-deterministic, it cannot be used in aggregate functions` | 5 | 2 | `SELECT count(*) FILTER (WHERE rand() > 0.5) FROM eco_t` |
| `GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE` | 4 | 2 | `SELECT m, count(*) FROM VALUES (map('a', 1)) AS t(m) GROUP BY m` |
| `(no class) Cannot mix year-month and day-time fields: interval '-1 month 1 day -1 second'.(` | 4 | 2 | `select -interval '-1 month 1 day -1 second'` |
| `(no class) Cannot mix year-month and day-time fields: interval -1 month 1 day -1 second.(li` | 4 | 2 | `select -interval -1 month 1 day -1 second` |
| `DATATYPE_MISMATCH.UNEXPECTED_NULL` | 4 | 3 | `select schema_of_csv(null)` |
| `INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC` | 4 | 1 | `SELECT employee_name, department, salary, median(salary) OVER (PARTITION BY department ORDER BY salary) FROM b…` |
| `UNRESOLVED_COLUMN.WITHOUT_SUGGESTION` | 3 | 1 | `SELECT * FROM (WITH a AS (SELECT bad) SELECT 1)` |
| `DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE` | 3 | 3 | `SELECT sum(1) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) FROM VALUES (DATE'20…` |
| `(no class) Interval string does not match year-month format of `[+\|-]y-m`, `INTERVAL [+\|-]'` | 3 | 1 | `INSERT INTO sa19 VALUES ('abc')` |
| `(no class) Interval string does not match day-time format of `[+\|-]d h:m:s.n`, `INTERVAL [+` | 3 | 1 | `INSERT INTO sa20 VALUES ('abc')` |
| `(no class) Interval string does not match year-month format of `[+\|-]m`, `INTERVAL [+\|-]'[+` | 3 | 1 | `INSERT INTO sa21 VALUES ('abc')` |
| `(no class) Interval string does not match day-time format of `[+\|-]h`, `INTERVAL [+\|-]'[+\|-` | 3 | 1 | `INSERT INTO sa22 VALUES ('abc')` |
| `DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE` | 2 | 1 | `SELECT count(*) FROM bo_t WHERE a AND b` |
| `UNRESOLVABLE_TABLE_VALUED_FUNCTION` | 2 | 2 | `SELECT * FROM generate_series(1, 3)` |
| `UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY` | 2 | 2 | `SELECT k AS lca, lca + 1 AS col FROM VALUES (1, 1), (2, 1) AS t(a, k) GROUP BY all` |
| `(no class) UPDATE TABLE is not supported temporarily.` | 2 | 2 | `UPDATE ins SET b = 'u' WHERE a = 2` |
| `(no class) MERGE INTO TABLE is not supported temporarily.` | 2 | 2 | `MERGE INTO ins AS x USING t AS y ON x.a = y.a WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *` |
| `NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT` | 2 | 2 | `CREATE TABLE ct2 (a INT)` |
| `UNSUPPORTED_TYPED_LITERAL` | 2 | 2 | `SELECT E'a\nb'` |
| `UNSUPPORTED_EXPR_FOR_OPERATOR` | 2 | 1 | `SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY count(*)` |
| `(no class) Cannot mix year-month and day-time fields: interval 3 month 1 hour.(line 1, pos ` | 2 | 2 | `SELECT CAST(interval 3 month 1 hour AS string)` |
| `(no class) Cannot mix year-month and day-time fields: interval 4 month 2 weeks 3 microsecon` | 2 | 2 | `select interval 4 month 2 weeks 3 microseconds * 1.5` |
| `(no class) Cannot mix year-month and day-time fields: interval 1 year 2 month 3 week 4 day ` | 2 | 2 | `select interval 1 year 2 month 3 week 4 day 5 hour 6 minute 7 seconds 8 millisecond 9 microsecond` |
| `(no class) Cannot mix year-month and day-time fields: interval '30' year '25' month '-100' ` | 2 | 2 | `select interval '30' year '25' month '-100' day '40' hour '80' minute '299.889987299' second` |
| `DATATYPE_MISMATCH.CREATE_MAP_VALUE_DIFF_TYPES` | 2 | 1 | `SELECT map ( 1.0 , true , 3.0 , '4' )` |
| `DATATYPE_MISMATCH.MAP_CONCAT_DIFF_TYPES` | 2 | 1 | `SELECT map_concat ( NULL , map ( 3 , 'c' ) )` |
| `(no class) Cannot specify window frame for lead function.` | 2 | 1 | `select lead(v, 1l) ignore nulls over (order by n) from values (1, 2) as t (n, v)` |
| `(no class) Window specification W is not defined in the WINDOW clause.` | 1 | 1 | `SELECT a, count(*) OVER W FROM eco_t WINDOW w AS (ORDER BY a)` |
| `(no class) Operation not allowed: START TRANSACTION.(line 1, pos 0)` | 1 | 1 | `START TRANSACTION` |
| `(no class) Operation not allowed: COMMIT.(line 1, pos 0)` | 1 | 1 | `COMMIT` |
| `(no class) Empty set in ROLLUP grouping sets is not supported.(line 1, pos 38)` | 1 | 1 | `SELECT a, count(*) FROM ps_t GROUP BY ROLLUP(a, ())` |
| `(no class) Empty set in CUBE grouping sets is not supported.(line 1, pos 38)` | 1 | 1 | `SELECT a, count(*) FROM ps_t GROUP BY CUBE((a), ())` |
| `(no class) count(s.*) is not allowed. Please use count(*) or expand the columns manually, e` | 1 | 1 | `SELECT count(s.*) FROM (SELECT 1 AS a, NULL AS b UNION ALL SELECT 2, 3) s` |
| `(no class) count(u.*) is not allowed. Please use count(*) or expand the columns manually, e` | 1 | 1 | `SELECT count(u.*), count(t.*) FROM VALUES (1, NULL), (2, 3) t(x, y), VALUES (4) u(z)` |
| `(no class) Cannot mix year-month and day-time fields: INTERVAL -1 MONTH 1 DAY.(line 1, pos ` | 1 | 1 | `SELECT CAST(INTERVAL -1 MONTH 1 DAY AS STRING)` |
| `(no class) Cannot mix year-month and day-time fields: INTERVAL 1 YEAR 2 DAYS 3 HOURS.(line ` | 1 | 1 | `SELECT CAST(INTERVAL 1 YEAR 2 DAYS 3 HOURS AS STRING)` |
| `(no class) Cannot mix year-month and day-time fields: INTERVAL 1 YEAR 2 DAYS.(line 1, pos 3` | 1 | 1 | `SELECT CAST(i AS STRING) FROM VALUES (INTERVAL 1 YEAR 2 DAYS) t(i)` |
| `(no class) count(testData.*) is not allowed. Please use count(*) or expand the columns manu` | 1 | 1 | `SELECT count(testData.*) FROM testData` |
| `(no class) Empty set in ROLLUP grouping sets is not supported.(line 1, pos 61)` | 1 | 1 | `SELECT course, year, SUM(earnings) FROM courseSales GROUP BY ROLLUP(course, year, (course, year), ()) ORDER BY…` |
| `(no class) Empty set in CUBE grouping sets is not supported.(line 1, pos 61)` | 1 | 1 | `SELECT course, year, SUM(earnings) FROM courseSales GROUP BY CUBE(course, year, (course, year), ()) ORDER BY c…` |
| `(no class) The second argument in first should be a boolean literal.; line 1 pos 7` | 1 | 1 | `SELECT first(x, coalesce(true, true)) FROM VALUES (1) AS t(x)` |
| `CAST_INVALID_INPUT` | 1 | 1 | `select lag(v, cast('bad' as int)) ignore nulls over (order by n) from values (1, 2) as t (n, v) where false` |
| `INVALID_EXTRACT_BASE_FIELD_TYPE` | 1 | 1 | `SELECT NULL[0]` |
| `(no class) Cannot mix year-month and day-time fields: INTERVAL 1 MONTH 2 HOURS.(line 1, pos` | 1 | 1 | `SELECT INTERVAL 1 MONTH 2 HOURS` |
