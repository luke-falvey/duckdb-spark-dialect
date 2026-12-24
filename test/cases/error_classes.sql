-- @strict_error_class
-- Phase 7: spark_strict reports Spark's error class (and so its SQLSTATE).

-- An inline table that Spark rejects is the error, whatever is wrong above it (ResolveInlineTables runs first)
SELECT * FROM VALUES (1), (true) AS t(x);

SELECT * FROM VALUES (1, 'a'), (2, true) AS t(x, y);

SELECT x & 5 FROM VALUES ('a'), (3) AS t(x);

SELECT nosuch FROM VALUES (1), ('a') AS t(x);

WITH c AS (SELECT * FROM VALUES (1), (true) AS t(x)) SELECT * FROM c;

SELECT (SELECT max(x) FROM VALUES (1), (true) AS t(x));

SELECT * FROM VALUES (array(1)), ('a') AS t(x);

SELECT x FROM VALUES (1), (2L) AS t(x);

-- A set operation over an interval column and a column of another type: no common type (WidenSetOperationTypes)
SELECT v FROM (SELECT 1 AS v UNION ALL SELECT INTERVAL '1' DAY AS v);

SELECT v FROM (SELECT INTERVAL '1-2' YEAR TO MONTH AS v UNION SELECT true AS v);

SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2 AS v UNION ALL SELECT INTERVAL '1' DAY AS v);

SELECT v FROM (SELECT 1 AS v EXCEPT SELECT INTERVAL '1' DAY AS v);

-- Syntax errors are PARSE_SYNTAX_ERROR
SELECT 1 2 3;

SELECT 1 +;

SELECT transform(array(1, 2), 1 -> 1);

SELECT '1'::INT;

-- DuckDB's binder errors that carry no class: Spark's class (or none, where Spark has none)
-- @set spark.sql.groupByOrdinal=false
SELECT x, count(*) FROM VALUES (1), (2) t(x) GROUP BY 1;

SELECT encode('a', 'no-such-charset');

SELECT decode(X'61', 'no-such-charset');

SELECT timestamp_seconds(0.1234567);

-- map_from_arrays with arrays of different lengths: _LEGACY_ERROR_TEMP_2128 (checked before the keys)
SELECT map_from_arrays(array('a'), array('2', '4'));

-- a date_part field that is a literal of another type than STRING: _LEGACY_ERROR_TEMP_1100
SELECT date_part(true, TIMESTAMP '2019-08-12 01:00:00');

SELECT date_part(1, DATE '2019-08-12');

-- a format conversion that does not apply to the argument: Java's IllegalFormatConversionException, no error class
SELECT format_string('Hello %d %s', true, 'days');

-- a relation that does not exist: TABLE_OR_VIEW_NOT_FOUND
SELECT * FROM no_such_table_p7;

-- count(t.*) without spark.sql.legacy.allowStarWithSingleTableIdentifierInCount: _LEGACY_ERROR_TEMP_1021
SELECT count(t.*) FROM VALUES (1) AS t(a);

-- a format string java.util.Formatter rejects: its own exception, no error class
SELECT format_string('%s %s', 'a');

-- a named argument with spark.sql.allowNamedFunctionArguments off: NAMED_PARAMETER_SUPPORT_DISABLED
-- @set spark.sql.allowNamedFunctionArguments=false
SELECT mask('AbCD123-@$#', lowerChar => 'q');

-- a CTE that nothing references is analyzed too (Spark's CTESubstitution keeps every definition): its error is the
-- statement's, before the main query's
WITH a AS (SELECT no_such_col FROM VALUES (1) AS t(x)) SELECT 1;

WITH a AS (SELECT * FROM no_such_t_p7) SELECT 1;

SELECT * FROM (WITH a AS (SELECT bad) SELECT 1);

WITH b AS (WITH a AS (SELECT bad) SELECT 1) SELECT * FROM b;

WITH a AS (SELECT bad1), b AS (SELECT 1) SELECT bad2 FROM b;

WITH t AS (SELECT bad6) SELECT * FROM (WITH t AS (SELECT 1) SELECT * FROM t);

WITH a AS (SELECT 1 AS x), b AS (SELECT x FROM a) SELECT 1;

-- DuckDB binder errors that have a Spark class: ordinals out of range or naming an aggregate, aggregates in WHERE,
-- set operations of different widths, ambiguous columns, lambdas to plain functions, windows in HAVING
SELECT g FROM VALUES ('x', 1) AS t(g, a) GROUP BY g, 5;

SELECT count(*) FROM VALUES (1) AS t(x) GROUP BY 1;

SELECT count(*) FROM VALUES (1) AS t(x) WHERE count(*) > 1;

SELECT 1 UNION SELECT 1, 2;

SELECT x FROM VALUES (1) AS a(x), VALUES (2) AS b(x);

SELECT upper(x -> x);

SELECT a, sum(b) FROM VALUES (1, 2) AS t(a, b) GROUP BY a HAVING sum(b) OVER () > 1;

SELECT 1 FROM VALUES (1) AS t(a) WHERE (a, a) IN (SELECT 1);

-- interval overflow in a division and a string cast to a year-month interval: Spark's ArithmeticException and
-- IllegalArgumentException have no error class
SELECT interval 2147483647 month / 0.5;

SELECT CAST('2147483648' AS INTERVAL MONTH);

SELECT position('b');

SELECT x, sum(x) FROM VALUES (1) AS t(x);

SELECT * FROM generate_series(1, 3);

SELECT x.* FROM VALUES (1) AS t(a);

SELECT 1.20E-38BD;

SELECT 'abc' LIKE ANY ();

-- parser classes: interval from-to units, a multi-unit interval past INT months, duplicate CTE names, an empty
-- ROLLUP, a time zone offset past 18 hours
SELECT interval 1 year to month;

SELECT interval '1' year to second;

SELECT INTERVAL '1' DAY TO HOUR 2 MINUTES;

SELECT interval 2147483648 months;

SELECT interval '1' months to days;

SELECT interval '1-2' years to months;

WITH t(x) AS (SELECT 1), t(x) AS (SELECT 2) SELECT * FROM t;

SELECT a, count(b) FROM VALUES (1, 2) AS t(a, b) GROUP BY WITH ROLLUP;

SET TIME ZONE INTERVAL 19 HOUR;

-- parser classes: a type name with parameters Spark does not take, WITH TIME ZONE, the Hive statements Spark's
-- grammar parses only to reject (the keywords as written), TIMESTAMPADD with DISTINCT
SELECT CAST(NULL AS int(5));

SELECT CAST(NULL AS timestamp with time zone);

commit;

Show Roles;

ALTER TABLE t PARTITION (a = 1) COMPACT 'major';

SET ROLE admin;

SELECT timestampadd(DISTINCT day, 1, timestamp'2024-01-01');

-- window frames DuckDB's parser rejects: Spark's analyzer classes for the same frames
SELECT count(v) OVER (ROWS BETWEEN UNBOUNDED FOLLOWING AND 1 FOLLOWING) FROM VALUES (1) t(v);

SELECT count(v) OVER (ORDER BY v RANGE BETWEEN 1 FOLLOWING AND 1 PRECEDING) FROM VALUES (1) t(v);

-- GROUP BY ALL over a select item that references a lateral column alias (not a column of the relation)
SELECT k AS lca, lca + 1 AS col FROM VALUES (1, 1), (2, 1) AS t(a, k) GROUP BY all;

SELECT k AS a, a + 1 AS col FROM VALUES (1, 1), (2, 1) AS t(a, k) GROUP BY all;
