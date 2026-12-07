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
