-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- UNION / EXCEPT (MINUS) / INTERSECT whose inputs have no common column type: Spark's WidenSetOperationTypes leaves
-- the column alone and CheckAnalysis raises INCOMPATIBLE_COLUMN_TYPE, in both ANSI modes. DuckDB's set binder picks a
-- type it has no cast to (INT with TIMESTAMP, BOOLEAN with DATE, a number with BINARY), so the lenient dialect raises
-- Spark's error too instead of "Unimplemented type for cast" (differential probe, seed 9143)

SELECT 1 MINUS SELECT timestamp_millis(1);

SELECT 1 EXCEPT SELECT timestamp_millis(1);

SELECT 1 MINUS ALL SELECT timestamp_millis(1);

SELECT 1 INTERSECT SELECT timestamp_millis(1);

SELECT 1 INTERSECT ALL SELECT DATE'2020-01-01';

SELECT 1 UNION SELECT DATE'2020-01-01';

SELECT 1 UNION ALL SELECT TIMESTAMP'2020-01-01 00:00:00';

SELECT 1.5 EXCEPT SELECT timestamp_millis(1);

SELECT CAST(1 AS BIGINT) UNION ALL SELECT X'01';

SELECT true UNION ALL SELECT DATE'2020-01-01';

SELECT DATE'2020-01-01' EXCEPT SELECT X'01';

-- a NULL-typed constant of the other type still has no common type with the first input's
SELECT 1 UNION SELECT CAST(NULL AS TIMESTAMP);

-- the column of a table
SELECT x FROM VALUES (1), (2) AS v(x) MINUS SELECT timestamp_millis(y) FROM VALUES (1L) AS w(y);

SELECT k, b FROM VALUES (1, true) AS v(k, b) UNION ALL SELECT k, d FROM VALUES (2, DATE'2020-01-01') AS w(k, d);

-- nested: an array, a map value, a struct field
SELECT array(1) UNION SELECT array(timestamp_millis(1));

SELECT map('a', 1) UNION ALL SELECT map('a', DATE'2020-01-01');

SELECT named_struct('a', 1) UNION ALL SELECT named_struct('a', DATE'2020-01-01');

-- three inputs: the first two widen, the third has no common type with them
SELECT 1 UNION SELECT 2L UNION SELECT DATE'2020-01-01';

-- a NULL input and the types that do widen stay valid
SELECT typeof(v) FROM (SELECT NULL AS v UNION ALL SELECT timestamp_millis(1)) LIMIT 1;

SELECT typeof(v), v FROM (SELECT DATE'2020-01-01' AS v UNION SELECT TIMESTAMP'2020-01-01 00:00:00');

SELECT typeof(v) FROM (SELECT 1 AS v UNION ALL SELECT 2.5D) LIMIT 1;
