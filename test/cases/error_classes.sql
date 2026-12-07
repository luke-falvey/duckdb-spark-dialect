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
