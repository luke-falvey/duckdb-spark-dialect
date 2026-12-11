-- @config spark.sql.ansi.enabled=true
-- @strict_error_class
-- ANSI mode in the contexts of coercion_contexts.sql: a string next to a number, a boolean or a datetime is cast with
-- ANSI semantics in JOIN keys, IN (subquery), AND / OR / NOT and HAVING (CAST_INVALID_INPUT when it does not convert),
-- and STRING - TIMESTAMP casts the string to TIMESTAMP

SELECT typeof(k), k FROM VALUES (CAST(1 AS INT)) AS l(k) JOIN VALUES ('2024-01-01') AS r(k) USING (k);

SELECT typeof(k), k FROM VALUES (CAST(1 AS INT)) AS l(k) JOIN VALUES ('1') AS r(k) USING (k);

SELECT l.k, r.k FROM VALUES ('1') AS l(k) JOIN VALUES (DATE'2024-01-01') AS r(k) ON l.k = r.k;

SELECT * FROM VALUES ('01') AS l(k) NATURAL JOIN VALUES (true) AS r(k);

SELECT 'abc' IN (SELECT x FROM VALUES (true) AS t(x));

SELECT 'true' IN (SELECT x FROM VALUES (true) AS t(x)), '2' IN (SELECT x FROM VALUES (2) AS t(x));

SELECT 'abc' IN (SELECT x FROM VALUES (DATE'2024-02-29') AS t(x));

SELECT 'true' AND true, 'false' OR false, NOT 'false';

SELECT 'abc' AND true;

SELECT NOT 'abc';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING 'abc';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING 'true';

SELECT typeof('2024-03-10' - TIMESTAMP'2024-03-10 10:30:00'), '2024-03-10' - TIMESTAMP'2024-03-10 10:30:00';

SELECT '2024-03-10 10:30:00' - TIMESTAMP'2024-03-10 10:30:00';

SELECT 'abc' - TIMESTAMP'2024-03-10 10:30:00';

SELECT y FROM VALUES (1) AS t(y) WHERE 'abc' IN (SELECT x FROM VALUES (1) AS s(x) WHERE x = y);

SELECT y FROM VALUES (1) AS t(y) WHERE '1' IN (SELECT x FROM VALUES (1) AS s(x) WHERE x = y);
