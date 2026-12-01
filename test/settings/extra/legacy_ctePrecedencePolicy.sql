-- A nested WITH that redefines an outer CTE name: an error (EXCEPTION), the outer definition (LEGACY) or the inner one
-- (CORRECTED); in CTE definitions, FROM subqueries and expression subqueries, later and earlier names

WITH t AS (SELECT 1 AS x) SELECT * FROM (WITH t AS (SELECT 2 AS x) SELECT * FROM t);

WITH t AS (SELECT 1 AS x) SELECT (WITH t AS (SELECT 2 AS x) SELECT max(x) FROM t) AS v;

WITH t AS (SELECT 1 AS x), t2 AS (SELECT * FROM (WITH t AS (SELECT 2 AS x) SELECT * FROM t)) SELECT * FROM t2;

WITH t AS (SELECT 1 AS x), t2 AS (WITH t3 AS (SELECT 3 AS x) SELECT * FROM t3) SELECT * FROM t2;

WITH t2 AS (WITH t AS (SELECT 2 AS x) SELECT * FROM t), t AS (SELECT 1 AS x) SELECT * FROM t2;

WITH t AS (SELECT 1 AS x), t2 AS (WITH t AS (SELECT 2 AS x), u AS (SELECT x + 10 AS x FROM t) SELECT * FROM u) SELECT * FROM t2;

WITH t AS (SELECT 1 AS x) SELECT * FROM t WHERE x IN (WITH t AS (SELECT 2 AS x) SELECT x FROM t);

WITH t AS (SELECT 1 AS x), t2 AS (SELECT (WITH t AS (SELECT 2 AS x) SELECT max(x) FROM t) AS y) SELECT * FROM t2;
