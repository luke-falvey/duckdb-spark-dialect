-- GROUP BY <integer literal>: a position in the select list (true) or a constant (false); ROLLUP / CUBE, out of
-- range, nested queries, a captured view and a negative control

SELECT x, count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY x ORDER BY x;

SELECT count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY 1;

SELECT 1, count(*) FROM VALUES (1), (2) AS t(x) GROUP BY 1;

SELECT x + 1 AS y, count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY 1 ORDER BY y;

SELECT x, count(*) FROM VALUES (1), (2) AS t(x) GROUP BY 3;

SELECT max(x) FROM VALUES (1), (2) AS t(x) GROUP BY 5;

SELECT 'a' AS c, count(*) FROM VALUES (1), (2) AS t(x) GROUP BY 1;

SELECT x, sum(y) FROM VALUES (1, 2), (1, 3), (2, 4) AS t(x, y) GROUP BY ROLLUP(1) ORDER BY x;

SELECT * FROM (SELECT x, count(*) AS n FROM VALUES (1), (1), (2) AS t(x) GROUP BY 1) ORDER BY x;

SELECT max(n) FROM (SELECT count(*) AS n FROM VALUES (1), (1), (2) AS t(x) GROUP BY x, 1);

SELECT x, count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY 1 + 0, x ORDER BY x;

SELECT max(x) FROM VALUES (1), (2) AS t(x) WHERE x > 5 GROUP BY 2;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_gbo AS SELECT max(x) AS m FROM VALUES (1), (2), (3) AS t(x) GROUP BY 5;

-- @set spark.sql.groupByOrdinal=true
SELECT * FROM w_gbo;
