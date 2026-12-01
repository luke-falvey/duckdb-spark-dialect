-- GROUP BY <name>: the FROM clause's column, else a select-list alias (true) or an unresolved column (false); a
-- column that an alias shadows, expressions, nested queries, CTEs and a negative control

SELECT x AS y, count(*) AS n FROM VALUES (1), (1), (2) AS t(x) GROUP BY y ORDER BY y;

SELECT x AS x2, count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY x ORDER BY x2;

SELECT max(y) AS x, count(*) AS n FROM VALUES (1, 10), (1, 20), (2, 30) AS t(x, y) GROUP BY x ORDER BY x;

SELECT x + 1 AS k, count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY k ORDER BY k;

SELECT upper(s) AS u FROM VALUES ('a'), ('A') AS t(s) GROUP BY u;

SELECT k FROM (SELECT x AS k FROM VALUES (1) AS t(x)) GROUP BY k;

SELECT * FROM (SELECT x AS k, count(*) AS n FROM VALUES (1), (1) AS t(x) GROUP BY k);

WITH c AS (SELECT x AS k FROM VALUES (1), (2) AS t(x)) SELECT k AS j, count(*) FROM c GROUP BY j ORDER BY j;

SELECT x AS y, count(*) FROM VALUES (1), (1), (2) AS t(x) GROUP BY ROLLUP(y) ORDER BY y;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_gba AS SELECT x AS k, count(*) AS n FROM VALUES (1), (1), (2) AS t(x) GROUP BY k;

-- @set spark.sql.groupByAliases=false
SELECT * FROM w_gba;
