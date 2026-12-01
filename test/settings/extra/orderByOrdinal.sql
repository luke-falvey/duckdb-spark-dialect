-- ORDER BY <integer literal>: a position in the select list (true) or a sort by a constant, which Spark removes
-- (false); several keys, DESC, LIMIT, out of range, nested queries, a captured view and a negative control

SELECT x, y FROM VALUES (2, 'a'), (1, 'b'), (3, 'c') AS t(x, y) ORDER BY 1;

SELECT x, y FROM VALUES (2, 'a'), (1, 'b'), (3, 'c') AS t(x, y) ORDER BY 2 DESC;

SELECT x, y FROM VALUES (2, 'c'), (1, 'a'), (3, 'b') AS t(x, y) ORDER BY 1, y;

SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY x;

SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY 1 LIMIT 2;

SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY 1 + 0;

SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY 5;

SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY 1 NULLS LAST, x DESC;

SELECT * FROM (SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY 1 LIMIT 2) ORDER BY x;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_obo AS SELECT x FROM VALUES (2), (1), (3) AS t(x) ORDER BY 1 LIMIT 1;

-- @set spark.sql.orderByOrdinal=false
SELECT * FROM w_obo;
