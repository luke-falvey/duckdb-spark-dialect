-- A NULL literal IN an empty subquery: NULL (true, legacy) or false; NOT IN, a column operand, a subquery that is not
-- empty, in WHERE, and a negative control

SELECT CAST(NULL AS INT) NOT IN (SELECT x FROM VALUES (1) t(x) WHERE false);

SELECT NULL IN (SELECT x FROM VALUES (1) t(x) WHERE x > 5) AS r;

SELECT CAST(NULL AS INT) IN (SELECT x FROM VALUES (1) t(x));

SELECT y IN (SELECT x FROM VALUES (1) t(x) WHERE false) FROM VALUES (CAST(NULL AS INT)), (2) u(y);

SELECT count(*) FROM VALUES (1), (2) u(y) WHERE CAST(NULL AS INT) NOT IN (SELECT x FROM VALUES (1) t(x) WHERE false);

SELECT 1 IN (SELECT x FROM VALUES (1) t(x) WHERE false), 1 IN (SELECT x FROM VALUES (1) t(x));
