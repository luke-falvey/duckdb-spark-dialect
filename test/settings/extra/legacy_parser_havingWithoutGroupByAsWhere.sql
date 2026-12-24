-- HAVING without GROUP BY: a global aggregate (false) or a filter over the projection (true); aliases, columns not
-- selected, non-boolean conditions, aggregates, windows, DISTINCT, subqueries, FROM-first, and controls

SELECT 1 AS a FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x > 0;

SELECT 1 AS a FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING true;

SELECT 1 AS a FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING false;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x > 1 ORDER BY x;

SELECT x AS a FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING a > 1 ORDER BY a;

SELECT x + 1 AS a FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING a > 2 ORDER BY a;

SELECT x + 10 AS x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x > 12 ORDER BY x;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING z > 10 ORDER BY x;

SELECT x, z FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x > 1 AND z < 30;

SELECT * FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x = 2;

SELECT count(*) AS c FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING count(*) > 0;

SELECT count(*) AS c FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING c > 0;

SELECT max(x) AS m FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING m > 1;

SELECT sum(z) AS s FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING sum(z) > 100;

SELECT count(*) FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING max(x) > 5;

SELECT 1 AS a FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING sum(z) > 0;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING max(x) > 1;

SELECT sum(z) AS s FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) WHERE x > 1 HAVING s > 0;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) WHERE x > 1 HAVING x < 3;

SELECT 1 HAVING true;

SELECT 1 AS a HAVING a > 0;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING 1 ORDER BY x;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING 'true' ORDER BY x;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x - 1 ORDER BY x;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING NULL;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING 'abc';

-- @set spark.sql.ansi.enabled=true
SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING 'abc';

-- @set spark.sql.ansi.enabled=true
SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING 2 ORDER BY x;

SELECT x, row_number() OVER (ORDER BY x) AS rn FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING rn > 1 ORDER BY x;

SELECT x, row_number() OVER (ORDER BY x) AS rn FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x > 1 ORDER BY x;

SELECT DISTINCT x FROM VALUES (1, 10), (2, 20), (2, 20), (3, 30) AS t(x, z) HAVING x > 1 ORDER BY x;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x IN (SELECT 2);

FROM VALUES (1, 10), (2, 20) AS t(x, z) SELECT x HAVING x > 1;

SELECT * FROM (SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) HAVING x > 1) s ORDER BY x;

SELECT x FROM VALUES (1, 10), (2, 20), (3, 30) AS t(x, z) GROUP BY x HAVING x > 1 ORDER BY x;

-- a view keeps the value of its creation (the setting is read when the statement is parsed)
-- @setup
CREATE OR REPLACE TEMPORARY VIEW having_v AS SELECT 1 AS a FROM VALUES (1), (2), (3) AS t(x) HAVING true;

-- @set spark.sql.legacy.parser.havingWithoutGroupByAsWhere=false
SELECT count(*) FROM having_v;

-- @set spark.sql.legacy.parser.havingWithoutGroupByAsWhere=true
SELECT count(*) FROM having_v;
