-- Analysis errors Spark 3.5 raises (and their accepted neighbours): subquery correlation rules, grouping analytics,
-- inline tables, column alias lists, window functions, pivots, function arguments, LATERAL and relation names. The
-- lenient dialect raises them too (structural rules) unless a case notes otherwise.

-- @setup
CREATE TABLE ar_t1 (a INT, b INT) USING parquet;

-- @setup
INSERT INTO ar_t1 VALUES (1, 10), (2, 20), (3, 30);

-- @setup
CREATE TABLE ar_t2 (a INT, c INT) USING parquet;

-- @setup
INSERT INTO ar_t2 VALUES (1, 100), (2, 200), (4, 400);

-- @setup
CREATE TABLE ar_t3 (a INT, d INT) USING parquet;

-- @setup
INSERT INTO ar_t3 VALUES (1, 7), (5, 8);

-- correlated IN / EXISTS: a set operation below the correlation is not allowed, one above it is
SELECT * FROM ar_t1 WHERE a IN (SELECT a FROM ar_t2 WHERE ar_t2.c = ar_t1.b * 10 UNION ALL SELECT a FROM ar_t3);

SELECT * FROM ar_t1 WHERE EXISTS (SELECT a FROM ar_t2 WHERE ar_t2.a = ar_t1.a INTERSECT SELECT a FROM ar_t3);

SELECT * FROM ar_t1 WHERE a IN (SELECT a FROM ar_t2 UNION ALL SELECT a FROM ar_t3) ORDER BY a;

SELECT * FROM ar_t1 WHERE EXISTS (SELECT 1 FROM ar_t2 WHERE ar_t2.a = ar_t1.a) ORDER BY a;

-- a scalar subquery and a LATERAL subquery may correlate through a set operation
SELECT a, (SELECT sum(c) FROM (SELECT a, c FROM ar_t2 UNION ALL SELECT a, d FROM ar_t3) u WHERE u.a = ar_t1.a) FROM ar_t1 ORDER BY a;

SELECT * FROM ar_t1 JOIN LATERAL (SELECT c FROM ar_t2 WHERE ar_t2.a = ar_t1.a UNION ALL SELECT d FROM ar_t3 WHERE ar_t3.a = ar_t1.a) s ORDER BY a, c;

-- an outer reference below a window, in GROUP BY, or in the select list of an IN subquery
SELECT * FROM ar_t1 JOIN LATERAL (SELECT sum(c) OVER (ORDER BY a) FROM ar_t2 WHERE ar_t2.a >= ar_t1.a);

SELECT * FROM ar_t1 JOIN LATERAL (SELECT ar_t2.a - ar_t1.a FROM ar_t2 GROUP BY ar_t2.a - ar_t1.a);

SELECT * FROM ar_t1 WHERE a IN (SELECT ar_t1.b FROM ar_t2);

-- an uncorrelated IN inside a correlated subquery, a generator, and a derived table inside a subquery may correlate
SELECT * FROM ar_t1 WHERE EXISTS (SELECT 1 FROM ar_t2 WHERE ar_t2.a = ar_t1.a AND ar_t1.b IN (SELECT d * 2 + 6 FROM ar_t3)) ORDER BY a;

SELECT * FROM ar_t1 WHERE EXISTS (SELECT explode(array(c)) FROM ar_t2 WHERE ar_t2.a = ar_t1.a) ORDER BY a;

SELECT a, (SELECT max(z) FROM ar_t2, (SELECT ar_t1.b AS z) s) AS m FROM ar_t1 ORDER BY a;

SELECT * FROM ar_t1, LATERAL (SELECT assert_true(ar_t1.a > 0) AS ok) ORDER BY a;

-- an aggregate of outer and local columns; an outer reference two levels out
SELECT a FROM ar_t1 GROUP BY a HAVING EXISTS (SELECT 1 FROM ar_t2 GROUP BY c HAVING c < max(ar_t1.a + ar_t2.c));

SELECT * FROM ar_t1, LATERAL (SELECT * FROM ar_t2, LATERAL (SELECT ar_t1.a + ar_t2.a));

SELECT * FROM ar_t1, LATERAL (SELECT ar_t1.a, (SELECT sum(c) FROM ar_t2 WHERE ar_t2.a = ar_t1.a));

-- non-deterministic LATERAL subqueries and conditions; one outer row is allowed
SELECT * FROM ar_t1, LATERAL (SELECT a + rand(0) AS r);

SELECT * FROM ar_t1, LATERAL (SELECT rand(0) FROM ar_t2);

SELECT * FROM ar_t1 JOIN LATERAL (SELECT * FROM ar_t2) s ON ar_t1.a + rand(0) = s.a;

SELECT x FROM VALUES (0) t(x) JOIN LATERAL (SELECT x + rand(0) * 0 AS y);

-- a FROM subquery without LATERAL cannot read the relations before it
SELECT g FROM ar_t1 x, (SELECT x.a AS g) s;

SELECT g FROM ar_t1 x CROSS JOIN (SELECT a AS g FROM ar_t2) s ORDER BY g;

SELECT g FROM ar_t1 x, LATERAL (SELECT x.a AS g) s ORDER BY g;

-- grouping() and grouping__id
SELECT a, grouping(a) FROM ar_t1 GROUP BY a;

SELECT a FROM ar_t1 GROUP BY a ORDER BY grouping_id(a);

SELECT a, b, grouping(a), grouping__id FROM ar_t1 GROUP BY CUBE(a, b) HAVING grouping__id = 1 ORDER BY a, b;

SELECT a, grouping__id FROM ar_t1 GROUP BY GROUPING SETS ((a), ()) ORDER BY grouping__id, a;

SELECT a, b, sum(b) FROM ar_t1 GROUP BY a, b GROUPING SETS ((a)) ORDER BY a;

SELECT a, b, count(1), grouping__id FROM ar_t1 GROUP BY a, b GROUPING SETS ((b), ()) ORDER BY grouping__id, b;

SELECT a, b, sum(b), grouping__id FROM ar_t1 GROUP BY a, b GROUPING SETS ((a)) HAVING sum(b) > 10 ORDER BY a;

SELECT * FROM ar_t1 GROUP BY a, b, 1;

SELECT grouping(a) FROM ar_t1;

SELECT a, count(*) FROM ar_t1 GROUP BY 1 ORDER BY 1;

-- ORDER BY over a set operation sees the first input's names
SELECT a FROM ar_t1 EXCEPT SELECT c FROM ar_t2 ORDER BY c;

SELECT a AS x FROM ar_t1 UNION SELECT c FROM ar_t2 ORDER BY x;

-- inline tables
SELECT * FROM VALUES ('one', rand(5)), ('two', 3.0D) AS data(a, b);

SELECT (SELECT v FROM VALUES (a) t(v)) FROM ar_t1;

SELECT * FROM VALUES (1 + 1), (2) AS data(a);

-- column alias lists
SELECT * FROM ar_t1 AS t(x);

SELECT * FROM ar_t1 AS t(x, y, z);

SELECT * FROM (SELECT 1, 2) AS t(x);

SELECT * FROM posexplode(array(1, 2)) AS t(x);

SELECT * FROM json_tuple('{"a": 1, "b": 2}', 'a', 'b') AS t(x);

SELECT * FROM range(2) AS t(x, y);

SELECT x, y FROM ar_t1 AS t(x, y) ORDER BY x;

-- window functions
SELECT a, row_number() OVER (PARTITION BY b) FROM ar_t1;

SELECT a, ntile(2) OVER (PARTITION BY b) FROM ar_t1;

SELECT a, rank() OVER (ORDER BY a) FROM ar_t1 ORDER BY a;

SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND 2147483648 FOLLOWING) FROM ar_t1;

SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM ar_t1 ORDER BY a;

SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN CAST(1 AS SMALLINT) PRECEDING AND CURRENT ROW) FROM ar_t1;

SELECT a, row_number() OVER w FROM ar_t1 WINDOW w AS (PARTITION BY b);

SELECT a, row_number() OVER w FROM ar_t1 WINDOW w AS (ORDER BY a) ORDER BY a;

-- function arguments
SELECT * FROM range(0, 5, 0);

SELECT rand('1');

SELECT mask('abcd-EFGH-8765-4321', 'A', 'abc');

SELECT mask('abcd-EFGH-8765-4321', 'Q', 'q', 'd', 'o');

SELECT date_add('2011-11-11', s) FROM (SELECT '1' AS s);

SELECT date_add('2011-11-11', '1');

SELECT from_json('{"a":1}', 'a INT', named_struct('mode', 'PERMISSIVE'));

SELECT to_json(named_struct('a', 1), map('mode', 1));

SELECT to_json(named_struct('a', 1), map('mode', NULL));

SELECT to_json(named_struct('a', 1), map('mode', 1, 'k', 'v'));

SELECT rand(1.5D);

SELECT from_json('{"a":1}', 'a INT', map('mode', 'PERMISSIVE'));

SELECT map_zip_with(map(CAST(1 AS DECIMAL(36, 0)), 'a'), map(CAST(1 AS DECIMAL(36, 35)), 'b'), (k, v1, v2) -> v1);

SELECT map_zip_with(map(1, 'a'), map(CAST(1 AS BIGINT), 'b'), (k, v1, v2) -> concat(v1, v2));

-- PIVOT
SELECT * FROM (SELECT a, b, b AS v FROM ar_t1) PIVOT (sum(v) FOR (a, b) IN (1, 2));

SELECT * FROM (SELECT map('k', a) AS m, b FROM ar_t1) PIVOT (sum(b) FOR m IN (map('k', 1)));

SELECT * FROM (SELECT a, b FROM ar_t1) PIVOT (sum(b) FOR a IN (1 AS one, 2 AS two));

-- SELECT * over USING / NATURAL joins lists the keys first; a view keeps the columns it was created with
SELECT * FROM ar_t2 JOIN ar_t3 USING (a) ORDER BY a;

SELECT * FROM ar_t2 NATURAL FULL JOIN ar_t3 ORDER BY a;

SELECT * FROM ar_t1 JOIN ar_t2 USING (a) JOIN ar_t3 USING (a) ORDER BY a;

-- @setup
CREATE TABLE ar_v_base (x INT, k INT) USING parquet;

-- @setup
CREATE TABLE ar_v_other (k INT, y INT) USING parquet;

-- @setup
CREATE VIEW ar_v AS SELECT * FROM ar_v_base NATURAL JOIN ar_v_other;

DESC TABLE ar_v;

-- @setup
ALTER TABLE ar_v_base ADD COLUMNS (z INT);

DESC TABLE ar_v;

SELECT * FROM ar_v;

-- a relation's name is no column
SELECT ar_t1 FROM ar_t1;

SELECT default.ar_t1 FROM ar_t1;

SELECT ar_t1.a FROM ar_t1 ORDER BY a;

-- IDENTIFIER() only where Spark's grammar takes a name
SELECT IDENTIFIER('c 1') FROM VALUES (1) AS t(`c 1`);

SELECT IDENTIFIER('`c 1`') FROM VALUES (1) AS t(`c 1`);

SELECT named_struct('a', 1).IDENTIFIER('a');

SELECT row_number() OVER IDENTIFIER('w') FROM VALUES (1) AS t(c1) WINDOW w AS (ORDER BY c1);

SELECT t1.c1 FROM VALUES (1) AS t1(c1) JOIN VALUES (1) AS t2(c1) USING (IDENTIFIER('c1'));

-- REPAIR TABLE needs a partitioned table
REPAIR TABLE ar_t1;

MSCK REPAIR TABLE ar_v;

REPAIR TABLE default.ar_t1;

MSCK REPAIR TABLE spark_catalog.default.ar_t1 SYNC PARTITIONS;

MSCK REPAIR TABLE ar_t1 ADD;

-- @setup
CREATE GLOBAL TEMPORARY VIEW ar_gv AS SELECT 1 AS a;

SHOW COLUMNS FROM global_temp.ar_gv;

SELECT ar_gv.a FROM global_temp.ar_gv TABLESAMPLE (100 PERCENT);

FROM global_temp.ar_gv SELECT ar_gv.a;

-- group-by ordinals inside GROUPING SETS
SELECT a, b, count(*) FROM ar_t1 GROUP BY 1, 2 GROUPING SETS ((1)) ORDER BY 1;

SELECT a, b, count(*), grouping__id FROM ar_t1 GROUP BY 1, 2 GROUPING SETS ((2), ()) ORDER BY 4, 2;

SELECT a, grouping(a) FROM ar_t1 GROUP BY ROLLUP(a) UNION ALL SELECT a, 0 FROM ar_t1 ORDER BY 1, 2;

SELECT IDENTIFIER('`a.b`') FROM VALUES (1) AS t(`a.b`);

INSERT INTO ar_t2 SELECT a, IDENTIFIER('b') FROM ar_t1 WHERE a > 100;

-- the same unaliased table twice
SELECT count(*) FROM ar_t1 CROSS JOIN ar_t1;

-- a LATERAL subquery inside another subquery sees the relations before it only, not the queries further out
SELECT * FROM ar_t1, LATERAL (SELECT * FROM (SELECT a), LATERAL (SELECT b));

SELECT * FROM ar_t1, LATERAL (SELECT * FROM ar_t2, LATERAL (SELECT ar_t1.*, ar_t2.*));

SELECT * FROM ar_t1, LATERAL (SELECT * FROM ar_t2, LATERAL (SELECT ar_t1.a AS x));

SELECT * FROM ar_t1 WHERE EXISTS (SELECT * FROM ar_t2, LATERAL (SELECT ar_t1.a AS y));

SELECT * FROM ar_t1, LATERAL (SELECT * FROM (SELECT a AS k), LATERAL (SELECT k + 1 AS k1)) ORDER BY a;

SELECT * FROM ar_t1, LATERAL (SELECT * FROM (SELECT a) AS s(q), LATERAL (SELECT s.q AS q1)) ORDER BY a;

SELECT * FROM ar_t1, LATERAL (SELECT * FROM ar_t2, LATERAL (SELECT ar_t2.c + 1 AS x)) ORDER BY 1, 2, 3, 4;

SELECT a, (SELECT max(x) FROM ar_t2, LATERAL (SELECT ar_t2.c AS x)) FROM ar_t1 ORDER BY a;

-- IDENTIFIER('t').f and (t).f: the field f of a column t, not the column f of a relation t
SELECT IDENTIFIER('t').c1 FROM VALUES (1) AS T(c1);

SELECT (ar_t1).a FROM ar_t1;

SELECT IDENTIFIER('s').x, (s).x FROM VALUES (named_struct('x', 1)) AS T(s);

SELECT IDENTIFIER('T.s').x FROM VALUES (named_struct('x', 1)) AS T(s);

-- @setup
CREATE TABLE ar_m (x INT, m MAP<STRING, INT>, s STRUCT<x: INT>) USING parquet;

-- @setup
INSERT INTO ar_m SELECT 1, map('k', 1), named_struct('x', 2);

SELECT x, a, col FROM ar_m, LATERAL (SELECT * FROM ar_t1, LATERAL explode(array(ar_t1.a))) ORDER BY a;

SELECT * FROM ar_m, LATERAL (SELECT * FROM ar_t1, LATERAL range(ar_m.x));

SELECT IDENTIFIER('m').k AS k, IDENTIFIER('s').x FROM ar_m;

SELECT s.x FROM ar_m GROUP BY IDENTIFIER('s').x;

SELECT IDENTIFIER('s').x FROM ar_m GROUP BY s.x;

-- approx_percentile: a NULL element of a DOUBLE percentage array is 0.0; a DECIMAL array is no ARRAY<DOUBLE>
SELECT approx_percentile(col, array(0.5D, NULL), 100) FROM VALUES (0), (1) AS tab(col);

SELECT approx_percentile(col, array(0.5, 0.4, NULL), 100) FROM VALUES (0), (1), (2), (10) AS tab(col);
