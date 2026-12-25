-- @matrix spark.sql.ansi.enabled=false,true
-- arr.f (GetArrayStructFields) of an array column of an enclosing query: correlated subqueries, LATERAL subqueries

-- @setup
CREATE TABLE b4 (id INT, k INT, f DOUBLE, b BOOLEAN, s STRING, st STRUCT<k: INT, sa: ARRAY<STRUCT<k: INT>>>, sa ARRAY<STRUCT<k: INT, n: STRUCT<z: INT>>>) USING parquet;

-- @setup
INSERT INTO b4 VALUES (1, 1, 1.5D, true, 'a', named_struct('k', 7, 'sa', array(named_struct('k', 8))), array(named_struct('k', 1, 'n', named_struct('z', 2)))), (2, NULL, NULL, NULL, NULL, NULL, NULL), (3, 5, 2.5D, false, 'c', NULL, array(named_struct('k', 3, 'n', NULL), NULL));

-- @setup
CREATE TABLE b5 (id INT, v INT) USING parquet;

-- @setup
INSERT INTO b5 VALUES (1, 10), (3, 30);

-- @setup
CREATE TABLE bt (id INT, k INT, si INT, b BOOLEAN, s STRING, ai ARRAY<INT>, st STRUCT<a: INT>, sa ARRAY<STRUCT<k: INT, n: STRUCT<z: INT>>>) USING parquet;

-- @setup
INSERT INTO bt VALUES (1, 1, 2, true, 'a', array(1, 2), named_struct('a', 2147483647), array(named_struct('k', 1, 'n', named_struct('z', 2)))), (2, NULL, 0, false, NULL, NULL, NULL, NULL), (3, 5, 1, NULL, 'c', array(3), named_struct('a', 1), array());

SELECT id, (SELECT max(size(b4.sa.k)) FROM b5) FROM b4;

SELECT id, (SELECT max(v + size(sa.k)) FROM b5 WHERE b5.id = b4.id) FROM b4;

SELECT id, (SELECT first(sa.n.z) FROM b5) FROM b4;

SELECT id FROM b4 WHERE EXISTS (SELECT 1 FROM b5 WHERE b5.id = sa.k[0]);

SELECT a.id, x FROM b4 a, LATERAL (SELECT a.sa.k AS x);

SELECT a.id, x FROM b4 a, LATERAL (SELECT a.st.sa.k AS x, v FROM b5 WHERE b5.id = a.id);

SELECT a.id, y FROM b4 a, LATERAL (SELECT sa AS q), LATERAL (SELECT q.k AS y);

SELECT id, y FROM b4, LATERAL (SELECT z.k AS y FROM (SELECT sa AS z, v FROM b5) WHERE v = 10);

SELECT id, q.k FROM b4, LATERAL (SELECT sa AS q);

SELECT id, sa.k FROM b4 JOIN LATERAL (SELECT v FROM b5 WHERE b5.id = b4.id) ON true;

WITH c AS (SELECT * FROM b4) SELECT id, (SELECT max(size(c.sa.k)) FROM b5) FROM c;

SELECT id, x.k FROM b4, LATERAL (SELECT sa AS x WHERE id > 1);

SELECT id, (SELECT st.sa.k) AS x FROM b4;

SELECT id, x FROM b4, LATERAL (SELECT sa.k AS x UNION ALL SELECT st.sa.k);

SELECT (SELECT max(v) FROM (SELECT sa.k[0] AS v)) FROM bt;

SELECT id, x FROM bt, LATERAL (SELECT sa.k AS x);

SELECT id, x FROM bt, LATERAL (SELECT q.k AS x FROM (SELECT sa AS q));
