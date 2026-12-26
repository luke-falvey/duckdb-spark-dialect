-- FROM subqueries and set operations whose names and struct columns are read from the query's text and the catalog
-- (QueryShapes): the ones that read a relation before them still raise, the structs still match by position

-- @setup
CREATE TABLE qa USING parquet AS SELECT * FROM VALUES (1, 'x', named_struct('p', 1, 'q', 'one')), (2, 'y', named_struct('p', 2, 'q', 'two')) t(i, s, st);

-- @setup
CREATE TABLE qb USING parquet AS SELECT * FROM VALUES (1, 10, named_struct('u', 7, 'v', 'seven')), (3, 30, named_struct('u', 8, 'v', 'eight')) t(k, n, su);

-- @setup
CREATE TEMPORARY VIEW qv AS SELECT k AS vk, su AS vs FROM qb;

SELECT * FROM (SELECT i, s FROM qa) a JOIN (SELECT k, sum(n) AS t FROM qb GROUP BY k) b ON a.i = b.k;

SELECT * FROM qa a, (SELECT k FROM qb WHERE k = i) b;

SELECT * FROM qa a, (SELECT k FROM qb WHERE k = a.i) b;

SELECT * FROM qa a, (SELECT a.* FROM qb) b;

SELECT * FROM qa a JOIN (SELECT k, i + n AS t FROM qb) b ON a.i = b.k;

SELECT a.i, b.i FROM qa a, (SELECT i FROM qa WHERE i = 1) b ORDER BY 1;

SELECT a.i, b.c FROM qa a, (SELECT count(*) AS c FROM qb WHERE k IN (SELECT i FROM qa)) b ORDER BY 1;

SELECT a.i, b.c FROM qa a, (SELECT count(*) AS c FROM qb WHERE EXISTS (SELECT 1 FROM qa x WHERE x.i = k)) b ORDER BY 1;

SELECT a.i, b.c FROM qa a, (SELECT count(*) AS c FROM qb WHERE EXISTS (SELECT 1 FROM qa x WHERE x.i = a.i)) b ORDER BY 1;

SELECT a.i, b.m FROM qa a, (SELECT k % 2 AS m FROM qb GROUP BY m HAVING m > 0 ORDER BY m LIMIT 1) b ORDER BY 1;

SELECT a.i, b.k FROM qa a, (SELECT k FROM qb ORDER BY i) b;

SELECT a.i, b.r FROM qa a, (SELECT k, row_number() OVER (ORDER BY n DESC) AS r FROM qb) b WHERE a.i = b.k;

SELECT a.i, b.r FROM qa a, (SELECT k, row_number() OVER (ORDER BY s) AS r FROM qb) b;

WITH c AS (SELECT i AS k, s FROM qa) SELECT c.k, d.t FROM c, (SELECT count(s) AS t FROM c) d ORDER BY 1;

WITH c AS (SELECT i AS k, s FROM qa) SELECT c.k, d.t FROM c, (SELECT count(i) AS t FROM c) d ORDER BY 1;

WITH qa AS (SELECT k AS z FROM qb) SELECT z, t FROM qa, (SELECT max(i) AS t FROM qa) d;

WITH c(a, b) AS (SELECT i, s FROM qa) SELECT d.x FROM qb, (SELECT max(b) AS x FROM c) d;

WITH c(a, b) AS (SELECT i, s FROM qa) SELECT d.x FROM qb, (SELECT max(n) AS x FROM c) d;

SELECT d.y FROM qa, (SELECT x + 1 AS y FROM (SELECT k AS x FROM qb) e) d ORDER BY 1;

SELECT d.y FROM qa, (SELECT k + 1 AS y FROM (SELECT k AS x FROM qb) e) d ORDER BY 1;

SELECT st FROM qa UNION ALL SELECT su FROM qb ORDER BY 1;

SELECT i, st FROM (SELECT * FROM qa) UNION SELECT vk, vs FROM qv ORDER BY 1, 2;

WITH c AS (SELECT * FROM qa) SELECT st AS w FROM c UNION ALL SELECT vs FROM qv ORDER BY 1;

SELECT max(st) AS m FROM qa UNION ALL SELECT min(su) FROM qb ORDER BY 1;

SELECT coalesce(st, st) AS m FROM qa UNION ALL SELECT su FROM qb ORDER BY 1;

SELECT (SELECT max(st) FROM qa) AS m UNION ALL SELECT max(su) FROM qb ORDER BY 1;

SELECT CASE WHEN i = 1 THEN st END AS m FROM qa UNION ALL SELECT su FROM qb ORDER BY 1;

SELECT array(st) AS m FROM qa UNION ALL SELECT array(su) FROM qb ORDER BY 1;

SELECT lag(st) OVER (ORDER BY i) AS m FROM qa UNION ALL SELECT su FROM qb ORDER BY 1;

SELECT st FROM qa INTERSECT SELECT su FROM qb;

SELECT i, s FROM qa UNION ALL SELECT k, n FROM qb ORDER BY 1, 2;

SELECT i FROM qa UNION ALL SELECT su FROM qb;

SELECT sum(i) AS t, 'q' AS c FROM qa UNION ALL SELECT count(*), 'r' FROM qb ORDER BY 2;
