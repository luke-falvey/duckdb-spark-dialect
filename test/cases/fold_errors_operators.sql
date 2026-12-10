-- Spark's ConstantFolding folds the expressions of every operator, rows or no rows, not only a projection's and a
-- filter's: an aggregate's arguments (FILTER and DISTINCT too) and filter, a window's arguments, PARTITION BY and ORDER
-- BY, a join's condition (inner, outer, semi, non-equi), grouping sets. A foldable grouping expression the select list
-- does not read is dropped first (RemoveLiteralFromGroupExpressions), an aggregate or window column nothing reads is
-- pruned first (ColumnPruning), and a conditional's branches are folded as conditional branches (live 3.5.10, both
-- ANSI modes; the CAST forms raise under ANSI only)
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE feo_u (id INT, bi BIGINT, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO feo_u VALUES (1, 10, true), (2, 20, false);

SELECT max(CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT max(map_keys(map(NULL, 1))[0]) FROM feo_u WHERE id < 0;

SELECT id, max(CAST('x' AS INT)) FROM feo_u WHERE id < 0 GROUP BY id;

SELECT id, max(map_keys(map(NULL, 1))[0]) FROM feo_u WHERE id < 0 GROUP BY id;

SELECT count(*) FROM feo_u WHERE id < 0 GROUP BY CAST('x' AS INT);

SELECT count(*) FROM feo_u WHERE id < 0 GROUP BY map_keys(map(NULL, 1))[0];

SELECT id FROM feo_u WHERE id < 0 GROUP BY id HAVING max(id) > CAST('x' AS INT);

SELECT id FROM feo_u WHERE id < 0 GROUP BY id HAVING max(id) > map_keys(map(NULL, 1))[0];

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id AND CAST('x' AS INT) = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON CAST('x' AS INT) = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON map_keys(map(NULL, 1))[0] = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a LEFT JOIN feo_u b ON a.id = b.id AND CAST('x' AS INT) = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a LEFT JOIN feo_u b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1 WHERE a.id < 0;

SELECT sum(CAST('x' AS INT)) OVER () FROM feo_u WHERE id < 0;

SELECT sum(map_keys(map(NULL, 1))[0]) OVER () FROM feo_u WHERE id < 0;

SELECT sum(id) OVER (PARTITION BY CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT sum(id + CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT sum(id + map_keys(map(NULL, 1))[0]) FROM feo_u WHERE id < 0;

SELECT max(CAST('x' AS INT)) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

SELECT max(map_keys(map(NULL, 1))[0]) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

SELECT count(DISTINCT CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT count(DISTINCT map_keys(map(NULL, 1))[0]) FROM feo_u WHERE id < 0;

SELECT c FROM (SELECT count(*) AS c, max(CAST('x' AS INT)) AS m FROM feo_u WHERE id < 0);

SELECT c FROM (SELECT count(*) AS c, max(map_keys(map(NULL, 1))[0]) AS m FROM feo_u WHERE id < 0);

SELECT x FROM feo_u LATERAL VIEW explode(array(CAST('x' AS INT))) t AS x WHERE id < 0;

SELECT x FROM feo_u LATERAL VIEW explode(array(map_keys(map(NULL, 1))[0])) t AS x WHERE id < 0;

SELECT max(CAST('x' AS INT)) FROM feo_u;

SELECT max(map_keys(map(NULL, 1))[0]) FROM feo_u;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id AND CAST('x' AS INT) = 1;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1;

SELECT id FROM feo_u WHERE id < 0 AND EXISTS (SELECT 1 FROM feo_u b WHERE b.id = CAST('x' AS INT));

SELECT id FROM feo_u WHERE id < 0 AND EXISTS (SELECT 1 FROM feo_u b WHERE b.id = map_keys(map(NULL, 1))[0]);

SELECT CAST('x' AS INT) FROM feo_u WHERE id < 0 GROUP BY CAST('x' AS INT);

SELECT map_keys(map(NULL, 1))[0] FROM feo_u WHERE id < 0 GROUP BY map_keys(map(NULL, 1))[0];

SELECT count(*) FROM feo_u WHERE id < 0 GROUP BY id + CAST('x' AS INT);

SELECT count(*) FROM feo_u WHERE id < 0 GROUP BY id + map_keys(map(NULL, 1))[0];

SELECT sum(id) OVER (ORDER BY CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id + CAST('x' AS INT) WHERE a.id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id + map_keys(map(NULL, 1))[0] WHERE a.id < 0;

SELECT a.id FROM feo_u a LEFT SEMI JOIN feo_u b ON a.id = b.id AND CAST('x' AS INT) = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a LEFT SEMI JOIN feo_u b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a FULL JOIN feo_u b ON a.id = b.id AND CAST('x' AS INT) = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a FULL JOIN feo_u b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id < b.id OR CAST('x' AS INT) = 1 WHERE a.id < 0;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id < b.id OR map_keys(map(NULL, 1))[0] = 1 WHERE a.id < 0;

SELECT id FROM feo_u WHERE id < 0 AND id IN (SELECT CAST('x' AS INT) FROM feo_u);

SELECT id FROM feo_u WHERE id < 0 AND id IN (SELECT map_keys(map(NULL, 1))[0] FROM feo_u);

SELECT max(CAST('x' AS INT)) FROM feo_u WHERE false;

SELECT max(map_keys(map(NULL, 1))[0]) FROM feo_u WHERE false;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id AND CAST('x' AS INT) = 1 WHERE false;

SELECT a.id FROM feo_u a JOIN feo_u b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1 WHERE false;

SELECT a.id FROM feo_u a JOIN (SELECT * FROM feo_u WHERE id < 0) b ON a.id = b.id AND CAST('x' AS INT) = 1;

SELECT a.id FROM feo_u a JOIN (SELECT * FROM feo_u WHERE id < 0) b ON a.id = b.id AND map_keys(map(NULL, 1))[0] = 1;

SELECT max(id) FROM feo_u WHERE id < 0 HAVING max(id) > 0 AND CAST('x' AS INT) = 1;

SELECT max(id) FROM feo_u WHERE id < 0 HAVING max(id) > 0 AND map_keys(map(NULL, 1))[0] = 1;

SELECT id, rank() OVER (PARTITION BY id ORDER BY CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT max(CASE WHEN id > 0 THEN CAST('x' AS INT) END) FROM feo_u WHERE id < 0;

SELECT max(CASE WHEN id > 0 THEN map_keys(map(NULL, 1))[0] END) FROM feo_u WHERE id < 0;

SELECT max(coalesce(id, CAST('x' AS INT))) FROM feo_u WHERE id < 0;

SELECT max(coalesce(id, map_keys(map(NULL, 1))[0])) FROM feo_u WHERE id < 0;

SELECT count(*) FROM (SELECT id, max(CAST('x' AS INT)) AS m FROM feo_u WHERE id < 0 GROUP BY id);

SELECT count(*) FROM (SELECT id, max(map_keys(map(NULL, 1))[0]) AS m FROM feo_u WHERE id < 0 GROUP BY id);

SELECT sum(id) OVER (PARTITION BY id) AS s, max(CAST('x' AS INT)) OVER () AS m FROM feo_u WHERE id < 0;

SELECT sum(id) OVER (PARTITION BY id) AS s, max(map_keys(map(NULL, 1))[0]) OVER () AS m FROM feo_u WHERE id < 0;

SELECT s FROM (SELECT sum(id) OVER (PARTITION BY id) AS s, max(CAST('x' AS INT)) OVER () AS m FROM feo_u WHERE id < 0);

SELECT s FROM (SELECT sum(id) OVER (PARTITION BY id) AS s, max(map_keys(map(NULL, 1))[0]) OVER () AS m FROM feo_u WHERE id < 0);

SELECT max(id) FROM feo_u WHERE id < 0 GROUP BY GROUPING SETS ((id), (CAST('x' AS INT)));

SELECT max(map_keys(map(NULL,1))[0] + 0) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

SELECT max(id) FILTER (WHERE map_keys(map(NULL,1))[0] = 1) FROM feo_u WHERE id < 0;

SELECT max(map_keys(map(NULL,1))[0]) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

SELECT max(map_keys(map(NULL,1))[0]) FILTER (WHERE id > 0) FROM feo_u;

SELECT max(size(map_keys(map(NULL,1)))) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

SELECT max(map_keys(map(NULL,1))) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

-- NullPropagation first: a count of arguments that are not nullable is count(1) (not a DISTINCT one; in a window
-- too); count(a, b) counts a and b
SELECT count(CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT count(map(NULL, 1)) FROM feo_u WHERE id < 0;

SELECT count(map_keys(map(NULL, 1))[0]) FROM feo_u WHERE id < 0;

SELECT count(DISTINCT map_keys(map(NULL, 1))[0]) FROM feo_u WHERE id < 0;

SELECT count(map_keys(map(NULL, 1))) FROM feo_u WHERE id < 0;

SELECT count(size(map_keys(map(NULL, 1)))) FROM feo_u WHERE id < 0;

SELECT count(map(NULL, 1)) FILTER (WHERE id > 0) FROM feo_u WHERE id < 0;

SELECT count(CAST('x' AS INT), id) FROM feo_u WHERE id < 0;

SELECT count(1 + CAST('x' AS INT)) FROM feo_u WHERE id < 0;

SELECT count(map(NULL, 1)) OVER () FROM feo_u WHERE id < 0;

-- an IN subquery's value under a conditional (Spark raises while running it), a user's CASE in count (a conditional
-- branch), grouping sets
SELECT CASE WHEN id > 5 THEN CAST('x' AS INT) IN (SELECT id FROM feo_u) END FROM feo_u WHERE id < 0;

SELECT coalesce(id > 0, CAST('x' AS INT) IN (SELECT id FROM feo_u)) FROM feo_u WHERE id < 0;

SELECT id FROM feo_u WHERE id < 0 AND CASE WHEN id > 5 THEN CAST('x' AS INT) IN (SELECT id FROM feo_u) END;

SELECT CAST('x' AS INT) IN (SELECT id FROM feo_u) FROM feo_u WHERE id < 0;

SELECT id FROM feo_u WHERE id < 0 AND CAST('x' AS INT) IN (SELECT id FROM feo_u);

SELECT count(CASE WHEN id > 0 THEN NULL ELSE struct(CAST('x' AS INT)) END) FROM feo_u WHERE id < 0;

SELECT count(CASE WHEN id > 0 THEN NULL ELSE named_struct('a', CAST('x' AS INT)) END) FROM feo_u WHERE id < 0;

SELECT count(*) FROM feo_u WHERE id < 0 GROUP BY GROUPING SETS ((CAST('x' AS INT)), ());

SELECT max(id) FROM feo_u WHERE id < 0 GROUP BY ROLLUP (id, CAST('x' AS INT));

-- count(a, b) over a nullable column keeps its arguments (they fold); over arguments that are not nullable it is
-- count(1)
SELECT count(map(NULL, 1), id) FROM feo_u WHERE id < 0;

SELECT count(id, map_keys(map(NULL, 1))) FROM feo_u WHERE id < 0;

SELECT count(map(NULL, 1), map(NULL, 2)) FROM feo_u WHERE id < 0;

SELECT count(id, map(NULL, 1), bi) FROM feo_u WHERE id < 0;

SELECT count(map(NULL, 1), 1) FROM feo_u WHERE id < 0;

SELECT count(DISTINCT map_keys(map(NULL, 1))[0], id) FROM feo_u WHERE id < 0;

SELECT count(map(NULL, 1), coalesce(id, 0)) FROM feo_u WHERE id < 0;

SELECT count(id, map(NULL, 1), id) FROM feo_u WHERE id < 0;
