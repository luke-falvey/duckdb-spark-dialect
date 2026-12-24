-- A filter over EXCEPT, over a projection of a join, and over a CTE that is a set operation, DISTINCT or a join:
-- PushDownPredicates moves it into the side its columns come from, where a NULL literal column folds it
-- (NullPropagation) before ConstantFolding raises. EXCEPT is an anti join unless ReplaceExceptWithFilter applies: the
-- right side is a Filter (or a Project over one) and both sides are the same projection of the same table once
-- no-op projections are gone (RemoveNoopOperators; two references to a CTE are no same table); then the filter above
-- stays and raises under ANSI. Live 3.5.10, parquet tables.

-- @setup
CREATE TABLE efp_a (id INT, i INT, n INT, k STRING) USING parquet;

-- @setup
INSERT INTO efp_a VALUES (1, 1, NULL, 'a'), (2, 2, 5, 'b');

-- @setup
CREATE TABLE efp_n (id INT, s STRING) USING parquet;

-- @setup
INSERT INTO efp_n VALUES (1, 'a'), (7, NULL), (8, 'b');

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_n) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_n WHERE id > 7) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_n) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_n WHERE id > 100) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_n) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_n WHERE id > 7) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_a WHERE id > 5) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_a WHERE id > 5) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_a WHERE id > 1) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_a WHERE id > 1) d WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM efp_n EXCEPT SELECT id, CAST(NULL AS INT) z FROM efp_n WHERE id > 7) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM efp_n EXCEPT SELECT id, CAST(NULL AS INT) z FROM efp_n WHERE id > 100) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM efp_a EXCEPT SELECT id, CAST(NULL AS INT) z FROM efp_a WHERE id > 1) c WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) + 1 FROM efp_a WHERE id > 5) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) + 1 FROM efp_a WHERE id > 5) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT c.id, c.z FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT c.id, c.z FROM c JOIN efp_a a ON a.id = c.id EXCEPT SELECT id, i FROM efp_a) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a), d AS (SELECT c.id, c.z FROM c JOIN efp_a a ON a.id = c.id) SELECT id FROM d WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) , d AS (SELECT id, z FROM c EXCEPT SELECT id, i FROM efp_a) SELECT id FROM d WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) , d AS (SELECT id, z FROM c UNION SELECT id, CAST(NULL AS INT) FROM efp_a) SELECT id FROM d WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) , d AS (SELECT id, z FROM c INTERSECT SELECT id, i FROM efp_a) SELECT id FROM d WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) , d AS (SELECT DISTINCT id, z FROM c) SELECT id FROM d WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) , d AS (SELECT id, z FROM c EXCEPT SELECT id, i FROM efp_a) SELECT id FROM d WHERE 'a' = z OR id > 6 UNION ALL SELECT id FROM d ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, i FROM efp_a) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_a WHERE id > 5) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM efp_a) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT a.id, a.i FROM efp_a a JOIN efp_a b ON a.id = b.id) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, i FROM efp_a WHERE id > 5) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, z FROM c WHERE id > 5) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, i FROM efp_a EXCEPT SELECT id, n FROM efp_a) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT id FROM (SELECT id, z FROM c EXCEPT ALL SELECT id, i FROM efp_a) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z, CAST(NULL AS STRING) w FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6);

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, c.z, a.i FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = z OR i > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, c.z, a.i FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, c.z + a.i AS q FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = q OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, c.z + a.i AS q FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = q;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, coalesce(c.z, a.i) AS q FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = q OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, max(c.z) m FROM c JOIN efp_a a ON a.id = c.id GROUP BY c.id) WHERE 'a' = m OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT a.id, c.z FROM efp_a a LEFT JOIN c ON a.id = c.id) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, c.z FROM c LEFT JOIN efp_a a ON a.id = c.id) WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT p.id FROM (SELECT c.id, c.z FROM c JOIN efp_a a ON a.id = c.id) p JOIN nar n ON n.id = p.id WHERE 'a' = p.z OR n.s = 'x';

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT p.id FROM (SELECT c.id, c.z FROM c JOIN efp_a a ON a.id = c.id) p JOIN nar n ON n.id = p.id WHERE 'a' = p.z OR p.id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id, c.z, a.i FROM c JOIN efp_a a ON a.id = c.id) WHERE ('a' = z OR id > 6) AND i > 0;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT id FROM (SELECT c.id AS id, a.id AS aid, c.z FROM c JOIN efp_a a ON a.id = c.id) WHERE 'a' = z OR aid > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6);

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = c.id AND ('a' = c.z OR efp_a.id > 6));

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > x.i);

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT x.id FROM efp_a x JOIN c ON x.id = c.id WHERE x.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6);

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT x.id FROM efp_a x LEFT JOIN c ON x.id = c.id WHERE x.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6);

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) , d AS (SELECT c.id, c.z FROM c JOIN efp_a a ON a.id = c.id) SELECT id FROM d WHERE 'a' = z OR id > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) , d AS (SELECT c.id, c.z, a.i FROM c JOIN efp_a a ON a.id = c.id) SELECT id FROM d WHERE 'a' = z OR i > 6;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > x.i) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT x.id FROM efp_a x JOIN c ON x.id = c.id WHERE x.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) ORDER BY x.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = c.id AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = x.id AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE NOT EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = c.id + 10 AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE NOT EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = x.id + 10 AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = c.id AND efp_a.i = c.id AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = c.id AND efp_a.i = x.i AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE id IN (SELECT id FROM efp_n WHERE 'a' = c.z OR efp_n.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE EXISTS (SELECT 1 FROM efp_n WHERE efp_n.id = efp_a.id AND ('a' = c.z OR efp_n.id > 6))) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c WHERE c.id IN (SELECT id FROM efp_a WHERE id IN (SELECT id FROM efp_n WHERE 'a' = c.z OR efp_n.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c LEFT JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT x.id FROM efp_a x LEFT JOIN c ON x.id = c.id WHERE x.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) ORDER BY x.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT x.id FROM efp_a x LEFT JOIN c ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) ORDER BY x.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c LEFT JOIN efp_a x ON x.id = c.id WHERE EXISTS (SELECT 1 FROM efp_a WHERE efp_a.id = c.id AND ('a' = c.z OR efp_a.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id JOIN efp_n n ON n.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) AND x.id IN (SELECT id FROM efp_n) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) OR x.id > 5 ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE 'a' = c.z OR c.id IN (SELECT id FROM efp_a WHERE id = x.id) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE ('a' = c.z OR c.id > 6) AND x.id IN (SELECT id FROM efp_a WHERE id = x.i) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c WHERE EXISTS (SELECT 1 FROM efp_a a JOIN efp_n n ON n.id = a.id WHERE a.id = c.id AND ('a' = c.z OR n.id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) OR c.id > 5 ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c WHERE c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) OR c.id > 5 ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c JOIN efp_a x ON x.id = c.id WHERE NOT (c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id FROM c WHERE NOT (c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6)) ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id, c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) FROM c ORDER BY c.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM efp_a) SELECT c.id, c.id IN (SELECT id FROM efp_a WHERE 'a' = c.z OR id > 6) FROM c JOIN efp_a x ON x.id = c.id ORDER BY 1;

