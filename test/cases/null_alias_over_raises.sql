-- A projection's NULL-literal column read where Spark's optimizer inlines it before NullPropagation, so a failing ANSI
-- cast beside it is never evaluated: In of a NULL value, NullIntolerant Sha2 / ShiftLeft, a WHERE conjunct pushed below
-- a join (one side; an outer join's preserved side), a HAVING conjunct on grouping columns, a filter over a sorted
-- subquery or a UNION. A conjunct that reads both sides of a join, an aggregate, or the nullable side stays where
-- FoldablePropagation reaches it after NullPropagation, and ConstantFolding raises. Live 3.5.10, parquet tables;
-- conf-fuzz seed 9168.

-- @setup
CREATE TABLE nar (id INT, s STRING) USING parquet;

-- @setup
INSERT INTO nar VALUES (1, 'a'), (7, NULL), (8, 'b');

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE z IN (CAST('a' AS INT), 1) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE z NOT IN (CAST('a' AS INT), 1) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id, z IN (CAST('a' AS INT), 1) AS r FROM c ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE 1 IN (z, CAST('a' AS INT)) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) w FROM nar) SELECT id FROM c WHERE sha2(w, CAST('a' AS INT)) = 'x' OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) w FROM nar) SELECT id, sha2(w, 256) AS h FROM c ORDER BY id;

SELECT id, sha2(s, 256), sha2(s, 0), sha2(s, 224), sha2(s, 384), sha2(s, 512), sha2(s, 1) FROM nar ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE shiftleft(z, CAST('a' AS INT)) > 0 OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE shiftright(z, CAST('a' AS INT)) > 0 OR id > 6 ORDER BY id;

SELECT c.id FROM (SELECT id, CAST(NULL AS INT) z FROM nar) c LEFT JOIN nar t2 USING (id) WHERE 'a' = c.z OR c.id > 6 ORDER BY 1;

SELECT c.id FROM nar t2 LEFT JOIN (SELECT id, CAST(NULL AS INT) z FROM nar) c USING (id) WHERE 'a' = c.z OR c.id > 6 ORDER BY 1;

SELECT c.id FROM (SELECT id, CAST(NULL AS INT) z FROM nar) c JOIN nar t2 ON c.id = t2.id WHERE 'a' = c.z OR c.id > 6 ORDER BY 1;

SELECT c.id FROM (SELECT id, CAST(NULL AS INT) z FROM nar) c JOIN nar t2 ON c.id = t2.id WHERE 'a' = c.z OR t2.id > 6 ORDER BY 1;

SELECT c.id FROM (SELECT id, CAST(NULL AS INT) z FROM nar) c, nar t2 WHERE c.id = t2.id AND ('a' = c.z OR c.id > 6) ORDER BY 1;

SELECT 'a' = c.z FROM (SELECT id, CAST(NULL AS INT) z FROM nar) c JOIN nar t2 ON c.id = t2.id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c GROUP BY id, z HAVING 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c GROUP BY id, z HAVING 'a' = z OR count(*) > 5 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id, 'a' = z FROM c GROUP BY id, z ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nar ORDER BY id) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nar UNION SELECT id, CAST(NULL AS INT) z FROM nar) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT DISTINCT id, CAST(NULL AS INT) z FROM nar) c WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT c.id FROM c JOIN nar b ON c.id = b.id GROUP BY c.id, c.z HAVING 'a' = c.z OR c.id > 6 ORDER BY 1;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT c.id FROM c LEFT JOIN nar b ON c.id = b.id GROUP BY c.id, c.z HAVING 'a' = c.z OR c.id > 6 ORDER BY 1;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT c.id FROM c JOIN nar b ON c.id = b.id GROUP BY c.id, c.z, b.id HAVING 'a' = c.z OR b.id > 6 ORDER BY 1;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT c.id, count(*) FROM c JOIN nar b ON c.id = b.id GROUP BY c.id, c.z HAVING 'a' = c.z OR count(*) > 5 ORDER BY 1;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE id IN (SELECT id FROM nar) AND ('a' = z OR id > 6) ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE 'a' = z OR id IN (SELECT id FROM nar WHERE id > 6) ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE id NOT IN (SELECT id FROM nar WHERE id > 7) AND ('a' = z OR id > 6) ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE EXISTS (SELECT 1 FROM nar WHERE nar.id = c.id) AND ('a' = z OR id > 6) ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nar INTERSECT SELECT id, CAST(NULL AS INT) z FROM nar) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nar INTERSECT SELECT id, 1 z FROM nar) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nar EXCEPT SELECT id, CAST(NULL AS INT) z FROM nar WHERE id > 7) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, 1 z FROM nar INTERSECT SELECT id, CAST(NULL AS INT) z FROM nar) c WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c INTERSECT ALL SELECT id, z FROM c) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, length(s) FROM nar) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, length(s) FROM nar WHERE id > 7) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, z FROM c WHERE id > 7) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM nar WHERE id > 7) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c EXCEPT SELECT id, CAST(NULL AS INT) FROM nar) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT z, id FROM c EXCEPT SELECT CAST(NULL AS INT), length(s) FROM nar) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM (SELECT id, z FROM c EXCEPT ALL SELECT id, length(s) FROM nar) d WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE c.id IN (SELECT id FROM nar WHERE 'a' = c.z OR id > 6) ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE EXISTS (SELECT 1 FROM nar WHERE nar.id = c.id AND ('a' = c.z OR nar.id > 6)) ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id FROM c WHERE NOT EXISTS (SELECT 1 FROM nar WHERE nar.id = c.id AND ('a' = c.z OR nar.id < 7)) ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nar) SELECT id, (SELECT max(id) FROM nar WHERE 'a' = c.z OR nar.id > 6) m FROM c ORDER BY id;
