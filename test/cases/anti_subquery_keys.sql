-- Spark's RewritePredicateSubquery makes NOT EXISTS / NOT IN a LeftAnti join and EXISTS under an OR or in a projection an
-- ExistenceJoin; PushPredicateThroughJoin keeps their outer-only conjuncts in the join condition, evaluated after the
-- equi keys (= or <=>), so only for pairs whose keys match: a NULL key evaluates nothing. A plain EXISTS is a LeftSemi
-- join, whose outer-only conjuncts run for every outer row, as are the wrappers Spark simplifies back to one (NOT NOT,
-- = true, IS TRUE, OR false). Only the plain NOT EXISTS / NOT IN filter is keyed here; the ExistenceJoin forms (under
-- an OR, projected) and a condition between the sides that is no key are left as they were. Over tables; live 3.5.10
-- goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE asq_o (id INT, x INT) USING parquet;

-- @setup
INSERT INTO asq_o VALUES (1, NULL), (2, 5), (3, 2);

-- @setup
CREATE TABLE asq_i (y INT, z INT) USING parquet;

-- @setup
INSERT INTO asq_i VALUES (5, 1), (2, 2), (NULL, 3);

-- @setup
CREATE TABLE asq_o2 (id INT, x INT) USING parquet;

-- @setup
INSERT INTO asq_o2 VALUES (1, NULL), (2, 5), (3, 2), (4, 0);

-- @setup
CREATE TABLE asq_i2 (y INT, z INT) USING parquet;

-- @setup
INSERT INTO asq_i2 VALUES (5, 1), (2, 2), (NULL, 3), (0, 9);

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_i.y = asq_o.x AND 10 / coalesce(asq_o.x, 0) > 1) ORDER BY id;

-- two keys
SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x AND asq_i.z = asq_o.id - 1) ORDER BY id;

-- a pair whose keys match runs the conjunct (x = 0)
SELECT id FROM asq_o2 WHERE NOT EXISTS (SELECT 1 FROM asq_i2 WHERE 10 / coalesce(asq_o2.x, 0) > 1 AND asq_i2.y = asq_o2.x) ORDER BY id;

-- <=> is a key that matches NULL with NULL
SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / (asq_o.id - 1) > 1 AND asq_i.y <=> asq_o.x) ORDER BY id;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / (asq_o.id - 1) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

-- no key: evaluated for every pair; a plain EXISTS: for every outer row
SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1) ORDER BY id;

SELECT id FROM asq_o WHERE EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

-- a conjunct that cannot raise before it
SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_o.id > 1 AND 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

-- wrappers that Spark simplifies back to a LeftSemi join: the conjunct runs for every outer row
SELECT id FROM asq_o WHERE NOT (NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x)) ORDER BY id;

SELECT id FROM asq_o WHERE (EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x)) IS TRUE ORDER BY id;

SELECT id FROM asq_o WHERE EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) OR 1 = 0 ORDER BY id;

SELECT id FROM asq_o WHERE EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) AND (1 = 1 OR id > 0) ORDER BY id;

SELECT id FROM asq_o WHERE NOT (asq_o.id NOT IN (SELECT z FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x)) ORDER BY id;

-- NOT IN: its NULL-aware condition after the keys
SELECT id FROM asq_o WHERE asq_o.id NOT IN (SELECT z FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

-- projected, then filtered
SELECT id FROM (SELECT id, EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) AS e FROM asq_o) WHERE e ORDER BY id;

-- HAVING, and next to other subqueries
SELECT x FROM asq_o GROUP BY x HAVING NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_i.y = asq_o.x AND 10 / coalesce(asq_o.x, 0) > 1) ORDER BY x;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) AND NOT EXISTS (SELECT 1 FROM asq_i2 WHERE 10 / (asq_o.id - 1) > 1 AND asq_i2.y = asq_o.x) ORDER BY id;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_i.y = asq_o.x AND NOT EXISTS (SELECT 1 FROM asq_i2 WHERE asq_i2.y = asq_i.z AND 10 / (asq_i.z - 3) > 1)) ORDER BY id;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_i.y = asq_o.x AND 10 / coalesce(asq_o.x, 0) > 1 AND NOT EXISTS (SELECT 1 FROM asq_i2 WHERE asq_i2.y = asq_i.z AND 10 / (asq_i.z - 2) > 1)) ORDER BY id;

-- a volatile conjunct, a scalar subquery, a join and a LIMIT inside
SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_i.y = asq_o.x AND rand() < 2 AND 10 / coalesce(asq_o.x, 0) > 1) ORDER BY id;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i WHERE asq_i.y = asq_o.x AND 10 / coalesce(asq_o.x, 0) > (SELECT 1)) ORDER BY id;

SELECT id FROM asq_o WHERE NOT EXISTS (SELECT 1 FROM asq_i JOIN asq_i2 ON asq_i.z = asq_i2.z WHERE asq_i.y = asq_o.x AND 10 / coalesce(asq_o.x, 0) > 1) ORDER BY id;

-- a non-key condition `<>` with a key and the conjunct
SELECT id FROM asq_o2 WHERE NOT EXISTS (SELECT 1 FROM asq_i2 WHERE 10 / coalesce(asq_o2.x, 0) > 1 AND asq_i2.y = asq_o2.x AND asq_i2.z <> asq_o2.id + 5) ORDER BY id;

-- NOT IN over a subquery with NULL outputs (asq_i.z for y = NULL is 3; a NULL output for x = 5)
SELECT id FROM asq_o WHERE id NOT IN (SELECT CASE WHEN z = 1 THEN NULL ELSE z END FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

SELECT id FROM asq_o WHERE id NOT IN (SELECT CASE WHEN z = 1 THEN NULL ELSE z END FROM asq_i WHERE 10 / (asq_o.id - 1) > 1 AND asq_i.y <=> asq_o.x) ORDER BY id;

-- a non-key condition between the sides with a key-matched pair that fails it (Spark runs the conjunct first)
SELECT id FROM asq_o2 WHERE NOT EXISTS (SELECT 1 FROM asq_i2 WHERE asq_i2.y = asq_o2.x AND asq_i2.z < asq_o2.id AND 10 / (asq_o2.id - 4) > 1) ORDER BY id;
