-- Spark's RewritePredicateSubquery makes NOT EXISTS / NOT IN a LeftAnti join and EXISTS under an OR or in a projection an
-- ExistenceJoin; PushPredicateThroughJoin keeps their outer-only conjuncts in the join condition, evaluated after the
-- equi keys (= or <=>), so only for pairs whose keys match: a NULL key evaluates nothing. A plain EXISTS is a LeftSemi
-- join, whose outer-only conjuncts run for every outer row. Over tables; live 3.5.10 goldens.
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

-- in an OR, and projected (ExistenceJoin)
SELECT id FROM asq_o WHERE id = 3 OR NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) ORDER BY id;

SELECT id, NOT EXISTS (SELECT 1 FROM asq_i WHERE 10 / coalesce(asq_o.x, 0) > 1 AND asq_i.y = asq_o.x) FROM asq_o ORDER BY id;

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
