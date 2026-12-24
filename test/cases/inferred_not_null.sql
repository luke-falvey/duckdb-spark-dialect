-- Spark's InferFiltersFromConstraints adds isnotnull(a) for each attribute a filter conjunct reaches through expressions
-- flagged NullIntolerant (the flag, not the semantics: Round, Size, Greatest, StringTrim, Concat carry none), after
-- the filter is pushed through Project / Aggregate (an alias of coalesce(x, y) has no attribute behind it), and not
-- from a correlated predicate (pulled up into the join first). A row the inferred test drops never evaluates the
-- conjunct that would raise: `10 / coalesce(x, 0) > 1 AND abs(x) > 0` returns rows where x is NULL would divide by 0.
-- Over tables (ConvertToLocalRelation does not apply); live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE inn_t (id INT, x INT, y INT, s STRING, a ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO inn_t VALUES (1, NULL, NULL, NULL, NULL), (2, 5, 1, 'a', array(1)), (3, 2, 2, 'b', array(2, 3));

-- @setup
CREATE TABLE inn_o (id INT, x INT) USING parquet;

-- @setup
INSERT INTO inn_o VALUES (1, NULL), (2, 5), (3, 2);

-- @setup
CREATE TABLE inn_i (y INT, z INT) USING parquet;

-- @setup
INSERT INTO inn_i VALUES (5, 1), (2, 2), (NULL, 3);

-- @setup
CREATE TABLE inn_k1 (k INT) USING parquet;

-- @setup
INSERT INTO inn_k1 VALUES (1), (54), (NULL), (2147483647);

-- @setup
CREATE TABLE inn_k2 (k INT) USING parquet;

-- @setup
INSERT INTO inn_k2 VALUES (107), (1), (NULL), (-2147483648);

-- inferred through a NullIntolerant node: the row whose x is NULL is dropped first
SELECT id FROM inn_t WHERE 10 / coalesce(x, 0) > 1 AND abs(x) > 0 ORDER BY id;

SELECT id FROM inn_t WHERE 10 / coalesce(x, 0) > 1 AND CAST(-x AS STRING) <> 'zz' ORDER BY id;

SELECT id FROM inn_t WHERE 10 / coalesce(length(s), 0) > 1 AND upper(s) <> 'zz' ORDER BY id;

SELECT id FROM inn_t WHERE 10 / coalesce(x, 0) > 1 AND a[0] > 0 ORDER BY id;

-- not through a node without the flag: Spark evaluates the division where x is NULL
SELECT id FROM inn_t WHERE 10 / coalesce(x, 0) > 1 AND CAST(round(x) AS STRING) <> 'zz' ORDER BY id;

SELECT id FROM inn_t WHERE 10 / coalesce(x, 0) > 1 AND CAST(greatest(x, 0) AS STRING) <> 'zz' ORDER BY id;

-- an alias: inferred through its definition when that is NullIntolerant, not through coalesce / if
SELECT id FROM (SELECT id, x + 1 AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

SELECT id FROM (SELECT id, coalesce(x, y) AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

SELECT id FROM (SELECT id, if(x IS NULL, y, x) AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

SELECT c FROM (SELECT coalesce(x, y) AS c FROM inn_t GROUP BY coalesce(x, y)) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY c;

-- not an alias that can be NULL where its inputs are not (get(a, 1) past the end): Spark infers isnotnull(a) only
SELECT id FROM (SELECT id, get(a, 1) AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

SELECT id FROM (SELECT id, try_add(x, 2147483647) AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

-- an alias of a checked division (its zero check is never NULL)
SELECT id FROM (SELECT id, x / 1 AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

SELECT id FROM (SELECT id, x % 7 AS c FROM inn_t) WHERE 10 / coalesce(c, 0) > 1 AND abs(c) > 0 ORDER BY id;

-- a correlated column is not inferred
SELECT id FROM inn_o WHERE EXISTS (SELECT 1 FROM inn_i WHERE 10 / coalesce(inn_o.x, 0) > 1 AND inn_i.y = inn_o.x) ORDER BY id;

-- a join key keeps its sides apart (a hash join): k - 53 raises for the row whose k is MIN_VALUE, in Spark too
SELECT inn_k1.k FROM inn_k1, inn_k2 WHERE inn_k1.k = inn_k2.k - 53 AND inn_k2.k > -5 ORDER BY 1;

SELECT inn_k1.k FROM inn_k1, inn_k2 WHERE inn_k1.k + 1 = inn_k2.k AND inn_k1.k < 100 ORDER BY 1;

SELECT count(*) FROM inn_k1, inn_k2 WHERE inn_k1.k = inn_k2.k - 53;
