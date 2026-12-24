-- conf fuzz seed 9164 (ANSI), over tables (Spark's table semantics: ConvertToLocalRelation does not apply)
-- #7: InferFiltersFromConstraints infers isnotnull(a) for each attribute a filter conjunct reaches through
-- NullIntolerant expressions (map_contains_key is ArrayContains(MapKeys(m), k): k), and whole-stage code tests it before
-- the first predicate that reads a; a row whose key is NULL never builds the CASE's map(ch, bi) of a NULL ch
-- #9: a decimal division's ANSI zero check is evaluated where Spark evaluates the division (a comparison's right side
-- only where its left side is not NULL: b.k <= 1 / a.d, BETWEEN's bounds), and the division evaluates its divisor
-- first, also where its dividend is NULL (try_divide(b.dl0, 0 % a.d) raises)
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cf64_t (id INT, b BOOLEAN, m MAP<STRING, INT>, ch STRING, bi BIGINT, s2 STRING, d DECIMAL(10, 2), dl0 DECIMAL(38, 0), k INT) USING parquet;

-- @setup
INSERT INTO cf64_t VALUES (1, NULL, NULL, NULL, 1, NULL, 0.00, NULL, NULL), (2, true, map('a', 1), 'x', 2, 'a', 1.00, 5, 5), (3, false, map('b', 2), 'b', 3, 'b', 2.00, 7, 1), (4, false, NULL, 'z', 4, 'c', 0.00, 1, NULL);

-- @setup
CREATE TABLE cf64_u (id INT, k INT, dl0 DECIMAL(38, 0), st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO cf64_u VALUES (1, 5, 3, named_struct('a', 1, 'b', 'x')), (2, NULL, NULL, NULL), (3, 7, 2, named_struct('a', -1, 'b', 'y'));

SELECT id FROM cf64_t WHERE map_contains_key(CASE WHEN b THEN CASE WHEN (b OR b) THEN CASE WHEN b THEN m END WHEN false THEN m END WHEN b THEN map() ELSE nvl(map(ch, bi), m) END, s2) ORDER BY id;

SELECT id FROM cf64_t WHERE map_contains_key(CASE WHEN b THEN m ELSE map(ch, bi) END, s2) ORDER BY id;

SELECT id FROM cf64_t WHERE s2 > 'a' AND map_contains_key(CASE WHEN b THEN m ELSE map(ch, bi) END, s2) ORDER BY id;

SELECT id FROM cf64_t WHERE map_contains_key(CASE WHEN b THEN m ELSE map(ch, bi) END, 'zz') ORDER BY id;

SELECT id FROM cf64_t WHERE CASE WHEN b THEN map_contains_key(m, s2) ELSE map_contains_key(map(ch, bi), s2) END ORDER BY id;

SELECT id FROM cf64_t WHERE map_contains_key(map(ch, bi), s2) ORDER BY id;

SELECT id, k <= 1 / d FROM cf64_t ORDER BY id;

SELECT id, k BETWEEN 100 AND 1 / d FROM cf64_t ORDER BY id;

SELECT id, k BETWEEN 1 / d AND 100 FROM cf64_t ORDER BY id;

SELECT id, 1 / d FROM cf64_t ORDER BY id;

SELECT a.id, b.st.a BETWEEN try_divide(CASE b.k WHEN a.k THEN a.d ELSE b.dl0 END, 0 % a.d) AND 0 FROM cf64_t a FULL JOIN cf64_u b ON a.id = b.id + 1 ORDER BY a.id;

SELECT a.id, try_divide(b.dl0, 0 % a.d) FROM cf64_t a FULL JOIN cf64_u b ON a.id = b.id + 1 ORDER BY a.id;

SELECT a.id, b.dl0 / (0 % a.d) FROM cf64_t a FULL JOIN cf64_u b ON a.id = b.id + 1 ORDER BY a.id;

SELECT a.id, b.k <= 1 / a.d FROM cf64_t a FULL JOIN cf64_u b ON a.id = b.id + 1 ORDER BY a.id;
