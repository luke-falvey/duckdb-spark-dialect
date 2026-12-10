-- An And / Or chain whose later operands can raise (ANSI casts) evaluates each only where the ones before it do not
-- decide, in a filter and in a projection: the dialect guards a later operand by the earlier ones
-- (NullGuardExpression), each tested unguarded inside the guard's own And, so the guards grow with the operand count,
-- not 2^count (an OR of 12 ANDs planned 2.3s)
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE ocg_t (id INT, s STRING) USING parquet;

-- @setup
INSERT INTO ocg_t VALUES (1, '1'), (2, 'x'), (3, NULL), (4, '20'), (5, '-3');

-- @setup
CREATE TABLE ocg_d (id INT, x INT, y INT, z INT) USING parquet;

-- @setup
INSERT INTO ocg_d VALUES (1, 0, 0, 0), (2, 0, 1, 9), (3, 1, 0, NULL), (4, NULL, NULL, 2);

SELECT id FROM ocg_t WHERE s = 'x' OR CAST(s AS INT) > 5 OR CAST(s AS INT) < 0 ORDER BY id;

SELECT id FROM ocg_t WHERE s = 'x' OR (s <> 'x' AND CAST(s AS INT) > 5) OR CAST(s AS INT) < 0 ORDER BY id;

SELECT id FROM ocg_t WHERE s IS NULL OR s = 'x' OR (CAST(s AS INT) > 0 AND CAST(s AS INT) < 9) OR (CAST(s AS INT) > 10 AND CAST(s AS INT) < 30) OR CAST(s AS INT) < -1 ORDER BY id;

SELECT id FROM ocg_t WHERE s IS NOT NULL AND s <> 'x' AND CAST(s AS INT) > 0 AND CAST(s AS INT) < 9 ORDER BY id;

SELECT id, s = 'x' OR CAST(s AS INT) > 5 OR CAST(s AS INT) < 0 FROM ocg_t ORDER BY id;

SELECT id, (s = 'x' OR CAST(s AS INT) > 5) AND (s = 'x' OR CAST(s AS INT) < 30) FROM ocg_t ORDER BY id;

SELECT id FROM ocg_t WHERE (CAST(s AS INT) > 0 AND CAST(s AS INT) < 9) OR (CAST(s AS INT) > 1 AND CAST(s AS INT) < 10) OR (CAST(s AS INT) > 2 AND CAST(s AS INT) < 11) OR (CAST(s AS INT) > 3 AND CAST(s AS INT) < 12) OR (CAST(s AS INT) > 4 AND CAST(s AS INT) < 13) OR (CAST(s AS INT) > 5 AND CAST(s AS INT) < 14) OR (CAST(s AS INT) > 6 AND CAST(s AS INT) < 15) OR (CAST(s AS INT) > 7 AND CAST(s AS INT) < 16) OR (CAST(s AS INT) > 8 AND CAST(s AS INT) < 17) OR (CAST(s AS INT) > 9 AND CAST(s AS INT) < 18) OR (CAST(s AS INT) > 10 AND CAST(s AS INT) < 19) OR (CAST(s AS INT) > 11 AND CAST(s AS INT) < 20) OR (CAST(s AS INT) > 12 AND CAST(s AS INT) < 21) OR (CAST(s AS INT) > 13 AND CAST(s AS INT) < 22) ORDER BY id;

SELECT id FROM ocg_t WHERE id IN (1, 4, 5) AND ((CAST(s AS INT) > 0 AND CAST(s AS INT) < 9) OR (CAST(s AS INT) > 10 AND CAST(s AS INT) < 30) OR (CAST(s AS INT) > -5 AND CAST(s AS INT) < 0)) ORDER BY id;

-- a filter over a projection (evaluated whole under the dialect's barrier): the guards still evaluate the casts only
-- where Spark's Or does
SELECT id FROM (SELECT id, s, upper(s) u FROM ocg_t) WHERE s = 'x' OR CAST(s AS INT) > 5 OR CAST(s AS INT) < 0 ORDER BY id;

-- And / Or alternating: each guard tests the nested conjunction operand by operand (its own guards not copied)
SELECT id FROM ocg_t WHERE (s IS NOT NULL AND (s = 'x' OR (s <> 'x' AND (CAST(s AS INT) > 10 OR CAST(s AS INT) < -1)))) ORDER BY id;

SELECT id, s IS NULL OR (s <> 'x' AND (CAST(s AS INT) > 10 OR (CAST(s AS INT) > 0 AND CAST(s AS INT) < 5))) FROM ocg_t ORDER BY id;

SELECT id FROM ocg_t WHERE NOT (s = 'x' OR s IS NULL OR CAST(s AS INT) > 5) ORDER BY id;

SELECT id FROM ocg_t WHERE s = 'x' OR NOT (s IS NULL OR CAST(s AS INT) < 5) OR CAST(s AS INT) = -3 ORDER BY id;

SELECT id FROM ocg_t WHERE ((((s = 'x' OR CAST(s AS INT) > 15) AND s IS NOT NULL) OR CAST(s AS INT) = 1) AND id > 0) OR CAST(s AS INT) = -3 ORDER BY id;

-- divisions guarded by the operands before them, at several nesting levels (3b's probe)
SELECT id, (x <> 0 AND 1/x > 0) OR (y <> 0 AND 1/y > 0) FROM ocg_d ORDER BY id;

SELECT id, id > 0 AND (z > 5 OR ((x <> 0 AND 1/x > 0) OR (y <> 0 AND 1/y > 0))) AS r FROM ocg_d ORDER BY id;

SELECT id, (x = 0 OR 1/x > 0) AND (y = 0 OR 1/y > 0) AND (z > 1 OR (x <> 0 AND 1/x > 1)) FROM ocg_d ORDER BY id;

SELECT id FROM ocg_d WHERE id > 0 AND (z > 5 OR ((x <> 0 AND 1/x > 0) OR (y <> 0 AND 1/y > 0))) ORDER BY id;

SELECT id, NOT ((x = 0 OR 1/x > 0) AND (y = 0 OR 1/y > 0)) OR (z IS NULL AND 1/z > 0) FROM ocg_d ORDER BY id;

SELECT id, coalesce((x <> 0 AND 1/x > 0) OR (y <> 0 AND 1/y > 0), false) FROM ocg_d ORDER BY id;
