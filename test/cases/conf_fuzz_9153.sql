-- conf-fuzz findings (seed 9153): expressions Spark 3.5 never evaluates. SimplifyBinaryComparison decides a comparison
-- of a deterministic expression with itself (e <=> e is true; =, <=, >= true and <, > false where e is not nullable),
-- also after SimplifyConditionals collapses a CASE whose branches are all e; Hypot (and other binary math) evaluates
-- its right side only where its left side is not NULL; in a filter, ReplaceNullWithFalseInPredicate makes a NULL
-- literal false and BooleanSimplification then drops `x AND false`. A parquet table, not a VALUES list: Spark
-- evaluates a plan over a LocalRelation early (ConvertToLocalRelation).

-- @setup
CREATE TABLE f53_t (id INT, s STRING, vc STRING, dl DOUBLE, d DECIMAL(38,0), dl0 DECIMAL(38,0)) USING parquet;

-- @setup
INSERT INTO f53_t VALUES (1, 'a, b', 'x', CAST(NULL AS DOUBLE), 99999999999999999999999999999999999999, -1),
  (7, NULL, 'y', 1.0, 1, 1);

-- ===== SimplifyBinaryComparison =====
SELECT id FROM f53_t WHERE split_part(s, ', ', 0) <=> split_part(s, ', ', 0) ORDER BY id;

SELECT id, split_part(s, ', ', 0) <=> split_part(s, ', ', 0) FROM f53_t ORDER BY id;

SELECT id FROM f53_t WHERE CASE WHEN id > 3 THEN split_part(s, ', ', 0) ELSE split_part(s, ', ', 0) END <=> split_part(s, ', ', 0) ORDER BY id;

SELECT id FROM f53_t WHERE (id div 0) <=> (id div 0) ORDER BY id;

SELECT id, (id + 1) = (id + 1), (id + 1) < (id + 1), (id + 1) >= (id + 1), (id + 1) > (id + 1) FROM range(2) ORDER BY id;

SELECT id, 5 div (id - id) <=> 5 div (id - id) FROM range(2) ORDER BY id;

SELECT id, CASE WHEN id > 0 THEN 5 div (id - id) ELSE 5 div (id - id) END <=> 5 div (id - id) FROM range(2) ORDER BY id;

SELECT id, CAST(CAST(id AS STRING) || 'x' AS INT) <=> CAST(CAST(id AS STRING) || 'x' AS INT) FROM range(3) ORDER BY id;

SELECT id, element_at(array(1), CAST(id AS INT)) <=> element_at(array(1), CAST(id AS INT)) FROM range(3) ORDER BY id;

SELECT id, rand(1) <=> rand(1) FROM range(2) ORDER BY id;

-- a nullable e: no fold, e is evaluated
SELECT id FROM f53_t WHERE split_part(s, ', ', 0) = split_part(s, ', ', 0) ORDER BY id;

SELECT id FROM f53_t WHERE split_part(s, ', ', 0) < split_part(s, ', ', 0) ORDER BY id;

SELECT id, (5 div (id - id)) <=> (5 div (id - id) + 0) FROM range(2) ORDER BY id;

-- ===== the right side of hypot / atan2 / pow where the left side is NULL =====
SELECT id, hypot(dl, d - dl0) FROM f53_t ORDER BY id;

SELECT id, atan2(dl, d - dl0), pow(dl, d - dl0) FROM f53_t ORDER BY id;

-- ===== a NULL literal in a filter's predicate is false =====
SELECT id FROM f53_t WHERE (vc < 1.5) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM f53_t WHERE NULL AND (vc < 1.5) OR id > 6 ORDER BY id;

SELECT id FROM range(3) WHERE (CAST(CAST(id AS STRING) || 'x' AS INT) > 0) AND NULL OR id > 1 ORDER BY id;

SELECT id, (CAST(id AS STRING) < 'a') AND false FROM range(2) ORDER BY id;

-- not in a projection, nor under NOT, nor where the CASE's other branch is taken
SELECT id, (vc < 1.5) AND NULL OR id > 6 FROM f53_t ORDER BY id;

SELECT id FROM range(3) WHERE NOT ((CAST(CAST(id AS STRING) || 'x' AS INT) > 0) AND NULL) OR id > 1 ORDER BY id;

SELECT id FROM range(3) WHERE CASE WHEN id > 0 THEN NULL ELSE CAST(CAST(id AS STRING) || 'x' AS INT) > 0 END OR id > 1 ORDER BY id;
