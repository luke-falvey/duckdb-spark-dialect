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

-- @setup
CREATE TABLE p8_t (id INT, s STRING, vc STRING, dl DOUBLE, d DECIMAL(38,2), dl0 DECIMAL(38,2), ai ARRAY<INT>, ch STRING,
  dt DATE, k INT, g STRING) USING parquet;

-- @setup
INSERT INTO p8_t VALUES (1, 'a, b', 'x', CAST(NULL AS DOUBLE), 999999999999999999999999999999999999.99, -1, array(1), 'z',
  DATE'2024-01-01', 1, 'g'), (7, NULL, 'y', 1.0, 1, 1, array(1, 2, 3), '1', DATE'2024-02-01', 2, 'h');

-- @setup
CREATE TABLE r2_t (id INT, s STRING, vc STRING, dl DOUBLE, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO r2_t VALUES (1, 'a, b', 'x', CAST(NULL AS DOUBLE), array(1)), (7, NULL, 'y', 1.0, array(1, 2, 3));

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

-- ConstantFolding runs before these rewrites: a foldable part that fails still raises
SELECT id FROM f53_t WHERE concat(s, split_part('a,b', ',', 0)) <=> concat(s, split_part('a,b', ',', 0)) ORDER BY id;

SELECT id FROM f53_t WHERE (id + (1 div 0)) <=> (id + (1 div 0)) ORDER BY id;

SELECT id FROM f53_t WHERE (vc = split_part('a,b', ',', 0)) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM f53_t WHERE (id > (1 div 0)) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM f53_t WHERE map_contains_key(map(NULL, 1), s) <=> map_contains_key(map(NULL, 1), s) ORDER BY id;

SELECT id FROM f53_t WHERE map_contains_key(map(NULL, 1), s) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM f53_t WHERE CASE WHEN id > 3 THEN concat(s, split_part('a,b', ',', 0)) ELSE concat(s, split_part('a,b', ',', 0)) END <=> concat(s, split_part('a,b', ',', 0)) ORDER BY id;

SELECT id FROM f53_t WHERE CASE WHEN id > 3 THEN concat(s, split_part('a,b', ',', 0)) ELSE concat(s, split_part('a,b', ',', 0)) END <=> CASE WHEN id > 3 THEN concat(s, split_part('a,b', ',', 0)) ELSE concat(s, split_part('a,b', ',', 0)) END ORDER BY id;

SELECT id FROM f53_t WHERE id > 0 AND length('a') = 2 AND map_contains_key(map(NULL, 1), 'a') ORDER BY id;

SELECT id FROM f53_t WHERE id > 0 OR length('a') = 1 OR map_contains_key(map(NULL, 1), 'a') ORDER BY id;

SELECT id, transform(array(1), x -> x div 0) <=> transform(array(1), x -> x div 0) FROM f53_t ORDER BY id;

-- the conf-fuzz originals and their reductions (Phase 8)
WITH c AS (SELECT id, split_part(s, ', ', 0) AS y FROM p8_t) SELECT id FROM c WHERE y <=> y ORDER BY id;

WITH c AS (SELECT id, split_part(s, ', ', 0) AS y FROM p8_t) SELECT id FROM c WHERE y <=> CASE 1 WHEN id THEN y ELSE y END ORDER BY id;

WITH c AS (SELECT id, k, g, element_at(ai, 3) AS x, coalesce((split_part(s, ', ', 0) || id), (dt - INTERVAL 2 MONTH)) AS y FROM p8_t) SELECT id, (3L ^ length((('a' || 'é') || x))) AS r FROM c WHERE (y <=> CASE -128Y WHEN x THEN y ELSE y END) OR id > 6 ORDER BY id;

SELECT cbrt(abs(hypot(dl, (d - dl0)))) AS c0 FROM p8_t ORDER BY c0;

SELECT id FROM p8_t WHERE CASE WHEN vc < 1.5 THEN true END AND NULL OR id > 6 ORDER BY id;

WITH c AS (SELECT id, vc AS y FROM p8_t) SELECT id FROM c WHERE (y < 1.5) AND NULL OR id > 6 ORDER BY id;

WITH c AS (SELECT id, k, g, CAST(ch AS SMALLINT) AS x, vc AS y FROM p8_t) SELECT id, char_length(y) AS r FROM c WHERE (CASE WHEN (y < 1.5) THEN true WHEN CAST(coalesce('é', y) AS BOOLEAN) THEN CAST(NULL AS BOOLEAN) END AND CAST(NULL AS BOOLEAN)) OR id > 6 ORDER BY id;

-- ===== ConstantFolding first, as Spark: a part it fails on raises; And / Or short-circuit; raise_error / assert_true never folded; CASE branches deferred; lambda bodies folded (engine review) =====
SELECT id FROM r2_t WHERE (vc < 1.5) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE (false AND split_part('a,b', ',', 0) = 'x') OR ((vc < 1.5) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE ((vc < 1.5) AND NULL) OR (false AND split_part('a,b', ',', 0) = 'x') OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE (true OR split_part('a,b', ',', 0) = 'x') AND (((vc < 1.5) AND NULL) OR id > 6) ORDER BY id;

SELECT id FROM r2_t WHERE concat(s, CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING)) <=> concat(s, CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING)) ORDER BY id;

SELECT id FROM r2_t WHERE concat(vc, CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING)) = concat(vc, CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING)) ORDER BY id;

SELECT id FROM r2_t WHERE concat(s, if(true, 'a', split_part('a,b', ',', 0))) <=> concat(s, if(true, 'a', split_part('a,b', ',', 0))) ORDER BY id;

SELECT id FROM r2_t WHERE concat(s, coalesce('a', split_part('a,b', ',', 0))) <=> concat(s, coalesce('a', split_part('a,b', ',', 0))) ORDER BY id;

SELECT id FROM r2_t WHERE (raise_error('boom') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE concat(s, raise_error('boom')) <=> concat(s, raise_error('boom')) ORDER BY id;

SELECT id FROM r2_t WHERE (concat(s, raise_error('boom')) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE (assert_true(false) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id, raise_error('boom') FROM r2_t WHERE false;

SELECT id FROM r2_t WHERE concat(s, assert_true(1 = 2)) <=> concat(s, assert_true(1 = 2)) ORDER BY id;

SELECT id FROM r2_t WHERE ((vc < 1.5) AND NULL) OR (id > 6 AND (false AND 1 div 0 = 1)) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE ((vc < 1.5) AND NULL) OR (id > 0 AND (true OR element_at(array(1), 5) = 1)) ORDER BY id;

SELECT id FROM r2_t WHERE CASE WHEN id > 0 THEN (split_part('a,b', ',', 0) = 'x' AND NULL) ELSE false END OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE if(id > 0, (1 div 0 = 1) AND NULL, false) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE if(id > 0, (vc < 1.5) AND NULL AND (1 div 0 = 1), false) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE (vc < 1.5 AND NULL) OR if(id > 0, 1 div 0 = 1, false) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE (vc < 1.5 AND NULL) OR (date_format(TIMESTAMP'2024-01-01 00:00:00', 'yyyy') = '2024' AND id > 6) ORDER BY id;

SELECT id FROM r2_t WHERE (vc < 1.5 AND NULL) OR (true OR 1 div 0 = 1) ORDER BY id;

SELECT id FROM r2_t WHERE concat(s, CAST((true OR 1 div 0 = 1) AS STRING)) <=> concat(s, CAST((true OR 1 div 0 = 1) AS STRING)) ORDER BY id;

SELECT id FROM r2_t WHERE concat(s, CAST(coalesce(1, 1 div 0) AS STRING)) <=> concat(s, CAST(coalesce(1, 1 div 0) AS STRING)) ORDER BY id;

SELECT id FROM r2_t WHERE transform(array(1), x -> x + (1 div 0)) <=> transform(array(1), x -> x + (1 div 0)) ORDER BY id;

SELECT id FROM r2_t WHERE sqrt(id + (1 div 0)) <=> sqrt(id + (1 div 0)) ORDER BY id;

SELECT id FROM r2_t WHERE ln(id + length(split_part('a,b', ',', 0))) <=> ln(id + length(split_part('a,b', ',', 0))) ORDER BY id;

SELECT id FROM r2_t WHERE (ln(id + length(split_part('a,b', ',', 0))) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r2_t WHERE (id IN (1, 1 div 0)) <=> (id IN (1, 1 div 0)) ORDER BY id;

SELECT id FROM r2_t WHERE ln(id + length(split_part('a,b', ',', 0))) > 0 ORDER BY id;

SELECT id FROM r2_t WHERE transform(array(id), x -> x + (1 div 0)) <=> transform(array(id), x -> x + (1 div 0)) ORDER BY id;

SELECT id FROM r2_t WHERE transform(ai, x -> x + (1 div 0)) IS NOT NULL ORDER BY id;

SELECT id, transform(array(1), x -> x + (1 div 0)) <=> transform(array(1), x -> x + (1 div 0)) FROM r2_t ORDER BY id;

SELECT id FROM r2_t WHERE (transform(ai, x -> x + (1 div 0)) IS NULL AND NULL) OR id > 6 ORDER BY id;
