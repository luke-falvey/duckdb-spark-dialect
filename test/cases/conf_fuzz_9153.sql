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

-- @setup
CREATE TABLE r3_t (id INT, s STRING, vc STRING, dl DOUBLE, ai ARRAY<INT>, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO r3_t VALUES (1, 'a, b', 'x', CAST(NULL AS DOUBLE), array(1), true), (7, NULL, 'y', 1.0, array(1, 2, 3), true);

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

SELECT id FROM r2_t WHERE (id IN (1, 1 div 0)) <=> (id IN (1, 1 div 0)) ORDER BY id;

SELECT id FROM r2_t WHERE ln(id + length(split_part('a,b', ',', 0))) > 0 ORDER BY id;

SELECT id FROM r2_t WHERE transform(array(id), x -> x + (1 div 0)) <=> transform(array(id), x -> x + (1 div 0)) ORDER BY id;

SELECT id FROM r2_t WHERE transform(ai, x -> x + (1 div 0)) IS NOT NULL ORDER BY id;

SELECT id, transform(array(1), x -> x + (1 div 0)) <=> transform(array(1), x -> x + (1 div 0)) FROM r2_t ORDER BY id;

SELECT id FROM r2_t WHERE (transform(ai, x -> x + (1 div 0)) IS NULL AND NULL) OR id > 6 ORDER BY id;

-- ===== a conditional's children are conditional branches (their failures deferred), a CASE's condition always rewritten, a foldable conditional takes one branch, IsNull of a non-nullable value is decided first (third engine review) =====
SELECT id FROM r3_t WHERE concat(s, coalesce(split_part('a,b', ',', 0), s)) <=> concat(s, coalesce(split_part('a,b', ',', 0), s)) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, if(split_part('a,b', ',', 0) = 'x', 'a', s)) <=> concat(s, if(split_part('a,b', ',', 0) = 'x', 'a', s)) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, CASE WHEN split_part('a,b', ',', 0) = 'x' THEN s END) <=> concat(s, CASE WHEN split_part('a,b', ',', 0) = 'x' THEN s END) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, assert_true(split_part('a,b', ',', 0) = 'x')) <=> concat(s, assert_true(split_part('a,b', ',', 0) = 'x')) ORDER BY id;

SELECT id FROM r3_t WHERE (coalesce(split_part('a,b', ',', 0) = 'x', b) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (if(split_part('a,b', ',', 0) = 'x', b, false) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR coalesce(split_part('a,b', ',', 0) = 'x', b AND id > 6) ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR if(true, false AND split_part('a,b', ',', 0) = 'x', false) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR if(false AND split_part('a,b', ',', 0) = 'x', true, false) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR coalesce(false AND split_part('a,b', ',', 0) = 'x', false) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, if(true, CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING), 'q')) <=> concat(s, if(true, CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING), 'q')) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, coalesce(CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING), 'q')) <=> concat(s, coalesce(CAST(false AND split_part('a,b', ',', 0) = 'x' AS STRING), 'q')) ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x = length(split_part('a,b', ',', 0))) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> exists(array(x), y -> y = length(split_part('a,b', ',', 0)))) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x = id + length(split_part('a,b', ',', 0))) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> exists(array(x), y -> y = id + x + length(split_part('a,b', ',', 0)))) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> if(x > 0, true, split_part('a,b', ',', 0) = 'x')) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> false AND split_part('a,b', ',', 0) = 'x') AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x > 0 OR (true OR split_part('a,b', ',', 0) = 'x')) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (elt(0, 'a', s) = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, elt(0, 'a', 'b')) <=> concat(s, elt(0, 'a', 'b')) ORDER BY id;

SELECT id FROM r3_t WHERE ((SELECT max(id) FROM r3_t) = length(split_part('a,b', ',', 0)) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (id IN (SELECT id FROM r3_t WHERE split_part('a,b', ',', 0) = 'x') AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (try_divide(1, 0) IS NULL AND NULL) OR ((vc < 1.5) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (try_add(2147483647, 1) IS NULL AND id > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (try_element_at(array(1), 5) IS NULL AND NULL) OR ((vc < 1.5) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, try_cast('x' AS INT)) <=> concat(s, try_cast('x' AS INT)) ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR (try_cast('x' AS INT) IS NULL AND id > 6) ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR (try_to_number('x', '9') IS NULL AND id > 6) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, CAST(2147483647 + 1 AS STRING)) <=> concat(s, CAST(2147483647 + 1 AS STRING)) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, CAST(INTERVAL 178956970 YEARS + INTERVAL 1 YEAR AS STRING)) <=> concat(s, CAST(INTERVAL 178956970 YEARS + INTERVAL 1 YEAR AS STRING)) ORDER BY id;

SELECT id FROM r3_t WHERE ((vc < 1.5) AND NULL) OR (make_interval(0, 0, 0, 0, 0, 0, 1e20) IS NULL AND id > 6) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, CAST(abs(-2147483648) AS STRING)) <=> concat(s, CAST(abs(-2147483648) AS STRING)) ORDER BY id;

SELECT id FROM r3_t WHERE (raise_error(split_part('a,b', ',', 0)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (assert_true(false, split_part('a,b', ',', 0)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, assert_true(id > 0, split_part('a,b', ',', 0))) <=> concat(s, assert_true(id > 0, split_part('a,b', ',', 0))) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, assert_true(true)) <=> concat(s, assert_true(true)) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, assert_true(false)) <=> concat(s, assert_true(false)) ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, raise_error('boom')) <=> concat(s, raise_error('boom')) ORDER BY id;

SELECT id FROM r3_t WHERE (true OR raise_error('boom') IS NULL) AND ((vc < 1.5) AND NULL OR id > 6) ORDER BY id;

SELECT id FROM r3_t WHERE (CAST('x' AS INT) = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (CAST('x' AS INT) IS NULL OR id > 0) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (id > 0 OR CAST('x' AS INT) = 1) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (NULL OR CAST('x' AS INT) = 1) AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (NOT (false AND split_part('a,b', ',', 0) = 'x') OR split_part('a,b', ',', 0) = 'y') AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (NOT (true AND false) OR split_part('a,b', ',', 0) = 'y') AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE ((1 = 1) OR split_part('a,b', ',', 0) = 'y') AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (length('ab') = 2 OR split_part('a,b', ',', 0) = 'y') AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (length(concat('a', CAST(true OR split_part('a,b', ',', 0) = 'y' AS STRING))) > 0 OR split_part('a,b', ',', 0) = 'y') AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x = CAST('x' AS INT)) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x = 2147483647 + 1) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x = element_at(array(1), 5)) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x = id + element_at(array(1), 5)) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (aggregate(ai, 0, (acc, x) -> acc + x + (1 div 0)) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (aggregate(ai, 0, (acc, x) -> acc + x, acc -> acc + CAST('x' AS INT)) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> x > 0 AND CAST('x' AS INT) = 1) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> coalesce(x, CAST('x' AS INT)) = 1) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (exists(ai, x -> coalesce(CAST('x' AS INT), x) = 1) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (nvl(split_part('a,b', ',', 0), s) = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (ifnull(split_part('a,b', ',', 0), s) = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (nvl2(split_part('a,b', ',', 0), s, 'b') = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (nanvl(CAST(length(split_part('a,b', ',', 0)) AS DOUBLE), dl) = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (CASE split_part('a,b', ',', 0) WHEN s THEN true ELSE false END AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (CASE WHEN b THEN split_part('a,b', ',', 0) = 'x' END AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (if(b, true, split_part('a,b', ',', 0) = 'x') AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (if(length(split_part('a,b', ',', 0)) > 0, s, vc) = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (concat(s, if(length(split_part('a,b', ',', 0)) > 0, s, vc)) = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (CAST(2147483647 + 1 AS STRING) IS NOT NULL AND id > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, CAST((abs(-2147483648) IS NULL) AS STRING)) <=> concat(s, CAST((abs(-2147483648) IS NULL) AS STRING)) ORDER BY id;

SELECT id FROM r3_t WHERE ((2147483647 + 1) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE ((NULL + CAST('x' AS INT)) = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE concat(s, CAST(NULL + CAST('x' AS INT) AS STRING)) <=> concat(s, CAST(NULL + CAST('x' AS INT) AS STRING)) ORDER BY id;

SELECT id FROM r3_t WHERE (vc < 1.5 AND NULL) OR (CAST(NULL AS BOOLEAN) AND CAST('x' AS INT) = 1) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (vc < 1.5 AND NULL) OR (CAST('x' AS INT) = 1 AND false) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (vc < 1.5 AND NULL) OR (CAST('1' AS INT) = 1 OR CAST('x' AS INT) = 1) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE (vc < 1.5 AND NULL) OR (id > 6 AND (NULL AND CAST('x' AS INT) = 1)) OR id > 6 ORDER BY id;

SELECT id FROM r3_t WHERE CASE WHEN (vc < 1.5 AND NULL) OR (CAST('x' AS INT) = 1 AND id > 0) OR id > 6 THEN true ELSE false END ORDER BY id;

SELECT id, CASE WHEN (vc < 1.5 AND NULL) OR (split_part('a,b', ',', 0) = 'x' AND id > 0) THEN 1 ELSE 2 END FROM r3_t ORDER BY id;

SELECT a.id FROM r3_t a JOIN r3_t c ON a.id = c.id AND ((a.vc < 1.5 AND NULL) OR (if(c.id > 0, split_part('a,b', ',', 0), 'z') = 'x') OR a.id > 6) ORDER BY 1;

SELECT id, CASE WHEN (vc < 1.5 AND NULL) OR (id > 100 AND split_part('a,b', ',', 0) = 'x') THEN 1 ELSE 2 END FROM r3_t ORDER BY id;

SELECT id, if((vc < 1.5 AND NULL) OR (id > 100 AND CAST('x' AS INT) = 1), 1, 2) FROM r3_t ORDER BY id;

SELECT id FROM r3_t WHERE (vc < 1.5 AND NULL) OR (CAST('x' AS INT) = 1 AND id > 100) OR id > 6 ORDER BY id;
