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

-- @setup
CREATE TABLE r4_t (id INT, s STRING, vc STRING, dl DOUBLE, ai ARRAY<INT>, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO r4_t VALUES (1, 'a, b', 'x', CAST(NULL AS DOUBLE), array(1), true), (7, NULL, 'y', 1.0, array(1, 2, 3), true),
  (9, '3', '5', 2.5, NULL, NULL);

-- @setup
CREATE TABLE rv_t (id INT, s STRING) USING parquet;

-- @setup
INSERT INTO rv_t VALUES (1, 'a'), (7, 'b');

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

-- ===== user conditionals (bound through case_when / if_value / coalesce_value / nanvl) deferred, the dialect's own CASEs not; right() a conditional; regexp_substr's NullIf (fourth engine review, integration comparison) =====
SELECT id FROM r4_t WHERE CASE WHEN split_part('a,b', ',', 0) = 'x' AND NULL THEN true ELSE id > 6 END ORDER BY id;

SELECT id, CASE WHEN CAST('x' AS INT) > 0 AND NULL THEN 1 ELSE 2 END FROM r4_t ORDER BY id;

SELECT id, CASE WHEN (1 div 0) > 0 AND NULL THEN 1 ELSE 2 END FROM r4_t ORDER BY id;

SELECT id, count(*) FROM r4_t GROUP BY id HAVING CASE WHEN split_part('a,b', ',', 0) = 'x' AND NULL THEN true ELSE count(*) > 0 END ORDER BY id;

SELECT id, nvl(CASE WHEN upper(split_part('a,b', ',', 0)) = 'X' AND NULL THEN 'a' END, s) FROM r4_t ORDER BY id;

SELECT id, CASE WHEN CAST('x' AS INT) > 0 AND NULL THEN 1 WHEN id > 6 THEN 3 ELSE 2 END FROM r4_t ORDER BY id;

SELECT id, CASE WHEN element_at(array(1, 2), 5) > 0 AND NULL THEN 1 ELSE 2 END FROM r4_t ORDER BY id;

SELECT id, CASE WHEN CAST('2147483647' AS INT) + 1 > 0 AND NULL THEN 1 ELSE 2 END FROM r4_t ORDER BY id;

SELECT id, CASE WHEN array_contains(ai, CAST('x' AS INT)) AND NULL THEN 1 ELSE 2 END FROM r4_t ORDER BY id;

SELECT id FROM r4_t WHERE isnan(dl + length(split_part('a,b', ',', 0))) <=> isnan(dl + length(split_part('a,b', ',', 0))) ORDER BY id;

SELECT id FROM r4_t WHERE isnan(dl + CAST('x' AS INT)) <=> isnan(dl + CAST('x' AS INT)) ORDER BY id;

SELECT id, isnan(dl + length(split_part('a,b', ',', 0))) <=> isnan(dl + length(split_part('a,b', ',', 0))) FROM r4_t ORDER BY id;

SELECT id FROM r4_t WHERE (isnan(dl + length(split_part('a,b', ',', 0))) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE CAST(concat(s, split_part('a,b', ',', 0)) AS DECIMAL(10,2)) <=> CAST(concat(s, split_part('a,b', ',', 0)) AS DECIMAL(10,2)) ORDER BY id;

SELECT id FROM r4_t WHERE CAST(concat(s, split_part('a,b', ',', 0)) AS DECIMAL(10,2)) > 0 AND NULL OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(s || CAST(CAST('x' AS INT) AS STRING) AS DECIMAL(10,2)) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (split_part('a,b', ',', 0) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST('x' AS INT) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((1 div 0) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (element_at(array(1, 2), 5) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (abs(-2147483648) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (to_date('x') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST('x' AS INT) IS NOT NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array(1)[5] IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (concat('a', split_part('a,b', ',', 0)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (length(split_part('a,b', ',', 0)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((CAST('12' AS INT) + 2147483647) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((2147483647 + 1) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE concat(s, CAST(split_part('a,b', ',', 0) IS NULL AS STRING)) <=> concat(s, CAST(split_part('a,b', ',', 0) IS NULL AS STRING)) ORDER BY id;

SELECT id FROM r4_t WHERE concat(s, CAST(CAST('x' AS INT) IS NULL AS STRING)) <=> concat(s, CAST(CAST('x' AS INT) IS NULL AS STRING)) ORDER BY id;

SELECT id FROM r4_t WHERE concat(s, CAST((2147483647 + 1) IS NULL AS STRING)) <=> concat(s, CAST((2147483647 + 1) IS NULL AS STRING)) ORDER BY id;

SELECT id FROM r4_t WHERE (CAST('2020-13-45' AS DATE) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(1e40 AS INT) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST('x' AS DOUBLE) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST('true1' AS BOOLEAN) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(NULL, length('a') > 0 OR split_part('a,b', ',', 0) = 'x') AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CASE WHEN length('a') = 2 OR split_part('a,b', ',', 0) = 'x' THEN true END AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CASE WHEN length('a') = 1 OR split_part('a,b', ',', 0) = 'x' THEN true END AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (if(length('a') = 1 AND NULL, split_part('a,b', ',', 0) = 'x', true) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nvl(NULL AND length('a') = 1, split_part('a,b', ',', 0) = 'x') AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(length('a') = 1 AND NULL, CAST('x' AS INT) > 0) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(9999999999999L AS TIMESTAMP) IS NULL AND NULL) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(300 AS TINYINT) AS k FROM r4_t) SELECT id FROM c WHERE (k IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (sequence(1, 5, 0) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (str_to_map('a:1,a:2') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (map(1, 1, 1, 2) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array_repeat('a', -1) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (regexp_extract('a', 'x', 3) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (format_string('%d', 'x') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (-(-2147483648) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((2147483647 * 2) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((9223372036854775807L + 1) IS NOT NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (date_add(DATE'2020-01-01', 2147483647) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(1.5 AS DECIMAL(1,1)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((1.0 / 0) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE ((5 % 0) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (pmod(5, 0) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array(1, 2)[5] IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (map(1, 2)[5] IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (to_binary('zz', 'hex') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (length(split_part('a,b', ',', 0)) + NULL > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST('x' AS INT) + NULL > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (upper(split_part('a,b', ',', 0)) = NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(id, length(split_part('a,b', ',', 0))) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(NULL, length(split_part('a,b', ',', 0))) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nvl(CAST(NULL AS INT), CAST('x' AS INT)) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT a.id FROM r4_t a JOIN r4_t b ON a.id = b.id AND (b.s = upper(split_part('a,b', ',', 0)) AND NULL OR b.id > 6) ORDER BY 1;

SELECT a.id FROM r4_t a JOIN r4_t b ON a.id = b.id AND (b.s = NULL OR b.id > 6) ORDER BY 1;

SELECT a.id FROM r4_t a LEFT JOIN r4_t b ON a.id = b.id AND (NULL OR b.id > CAST('x' AS INT)) ORDER BY 1;

SELECT id FROM r4_t WHERE (CAST(id AS TINYINT) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(1000 + id AS TINYINT) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(CAST(300 AS TINYINT) AS STRING) = s AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE nullif(s, split_part('a,b', ',', 0)) <=> nullif(s, split_part('a,b', ',', 0)) ORDER BY id;

SELECT id FROM r4_t WHERE (nullif(s, split_part('a,b', ',', 0)) = 'a' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE nvl2(s, split_part('a,b', ',', 0), vc) <=> nvl2(s, split_part('a,b', ',', 0), vc) ORDER BY id;

SELECT id FROM r4_t WHERE (nvl2(s, split_part('a,b', ',', 0), vc) = 'x' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE right(concat(s, split_part('a,b', ',', 0)), 2) <=> right(concat(s, split_part('a,b', ',', 0)), 2) ORDER BY id;

SELECT id FROM r4_t WHERE (right(concat(s, split_part('a,b', ',', 0)), 2) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (right(s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE nanvl(dl, CAST(split_part('a,b', ',', 0) AS DOUBLE)) <=> nanvl(dl, CAST(split_part('a,b', ',', 0) AS DOUBLE)) ORDER BY id;

SELECT id FROM r4_t WHERE ifnull(s, split_part('a,b', ',', 0)) <=> ifnull(s, split_part('a,b', ',', 0)) ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(s, upper(split_part('a,b', ',', 0))) = 'X' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nullif(id, CAST('x' AS INT)) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE nullif(id, CAST('x' AS INT)) <=> nullif(id, CAST('x' AS INT)) ORDER BY id;

SELECT id FROM r4_t WHERE (nvl2(dl, 1 div 0, id) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (right(s, CAST('x' AS INT)) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (if(b, CAST('q' AS INT), id) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CASE vc WHEN 'x' THEN element_at(array(1), 3) ELSE id END > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id, count(*) FROM r4_t GROUP BY id HAVING (nullif(count(*), CAST('x' AS INT)) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT a.id FROM r4_t a LEFT JOIN r4_t b ON a.id = b.id AND ((nullif(b.s, split_part('a,b', ',', 0)) = 'a' AND NULL) OR b.id > 6) ORDER BY 1;

SELECT id FROM r4_t WHERE EXISTS (SELECT 1 FROM r4_t u WHERE u.id = r4_t.id AND ((nvl2(u.s, split_part('a,b', ',', 0), u.vc) = 'x' AND NULL) OR u.id > 6)) ORDER BY id;

WITH c AS (SELECT id, nullif(s, split_part('a,b', ',', 0)) AS n FROM r4_t) SELECT id FROM c WHERE n <=> n ORDER BY id;

SELECT id FROM r4_t WHERE (date_format(DATE'2020-01-01', 'yyyyx') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (from_unixtime(1, 'yyyyx') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array_insert(array(1), 0, 2) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(CAST(300 AS BIGINT) AS SMALLINT) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(TIMESTAMP'2020-01-01 00:00:00' AS DATE) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (unhex('zz') IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (base64(CAST('a' AS BINARY)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (repeat('a', 2147483647) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (conv('zz', 99, 2) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (bround(2147483647, -1) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (round(2147483647, -1) IS NULL AND NULL) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, s FROM r4_t WHERE id > 0) SELECT id FROM c WHERE (right(s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id, count(*) FROM r4_t GROUP BY id, s HAVING (right(s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT a.id FROM r4_t a LEFT JOIN r4_t b ON a.id = b.id AND ((right(b.s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR b.id > 6) ORDER BY 1;

SELECT id FROM r4_t WHERE EXISTS (SELECT 1 FROM r4_t u WHERE u.id = r4_t.id AND ((right(u.s, CAST('x' AS INT)) = 'b' AND NULL) OR u.id > 6)) ORDER BY id;

SELECT id, right(s, length(split_part('a,b', ',', 0))) <=> right(s, length(split_part('a,b', ',', 0))) FROM r4_t ORDER BY id;

SELECT id FROM r4_t WHERE CASE WHEN (right(s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) THEN false ELSE id > 6 END ORDER BY id;

SELECT id FROM r4_t WHERE (left(s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array_contains(ai, length(split_part('a,b', ',', 0))) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (size(ai) > length(split_part('a,b', ',', 0)) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (lower(coalesce(s, vc)) = upper(split_part('a,b', ',', 0)) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nvl(s, 'q') = split_part('a,b', ',', 0) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(vc AS INT) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CAST(vc AS INT) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (try_cast(vc AS INT) > 0 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (substring(s, 1, 2) = 'a,' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array_join(ai, ',') = '1' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (concat_ws(',', s, vc) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(s, vc) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE coalesce(s, vc) <=> coalesce(s, vc) ORDER BY id;

SELECT id FROM r4_t WHERE (map_from_arrays(array(1, 1), array(id, 2)) IS NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE left(concat(s, split_part('a,b', ',', 0)), 2) <=> left(concat(s, split_part('a,b', ',', 0)), 2) ORDER BY id;

SELECT id FROM r4_t WHERE (substring(s, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (substr(s, 1, length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (substring_index(s, ',', length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nvl2(s, split_part('a,b', ',', 0), 'x') = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nullif(s, split_part('a,b', ',', 0)) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (decode(s, 'a', split_part('a,b', ',', 0), 'x') = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (ifnull(s, split_part('a,b', ',', 0)) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (regexp_substr(s, split_part('a,b', ',', 0)) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (lpad(s, length(split_part('a,b', ',', 0)), 'x') = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (overlay(s PLACING 'x' FROM length(split_part('a,b', ',', 0))) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (elt(2, s, split_part('a,b', ',', 0)) = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (try_element_at(ai, length(split_part('a,b', ',', 0))) = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (array_position(ai, length(split_part('a,b', ',', 0))) = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (nanvl(dl, length(split_part('a,b', ',', 0))) = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (CASE WHEN id > 0 THEN split_part('a,b', ',', 0) END = 'b' AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM r4_t WHERE (coalesce(s, split_part('a,b', ',', 0)) = 'b' AND NULL) OR id > 6 ORDER BY id;

-- ===== an And / Or whose operands all fold is computed from their values (DuckDB would evaluate every operand; final review) =====
SELECT id FROM rv_t WHERE ((length('a') = 1 OR CAST('x' AS INT) = 1) IS NOT NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE (CAST((length('a') = 1 OR CAST('x' AS INT) = 1) AS INT) + 1 = 2 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE ((length('a') = 1 OR split_part('a,b', ',', 0) = 'x') IS NOT NULL AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE (NOT (length('a') = 1 OR split_part('a,b', ',', 0) = 'x') AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE ((length('a') = 2 AND split_part('a,b', ',', 0) = 'x') = false AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE concat(s, string(NOT (length('a') = 1 OR split_part('a,b', ',', 0) = 'x'))) <=> concat(s, string(NOT (length('a') = 1 OR split_part('a,b', ',', 0) = 'x'))) ORDER BY id;

SELECT id FROM rv_t WHERE ((length('a') = 1 OR CAST('x' AS INT) = 1) AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE (NULL AND (length('a') = 1 OR CAST('x' AS INT) = 1)) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE ((length('a') = 1 OR CAST('x' AS INT) = 1) AND length('b') = 1 AND NULL) OR id > 6 ORDER BY id;

SELECT id FROM rv_t WHERE (array_union(array(CAST((length('a') = 1 OR split_part('a,b', ',', 0) = 'x') AS INT)), array(2)) = array(1, 2) AND NULL) OR id > 6 ORDER BY id;
