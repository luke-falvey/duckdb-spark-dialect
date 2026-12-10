-- conf fuzz seed 9166 (ANSI), over tables. Each is Spark folding a test on an expression's nullability or type before
-- the expression is evaluated (live 3.5.10):
-- #1: NullPropagation folds IsNotNull(reverse(array(NULL)[5])) to true under ANSI (GetArrayItem over CreateArray at a
-- literal index out of range is not nullable, computeNullabilityFromArray; Reverse.nullable is its child's), also
-- under the dialect's ANSI rewrites of constant array items, which run before it
-- #2: a string compared with a VOID operand (element_at(array(), -1), raise_error, ...): type coercion replaces the
-- VOID side by a NULL literal, never evaluated, in both modes (an INT or DATE side casts it and raises)
-- #5: the alias of such a not-nullable item is a not-nullable attribute: y IS NULL through a subquery / CTE is false
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cf66_t (id INT, k INT, i INT, s STRING, s2 STRING, g STRING, vc STRING, dt DATE) USING parquet;

-- @setup
INSERT INTO cf66_t VALUES (1, 1, 5, 'a', 'x', 'g1', 'v1', DATE '2024-01-01'), (2, NULL, -3, NULL, NULL, NULL, NULL, NULL), (7, 4, 0, '', 'y', 'g2', '', DATE '2024-03-01'), (9, 10, 2, 'b', 'z', '', 'w', NULL);

SELECT id, nvl2(reverse(array(NULL)[5]), '', k || CASE WHEN i > 0 THEN 0 WHEN i < 0 THEN vc ELSE NULL END) FROM cf66_t ORDER BY id;

SELECT id, nvl2(reverse(array(NULL)[5]), '', k || vc) FROM cf66_t ORDER BY id;

SELECT id, if(reverse(array(NULL)[5]) IS NULL, vc, 'a') FROM cf66_t ORDER BY id;

SELECT id, if(upper(CAST(array(NULL)[5] AS STRING)) IS NULL, vc, 'a') FROM cf66_t ORDER BY id;

SELECT id, nvl2(array(NULL)[5], 'a', vc) FROM cf66_t ORDER BY id;

SELECT id FROM cf66_t WHERE '' >= element_at(array(), -1);

SELECT id FROM cf66_t WHERE s >= element_at(array(), -1);

SELECT id FROM cf66_t WHERE element_at(array(), -1) < '';

SELECT id, s = element_at(array(), -1) AS c1, '' <=> element_at(array(), -1) AS c2 FROM cf66_t ORDER BY id;

SELECT id FROM cf66_t WHERE '' >= array()[3];

SELECT id FROM cf66_t WHERE '' >= raise_error('boom');

SELECT id FROM cf66_t WHERE i >= element_at(array(), -1);

SELECT id FROM cf66_t WHERE dt >= element_at(array(), -1);

SELECT id FROM cf66_t WHERE element_at(array(), -1) > 0;

SELECT id FROM cf66_t WHERE '' IN (element_at(array(), -1));

WITH c AS (SELECT id, k, g, i k2, array(s2, 0 || g)[3] y FROM cf66_t) SELECT id FROM c WHERE y IS NULL OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, array(s2, g)[3] y FROM cf66_t) WHERE y IS NULL ORDER BY id;

SELECT id, y IS NULL, y FROM (SELECT id, array(s2, g)[3] y FROM cf66_t) ORDER BY id;

SELECT id FROM (SELECT id, array(s2, g)[1] y FROM cf66_t) WHERE y IS NULL ORDER BY id;

WITH c AS (SELECT id, format_string('%s', a[-1]) AS y FROM (SELECT id, array_remove(array(CAST(id AS STRING)), CAST(id AS STRING)) AS a FROM cf66_t)) SELECT id FROM c WHERE y IS NULL OR id > 5 ORDER BY id;
