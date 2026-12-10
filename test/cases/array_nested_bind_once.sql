-- array_insert / array_union / array_intersect / array_except / arrays_overlap whose array argument nests another of
-- them over a column bind that array once (src/spark_semantics.cpp ShareNestedArrayInsert): the macros read their
-- array several times, so nesting planned 10^depth copies (conf fuzz seed 9153, slow_parse: 3.9s). Results, laziness
-- (the position, the value and the second array only where the array is not NULL) and the folds of a constant nested
-- call are unchanged. A parquet table, not a VALUES list: Spark evaluates a plan over a LocalRelation early
-- (ConvertToLocalRelation).

-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE anb_t (id INT, ai ARRAY<INT>, bi BIGINT, k INT, s STRING) USING parquet;

-- @setup
INSERT INTO anb_t VALUES (1, array(1, 2), 7, 0, 'x'), (2, NULL, 1, 0, '1'), (3, array(3), NULL, 2, NULL);

-- @setup
CREATE TABLE anb_n (aa ARRAY<ARRAY<INT>>, sa ARRAY<STRING>) USING parquet;

-- @setup
INSERT INTO anb_n VALUES (array(array(1)), array('x'));

-- ===== the seed 9153 shape and deeper nesting =====
SELECT id, arrays_overlap(array_intersect(array_insert(array_insert(ai, 3, bi), 1, 5S), array()), ai)
FROM anb_t ORDER BY id;

SELECT id, array_insert(array_insert(array_insert(array_insert(ai, 1, 9), 2, 8), -1, 7), -5, 6) FROM anb_t ORDER BY id;

SELECT id, array_except(array_intersect(ai, array(1, 3)), array(3)), arrays_overlap(array_union(ai, array(9)), array(9))
FROM anb_t ORDER BY id;

SELECT id, array_union(array_union(array_union(ai, array(1)), array(2)), array(3)) FROM anb_t ORDER BY id;

-- ===== the position, the value and the second array only where the array is not NULL =====
SELECT id, array_insert(array_insert(ai, 1, 9), 1, 10 div k) FROM anb_t WHERE ai IS NULL ORDER BY id;

SELECT id, array_insert(array_insert(ai, 1, 9), element_at(array(1), k + 5), 1) FROM anb_t WHERE ai IS NULL ORDER BY id;

SELECT id, array_union(array_insert(ai, 1, 9), array(10 div k)) FROM anb_t WHERE ai IS NULL ORDER BY id;

SELECT id, array_insert(array_insert(ai, 1, 9), 0, 1) FROM anb_t WHERE ai IS NULL ORDER BY id;

SELECT id, array_insert(array_insert(ai, 1, 9), 0, 1) FROM anb_t ORDER BY id;

-- ===== a constant nested call still folds =====
SELECT count(array_insert(array_insert(array(1), 1, 2), 0, 1));

SELECT array_insert(array_insert(array(1), 1, 2), 0, 1) IS NULL;

SELECT id, if(id > 0, array_insert(array_insert(array(1), 1, 2), 1, 3), array(3, 2, 1)) FROM anb_t ORDER BY id;

-- ===== SimplifyConditionals' equal branches drop a nested operand that would raise =====
SELECT id FROM anb_t
WHERE CASE array_min(array_insert(array_insert(array(1, 2, 3), 1, k), 0, k)) WHEN 5S THEN id > 1 ELSE id > 1 END
ORDER BY id;

SELECT id, array_insert(array_insert(ai, 1, 9), 1, rand(1)) IS NOT NULL FROM anb_t ORDER BY id;

-- ===== nullability folds of a nested call over a column (ArrayInsert is nullable only as its children are) =====
SELECT id, array_insert(array_insert(array(id), 1, 1), 0, 5) IS NULL FROM anb_t ORDER BY id;

SELECT count(array_insert(array_insert(array(id), 1, 1), 0, 5)) FROM anb_t;

-- ===== a subquery in another argument keeps the macro; a GROUP BY copy still matches; a user lambda's names =====
SELECT id, array_insert(array_insert(ai, 1, 1), 1, (SELECT max(id) FROM anb_t)) FROM anb_t ORDER BY id;

SELECT array_insert(array_insert(ai, 1, 1), 1, 2) AS r FROM anb_t GROUP BY array_insert(array_insert(ai, 1, 1), 1, 2)
ORDER BY r;

SELECT id, transform(array(1), __spark_ia0 -> array_insert(array_insert(ai, 1, 1), 1, __spark_ia0 + 100)) FROM anb_t
ORDER BY id;

SELECT transform(array(1), x -> array_insert(array_insert(ai, 1, 1), 1, 2)) AS r FROM anb_t
GROUP BY array_insert(array_insert(ai, 1, 1), 1, 2) ORDER BY r;

-- a nested call past the size limit is not nullable over non-nullable inputs either (NullPropagation folds IS NULL)
SELECT id, array_insert(array_insert(array(id), 1, 1), 2147483647, 5) IS NULL FROM anb_t ORDER BY id;

-- ===== type errors of a nested call over columns: the analysis errors of the plain call (spark_strict's classes) =====
SELECT array_insert(array_insert(ai, 1, 2), 1, s) FROM anb_t;

SELECT array_insert(array_insert(aa, 1, 2), 1, sa) FROM anb_n;

SELECT array_insert(array_insert(ai, 1, 2), 'x', 3) FROM anb_t;

SELECT array_union(array_insert(ai, 1, 2), s) FROM anb_t;

SELECT arrays_overlap(array_intersect(ai, ai), s) FROM anb_t;

-- ===== the dialect's raise inside the shared body is a run-time check, not a fold failure (SimplifyBinaryComparison:
-- e <=> e of a deterministic e is true; a NOT IN with a NULL is never true) =====
SELECT id FROM anb_t WHERE array_insert(array_insert(ai, 3, bi), 0, 5) <=> array_insert(array_insert(ai, 3, bi), 0, 5)
ORDER BY id;

SELECT id FROM anb_t
WHERE array_insert(array_insert(ai, 3, bi), 2147483640, 5) <=> array_insert(array_insert(ai, 3, bi), 2147483640, 5)
ORDER BY id;

SELECT id, CASE WHEN s NOT IN ('a', NULL) THEN array_insert(array_insert(ai, 1, 9), 0, 1) END FROM anb_t ORDER BY id;
