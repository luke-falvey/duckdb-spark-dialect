-- A NULL literal input next to a failing one. NullIntolerant calls (ArrayRemove, ArrayMax, BinaryArithmetic) fold to
-- NULL through NullPropagation before anything is evaluated. ArraysZip, MapConcat and the HOFs (zip_with,
-- map_zip_with) evaluate their inputs left to right and stop at the first NULL, so a failing input left of the NULL
-- literal raises and one right of it does not. ArrayRepeat evaluates both inputs. Live 3.5.10, parquet tables;
-- tables fuzz seeds 9176 / 9179.

-- @setup
CREATE TABLE nle (id INT, ai ARRAY<INT>, k INT, s2 STRING, m MAP<STRING, INT>) USING parquet;

-- @setup
INSERT INTO nle VALUES (1, array(1, 2), 1, 'a1', map('a', 1)), (2, NULL, NULL, NULL, NULL), (3, array(), 2, '7', map());

SELECT id, CAST(regexp_extract(s2, 1, -1) AS SMALLINT) * array_max(array_remove(CAST(NULL AS ARRAY<INT>), ~k)) FROM nle ORDER BY id;

SELECT id, array_remove(CAST(NULL AS ARRAY<INT>), k), array_remove(ai, k), array_remove(ai, CAST(NULL AS INT)) FROM nle ORDER BY id;

SELECT array_repeat(element_at(ai, 0), CAST(NULL AS INT)) FROM nle;

SELECT id, array_repeat(element_at(ai, 1), CAST(NULL AS INT)) FROM nle ORDER BY id;

SELECT arrays_zip(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM nle;

SELECT id, arrays_zip(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0)) FROM nle ORDER BY id;

SELECT map_concat(map_from_arrays(array_insert(ai, 0, 0), ai), CAST(NULL AS MAP<INT, INT>)) FROM nle;

SELECT id, map_concat(CAST(NULL AS MAP<INT, INT>), map_from_arrays(array_insert(ai, 0, 0), ai)) FROM nle ORDER BY id;

SELECT zip_with(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>), (x, y) -> x) FROM nle;

SELECT id, zip_with(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0), (x, y) -> x) FROM nle ORDER BY id;

SELECT map_zip_with(map_from_arrays(array_insert(ai, 0, 0), ai), CAST(NULL AS MAP<INT, INT>), (k, x, y) -> x) FROM nle;

SELECT id, zip_with(ai, ai, (x, y) -> x + y), arrays_zip(ai, array(5)), map_concat(m, map('z', 9)), array_repeat(k, 2) FROM nle ORDER BY id;

SELECT id, zip_with(ai, CAST(NULL AS ARRAY<INT>), (x, y) -> x), arrays_zip(ai, CAST(NULL AS ARRAY<INT>)), map_concat(m, CAST(NULL AS MAP<STRING, INT>)), array_repeat(k, CAST(NULL AS INT)) FROM nle ORDER BY id;

-- ArraysOverlap / ArrayUnion / ArrayExcept with a NULL literal input inside a lambda body (NullPropagation folds it
-- there too), and with a call ConstantFolding makes a NULL literal (array_insert of a NULL array)
SELECT id, transform(array(1), x -> arrays_overlap(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>))) FROM nle ORDER BY id;

SELECT id, transform(array(1), x -> array_union(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0))) FROM nle ORDER BY id;

SELECT id, transform(array(1), x -> arrays_overlap(ai, CAST(NULL AS ARRAY<INT>))), transform(array(1), x -> array_except(ai, array(x))) FROM nle ORDER BY id;

SELECT transform(array(1), x -> arrays_overlap(array_insert(a, 0, 0), CAST(NULL AS ARRAY<INT>))) FROM VALUES (array(1)) AS v(a);

SELECT id, array_union(array_insert(ai, 0, 0), array_insert(CAST(NULL AS ARRAY<INT>), 1, 1)) FROM nle ORDER BY id;

SELECT id, array_except(array_insert(ai, 1, 9), array_insert(CAST(NULL AS ARRAY<INT>), 1, 1)), array_intersect(ai, array_insert(ai, 1, 1)) FROM nle ORDER BY id;

-- several inputs before the NULL literal, left to right up to the first NULL one
SELECT id, arrays_zip(ai, array_insert(array(1), 0, id), CAST(NULL AS ARRAY<INT>)) FROM nle WHERE ai IS NULL ORDER BY id;

SELECT id, arrays_zip(ai, array_insert(array(1), 0, id), CAST(NULL AS ARRAY<INT>)) FROM nle WHERE ai IS NOT NULL ORDER BY id;

SELECT id, map_concat(m, map_from_arrays(array_insert(array(s2), 0, 'a'), ai), CAST(NULL AS MAP<STRING, INT>)) FROM nle WHERE m IS NULL ORDER BY id;

SELECT id, map_concat(m, map_from_arrays(array_insert(array(s2), 0, 'a'), ai), CAST(NULL AS MAP<STRING, INT>)) FROM nle WHERE m IS NOT NULL ORDER BY id;
