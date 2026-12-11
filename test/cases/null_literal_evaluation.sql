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
