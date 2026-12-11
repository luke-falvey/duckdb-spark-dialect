-- Spark's NullPropagation folds IsNull / IsNotNull of an expression it declares not nullable, in a WHERE or a
-- projection too, before anything is evaluated (array / struct / named_struct / map constructors; coalesce with a
-- non-nullable argument; map_from_arrays, sort_array, array_sort and size over non-nullable arrays), so a raising
-- argument under it never runs; a nullable one (a column, CAST(s AS INT) itself) is evaluated. Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE ntf_t (g INT, s STRING, z INT, x INT, arr ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO ntf_t VALUES (1, 'abc', 0, 1, array(1)), (1, 'xyz', 0, NULL, NULL), (2, 'q', 0, 2, array(2));

SELECT g FROM ntf_t WHERE array(CAST(s AS INT)) IS NULL ORDER BY g;

SELECT g FROM ntf_t WHERE array(CAST(s AS INT)) IS NOT NULL ORDER BY g;

SELECT g FROM ntf_t WHERE struct(1 div z) IS NULL ORDER BY g;

SELECT g FROM ntf_t WHERE named_struct('a', 1 div z) IS NOT NULL ORDER BY g;

SELECT g FROM ntf_t WHERE map(1, CAST(s AS INT)) IS NULL ORDER BY g;

SELECT array(CAST(s AS INT)) IS NOT NULL FROM ntf_t ORDER BY g;

SELECT struct(1 div z) IS NULL, array(CAST(s AS INT)) IS NULL FROM ntf_t ORDER BY g;

SELECT coalesce(CAST(s AS INT), 0) IS NULL FROM ntf_t ORDER BY g;

SELECT g FROM ntf_t WHERE map_from_arrays(array(x), array(CAST(s AS INT))) IS NOT NULL ORDER BY g;

SELECT g FROM ntf_t WHERE size(array(CAST(s AS INT))) IS NULL ORDER BY g;

SELECT g FROM ntf_t WHERE sort_array(array(CAST(s AS INT))) IS NOT NULL ORDER BY g;

SELECT g FROM ntf_t WHERE array_sort(array(1 div z)) IS NULL ORDER BY g;

SELECT g FROM ntf_t WHERE NOT (array(CAST(s AS INT)) IS NULL) ORDER BY g;

SELECT g FROM ntf_t WHERE coalesce(array(CAST(s AS INT)) IS NULL, true) ORDER BY g;

SELECT g FROM ntf_t WHERE array(CAST(s AS INT)) IS NULL OR g > 1 ORDER BY g;

SELECT g FROM ntf_t WHERE array_sort(arr) IS NULL ORDER BY g;

SELECT g FROM ntf_t WHERE CAST(s AS INT) IS NULL ORDER BY g;

