-- The dialect's own lambdas (array_max, array_min, array_distinct, sort_array, array_intersect / union / except ...) are
-- not Spark higher-order functions: Spark's NullPropagation and ConstantFolding fold those functions, so a NULL-intolerant
-- call over one that folds to NULL is NULL and its other arguments are never evaluated (differential seed 9156). A
-- user's higher-order function (transform, aggregate, ...) is never folded by Spark. A parquet table, not a VALUES list.

-- @setup
CREATE TABLE hnf_t (b BOOLEAN, s STRING, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO hnf_t VALUES (true, 'x', array(1, 2)), (false, 'y', array(3)), (true, NULL, NULL);

-- ===== a NULL-intolerant call over a dialect array function that folds to NULL =====
SELECT ascii(regexp_extract(s, '', 2)) + array_max(array_intersect(CAST(NULL AS ARRAY<INT>), ai)) FROM hnf_t;

SELECT b, min(ascii(regexp_extract(s, '', 2)) + array_max(array_intersect(CAST(NULL AS ARRAY<INT>), ai))) FILTER (WHERE b) FROM hnf_t GROUP BY b ORDER BY b;

SELECT ascii(regexp_extract(s, '', 2)) + array_min(array_except(CAST(NULL AS ARRAY<INT>), ai)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + sort_array(array_union(CAST(NULL AS ARRAY<INT>), ai))[0] FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + array_max(array_distinct(CAST(NULL AS ARRAY<INT>))) FROM hnf_t;

-- ===== a user's higher-order function: not folded by Spark =====
SELECT ascii(regexp_extract(s, '', 2)) + element_at(transform(CAST(NULL AS ARRAY<INT>), x -> x), 1) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(transform(CAST(NULL AS ARRAY<INT>), x -> x)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(transform(CAST(NULL AS ARRAY<INT>), (x, i) -> x + i)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + aggregate(CAST(NULL AS ARRAY<INT>), 0, (acc, x) -> acc + x) FROM hnf_t;

-- ===== the array functions over constants and columns (values unchanged) =====
SELECT array_max(array_distinct(array(3, 1, 3))), sort_array(array(2, 1)), array_max(array_intersect(array(1, 2), array(2))), array_min(array_except(array(5, 1), array(1)));

SELECT array_max(ai), array_min(ai), sort_array(ai), array_distinct(ai), array_intersect(ai, array(1, 3)) FROM hnf_t ORDER BY 1;

SELECT if(size(array_distinct(array(1))) > 5, -0.0D, 0.0D), if(array_max(array(1, 2)) > 5, -0.0D, 0.0D) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(filter(CAST(NULL AS ARRAY<INT>), x -> x > 0)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + if(exists(CAST(NULL AS ARRAY<INT>), x -> x > 0), 1, 2) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + if(forall(CAST(NULL AS ARRAY<INT>), x -> x > 0), 1, 2) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(array_sort(CAST(NULL AS ARRAY<INT>), (l, r) -> r - l)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + array_max(transform(CAST(NULL AS ARRAY<INT>), x -> x)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(transform(CAST(NULL AS ARRAY<ARRAY<INT>>), x -> array_max(x))) FROM hnf_t;

-- ===== a user's lambda variable may use the macros' parameter prefix: still the user's =====
SELECT ascii(regexp_extract(s, '', 2)) + size(transform(CAST(NULL AS ARRAY<INT>), __l_x -> __l_x)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(zip_with(CAST(NULL AS ARRAY<INT>), ai, (x, y) -> x)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + element_at(zip_with(CAST(NULL AS ARRAY<INT>), ai, (x, y) -> x), 1) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(map_filter(CAST(NULL AS MAP<INT, INT>), (k, v) -> v > 0)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(transform_values(CAST(NULL AS MAP<INT, INT>), (k, v) -> v)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(transform_keys(CAST(NULL AS MAP<INT, INT>), (k, v) -> k)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(map_zip_with(CAST(NULL AS MAP<INT, INT>), map(1, size(ai)), (k, v1, v2) -> v2)) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(arrays_zip(CAST(NULL AS ARRAY<INT>), ai)) FROM hnf_t;

-- ===== the guarded functions: NULL row by row =====
SELECT zip_with(CAST(NULL AS ARRAY<INT>), ai, (x, y) -> x), arrays_zip(ai, CAST(NULL AS ARRAY<INT>)), map_filter(CAST(NULL AS MAP<INT, INT>), (k, v) -> v > 0), size(zip_with(ai, ai, (x, y) -> x + y)) FROM hnf_t ORDER BY 4;

SELECT transform(array(named_struct('a', 1)), __L_s -> __l_S.a + size(filter(ai, __l_x -> __l_x > __L_S.a))) FROM hnf_t ORDER BY 1;

-- ===== macros Spark implements as higher-order functions: ArrayCompact (ArrayFilter), ArraySort's default comparator =====
SELECT ascii(regexp_extract(s, '', 2)) + element_at(array_compact(CAST(NULL AS ARRAY<INT>)), 1) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + element_at(array_sort(CAST(NULL AS ARRAY<INT>)), 1) FROM hnf_t;

SELECT array_compact(ai), array_sort(ai), array_compact(array(1, NULL)), array_sort(array(3, NULL, 1)), array_compact(CAST(NULL AS ARRAY<INT>)) IS NULL FROM hnf_t ORDER BY 1;

-- ===== IsNull of a map built from entries over non-nullable inputs: false before ConstantFolding (NullPropagation), so
-- a duplicate key is never raised; the dialect's str_to_map is no higher-order function, its fold is nullability's =====
SELECT b FROM hnf_t WHERE (str_to_map('a:1,a:2') IS NULL AND NULL) OR b ORDER BY b;

SELECT b FROM hnf_t WHERE (str_to_map('a:1,a:2', ',', ':') IS NULL AND NULL) OR b ORDER BY b;

SELECT b FROM hnf_t WHERE (map_from_entries(array(struct('a', 1), struct('a', 2))) IS NULL AND NULL) OR b ORDER BY b;

SELECT b FROM hnf_t WHERE (map_concat(map('a', 1), map('a', 2)) IS NULL AND NULL) OR b ORDER BY b;

SELECT str_to_map('a:1,a:2') IS NULL, map_from_entries(array(struct('a', 1), struct('a', 2))) IS NOT NULL FROM hnf_t;

SELECT str_to_map(s) IS NULL, map_from_entries(array(struct('a', 1), NULL)) IS NULL FROM hnf_t ORDER BY 1;

-- ===== MapConcat is never folded, not even over literals (live: its optimized plan keeps map_concat(null, ...)) =====
SELECT ascii(regexp_extract(s, '', 2)) + element_at(map_concat(CAST(NULL AS MAP<INT, INT>), map(1, 1)), 1) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + element_at(map_concat(map(1, 1), CAST(NULL AS MAP<INT, INT>)), 1) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + element_at(map_concat(CAST(NULL AS MAP<INT, INT>), CAST(NULL AS MAP<INT, INT>)), 1) FROM hnf_t;

SELECT ascii(regexp_extract(s, '', 2)) + size(map_concat(CAST(NULL AS MAP<INT, INT>), map(1, 1))) FROM hnf_t;

SELECT map_concat(CAST(NULL AS MAP<INT, INT>), map(1, 1)), map_concat(map(1, 1), map(2, 2)), map_concat(map(1, 1), map(1, 2)) IS NULL FROM hnf_t;

-- ===== never folded: no error of its own over no rows; a conditional over one keeps its condition =====
SELECT map_concat(map(1, 1), map(1, 2)) FROM hnf_t WHERE false;

SELECT map_concat(map(1, 1), map(1, 2)) FROM hnf_t WHERE s = 'none';

SELECT if(ascii(regexp_extract(s, '', 2)) > 0, map_concat(CAST(NULL AS MAP<INT, INT>), map(1, 1)), NULL) FROM hnf_t;

SELECT CASE WHEN ascii(regexp_extract(s, '', 2)) > 0 THEN map_concat(CAST(NULL AS MAP<INT, INT>), map(1, 1)) END FROM hnf_t;

SELECT if(ascii(regexp_extract(s, '', 2)) > 0, transform(CAST(NULL AS ARRAY<INT>), x -> x), NULL) FROM hnf_t;

SELECT array_sort(array(3, 1, 2)), array_compact(array(1, NULL)) FROM hnf_t WHERE false;

-- ===== a never-folded call is no fold failure for the rewrites that remove it (ReplaceNullWithFalseInPredicate,
-- SimplifyBinaryComparison): its duplicate key is raised per row only =====
SELECT b FROM hnf_t WHERE (size(map_concat(map(1, 1), map(1, 2))) > 0 AND NULL) OR b ORDER BY b;

SELECT b FROM hnf_t WHERE element_at(map_concat(map(1, 1), map(1, 2)), 1) = 1 AND NULL OR b ORDER BY b;

SELECT b FROM hnf_t WHERE size(map_concat(map(1, 1), map(1, 2))) = size(map_concat(map(1, 1), map(1, 2))) OR b ORDER BY b;
