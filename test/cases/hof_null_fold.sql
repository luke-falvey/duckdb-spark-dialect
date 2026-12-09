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
