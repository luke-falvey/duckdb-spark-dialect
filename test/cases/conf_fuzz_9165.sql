-- conf fuzz seed 9165, over tables.
-- #1 / #4: Spark's NullPropagation folds IsNull / IsNotNull of an expression it declares not nullable (collect_set /
-- collect_list / count, array(...) / struct(...) / map(...), coalesce with a non-NULL fallback, and array_sort /
-- sort_array / size over those) to false / true; PruneFilters then drops the Filter (Filter false: an empty relation,
-- the aggregate never computed) and ColumnPruning the unused aggregate, so its raising argument is never evaluated.
-- A nullable aggregate (max) is evaluated, and so is one the select list reads.
-- #3: timestamp_millis multiplies by 1000 with Math.multiplyExact ("long overflow", with or without ANSI), and a
-- comparison's right side (x div hour(timestamp_millis(bi))) runs only where its left side is not NULL.
-- Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cf65_t (g INT, s STRING, z INT, k INT, bi BIGINT, st STRUCT<a: INT>, dg STRING) USING parquet;

-- @setup
INSERT INTO cf65_t VALUES (1, 'abc', 0, 1, 0, named_struct('a', 1), 'ab'), (1, 'xyz', 0, 2, 9223372036854775807, NULL, 'cd'), (2, 'q', 0, 3, -9223372036854775808, NULL, 'e');

SELECT g FROM cf65_t GROUP BY g HAVING array_sort(collect_set(CAST(s AS INT))) IS NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING array_sort(collect_set(CAST(s AS INT))) IS NOT NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING array_sort(collect_set(k div z)) IS NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING sort_array(collect_list(CAST(s AS INT))) IS NOT NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING size(collect_list(CAST(s AS INT))) IS NOT NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING array(max(CAST(s AS INT))) IS NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING struct(max(k div z)) IS NOT NULL ORDER BY g;

SELECT g FROM cf65_t GROUP BY g HAVING map(1, max(CAST(s AS INT))) IS NOT NULL ORDER BY g;

-- a nullable aggregate is evaluated; so is the select list's
SELECT g FROM cf65_t GROUP BY g HAVING max(CAST(s AS INT)) IS NOT NULL ORDER BY g;

SELECT g, collect_set(CAST(s AS INT)) FROM cf65_t GROUP BY g HAVING collect_set(CAST(s AS INT)) IS NOT NULL ORDER BY g;

SELECT g, collect_set(CAST(s AS INT)) FROM cf65_t GROUP BY g HAVING collect_set(CAST(s AS INT)) IS NULL ORDER BY g;

-- #3
SELECT g, k ^ st.a <= length(dg) div hour(timestamp_millis(bi)) FROM cf65_t ORDER BY g, k;

SELECT g, CAST(timestamp_millis(bi) AS STRING) FROM cf65_t ORDER BY g, k;

SELECT g, CAST(timestamp_seconds(bi) AS STRING) FROM cf65_t ORDER BY g, k;

SELECT g, k ^ st.a <= bit_length(dg) div hour(timestamp_millis(bi)) FROM cf65_t ORDER BY g, k;
