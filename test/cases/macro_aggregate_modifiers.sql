-- @exact
-- Aggregates the dialect defines as macros, with DISTINCT, FILTER and OVER (phase 6 sweep).

SELECT any_value(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT any_value(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, any_value(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT any_value(DISTINCT x, true) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT any_value(x, true) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, any_value(x, true) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT first(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT first(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, first(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT first(DISTINCT x, true) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT first(x, true) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, first(x, true) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT first_value(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT first_value(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, first_value(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT first_value(DISTINCT x, true) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT first_value(x, true) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, first_value(x, true) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT last(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT last(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, last(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT last(DISTINCT x, true) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT last(x, true) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, last(x, true) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT last_value(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT last_value(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, last_value(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT last_value(DISTINCT x, true) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT last_value(x, true) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, last_value(x, true) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT array_sort(array_agg(DISTINCT x)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT array_sort(array_agg(x) FILTER (WHERE y > 10)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT array_sort(collect_list(DISTINCT x)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT array_sort(collect_list(x) FILTER (WHERE y > 10)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT bool_and(DISTINCT b) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT bool_and(b) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, bool_and(b) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT bool_or(DISTINCT b) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT bool_or(b) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, bool_or(b) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT count_if(DISTINCT b) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT count_if(b) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, count_if(b) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT regr_count(DISTINCT y, x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT regr_count(y, x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, regr_count(y, x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT try_sum(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT try_sum(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, try_sum(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT try_avg(DISTINCT x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT try_avg(x) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, try_avg(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT histogram_numeric(DISTINCT x, 3) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT histogram_numeric(x, 3) FILTER (WHERE y > 10) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT hll_sketch_estimate(hll_sketch_agg(DISTINCT x)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT hll_sketch_estimate(hll_sketch_agg(x) FILTER (WHERE y > 10)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT hex(bitmap_construct_agg(DISTINCT bitmap_bit_position(x))) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT hex(bitmap_construct_agg(bitmap_bit_position(x)) FILTER (WHERE y > 10)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT hex(count_min_sketch(DISTINCT x, 0.5D, 0.5D, 1)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT hex(count_min_sketch(x, 0.5D, 0.5D, 1) FILTER (WHERE y > 10)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g));

SELECT g, y, array_sort(collect_list(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT g, y, array_sort(array_agg(x) OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT g, y, first_value(x) IGNORE NULLS OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT g, y, last(x) IGNORE NULLS OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;

SELECT g, first(DISTINCT x) FILTER (WHERE y > 10), count_if(DISTINCT b) FILTER (WHERE x > 1), last(x, true) FILTER (WHERE b) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) GROUP BY g ORDER BY g;

SELECT count(DISTINCT x), first(DISTINCT x, true) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) HAVING bool_or(DISTINCT b) FILTER (WHERE y > 20);

-- a long argument (the IGNORE NULLS of the call is found past 512 tokens)
SELECT g, y, first_value(CASE WHEN x = 0 THEN 0 WHEN x = 1 THEN 1 WHEN x = 2 THEN 2 WHEN x = 3 THEN 3 WHEN x = 4 THEN 4 WHEN x = 5 THEN 5 WHEN x = 6 THEN 6 WHEN x = 7 THEN 7 WHEN x = 8 THEN 8 WHEN x = 9 THEN 9 WHEN x = 10 THEN 10 WHEN x = 11 THEN 11 WHEN x = 12 THEN 12 WHEN x = 13 THEN 13 WHEN x = 14 THEN 14 WHEN x = 15 THEN 15 WHEN x = 16 THEN 16 WHEN x = 17 THEN 17 WHEN x = 18 THEN 18 WHEN x = 19 THEN 19 WHEN x = 20 THEN 20 WHEN x = 21 THEN 21 WHEN x = 22 THEN 22 WHEN x = 23 THEN 23 WHEN x = 24 THEN 24 WHEN x = 25 THEN 25 WHEN x = 26 THEN 26 WHEN x = 27 THEN 27 WHEN x = 28 THEN 28 WHEN x = 29 THEN 29 WHEN x = 30 THEN 30 WHEN x = 31 THEN 31 WHEN x = 32 THEN 32 WHEN x = 33 THEN 33 WHEN x = 34 THEN 34 WHEN x = 35 THEN 35 WHEN x = 36 THEN 36 WHEN x = 37 THEN 37 WHEN x = 38 THEN 38 WHEN x = 39 THEN 39 WHEN x = 40 THEN 40 WHEN x = 41 THEN 41 WHEN x = 42 THEN 42 WHEN x = 43 THEN 43 WHEN x = 44 THEN 44 WHEN x = 45 THEN 45 WHEN x = 46 THEN 46 WHEN x = 47 THEN 47 WHEN x = 48 THEN 48 WHEN x = 49 THEN 49 WHEN x = 50 THEN 50 WHEN x = 51 THEN 51 WHEN x = 52 THEN 52 WHEN x = 53 THEN 53 WHEN x = 54 THEN 54 WHEN x = 55 THEN 55 WHEN x = 56 THEN 56 WHEN x = 57 THEN 57 WHEN x = 58 THEN 58 WHEN x = 59 THEN 59 WHEN x = 60 THEN 60 WHEN x = 61 THEN 61 WHEN x = 62 THEN 62 WHEN x = 63 THEN 63 WHEN x = 64 THEN 64 WHEN x = 65 THEN 65 WHEN x = 66 THEN 66 WHEN x = 67 THEN 67 WHEN x = 68 THEN 68 WHEN x = 69 THEN 69 WHEN x = 70 THEN 70 WHEN x = 71 THEN 71 WHEN x = 72 THEN 72 WHEN x = 73 THEN 73 WHEN x = 74 THEN 74 WHEN x = 75 THEN 75 WHEN x = 76 THEN 76 WHEN x = 77 THEN 77 WHEN x = 78 THEN 78 WHEN x = 79 THEN 79 WHEN x = 80 THEN 80 WHEN x = 81 THEN 81 WHEN x = 82 THEN 82 WHEN x = 83 THEN 83 WHEN x = 84 THEN 84 WHEN x = 85 THEN 85 WHEN x = 86 THEN 86 WHEN x = 87 THEN 87 WHEN x = 88 THEN 88 WHEN x = 89 THEN 89 WHEN x = 90 THEN 90 WHEN x = 91 THEN 91 WHEN x = 92 THEN 92 WHEN x = 93 THEN 93 WHEN x = 94 THEN 94 WHEN x = 95 THEN 95 WHEN x = 96 THEN 96 WHEN x = 97 THEN 97 WHEN x = 98 THEN 98 WHEN x = 99 THEN 99 WHEN x = 100 THEN 100 WHEN x = 101 THEN 101 WHEN x = 102 THEN 102 WHEN x = 103 THEN 103 WHEN x = 104 THEN 104 WHEN x = 105 THEN 105 WHEN x = 106 THEN 106 WHEN x = 107 THEN 107 WHEN x = 108 THEN 108 WHEN x = 109 THEN 109 WHEN x = 110 THEN 110 WHEN x = 111 THEN 111 WHEN x = 112 THEN 112 WHEN x = 113 THEN 113 WHEN x = 114 THEN 114 WHEN x = 115 THEN 115 WHEN x = 116 THEN 116 WHEN x = 117 THEN 117 WHEN x = 118 THEN 118 WHEN x = 119 THEN 119 WHEN x = 120 THEN 120 WHEN x = 121 THEN 121 WHEN x = 122 THEN 122 WHEN x = 123 THEN 123 WHEN x = 124 THEN 124 WHEN x = 125 THEN 125 WHEN x = 126 THEN 126 WHEN x = 127 THEN 127 WHEN x = 128 THEN 128 WHEN x = 129 THEN 129 WHEN x = 130 THEN 130 WHEN x = 131 THEN 131 WHEN x = 132 THEN 132 WHEN x = 133 THEN 133 WHEN x = 134 THEN 134 WHEN x = 135 THEN 135 WHEN x = 136 THEN 136 WHEN x = 137 THEN 137 WHEN x = 138 THEN 138 WHEN x = 139 THEN 139 WHEN x = 140 THEN 140 WHEN x = 141 THEN 141 WHEN x = 142 THEN 142 WHEN x = 143 THEN 143 WHEN x = 144 THEN 144 WHEN x = 145 THEN 145 WHEN x = 146 THEN 146 WHEN x = 147 THEN 147 WHEN x = 148 THEN 148 WHEN x = 149 THEN 149 END) IGNORE NULLS OVER (PARTITION BY g ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, true, 10, 'a'), (1, false, 10, 'b'), (2, CAST(NULL AS BOOLEAN), 20, 'a'), (CAST(NULL AS INT), true, 30, 'b'), (3, true, 30, 'a') AS t(x, b, y, g)) ORDER BY g, y;
