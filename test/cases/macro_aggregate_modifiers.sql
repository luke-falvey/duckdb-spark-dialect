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
