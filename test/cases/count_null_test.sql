-- count(...) / count_if(...) / count(*) are never NULL: NullPropagation folds `count(...) IS [NOT] NULL` to a constant
-- before the aggregate runs, so its argument is never evaluated (HAVING count_if(exists(slice(ai, 3, -1), ...)) IS NOT
-- NULL keeps the groups instead of slice's error, differential seed 9002). Other uses and other aggregates evaluate it.

SELECT g FROM VALUES ('x', array(1, 2, 3)), ('y', array(4)), ('x', CAST(NULL AS ARRAY<INT>)) AS v(g, ai) GROUP BY g HAVING count_if(exists(slice(ai, 3, -1), x -> x > 1)) IS NOT NULL ORDER BY g;

SELECT g FROM VALUES ('x', array(1, 2, 3)), ('y', array(4)) AS v(g, ai) GROUP BY g HAVING count_if(exists(slice(ai, 3, -1), x -> x > 1)) IS NULL ORDER BY g;

SELECT g, count(slice(ai, 3, -1)) IS NULL, count_if(size(slice(ai, 3, -1)) > 0) IS NOT NULL, count(*) IS NULL FROM VALUES ('x', array(1, 2, 3)), ('y', array(4)) AS v(g, ai) GROUP BY g ORDER BY g;

SELECT count(slice(ai, 3, -1)) IS NOT NULL FROM VALUES (array(1, 2, 3)), (array(4)) AS v(ai);

SELECT g FROM VALUES ('x', array(1, 2, 3)), ('y', array(4)) AS v(g, ai) GROUP BY g HAVING count_if(exists(slice(ai, 3, -1), x -> x > 1)) > 0;

SELECT g FROM VALUES ('x', array(1, 2, 3)), ('y', array(4)) AS v(g, ai) GROUP BY g HAVING sum(size(slice(ai, 3, -1))) IS NOT NULL;

SELECT g, count(x) IS NULL, sum(x) IS NULL FROM VALUES ('x', 1), ('y', CAST(NULL AS INT)) AS v(g, x) GROUP BY g ORDER BY g;

-- count(DISTINCT x) IS NOT NULL too: the folded count is not computed at all, not even its distinct grouping
-- (differential seed 9012); a count that is also selected is evaluated
SELECT g FROM VALUES ('x', array(1, 2, 3)), ('y', array(4)) AS v(g, ai) GROUP BY g HAVING count(DISTINCT array_insert(ai, 0, 1)) IS NOT NULL ORDER BY g;

SELECT count(DISTINCT array_insert(ai, 0, 1)) IS NOT NULL, avg(1) FROM VALUES (array(1, 2, 3)), (array(4)) AS v(ai);

SELECT count(DISTINCT array_insert(ai, 0, 1)), count(DISTINCT array_insert(ai, 0, 1)) IS NOT NULL FROM VALUES (array(1, 2, 3)), (array(4)) AS v(ai);

-- the other aggregates Spark declares not nullable (Collect, HyperLogLogPlusPlus, the sketches): IS [NOT] NULL folds
-- the same way (differential seed 9015); max / sum / avg are nullable and are evaluated
SELECT g FROM VALUES ('x', array(1, 2)), ('y', array(3)) AS v(g, ai) GROUP BY g HAVING collect_list(element_at(ai, 0)) IS NULL;

SELECT g FROM VALUES ('x', array(1, 2)), ('y', array(3)) AS v(g, ai) GROUP BY g HAVING collect_set(element_at(ai, 0)) IS NOT NULL ORDER BY g;

SELECT g FROM VALUES ('x', array(1, 2)), ('y', array(3)) AS v(g, ai) GROUP BY g HAVING array_agg(element_at(ai, 0)) IS NOT NULL ORDER BY g;

SELECT g, approx_count_distinct(element_at(ai, 0)) IS NULL, hll_sketch_agg(element_at(ai, 0)) IS NOT NULL FROM VALUES ('x', array(1, 2)), ('y', array(3)) AS v(g, ai) GROUP BY g ORDER BY g;

SELECT g, collect_list(element_at(ai, 0)) IS NULL FROM VALUES ('x', array(1, 2)), ('y', array(3)) AS v(g, ai) GROUP BY g ORDER BY g;

SELECT g FROM VALUES ('x', array(1, 2)), ('y', array(3)) AS v(g, ai) GROUP BY g HAVING max(element_at(ai, 0)) IS NULL;
