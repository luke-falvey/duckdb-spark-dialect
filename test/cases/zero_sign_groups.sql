-- The sign of a zero and NaN. NormalizeFloatingNumbers: grouping keys (GROUP BY, DISTINCT, UNION / INTERSECT / EXCEPT,
-- a DISTINCT aggregate's argument) come out with 0.0 for -0.0, inside arrays and structs too; a literal and an
-- aggregate OptimizeOneRowPlan drops keep the sign. collect_set keeps every NaN and the first zero; mode, array_max,
-- array_min and arrays_overlap treat zeros as Spark's comparisons and hash tables do. Live 3.5.10 goldens.

-- @setup
CREATE TABLE z(d DOUBLE, f FLOAT, k INT) USING parquet;

-- @setup
INSERT INTO z VALUES (-0.0D, CAST('-0.0' AS FLOAT), 1);

SELECT mode(d), mode(f) FROM z;

SELECT mode(d) FROM (SELECT d FROM z);

SELECT mode(d) FROM VALUES (-0.0D) t(d);

SELECT mode(d) FROM VALUES (-0.0D), (0.0D) t(d);

SELECT mode(d) FROM VALUES (0.0D), (-0.0D) t(d);

SELECT mode(d) FROM VALUES (-0.0D), (0.0D), (0.0D) t(d);

SELECT mode(d) FROM VALUES (CAST('NaN' AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (1D) t(d);

SELECT percentile(d, 0.5), median(d), percentile_approx(d, 0.5) FROM z;

SELECT collect_set(array(x)) FROM (SELECT CAST('NaN' AS DOUBLE) x UNION ALL SELECT CAST('NaN' AS DOUBLE));

SELECT collect_set(struct(d)) FROM z;

SELECT collect_set(array(d)) FROM z;

SELECT k, collect_set(d) FROM VALUES (1, CAST('NaN' AS DOUBLE)), (1, CAST('NaN' AS DOUBLE)), (1, 0D) t(k, d) GROUP BY k;

SELECT collect_set(d) OVER (ORDER BY k) FROM VALUES (1, CAST('NaN' AS DOUBLE)), (2, CAST('NaN' AS DOUBLE)) t(k, d);

SELECT collect_set(DISTINCT d) FROM VALUES (1, CAST('NaN' AS DOUBLE)), (1, CAST('NaN' AS DOUBLE)) t(k, d);

SELECT array_distinct(array(-0.0D, 0.0D)), array_distinct(array(CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE))), array_union(array(-0.0D), array(0.0D)), array_except(array(-0.0D), array(0.0D)), array_contains(array(-0.0D), 0.0D), array_max(array(-0.0D, 0.0D)), array_min(array(0.0D, -0.0D)), sort_array(array(0.0D, -0.0D)), array_position(array(-0.0D), 0.0D);

SELECT array_intersect(array(-0.0D), array(0.0D)), arrays_overlap(array(-0.0D), array(0.0D)), array_remove(array(-0.0D, 1D), 0.0D), greatest(-0.0D, 0.0D), least(0.0D, -0.0D), array_except(array(-0.0D, 1D), array(1D));

SELECT map(-0.0D, 1), map(-0.0D, 1)[0.0D], element_at(map(0.0D, 1), -0.0D), map_keys(map(-0.0D, 1)), map_from_arrays(array(-0.0D), array(1));

SELECT sum(d), avg(d), stddev(d), max_by(d, 1), first(d), last(d), any_value(d), sum(DISTINCT d), avg(DISTINCT d) FROM z;

SELECT round(-0.4D), round(-0.04D, 1), ceil(-0.5D), -0.0D + 0, abs(-0.0D), sign(-0.0D), -0.0D * 1, bround(-0.4D), rint(-0.4D), floor(-0.0D), string(-0.0D), CAST('-0' AS DOUBLE), -0.0D % 1, pmod(-0.0D, 1D), sqrt(-0.0D), cbrt(-0.0D), negative(0.0D), trunc(1) IS NULL;

SELECT hash(-0.0D), hash(0.0D), xxhash64(-0.0D), xxhash64(0.0D), hash(array(-0.0D)), to_json(struct(-0.0D)), format_number(-0.0D, 2), format_number(-0.001D, 2), format_string('%.1f', -0.0D), cast(-0.0D AS DECIMAL(5,2)), cast(-0.0D AS BOOLEAN), hex(-0.0D), bin(-0.0D);

SELECT d, f FROM z;

SELECT d, count(*) FROM z GROUP BY d;

SELECT DISTINCT d FROM z;

SELECT d, count(*) FROM (SELECT d FROM z UNION ALL SELECT 0.0D) GROUP BY d;

SELECT string(d), count(*) FROM (SELECT d FROM z UNION ALL SELECT 0.0D) GROUP BY d;

SELECT f FROM z UNION SELECT CAST(0 AS FLOAT);

SELECT count(DISTINCT d) FROM (SELECT d FROM z UNION ALL SELECT 0.0D);

SELECT d + 1, d FROM z GROUP BY d;

SELECT d, k, sum(k) OVER (PARTITION BY d) FROM (SELECT d, k FROM z UNION ALL SELECT 0.0D, 2);

SELECT max(d), min(d), first(d) FROM z;

SELECT d FROM z INTERSECT SELECT 0.0D;

SELECT 0.0D INTERSECT SELECT d FROM z;

SELECT named_struct('a', d) s, count(*) FROM z GROUP BY named_struct('a', d);

SELECT array(d) s, count(*) FROM z GROUP BY 1;

SELECT d, count(*) FROM z GROUP BY d WITH ROLLUP;

SELECT collect_set(d) FROM z;

SELECT collect_set(f) FROM z;

SELECT collect_set(x) FROM (SELECT CAST('NaN' AS DOUBLE) x UNION ALL SELECT CAST('NaN' AS DOUBLE));

SELECT d, count(*) FROM VALUES (-0.0D), (0.0D) t(d) GROUP BY d;

SELECT d, count(*) FROM (SELECT -d AS d FROM VALUES (0.0D), (-0.0D) t(d)) GROUP BY d;

SELECT DISTINCT d FROM VALUES (-0.0D) t(d);

SELECT DISTINCT -0.0D AS d FROM z;

SELECT -0.0D AS d, count(*) FROM z GROUP BY 1;

SELECT DISTINCT max(d) FROM z;

SELECT d, count(*) FROM VALUES (-0.0D) t(d) GROUP BY d;

SELECT d FROM VALUES (-0.0D) t(d) GROUP BY d;

SELECT d FROM (SELECT d FROM z LIMIT 1) GROUP BY d;

SELECT d FROM VALUES (-0.0D), (-0.0D) t(d) GROUP BY d;

SELECT d FROM z INTERSECT ALL SELECT 0.0D;

SELECT d FROM z EXCEPT ALL SELECT 1.0D;

SELECT d FROM z EXCEPT SELECT 1.0D;

SELECT d FROM VALUES (-0.0D) t(d) EXCEPT SELECT 1.0D;

SELECT -0.0D EXCEPT SELECT 1.0D;

SELECT -0.0D UNION SELECT 1.0D;

SELECT d FROM z UNION SELECT d FROM z;

SELECT d FROM z UNION SELECT d FROM z UNION SELECT 1.0D;

SELECT collect_list(DISTINCT d) FROM z;

SELECT collect_list(DISTINCT d), sum(k) FROM z;

SELECT k, collect_list(DISTINCT d) FROM z GROUP BY k;

SELECT max(DISTINCT d), min(d) FROM z;

SELECT collect_list(DISTINCT array(d)) FROM z;

SELECT collect_list(DISTINCT d) FROM VALUES (-0.0D) t(d);

SELECT mode(d) FROM z;

SELECT * FROM (SELECT d, k FROM z) PIVOT (sum(k) FOR k IN (1));

SELECT d, k FROM z GROUP BY GROUPING SETS ((d, k), (d));

SELECT grouping(d), d FROM z GROUP BY CUBE(d);

SELECT d, first(d), max(d) FROM z GROUP BY d;

SELECT DISTINCT d, f, k FROM z;

SELECT -d, count(*) FROM z GROUP BY d;

SELECT atan2(d, -1), count(*) FROM z GROUP BY d;

SELECT DISTINCT named_struct('a', array(d), 'b', k) x FROM z;

SELECT DISTINCT array(d, NULL, 1.5D) x FROM z;

SELECT d FROM z WHERE d IN (SELECT DISTINCT d FROM z);

SELECT a.d, b.d FROM z a JOIN (SELECT 0.0D d) b ON a.d = b.d;

SELECT d, count(*) OVER (PARTITION BY d) FROM z GROUP BY d;

SELECT approx_count_distinct(d), string(d) FROM z GROUP BY d;

SELECT string(d), count(*) FROM z GROUP BY string(d);

SELECT * FROM z UNPIVOT (v FOR n IN (d AS a)) GROUP BY ALL;

SELECT DISTINCT x.d, y.f FROM z x JOIN z y ON x.k = y.k;

SELECT DISTINCT d FROM z ORDER BY d LIMIT 5;

SELECT d, (SELECT count(*) FROM z y WHERE y.d = z.d) c FROM z;

SELECT DISTINCT d, (SELECT max(d) FROM z y WHERE y.k = z.k) c FROM z;

WITH c AS (SELECT DISTINCT d FROM z) SELECT a.d, b.d FROM c a JOIN c b ON a.d = b.d;

SELECT d, sum(DISTINCT k) FROM z GROUP BY d HAVING count(*) > 0;

SELECT DISTINCT * FROM (SELECT d FROM z UNION ALL SELECT d FROM z);

SELECT d, k FROM z GROUP BY d, k ORDER BY d + k;

SELECT array_max(array(1D, CAST('NaN' AS DOUBLE), NULL)), array_min(array(1D, CAST('NaN' AS DOUBLE), NULL)), array_max(array(CAST(NULL AS DOUBLE))), array_min(array(CAST('NaN' AS FLOAT))), array_max(CAST(array() AS ARRAY<DOUBLE>)), array_max(CAST(NULL AS ARRAY<DOUBLE>));

SELECT arrays_overlap(array(CAST('NaN' AS DOUBLE)), array(CAST('NaN' AS DOUBLE))), arrays_overlap(array(-0.0D), array(-0.0D)), arrays_overlap(array(1), array(1.0D)), arrays_overlap(array(-0.0D, NULL), array(0.0D)), arrays_overlap(array(CAST(-0.0 AS FLOAT)), array(0.0D));

SELECT k, mode(d) FROM VALUES (1, 1.5D), (1, 1.5D), (2, -0.0D) t(k, d) GROUP BY k;
