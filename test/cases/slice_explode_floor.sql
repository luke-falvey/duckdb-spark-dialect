-- slice() and explode() share the elements of their array; floor / ceil at the limits of BIGINT

-- @setup
CREATE TABLE sl USING parquet AS SELECT * FROM VALUES (1, array(1,2,3,4,5), 2, 3), (2, array(1), 1, 0), (3, CAST(NULL AS ARRAY<INT>), 1, 1), (4, CAST(array() AS ARRAY<INT>), 1, 2), (5, array(7,NULL,9), -2, 5), (6, array(7,8), -5, 2), (7, array(1,2,3), NULL, 1), (8, array(1,2,3), 9, 2147483647) t(k, a, s, l);

SELECT k, slice(a, 2, 3), slice(a, s, l), slice(a, -1, 1), slice(a, 1, 0), slice(a, 2147483647, 2147483647) FROM sl ORDER BY k;

SELECT k, slice(slice(a, 2, 4), 2, 2), size(slice(a, 2, 3)), array_join(slice(a, 2, 3), ','), slice(a, 2, 3)[0], sort_array(slice(a, 1, 2), false) FROM sl ORDER BY k;

SELECT k, x FROM sl LATERAL VIEW explode(slice(a, 2, 3)) t AS x ORDER BY k, x;

SELECT k, x FROM sl LATERAL VIEW OUTER explode(slice(a, 2, 3)) t AS x ORDER BY k, x;

SELECT k, p, x FROM sl LATERAL VIEW posexplode(slice(a, 2, 3)) t AS p, x ORDER BY k, p;

SELECT k, x FROM sl LATERAL VIEW explode(a) t AS x WHERE k IN (1, 5) ORDER BY k, x;

SELECT k, x.a, x.b FROM (SELECT k, explode(transform(a, v -> named_struct('a', v, 'b', concat('long text of value ', v)))) AS x FROM sl) ORDER BY k, 2;

SELECT slice(array(1,2,3), 2, 2), slice(array('a long string value','b'), 1, 1), slice(array(), 1, 1), slice(array(NULL), 1, 1), slice(array(array(1),array(2,3)), 2, 5);

SELECT slice(a, 0, 1) FROM sl;

SELECT slice(a, 1, -1) FROM sl;

SELECT k, concat(slice(a, 1, 1), slice(a, -1, 1)), array_distinct(slice(a, 1, 9)), filter(slice(a, 2, 2), v -> v > 2) FROM sl ORDER BY k;

SELECT count(DISTINCT slice(a, 1, 2)), max(slice(a, 1, 2)) FROM sl;

SELECT slice(a, 1, 2) AS g, count(*) FROM sl GROUP BY 1 ORDER BY 1;

SELECT floor(x), ceil(x) FROM VALUES (0.5D), (-0.5D), (-0.0D), (1D), (-1D), (8.99e18D), (-9.1e18D), (9.3e18D), (-9.3e18D), (double('NaN')), (double('Infinity')), (4503599627370497.5D), (-4503599627370496.5D), (1e-300D), (-1e-300D) t(x);
