-- @matrix spark.sql.ansi.enabled=false,true
-- Analysis-time type checks of lag / lead (input vs default) and array_insert (array element vs inserted value):
-- NULL inputs, numeric widening, strings, decimals, literals and columns.
CREATE TEMPORARY VIEW wt AS SELECT * FROM VALUES (1, 10, 'a', CAST(1 AS TINYINT), 1.5D, 2.5BD), (2, 20, 'b', CAST(2 AS TINYINT), 2.5D, 3.5BD), (3, NULL, NULL, NULL, NULL, NULL) AS wt(id, i, s, ti, d, m);

SELECT id, lag(NULL, 1, 0) OVER (ORDER BY id) AS x FROM wt;

SELECT id, lead(NULL, 1, 'x') OVER (ORDER BY id) AS x FROM wt;

SELECT id, lag(NULL, 1, NULL) OVER (ORDER BY id) AS x FROM wt;

SELECT id, lag(NULL) OVER (ORDER BY id) AS x FROM wt;

SELECT id, lag(i, 1, 0) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(i, 1, 'x') OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(s, 1, 0) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(i, 1, 5L) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(ti, 1, 1000) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(d, 1, 1) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(m, 1, 1.25) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lead(i, 1, NULL) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lead(i, 1, s) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(CAST(NULL AS INT), 1, 0) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT id, lag(i, 1, true) OVER (ORDER BY id) AS x FROM wt ORDER BY id;

SELECT array_insert(array(coalesce(NULL, s), ti), 0, i) FROM wt;

SELECT array_insert(array(coalesce(NULL, s), ti), 1, i) FROM wt;

SELECT array_insert(array('a'), 1, 1);

SELECT array_insert(array(1), 1, 'a');

SELECT array_insert(array(1), 1, 2L);

SELECT array_insert(array(1L), 1, 2);

SELECT array_insert(array(1), 0, 2);

SELECT array_insert(array(1), 1, 2.5D);

SELECT array_insert(array(1.5D), 1, 2);

SELECT array_insert(array(1), 1, NULL);

SELECT array_insert(array(NULL), 1, 1);

SELECT array_insert(CAST(NULL AS ARRAY<INT>), 1, 1);

SELECT array_insert(array(1), 1, 2.5BD);

SELECT array_insert(array(ti), 1, i) FROM wt ORDER BY 1;

SELECT array_insert(array(s), 1, i) FROM wt;

SELECT array_insert(array(i), 1, s) FROM wt;

SELECT array_insert(array(i), 2, ti) FROM wt ORDER BY 1;

SELECT array_insert(array(DATE'2024-01-01'), 1, '2024-01-02');

SELECT array_insert(array(1), 1, true);
