-- An untyped NULL as a collection, a date_part field, a sequence bound or locate's text

SELECT forall(NULL, NULL);

SELECT exists(NULL, NULL);

SELECT exists(NULL, true);

SELECT exists(NULL, 1);

SELECT forall(NULL, x -> x);

SELECT forall(NULL, x -> true);

SELECT filter(NULL, NULL);

SELECT filter(NULL, true);

SELECT filter(NULL, x -> 1);

SELECT transform(NULL, 1);

SELECT transform(NULL, x -> 1);

SELECT transform(NULL, x -> x);

SELECT typeof(transform(NULL, x -> 1));

SELECT transform_keys(NULL, 1);

SELECT transform_keys(NULL, (k, v) -> k);

SELECT transform_values(NULL, 1);

SELECT transform_values(NULL, (k, v) -> k);

SELECT typeof(transform_values(NULL, (k, v) -> k));

SELECT map_filter(NULL, NULL);

SELECT map_filter(NULL, true);

SELECT map_filter(NULL, 1);

SELECT map_filter(NULL, (k, v) -> true);

SELECT map_zip_with(NULL, NULL, 1);

SELECT map_zip_with(map(1,2), NULL, 1);

SELECT map_zip_with(NULL, map(1,2), (k, a, b) -> 1);

SELECT zip_with(NULL, NULL, 1);

SELECT zip_with(NULL, array(1), (x, y) -> x);

SELECT zip_with(array(1), NULL, 1);

SELECT array_sort(NULL, (x, y) -> 0);

SELECT aggregate(NULL, 0, (a, x) -> a);

SELECT aggregate(NULL, 0, 1);

SELECT aggregate(NULL, NULL, NULL);

SELECT reduce(NULL, 0, (a, x) -> a, a -> a);

SELECT date_part(NULL, 1L);

SELECT extract(NULL, -1);

SELECT date_part(NULL, 'abc');

SELECT date_part(NULL, NULL);

SELECT date_part(NULL, DATE'2024-01-01');

SELECT typeof(date_part(NULL, 1L));

SELECT datepart(NULL, true);

SELECT date_part(NULL, array(1));

SELECT sequence(INTERVAL 1 DAY, NULL, 1);

SELECT sequence(NULL, INTERVAL 1 DAY, 1);

SELECT sequence(NULL, NULL, 1);

SELECT sequence(NULL, NULL);

SELECT date_part(NULL, 1L) FROM range(3);

SELECT typeof(transform(NULL, 1));

SELECT typeof(filter(NULL, true));

SELECT typeof(exists(NULL, true));

SELECT typeof(transform_keys(NULL, 1));

SELECT typeof(transform_values(NULL, 1));

SELECT typeof(map_filter(NULL, true));

SELECT typeof(map_zip_with(NULL, NULL, 1));

SELECT typeof(map_zip_with(map(1,2), NULL, 1));

SELECT typeof(map_zip_with(NULL, map('a',2), 1));

SELECT typeof(zip_with(NULL, NULL, 1));

SELECT typeof(zip_with(array(1), NULL, 1));

SELECT typeof(sequence(INTERVAL 1 DAY, NULL, 1));

SELECT typeof(sequence(NULL, INTERVAL 1 DAY, 1));

SELECT typeof(sequence(NULL, NULL, 1));

SELECT sequence(1, NULL, INTERVAL 1 DAY);

SELECT sequence(NULL, 1, INTERVAL 1 DAY);

SELECT sequence(NULL, NULL, INTERVAL 1 DAY);

SELECT sequence(NULL, 'a', 1);

SELECT sequence('a', NULL, 1);

SELECT sequence(NULL, true, 1);

SELECT sequence(NULL, INTERVAL 1 DAY);

SELECT sequence(NULL, array(1), 1);

SELECT sequence(NULL, DATE'2024-01-01', 1);

SELECT sequence(NULL, INTERVAL 1 MONTH, 1);

SELECT sequence(NULL, INTERVAL 1 DAY, 'a');

SELECT sequence(NULL, INTERVAL 1 DAY, NULL);

SELECT sequence(NULL, INTERVAL 1 DAY, 1.5);

SELECT sequence(INTERVAL 1 DAY, NULL, INTERVAL 1 DAY);

SELECT transform(a, 1) AS x FROM VALUES (NULL) t(a);

SELECT id, locate(a, s, -1), locate(a, s, 0), locate(a, s, 1), locate(a, s, NULL), locate(a, s, p), instr(s, a) FROM VALUES (1, 'a', 'ba', 1), (2, NULL, 'ba', -1), (3, 'a', NULL, -1), (4, 'a', NULL, NULL), (5, NULL, 'a', NULL), (6, 'x', 'a', 0), (7, '', 'a', 0), (8, '', 'a', 3) t(id, a, s, p);

SELECT locate(NULL, 'a', -1), locate('a', NULL, 0), locate('a', 'a', 0), locate(NULL, NULL, 0), locate(NULL, 'a', NULL);

SELECT sequence(1, INTERVAL 1 DAY, 1);

SELECT sequence(CAST(NULL AS INT), INTERVAL 1 DAY, 1);

SELECT sequence(NULL, INTERVAL 1 DAY, 1L);

SELECT typeof(sequence(NULL, INTERVAL 1 DAY, 1L));

SELECT typeof(sequence(NULL, a, 1)) FROM VALUES (INTERVAL 1 DAY) t(a);

SELECT sequence(NULL, DATE'2024-01-01', INTERVAL 1 DAY);

SELECT sequence(NULL, INTERVAL 1 DAY, CAST(1 AS TINYINT));

SELECT sequence(NULL, a, 1) FROM VALUES (INTERVAL 1 DAY) t(a);

SELECT sequence(a, INTERVAL 1 DAY, 1) FROM VALUES (NULL) t(a);
