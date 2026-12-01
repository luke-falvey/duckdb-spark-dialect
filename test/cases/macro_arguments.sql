-- Functions defined as macros that used a parameter several times (plan 0d / item 2): the nested argument was copied
-- into the expansion at each use, so planning took k^depth. locate(sub, s, pos) and exists / forall now evaluate
-- each argument once (spark_extras.cpp kernels); results pinned against Spark, incl. NULL and character positions.
-- @exact

-- ===== locate(sub, s, pos) / position(sub, s, pos) =====
SELECT locate('b', 'abcb', 3), locate('b', 'abcb', 1), locate('b', 'abcb', 5), locate('z', 'abc', 1), locate('bc', 'abcbc', 3);

SELECT locate('a', 'abc', 0), locate('a', 'abc', -1), locate('', 'abc', 4), locate('', 'abc', 9), locate('', 'abc', 0), locate('', '', 1);

SELECT locate(NULL, 'abc', NULL), locate('a', NULL, NULL), locate(NULL, 'abc', 1), locate('a', NULL, 1), locate('a', 'abc', NULL);

SELECT locate('é', 'aéé', 3), locate('é', 'ééé', 2), locate('ab', 'éab', 1), locate('b', '日本b', 3), locate('本', '日本b', 3);

SELECT locate(1, '21', 1), locate(true, 'xtrue', 1), locate('a', 'bab', 2.7), locate('a', 'bab', '2'), locate('b', 'abcb', 3L);

SELECT position('b', 'abcb', 3), position('a', 'bab', 2.7), position('a', 'abc', NULL), position(NULL, 'abc', NULL);

SELECT s, p, locate('b', s, p), position('b', s, p) FROM VALUES ('abcb', 1), ('abcb', 3), ('abcb', NULL), (NULL, 2), ('b', 0) AS t(s, p);

SELECT position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', 1)))))))))))))))))))))))));

SELECT locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', 1)))))))))))))))))))))))));

-- ===== exists / forall =====
SELECT exists(array(1, 2), x -> x > 1), exists(array(1, 2), x -> x > 5), exists(array(1, NULL), x -> x > 5), exists(array(1, NULL), x -> x > 0);

SELECT exists(CAST(NULL AS ARRAY<INT>), x -> x > 1), exists(array(), x -> x > 1), exists(array(NULL), x -> x > 1);

-- @set spark.sql.legacy.followThreeValuedLogicInArrayExists=false
SELECT exists(array(1, NULL), x -> x > 5), exists(array(1, NULL), x -> x > 0), exists(CAST(NULL AS ARRAY<INT>), x -> x > 1);

SELECT forall(array(1, 2), x -> x > 0), forall(array(1, NULL), x -> x > 0), forall(array(1, NULL), x -> x > 5), forall(array(), x -> x > 0), forall(CAST(NULL AS ARRAY<INT>), x -> x > 0);

SELECT a, exists(a, x -> x > 1), forall(a, x -> x > 1) FROM VALUES (array(1, 2)), (array(2, 3)), (array(NULL, 2)), (array(NULL, 1)), (CAST(NULL AS ARRAY<INT>)) AS t(a);

SELECT exists(array(1), x -> x);

SELECT exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(true), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x);

SELECT forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(true), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x);

-- ===== levenshtein(a, b, threshold), nanvl, contains / startswith / endswith (plan item D: one use per parameter) =====
SELECT levenshtein('kitten', 'sitting', 2), levenshtein('kitten', 'sitting', 3), levenshtein('kitten', 'sitting', 4), levenshtein('', '', 0), levenshtein('abc', '', -1);

SELECT levenshtein(NULL, 'a', 1), levenshtein('a', NULL, 1), levenshtein('a', 'b', NULL), levenshtein('日本語', '日本', 1), levenshtein('kitten', 'sitting', '3');

SELECT a, b, t, levenshtein(a, b, t) FROM VALUES ('kitten', 'sitting', 2), ('kitten', 'sitting', 5), (NULL, 'x', 1), ('ab', 'ba', 1) AS v(a, b, t);

-- @xfail levenshtein-null-threshold Spark's interpreted eval reads a NULL threshold as 0 (-1 here, the golden: a local relation is evaluated without codegen); codegen and the NullIntolerant folding give NULL, like the dialect
SELECT a, b, t, levenshtein(a, b, t) FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1) AS v(a, b, t);

SELECT levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(1), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1);

SELECT nanvl(CAST('NaN' AS DOUBLE), 1), nanvl(2, 1), nanvl(NULL, 1), nanvl(CAST('NaN' AS DOUBLE), NULL), nanvl(CAST(NULL AS DOUBLE), CAST('NaN' AS DOUBLE));

SELECT nanvl(CAST('NaN' AS FLOAT), 1.5BD), nanvl(1.25BD, 2), nanvl('NaN', 3), nanvl(CAST('Infinity' AS DOUBLE), 0), typeof(nanvl(1, 2));

-- @set spark.sql.ansi.enabled=true
SELECT nanvl(2D, 1 / 0), nanvl(x, 1 / 0), nanvl(CAST('NaN' AS DOUBLE), x) FROM VALUES (1D), (NULL) AS t(x);

SELECT x, y, nanvl(x, y) FROM VALUES (CAST('NaN' AS DOUBLE), 1D), (2D, CAST('NaN' AS DOUBLE)), (NULL, 3D), (CAST('NaN' AS DOUBLE), NULL) AS t(x, y);

SELECT nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(1.5, 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1);

SELECT contains('Spark SQL', 'SQL'), contains('abc', ''), contains(NULL, 'a'), contains('abc', NULL), contains(123, 2), contains(x'616263', x'62');

SELECT startswith('Spark SQL', 'Spark'), startswith('abc', ''), startswith(NULL, 'a'), startswith('abc', NULL), startswith(123, 12), startswith(x'616263', x'61');

SELECT endswith('Spark SQL', 'SQL'), endswith('abc', ''), endswith(NULL, 'a'), endswith('abc', NULL), endswith(123, 23), endswith(x'616263', x'63');

SELECT s, p, contains(s, p), startswith(s, p), endswith(s, p) FROM VALUES ('abcab', 'ab'), ('abc', NULL), (NULL, 'a'), ('é日', '日') AS t(s, p);

SELECT contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains('true', 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't');

SELECT startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith('true', 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't');

SELECT endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith('true', 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e');

-- ===== date_trunc / trunc (unit looked up in a map), next_day (next_day_from kernel) =====
SELECT date_trunc('YEAR', TIMESTAMP '2015-03-05 09:32:05.359'), date_trunc('mm', '2015-03-05 09:32:05'), date_trunc('Week', DATE '2015-03-05'), date_trunc('QUARTER', '2015-03-05'), date_trunc('DD', TIMESTAMP '2015-03-05 09:32:05');

SELECT date_trunc('HOUR', '2015-03-05 09:32:05.359'), date_trunc('MINUTE', '2015-03-05 09:32:05.359'), date_trunc('SECOND', '2015-03-05 09:32:05.359'), date_trunc('MILLISECOND', '2015-03-05 09:32:05.359123'), date_trunc('MICROSECOND', '2015-03-05 09:32:05.359123');

SELECT date_trunc('decade', TIMESTAMP '2015-03-05 09:32:05'), date_trunc(NULL, TIMESTAMP '2015-03-05 09:32:05'), date_trunc('YEAR', NULL), date_trunc('yy', 'not a date'), date_trunc('MON', DATE '2016-02-29');

SELECT f, t, date_trunc(f, t) FROM VALUES ('YEAR', TIMESTAMP '2019-08-07 06:05:04'), ('hour', TIMESTAMP '2019-08-07 06:05:04'), ('bogus', TIMESTAMP '2019-08-07 06:05:04'), (NULL, TIMESTAMP '2019-08-07 06:05:04'), ('DAY', NULL) AS v(f, t);

SELECT trunc(DATE '2019-08-07', 'YEAR'), trunc('2019-08-07', 'yyyy'), trunc(DATE '2019-08-07', 'YY'), trunc(DATE '2019-08-07', 'quarter'), trunc(DATE '2019-08-07', 'MONTH'), trunc(DATE '2019-08-07', 'mm'), trunc(DATE '2019-08-07', 'MON'), trunc(DATE '2019-08-07', 'week');

SELECT trunc(DATE '2019-08-07', 'DAY'), trunc(DATE '2019-08-07', NULL), trunc(NULL, 'YEAR'), trunc(TIMESTAMP '2019-08-07 10:11:12', 'MONTH'), trunc('2019-08-07 10:11:12', 'WEEK');

SELECT d, f, trunc(d, f) FROM VALUES (DATE '2019-08-07', 'YEAR'), (DATE '2019-08-07', 'week'), (DATE '2019-08-07', 'x'), (NULL, 'MM') AS v(d, f);

SELECT next_day(DATE '2015-01-14', 'TU'), next_day('2015-01-14', 'Wed'), next_day(DATE '2015-01-14', 'thursday'), next_day(DATE '2015-01-14', 'FR'), next_day(DATE '2015-01-14', 'sat'), next_day(DATE '2015-01-14', 'SUNDAY'), next_day(DATE '2015-01-14', 'mo');

SELECT next_day(DATE '2015-01-14', 'xx'), next_day(NULL, 'MON'), next_day(DATE '2015-01-14', NULL), next_day(TIMESTAMP '2015-12-31 23:00:00', 'FRI'), next_day('2015-12-31', 'THU');

SELECT d, w, next_day(d, w) FROM VALUES (DATE '2024-02-28', 'TH'), (DATE '2024-02-28', 'WE'), (DATE '2024-02-28', 'nope'), (NULL, 'MO') AS v(d, w);

SELECT date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', date_trunc('MONTH', TIMESTAMP '2015-03-05 09:32:05')))))))))))))))))))))))));

SELECT trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(trunc(DATE '2015-03-05', 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM'), 'MM');

SELECT next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(next_day(DATE '2015-03-05', 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON'), 'MON');

-- ===== window / sliding windows (window_bounds / sliding_windows_impl kernels) =====
SELECT ts, window(ts, '5 minutes') FROM VALUES (TIMESTAMP '2021-01-01 00:07:30'), (TIMESTAMP '1969-12-31 23:59:59'), (TIMESTAMP '2021-01-01 00:00:00'), (TIMESTAMP '2021-03-04 05:06:07.123456') AS t(ts);

SELECT window('2021-01-01 00:07:30', '1 hour');

SELECT window(TIMESTAMP '2021-03-04 05:06:07.123456', '250 milliseconds');

SELECT window(TIMESTAMP '2021-03-04 05:06:07', '1 week');

SELECT window_time(window(TIMESTAMP '2021-01-01 00:07:30', '5 minutes'));

SELECT window.start, window.end, count(*) FROM VALUES (TIMESTAMP '2021-01-01 00:01:00'), (TIMESTAMP '2021-01-01 00:04:59'), (TIMESTAMP '2021-01-01 00:05:00'), (TIMESTAMP '1969-12-31 23:58:00') AS t(ts) GROUP BY window(ts, '5 minutes') ORDER BY 1;

SELECT window.start, window.end, count(*) FROM VALUES (TIMESTAMP '2021-01-01 00:01:00'), (TIMESTAMP '2021-01-01 00:04:00'), (TIMESTAMP '2021-01-01 00:07:00') AS t(ts) GROUP BY window(ts, '10 minutes', '5 minutes') ORDER BY 1;

SELECT window.start, window.end, count(*) FROM VALUES (TIMESTAMP '2021-01-01 00:01:00'), (TIMESTAMP '2021-01-01 00:02:30') AS t(ts) GROUP BY window(ts, '3 minutes', '1 minute') ORDER BY 1;

SELECT window.start, window.end, count(*) FROM VALUES (TIMESTAMP '2021-01-01 00:01:00'), (NULL) AS t(ts) GROUP BY window(ts, '10 minutes', '4 minutes') ORDER BY 1;

-- ===== width_bucket (width_bucket_value kernel) =====
SELECT width_bucket(5.3, 0.2, 10.6, 5), width_bucket(-2.1, 1.3, 3.4, 3), width_bucket(8.1, 0.0, 5.7, 4), width_bucket(-0.9, 5.2, 0.5, 2), width_bucket(5.3, 10.6, 0.2, 5), width_bucket(10.6, 0.2, 10.6, 5);

SELECT width_bucket(0.2, 10.6, 0.2, 5), width_bucket(1, 1, 1, 3), width_bucket(1, 0, 2, 0), width_bucket(1, 0, 2, -1), width_bucket(NULL, 0, 2, 3), width_bucket(1, 0, 2, NULL), width_bucket(1, 0, 2, 9223372036854775807);

SELECT width_bucket(CAST('NaN' AS DOUBLE), 0, 2, 3), width_bucket(1, CAST('NaN' AS DOUBLE), 2, 3), width_bucket(1, 0, CAST('Infinity' AS DOUBLE), 3), width_bucket(CAST('Infinity' AS DOUBLE), 0, 2, 3), width_bucket(0.1, 0, 0.3, 3), width_bucket(0.3, 0, 0.9, 3);

SELECT width_bucket('5', '0', '10', 2), width_bucket(5, 0, 10, 2.7), width_bucket(1.5BD, 0BD, 3BD, 3L), width_bucket(INTERVAL '0' DAY, INTERVAL '-1' DAY, INTERVAL '1' DAY, 10), width_bucket(INTERVAL '1' MONTH, INTERVAL '0' YEAR, INTERVAL '1' YEAR, 4);

SELECT v, lo, hi, n, width_bucket(v, lo, hi, n) FROM VALUES (5.3D, 0.2D, 10.6D, 5L), (11D, 0D, 10D, 5L), (-1D, 10D, 0D, 5L), (NULL, 0D, 1D, 1L), (1D, 2D, 2D, 3L) AS t(v, lo, hi, n);

SELECT width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(width_bucket(57, 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10), 0, 100, 10);

-- Scalar and correlated subqueries as arguments of casts, datetime conversions and functions whose implementation
-- uses an argument twice or inside a lambda.

SELECT CAST((SELECT '2024-11-03 01:30:00') AS TIMESTAMP), CAST((SELECT TIMESTAMP '2024-11-03 01:30:00') AS TIMESTAMP), CAST((SELECT '12') AS INT), CAST((SELECT 1.5D) AS INT);

SELECT unix_timestamp((SELECT '2024-11-03 01:30:00'), 'yyyy-MM-dd HH:mm:ss'), to_timestamp((SELECT '2024-11-03 01:30:00')), to_timestamp((SELECT '2024-11-03 01:30:00'), 'yyyy-MM-dd HH:mm:ss'), to_date((SELECT '2024-11-03'));

SELECT to_utc_timestamp((SELECT '2024-11-03 01:30:00'), 'UTC'), to_utc_timestamp((SELECT TIMESTAMP '2024-11-03 01:30:00'), 'America/Los_Angeles'), from_utc_timestamp((SELECT '2024-11-03 01:30:00'), 'Asia/Seoul');

SELECT t.i, CAST((SELECT max(v.s) FROM VALUES (1, '2024-01-02 03:04:05'), (2, '2025-06-07 08:09:10') AS v(i, s) WHERE v.i = t.i) AS TIMESTAMP), to_timestamp((SELECT max(v.s) FROM VALUES (1, '2024-01-02 03:04:05'), (2, '2025-06-07 08:09:10') AS v(i, s) WHERE v.i = t.i)) FROM VALUES (1), (2) AS t(i) ORDER BY t.i;

SELECT array_repeat((SELECT 'a'), 2), array_remove(array(1, 2, 1), (SELECT 1)), base64((SELECT 'x')), array_distinct((SELECT array(1, 2, 2))), array_union((SELECT array(1, 2)), array(2, 3)), array_intersect(array(1, 2), (SELECT array(2, 3))), array_except((SELECT array(1, 2)), array(2)), arrays_zip((SELECT array(1, 2)), array('a', 'b'));

SELECT str_to_map('a:1,b:2', ',', (SELECT ':')), json_tuple((SELECT '{"a":1,"b":2}'), 'a', 'b'), get_json_object((SELECT '{"a":"b"}'), '$.a'), json_array_length((SELECT '[1,2,3]')), json_object_keys((SELECT '{"k":1}'));

SELECT t.i, array_repeat((SELECT max(v.s) FROM VALUES (1, 'a'), (2, 'b') AS v(i, s) WHERE v.i = t.i), t.i), base64((SELECT max(v.s) FROM VALUES (1, 'a'), (2, 'b') AS v(i, s) WHERE v.i = t.i)) FROM VALUES (1), (2) AS t(i) ORDER BY t.i;

SELECT from_csv((SELECT '1, 0.8'), 'a INT, b DOUBLE'), to_csv((SELECT named_struct('a', 1, 'b', 2))), from_json((SELECT '{"a":1}'), 'a INT');

-- IN and EXISTS subqueries as arguments are as good as scalar ones.

SELECT CAST(CASE WHEN 1 IN (SELECT 1) THEN '2024-11-03 01:30:00' END AS TIMESTAMP), to_utc_timestamp(CASE WHEN EXISTS (SELECT 1) THEN TIMESTAMP '2024-01-01' END, 'UTC'), unix_timestamp(CASE WHEN 1 IN (SELECT 1) THEN '2024-11-03 01:30:00' END, 'yyyy-MM-dd HH:mm:ss');

SELECT from_csv(CASE WHEN 1 IN (SELECT 1) THEN '1, 0.8' END, 'a INT, b DOUBLE'), array_repeat(CASE WHEN 1 IN (SELECT 1) THEN 'a' END, 2), base64(CASE WHEN 1 IN (SELECT 1) THEN 'x' END), arrays_zip(CASE WHEN 1 IN (SELECT 1) THEN array(1, 2) END, array('a', 'b'));

SELECT t.i, CAST(CASE WHEN t.i IN (SELECT v.i FROM VALUES (1) AS v(i) WHERE v.i = t.i) THEN '2024-01-02 03:04:05' END AS TIMESTAMP), array_repeat(CASE WHEN EXISTS (SELECT 1 FROM VALUES (2) AS v(i) WHERE v.i = t.i) THEN 'x' END, 2) FROM VALUES (1), (2) AS t(i) ORDER BY t.i;

-- A time zone argument of a complex type: DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE.

SELECT to_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', array(1));

SELECT from_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', struct(1));

SELECT convert_timezone(map(1, 2), 'UTC', TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT convert_timezone('UTC', array(1), TIMESTAMP_NTZ '2024-01-01 00:00:00');
