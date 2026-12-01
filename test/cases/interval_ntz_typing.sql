-- Plan 9.3 / 9.4: Spark's interval ranges and TIMESTAMP_NTZ in implicit conversions. A conversion Spark's analyzer
-- rejects (an interval or TIMESTAMP_NTZ with a boolean, a number, ...) is an analysis error in the dialect too, not a
-- run-time error on the first non-NULL value; TRY_CAST and the functions that convert their arguments keep their NULL.

SELECT typeof(v), v FROM (SELECT true AS v UNION ALL SELECT INTERVAL '1-2' YEAR TO MONTH AS v);

SELECT v FROM (SELECT 1 AS v UNION ALL SELECT INTERVAL '1' DAY AS v);

SELECT v FROM (SELECT INTERVAL '5' HOUR AS v UNION ALL SELECT DATE'2024-01-01' AS v);

SELECT 1 AS r FROM VALUES (1) AS t(x) WHERE INTERVAL '1' DAY;

SELECT CASE WHEN INTERVAL '1-2' YEAR TO MONTH THEN 'y' ELSE 'n' END;

SELECT '2' / INTERVAL 2 SECOND;

SELECT INTERVAL '1' DAY IN (SELECT x FROM VALUES (true) AS t(x));

SELECT to_date(INTERVAL '1' DAY), to_date(CAST(NULL AS INTERVAL DAY));

SELECT typeof(v), v FROM (SELECT INTERVAL '1' DAY AS v UNION ALL SELECT INTERVAL '2' HOUR AS v) ORDER BY v;

SELECT TIMESTAMP_NTZ'2024-02-29 10:30:00' AND true;

SELECT v FROM (SELECT 1 AS v UNION ALL SELECT TIMESTAMP_NTZ'2024-02-29 10:30:00' AS v);

SELECT CASE WHEN TIMESTAMP_NTZ'2024-02-29 10:30:00' THEN 'y' ELSE 'n' END;

SELECT typeof(v), v FROM (SELECT TIMESTAMP_NTZ'2024-02-29 10:30:00' AS v UNION ALL SELECT DATE'2024-01-01' AS v) ORDER BY v;

-- TIMESTAMP_NTZ results: TRY_CAST, localtimestamp, convert_timezone

SELECT typeof(TRY_CAST('2024-01-01 10:00:00' AS TIMESTAMP_NTZ)), TRY_CAST('2024-01-01 10:00:00' AS TIMESTAMP_NTZ), TRY_CAST('abc' AS TIMESTAMP_NTZ);

SELECT typeof(localtimestamp());

SELECT typeof(convert_timezone('Europe/Brussels', 'America/Los_Angeles', TIMESTAMP_NTZ'2021-12-06 00:00:00')), convert_timezone('Europe/Brussels', 'America/Los_Angeles', TIMESTAMP_NTZ'2021-12-06 00:00:00');

SELECT typeof(convert_timezone('Asia/Tokyo', TIMESTAMP_NTZ'2021-12-06 00:00:00')), convert_timezone('Asia/Tokyo', TIMESTAMP_NTZ'2021-12-06 00:00:00');

SELECT typeof(convert_timezone('UTC', 'Asia/Kolkata', TIMESTAMP'2021-12-06 00:00:00')), convert_timezone('UTC', 'Asia/Kolkata', TIMESTAMP'2021-12-06 00:00:00');

-- an interval range converted to a string where Spark converts implicitly (UNION, array concat): Spark's ANSI style

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT INTERVAL '1-2' YEAR TO MONTH AS v UNION ALL SELECT INTERVAL '5' HOUR AS v) ORDER BY v;

SELECT concat(array('abc'), array(INTERVAL '1 02:03:04.5' DAY TO SECOND)), concat(array('abc'), array(INTERVAL '5' MONTH));

-- median / percentile of intervals: the family's whole range, the fraction dropped

SELECT typeof(median(v)), median(v), typeof(percentile(v, array(0.25, 0.75))), percentile(v, array(0.25, 0.75)) FROM VALUES (INTERVAL '1-2' YEAR TO MONTH), (INTERVAL '-0-1' YEAR TO MONTH), (CAST(NULL AS INTERVAL YEAR TO MONTH)) AS t(v);

SELECT typeof(median(v)), median(v), percentile(v, 0.3) FROM VALUES (INTERVAL '5' HOUR), (INTERVAL '1 02:03:04.5' DAY TO SECOND), (INTERVAL '-3' SECOND) AS t(v);

-- extract of a field of an interval range: BYTE for months, hours and minutes

SELECT typeof(extract(MONTH FROM INTERVAL '2021-11' YEAR TO MONTH)), extract(YEAR FROM INTERVAL '2021-11' YEAR TO MONTH), typeof(extract(YEAR FROM INTERVAL '2021-11' YEAR TO MONTH));

SELECT typeof(date_part('HOUR', INTERVAL '123 23:55:59.002001' DAY TO SECOND)), date_part('MINUTE', INTERVAL '123 23:55:59.002001' DAY TO SECOND), typeof(date_part('DAY', INTERVAL '123 23:55:59.002001' DAY TO SECOND)), date_part('SECOND', INTERVAL '123 23:55:59.002001' DAY TO SECOND);

-- hash / xxhash64: a year-month interval hashes its months, a day-time interval its microseconds

SELECT hash(INTERVAL '1' DAY), hash(INTERVAL '1-2' YEAR TO MONTH), hash(INTERVAL '-5' HOUR, 'x'), xxhash64(INTERVAL '1' MONTH), xxhash64(INTERVAL '1 02:03:04.5' DAY TO SECOND);

-- interval literals keep microseconds of the seconds and drop the digits after them

SELECT INTERVAL 13.123456789 SECONDS, INTERVAL -13.123456789 SECOND, INTERVAL '20 15:40:32.99899999' DAY TO SECOND, INTERVAL '-40:32.9999999' MINUTE TO SECOND;

-- an untyped NULL with an interval, a string with a day-time interval

SELECT typeof(INTERVAL '5' MONTH + NULL), typeof(NULL - INTERVAL '1 02:03:04' DAY TO SECOND), typeof(TIMESTAMP_NTZ'2024-03-10 10:30:00' - NULL), typeof(NULL - TIMESTAMP'2024-03-10 10:30:00');

SELECT typeof(INTERVAL '5' HOUR + '2024-03-10'), INTERVAL '5' HOUR + '2024-03-10', '2024-03-10 10:30:00' - INTERVAL '1 02:03:04' DAY TO SECOND, '1' + INTERVAL '5' HOUR;

SELECT INTERVAL '5' MONTH + '2024-03-10';

-- casts to TIMESTAMP_NTZ Spark refuses (spark_strict)

SELECT CAST(true AS TIMESTAMP_NTZ);

SELECT TRY_CAST(1 AS TIMESTAMP_NTZ);
