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
