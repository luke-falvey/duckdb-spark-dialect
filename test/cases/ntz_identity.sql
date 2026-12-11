-- TIMESTAMP_NTZ keeps its type (the spark_timestamp_ntz alias of DuckDB's TIMESTAMP) through subqueries and nested type
-- strings, and the implicit TIMESTAMP_NTZ -> TIMESTAMP cast moves a wall clock out of a DST gap like Spark's.
-- @matrix spark.sql.session.timeZone=UTC,America/Los_Angeles
-- @matrix spark.sql.ansi.enabled=false,true
-- @strict_error_class

-- IN / NOT IN (subquery): the common type of TIMESTAMP and TIMESTAMP_NTZ is TIMESTAMP (InConversion)
SELECT TIMESTAMP'2024-02-29 10:30:00.123456' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00.123456') AS t(x));

SELECT TIMESTAMP'2024-03-10 03:30:00' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00') AS t(x));

SELECT TIMESTAMP_NTZ'2024-03-10 02:30:00' IN (SELECT x FROM VALUES (TIMESTAMP'2024-03-10 03:30:00') AS t(x));

SELECT TIMESTAMP'2024-03-10 03:30:00' NOT IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00') AS t(x));

SELECT TIMESTAMP'2024-03-10 04:30:00' NOT IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00'), (CAST(NULL AS TIMESTAMP_NTZ)) AS t(x));

SELECT TIMESTAMP_NTZ'2024-02-29 10:30:00' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00') AS t(x));

SELECT DATE'2024-02-29' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-02-29 00:00:00') AS t(x));

SELECT v, v IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00'), (TIMESTAMP_NTZ'2024-02-29 10:30:00') AS t(x)) FROM VALUES (TIMESTAMP'2024-03-10 03:30:00'), (TIMESTAMP'2024-02-29 10:30:00'), (TIMESTAMP'2024-01-01 00:00:00'), (CAST(NULL AS TIMESTAMP)) AS s(v) ORDER BY v;

SELECT v FROM VALUES (TIMESTAMP'2024-03-10 03:30:00'), (TIMESTAMP'2024-01-01 00:00:00') AS s(v) WHERE v IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00') AS t(x));

SELECT v FROM VALUES (TIMESTAMP'2024-03-10 03:30:00'), (TIMESTAMP'2024-01-01 00:00:00') AS s(v) WHERE v NOT IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00') AS t(x));

-- scalar subquery and EXISTS
SELECT TIMESTAMP'2024-03-10 03:30:00' = (SELECT TIMESTAMP_NTZ'2024-03-10 02:30:00'), typeof((SELECT TIMESTAMP_NTZ'2024-03-10 02:30:00'));

SELECT EXISTS (SELECT 1 FROM VALUES (TIMESTAMP_NTZ'2024-03-10 02:30:00') AS t(x) WHERE x = TIMESTAMP'2024-03-10 03:30:00');

-- a string and a TIMESTAMP_NTZ: compared as strings (ANSI off), as TIMESTAMP_NTZ (ANSI on)
SELECT 'abc' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00.123456') AS t(x));

SELECT TIMESTAMP_NTZ'2024-02-29 10:30:00.123456' IN (SELECT x FROM VALUES ('abc') AS t(x));

SELECT '2024-02-29T10:30:00.123456' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00.123456') AS t(x));

SELECT '2024-02-29 10:30:00.123456' IN (SELECT x FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00.123456') AS t(x));

-- TIMESTAMP_NTZ inside a type string: ARRAY / MAP / STRUCT casts keep the type and the wall clock
SELECT typeof(CAST(NULL AS ARRAY<timestamp_ntz>)), typeof(CAST(NULL AS MAP<STRING, TIMESTAMP_NTZ>)), typeof(CAST(NULL AS STRUCT<a: TIMESTAMP_NTZ>));

SELECT CAST(array('2024-03-10 02:30:00') AS ARRAY<TIMESTAMP_NTZ>), CAST(array('2024-03-10 02:30:00') AS ARRAY<TIMESTAMP>);

SELECT CAST(map('k', '2024-03-10 02:30:00') AS MAP<STRING, TIMESTAMP_NTZ>), CAST(named_struct('a', '2024-03-10 02:30:00') AS STRUCT<a: TIMESTAMP_NTZ>);

SELECT CAST(array(TIMESTAMP'2024-03-10 01:00:00') AS ARRAY<TIMESTAMP_NTZ>), CAST(array(TIMESTAMP_NTZ'2024-03-10 02:30:00') AS ARRAY<TIMESTAMP>);

SELECT CAST(array(DATE'2024-01-01') AS ARRAY<TIMESTAMP_NTZ>), TRY_CAST(array('x') AS ARRAY<TIMESTAMP_NTZ>);

SELECT CAST(array('x') AS ARRAY<TIMESTAMP_NTZ>);

SELECT CAST(array(1) AS ARRAY<TIMESTAMP_NTZ>);

SELECT CAST(array(true) AS ARRAY<TIMESTAMP_NTZ>);

SELECT CAST(array(TIMESTAMP_NTZ'2024-01-01 00:00:00') AS ARRAY<BIGINT>);

SELECT v, typeof(v) FROM (SELECT CAST(array('2024-03-10 02:30:00', NULL) AS ARRAY<TIMESTAMP_NTZ>) AS v);

-- from_json / from_csv schemas
SELECT from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ'), typeof(from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ'));

SELECT from_json('{"a":["2024-03-10 02:30:00"]}', 'a ARRAY<TIMESTAMP_NTZ>'), typeof(from_json('{"a":["2024-03-10 02:30:00"]}', 'a ARRAY<TIMESTAMP_NTZ>'));

SELECT from_json('["2024-03-10 02:30:00"]', 'ARRAY<TIMESTAMP_NTZ>'), typeof(from_json('["2024-03-10 02:30:00"]', 'ARRAY<TIMESTAMP_NTZ>'));

SELECT from_json('{"a":"2024-03-10 02:30:00", "b": {"c": "2024-03-10 02:30:00"}, "d": {"k": "2024-03-10 02:30:00"}}', 'a TIMESTAMP_NTZ, b STRUCT<c: TIMESTAMP_NTZ>, d MAP<STRING, TIMESTAMP_NTZ>');

SELECT from_csv('2024-03-10 02:30:00,2024-03-10 02:30:00', 'a TIMESTAMP_NTZ, b TIMESTAMP'), typeof(from_csv('2024-03-10 02:30:00', 'a TIMESTAMP_NTZ'));

SELECT from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ').a = TIMESTAMP'2024-03-10 03:30:00';

-- to_csv writes a TIMESTAMP_NTZ with timestampNTZFormat (no zone)
SELECT to_csv(named_struct('a', TIMESTAMP_NTZ'2024-03-10 02:30:00', 'b', 2));

SELECT to_csv(named_struct('a', TIMESTAMP_NTZ'2024-01-01 10:00:00.5'), map('timestampNTZFormat', 'yyyy/MM/dd HH:mm'));

-- to_timestamp_ntz of a number, a boolean, a binary, an interval: Spark reads its string (NULL; CAST_INVALID_INPUT under ANSI)
SELECT to_timestamp_ntz(1), to_timestamp_ntz(true), to_timestamp_ntz(1.5D), to_timestamp_ntz(20240305);

SELECT to_timestamp_ntz(2024), to_timestamp_ntz(X'41'), to_timestamp_ntz(INTERVAL '1' DAY);

SELECT to_timestamp_ntz('a');

SELECT CAST('Infinity' AS TIMESTAMP_NTZ), TRY_CAST('-infinity' AS TIMESTAMP_NTZ), CAST('infinity' AS TIMESTAMP);

-- the common type of a string and a TIMESTAMP_NTZ: STRING, under ANSI TIMESTAMP_NTZ
SELECT typeof(coalesce(TIMESTAMP_NTZ'2024-03-10 02:30:00', 'abc')), coalesce(TIMESTAMP_NTZ'2024-03-10 02:30:00', 'abc');

SELECT typeof(CASE WHEN false THEN '2024-03-10 02:30:00' ELSE TIMESTAMP_NTZ'2024-01-01 10:00:00' END), CASE WHEN true THEN '2024-03-10 02:30:00' ELSE TIMESTAMP_NTZ'2024-01-01 10:00:00' END;

SELECT if(1 > 2, TIMESTAMP_NTZ'2024-01-01 10:00:00', 'b');

SELECT typeof(concat(array('2024-03-10 02:30:00'), array(TIMESTAMP_NTZ'2024-02-29 10:30:00'))), concat(array('2024-03-10 02:30:00'), array(TIMESTAMP_NTZ'2024-02-29 10:30:00'));

SELECT concat(array('abc'), array(TIMESTAMP_NTZ'2024-02-29 10:30:00'));

-- TIMESTAMP_NTZ minus a string: an analysis error, under ANSI the string is a TIMESTAMP_NTZ
SELECT TIMESTAMP_NTZ'2024-03-10 10:30:00' - '2024-03-10';

SELECT '2024-03-10 02:30:00' - TIMESTAMP_NTZ'2024-03-10 10:30:00';

SELECT TIMESTAMP_NTZ'2024-03-10 10:30:00' - '1 day';

-- sum / avg take a TIMESTAMP as the seconds of its instant, not a TIMESTAMP_NTZ
SELECT sum(v), avg(v), try_sum(v), try_avg(v) FROM VALUES (TIMESTAMP'2024-02-29 10:30:00.123456'), (TIMESTAMP'2024-03-10 02:30:00'), (CAST(NULL AS TIMESTAMP)) AS t(v);

SELECT sum(v) FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00') AS t(v);

SELECT avg(v) FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00') AS t(v);

SELECT try_sum(v) FROM VALUES (TIMESTAMP_NTZ'2024-02-29 10:30:00') AS t(v);

-- a TIMESTAMP literal in a DST gap of the session zone is the time after the gap; a TIMESTAMP_NTZ keeps its wall clock
SELECT hour(TIMESTAMP'2024-03-10 02:30:00'), hour(TIMESTAMP_NTZ'2024-03-10 02:30:00'), TIMESTAMP'2024-03-10 02:30:00' || 'x', concat_ws('-', TIMESTAMP'2024-03-10 02:30:00', TIMESTAMP_NTZ'2024-03-10 02:30:00');

SELECT TIMESTAMP'2024-03-10 02:30:00' = TIMESTAMP'2024-03-10 03:30:00', TIMESTAMP_LTZ'2024-03-10 02:30:00', TIMESTAMP'2024-11-03 01:30:00', unix_timestamp(TIMESTAMP'2024-11-03 01:30:00');

SELECT TIMESTAMP'2024-13-10 02:30:00';

-- format_string / printf see a timestamp's internal value: the microseconds of the instant, of an NTZ wall clock as UTC
SELECT format_string('%s', TIMESTAMP'2024-03-10 02:30:00'), format_string('%d %s', TIMESTAMP_NTZ'2024-01-01 10:00:00', 'x'), printf('%d', TIMESTAMP'2024-01-01 10:00:00');

SELECT format_string('%s %s', DATE'2024-01-01', timestamp_seconds(1730626200));

-- what Spark's analyzer rejects for a TIMESTAMP_NTZ (no cast to a number or a boolean)
SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING TIMESTAMP_NTZ'2024-02-29 10:30:00';

SELECT nanvl(CAST('NaN' AS DOUBLE), TIMESTAMP_NTZ'2024-01-01 10:00:00');

SELECT char(TIMESTAMP_NTZ'2024-01-01 10:00:00');

SELECT json_tuple(TIMESTAMP_NTZ'2024-01-01 10:00:00', 'a');

SELECT json_tuple('{"a":1}', 1);

SELECT sequence(TIMESTAMP_NTZ'2024-01-01 10:00:00', 5);

SELECT approx_percentile(col, 0.5, TIMESTAMP_NTZ'2024-01-01 10:00:00') FROM VALUES (0), (1) AS tab(col);

SELECT hll_sketch_estimate(hll_sketch_agg(col)) FROM VALUES (TIMESTAMP_NTZ'2024-01-01 10:00:00') AS tab(col);

SELECT unbase64(TIMESTAMP_NTZ'2024-01-01 10:00:00'), hex(unbase64('abc')), hex(unbase64('QQ'));

-- to_json writes a TIMESTAMP in the session zone, a TIMESTAMP_NTZ without a zone
SELECT to_json(named_struct('v', TIMESTAMP'2024-03-10 02:30:00', 'n', TIMESTAMP_NTZ'2024-03-10 02:30:00', 'a', array(TIMESTAMP'2024-07-01 12:00:00')));

SELECT to_json(named_struct('v', TIMESTAMP'2024-01-01 00:00:00'), map('timestampFormat', 'yyyy/MM/dd HH:mm'));

-- to_timestamp* with a format of a DATE / TIMESTAMP / TIMESTAMP_NTZ value: the format is not used, the microseconds relabeled
SELECT to_timestamp(TIMESTAMP_NTZ'2024-03-05 10:11:12', 'dd/MM/yyyy'), to_timestamp_ntz(TIMESTAMP'2024-03-05 10:11:12', 'dd/MM/yyyy'), to_timestamp_ntz(DATE'2024-03-05', 'yyyy-MM-dd');

-- TIMESTAMP literals where the grammar needs a constant
SELECT * FROM (SELECT TIMESTAMP'2024-01-01 00:00:00' AS k, 1 AS v) PIVOT (sum(v) FOR k IN (TIMESTAMP'2024-01-01 00:00:00'));

SELECT CAST(array('2024-01-01 00:00:00') AS ARRAY<TIMESTAMP_NTZ>);

-- CAST / TRY_CAST of a TIMESTAMP_NTZ to TIMESTAMP_NTZ changes nothing, also for a wall clock in the session zone's
-- spring-forward gap (conf-fuzz seed 9123: the fuzz views cast their NTZ column); to TIMESTAMP it moves forward
-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT CAST(CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS STRING), CAST(try_cast(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP) AS STRING);

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT CAST(CAST(c AS TIMESTAMP_NTZ) AS STRING), CAST(CAST(c AS TIMESTAMP_NTZ) - INTERVAL 1 HOUR AS STRING) FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00'), (NULL) AS v(c) CROSS JOIN (SELECT 1);
