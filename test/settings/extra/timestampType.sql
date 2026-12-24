-- TIMESTAMP_NTZ: the TIMESTAMP type keyword and a TIMESTAMP literal without a zone part are TIMESTAMP_NTZ (read when
-- the statement is parsed); to_timestamp, try_to_timestamp and make_timestamp return TIMESTAMP_NTZ (read when the
-- function is looked up); timestamp(x), current_timestamp, the *_ltz functions and a literal with a zone stay
-- TIMESTAMP. Literals, casts, nested types, DDL, schema strings, functions, views and controls.

SELECT TIMESTAMP '2024-01-01 10:30:00', typeof(TIMESTAMP '2024-01-01 10:30:00'), TIMESTAMP '2024-01-01 10:30:00+01:00', typeof(TIMESTAMP '2024-01-01 10:30:00+01:00');

SELECT typeof(TIMESTAMP 'epoch'), TIMESTAMP 'epoch', typeof(TIMESTAMP_LTZ '2024-01-01 00:00:00'), typeof(TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT TIMESTAMP '2024-01-01中文';

SELECT CAST('2024-01-01 10:30:00' AS TIMESTAMP), typeof(CAST('2024-01-01 10:30:00' AS TIMESTAMP)), CAST('2024-01-01 10:30:00+01:00' AS TIMESTAMP);

SELECT CAST(DATE '2024-03-10' AS TIMESTAMP), typeof(CAST(DATE '2024-03-10' AS TIMESTAMP)), TRY_CAST('x' AS TIMESTAMP), typeof(TRY_CAST('x' AS TIMESTAMP));

SELECT CAST(1 AS TIMESTAMP);

SELECT typeof(CAST(array('2024-01-01') AS ARRAY<TIMESTAMP>)), typeof(CAST(named_struct('a', '2024-01-01') AS STRUCT<a: TIMESTAMP>)), typeof(CAST(map('k', '2024-01-01') AS MAP<STRING, TIMESTAMP>));

SELECT to_timestamp('2024-01-01 10:30:00'), typeof(to_timestamp('2024-01-01 10:30:00')), to_timestamp('01/02/2024', 'MM/dd/yyyy'), typeof(to_timestamp('01/02/2024', 'MM/dd/yyyy'));

SELECT try_to_timestamp('2024-01-01'), typeof(try_to_timestamp('2024-01-01')), try_to_timestamp('x'), try_to_timestamp('x', 'yyyy'), typeof(try_to_timestamp('x', 'yyyy'));

SELECT make_timestamp(2024, 1, 1, 10, 30, 0), typeof(make_timestamp(2024, 1, 1, 10, 30, 0)), make_timestamp(2024, 1, 1, 10, 30, 0, 'Asia/Kolkata'), typeof(make_timestamp(2024, 1, 1, 10, 30, 0, 'Asia/Kolkata'));

SELECT typeof(timestamp('2024-01-01')), typeof(current_timestamp()), typeof(now()), typeof(localtimestamp()), typeof(to_timestamp_ltz('2024-01-01')), typeof(make_timestamp_ltz(2024, 1, 1, 0, 0, 0)), typeof(timestamp_seconds(1));

SELECT from_json('{"a":"2024-01-01 10:30:00"}', 'a TIMESTAMP'), typeof(from_json('{"a":"2024-01-01 10:30:00"}', 'a TIMESTAMP').a);

SELECT from_csv('2024-01-01 10:30:00', 'a TIMESTAMP'), typeof(from_csv('2024-01-01 10:30:00', 'a TIMESTAMP').a);

SELECT x, typeof(x) FROM VALUES (TIMESTAMP '2024-01-01 00:00:00'), (TIMESTAMP '2024-06-01 12:00:00') AS t(x) ORDER BY x;

SELECT TIMESTAMP '2024-01-01 00:00:00' = DATE '2024-01-01', TIMESTAMP '2024-01-01 10:30:00' + INTERVAL 1 DAY, typeof(TIMESTAMP '2024-01-01 10:30:00' + INTERVAL 1 DAY);

SELECT TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00', typeof(TIMESTAMP '2024-01-02 00:00:00' - TIMESTAMP '2024-01-01 00:00:00');

SELECT typeof(coalesce(TIMESTAMP '2024-01-01 00:00:00', current_timestamp())), typeof(array(TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP_LTZ '2024-01-01 00:00:00'));

-- @setup
CREATE TABLE ts_t (a TIMESTAMP, b ARRAY<TIMESTAMP>) USING parquet;

-- @setup
INSERT INTO ts_t VALUES (TIMESTAMP '2024-01-01 10:30:00', array(TIMESTAMP '2024-01-01 10:30:00'));

SELECT a, typeof(a), b, typeof(b) FROM ts_t;

-- @setup
CREATE TABLE ts_ctas USING parquet AS SELECT TIMESTAMP '2024-01-01 10:30:00' AS a, to_timestamp('2024-01-01') AS b;

SELECT a, typeof(a), b, typeof(b) FROM ts_ctas;

-- a view keeps the timestamp type of its creation (Spark re-parses and analyzes the view's text under the settings it
-- captured); the table keeps its column types
-- @setup
CREATE OR REPLACE TEMPORARY VIEW ts_v AS SELECT TIMESTAMP '2024-01-01 10:30:00' AS a, CAST('2024-01-01' AS TIMESTAMP) AS b, to_timestamp('2024-01-01') AS c;

-- @set spark.sql.timestampType=TIMESTAMP_LTZ
SELECT typeof(a), typeof(b), typeof(c) FROM ts_v;

-- @set spark.sql.timestampType=TIMESTAMP_NTZ
SELECT typeof(a), typeof(b), typeof(c) FROM ts_v;

-- @set spark.sql.timestampType=TIMESTAMP_LTZ
SELECT typeof(a), typeof(b) FROM ts_t;
