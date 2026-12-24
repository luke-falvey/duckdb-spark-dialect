-- Leaves of nested casts and nested store assignment that follow the top-level rules (checked against Spark 3.5).

-- ===== a number or string cast into an interval range inside an array, struct or map: the interval-range rules =====
SELECT cast(1 AS INTERVAL DAY) AS a, cast(array(1) AS ARRAY<INTERVAL DAY>) AS b, cast(named_struct('a', 1) AS STRUCT<a: INTERVAL DAY>) AS c;

SELECT cast(array('1', '-2', NULL) AS ARRAY<INTERVAL DAY>) AS a, cast('1' AS INTERVAL DAY) AS b;

SELECT cast(array(1.5) AS ARRAY<INTERVAL HOUR>) AS a, cast(map(1, 2L) AS MAP<INT, INTERVAL MINUTE>) AS b;

SELECT cast(array('INTERVAL \'3\' DAY') AS ARRAY<INTERVAL DAY>) AS a, cast(array('1 02:03:04.5') AS ARRAY<INTERVAL DAY TO SECOND>) AS b;

SELECT cast(array(interval '1 2:03' DAY TO MINUTE) AS ARRAY<INTERVAL DAY>) AS a, cast(array(interval '1-2' YEAR TO MONTH) AS ARRAY<INTERVAL YEAR>) AS b;

SELECT try_cast(array('x', '2') AS ARRAY<INTERVAL DAY>) AS a;

SELECT cast(array('x') AS ARRAY<INTERVAL DAY>) AS a;

SELECT cast(array(9223372036854775807L) AS ARRAY<INTERVAL DAY>) AS a;

SELECT cast(v AS ARRAY<INTERVAL MINUTE>) AS a FROM VALUES (array(1, 2)), (array(NULL)), (NULL) AS t(v);

-- ===== a struct value stored into a STRUCT column with a TIMESTAMP_NTZ field =====
-- @setup
CREATE TABLE nc_ntz (d STRUCT<x: TIMESTAMP_NTZ>) USING parquet;

INSERT INTO nc_ntz SELECT named_struct('x', timestamp_ntz'2020-01-01 10:00:00');

INSERT INTO nc_ntz VALUES (named_struct('x', timestamp_ntz'2021-01-01 00:00:00'));

INSERT INTO nc_ntz SELECT named_struct('x', timestamp'2022-01-01 00:00:00');

SELECT d.x FROM nc_ntz ORDER BY d.x;

-- @setup
DROP TABLE nc_ntz;
