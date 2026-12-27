-- ANSI: a NullIntolerant call with a NULL literal is NULL without a conversion of its other arguments (NullPropagation),
-- try_subtract reads a string next to a date or a timestamp as one, and a MAP has no order for greatest / least

-- @matrix spark.sql.ansi.enabled=true,false

-- @setup
CREATE TABLE aua(id INT, s STRING, d DATE, ts TIMESTAMP, n TIMESTAMP_NTZ) USING parquet;

-- @setup
INSERT INTO aua VALUES (1, '2024-01-15', DATE'2024-01-20', TIMESTAMP'2024-01-16 10:20:30', TIMESTAMP_NTZ'2024-01-16 01:02:03'), (2, 'x', DATE'2024-01-20', TIMESTAMP'2024-01-16 10:20:30', TIMESTAMP_NTZ'2024-01-16 01:02:03'), (3, NULL, NULL, NULL, NULL);

SELECT atan2('x', NULL), atan2(NULL, 'x'), round('x', NULL), bround('x', NULL), log('x', NULL), log(NULL, 'x');

SELECT date_format('x', NULL), from_unixtime('x', NULL), from_utc_timestamp('x', NULL), to_utc_timestamp('x', NULL);

SELECT to_char('x', NULL), to_varchar('x', NULL), trunc('x', 'no format'), trunc('x', NULL);

SELECT typeof(round('x', NULL)), typeof(trunc('x', NULL)), typeof(atan2(NULL, 1)), typeof(to_utc_timestamp('x', NULL));

SELECT round(s, NULL), trunc(s, 'nope'), atan2(s, NULL) FROM aua ORDER BY id;

SELECT round(array(1), NULL);

SELECT trunc(s, 'mm') FROM aua WHERE id <> 2 ORDER BY id;

SELECT trunc('x', 'mm');

SELECT try_subtract(ts, s), try_subtract(n, s), try_subtract(d, s) FROM aua ORDER BY id;

SELECT try_subtract(s, ts), try_subtract(s, n), try_subtract(s, d) FROM aua ORDER BY id;

SELECT try_subtract(TIMESTAMP'2024-01-15 10:20:30', '2024-01-15');

SELECT try_subtract(DATE'2024-01-15', 'nope');

SELECT try_add(d, s) FROM aua;

SELECT try_add(ts, s) FROM aua;

SELECT greatest(map('a', 1), map('b', 1));

SELECT least(map('a', 1), NULL);

SELECT greatest(array(map('a', 1)), array(map('b', 1)));
