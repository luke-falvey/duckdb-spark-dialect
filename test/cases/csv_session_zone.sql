-- to_csv of timestamps outside UTC: the offset of the session zone, and the instants inside arrays, maps, structs

-- @setup
SET spark.sql.session.timeZone=America/New_York;

SELECT to_csv(struct(timestamp'1880-01-01 01:02:03.123456', timestamp'2024-07-01 01:02:03', timestamp_ntz'2024-07-01 01:02:03', date'2024-07-01'));

SELECT to_csv(struct(a, CAST(NULL AS TIMESTAMP)), map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV z XXX')) FROM (SELECT timestamp'2024-01-01 01:02:03' a FROM range(1));

SELECT to_csv(struct(timestamp'2024-11-03 01:30:00', timestamp'2024-03-10 02:30:00')), to_json(struct(timestamp'2024-11-03 01:30:00' a));

SELECT to_csv(struct(array(timestamp'2024-11-03 00:30:00', NULL), named_struct('a', timestamp_ntz'2024-11-03 00:30:00', 'b', map(1, timestamp'2024-11-03 00:30:00'))));

SELECT to_csv(struct(map(timestamp'2024-11-03 00:30:00', 1)));

-- @setup
SET spark.sql.session.timeZone=+05:30;

SELECT to_csv(struct(timestamp'2024-07-01 01:02:03')), to_csv(struct(timestamp'2024-07-01 01:02:03'), map('timestampFormat', 'xx O'));

SELECT format_string('%s', array(timestamp'2024-11-03 00:30:00'));
