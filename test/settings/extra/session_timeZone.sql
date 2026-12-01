-- Session time zone: every function that turns an instant into a wall-clock rendering or back.

SELECT current_timezone();

SELECT CAST(timestamp_seconds(0) AS STRING), CAST(timestamp_millis(1700000000123) AS STRING), CAST(timestamp_micros(1700000000123456) AS STRING);

SELECT from_unixtime(0), from_unixtime(1700000000), from_unixtime(1700000000, 'yyyy-MM-dd HH:mm:ss z'), from_unixtime(1700000000, 'yyyy/MM/dd HH:mm XXX');

SELECT unix_timestamp(TIMESTAMP '2024-03-10 12:00:00'), unix_timestamp('2024-03-10 12:00:00'), unix_timestamp('2024-03-10', 'yyyy-MM-dd'), to_unix_timestamp(TIMESTAMP '2024-07-01 00:00:00');

SELECT CAST(TIMESTAMP '2024-07-01 00:00:00 UTC' AS STRING), CAST(TIMESTAMP '2024-07-01 12:30:00+05:30' AS STRING), CAST(TIMESTAMP '2024-07-01 00:00:00' AS STRING);

SELECT CAST(CAST('2024-07-01 12:00:00+00:00' AS TIMESTAMP) AS STRING), CAST(CAST('2024-07-01T12:00:00Z' AS TIMESTAMP) AS STRING), CAST(CAST('2024-07-01 12:00:00 America/New_York' AS TIMESTAMP) AS STRING);

SELECT CAST(TIMESTAMP '2024-03-10 12:00:00' AS BIGINT), CAST(TIMESTAMP '2024-03-10 12:00:00' AS DOUBLE), CAST(CAST(1710072000 AS TIMESTAMP) AS STRING), CAST(CAST(1710072000.5D AS TIMESTAMP) AS STRING);

SELECT CAST(TIMESTAMP '2024-03-10 23:30:00' AS DATE), CAST(DATE '2024-03-10' AS TIMESTAMP), CAST(CAST(DATE '2024-03-10' AS TIMESTAMP) AS STRING);

SELECT hour(timestamp_seconds(1700000000)), minute(timestamp_seconds(1700000000)), day(timestamp_seconds(1700000000)), dayofweek(timestamp_seconds(1700000000)), dayofyear(timestamp_seconds(1700000000)), weekofyear(timestamp_seconds(1700000000)), month(timestamp_seconds(1700000000)), year(timestamp_seconds(1700000000));

SELECT date_trunc('DAY', timestamp_seconds(1700000000)), date_trunc('HOUR', timestamp_seconds(1700000000)), date_trunc('MONTH', timestamp_seconds(1700000000)), trunc(timestamp_seconds(1700000000), 'MM'), CAST(date_trunc('WEEK', timestamp_seconds(1700000000)) AS STRING);

SELECT from_utc_timestamp(TIMESTAMP '2024-07-01 00:00:00', 'America/Los_Angeles'), to_utc_timestamp(TIMESTAMP '2024-07-01 00:00:00', 'Asia/Kolkata'), CAST(from_utc_timestamp(timestamp_seconds(0), 'Australia/Lord_Howe') AS STRING);

SELECT date_format(timestamp_seconds(1700000000), 'yyyy-MM-dd HH:mm:ss'), date_format(timestamp_seconds(1700000000), 'yyyy-MM-dd HH:mm:ss z'), date_format(timestamp_seconds(1700000000), 'HH:mm:ss Z'), date_format(timestamp_seconds(1700000000), 'HH:mm XXX'), date_format(timestamp_seconds(1700000000), 'HH:mm xx'), date_format(timestamp_seconds(1700000000), 'VV'), date_format(timestamp_seconds(1700000000), 'zzzz'), date_format(timestamp_seconds(1700000000), 'O');

SELECT to_timestamp('2024-03-10 12:00:00'), to_timestamp('2024-03-10 12:00:00 +0530', 'yyyy-MM-dd HH:mm:ss Z'), to_timestamp('2024-03-10', 'yyyy-MM-dd'), CAST(to_timestamp(1710072000) AS STRING), CAST(to_timestamp('2024-03-10 12:00:00') AS STRING);

SELECT make_timestamp(2024, 3, 10, 12, 0, 0), make_timestamp(2024, 3, 10, 12, 0, 0, 'UTC'), make_timestamp(2024, 3, 10, 12, 0, 0, 'Asia/Tokyo'), CAST(make_timestamp(2024, 7, 1, 0, 0, 0, 'UTC') AS STRING);

-- DST gap and overlap in America/Los_Angeles (2024-03-10 02:30 does not exist; 2024-11-03 01:30 happens twice)
SELECT CAST(TIMESTAMP '2024-03-10 02:30:00' AS STRING), CAST(TIMESTAMP '2024-11-03 01:30:00' AS STRING), unix_timestamp(TIMESTAMP '2024-03-10 02:30:00'), unix_timestamp(TIMESTAMP '2024-11-03 01:30:00');

SELECT CAST(timestamp_seconds(1710054600) AS STRING), CAST(timestamp_seconds(1710054600 + 3600) AS STRING), CAST(timestamp_seconds(1730619000) AS STRING), CAST(timestamp_seconds(1730619000 + 3600) AS STRING);

SELECT ts, CAST(ts AS STRING), CAST(ts AS DATE), hour(ts), unix_timestamp(ts), date_format(ts, 'yyyy-MM-dd HH:mm:ss') FROM VALUES (timestamp_seconds(0)), (timestamp_seconds(1700000000)), (TIMESTAMP '2024-03-10 12:00:00'), (CAST(NULL AS TIMESTAMP)) AS t(ts) ORDER BY unix_timestamp(ts);

SELECT window.start, window.end, c FROM (SELECT window(ts, '1 day') AS window, count(*) AS c FROM VALUES (timestamp_seconds(1700000000)), (timestamp_seconds(1700050000)), (timestamp_seconds(1700100000)) AS t(ts) GROUP BY window(ts, '1 day')) ORDER BY 1;

SELECT current_timestamp() IS NOT NULL, typeof(current_timestamp()), now() IS NOT NULL, CAST(current_date() AS STRING) = date_format(current_timestamp(), 'yyyy-MM-dd');

SELECT date_add(timestamp_seconds(1700000000), 1) , add_months(timestamp_seconds(1700000000), 1), months_between(timestamp_seconds(1700000000), timestamp_seconds(1690000000)), datediff(timestamp_seconds(1700000000), timestamp_seconds(1690000000)), last_day(timestamp_seconds(1700000000)), next_day(timestamp_seconds(1700000000), 'Mon');

SELECT extract(HOUR FROM timestamp_seconds(1700000000)), date_part('DAY', timestamp_seconds(1700000000)), CAST(timestamp_seconds(1700000000) AS DATE), CAST(timestamp_seconds(1700000000) AS STRING);

-- zone text in a pattern: the wall clock read in that zone, shown in the session zone
SELECT CAST(to_timestamp('2024-07-05 10:00:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING), CAST(to_timestamp('2024-01-05 10:00:00 Europe/Paris', 'yyyy-MM-dd HH:mm:ss VV') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 PST', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 Pacific Daylight Time', 'yyyy-MM-dd HH:mm:ss zzzz') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 GMT+8', 'yyyy-MM-dd HH:mm:ss O') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 GMT+08:00', 'yyyy-MM-dd HH:mm:ss OOOO') AS STRING);

SELECT CAST(to_timestamp('2024-07-05 10:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss XXX') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 +0800', 'yyyy-MM-dd HH:mm:ss xx') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 Z', 'yyyy-MM-dd HH:mm:ss X') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 +0800', 'yyyy-MM-dd HH:mm:ss Z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 +08:30:15', 'yyyy-MM-dd HH:mm:ss ZZZZZ') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 GMT+08:00', 'yyyy-MM-dd HH:mm:ss ZZZZ') AS STRING);

SELECT to_timestamp('2024-07-05 10:00:00 +0800', 'yyyy-MM-dd HH:mm:ss XXX') IS NULL, to_timestamp('2024-07-05 10:00:00 Z', 'yyyy-MM-dd HH:mm:ss x') IS NULL, to_timestamp('2024-07-05 10:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss Z') IS NULL, to_timestamp('2024-07-05 10:00:00 +19:00', 'yyyy-MM-dd HH:mm:ss XXX') IS NULL, to_timestamp('2024-07-05 10:00:00 Asia/Nowhere', 'yyyy-MM-dd HH:mm:ss VV') IS NULL, to_timestamp('2024-07-05 10:00:00 PST', 'yyyy-MM-dd HH:mm:ss VV') IS NULL, to_timestamp('2024-07-05 10:00:00 GMT+8', 'yyyy-MM-dd HH:mm:ss OOOO') IS NULL;

SELECT unix_timestamp('2024-07-05 10:00:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV'), to_unix_timestamp('2024-07-05 10:00:00 PDT', 'yyyy-MM-dd HH:mm:ss z'), unix_timestamp('2024-07-05 10:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss XXX'), CAST(to_date('2024-07-05 23:00:00 PDT', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_date('2024-07-05 23:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss xxx') AS STRING);

-- the zone is read case-insensitively and wins over an offset field; a name of a zone with daylight saving time is that zone
SELECT CAST(to_timestamp('2024-07-05 10:00:00 america/los_angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 pdt', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 CEST', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 America/Los_Angeles +08:00', 'yyyy-MM-dd HH:mm:ss VV xxx') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00UTC+08:00', 'yyyy-MM-dd HH:mm:ssVV') AS STRING);

-- a time in a gap moves forward, a time in an overlap takes the earlier offset (java.time)
SELECT CAST(to_timestamp('2024-03-10 02:30:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING), CAST(to_timestamp('2024-11-03 01:30:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING), CAST(to_timestamp('2024-11-03 01:30:00 PST', 'yyyy-MM-dd HH:mm:ss z') AS STRING);

-- a zone in a cast string follows the seconds only, and is read as ZoneId.of reads it (SHORT_IDS, +h, +hh:m, GMT+8)
SELECT s, CAST(CAST(s AS TIMESTAMP) AS STRING) FROM VALUES ('2024-01-01 10:00:00 Z'), ('2024-01-01 10:00:00UTC'), ('2024-01-01 10:00:00+8'), ('2024-01-01 10:00:00 GMT+8'), ('2024-01-01 10:00:00 PST'), ('2024-01-01 10:00:00 -8:00'), ('2024-01-01 10:00:00+08:3'), ('2024-01-01 10:00:00America/New_York'), ('2024-01-01 10:00-08'), ('2024-01-01 10:00 UTC'), ('2024-01-01 10:00:00 utc') AS t(s);

-- TIMESTAMP_NTZ ignores the zone in the text
SELECT CAST(to_timestamp_ntz('2024-07-05 23:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss xxx') AS STRING), CAST(to_timestamp_ntz('2024-07-05 23:00:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING);

SELECT date_format(timestamp_seconds(1720000000), 'z zzzz'), date_format(timestamp_seconds(1700000000), 'z zzzz'), date_format(timestamp_seconds(1720000000), 'VV O OOOO XXX');

-- negative control: nothing here depends on the zone
SELECT DATE '2024-03-10' + 1, CAST(DATE '2024-03-10' AS STRING), TIMESTAMP_NTZ '2024-03-10 12:00:00' + INTERVAL 1 DAY;

-- DST gaps and overlaps (java.time ofLocal): a time that does not exist moves forward by the gap, an ambiguous one takes the earlier offset
SELECT CAST(CAST('2024-03-10 02:30:00' AS TIMESTAMP) AS STRING), CAST(CAST('2024-10-06 02:15:00' AS TIMESTAMP) AS STRING), CAST(TIMESTAMP '2024-03-10 02:30:00' AS STRING), CAST(TIMESTAMP '2024-10-06 02:15:00' AS STRING), CAST(TIMESTAMP '2024-03-10 02:00:00' AS STRING), CAST(TIMESTAMP '2024-03-10 02:59:59.999999' AS STRING), CAST(TIMESTAMP '2024-03-10 03:00:00' AS STRING);

SELECT unix_timestamp(CAST('2024-03-10 02:30:00' AS TIMESTAMP)), unix_timestamp(CAST('2024-11-03 01:30:00' AS TIMESTAMP)), unix_timestamp(TIMESTAMP '2024-11-03 01:59:59'), unix_timestamp(CAST('2024-04-07 01:45:00' AS TIMESTAMP)), unix_timestamp(CAST('2024-10-06 02:15:00' AS TIMESTAMP)), CAST(TIMESTAMP '2024-11-03 01:30:00' AS BIGINT);

SELECT unix_timestamp('2024-03-10 02:30:00'), unix_timestamp('2024-11-03 01:30:00'), unix_timestamp('2024-04-07 01:45:00'), unix_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss'), to_unix_timestamp('2024-11-03 01:30:00');

SELECT CAST(to_timestamp('2024-03-10 02:30:00') AS STRING), CAST(to_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_timestamp('2024-10-06 02:15:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), unix_timestamp(to_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss')), unix_timestamp(to_timestamp('2024-04-07 01:45:00', 'yyyy-MM-dd HH:mm:ss')), CAST(try_to_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

SELECT CAST(make_timestamp(2024, 3, 10, 2, 30, 0) AS STRING), CAST(make_timestamp(2024, 10, 6, 2, 15, 0) AS STRING), unix_timestamp(make_timestamp(2024, 3, 10, 2, 30, 0)), unix_timestamp(make_timestamp(2024, 11, 3, 1, 30, 0)), unix_timestamp(make_timestamp(2024, 4, 7, 1, 45, 0));

SELECT CAST(make_timestamp(2024, 3, 10, 2, 30, 0, 'America/Los_Angeles') AS STRING), CAST(make_timestamp(2024, 11, 3, 1, 30, 0, 'America/Los_Angeles') AS STRING), CAST(make_timestamp(2024, 10, 6, 2, 15, 0, 'Australia/Lord_Howe') AS STRING), CAST(make_timestamp(2024, 4, 7, 1, 45, 0, 'Australia/Lord_Howe') AS STRING), CAST(make_timestamp(2024, 3, 10, 2, 30, 0, 'UTC') AS STRING);

SELECT CAST(TIMESTAMP '2024-03-10 02:30:00 America/Los_Angeles' AS STRING), CAST(TIMESTAMP '2024-11-03 01:30:00 America/Los_Angeles' AS STRING), CAST(CAST('2024-04-07 01:45:00 Australia/Lord_Howe' AS TIMESTAMP) AS STRING), CAST(to_timestamp('2024-11-03 01:30:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING);

SELECT CAST(to_utc_timestamp(TIMESTAMP '2024-03-10 02:30:00', 'America/Los_Angeles') AS STRING), CAST(to_utc_timestamp(TIMESTAMP '2024-11-03 01:30:00', 'America/Los_Angeles') AS STRING), CAST(to_utc_timestamp(TIMESTAMP '2024-10-06 02:15:00', 'Australia/Lord_Howe') AS STRING), CAST(to_utc_timestamp(TIMESTAMP '2024-04-07 01:45:00', 'Australia/Lord_Howe') AS STRING);

SELECT CAST(from_utc_timestamp(TIMESTAMP '2024-03-10 10:30:00', 'America/Los_Angeles') AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-11-03 08:30:00', 'America/Los_Angeles') AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-11-03 09:30:00', 'America/Los_Angeles') AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-10-05 15:45:00', 'Australia/Lord_Howe') AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-04-06 14:45:00', 'Australia/Lord_Howe') AS STRING);

SELECT unix_seconds(TIMESTAMP '2024-11-03 01:30:00'), unix_millis(TIMESTAMP '2024-11-03 01:30:00'), unix_micros(TIMESTAMP '2024-04-07 01:45:00'), CAST(convert_timezone('UTC', TIMESTAMP '2024-11-03 01:30:00') AS STRING), CAST(convert_timezone('America/Los_Angeles', 'UTC', TIMESTAMP '2024-11-03 01:30:00') AS STRING);

SELECT CAST(timestamp_seconds(1730622600) AS STRING), CAST(timestamp_seconds(1730626200) AS STRING), CAST(timestamp_seconds(1712414700) AS STRING), CAST(timestamp_seconds(1712416500) AS STRING);

-- TIMESTAMP_NTZ is not shifted out of a DST gap (only TIMESTAMP is)
SELECT CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS STRING), CAST(CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS STRING), CAST(to_timestamp_ntz('2024-03-10 02:30:00') AS STRING), CAST(make_timestamp_ntz(2024, 3, 10, 2, 30, 0) AS STRING), CAST(try_cast('2024-10-06 02:15:00' AS TIMESTAMP_NTZ) AS STRING), CAST(to_timestamp_ntz('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

SELECT CAST(from_json('{"t":"2024-03-10 02:30:00"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_csv('2024-03-10 02:30:00', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":"2024-03-10 02:30:00"}', 't TIMESTAMP') AS STRING);

-- a zone suffix on a TIMESTAMP_NTZ field is null, not a cross-version error
SELECT CAST(from_json('{"t":"2024-01-01 10:00:00+05:00"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_csv('2024-01-01 10:00:00+05:00', 't TIMESTAMP_NTZ') AS STRING);

-- an NTZ -> TIMESTAMP cast and comparison move a gap time forward (the NTZ value itself does not move)
SELECT CAST(CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP) AS STRING), CAST(CAST(CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS TIMESTAMP) AS STRING), CAST(CAST(make_timestamp_ntz(2024, 3, 10, 2, 30, 0) AS TIMESTAMP) AS STRING), CAST(CAST(TIMESTAMP_NTZ '2024-10-06 02:15:00' AS TIMESTAMP) AS STRING), CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP) = TIMESTAMP '2024-03-10 02:30:00';

-- hour() of an NTZ value in a gap reads the NTZ wall clock (02), no cast runs
SELECT hour(TIMESTAMP_NTZ '2024-03-10 02:30:00'), hour(CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP));

-- try_cast of an NTZ value normalises a gap wall clock exactly like CAST; the NTZ value itself and hour() do not move
SELECT CAST(try_cast(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP) AS STRING), CAST(try_cast(TIMESTAMP_NTZ '2024-10-06 02:15:00' AS TIMESTAMP) AS STRING), CAST(try_cast(CAST('2024-03-10 02:30:00' AS TIMESTAMP_NTZ) AS TIMESTAMP) AS STRING), hour(TIMESTAMP_NTZ '2024-03-10 02:30:00'), CAST(CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP) AS STRING), hour(try_cast(TIMESTAMP_NTZ '2024-03-10 02:30:00' AS TIMESTAMP));

-- @set spark.sql.legacy.timeParserPolicy=LEGACY
SELECT CAST(to_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_timestamp('2024-10-06 02:15:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_timestamp('2024-03-10 03:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_timestamp('2024-03-10 02:30:00') AS STRING);

-- LEGACY: SimpleDateFormat takes the later offset of an overlap and rejects a gap time
SELECT unix_timestamp('2024-11-03 01:30:00'), unix_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp('2024-03-10 02:30:00'), unix_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp('2024-03-10 03:30:00');

-- LEGACY with ANSI: a gap time is an error
-- @set spark.sql.ansi.enabled=true
SELECT unix_timestamp('2024-03-10 02:30:00');

SELECT unix_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss');

SELECT to_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss');

SELECT unix_timestamp('2024-11-03 01:30:00'), unix_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss');

-- Zone and timestamp arguments that are scalar or correlated subqueries.

SELECT CAST(to_utc_timestamp('2016-08-31', (SELECT 'Asia/Seoul')) AS STRING), CAST(from_utc_timestamp('2016-08-31', (SELECT 'Asia/Seoul')) AS STRING);

SELECT CAST(to_utc_timestamp((SELECT TIMESTAMP '2024-03-10 02:30:00'), 'America/Los_Angeles') AS STRING), unix_timestamp((SELECT TIMESTAMP '2024-03-10 02:30:00'));

SELECT t.i, CAST(to_utc_timestamp(TIMESTAMP '2024-03-10 02:30:00', (SELECT max(v.z) FROM VALUES (1, 'Asia/Seoul'), (2, 'America/Los_Angeles') AS v(i, z) WHERE v.i = t.i)) AS STRING) FROM VALUES (1), (2) AS t(i) ORDER BY t.i;

SELECT CAST(from_utc_timestamp((SELECT max(v.ts) FROM VALUES (1, TIMESTAMP '2024-03-10 10:30:00'), (2, TIMESTAMP '2024-11-03 09:30:00') AS v(i, ts) WHERE v.i = t.i), 'America/Los_Angeles') AS STRING) FROM VALUES (1), (2) AS t(i) ORDER BY t.i;

-- the zone letters of date_format read the offset of the instant (the earlier offset of an overlapping wall clock)
SELECT date_format(TIMESTAMP '2024-11-03 01:30:00', 'XXX'), date_format(TIMESTAMP '2024-11-03 01:30:00', 'z'), date_format(TIMESTAMP '2024-11-03 01:30:00', 'zzzz'), date_format(TIMESTAMP '2024-11-03 01:30:00', 'Z'), date_format(TIMESTAMP '2024-11-03 00:59:59', 'XXX z'), date_format(TIMESTAMP '2024-11-03 02:00:00', 'XXX z');

SELECT date_format(TIMESTAMP '2024-04-07 01:45:00', 'XXX'), date_format(TIMESTAMP '2024-04-07 01:45:00', 'z'), date_format(TIMESTAMP '2024-04-07 01:45:00', 'Z'), date_format(TIMESTAMP '2024-04-07 02:15:00', 'XXX'), date_format(TIMESTAMP '2024-10-06 01:45:00', 'XXX'), date_format(TIMESTAMP '2024-03-10 03:30:00', 'XXX z');

-- timestampadd of a TIMESTAMP_NTZ that is itself in a gap is a wall clock sum: it stays (and is not moved forward)
SELECT CAST(timestampadd(HOUR, 0, TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING), CAST(timestampadd(HOUR, 1, TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING), CAST(timestampadd(DAY, 0, TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING), CAST(timestampadd(MONTH, 0, TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING), CAST(timestampadd(MINUTE, 0, TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING), CAST(dateadd(HOUR, 0, TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING);

SELECT CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' + INTERVAL 1 HOUR AS STRING), CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' + INTERVAL 1 DAY AS STRING), CAST(TIMESTAMP_NTZ '2024-03-10 02:30:00' - INTERVAL 1 HOUR AS STRING), CAST(date_add(TIMESTAMP_NTZ '2024-03-10 02:30:00', 1) AS STRING), CAST(timestampadd(HOUR, 1, TIMESTAMP '2024-03-10 01:30:00') AS STRING);

-- unix_timestamp of a TIMESTAMP_NTZ reads its wall clock as UTC; a TIMESTAMP is read in the session zone
SELECT unix_timestamp(TIMESTAMP_NTZ '2024-07-01 12:00:00'), unix_timestamp(TIMESTAMP '2024-07-01 12:00:00'), unix_timestamp(CAST('2024-07-01 12:00:00' AS TIMESTAMP_NTZ)), unix_timestamp(to_timestamp_ntz('2024-07-01 12:00:00')), unix_timestamp(make_timestamp_ntz(2024, 7, 1, 12, 0, 0)), to_unix_timestamp(TIMESTAMP_NTZ '2024-11-03 01:30:00');

-- a TIMESTAMP_NTZ is not cast to a number
SELECT CAST(TIMESTAMP_NTZ '2024-07-01 12:00:00' AS BIGINT);

SELECT try_cast(TIMESTAMP_NTZ '2024-07-01 12:00:00' AS DOUBLE);

-- an explicit CAST of a TIMESTAMP_NTZ to TIMESTAMP is a plain TIMESTAMP, which Spark casts to a number
SELECT CAST(CAST(TIMESTAMP_NTZ '2024-11-03 01:30:00' AS TIMESTAMP) AS BIGINT), CAST(try_cast(to_timestamp_ntz('2024-11-03 01:30:00') AS TIMESTAMP) AS DOUBLE), CAST(try_cast(TIMESTAMP_NTZ '2024-07-01 12:00:00' AS TIMESTAMP) AS BIGINT);

-- an instant in the later half of an overlap keeps its own offset and zone abbreviation
SELECT from_unixtime(1730622600, 'yyyy-MM-dd HH:mm XXX z'), from_unixtime(1730626200, 'yyyy-MM-dd HH:mm XXX z'), from_unixtime(1730626200, 'Z zzzz'), from_unixtime(1712416500, 'yyyy-MM-dd HH:mm XXX'), from_unixtime(1729992600, 'yyyy-MM-dd HH:mm XXX z');

SELECT date_format(timestamp_seconds(1730622600), 'XXX z'), date_format(timestamp_seconds(1730626200), 'XXX z'), date_format(timestamp_seconds(1712416500), 'XXX'), date_format(timestamp_millis(1730626200000), 'XXX z'), date_format(timestamp_micros(1730626200000000), 'XXX z');

SELECT unix_seconds(timestamp_seconds(1730626200)), unix_millis(timestamp_seconds(1730626200)), unix_micros(timestamp_seconds(1730626200)), CAST(timestamp_seconds(1730626200) AS BIGINT), unix_timestamp(timestamp_seconds(1730626200));

SELECT from_unixtime((SELECT 0), 'yyyy-MM-dd HH:mm:ss'), date_format(timestamp_seconds((SELECT 1730626200)), 'XXX'), unix_seconds(timestamp_seconds((SELECT 1730626200))), unix_timestamp(timestamp_seconds((SELECT 1730626200)));

-- Offset zones in function arguments (java.time.ZoneId forms: +h, +hh:mm, +hhmm, +hh:mm:ss, Z, UTC / GMT / UT prefixes).

SELECT CAST(to_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', '+05:30') AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', '-08:00') AS STRING), CAST(to_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', 'GMT+5') AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', 'UTC-07:00') AS STRING);

SELECT CAST(to_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', z) AS STRING), CAST(from_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', z) AS STRING) FROM VALUES ('+5'), ('+05'), ('+0530'), ('+5:30'), ('-0800'), ('+05:30:15'), ('+18:00'), ('-00:00'), ('Z'), ('UT'), ('UT+1'), ('GMT-8'), ('UTC+05:30:15'), ('GMT+05:30'), ('PST'), ('America/New_York'), (NULL) AS t(z);

SELECT CAST(convert_timezone('+05:30', TIMESTAMP '2024-01-01 12:00:00') AS STRING), CAST(convert_timezone('-08:00', '+05:30', TIMESTAMP '2024-01-01 12:00:00') AS STRING), CAST(convert_timezone('GMT+5', 'UTC-07:00', TIMESTAMP '2024-01-01 12:00:00') AS STRING);

SELECT CAST(make_timestamp(2024, 1, 1, 12, 0, 0, '+05:30') AS STRING), CAST(make_timestamp(2024, 1, 1, 12, 0, 0, 'Z') AS STRING), CAST(make_timestamp_ltz(2024, 1, 1, 12, 0, 0, 'UTC-07:00') AS STRING), CAST(make_timestamp(2024, 1, 1, 12, 0, 0, '-0800') AS STRING);

SELECT CAST(to_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', '+19:00') AS STRING);

SELECT CAST(to_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', 'GMT+19') AS STRING);

SELECT CAST(from_utc_timestamp(TIMESTAMP '2024-01-01 12:00:00', '+05:61') AS STRING);

SELECT CAST(convert_timezone('+24:00', TIMESTAMP '2024-01-01 12:00:00') AS STRING);

SELECT CAST(make_timestamp(2024, 1, 1, 12, 0, 0, 'GMT+') AS STRING);

SELECT CAST(to_utc_timestamp(TIMESTAMP_NTZ '2024-01-01 00:00:00', '+5:3') AS STRING), CAST(to_utc_timestamp(TIMESTAMP_NTZ '2024-01-01 00:00:00', '+05:3') AS STRING), CAST(to_utc_timestamp(TIMESTAMP_NTZ '2024-01-01 00:00:00', 'GMT+5:3') AS STRING);

-- from_json / from_csv TIMESTAMP_NTZ: an explicit timestampNTZFormat that the new parser rejects but the legacy one reads is INCONSISTENT_BEHAVIOR_CROSS_VERSION; the default read has '-' separators only
SELECT from_json('{"a":"2024-3-10 2:30:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss'));

SELECT from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd'));

SELECT from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm'));

SELECT from_csv('2024-3-10 2:30:00', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss'));

SELECT CAST(from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss')) AS STRING), CAST(from_json('{"a":"2024/03/10"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd')) AS STRING), CAST(from_json('{"a":"2024-03-10"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm')) AS STRING);

SELECT CAST(from_json('{"a":"2024/03/10 02:30:00"}', 'a TIMESTAMP_NTZ') AS STRING), CAST(from_csv('2024/03/10 02:30:00', 'a TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"a":"2024-03-10 02:30:00"}', 'a TIMESTAMP_NTZ') AS STRING);

SELECT CAST(CAST('2024/03/10 02:30:00' AS TIMESTAMP) AS STRING), CAST(CAST('2024/03/10 02:30:00' AS TIMESTAMP_NTZ) AS STRING), CAST(to_timestamp('2024/03/10 02:30:00') AS STRING), CAST(to_timestamp_ntz('2024/03/10 02:30:00') AS STRING);

-- from_json: a nested TIMESTAMP is read like a top-level one (the format option with zone letters applied, a DST gap time moved forward)
SELECT CAST(from_json('{"a":["2024-03-10 02:30:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')) AS STRING), CAST(from_json('{"a":["2024-03-10 02:30:00"]}', 'a ARRAY<TIMESTAMP>') AS STRING), CAST(from_json('{"a":{"k":"2024-03-10 02:30:00"}}', 'a MAP<STRING, TIMESTAMP>') AS STRING);

SELECT CAST(from_json('{"a":["2024-03-10 02:30:00+05:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING), CAST(from_json('{"a":{"b":"2024-03-10 02:30:00+05:00"}}', 'a STRUCT<b: TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING), CAST(from_json('{"a":{"k":"2024-03-10 02:30:00+05:00"}}', 'a MAP<STRING, TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING);

SELECT CAST(from_json('{"a":"2024-03-10 02:30:00+05:00"}', 'a TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING), CAST(from_json('{"a":["2024-11-03 01:30:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')) AS STRING);

SELECT CAST(from_json('{"a":["2024/03/10 02:30:00","bad"]}', 'a ARRAY<TIMESTAMP>') AS STRING), CAST(from_json('{"a":["2024-03-10T10:00:00Z"]}', 'a ARRAY<TIMESTAMP>') AS STRING);

SELECT from_json('{"a":["2024-3-10 2:30:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss'));

SELECT CAST(from_json(j, 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING) FROM VALUES ('{"a":["2024-03-10 02:30:00+00:00","2024-03-10 02:30:00-08:00"]}'), ('{"a":["bad"]}'), (CAST(NULL AS STRING)), ('{"a":["2024-11-03 01:30:00-07:00"]}') AS t(j);

-- nested TIMESTAMP strings of several documents in one chunk: plain texts outside a DST gap are read directly, the others (gap times, zones, slashes, invalid dates) by Spark's cast or format
SELECT CAST(from_json(j, 'a ARRAY<TIMESTAMP>, b STRUCT<c: TIMESTAMP>') AS STRING), CAST(from_json(j, 'a ARRAY<TIMESTAMP>, b STRUCT<c: TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')) AS STRING) FROM VALUES ('{"a":["2024-03-10 01:59:59","2024-03-10 02:30:00","2024-03-10T03:00:00.5"],"b":{"c":"2024-11-03 01:30:00"}}'), ('{"a":["2024-01-01","2024-01-01 10:00:00Z","2024-01-01 10:00:00.1234567"],"b":{"c":"2024/01/01 10:00:00"}}'), ('{"a":["2024-04-07 01:45:00","2024-10-06 02:15:00","2024-03-31 01:30:00"],"b":{"c":"1883-11-18 12:00:00"}}'), ('{"a":["9999-12-31 23:59:59","0001-01-01 00:00:00","2024-02-30 00:00:00"]}') AS t(j);

-- FAILFAST reports the first malformed document, also when a later one is checked first
SELECT from_json(j, 'a ARRAY<TIMESTAMP>', map('mode', 'FAILFAST')) FROM VALUES ('{"a":["2024-03-10 02:30:00"]}'), ('{"a":["2024/03/10 02:30:00x"]}'), ('[{"a":["2024-01-01 00:00:00"]}]') AS t(j);

-- zone COLUMNS resolve each row through the zone's offsets (2-hour Troll and 45-minute-style transitions included)
SELECT CAST(to_utc_timestamp(ts, z) AS STRING), CAST(from_utc_timestamp(ts, z) AS STRING), CAST(convert_timezone(z, 'UTC', ts) AS STRING) FROM VALUES (TIMESTAMP '2025-10-26 01:37:07', 'Antarctica/Troll'), (TIMESTAMP '2024-10-27 02:47:36', 'Antarctica/Troll'), (TIMESTAMP '2024-03-31 01:30:00', 'Antarctica/Troll'), (TIMESTAMP '2024-04-07 01:45:00', 'Australia/Lord_Howe'), (TIMESTAMP '2024-10-06 02:15:00', 'Australia/Lord_Howe'), (TIMESTAMP '2024-11-03 01:30:00', 'America/Los_Angeles'), (TIMESTAMP '2024-03-10 02:30:00', 'America/Los_Angeles'), (TIMESTAMP '1883-11-18 12:00:00', 'America/Los_Angeles'), (TIMESTAMP '2024-06-01 12:00:00', '+05:30'), (TIMESTAMP '2024-06-01 12:00:00', 'UTC'), (TIMESTAMP '2024-06-01 12:00:00', CAST(NULL AS STRING)) AS t(ts, z);

-- a large column input (many vectors, zones and eras) gives the same answers whether or not the zones' offsets are cached
SELECT count(*), sum(unix_seconds(to_utc_timestamp(ts, z))), sum(unix_seconds(from_utc_timestamp(ts, z))), sum(unix_seconds(CAST(convert_timezone(z, 'UTC', ts) AS TIMESTAMP))) FROM (SELECT TIMESTAMP '1900-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, i * 3017.5) AS ts, element_at(array('Antarctica/Troll', 'America/Los_Angeles', 'Australia/Lord_Howe', 'Asia/Kolkata', 'Europe/London', '+05:30', 'UTC'), CAST(i % 7 AS INT) + 1) AS z FROM range(60000) AS r(i));

-- a value beyond the zones' offset tables (year 9999) next to Troll, LMT and DST rows in the same vector: only that row is resolved by ICU
SELECT CAST(to_utc_timestamp(ts, z) AS STRING), CAST(from_utc_timestamp(ts, z) AS STRING), CAST(convert_timezone(z, 'UTC', ts) AS STRING), CAST(CAST(CAST(ts AS TIMESTAMP_NTZ) AS TIMESTAMP) AS STRING) FROM VALUES (TIMESTAMP '9999-12-31 12:00:00', 'America/Los_Angeles'), (TIMESTAMP '2025-10-26 01:37:07', 'Antarctica/Troll'), (TIMESTAMP '2024-03-31 01:30:00', 'Antarctica/Troll'), (TIMESTAMP '1883-11-18 12:00:00', 'America/Los_Angeles'), (TIMESTAMP '2024-03-10 02:30:00', 'America/Los_Angeles'), (TIMESTAMP '2024-11-03 01:30:00', 'America/Los_Angeles'), (TIMESTAMP '9999-12-31 12:00:00', 'Antarctica/Troll') AS t(ts, z);

SELECT count(*), sum(unix_seconds(to_utc_timestamp(ts, z))), sum(unix_seconds(from_utc_timestamp(ts, z))), sum(unix_seconds(CAST(CAST(ts AS TIMESTAMP_NTZ) AS TIMESTAMP))) FROM (SELECT CASE WHEN i % 1000 = 999 THEN TIMESTAMP '9999-12-31 12:00:00' ELSE TIMESTAMP '1900-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, i * 3017.5) END AS ts, element_at(array('Antarctica/Troll', 'America/Los_Angeles', 'Australia/Lord_Howe', 'Europe/London'), CAST(i % 4 AS INT) + 1) AS z FROM range(60000) AS r(i));

SELECT CAST(from_utc_timestamp(ts, z) AS STRING) FROM VALUES (TIMESTAMP '2024-11-03 08:30:00', 'America/Los_Angeles'), (TIMESTAMP '2024-11-03 09:30:00', 'America/Los_Angeles'), (TIMESTAMP '2024-11-03 08:30:00', 'PST'), (TIMESTAMP '2024-11-03 08:30:00', 'Europe/London'), (TIMESTAMP '2024-04-06 14:45:00', 'Australia/Lord_Howe'), (TIMESTAMP '2024-04-06 15:15:00', 'Australia/Lord_Howe') AS t(ts, z);

SELECT date_format(ts, 'XXX'), date_format(ts, 'xxx'), date_format(ts, 'z'), date_format(ts, 'Z') FROM VALUES (TIMESTAMP '2024-07-01 12:00:00'), (TIMESTAMP '2024-01-01 12:00:00'), (TIMESTAMP '2024-11-03 01:30:00'), (CAST(NULL AS TIMESTAMP)) AS t(ts);

SET spark.sql.session.timeZone=GMT+19;

SET spark.sql.session.timeZone=+19:00;

SET spark.sql.session.timeZone=+5:3;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET spark.sql.session.timeZone=UT;

SELECT CAST(timestamp_seconds(0) AS STRING);

-- TIMESTAMP_NTZ values: typeof, CASE without ELSE, to_json without a zone, a zone in the text ignored, unix_seconds /
-- unix_millis / unix_micros rejected; next to a TIMESTAMP a gap time moves forward (LA 02:30, Lord Howe 02:15, London 01:30).

SELECT typeof(v), typeof(CASE WHEN b THEN v END), typeof(if(b, v, NULL)), typeof(array(v)), unix_timestamp(CASE WHEN b THEN v END), hour(CASE WHEN b THEN v END), CAST(CASE WHEN b THEN v END AS STRING) FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00', true) AS t(v, b);

SELECT to_json(named_struct('a', v)), to_json(array(v)), to_json(map('k', v)) FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00') AS t(v);

SELECT CAST(to_timestamp_ntz('2024-01-01 10:00:00+05:00') AS STRING), CAST(to_timestamp_ntz('2024-01-01T10:00:00Z') AS STRING), CAST(to_timestamp_ntz('2024-01-01 10:00:00 America/New_York') AS STRING), CAST(CAST('2024-01-01 10:00:00.5-08:00' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00 UTC' AS TIMESTAMP_NTZ) AS STRING);

SELECT unix_seconds(TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT unix_millis(TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT unix_micros(to_timestamp_ntz('2024-01-01 00:00:00'));

SELECT CAST(v AS STRING) FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00'), (TIMESTAMP_NTZ '2024-10-06 02:15:00'), (TIMESTAMP_NTZ '2024-03-31 01:30:00'), (TIMESTAMP '2024-01-01 00:00:00') AS t(v);

SELECT CAST(coalesce(v, TIMESTAMP '2024-01-01 00:00:00') AS STRING), CAST(array(v, TIMESTAMP '2024-01-01 00:00:00')[0] AS STRING), v IN (TIMESTAMP '2024-10-06 02:30:00', TIMESTAMP '2024-03-10 03:30:00', TIMESTAMP '2024-03-31 02:30:00'), v > TIMESTAMP '2024-03-10 03:00:00' FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00'), (TIMESTAMP_NTZ '2024-10-06 02:15:00'), (TIMESTAMP_NTZ '2024-03-31 01:30:00') AS t(v);

SELECT CAST(v + INTERVAL 1 HOUR AS STRING), typeof(v + INTERVAL 1 HOUR), CAST(extract(HOUR FROM v - TIMESTAMP '2024-03-10 03:30:00') AS INT) FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00') AS t(v);

-- A zone in the text of a TIMESTAMP_NTZ cast is validated, then ignored: an unknown zone, an out-of-range offset, a zone
-- after a time without seconds or a lower-case region id is NULL.

SELECT CAST(CAST('2024-01-01 10:00:00 Foo/Bar' AS TIMESTAMP_NTZ) AS STRING), CAST(to_timestamp_ntz('2024-01-01 10:00:00+99:00') AS STRING), CAST(CAST('2024-01-01 10:00:00 xyz' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00Z' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00+05:00' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00 america/new_york' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10Z' AS TIMESTAMP_NTZ) AS STRING);

SELECT CAST(CAST('2024-01-01 10:00:00UTC+01:00' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00 PST' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00GMT' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00 +05' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00+0530' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00.123 Z' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('2024-01-01 10:00:00 UT' AS TIMESTAMP_NTZ) AS STRING);

-- @set spark.sql.session.timeZone=America/Los_Angeles
with
overlap_instants as (
    select timestamp_seconds(1730622600) as ts
    union all
    select timestamp_seconds(1730626200) as ts
),
latest as (
    select max(ts) as ts from overlap_instants
)
select
    unix_timestamp(ts) as epoch_seconds,
    unix_seconds(coalesce(ts, timestamp '1970-01-01 00:00:00')) as first_nonnull_seconds,
    date_format(ts, 'HH:mm XXX') as local_time
from latest;
