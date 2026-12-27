-- A session zone with daylight saving: day-time intervals of a day or more, sequences, hashes and windows of TIMESTAMPs.
-- @config spark.sql.session.timeZone=America/New_York

-- @setup
CREATE TABLE dst_a(id INT, ts TIMESTAMP, n TIMESTAMP_NTZ, d DATE, h INT) USING parquet;

-- @setup
INSERT INTO dst_a VALUES (1,TIMESTAMP'2024-03-09 12:30:00',TIMESTAMP_NTZ'2024-03-10 12:30:00',DATE'2024-03-10',24),(2,TIMESTAMP'2024-03-10 01:30:00',TIMESTAMP_NTZ'2024-03-10 03:30:00',DATE'2024-03-09',26),(3,TIMESTAMP'2024-11-02 12:00:00',TIMESTAMP_NTZ'2024-11-03 12:00:00',DATE'2024-11-03',-24),(4,TIMESTAMP'2024-07-04 12:00:00',TIMESTAMP_NTZ'2024-07-05 12:00:00',DATE'2024-07-04',48);

-- @setup
CREATE TABLE dst_b(id INT, ts TIMESTAMP, n TIMESTAMP_NTZ, d DATE, st STRUCT<a:TIMESTAMP,b:TIMESTAMP_NTZ>, arr ARRAY<TIMESTAMP>, i INTERVAL DAY TO SECOND) USING parquet;

-- @setup
INSERT INTO dst_b SELECT 1, TIMESTAMP'2024-03-09 12:30:00', TIMESTAMP_NTZ'2024-03-10 02:30:00', DATE'2024-03-10', named_struct('a', TIMESTAMP'2024-03-09 12:30:00', 'b', TIMESTAMP_NTZ'2024-03-10 02:30:00'), array(TIMESTAMP'2024-03-09 12:30:00', NULL), INTERVAL '1 02:00:00' DAY TO SECOND UNION ALL SELECT 2, TIMESTAMP'2024-07-01 00:00:00', TIMESTAMP_NTZ'2024-07-01 00:00:00', DATE'2024-07-01', NULL, NULL, NULL;

SELECT id, string(ts + INTERVAL '24' HOUR), string(ts + INTERVAL '1' DAY), string(ts + INTERVAL 24 HOUR), string(ts + INTERVAL '26' HOUR), string(ts + INTERVAL '1 02' DAY TO HOUR), string(ts - INTERVAL '24' HOUR) FROM dst_a ORDER BY id;

SELECT id, string(ts + make_dt_interval(0, h)), string(ts + make_dt_interval(1, h)), string(ts - make_dt_interval(0, h)), string(ts + make_interval(0,0,0,0,h)), string(ts + INTERVAL '1' HOUR * h) FROM dst_a ORDER BY id;

SELECT id, string(ts + (n - ts)), string(ts + INTERVAL 1440 MINUTES), string(ts + INTERVAL 86400 SECONDS), string(ts + INTERVAL '1440' MINUTE) FROM dst_a ORDER BY id;

SELECT id, string(n + INTERVAL '24' HOUR), string(n + make_dt_interval(0, h)) FROM dst_a ORDER BY id;

SELECT id, string(d + INTERVAL '24' HOUR), string(d + make_dt_interval(0, h)), string(d + INTERVAL '26' HOUR) FROM dst_a ORDER BY id;

SELECT string(TIMESTAMP'2024-03-09 12:30:00' + INTERVAL '24' HOUR), string(TIMESTAMP'2024-03-09 12:30:00' + INTERVAL 24 HOURS), string(TIMESTAMP'2024-03-09 12:30:00' + INTERVAL 1 DAY 1 HOUR);

SELECT id, timestampdiff(HOUR, ts, n), timestampdiff(MINUTE, ts, n), timestampdiff(SECOND, ts, n), timestampdiff(DAY, ts, n), timestampdiff(WEEK, n, ts), timestampdiff(MICROSECOND, ts, n), timestampdiff(MONTH, d, ts), timestampdiff(MILLISECOND, n, ts) FROM dst_a ORDER BY id;

SELECT id, datediff(HOUR, ts, n), date_diff(MINUTE, d, ts) FROM dst_a ORDER BY id;

SELECT id, string(timestampadd(HOUR, 24, ts)), string(timestampadd(DAY, 1, ts)), string(timestampadd(MINUTE, 1440, ts)), string(dateadd(HOUR, h, ts)), string(dateadd(WEEK, 1, ts)), string(timestampadd(MONTH, 1, ts)) FROM dst_a ORDER BY id;

SELECT id, hash(ts), xxhash64(ts), hash(n), xxhash64(n), hash(d), hash(id, ts), hash(array(ts)), hash(struct(ts, n)), hash(map_values(map(1, ts))) FROM dst_a ORDER BY id;

SELECT hash(TIMESTAMP'2024-03-09 12:30:00'), xxhash64(TIMESTAMP'2024-03-09 12:30:00'), hash(TIMESTAMP_NTZ'2024-03-09 12:30:00');

SELECT string(ts), count(*) FROM dst_a GROUP BY ts ORDER BY ts;

SELECT string(CAST(ts AS BIGINT)), string(CAST(ts AS DOUBLE)), string(CAST(ts AS DECIMAL(20,3))), string(ts - n), string(n - d), string(ts - d) FROM dst_a ORDER BY id;

SELECT string(array(ts)), to_json(map('a', ts)), string(from_utc_timestamp(ts, 'Asia/Tokyo')), string(to_utc_timestamp(ts, 'Asia/Tokyo')), string(from_utc_timestamp(n, 'Asia/Tokyo')), string(date_trunc('HOUR', ts)), string(date_trunc('WEEK', ts)), string(date_trunc('MONTH', n)) FROM dst_a ORDER BY id;

SELECT string(window.start), string(window.end), count(*) FROM dst_a GROUP BY window(ts, '1 day') ORDER BY 1;

SELECT string(window(ts, '2 hours', '1 hour').start) w FROM dst_a ORDER BY 1;

SELECT string(session_window.start), string(session_window.end), count(*) FROM dst_a GROUP BY session_window(ts, '1 day') ORDER BY 1;

SELECT string(session_window(ts, '1 month').end) w FROM dst_a ORDER BY 1;

SELECT string(session_window(ts, '24 hours').end) w FROM dst_a ORDER BY 1;

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-09 22:00:00', TIMESTAMP'2024-03-10 06:00:00', INTERVAL 2 HOURS)) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-09 02:30:00', TIMESTAMP'2024-03-12 02:30:00', INTERVAL 1 DAY)) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-09 02:30:00', TIMESTAMP'2024-03-12 02:30:00', INTERVAL '24' HOUR)) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-09 02:30:00', TIMESTAMP'2024-03-12 02:30:00', INTERVAL 36 HOURS)) x);

SELECT string(x) FROM (SELECT explode(sequence(DATE'2024-03-09', DATE'2024-03-12', INTERVAL 1 DAY)) x);

SELECT string(make_timestamp(2024, 3, 10, 2, 30, 0)), string(make_timestamp(2024, 3, 10, 2, 30, 0, 'UTC')), string(make_timestamp_ltz(2024, 3, 10, 2, 30, 0)), string(make_timestamp(2024, 3, 10, 2, 30, 0, 'Asia/Tokyo'));

SELECT string(from_json('{"a":"2024-03-10 02:30:00","b":"2024-03-10T02:30:00"}', 'a TIMESTAMP, b TIMESTAMP_NTZ')), string(from_csv('2024-03-10 02:30:00', 'a TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')));

SELECT string(TIMESTAMP'2024-07-04 12:00:00 Europe/London'), string(try_to_timestamp('2024-03-10 02:30:00')), string(to_timestamp('10/03/2024', 'dd/MM/yyyy')), string(timestamp_millis(1710055800123)), string(timestamp_seconds(1.5)), string(to_timestamp('2024-03-10 02:30:00 UTC', 'yyyy-MM-dd HH:mm:ss VV'));

SELECT months_between(ts, n), add_months(ts, 1), last_day(ts), trunc(ts, 'MM'), dayofyear(ts), string(max(ts) OVER ()), string(min(n) OVER ()) FROM dst_a ORDER BY id;

SELECT id, count(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '24' HOUR PRECEDING AND CURRENT ROW), count(*) OVER (ORDER BY ts RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND INTERVAL '26' HOUR FOLLOWING) FROM dst_a ORDER BY id;

SELECT try_add(DATE'2024-03-10', make_interval(0,0,0,0,26)), try_subtract(DATE'2024-03-10', make_interval(0,0,0,0,26)), try_add(DATE'2024-03-10', make_interval(0,0,0,1,0)), try_add(DATE'2024-03-10', INTERVAL '26' HOUR), try_subtract(DATE'2024-03-10', make_interval(0,1,0,0,0));

SELECT percentile_approx(ts, 0.5) IS NOT NULL, string(mode(ts)), approx_count_distinct(ts), count(DISTINCT ts) FROM dst_a;

SELECT crc32(string(ts)), encode(string(ts), 'UTF-8'), concat(ts, '|', n), ts || 'x', string(greatest(ts, n)), string(coalesce(n, ts)), string(least(d, ts)) FROM dst_a ORDER BY id;

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP_NTZ'2024-03-09 02:30:00', TIMESTAMP_NTZ'2024-03-12 02:30:00', INTERVAL 1 DAY)) x);

SELECT typeof(sequence(TIMESTAMP_NTZ'2024-03-09 02:30:00', TIMESTAMP_NTZ'2024-03-12 02:30:00', INTERVAL 1 DAY)), typeof(sequence(TIMESTAMP'2024-03-09 02:30:00', TIMESTAMP'2024-03-12 02:30:00', INTERVAL 1 DAY));

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-01-31 02:30:00', TIMESTAMP'2024-06-30 02:30:00', INTERVAL 1 MONTH)) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-12 02:30:00', TIMESTAMP'2024-03-09 02:30:00', INTERVAL '-1' DAY)) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-11-02 00:30:00', TIMESTAMP'2024-11-04 00:30:00', INTERVAL 12 HOURS)) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-11-02 00:30:00', TIMESTAMP'2024-11-04 00:30:00', make_interval(0,0,0,0,24))) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-09 00:30:00', TIMESTAMP'2024-03-12 00:30:00', make_interval(0,0,0,1,1))) x);

SELECT string(x) FROM (SELECT explode(sequence(TIMESTAMP'2024-03-09 00:30:00', TIMESTAMP'2024-03-12 00:30:00')) x);

SELECT string(x) FROM (SELECT explode(sequence(ts, ts + INTERVAL 3 DAYS, i)) x FROM dst_b);

SELECT size(sequence(ts, ts + INTERVAL 400 DAYS, INTERVAL 1 HOUR)) FROM dst_b ORDER BY id;

SELECT string(x) FROM (SELECT explode(sequence(DATE'2024-03-09', DATE'2024-03-11', INTERVAL '24' HOUR)) x);

SELECT string(x) FROM (SELECT explode(sequence(DATE'2024-03-09', TIMESTAMP'2024-03-11 05:00:00', INTERVAL 12 HOURS)) x);

SELECT sequence(TIMESTAMP'2024-03-09 00:30:00', TIMESTAMP'2024-03-08 00:30:00', INTERVAL 1 HOUR);

SELECT sequence(TIMESTAMP'2024-03-09 00:30:00', NULL, INTERVAL 1 HOUR);

SELECT sequence(TIMESTAMP'2024-03-09 00:30:00', TIMESTAMP'2024-03-09 00:30:00', INTERVAL 0 HOUR) = array(TIMESTAMP'2024-03-09 00:30:00');

SELECT id, hash(st), hash(arr), xxhash64(st, arr), hash(st.a, st.b), hash(i) FROM dst_b ORDER BY id;

SELECT id, string(ts + i), string(ts - i), string(n + i), string(d + i), string(i + ts) FROM dst_b ORDER BY id;

SELECT id, string(st), string(arr), to_json(st), to_json(arr) FROM dst_b ORDER BY id;

SELECT string(ts + INTERVAL '24' HOUR) AS x, count(*) FROM dst_b GROUP BY ts + INTERVAL '24' HOUR ORDER BY 1;

SELECT id FROM dst_b WHERE ts + INTERVAL '24' HOUR = TIMESTAMP'2024-03-10 12:30:00';

SELECT id FROM dst_b WHERE ts BETWEEN TIMESTAMP'2024-03-10 12:30:00' - INTERVAL '24' HOUR AND TIMESTAMP'2024-03-10 12:30:00';

SELECT string(try_add(ts, INTERVAL '24' HOUR)), string(try_subtract(ts, INTERVAL '-24' HOUR)) FROM dst_b ORDER BY id;

SELECT string(CAST('2024-03-09 12:30:00' AS TIMESTAMP) + INTERVAL '48' HOUR), string('2024-03-09 12:30:00' + INTERVAL '48' HOUR);

SELECT id, string(CAST(n AS TIMESTAMP)), string(CAST(arr AS ARRAY<TIMESTAMP_NTZ>)), string(CAST(st AS STRUCT<a:DATE,b:TIMESTAMP>)) FROM dst_b ORDER BY id;

SELECT string(array_max(arr)), array_contains(arr, TIMESTAMP'2024-03-09 12:30:00'), string(transform(arr, x -> x + INTERVAL '24' HOUR)), string(array_position(arr, TIMESTAMP'2024-03-09 12:30:00')) FROM dst_b ORDER BY id;

SELECT string(min(ts)), string(max(n)), string(percentile(i, 0.5)), string(max_by(ts, id)), string(avg(i)), string(sum(i)) FROM dst_b;

SELECT string(lag(ts) OVER (ORDER BY id)), string(ts - lag(ts) OVER (ORDER BY id)) FROM dst_b;

SELECT string(timestamp_micros(1710055800000000)), string(to_timestamp(1710055800)), string(CAST(1710055800.5 AS TIMESTAMP)), string(CAST(1710055800.5D AS TIMESTAMP)), string(from_unixtime(1710055800, 'yyyy-MM-dd HH:mm z'));

SELECT string(date_format(ts, 'xxx')), extract(HOUR FROM ts), extract(HOUR FROM n), extract(TIMEZONE FROM ts) FROM dst_b;

SELECT string(floor(unix_timestamp(ts) / 3600)), unix_seconds(ts), unix_millis(ts), string(ts::date), string(ts::string), ts::bigint FROM dst_b ORDER BY id;

SELECT string(TIMESTAMP'2024-03-10 02:30:00'), string(TIMESTAMP'2024-03-10 02:30:00' + INTERVAL 0 HOURS), string(to_timestamp_ltz('2024-03-10 02:30:00')), string(localtimestamp() IS NOT NULL), string(CAST(DATE'2024-03-10' AS TIMESTAMP) + INTERVAL '3' HOUR);

SELECT DATE'2024-03-10' + make_interval(0,0,0,0,23), DATE'2024-11-03' + make_interval(0,0,0,0,24), DATE'2024-11-03' + make_interval(0,0,0,0,25), DATE'2024-11-04' - make_interval(0,0,0,0,24), DATE'2024-11-04' - make_interval(0,0,0,0,25), DATE'2024-11-04' - make_interval(0,0,0,0,26);

SELECT d + make_interval(0,0,0,0,h) FROM VALUES (DATE'2024-11-03', 24), (DATE'2024-11-03', 25), (DATE'2024-03-10', 23), (DATE'2024-03-10', -1) t(d, h);
