-- ANSI expressions in a session zone with daylight saving.
-- @config spark.sql.ansi.enabled=true
-- @config spark.sql.session.timeZone=America/New_York

-- @setup
CREATE TABLE lz_g1(id INT, s STRING, ts TIMESTAMP, n TIMESTAMP_NTZ, d DATE, i INT, l BIGINT, c DECIMAL(10,2), ivl INTERVAL DAY TO SECOND, ym INTERVAL YEAR TO MONTH) USING parquet;

-- @setup
INSERT INTO lz_g1 VALUES (1, '2024-03-10 03:30:00', TIMESTAMP'2024-03-10 01:30:00', TIMESTAMP_NTZ'2024-03-10 02:30:00', DATE'2024-03-10', 2147483647, 9223372036854775807, 99999999.99, INTERVAL '1 01:00:00' DAY TO SECOND, INTERVAL '1-1' YEAR TO MONTH), (2, '12', NULL, NULL, NULL, 0, 0, 0, NULL, NULL);

SELECT id, string(ts + ivl), string(d + ivl), string(ts + ym), string(d + ym), string(ts - ts), string(n - ts), string(ts - n), string(d - ts) FROM lz_g1 ORDER BY id;

SELECT id, s > ts FROM lz_g1 WHERE id = 1;

SELECT id, s > ts FROM lz_g1 WHERE id = 2;

SELECT i + 1 FROM lz_g1;

SELECT l * 2 FROM lz_g1;

SELECT c * c * c * c FROM lz_g1 ORDER BY 1;

SELECT CAST(s AS INT) FROM lz_g1;

SELECT CAST(s AS INT) FROM lz_g1 WHERE id = 2;

SELECT s + 1 FROM lz_g1 WHERE id = 2;

SELECT i / l FROM lz_g1;

SELECT i % l FROM lz_g1;

SELECT id, ivl * 2, ivl / 2, ym * 2, ym / 5, -ivl, abs(ym), sign(ivl) FROM lz_g1 ORDER BY id;

SELECT ivl / 0 FROM lz_g1;

SELECT ym * i FROM lz_g1;

SELECT sum(ivl), avg(ivl), sum(ym), avg(ym), max(ivl), min(ym) FROM lz_g1;

SELECT CAST(ivl AS STRING), CAST(ym AS STRING), CAST(ivl AS INTERVAL HOUR), CAST(ym AS INTERVAL YEAR), CAST(INTERVAL '5' HOUR AS INT) FROM lz_g1 ORDER BY id;

SELECT element_at(array(1), 2);

SELECT array(1)[1];

SELECT map('a', 1)['b'];

SELECT elt(3, 'a', 'b');

SELECT make_date(2024, 2, 30);

SELECT make_timestamp(2024, 3, 10, 2, 30, 0);

SELECT string(make_timestamp(2024, 3, 10, 2, 30, 0)), string(to_timestamp('2024-03-10 02:30:00')), string(TIMESTAMP'2024-03-10 02:30:00');

SELECT to_date('x');

SELECT to_timestamp('2024-03-10 02:30', 'yyyy-MM-dd HH:mm');

SELECT CAST('a' AS BOOLEAN);

SELECT CAST(300 AS TINYINT);

SELECT CAST(1.5D AS INT), CAST(1e20D AS BIGINT);

SELECT try_cast('a' AS INT), try_add(2147483647, 1), try_divide(1, 0), try_element_at(array(1), 5), try_sum(l) FROM lz_g1;

SELECT sum(l) FROM (SELECT l FROM lz_g1 UNION ALL SELECT l FROM lz_g1);

SELECT id, string(ts), string(date_trunc('DAY', ts)), string(window(ts, '2 hours')) FROM lz_g1 ORDER BY id;

SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm XXX'), string(from_utc_timestamp(ts, 'Asia/Tokyo')), unix_timestamp(ts), to_unix_timestamp(s) FROM lz_g1 WHERE id = 1;

SELECT unix_timestamp(s) FROM lz_g1;

SELECT next_day('2024-01-01', 'xx');

SELECT d + 1, date_add(d, 1), date_sub(d, i) FROM lz_g1 ORDER BY id;

SELECT d + 1Y, d - 1S, 1 + d FROM lz_g1 ORDER BY 1;

SELECT d + 1L FROM lz_g1;

SELECT concat(1, 'a'), coalesce(1, 'a');

SELECT coalesce(1, '2'), if(true, 1, '3'), greatest(1, '5'), array(1, '2');

SELECT 1 = '1', 1 = '1.0';

SELECT 1 IN ('1', '2'), DATE'2024-01-01' = '2024-01-01';

SELECT '1' + '2';

SELECT 2.5 || 'x', true || 1;

SELECT round(2147483647, -1), abs(-2147483648), negative(i) FROM lz_g1;

SELECT size(NULL), sort_array(array(2, NULL, 1)), array_position(array(1), NULL);

SELECT INTERVAL '1' DAY + INTERVAL '2' HOUR, INTERVAL '1' YEAR + INTERVAL '1' MONTH, INTERVAL 1 MONTH 1 DAY;

SELECT INTERVAL '106751991' DAY + INTERVAL '1' DAY;

SELECT string(sequence(ts, ts + INTERVAL 1 DAY, INTERVAL 6 HOURS)), hash(ts, ivl, ym) FROM lz_g1 ORDER BY id;
