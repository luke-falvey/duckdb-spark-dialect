-- SET TIME ZONE and the session time zone setting: forms, echo, validation (plan B2).

SET TIME ZONE 'America/Los_Angeles';

SET spark.sql.session.timeZone;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE 'Asia/Kolkata';

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE '+05:30';

SET spark.sql.session.timeZone;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE INTERVAL 8 HOUR;

SET spark.sql.session.timeZone;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE INTERVAL -3 HOUR;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE INTERVAL '15:40:32' HOUR TO SECOND;

SET spark.sql.session.timeZone;

SET TIME ZONE INTERVAL '-02:30' HOUR TO MINUTE;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE INTERVAL 19 HOUR;

SET TIME ZONE 'Not/A_Zone';

SET spark.sql.session.timeZone=Invalid;

SET spark.sql.session.timeZone=GMT+8;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET spark.sql.session.timeZone=UTC+05:30;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET spark.sql.session.timeZone=PST;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET spark.sql.session.timeZone=Z;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

SET TIME ZONE LOCAL;

SELECT current_timezone() IS NOT NULL;

RESET spark.sql.session.timeZone;

SELECT current_timezone(), CAST(timestamp_seconds(0) AS STRING);

-- Zone ids are case-sensitive in Spark (ZoneId.of): lower-case ids are rejected, the setting keeps its value.

SET spark.sql.session.timeZone = utc;

SET spark.sql.session.timeZone = America/los_angeles;

SET spark.sql.session.timeZone = gmt+5;

SET spark.sql.session.timeZone = est;

SELECT current_timezone();

-- A TIMESTAMP_NTZ column stays a TIMESTAMP_NTZ through views, subqueries, CTEs and UNION: unix_timestamp reads it as UTC.

SET TIME ZONE 'America/Los_Angeles';

CREATE TABLE ntz_col (x TIMESTAMP_NTZ, y TIMESTAMP) USING parquet;

INSERT INTO ntz_col VALUES (TIMESTAMP_NTZ '2024-11-03 01:30:00', TIMESTAMP '2024-11-03 01:30:00');

SELECT unix_timestamp(x), unix_timestamp(y), to_unix_timestamp(x), to_unix_timestamp(y) FROM ntz_col;

SELECT unix_timestamp((SELECT x FROM ntz_col)), unix_timestamp(x) FROM (SELECT x FROM ntz_col);

CREATE VIEW ntz_view AS SELECT x FROM ntz_col;

SELECT unix_timestamp(x) FROM ntz_view;

WITH w AS (SELECT x FROM ntz_col) SELECT unix_timestamp(x) FROM w;

SELECT unix_timestamp(x) FROM (SELECT x FROM ntz_col UNION ALL SELECT x FROM ntz_col);

CREATE TABLE ntz_ctas USING parquet AS SELECT x FROM ntz_col;

SELECT unix_timestamp(x) FROM ntz_ctas;

SELECT CAST(x AS BIGINT) FROM ntz_col;

SELECT CAST(x AS TIMESTAMP) = y, x = y FROM ntz_col;

-- The instant of timestamp_seconds survives CAST(... AS TIMESTAMP) (a no-op): the PST half of the 2024-11-03 overlap.

SELECT unix_seconds(CAST(timestamp_seconds(1730626200) AS TIMESTAMP)), date_format(CAST(timestamp_seconds(1730626200) AS TIMESTAMP), 'HH:mm z');

-- Through a subquery column both the epoch seconds and the zone name still identify the later (PST) instant.

SELECT unix_seconds(s), date_format(s, 'HH:mm z') FROM (SELECT timestamp_seconds(1730626200) AS s);

SET TIME ZONE 'UTC';

-- A TIMESTAMP_NTZ column combined with a TIMESTAMP column widens to TIMESTAMP (set operations, greatest / least, CASE,
-- arrays, map values); two TIMESTAMP_NTZ columns stay TIMESTAMP_NTZ.

SET TIME ZONE 'America/Los_Angeles';

CREATE TABLE ntz_mix (x TIMESTAMP_NTZ, y TIMESTAMP, b BOOLEAN) USING parquet;

INSERT INTO ntz_mix VALUES (TIMESTAMP_NTZ '2024-06-01 12:00:00', TIMESTAMP '2024-06-01 12:00:00', true);

SELECT unix_timestamp(v), CAST(v AS STRING) AS s FROM (SELECT x AS v FROM ntz_mix UNION ALL SELECT y FROM ntz_mix);

SELECT unix_timestamp(v) FROM (SELECT y AS v FROM ntz_mix UNION ALL SELECT x FROM ntz_mix);

SELECT unix_timestamp(v) FROM (SELECT x AS v FROM ntz_mix UNION SELECT y FROM ntz_mix);

SELECT unix_timestamp(v) FROM (SELECT x AS v FROM ntz_mix INTERSECT SELECT y FROM ntz_mix);

SELECT unix_timestamp(v) FROM (SELECT x AS v FROM ntz_mix EXCEPT SELECT y FROM ntz_mix);

SELECT unix_timestamp(v) FROM (SELECT x AS v FROM ntz_mix UNION ALL SELECT x FROM ntz_mix);

SELECT unix_timestamp(greatest(x, y)), unix_timestamp(least(x, y)), CAST(greatest(x, y) AS BIGINT) FROM ntz_mix;

SELECT unix_timestamp(CASE WHEN b THEN x ELSE y END), unix_timestamp(CASE WHEN b THEN y ELSE x END) FROM ntz_mix;

SELECT unix_timestamp(CASE WHEN true THEN x ELSE y END) FROM ntz_mix;

SELECT unix_timestamp(coalesce(x, y)), unix_timestamp(nvl(y, x)), unix_timestamp(if(b, x, y)) FROM ntz_mix;

SELECT unix_timestamp(array(x, y)[0]), unix_timestamp(array(x, y)[1]) FROM ntz_mix;

SELECT unix_timestamp(map_values(map(1, x, 2, y))[0]) FROM ntz_mix;

-- A TIMESTAMP_NTZ column against a TIMESTAMP: the NTZ value is cast to TIMESTAMP first, which moves a time in a spring-forward
-- gap to the time after it. Functions that read the NTZ value itself see the wall clock as stored.

CREATE TABLE ntz_gap (x TIMESTAMP_NTZ, y TIMESTAMP) USING parquet;

INSERT INTO ntz_gap VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00', TIMESTAMP '2024-03-10 03:30:00');

CREATE TABLE ts_gap (t TIMESTAMP) USING parquet;

SELECT x = y, x < y, x > y, x <=> y FROM ntz_gap;

SELECT count(*) FROM ntz_gap AS a JOIN ntz_gap AS b ON a.x = b.y;

SELECT date_format(x, 'yyyy-MM-dd HH:mm'), hour(x), CAST(x AS STRING), unix_timestamp(x) FROM ntz_gap;

SELECT CAST(greatest(x, y) AS STRING) AS g, CAST(v AS STRING) AS s FROM ntz_gap, (SELECT x AS v FROM ntz_gap UNION ALL SELECT y FROM ntz_gap);

INSERT INTO ts_gap SELECT x FROM ntz_gap;

SELECT CAST(t AS STRING), unix_timestamp(t) FROM ts_gap;

-- Every implicit TIMESTAMP_NTZ -> TIMESTAMP coercion moves a gap time forward: array(), coalesce / nvl / ifnull / nvl2,
-- IN, a comparison with a TIMESTAMP literal (also inside a filter), VALUES rows and INSERT of a TIMESTAMP_NTZ literal.

SELECT CAST(array(x, y)[0] AS STRING), CAST(map(1, x, 2, y)[1] AS STRING) FROM ntz_gap;

SELECT CAST(coalesce(x, y) AS STRING), CAST(coalesce(y, x) AS STRING), CAST(nvl(x, y) AS STRING), CAST(ifnull(x, y) AS STRING), CAST(nvl2(x, x, y) AS STRING) FROM ntz_gap;

SELECT x IN (y), x IN (y, TIMESTAMP '2000-01-01 00:00:00'), y IN (x), x IN (TIMESTAMP '2024-03-10 03:30:00') FROM ntz_gap;

SELECT x > TIMESTAMP '2024-03-10 03:00:00', x = TIMESTAMP '2024-03-10 03:30:00', TIMESTAMP '2024-03-10 03:30:00' = x, CAST(x AS TIMESTAMP) > TIMESTAMP '2024-03-10 03:00:00' FROM ntz_gap;

SELECT count(*) FROM ntz_gap WHERE x > TIMESTAMP '2024-03-10 03:00:00';

SELECT count(*) FROM ntz_gap WHERE x IN (TIMESTAMP '2024-03-10 03:30:00', TIMESTAMP '2000-01-01 00:00:00');

SELECT CAST(v AS STRING) FROM VALUES (TIMESTAMP_NTZ '2024-03-10 02:30:00'), (TIMESTAMP '2024-03-10 03:30:00') AS t(v);

SELECT CAST(v AS STRING) FROM VALUES (TIMESTAMP '2024-03-10 03:30:00'), (TIMESTAMP_NTZ '2024-03-10 02:30:00') AS t(v);

INSERT INTO ts_gap VALUES (TIMESTAMP_NTZ '2024-03-10 02:45:00');

SELECT CAST(t AS STRING) FROM ts_gap ORDER BY t;

-- Arithmetic with a TIMESTAMP_NTZ uses its wall clock: a TIMESTAMP operand is cast to TIMESTAMP_NTZ instead.

SELECT CAST(extract(HOUR FROM x - y) AS INT), CAST(extract(HOUR FROM y - x) AS INT), CAST(x + INTERVAL 1 HOUR AS STRING), CAST(x - INTERVAL 1 HOUR AS STRING) FROM ntz_gap;

-- to_timestamp / date_trunc cast a TIMESTAMP_NTZ to TIMESTAMP (a gap time moves forward); timestampadd of a
-- TIMESTAMP_NTZ is wall clock arithmetic and stays TIMESTAMP_NTZ.

SELECT CAST(to_timestamp(x) AS STRING), CAST(date_trunc('HOUR', x) AS STRING), CAST(to_timestamp(TIMESTAMP_NTZ '2024-03-10 02:30:00') AS STRING) FROM ntz_gap;

SELECT CAST(timestampadd(DAY, 1, TIMESTAMP_NTZ '2024-03-09 02:30:00') AS STRING), CAST(timestampadd(HOUR, 1, TIMESTAMP_NTZ '2024-03-10 01:30:00') AS STRING), CAST(timestampadd(DAY, 1, x) AS STRING), typeof(timestampadd(DAY, 1, x)), CAST(dateadd(MINUTE, 30, x) AS STRING) FROM ntz_gap;

SET spark.sql.ansi.enabled = true;

SELECT CAST('2024-01-01 10:00:00 Foo/Bar' AS TIMESTAMP_NTZ);

SELECT CAST(CAST('2024-01-01 10:00:00+05:00' AS TIMESTAMP_NTZ) AS STRING);

select timestamp_ntz'2024-01-01' union all select 'abc';

with
    mixed as (
        select timestamp_ntz'2024-01-01' as wall
        union all
        select '2024-03-10 02:30:00+05:30'
    )
select typeof(wall), cast(wall as string) from mixed order by wall;

SET spark.sql.ansi.enabled = false;

SET TIME ZONE 'UTC';
