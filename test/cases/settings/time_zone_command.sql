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

-- Through a subquery column the instant is lost (the earlier, PDT offset of the overlap is used).

SELECT unix_seconds(s), date_format(s, 'HH:mm z') FROM (SELECT timestamp_seconds(1730626200) AS s);

SET TIME ZONE 'UTC';
