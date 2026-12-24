-- @exact
-- Interval range table columns (decision D6): types, store assignment, nested columns, and the type syntax.

-- @setup
CREATE TABLE irc (d INTERVAL DAY, h INTERVAL HOUR, ym INTERVAL YEAR TO MONTH, s STRUCT<f: INTERVAL DAY>, a ARRAY<INTERVAL DAY TO SECOND>, m MAP<INT, INTERVAL MINUTE>) USING parquet;

-- @setup
INSERT INTO irc VALUES (INTERVAL '1' DAY, INTERVAL '30' HOUR, INTERVAL '1-2' YEAR TO MONTH, named_struct('f', INTERVAL '3' DAY), array(INTERVAL '1 02:03:04' DAY TO SECOND), map(1, INTERVAL '5' MINUTE));

SELECT typeof(d), typeof(h), typeof(ym), typeof(s), typeof(a), typeof(m) FROM irc;

SELECT CAST(d AS STRING), CAST(h AS STRING), CAST(ym AS STRING), CAST(s.f AS STRING) AS sf, CAST(a[0] AS STRING), CAST(m[1] AS STRING) FROM irc;

SELECT typeof(d + h), CAST(d + h AS STRING), d < h, typeof(coalesce(d, h)) FROM irc;

SELECT extract(day FROM h), extract(hour FROM h), date_part('year', ym), extract(month FROM ym) FROM irc;

SELECT extract(hour FROM d) FROM irc;

INSERT INTO irc (d) VALUES (INTERVAL '36' HOUR);

INSERT INTO irc (d) VALUES (INTERVAL '1' MONTH);

INSERT INTO irc (s) VALUES (named_struct('f', INTERVAL '2' DAY));

INSERT INTO irc (a) VALUES (array(INTERVAL '5' HOUR));

ALTER TABLE irc ADD COLUMNS (x INTERVAL MINUTE TO SECOND);

DESCRIBE irc;

ALTER TABLE irc ALTER COLUMN d TYPE INTERVAL HOUR;

SELECT CAST('1' AS INTERVAL HOUR TO HOUR);

SELECT CAST('1' AS INTERVAL MINUTE TO HOUR);

SELECT CAST('1' AS INTERVAL DAYS);

SELECT INTERVAL DAY '1';

CREATE TABLE irc_bad (z INTERVAL) USING parquet;

CREATE TABLE irc_named (interval INT) USING parquet;
