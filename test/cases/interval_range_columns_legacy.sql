-- @config spark.sql.storeAssignmentPolicy=LEGACY
-- @exact
-- Interval range table columns under LEGACY store assignment: Spark's cast, truncating to the column's end field; no
-- cast between year-month and day-time intervals, at any depth.

-- @setup
CREATE TABLE ircl (d INTERVAL DAY, ym INTERVAL YEAR, a ARRAY<INTERVAL DAY>) USING parquet;

INSERT INTO ircl (d) VALUES (INTERVAL '36' HOUR);

INSERT INTO ircl (ym) VALUES (INTERVAL '1-6' YEAR TO MONTH);

INSERT INTO ircl (d) VALUES ('3');

INSERT INTO ircl (a) VALUES (array(INTERVAL '36' HOUR));

SELECT CAST(d AS STRING), CAST(ym AS STRING), CAST(a AS STRING) FROM ircl ORDER BY 1, 2, 3;

INSERT INTO ircl (d) VALUES (INTERVAL '1' MONTH);

INSERT INTO ircl (a) VALUES (array(INTERVAL '1' MONTH));
