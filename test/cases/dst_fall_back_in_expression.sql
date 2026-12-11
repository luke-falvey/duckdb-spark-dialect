-- The DST fall-back hour in America/Los_Angeles: what agrees with Spark. The dialect represents a TIMESTAMP as the
-- session wall clock (a known difference: a value returned, aggregated, grouped or compared after a subquery collapses
-- the two instants of the repeated hour to the earlier one; docs/plans/spark-parity/known_differences.md), but inside
-- one expression it keeps the instant: the string, the fields and the epoch seconds of each instant match Spark's.
-- (Interval arithmetic that crosses the repeated hour does not: 01:30 PDT + 30 minutes is Spark's 01:00 PST, the
-- dialect's 02:00 PST, as it adds to the wall clock; part of the same known difference.)
-- 1699173000 is 2023-11-05 01:30 PDT, 1699176600 01:30 PST, -576080137 1951-09-30 01:44:23 PST (conf fuzz 9154-2).
-- @config spark.sql.session.timeZone=America/Los_Angeles

SELECT s, CAST(timestamp_seconds(s) AS STRING), unix_seconds(timestamp_seconds(s)), hour(timestamp_seconds(s)),
       minute(timestamp_seconds(s)), CAST(CAST(timestamp_seconds(s) AS DATE) AS STRING)
FROM VALUES (1699173000L), (1699176600L), (-576080137L), (1699170000L), (1699180200L) AS t(s);

SELECT s, date_format(timestamp_seconds(s), 'yyyy-MM-dd HH:mm:ss'), unix_millis(timestamp_seconds(s))
FROM VALUES (1699173000L), (1699176600L) AS t(s);

SELECT unix_seconds(timestamp_seconds(1699176600L)) - unix_seconds(timestamp_seconds(1699173000L)),
       CAST(timestamp_seconds(1699176600L) AS STRING) = CAST(timestamp_seconds(1699173000L) AS STRING);
