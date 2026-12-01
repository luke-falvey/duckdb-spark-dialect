-- Plan 9.3: Spark TIMESTAMP values under a session time zone (TIMESTAMP is one DuckDB type, the session wall clock).
-- window() buckets the UTC epoch; a TIMESTAMP's cast to BOOLEAN / DECIMAL reads its instant.
-- @matrix spark.sql.session.timeZone=UTC,America/Los_Angeles,Asia/Kolkata

SELECT window.start, window.end, c FROM (SELECT window(ts, '1 day') AS window, count(*) AS c FROM VALUES (timestamp_seconds(1700000000)), (timestamp_seconds(1700050000)), (timestamp_seconds(1700100000)) AS t(ts) GROUP BY window) ORDER BY 1;

SELECT window.start, window.end, c FROM (SELECT window(ts, '1 hour') AS window, count(*) AS c FROM VALUES (timestamp_seconds(1700000000)), (timestamp_seconds(1700001800)), (timestamp_seconds(1700003600)) AS t(ts) GROUP BY window) ORDER BY 1;

SELECT a, window.start, window.end, count(*) AS cnt FROM VALUES ('A1', '2021-01-01 00:00:00'), ('A1', '2021-01-01 00:04:30'), ('A1', '2021-01-01 00:06:00'), ('A2', '2021-01-01 00:01:00') AS tab(a, b) GROUP BY a, window(b, '10 minutes', '5 minutes') ORDER BY a, start;

SELECT a, window.start, window.end, count(*) AS cnt FROM VALUES ('A1', '2021-01-01 00:00:00'), ('A1', '2021-01-01 00:40:00'), ('A2', '2021-01-01 01:10:00') AS tab(a, b) GROUP BY a, window(b, '1 hour', '30 minutes') ORDER BY a, start;

SELECT CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS BOOLEAN), CAST(timestamp_seconds(0) AS BOOLEAN), CAST(TIMESTAMP'1970-01-01 00:00:00' AS BOOLEAN);

SELECT CAST(v AS BOOLEAN), CAST(v AS DECIMAL(38,18)), CAST(v AS DECIMAL(20,3)), CAST(v AS DECIMAL(5,2)) FROM VALUES (TIMESTAMP'2024-02-29 10:30:00.123456'), (TIMESTAMP'0001-01-01 00:00:00'), (TIMESTAMP'2024-03-10 02:30:00'), (CAST(NULL AS TIMESTAMP)) AS t(v);

SELECT CAST(TIMESTAMP'2024-07-01 12:00:00.5' AS DECIMAL(38,6)), CAST(timestamp_seconds(1700000000) AS DECIMAL(12,0));
