-- The windows of a TIMESTAMP_NTZ do not depend on the session zone; those of a TIMESTAMP do.
-- @config spark.sql.session.timeZone=Asia/Kolkata

-- @setup
CREATE TABLE twz(id INT, n TIMESTAMP_NTZ) USING parquet;

-- @setup
INSERT INTO twz VALUES (1,TIMESTAMP_NTZ'2024-01-01 10:20:00'),(2,TIMESTAMP_NTZ'2024-01-01 10:22:00'),(3,NULL);

SELECT CAST(window(n, '1 hour').start AS STRING) FROM twz ORDER BY id;

SELECT CAST(window(n, '1 hour', '30 minutes').start AS STRING) x FROM twz ORDER BY id, x;

SELECT CAST(window(CAST(n AS TIMESTAMP), '1 hour').start AS STRING) FROM twz ORDER BY id;

SELECT CAST(session_window(n, '1 hour').end AS STRING) FROM twz ORDER BY id;

SELECT CAST(window_time(window(n, '1 hour')) AS STRING) FROM twz ORDER BY id;

SELECT CAST(window(window(n, '1 hour'),'2 hours').start AS STRING) FROM twz;

