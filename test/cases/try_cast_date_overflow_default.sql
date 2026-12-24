-- @matrix spark.sql.ansi.enabled=false,true
-- @set spark.sql.session.timeZone=Australia/Lord_Howe
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- TRY_CAST of a DATE to TIMESTAMP is an up-cast, so Spark declares it not nullable when the date is not nullable; the
-- generated code then drops the NULL that TryCast makes of daysToMicros' "long overflow" and the value is the long's
-- default, -1 (the instant 1969-12-31 23:59:59.999999 UTC). A nullable date overflows to NULL, a constant folds to
-- NULL, and CAST raises "long overflow" (conf-fuzz seed 209175, live 3.5.10)

-- @setup
CREATE TABLE tdo (id INT, k INT, d INT) USING parquet;

-- @setup
INSERT INTO tdo VALUES (1, 1, 106751990), (2, 2, 106751992), (3, 3, -106751992), (4, NULL, NULL), (5, 5, 0);

-- hash(k) is never NULL: an overflow is the instant -1
SELECT id, try_cast(date_from_unix_date(hash(k)) AS TIMESTAMP) AS a, try_cast(date_from_unix_date(hash(k)) AS TIMESTAMP) - INTERVAL 0 MINUTE AS b, try_cast(date_from_unix_date(hash(k)) AS TIMESTAMP) IS NULL AS c FROM tdo ORDER BY id;

SELECT id, try_cast(date_from_unix_date(hash(k)) AS TIMESTAMP) - INTERVAL 90 MINUTE AS a, unix_micros(try_cast(date_from_unix_date(hash(k)) AS TIMESTAMP)) AS b FROM tdo ORDER BY id DESC;

-- a nullable date: NULL
SELECT id, try_cast(date_from_unix_date(d) AS TIMESTAMP) AS a, unix_micros(try_cast(date_from_unix_date(d) AS TIMESTAMP)) AS b FROM tdo ORDER BY id;

-- a constant: NULL; in range: the day's midnight
SELECT try_cast(date_from_unix_date(106751992) AS TIMESTAMP) AS a, try_cast(date_from_unix_date(hash(1)) AS TIMESTAMP) AS b, try_cast(date_from_unix_date(0) AS TIMESTAMP) AS c;

-- TIMESTAMP_NTZ: the same default as a wall clock
SELECT id, try_cast(date_from_unix_date(hash(k)) AS TIMESTAMP_NTZ) AS a, try_cast(date_from_unix_date(d) AS TIMESTAMP_NTZ) AS b FROM tdo ORDER BY id;

-- CAST raises
SELECT id, CAST(date_from_unix_date(hash(k)) AS TIMESTAMP) AS a FROM tdo ORDER BY id;
