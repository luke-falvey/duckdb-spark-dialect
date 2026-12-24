-- A DATE whose midnight's microseconds pass a LONG: Spark's CAST to TIMESTAMP / TIMESTAMP_NTZ raises "long overflow"
-- (DateTimeUtils.daysToMicros, Math.multiplyExact; an unclassified ArithmeticException with or without ANSI);
-- TRY_CAST is NULL. The last days that fit are 106751991 and -106751991 (a UTC session).
-- (the fuzz finding: date_from_unix_date(bi) with bi = 123456789012, wrapped to the INT -1097262572)

SELECT CAST(CAST(date_from_unix_date(106751991) AS TIMESTAMP) AS STRING), CAST(CAST(date_from_unix_date(-106751991) AS TIMESTAMP) AS STRING),
       CAST(CAST(date_from_unix_date(106751991) AS TIMESTAMP_NTZ) AS STRING), unix_seconds(CAST(date_from_unix_date(-106751991) AS TIMESTAMP));

SELECT CAST(date_from_unix_date(106751992) AS TIMESTAMP);

SELECT CAST(date_from_unix_date(-106751992) AS TIMESTAMP);

SELECT CAST(date_from_unix_date(-1097262572) AS TIMESTAMP_NTZ);

SELECT CAST(d AS TIMESTAMP) FROM VALUES (date_from_unix_date(2000000000)) AS t(d);

SELECT d, try_cast(d AS TIMESTAMP) IS NULL, try_cast(d AS TIMESTAMP_NTZ) IS NULL
FROM VALUES (date_from_unix_date(2000000000)), (date_from_unix_date(-1097262572)), (DATE'2024-02-29'), (NULL) AS t(d);

SELECT CAST(DATE'2024-02-29' AS TIMESTAMP), CAST(DATE'0001-01-01' AS TIMESTAMP_NTZ), CAST(CAST(NULL AS DATE) AS TIMESTAMP);
