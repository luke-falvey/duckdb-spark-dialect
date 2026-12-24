-- unix_timestamp's seconds are exact for every timestamp (a floor division of the microseconds; live Spark 3.5.10):
-- a DOUBLE of seconds rounds .999999 up from the year 2242 on.

SELECT unix_timestamp(TIMESTAMP '9999-12-31 23:59:59.999999'), to_unix_timestamp(TIMESTAMP '9999-12-31 23:59:59.999999');

SELECT unix_timestamp(TIMESTAMP '2300-01-01 00:00:00.999999'), unix_timestamp(TIMESTAMP '2242-06-01 00:00:00.999999'), unix_timestamp(TIMESTAMP '1969-12-31 23:59:59.999999');

SELECT unix_timestamp('9999-12-31 23:59:59.999999', 'yyyy-MM-dd HH:mm:ss.SSSSSS'), unix_timestamp('0001-01-01 00:00:00.000001', 'yyyy-MM-dd HH:mm:ss.SSSSSS');

SELECT unix_timestamp(TIMESTAMP '0001-01-01 00:00:00.000001'), unix_timestamp(TIMESTAMP '0001-01-01 00:00:00.999999'), unix_timestamp(DATE '9999-12-31'), unix_timestamp(CAST(NULL AS TIMESTAMP));

SELECT unix_timestamp(TIMESTAMP_NTZ '9999-12-31 23:59:59.999999'), unix_timestamp(TIMESTAMP_NTZ '1500-01-01 00:00:00.5');

SELECT unix_timestamp(timestamp_micros(9223372036854775806));

SELECT unix_timestamp(timestamp_micros(250000000000999999)), unix_timestamp(timestamp_micros(-62135596800000001));

SELECT unix_seconds(TIMESTAMP '9999-12-31 23:59:59.999999'), unix_millis(TIMESTAMP '9999-12-31 23:59:59.999999'), unix_micros(TIMESTAMP '9999-12-31 23:59:59.999999');

SELECT CAST(TIMESTAMP '9999-12-31 23:59:59.999999' AS BIGINT), CAST(TIMESTAMP '9999-12-31 23:59:59.999999' AS DOUBLE), CAST(TIMESTAMP '1969-12-31 23:59:59.999999' AS BIGINT);

SELECT date_part('EPOCH', TIMESTAMP '9999-12-31 23:59:59.999999'), extract(SECOND FROM TIMESTAMP '9999-12-31 23:59:59.999999');

SELECT id, unix_timestamp(timestamp_micros(id * 86399999999 * 40000 + 999999)) FROM range(-3, 4) ORDER BY id;

SELECT unix_timestamp('1969-12-31 23:59:58.5', 'yyyy-MM-dd HH:mm:ss.S'), to_unix_timestamp('1969-12-31 23:59:58.5', 'yyyy-MM-dd HH:mm:ss.S'), unix_timestamp(TIMESTAMP_NTZ '1969-12-31 23:59:58.5'), unix_timestamp(DATE '1969-12-31');

SELECT id, unix_timestamp(timestamp_micros(id * 500000)), unix_seconds(timestamp_micros(id * 500000)), unix_millis(timestamp_micros(id * 500)), CAST(timestamp_micros(id * 500000) AS BIGINT) FROM range(-3, 3) ORDER BY id;
