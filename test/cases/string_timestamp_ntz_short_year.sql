-- Under spark.sql.timestampType=TIMESTAMP_NTZ, to_timestamp and CAST(... AS TIMESTAMP) parse to TIMESTAMP_NTZ with
-- stringToTimestampWithoutTimeZone: the same trimAll and segment rules as the TIMESTAMP parse, so a 3-digit year is
-- NULL (conf fuzz 9159-2: '123-7-1' built by format_string, under EXCEPT ALL in Australia/Lord_Howe).
-- @config spark.sql.timestampType=TIMESTAMP_NTZ
-- @config spark.sql.session.timeZone=Australia/Lord_Howe
-- @matrix spark.sql.ansi.enabled=false,true
-- conf fuzz 9163-2: 1-3 digit years are NULL for CAST / try_cast / to_timestamp_ntz (CAST_INVALID_INPUT under ANSI).

SELECT to_timestamp('123-7-1'), CAST('123-7-1' AS TIMESTAMP), CAST('123-07-01' AS DATE), to_timestamp('0123-07-01'),
       to_timestamp('123-07-01'), to_timestamp(chr(7) || '1230'), to_timestamp('12345-07-01'), to_timestamp('+123-07-01');

SELECT to_timestamp(format_string('%s-%d', format_string('%s-%d', s, i), 1 % si))
FROM VALUES ('123', 7, 7S), ('2024', 2, 3S), ('99', 1, 1S) AS u(s, i, si);

SELECT NULL c0 FROM VALUES (1), (2) AS t(x)
EXCEPT ALL
SELECT to_timestamp(format_string('%s-%d', format_string('%s-%d', s, i), 1 % si))
FROM VALUES ('123', 7, 7S), ('a', 1, 1S) AS u(s, i, si);

SELECT try_cast('0-3-3' AS TIMESTAMP_NTZ), try_cast('123-3-3' AS TIMESTAMP_NTZ), try_cast('0-1-3' AS TIMESTAMP_NTZ),
       try_to_timestamp('0-3-3'), CAST('2024-3-3' AS TIMESTAMP_NTZ), to_timestamp_ntz('2024-3-3');

SELECT CAST('0-3-3' AS TIMESTAMP_NTZ);

SELECT CAST('123-3-3' AS TIMESTAMP_NTZ);

SELECT to_timestamp_ntz('0-3-3');
