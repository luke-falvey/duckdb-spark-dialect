-- Spark's string -> date / timestamp / boolean casts read the text after UTF8String.trimAll, which drops the bytes that
-- are Java whitespace or ISO controls at either end (0x00-0x20 and DEL), and a year has 4 to 6 digits in both the
-- TIMESTAMP and the TIMESTAMP_NTZ parse ('123-07-01' is NULL, CAST_INVALID_INPUT under ANSI; conf fuzz 9159-2 and
-- 9162-1). A DATE ignores what follows its day, so its year rule differs (7 digits read).
-- @matrix spark.sql.ansi.enabled=false,true
-- @matrix spark.sql.session.timeZone=UTC,Australia/Lord_Howe

SELECT s, try_cast(s AS TIMESTAMP), try_cast(s AS TIMESTAMP_NTZ), try_cast(s AS DATE), try_to_timestamp(s)
FROM VALUES ('123-7-1'), ('123-07-01'), ('123-07-01 10:00:00'), ('123-07-01T10:00'), ('0123-07-01'), ('+123-07-01'),
            ('-0123-07-01'), ('12345-07-01'), ('1234567-07-01'), (chr(7) || '1230'), (chr(127) || '1230' || chr(127)),
            (chr(7) || '1230-01-01 00:00:00' || chr(31)), (chr(0) || '2024-02-29T10:11:12.5' || chr(10)), (' 1230 ')
     AS t(s);

SELECT s, try_cast(s AS TIMESTAMP), try_cast(s AS TIMESTAMP_NTZ)
FROM VALUES (chr(7) || '2024-01-01 10:00:00 UTC' || chr(31)), (chr(127) || '2024-01-01 10:00:00+05:30'),
            (chr(7) || '2024-01-01 10:00:00 Europe/Paris' || chr(7)), (chr(7) || '10:00 UTC' || chr(7)) AS t(s);

SELECT CAST(chr(7) || '10:00' AS TIMESTAMP) IS NOT NULL, try_cast('10:00' AS TIMESTAMP_NTZ);

SELECT DISTINCT to_timestamp(chr(si) || s || 0) FROM VALUES (7, '123'), (32, '123'), (127, '123'), (1, '12') AS t(si, s);

SELECT s, try_cast(s AS BOOLEAN) FROM VALUES (chr(127) || 'true' || chr(127)), (chr(7) || 'yes'), (chr(0) || 'n' || chr(31))
     AS t(s);

SELECT CAST('123-7-1' AS TIMESTAMP);

SELECT CAST('123-07-01 10:00:00' AS TIMESTAMP_NTZ);

SELECT to_timestamp('123-07-01');

SELECT CAST(chr(7) || '1230' AS TIMESTAMP), CAST(chr(7) || '1230' AS TIMESTAMP_NTZ), CAST(chr(127) || '1230' AS DATE);
