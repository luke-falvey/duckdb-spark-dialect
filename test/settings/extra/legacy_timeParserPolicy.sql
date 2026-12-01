-- Datetime parsing with a pattern: EXCEPTION raises PARSE_DATETIME_BY_NEW_PARSER where the strict new parser fails and
-- the legacy SimpleDateFormat parse succeeds, CORRECTED gives NULL, LEGACY the lenient result.

SELECT to_date('2024-1-5', 'yyyy-MM-dd');

SELECT to_date('2024-01-05 junk', 'yyyy-MM-dd');

SELECT to_date('24-01-05', 'yyyy-MM-dd');

SELECT to_date('2024-01-05', 'yyyy-MM-dd'), to_date('2024-01-5', 'yyyy-MM-d'), to_date('2024-1-5'), to_date('2024-1-05', 'yyyy-M-dd');

SELECT to_date('2024-02-30', 'yyyy-MM-dd'), to_date('2024-13-05', 'yyyy-MM-dd'), to_date('x', 'yyyy-MM-dd'), to_date('2024/01/05', 'yyyy-MM-dd');

SELECT to_date(CAST(NULL AS STRING), 'yyyy-MM-dd'), to_date('2024-01-05', CAST(NULL AS STRING)), to_date('', 'yyyy-MM-dd');

SELECT to_timestamp('2024-01-05 1:2:3', 'yyyy-MM-dd HH:mm:ss');

SELECT to_timestamp('2024-01-05 10:00:00.123', 'yyyy-MM-dd HH:mm:ss');

SELECT to_timestamp('2024-01-05T10:00', 'yyyy-MM-dd');

SELECT to_timestamp('2024', 'yyyyy');

SELECT to_timestamp('2024-01-05 24:00:00', 'yyyy-MM-dd HH:mm:ss'), to_timestamp('2024-01-05 10:60:00', 'yyyy-MM-dd HH:mm:ss');

SELECT unix_timestamp('2024-1-5', 'yyyy-MM-dd');

SELECT to_unix_timestamp('2024-01-05 xx', 'yyyy-MM-dd');

SELECT unix_timestamp('2024-01-05 1:02:03');

SELECT unix_timestamp('2024-01-05'), unix_timestamp('2024-01-05 10:00:00'), unix_timestamp('2024/01/05', 'yyyy-MM-dd');

SELECT try_to_timestamp('2024-1-5', 'yyyy-MM-dd');

SELECT try_to_timestamp('2024-02-30', 'yyyy-MM-dd'), try_to_timestamp('2024-01-05', 'yyyy-MM-dd'), try_to_timestamp('x', 'yyyy-MM-dd');

SELECT to_date(s, 'yyyy-MM-dd') FROM VALUES ('2024-01-05'), ('x'), (NULL) AS t(s);

SELECT to_date(s, 'yyyy-MM-dd') FROM VALUES ('2024-01-05'), ('2024-1-5') AS t(s);

SELECT to_date('Jan 5 2024', 'MMM d yyyy'), to_date('January 5, 2024', 'MMMM d, yyyy'), to_date('5', 'D'), to_date('2024 36', 'yyyy D');

SELECT to_timestamp('01/05/2024 01:02:03 PM', 'MM/dd/yyyy hh:mm:ss a'), to_timestamp('20240105103000', 'yyyyMMddHHmmss'), to_timestamp('2024010510', 'yyyyMMddHH');

SELECT to_timestamp('01/05/2024 1:2:3 PM', 'MM/dd/yyyy h:m:s a');

SELECT to_date('240105', 'yyMMdd'), to_date('99-01-05', 'yy-MM-dd'), to_date('5/1/24', 'd/M/yy');

SELECT to_date('2024-01-05 10', 'yyyy-MM-dd HH'), to_timestamp('2024-1-1 1', 'yyyy-MM-dd HH');

SELECT to_date('01/31/2020xyz', 'MM/dd/yyyy');

SELECT to_timestamp('2024-01-05 10:00:00.5', 'yyyy-MM-dd HH:mm:ss.S'), to_timestamp('2024-01-05 10:00:00.123456', 'yyyy-MM-dd HH:mm:ss.SSSSSS');

SELECT to_timestamp('2024-01-05 10:00:00.12', 'yyyy-MM-dd HH:mm:ss.SSS');

SELECT to_timestamp('2024-01-05 10:00:00 +0100', 'yyyy-MM-dd HH:mm:ss Z'), to_timestamp('2024-01-05 10:00:00 +01:00', 'yyyy-MM-dd HH:mm:ss XXX');

SELECT to_date(' 2024-01-05', 'yyyy-MM-dd');

SELECT to_date('2024-01-05 ', 'yyyy-MM-dd');

SELECT to_date('2024-01-005', 'yyyy-MM-dd');

SELECT to_date('02024-01-05', 'yyyy-MM-dd');

SELECT to_timestamp('2024-01-05 10:00', 'yyyy-MM-dd HH:mm:ss');

SELECT to_timestamp('2024-01-05 13:00 PM', 'yyyy-MM-dd hh:mm a');

SELECT to_timestamp('2024-01-05 13:00', 'yyyy-MM-dd hh:mm');

SELECT to_timestamp('12/31/1999 23:59', 'MM/dd/yyyy HH:mm'), to_timestamp('1999-12-31', 'yyyy-MM-dd'), to_timestamp('2024-01-05T10:20:30', "yyyy-MM-dd'T'HH:mm:ss");

SELECT to_timestamp('2024-01-05T10:20:30junk', "yyyy-MM-dd'T'HH:mm:ss");

SELECT from_json('{"d":"2024-01-05"}', 'd DATE', map('dateFormat', 'yyyy-MM-dd'));

SELECT from_json('{"d":"2024-1-5"}', 'd DATE', map('dateFormat', 'yyyy-MM-dd'));

SELECT CAST(to_timestamp_ntz('2024-1-5', 'yyyy-MM-dd') AS STRING);

SELECT CAST(to_timestamp_ntz('2024-01-05', 'YYYY-MM-dd') AS STRING);

SELECT to_timestamp_ltz('2024-1-5', 'yyyy-MM-dd');

SELECT CAST(to_timestamp_ntz('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), to_timestamp_ltz('2024-01-05', 'yyyy-MM-dd');

SELECT to_timestamp('2024-01-05 10 PM', 'yyyy-MM-dd HH a'), to_timestamp('2024-01-05 22 PM', 'yyyy-MM-dd HH a'), to_timestamp('2024-01-05 PM', 'yyyy-MM-dd a'), to_timestamp('2024-01-05 11', 'yyyy-MM-dd hh');

SELECT to_date('1500-02-29', 'yyyy-MM-dd');

SELECT to_date('1582-10-10', 'yyyy-MM-dd'), to_date('0000-01-01', 'yyyy-MM-dd'), to_date('1582-10-15', 'yyyy-MM-dd'), to_date('1000-01-01', 'yyyy-MM-dd');

SELECT to_date('2024-01-05AD', 'yyyy-MM-ddG'), to_date('2024-JAN-05', 'yyyy-MMM-dd'), to_date('2024-january-05', 'yyyy-MMMM-dd');

SELECT to_date('2024-Jan-05', 'yyyy-MMMM-dd');

SELECT to_date('2024- 01-05', 'yyyy-MM-dd');

SELECT to_date('2024 -01-05', 'yyyy-MM-dd'), to_date('2024-+1-05', 'yyyy-MM-dd'), to_date('2024-01-05', 'yyyy-MM-dd '), to_date('20240105', 'yyyyMMdd');

SELECT to_date('2024015', 'yyyyMMd');

SELECT to_date('202415', 'yyyyMd');

SELECT to_date('12024-01-05', 'yyyy-MM-dd');

SELECT to_timestamp('2024-01-05 10:00:00 -0130', 'yyyy-MM-dd HH:mm:ss Z'), to_timestamp('2024-01-05 23:59:59 -01:00', 'yyyy-MM-dd HH:mm:ss XXX');

SELECT to_date('Fri', 'EEE');

SELECT to_date('2024-02 Fri', 'yyyy-MM EEE');

SELECT to_date('2024 2', 'yyyy w');

SELECT to_date('2024-02 2', 'yyyy-MM W');

SELECT to_date('2024-01-05 Thu', 'yyyy-MM-dd EEE');

SELECT to_date('2024-02 2 Tue', 'yyyy-MM F EEE');

SELECT to_date('2024 10 3', 'YYYY w u');

SELECT to_timestamp('2024-01-05 10:00:00.999', 'yyyy-MM-dd HH:mm:ss.SSS'), to_timestamp('2024-01-05 10:00:00.1000', 'yyyy-MM-dd HH:mm:ss.SSSS');

SELECT to_date('2024-01-005', 'yyyy-MM-d'), to_date('2024-001-05', 'yyyy-M-dd'), to_timestamp('2024-01-05 010:00', 'yyyy-MM-dd H:mm'), to_date('0105 2024', 'MMdd yyyy'), to_date('0105024', 'MMddyyy');

SELECT to_date('2024 5', 'yyyy D'), to_date('2024 05', 'yyyy DD'), to_date('2024 005', 'yyyy DD'), to_date('2024 0005', 'yyyy D');

SELECT to_date('2024 5', 'yyyy DD');

SELECT to_date('24', 'yyy');

SELECT to_date('024', 'yyy'), to_date('20240105', 'yyyyMMdd'), to_date('2024-1-5', 'y-M-d'), to_timestamp('20240105 1030', 'yyyyMMdd Hmm');

SELECT to_date('+2024-01-05', 'yyyy-MM-dd'), to_date('2024015', 'yyyyMdd'), to_date('202415', 'yyyyMMd');

SELECT to_date('2024105', 'yyyyMd');

SELECT to_date('20241', 'yyyyM');

SELECT to_timestamp('2024010510', 'yyyyMMddH');

SELECT to_date('2024-01-05 AD', 'yyyy-MM-dd G'), to_date('2024-01-05 Anno Domini', 'yyyy-MM-dd GGGG'), to_date('2024-01-05 ad', 'yyyy-MM-dd G');

SELECT to_timestamp('2024-01-05 0 PM', 'yyyy-MM-dd K a'), to_timestamp('2024-01-05 11 AM', 'yyyy-MM-dd K a'), to_timestamp('2024-01-05 24:00', 'yyyy-MM-dd kk:mm'), to_timestamp('2024-01-05 12 AM', 'yyyy-MM-dd hh a');

-- from_json / from_csv check (and parse under LEGACY) with the lenient FastDateFormat: out-of-range fields roll over

SELECT from_json('{"d":"2024-02-30"}', 'd DATE', map('dateFormat', 'yyyy-MM-dd'));

SELECT from_csv('2018-366', 'd DATE', map('dateFormat', 'yyyy-DDD'));

SELECT from_json('{"t":"2024-01-05 25:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss'));

SELECT from_json('{"t":"2024-01-05 10:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss')), from_csv('2024-13-05', 'd DATE', map('dateFormat', 'yyyy-MM-dd'));

SELECT to_csv(named_struct('t', TIMESTAMP '2024-01-05 10:00:00'), map('timestampFormat', 'yyyy-MM-dd HH:mm'));

SELECT to_csv(named_struct('t', TIMESTAMP '2024-01-05 10:00:00'), map('timestampFormat', 'u'));

-- ===== patterns: the old letters raise DATETIME_PATTERN_RECOGNITION unless LEGACY, which formats like SimpleDateFormat =====

SELECT to_date('2024-01-05', 'YYYY-MM-dd');

SELECT to_date('2024-01-05 5', 'yyyy-MM-dd u');

SELECT to_date('Fri 2024-01-05', 'EEE yyyy-MM-dd');

SELECT date_format(DATE '2024-01-05', 'u');

SELECT date_format(DATE '2024-01-05', 'YYYY');

SELECT date_format(TIMESTAMP '2024-01-05 10:00:00', 'aa');

SELECT date_format(DATE '2024-01-05', 'yyyyyyy');

SELECT date_format(DATE '2024-01-05', 'w W');

SELECT date_format(DATE '2024-01-05', 'ddd');

SELECT date_format(DATE '2024-01-05', 'MMMMM');

SELECT date_format(DATE '2024-01-05', 'EEEEE');

SELECT date_format(DATE '2024-01-05', 'e');

SELECT date_format(DATE '2024-01-05', 'A');

SELECT date_format(DATE '2024-01-05', 'T');

SELECT date_format(DATE '2024-01-05', 'Q');

SELECT date_format(DATE '2024-01-05', 'yyyy#');

SELECT from_unixtime(0, 'u');

SELECT from_unixtime(0, 'yyyy-MM-dd'), from_unixtime(0), from_unixtime(86400 * 365, 'yyyy-MM-dd HH:mm:ss');

SELECT date_format(TIMESTAMP '2024-01-05 13:04:05.123456', 'yyyy-MM-dd HH:mm:ss'), date_format(TIMESTAMP '2024-01-05 13:04:05.123456', 'yyyy-MM-dd hh:mm a'), date_format(DATE '2024-01-05', 'EEE, MMM d, yy');

SELECT date_format(TIMESTAMP '2024-01-05 13:04:05.123456', 'yyyy-MM-dd HH:mm:ss.SSS'), date_format(TIMESTAMP '2024-01-05 13:04:05.123456', 'S'), date_format(TIMESTAMP '2024-01-05 13:04:05.123456', 'SSSSSS');

SELECT date_format(TIMESTAMP '2024-01-05 13:04:05', 'D F E EEEE G k K h H'), date_format(TIMESTAMP '2024-01-05 00:04:05', 'k K h H a');

SELECT date_format(TIMESTAMP '2024-07-05 13:04:05', 'Z X XX XXX z');

SELECT date_format(DATE '2024-01-05', 'MMM MMMM M MM L LLL'), date_format(DATE '2024-12-29', 'yyyy-MM-dd y yy yyy');

SELECT date_format(DATE '2024-01-05', "yyyy-MM-dd'T'HH:mm"), date_format(DATE '2024-01-05', "'quoted' '' yyyy");

-- ===== ANSI: CANNOT_PARSE_TIMESTAMP when both parsers fail (try_to_timestamp gives NULL) =====

-- @set spark.sql.ansi.enabled=true
SELECT to_date('2024-1-5', 'yyyy-MM-dd');

-- @set spark.sql.ansi.enabled=true
SELECT to_date('2024-02-30', 'yyyy-MM-dd');

-- @set spark.sql.ansi.enabled=true
SELECT to_timestamp('2024-01-05 10:00:00 junk', 'yyyy-MM-dd HH:mm:ss');

-- @set spark.sql.ansi.enabled=true
SELECT unix_timestamp('x', 'yyyy-MM-dd');

-- @set spark.sql.ansi.enabled=true
SELECT try_to_timestamp('2024-02-30', 'yyyy-MM-dd'), try_to_timestamp('x', 'yyyy-MM-dd');

-- @set spark.sql.ansi.enabled=true
SELECT try_to_timestamp('2024-1-5', 'yyyy-MM-dd');

-- @set spark.sql.ansi.enabled=true
SELECT to_date('2024-01-05', 'yyyy-MM-dd'), to_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp('2024-01-05', 'yyyy-MM-dd');

-- @set spark.sql.ansi.enabled=true
SELECT to_date('2024-01-05', 'YYYY-MM-dd');

-- ===== Optional sections [...]: the new parser skips a section that does not match (with the fields it read);
-- SimpleDateFormat (LEGACY) reads [ and ] as literal text =====

SELECT to_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss[.SSSSSS]'), to_timestamp('2024-01-05 10:00:00.123456', 'yyyy-MM-dd HH:mm:ss[.SSSSSS]'), to_timestamp('2024-01-05 10:00:00.12', 'yyyy-MM-dd HH:mm:ss[.SSSSSS]');

SELECT to_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss[.SSS][XXX]'), to_timestamp('2024-01-05 10:00:00+05:00', 'yyyy-MM-dd HH:mm:ss[.SSS][XXX]'), to_timestamp('2024-01-05 10:00:00.500-01:30', 'yyyy-MM-dd HH:mm:ss[.SSS][XXX]');

SELECT to_timestamp('2024-01-05', 'yyyy-MM-dd[ HH:mm[:ss]]'), to_timestamp('2024-01-05 10:07', 'yyyy-MM-dd[ HH:mm[:ss]]'), to_timestamp('2024-01-05 10:07:09', 'yyyy-MM-dd[ HH:mm[:ss]]'), to_timestamp('2024-01-05 10', 'yyyy-MM-dd[ HH:mm[:ss]]');

SELECT to_date('2024-01', 'yyyy-MM[-dd]'), to_date('2024', 'yyyy[-MM[-dd]]'), to_date('2024-01-05', 'yyyy[-MM[-dd]]'), to_date('2024-01-05x', 'yyyy[-MM[-dd]]');

SELECT to_timestamp('2024-01-05 10:00:00.1234567', 'yyyy-MM-dd HH:mm:ss[.SSSSSS]'), to_timestamp('2024-01-05 10:00:00 ', 'yyyy-MM-dd HH:mm:ss[.SSSSSS]');

SELECT to_timestamp('2024-01-05T10:00:00', "yyyy-MM-dd['T'][ ]HH:mm:ss"), to_timestamp('2024-01-05 10:00:00', "yyyy-MM-dd['T'][ ]HH:mm:ss"), to_timestamp('2024-01-0510:00:00', "yyyy-MM-dd['T'][ ]HH:mm:ss");

SELECT to_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss['), to_timestamp('2024-01-05 10:00:00[x]', "yyyy-MM-dd HH:mm:ss'[x]'");

SELECT to_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss]');

SELECT date_format(TIMESTAMP '2024-01-05 10:00:00', 'yyyy-MM-dd]');

SELECT unix_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss[.SSS]'), unix_timestamp('2024-01-05 10:00:00.250', 'yyyy-MM-dd HH:mm:ss[.SSS]');

SELECT date_format(TIMESTAMP '2024-01-05 10:07:09.123', 'yyyy-MM-dd[ HH:mm[:ss]]'), date_format(TIMESTAMP '2024-01-05 10:07:09.123', 'yyyy-MM-dd HH:mm:ss[.SSS]'), date_format(DATE '2024-01-05', 'yyyy-MM-dd[ HH:mm]'), date_format(TIMESTAMP '2024-01-05 10:07:09', '[yyyy]-[MM]');

-- @set spark.sql.ansi.enabled=true
SELECT to_timestamp('2024-01-05 10:00:00', 'yyyy-MM-dd HH:mm:ss[.SSSSSS]'), to_date('2024', 'yyyy[-MM]');

-- @set spark.sql.ansi.enabled=true
SELECT to_timestamp('2024-01-05 10', 'yyyy-MM-dd[ HH:mm]');

-- zone letters: java.time reads zone ids and names (and the zone's rules), SimpleDateFormat only fixed offsets of names
SELECT CAST(to_timestamp('2024-07-05 10:00:00 America/Los_Angeles', 'yyyy-MM-dd HH:mm:ss VV') AS STRING);

SELECT CAST(to_timestamp('2024-07-05 10:00:00 PDT', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 PST', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 CEST', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 pst', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 GMT-08:00', 'yyyy-MM-dd HH:mm:ss z') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 UTC', 'yyyy-MM-dd HH:mm:ss z') AS STRING);

SELECT CAST(to_timestamp('2024-07-05 10:00:00 Pacific Daylight Time', 'yyyy-MM-dd HH:mm:ss zzzz') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 PDT', 'yyyy-MM-dd HH:mm:ss zzzz') AS STRING), unix_timestamp('2024-07-05 10:00:00 PDT', 'yyyy-MM-dd HH:mm:ss z');

SELECT to_timestamp('2024-07-05 10:00:00 GMT+8', 'yyyy-MM-dd HH:mm:ss z') IS NULL, to_timestamp('2024-07-05 10:00:00 Z', 'yyyy-MM-dd HH:mm:ss z') IS NULL, to_timestamp('2024-07-05 10:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss Z') IS NULL, to_timestamp('2024-07-05 10:00:00 +0800', 'yyyy-MM-dd HH:mm:ss XXX') IS NULL, to_timestamp('2024-07-05 10:00:00 +0800', 'yyyy-MM-dd HH:mm:ss Z') IS NULL;

SELECT CAST(to_timestamp('2024-07-05 10:00:00 +08', 'yyyy-MM-dd HH:mm:ss X') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 +0800', 'yyyy-MM-dd HH:mm:ss XX') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 +08:00', 'yyyy-MM-dd HH:mm:ss XXX') AS STRING), CAST(to_timestamp('2024-07-05 10:00:00 Z', 'yyyy-MM-dd HH:mm:ss XXX') AS STRING);

-- from_json / from_csv without dateFormat / timestampFormat: the lenient conversion, then the strict yyyy-MM-dd /
-- yyyy-MM-dd HH:mm:ss pattern (EXCEPTION raises where only the legacy parser reads the text; LEGACY rolls 2024-02-30 over)
SELECT from_json('{"d":"2024-02-30"}', 'd date');

SELECT from_json('{"d":"2024-13-01"}', 'd date');

SELECT from_json('{"d":"2024-02-30 10:00:00"}', 'd date');

SELECT from_json('{"d":"2024-02-29"}', 'd date'), from_json('{"d":"2024-1-5"}', 'd date'), from_json('{"d":"x"}', 'd date'), from_json('{"d":null}', 'd date'), from_json('{}', 'd date');

SELECT from_json('{"t":"2024-02-30 10:00:00"}', 't timestamp');

SELECT from_json('{"t":"2024-01-05 25:00:00"}', 't timestamp');

SELECT from_json('{"t":"2024-02-30T10:00:00"}', 't timestamp'), from_json('{"t":"2024-01-05T25:00:00"}', 't timestamp'), from_json('{"t":"25:00:00"}', 't timestamp'), from_json('{"t":"x"}', 't timestamp');

SELECT from_json('{"t":"2024-01-05 10:00:00"}', 't timestamp'), from_json('{"t":"2024-01-05T10:00:00"}', 't timestamp'), from_json('{"t":"2024-01-05"}', 't timestamp');

SELECT from_json('{"d":"2024-02-30","x":1}', 'd date, x int');

SELECT from_csv('2024-02-30', 'd date');

SELECT from_csv('2024-13-01', 'd date');

SELECT from_csv('2024-02-29', 'd date'), from_csv('2024-1-5', 'd date'), from_csv('x', 'd date'), from_csv('', 'd date');

SELECT from_csv('2024-02-30 10:00:00', 't timestamp');

SELECT from_csv('2024-01-05 25:00:00', 't timestamp');

SELECT from_csv('2024-02-30T10:00:00', 't timestamp'), from_csv('25:00:00', 't timestamp'), from_csv('2024-01-05T10:00:00', 't timestamp'), from_csv('2024-01-05 10:00:00', 't timestamp');

SELECT from_csv('2024-02-30,1', 'd date, n int');

SELECT from_json('{"d":"2024-01-05 x"}', 'd date'), from_json('{"d":"2024-01-05T99"}', 'd date');

SELECT from_json('{"t":"2024-01-05T10:00:00.123+08:00"}', 't timestamp'), from_json('{"t":"2024"}', 't timestamp'), from_json('{"t":"2024-01"}', 't timestamp'), from_json('{"t":"2024-01-05T10"}', 't timestamp');

SELECT from_json('{"t":"2024-07-05 10:00:00 PDT"}', 't timestamp', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss z'));

SELECT from_csv('2024-07-05 10:00:00 PDT', 't timestamp', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss z'));

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT date_format(TIMESTAMP '2024-07-05 10:00:00', 'z zzzz'), date_format(TIMESTAMP '2024-01-05 10:00:00', 'z zzzz');

-- TIMESTAMP_NTZ fields of from_json / from_csv: timestampNTZFormat only (timestampFormat is ignored), no zone, no legacy parser
SELECT CAST(from_json('{"t":"2024-01-05 10:00:00"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":"2024-01-05T10:00:00"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":"2024-01-05"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":"2024-01-05 10:00:00.123456"}', 't TIMESTAMP_NTZ') AS STRING);

SELECT CAST(from_json('{"t":"2024-01-05T10:00:00Z"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":"2024-01-05T10:00:00+05:00"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":"bad"}', 't TIMESTAMP_NTZ') AS STRING), CAST(from_json('{"t":12345}', 't TIMESTAMP_NTZ') AS STRING);

SELECT CAST(from_json('{"t":"05/01/2024 10:00"}', 't TIMESTAMP_NTZ', map('timestampNTZFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_json('{"t":"05/01/2024 10:00"}', 't TIMESTAMP_NTZ', map('timestampFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_json('{"t":"2024-01-05T10:00:00"}', 't TIMESTAMP_NTZ', map('timestampFormat', 'dd/MM/yyyy HH:mm')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-05T10:00:00+05:00","u":"2024-01-05T10:00:00+05:00"}', 't TIMESTAMP_NTZ, u TIMESTAMP') AS STRING), CAST(from_json('{"u":"05/01/2024 10:00","t":"05/01/2024 10:00"}', 't TIMESTAMP_NTZ, u TIMESTAMP', map('timestampFormat', 'dd/MM/yyyy HH:mm')) AS STRING);

SELECT CAST(from_csv('2024-01-05 10:00:00', 't TIMESTAMP_NTZ') AS STRING), CAST(from_csv('2024-01-05T10:00:00Z', 't TIMESTAMP_NTZ') AS STRING), CAST(from_csv('2024-01-05T10:00:00+05:00', 't TIMESTAMP_NTZ') AS STRING), CAST(from_csv('2024-01-05', 't TIMESTAMP_NTZ') AS STRING), CAST(from_csv('bad', 't TIMESTAMP_NTZ') AS STRING);

SELECT CAST(from_csv('05/01/2024 10:00', 't TIMESTAMP_NTZ', map('timestampNTZFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_csv('05/01/2024 10:00', 't TIMESTAMP_NTZ', map('timestampFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_csv('05/01/2024 10:00,05/01/2024 10:00', 't TIMESTAMP_NTZ, u TIMESTAMP', map('timestampFormat', 'dd/MM/yyyy HH:mm')) AS STRING);

-- from_json: TIMESTAMP_NTZ values nested in arrays, structs and maps read timestampNTZFormat (never timestampFormat) and take no zone
SELECT CAST(from_json('{"a":["2024-01-01 10:00:00","2024-01-01T10:00:00+05:00"]}', 'a ARRAY<TIMESTAMP_NTZ>') AS STRING), CAST(from_json('{"a":{"b":"2024-01-01 10:00:00+05:00"}}', 'a STRUCT<b: TIMESTAMP_NTZ>') AS STRING), CAST(from_json('{"a":{"k":"2024-01-01 10:00:00"}}', 'a MAP<STRING, TIMESTAMP_NTZ>') AS STRING), CAST(from_json('{"a":{"k":"2024-01-01T10:00:00+05:00"}}', 'a MAP<STRING, TIMESTAMP_NTZ>') AS STRING), CAST(from_json('{"a":["2024-01-01T10:00:00+05:00"]}', 'a ARRAY<TIMESTAMP_NTZ>') AS STRING);

SELECT CAST(from_json('{"a":["01/02/2024 10:00"]}', 'a ARRAY<TIMESTAMP_NTZ>', map('timestampNTZFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_json('{"a":{"b":"01/02/2024 10:00"}}', 'a STRUCT<b: TIMESTAMP_NTZ>', map('timestampNTZFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_json('{"a":{"k":"01/02/2024 10:00"}}', 'a MAP<STRING, TIMESTAMP_NTZ>', map('timestampNTZFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_json('{"a":["01/02/2024 10:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'dd/MM/yyyy HH:mm')) AS STRING), CAST(from_json('{"a":["01/02/2024"]}', 'a ARRAY<DATE>', map('dateFormat', 'dd/MM/yyyy')) AS STRING);

-- a timestampNTZFormat with zone letters never produces a value (a zone in the text is not a TIMESTAMP_NTZ)
SELECT CAST(from_json('{"a":"2024-01-01 10:00:00+05:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING), CAST(from_json('{"a":"2024-01-01 10:00:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ssXXX')) AS STRING), CAST(from_json('{"a":"2024-01-01 10:00:00 +05:00"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss XXX')) AS STRING), CAST(from_json('{"a":"2024-01-01 10:00:00 PST"}', 'a TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss z')) AS STRING), CAST(from_json('{"a":"2024-01-01 10:00:00+05:00"}', 'a TIMESTAMP_NTZ') AS STRING);

-- LEGACY: to_timestamp / to_date with a format take the later offset of a wall clock that occurs twice and reject one that does not exist (the instant of unix_timestamp(to_timestamp(..)) is the later one); the other policies and the cast take the earlier one

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT unix_timestamp(to_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss')), unix_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp(to_timestamp('2024-11-03 01:30:00')), unix_timestamp(CAST('2024-11-03 01:30:00' AS TIMESTAMP)), CAST(to_timestamp('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_date('2024-11-03 01:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT unix_timestamp(to_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss')), unix_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp(to_timestamp('2024-03-10 02:30:00')), unix_timestamp(CAST('2024-03-10 02:30:00' AS TIMESTAMP)), CAST(to_timestamp('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_date('2024-03-10 02:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

-- @set spark.sql.session.timeZone=Europe/London
SELECT unix_timestamp(to_timestamp('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss')), unix_timestamp('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp(to_timestamp('2024-10-27 01:30:00')), unix_timestamp(CAST('2024-10-27 01:30:00' AS TIMESTAMP)), CAST(to_timestamp('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_date('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

-- @set spark.sql.session.timeZone=Australia/Lord_Howe
SELECT unix_timestamp(to_timestamp('2024-04-07 01:45:00', 'yyyy-MM-dd HH:mm:ss')), unix_timestamp('2024-04-07 01:45:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp(to_timestamp('2024-04-07 01:45:00')), unix_timestamp(CAST('2024-04-07 01:45:00' AS TIMESTAMP)), CAST(to_timestamp('2024-04-07 01:45:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_date('2024-04-07 01:45:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

-- @set spark.sql.session.timeZone=Antarctica/Troll
SELECT unix_timestamp(to_timestamp('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss')), unix_timestamp('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss'), unix_timestamp(to_timestamp('2024-10-27 01:30:00')), unix_timestamp(CAST('2024-10-27 01:30:00' AS TIMESTAMP)), CAST(to_timestamp('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING), CAST(to_date('2024-10-27 01:30:00', 'yyyy-MM-dd HH:mm:ss') AS STRING);

-- from_json / from_csv: under LEGACY a timestampFormat / dateFormat SimpleDateFormat rejects ('VV', 'Q') fails on every value, which is then read with the default parse (top-level, nested, DATE, FAILFAST)
SELECT CAST(from_json('{"t":"2024-01-01 10:00:00","u":"2024-01-01 10:00:00 America/New_York","v":"bad","w":"2024-1-1 1:0:0","a":["2024-01-01T10:00:00Z"],"m":{"k":"2024-01-01 10:00:00.123+05:00"}}', 't TIMESTAMP, u TIMESTAMP, v TIMESTAMP, w TIMESTAMP, a ARRAY<TIMESTAMP>, m MAP<STRING, TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-01","a":["2024-01-01"]}', 't DATE, a ARRAY<DATE>', map('dateFormat', 'yyyy-MM-dd VV')) AS STRING), CAST(from_json('{"t":"2024-01-01 10:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV', 'mode', 'FAILFAST')) AS STRING), CAST(from_csv('2024-01-01 10:00:00', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV')) AS STRING), CAST(from_json('{"a":["2024-01-01 10:00:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss Q')) AS STRING), CAST(from_json('{"t":"2024-01-01 10:00:00"}', 't TIMESTAMP_NTZ', map('timestampNTZFormat', 'yyyy-MM-dd HH:mm:ss VV')) AS STRING);

with
samples as (
    select * from values ('2024-01-05'), ('Friday'), ('bad') as inputs(value)
)
select
    value,
    cast(from_csv(value, 't timestamp', map('timestampFormat', 'EEEEEE')).t as string) as csv_time,
    cast(from_json(to_json(named_struct('t', value)), 't timestamp', map('timestampFormat', 'EEEEEE')).t
        as string) as json_time
from samples
order by value;
