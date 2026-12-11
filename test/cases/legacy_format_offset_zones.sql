-- date_format / from_unixtime under spark.sql.legacy.timeParserPolicy=LEGACY print through SimpleDateFormat over the
-- hybrid calendar: the instant is rebased by the days the local date's fields move (Julian before 1582-10-15, the
-- skipped days 1582-10-05 .. 14 landing on 1582-10-15). For a session zone written as a bare offset (+05:30, -05:00)
-- Spark takes that shift from the UTC date instead, so a local time whose UTC date is the day before (or after) a
-- calendar change prints a day off: 1582-10-15 00:00 at +05:30 is 'Sat Oct 16 1582'. GMT+05:30 and region zones
-- rebase by the local date. UTC+5: java.util.TimeZone on JDK 17 does not know the id and uses GMT, so the UTC wall
-- clock prints (JDK 21 reads it as +05:00). (conf-fuzz seed 9128, P2c)
-- @config spark.sql.legacy.timeParserPolicy=LEGACY
-- @matrix spark.sql.session.timeZone=+05:30,-05:00,UTC+5,GMT+05:30,Asia/Kolkata,America/Los_Angeles

SELECT d, date_format(d, 'EEE MMM d yyyy'), date_format(d, 'yyyy-MM-dd HH:mm u')
FROM VALUES (DATE'1970-01-01'), (DATE'0001-01-01'), (DATE'1500-03-01'), (DATE'1000-03-01'), (DATE'1582-10-04'),
            (DATE'1582-10-15'), (DATE'1582-10-16'), (DATE'1600-01-01'), (DATE'9999-12-31'), (NULL) AS t(d);

SELECT ts, date_format(ts, 'yyyy-MM-dd HH:mm EEE'), from_unixtime(unix_timestamp(ts))
FROM VALUES (TIMESTAMP'1582-10-15 00:00:00'), (TIMESTAMP'1582-10-15 04:00:00'), (TIMESTAMP'1582-10-15 06:00:00'),
            (TIMESTAMP'1582-10-15 23:00:00'), (TIMESTAMP'1582-10-14 20:00:00'), (TIMESTAMP'1582-10-04 20:00:00'),
            (TIMESTAMP'1500-02-28 20:00:00'), (TIMESTAMP'1500-03-01 00:00:00'), (TIMESTAMP'1500-03-01 12:00:00'),
            (TIMESTAMP'2024-02-29 01:00:00') AS t(ts);
