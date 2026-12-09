-- months_between counts the time of day as the seconds elapsed since the local midnight (DateTimeUtils.monthsBetween:
-- micros - daysToMicros(date, zone)), not the wall clock: on a day the session zone changes its offset the fraction moves
-- by the change. 2024-03-10 03:30 in Los Angeles is 2.5 hours after midnight. (conf-fuzz seed 9129, P2c)
-- @matrix spark.sql.session.timeZone=America/Los_Angeles,America/Santiago,UTC,+05:30

SELECT months_between(timestamp_seconds(1), TIMESTAMP'2024-03-10 03:30:00'),
       months_between(TIMESTAMP'2024-03-10 03:30:00', TIMESTAMP'2024-01-01 12:00:00'),
       months_between(TIMESTAMP'2024-03-10 03:30:00', TIMESTAMP'2024-01-01 12:00:00', false),
       months_between(TIMESTAMP'2024-11-03 05:00:00', TIMESTAMP'2024-10-01 05:00:00'),
       months_between(TIMESTAMP'2024-09-08 12:00:00', TIMESTAMP'2024-08-01 12:00:00'),
       months_between(TIMESTAMP'2024-04-07 12:00:00', TIMESTAMP'2024-02-01 12:00:00');

SELECT a, b, months_between(a, b), months_between(b, a)
FROM VALUES (TIMESTAMP'2024-03-10 03:30:00', TIMESTAMP'2024-02-11 03:30:00'),
            (TIMESTAMP'2024-03-10 23:59:59', TIMESTAMP'2024-03-09 00:00:00'),
            (TIMESTAMP'2024-11-03 23:00:00', TIMESTAMP'2024-12-01 00:00:00'),
            (TIMESTAMP'2024-09-08 01:00:00', TIMESTAMP'2024-10-01 00:00:00'),
            (TIMESTAMP'2024-04-06 23:30:00', TIMESTAMP'2024-04-08 00:30:00'),
            (TIMESTAMP'2024-03-10 03:30:00', NULL) AS t(a, b);

SELECT months_between(CAST(TIMESTAMP_NTZ'2024-03-10 02:30:00' AS TIMESTAMP), TIMESTAMP'2024-01-10 12:00:00'),
       months_between(DATE'2024-03-10', TIMESTAMP'2024-03-10 03:30:00'),
       months_between(TIMESTAMP_NTZ'2024-03-10 03:30:00', DATE'2024-02-01');
