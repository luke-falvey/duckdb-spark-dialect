-- last_day(d): DateTimeUtils.getLastDayOfMonth adds the days left in the month as a Java int, unchecked, so in July
-- 5881580 (the last month of Spark's date range, unix days up to 2147483647) the result wraps to -5877641-07-12
-- (unix day -2147483629); June 5881580 and the lowest dates do not overflow (differential seed 9149: DuckDB's last_day
-- raised Date out of range). Shown as strings and unix days: Python's date cannot hold these years.

SELECT x, CAST(last_day(date_from_unix_date(x)) AS STRING), unix_date(last_day(date_from_unix_date(x)))
FROM VALUES (2147483620), (2147483627), (2147483640), (2147483646), (-2147483646), (0), (19782) AS t(x);

SELECT last_day(DATE '2024-02-10'), last_day('2023-02-28'), last_day(CAST(NULL AS DATE)), last_day(TIMESTAMP '2024-04-30 23:00:00');

SELECT CAST(last_day(date_from_unix_date(5S ^ x)) AS STRING) FROM VALUES (2147483640), (1), (NULL) AS t(x);
