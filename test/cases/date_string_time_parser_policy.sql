-- A DATE as a string under spark.sql.legacy.timeParserPolicy: CORRECTED (and EXCEPTION, the default) prints the ISO
-- form (+10000-01-02, -0001-11-28, 0000-12-31); LEGACY uses SimpleDateFormat over the hybrid calendar (the date's
-- fields kept by the rebase): the year of era, no sign (10000-01-02, 0002-11-28, 0001-12-31 for 1 BC). A TIMESTAMP
-- keeps the ISO form. (conf-fuzz seed 9123, P2c)
-- @matrix spark.sql.legacy.timeParserPolicy=CORRECTED,LEGACY

SELECT CAST(date_add(DATE'9999-12-31', 2) AS STRING), CAST(date_add(DATE'0001-01-01', -400) AS STRING),
       CAST(make_date(1, 1, 1) AS STRING), CAST(date_add(DATE'0001-01-01', -1) AS STRING), CAST(DATE'2024-02-29' AS STRING);

SELECT coalesce(date_add(DATE'9999-12-31', 2), ''), concat(date_add(DATE'9999-12-31', 2), ''),
       CAST(array(date_add(DATE'9999-12-31', 2)) AS STRING), CAST(CAST(date_add(DATE'9999-12-31', 2) AS TIMESTAMP) AS STRING);

SELECT d, CAST(d AS STRING) FROM VALUES (DATE'1970-01-01'), (date_add(DATE'9999-12-31', 1)), (date_add(DATE'0001-01-01', -1)), (NULL) AS t(d);

-- to_json writes its dates / timestamps with the same formatters (also a dateFormat option); to_csv / format_string
SELECT to_json(named_struct('d', date_add(DATE'9999-12-31', 2), 'e', date_add(DATE'0001-01-01', -1), 'f', DATE'2024-02-29')),
       to_json(array(date_add(DATE'9999-12-31', 2))), to_json(map('k', date_add(DATE'0001-01-01', -1))),
       to_json(named_struct('t', CAST(date_add(DATE'9999-12-31', 2) AS TIMESTAMP))),
       to_json(named_struct('d', date_add(DATE'9999-12-31', 2)), map('dateFormat', 'yyyy/MM/dd'));

SELECT to_csv(named_struct('d', date_add(DATE'9999-12-31', 2), 'e', date_add(DATE'0001-01-01', -1))),
       format_string('%s|%s', date_add(DATE'9999-12-31', 2), date_add(DATE'0001-01-01', -1)), string(date_add(DATE'0001-01-01', -400));

-- the days the hybrid calendar skips (1582-10-05 .. 1582-10-14) print as 1582-10-15 under LEGACY (conf-fuzz seed 9126)
SELECT d, CAST(d AS STRING), to_json(named_struct('d', d)), string(date_add(d, -1))
FROM VALUES (DATE'1582-10-04'), (DATE'1582-10-05'), (DATE'1582-10-10'), (DATE'1582-10-14'), (DATE'1582-10-15'), (DATE'1582-10-16'), (DATE'0100-03-01') AS t(d);
