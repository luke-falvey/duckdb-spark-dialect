-- Phase 1 (type identity) regressions for Spark's interval ranges and CalendarInterval: rendering, literals, typing.

-- to_json / format_string / sentences of interval ranges and CalendarInterval values
SELECT to_json(array(INTERVAL '5' HOUR, INTERVAL '-1 02:03:04.000001' DAY TO SECOND));

SELECT to_json(map('a', INTERVAL '-1-2' YEAR TO MONTH, 'b', INTERVAL '0' MONTH));

SELECT to_json(named_struct('c', make_interval(0, 1, 0, 2, 3), 'd', CAST('1 day' AS INTERVAL)));

SELECT format_string('%d|%s|%x', INTERVAL '1-2' YEAR TO MONTH, INTERVAL '1 02:03:04.5' DAY TO SECOND, INTERVAL '-5' MONTH);

SELECT format_string('%s %s', CAST('1 day 2 hours' AS INTERVAL), CAST(NULL AS INTERVAL HOUR));

SELECT printf('%010d', INTERVAL '90' MINUTE);

SELECT sentences(INTERVAL '1-2' YEAR TO MONTH), sentences(CAST(INTERVAL '5' HOUR AS STRING));

SELECT sentences('it\'s a \'quoted\' word, don\'t stop. Next one');

-- interval literals: Spark's multi-unit string grammar, unit-to-unit formats, overflow, aliases
SELECT typeof(interval '\n interval\t1 hour 30 minutes'), interval '\n interval\t1 hour 30 minutes';

SELECT typeof(interval '1 week'), interval '1 week', typeof(interval '-1.5 seconds'), interval '-1.5 seconds';

SELECT typeof(interval 1 day 0 hours), typeof(interval '+ 3' month), interval '+ 3' month;

SELECT interval 30 day day, interval 2 hours hours;

SELECT interval '1day';

SELECT interval ' ';

SELECT interval '1.5 hours';

SELECT interval '1 month -';

SELECT interval '1:2' hour to second;

SELECT typeof(interval '1 2' day to hour), interval '1 2' day to hour, interval '-1:02' hour to minute;

SELECT interval '1 01:02' day to second;

SELECT interval 106751992 day;

SELECT interval 106751991 day 4 hours;

SELECT interval 2147483648 months;

SELECT interval '0000000000000000000001' day;

SELECT interval - 1 FROM (SELECT 1 AS interval);

SELECT interval 5 quarter;

-- strings and ANSI intervals: STRING in a UNION, IN subquery, coalesce, CASE, array; errors in comparisons and greatest
SELECT 'abc' IN (SELECT x FROM VALUES (INTERVAL '5' HOUR) AS t(x)), INTERVAL '1-2' YEAR TO MONTH IN (SELECT 'INTERVAL \'1-2\' YEAR TO MONTH' AS c);

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT INTERVAL '-1 02:03' DAY TO MINUTE AS v) ORDER BY v;

SELECT coalesce('abc', INTERVAL '5' MONTH), CASE WHEN false THEN 'abc' ELSE INTERVAL '5' HOUR END, array('x', INTERVAL '1' DAY);

SELECT INTERVAL '1' DAY = '1 day';

SELECT '5' < INTERVAL '5' MONTH;

SELECT least(INTERVAL '5' HOUR, 'abc');

SELECT array_append(array('abc'), INTERVAL '5' HOUR);

SELECT array_contains(array(INTERVAL '5' MONTH), '5');

-- div of intervals, HAVING an interval
SELECT INTERVAL '1' DAY div INTERVAL '-5' HOUR, INTERVAL '1-2' YEAR TO MONTH div INTERVAL '-5' MONTH;

SELECT INTERVAL '1' MONTH div INTERVAL '1' DAY;

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING INTERVAL '1' DAY;

-- function arguments: an ANSI interval is never implicitly a number; extract only the fields of the range
SELECT char(INTERVAL '65' MONTH);

SELECT nanvl(INTERVAL '1' DAY, 1D);

SELECT width_bucket(5.3, 0.2, INTERVAL '10' HOUR, 5);

SELECT width_bucket(INTERVAL '5' DAY, INTERVAL '0' DAY, INTERVAL '10' DAY, 2), width_bucket(INTERVAL '5' MONTH, INTERVAL '0' YEAR, INTERVAL '1' YEAR, 3);

SELECT histogram_numeric(col, INTERVAL '3' MONTH) FROM VALUES (0), (1) AS tab(col);

SELECT percentile_approx(col, 0.5, INTERVAL '100' SECOND) FROM VALUES (0), (1) AS tab(col);

SELECT hll_sketch_estimate(hll_sketch_agg(col)) FROM VALUES (INTERVAL '1' HOUR) AS tab(col);

SELECT json_tuple('{"a":1}', INTERVAL '1' MINUTE);

SELECT extract(MINUTE FROM INTERVAL '1 02:03' DAY TO MINUTE), date_part('MONTH', INTERVAL '1-2' YEAR TO MONTH), extract(SECOND FROM INTERVAL '05.5' SECOND);

SELECT extract(DAY FROM INTERVAL '50' HOUR);

SELECT date_part('QUARTER', INTERVAL '1-2' YEAR TO MONTH);

SELECT map(INTERVAL '1' YEAR, 1, 2, 2);

-- IN (subquery) of year-month and day-time intervals
SELECT x IN (SELECT INTERVAL '1' DAY) FROM VALUES (INTERVAL '1' MONTH) AS t(x);

SELECT INTERVAL '1' DAY IN (SELECT x FROM VALUES (INTERVAL '24' HOUR) AS t(x)), INTERVAL '12' MONTH IN (SELECT INTERVAL '1' YEAR);

-- string casts with the ANSI literal form; from_json / from_csv with interval schemas
SELECT CAST("INTERVAL -'-1-2' YEAR TO MONTH" AS INTERVAL YEAR TO MONTH), CAST("interval '10:20' hour to minute" AS INTERVAL HOUR TO MINUTE), TRY_CAST("interval '1' day" AS INTERVAL HOUR);

SELECT from_json('{"a":"1", "b":"INTERVAL \'2 03\' DAY TO HOUR", "c":"x", "d":"1 hour"}', 'a INTERVAL MONTH, b INTERVAL DAY TO HOUR, c INTERVAL HOUR, d INTERVAL');

SELECT from_csv('5,1-2,x', 'a INTERVAL SECOND, b INTERVAL YEAR TO MONTH, c INTERVAL DAY'), to_csv(from_csv('5,1-2', 'a INTERVAL SECOND, b INTERVAL YEAR TO MONTH'));

-- interval ranges inside nested types, nullif
SELECT typeof(CAST(NULL AS MAP<STRING, INTERVAL MINUTE TO SECOND>)), typeof(CAST(NULL AS STRUCT<a: INTERVAL YEAR, b: ARRAY<INTERVAL HOUR>>));

SELECT typeof(nullif(INTERVAL '1' DAY, INTERVAL '2' DAY)), nullif(INTERVAL '1' DAY, INTERVAL '2' DAY);

-- make_dt_interval seconds, unbase64 of an interval, DATE + an interval column, exact division
SELECT make_dt_interval(0, 0, 0, 9999999999.999999), make_dt_interval(1, 2, 3, '4.5'), make_dt_interval(1, 2, 3, 'x');

SELECT unbase64(INTERVAL '5' HOUR), unbase64('QUJ'), unbase64('QU JD R A');

SELECT d + i, d - i FROM VALUES (DATE'2024-02-28', INTERVAL '1 02' DAY TO HOUR), (DATE'2024-02-28', INTERVAL '-30' MINUTE) AS t(d, i);

SELECT d + i FROM VALUES (DATE'2024-01-31', INTERVAL '1' MONTH) AS t(d, i);

SELECT (INTERVAL '106751991 04:00:54.775807' DAY TO SECOND) / 3, INTERVAL '-5' SECOND / 2, INTERVAL '7' MONTH / 2;

-- RANGE frames with an interval offset: cast to a numeric ORDER BY key in the offset's end field
SELECT k, sum(1) OVER (ORDER BY k RANGE BETWEEN INTERVAL '2' HOUR PRECEDING AND INTERVAL '1' HOUR FOLLOWING) FROM VALUES (1), (2), (4), (5) AS t(k) ORDER BY k;

SELECT k, count(1) OVER (ORDER BY k DESC RANGE BETWEEN INTERVAL '1-1' YEAR TO MONTH PRECEDING AND CURRENT ROW) FROM VALUES (1L), (13L), (15L) AS t(k) ORDER BY k;

SELECT sum(1) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) FROM VALUES (DATE'2024-01-01') AS t(k);

SELECT sum(1) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) FROM VALUES (DATE'2024-01-01'), (DATE'2024-02-01') AS t(k);

SELECT sum(1) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) FROM VALUES (1.5D) AS t(k);

-- CACHE TABLE ... AS: the cached query gets the dialect's rewrites (interval literals keep their range)
CACHE TABLE ip_cached AS SELECT INTERVAL '1-2' YEAR TO MONTH AS ym, interval 3 hours 4 minutes AS hm;

SELECT typeof(ym), typeof(hm), ym, hm FROM ip_cached;

UNCACHE TABLE ip_cached;
