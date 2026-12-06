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
