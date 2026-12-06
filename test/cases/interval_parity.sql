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
