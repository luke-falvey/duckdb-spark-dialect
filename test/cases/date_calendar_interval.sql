-- DATE +/- a calendar interval with a time part: DateAddInterval.

SELECT DATE'2024-03-10' + make_interval(0,0,0,0,26);

SELECT DATE'2024-03-10' + make_interval(0,0,0,1,0), DATE'2024-03-10' + make_interval(0,0,0,0,25), DATE'2024-03-10' + make_interval(0,0,0,0,-1), DATE'2024-03-10' - make_interval(0,0,0,0,26), DATE'2024-03-10' + make_interval(0,1,0,0,48);

SELECT d + make_interval(0,0,0,0,26) FROM VALUES (DATE'2024-05-05') t(d);

SELECT typeof(DATE'2024-03-10' + make_interval(0,0,0,0,26));

SELECT d + i FROM VALUES (DATE'2024-05-05', make_interval(0,0,0,0,26)) t(d, i);

SELECT DATE'2024-03-10' + CAST('26 hours' AS INTERVAL);

SELECT DATE'2024-03-10' + INTERVAL '1 day 26 hours';

SELECT DATE'2024-03-10' + make_interval(0,1,0,1,-1), DATE'2024-01-31' + make_interval(0,1,0,0,23,59), DATE'1960-01-01' - make_interval(0,0,0,0,1), DATE'1960-01-01' + make_interval(0,0,0,0,1);

SELECT try_add(DATE'2024-03-10', make_interval(0,0,0,0,26)), try_subtract(DATE'2024-03-10', make_interval(0,0,0,0,26));

SELECT make_interval(0,0,0,0,26) + DATE'2024-03-10';

SELECT d + make_interval(0,0,0,0,h) FROM VALUES (DATE'2024-05-05', 26), (DATE'2024-05-05', 0), (NULL, 1), (DATE'2024-05-05', NULL), (DATE'9999-12-31', 0), (DATE'9999-12-30', 25) t(d, h);

SELECT d - make_interval(0,0,0,0,h) FROM VALUES (DATE'2024-05-05', 26), (DATE'2024-05-05', 0), (DATE'0001-01-02', 25) t(d, h);
