-- p8-signoff arity sweep: the operator names `and` / `or` / `not` called as functions (FunctionRegistry's And / Or / Not)
SELECT `and`(true, false) AS a, `or`(false, true) AS b, `not`(NULL) AS c, `and`(NULL, false) AS d, `or`(NULL, true) AS e;

SELECT `and`(true, false), `or`(false, true), `not`(true);

SELECT `and`(x, y), `not`(x) FROM VALUES (true, NULL), (false, true) AS t(x, y);

SELECT `or`(1, 0);

SELECT `and`(true);

SELECT `not`(true, false);

SELECT `and`('true', false) AS a;

-- window(t, windowDuration, slideDuration, startTime): the windows start startTime after the slide boundaries
SELECT a, window.start, window.end, count(*) AS n FROM VALUES ('A1', '2021-01-01 00:00:00'), ('A1', '2021-01-01 00:04:30'), ('A2', '2021-01-01 00:01:00') AS tab(a, b) GROUP BY a, window(b, '10 minutes', '5 minutes', '2 minutes') ORDER BY a, 2;

SELECT a, window.start, window.end, count(*) AS n FROM VALUES ('A1', '2021-01-01 00:00:00'), ('A1', '2021-01-01 00:04:30') AS tab(a, b) GROUP BY a, window(b, '10 minutes', '10 minutes', '-3 minutes') ORDER BY a, 2;
