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

-- window(t, d, s[, startTime]) in the select list without GROUP BY: TimeWindowing expands each row into one row per
-- window that contains t (Expand + Filter); a NULL t has no window, so its row is dropped
SELECT window(CAST('2021-01-01 00:07:00' AS TIMESTAMP), '1 hour', '30 minutes', '15 minutes') AS w;

SELECT window(CAST('2021-01-01 00:07:00' AS TIMESTAMP), '1 hour', '30 minutes') AS w;

SELECT a, window(b, '10 minutes', '5 minutes') FROM VALUES ('A1', '2021-01-01 00:00:00'), ('A2', NULL), ('A3', '2021-01-01 00:12:00') AS tab(a, b) WHERE a <> 'x' ORDER BY a, window.start;

SELECT window(b, '10 minutes', '5 minutes').start AS s, a FROM VALUES ('A1', '2021-01-01 00:00:00') AS tab(a, b) ORDER BY s;

SELECT a, window(b, '10 minutes', '5 minutes', '2 minutes') AS w FROM VALUES ('A1', '2021-01-01 00:04:30') AS tab(a, b);

SELECT count(*) AS n FROM (SELECT window(b, '10 minutes', '5 minutes') AS w FROM VALUES ('2021-01-01 00:00:00'), ('2021-01-01 00:03:00') AS tab(b));

SELECT window(b, '10 minutes', '5 minutes') AS w1, window(b, '20 minutes', '5 minutes') AS w2 FROM VALUES ('2021-01-01 00:00:00') AS tab(b);

-- BooleanEquality: a BOOLEAN compared with a literal 0 / 1 is rewritten before Spark names the column
SELECT b = 0, 0 = b, b = 1, 1L = b, b = 0.0, b == 1, b = 2 FROM VALUES (true), (false), (CAST(NULL AS BOOLEAN)) AS t(b);

SELECT b != 0, b <> 1, b <=> 0, 1 <=> b, NOT b <=> 1, (b = 0) AND b FROM VALUES (true), (false), (CAST(NULL AS BOOLEAN)) AS t(b);
