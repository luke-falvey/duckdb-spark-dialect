-- reserved words (with ANSI mode) are no identifiers unless quoted: aliases, column and table names, qualified names,
-- struct fields; the reserved words Spark still takes as a function name (left, right, filter, cast,
-- percentile_cont) or as an expression (current_date, current_timestamp, current_user, user); with the setting off
-- all of them are identifiers; keywords in their own place and quoted names are the negative controls

SELECT 1 AS left, 2 AS time;

SELECT x AS select FROM VALUES (1) t(x);

SELECT user.x FROM VALUES (1) user(x);

SELECT struct(1 AS order).order;

SELECT time FROM VALUES (1) t(time);

SELECT x FROM VALUES (1) AS user(x);

SELECT any(x), some(x) FROM VALUES (true) t(x);

SELECT current_date IS NOT NULL, current_timestamp IS NOT NULL, current_user IS NOT NULL, user IS NOT NULL;

SELECT left('abc', 1), right('abc', 1), cast(1 AS string), filter(array(1, 2), x -> x > 1);

SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x), count(*) FILTER (WHERE x > 0) FROM VALUES (1) t(x);

SELECT 1 AS `order`, `select`.a FROM VALUES (1) `select`(a);

SELECT x FROM VALUES (1) AS t(x) WHERE x IN (1) GROUP BY x HAVING x > 0 ORDER BY x LIMIT 1 OFFSET 0;

SELECT CASE WHEN x IS NULL THEN 1 ELSE 2 END FROM VALUES (1) t(x) JOIN VALUES (1) u(y) ON x = y;

-- reserved words in their grammatical places are no identifiers: ALL and DISTINCT as set quantifiers of SELECT, of
-- UNION / INTERSECT / EXCEPT / MINUS and of aggregate arguments; ANY / SOME / ALL as quantifiers of LIKE; DISTINCT in
-- IS DISTINCT FROM; BOTH / LEADING / TRAILING / FROM / FOR / IN in the special function forms; ESCAPE; UNKNOWN; TABLE

SELECT ALL x FROM VALUES (1), (1) t(x) ORDER BY x;

SELECT DISTINCT x FROM VALUES (1), (1) t(x);

SELECT x FROM VALUES (1) t(x) UNION ALL SELECT x FROM VALUES (1) t(x);

SELECT x FROM VALUES (1) t(x) UNION DISTINCT SELECT x FROM VALUES (1) t(x);

SELECT x FROM VALUES (1), (1) t(x) INTERSECT ALL SELECT x FROM VALUES (1), (1) t(x);

SELECT x FROM VALUES (1) t(x) INTERSECT DISTINCT SELECT x FROM VALUES (1) t(x);

SELECT x FROM VALUES (1), (1), (2) t(x) EXCEPT ALL SELECT x FROM VALUES (1) t(x) ORDER BY x;

SELECT x FROM VALUES (1), (2) t(x) EXCEPT DISTINCT SELECT x FROM VALUES (1) t(x);

SELECT x FROM VALUES (1), (2) t(x) MINUS ALL SELECT x FROM VALUES (1) t(x);

SELECT count(DISTINCT x), count(ALL x), sum(DISTINCT x), sum(ALL x) FROM VALUES (1), (1), (2) t(x);

SELECT 'abc' LIKE ANY ('a%', 'z%'), 'abc' LIKE SOME ('z%'), 'abc' LIKE ALL ('a%', '%c'), 'abc' NOT LIKE ALL ('z%');

SELECT 'abc' ILIKE ANY ('A%'), 'abc' NOT ILIKE ANY ('A%');

SELECT 1 IS DISTINCT FROM NULL, 1 IS NOT DISTINCT FROM 1;

SELECT trim(BOTH 'x' FROM 'xax'), trim(LEADING 'x' FROM 'xax'), trim(TRAILING 'x' FROM 'xax');

SELECT substring('abcdef' FROM 2 FOR 3), position('c' IN 'abc'), extract(YEAR FROM DATE'2024-01-02');

SELECT 'a_c' LIKE 'a!_c' ESCAPE '!', NULL IS UNKNOWN, true IS NOT UNKNOWN;

SELECT x FROM VALUES (1) t(x) CROSS JOIN VALUES (2) u(y) NATURAL JOIN VALUES (2) v(y);

SELECT * FROM VALUES (1) t(x) FULL OUTER JOIN VALUES (1) u(x) USING (x);

SELECT x, count(*) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM VALUES (1) t(x);

SELECT x FROM VALUES (1) t(x) WHERE EXISTS (SELECT 1) AND x IN (SELECT 1) OR NOT x BETWEEN 0 AND 2;

SELECT CAST(NULL AS INT) IS NULL, TRUE, FALSE, INTERVAL '1' DAY, TIMESTAMP'2024-01-01 00:00:00';
