-- References to columns of one name in a derived table, trailing commas, constant sort keys, struct rows and more names after inline tables

SELECT a FROM VALUES (1, 2) t(a, a);

SELECT * FROM VALUES (1, 2) t(a, a);

SELECT b FROM VALUES (1, 2) t(a, a, b);

SELECT t.a FROM (SELECT 1 a, 2 a) t;

SELECT extract(DAY FROM d2 - full) FROM VALUES (DATE '2024-01-03', DATE '2024-01-01') AS i(d2, full);

SELECT 1 - full FROM VALUES (1) t(full);

SELECT abs(1 - full) FROM VALUES (1) t(full);

SELECT trim(BOTH 'a' FROM full) FROM VALUES ('ab') t(full);

SELECT extract(DAY FROM full) FROM VALUES (DATE '2024-01-03') t(full);

SELECT as FROM VALUES (array(1)) t(as) ORDER BY as[0];

SELECT as[0] FROM VALUES (array(1)) t(as);

SELECT CAST(as AS STRING) FROM VALUES (1) t(as);

SELECT a, count(*) AS all FROM VALUES (1), (1), (2) t(a) GROUP BY a ORDER BY all;

SELECT a, 3 - a AS all FROM VALUES (1), (2) t(a) ORDER BY all;

SELECT a, b FROM VALUES (2, 1), (1, 2) t(a, b) ORDER BY all;

SELECT (char), char FROM (SELECT 1 AS char UNION ALL SELECT 'abc' AS char) ORDER BY char;

SELECT char FROM (SELECT 1 AS char) ORDER BY char;

SELECT (char) FROM (SELECT 1 AS char);

SELECT (char), 1 FROM (SELECT 1 AS char);

SELECT (date), (int), (string) FROM (SELECT 1 AS date, 2 AS int, 3 AS string);

SELECT * FROM range(5) TABLESAMPLE (100 PERCENT);

SELECT * FROM VALUES (1) TABLESAMPLE (100 PERCENT);

SELECT * FROM VALUES (1) t(a) TABLESAMPLE (100 PERCENT);

SELECT * FROM (VALUES (1) t(a)) TABLESAMPLE (100 PERCENT);

SELECT * FROM (VALUES (1)) TABLESAMPLE (100 PERCENT) t(a);

SELECT null.b FROM VALUES (1) null(b);

SELECT true.b FROM VALUES (1) true(b);

SELECT * FROM VALUES (1), (2) rlike(a);

SELECT * FROM VALUES (1), (2) and(a);

SELECT * FROM VALUES (1), (2) div(a);

SELECT * FROM VALUES (1), (2) in(a);

SELECT * FROM VALUES (1), (2) is(a);

SELECT * FROM VALUES (1), (2) not(a);

SELECT * FROM VALUES (1), (2) over(a);

SELECT * FROM VALUES (1), (2) collate(a);

SELECT array(1, );

SELECT count(1, );

SELECT * FROM VALUES (1) t(a, );

SELECT * FROM VALUES (1, );

SELECT 1 IN (1, );

SELECT CAST(1 AS DECIMAL(3, ));

SELECT 1,;

SELECT a, FROM VALUES (1) t(a);

WITH c AS (SELECT 1 a) SELECT a, FROM c x WHERE a = 1;

WITH c AS (SELECT 1 a) SELECT a, FROM c;

SELECT a FROM VALUES (1) t(a) ORDER BY a,;

SELECT a FROM VALUES (1) t(a) GROUP BY a,;

SELECT named_struct('a', 1, ).a;

SELECT a FROM (SELECT 1 a, 2 A);

SELECT t.a FROM (SELECT 1 a, 1 a) t;

SELECT a FROM (SELECT 1 a) t, (SELECT 2 a) u;

SELECT 1 FROM (SELECT 1 a, 2 a) WHERE a = 1;

SELECT 1 FROM (SELECT 1 a, 2 a) ORDER BY a;

SELECT count(*) FROM (SELECT 1 a, 2 a) GROUP BY a;

SELECT a_1 FROM (SELECT 1 a, 2 a);

SELECT * FROM (SELECT 1 a, 2 a);

SELECT b FROM (SELECT 1 a, 2 a, 3 b);

WITH c AS (SELECT 1 a, 2 a) SELECT a FROM c;

WITH c(a, a) AS (SELECT 1, 2) SELECT a FROM c;

SELECT a FROM (SELECT * FROM (SELECT 1 a) t, (SELECT 2 a) u);

SELECT a FROM (SELECT t.a, u.a FROM (SELECT 1 a) t, (SELECT 2 a) u);

SELECT a FROM (SELECT x.*, x.* FROM (SELECT 1 a) x);

SELECT a FROM (SELECT x.a, x.a FROM (SELECT 1 a) x);

SELECT a FROM (SELECT 1 a, 2 a UNION ALL SELECT 3, 4);

SELECT a FROM (SELECT 1 a, 2 a) x JOIN (SELECT 1 b) y ON a = b;

SELECT x.a FROM (SELECT 1 a, 2 a) x JOIN (SELECT 1 a) y ON true;

SELECT 1 FROM (SELECT 1 a, 2 a) x JOIN (SELECT 1 a) y USING (a);

SELECT s.a FROM (SELECT named_struct('a', 1, 'a', 2) s);

SELECT a FROM (SELECT x.a, a FROM (SELECT 1 a) x);

SELECT a FROM (SELECT *, a FROM (SELECT 1 a) x);

SELECT a FROM (SELECT *, a + 0 AS a FROM (SELECT 1 a) x);

SELECT a FROM (SELECT x.a, y.a FROM VALUES (1) x(a) JOIN VALUES (1) y(a) USING (a));

SELECT a FROM (SELECT * FROM VALUES (1) x(a) JOIN VALUES (1) y(a) USING (a));

SELECT a FROM (SELECT * FROM VALUES (1) x(a) LEFT SEMI JOIN VALUES (1) y(a) ON x.a = y.a);

SELECT a FROM (SELECT * FROM VALUES (1) x(a) JOIN VALUES (1) y(a) ON x.a = y.a) WHERE a = 1;

SELECT c.a FROM (SELECT * FROM VALUES (1, 2) x(a, b) JOIN VALUES (1) y(a) ON x.a = y.a) c;

SELECT c.b FROM (SELECT * FROM VALUES (1, 2) x(a, b) JOIN VALUES (1) y(a) ON x.a = y.a) c;

SELECT a a FROM (SELECT 1 a, 2 a) ORDER BY a;

SELECT 5 a FROM (SELECT 1 a, 2 a) ORDER BY a;

SELECT 5 a FROM (SELECT 1 a, 2 a) GROUP BY a;

SELECT b AS a FROM (SELECT 1 a, 2 a, 3 b) HAVING a > 1;

SELECT count(*) AS a FROM (SELECT 1 a, 2 a, 3 b) GROUP BY b HAVING a > 0;

SELECT a_1 FROM (SELECT 1 a, 2 a, 3 a_1);

SELECT `a_1` FROM (SELECT 1 a, 2 A);

SELECT (SELECT max(a) FROM VALUES (3) z(a)) FROM (SELECT 1 a, 2 a);

SELECT a FROM (SELECT 1 a, 2 a) t(x, a);

SELECT a FROM (SELECT x.a, x.a FROM VALUES (1) x(a) UNION ALL SELECT 1, 2);

SELECT a FROM (SELECT DISTINCT 1 a, 2 a);

SELECT s.a FROM (SELECT named_struct('a', 7) s, 1 a, 2 a);

SELECT a.b FROM (SELECT named_struct('b', 7) a, 1 a);

SELECT extract(DAY FROM full - d2) FROM VALUES (DATE '2024-01-03', DATE '2024-01-01') AS i(d2, full);

SELECT extract(DAY FROM d2 - left) FROM VALUES (DATE '2024-01-03', DATE '2024-01-01') AS i(d2, left);

SELECT extract(DAY FROM d2 - x) FROM VALUES (DATE '2024-01-03', DATE '2024-01-01') AS i(d2, x);

SELECT extract(DAY FROM (d2 - full)) FROM VALUES (DATE '2024-01-03', DATE '2024-01-01') AS i(d2, full);

SELECT day(d2 - full) FROM VALUES (DATE '2024-01-03', DATE '2024-01-01') AS i(d2, full);

SELECT (d2 - full) FROM VALUES (2, 3) AS i(d2, full);

SELECT (char), char FROM (SELECT 1 AS char UNION ALL SELECT 2 AS char);

SELECT char FROM (SELECT 1 AS char UNION ALL SELECT 'abc' AS char);

SELECT char FROM (SELECT 1 AS char UNION ALL SELECT 'abc' AS char) ORDER BY char;

SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 'abc' AS x) ORDER BY x;

SELECT (x), x FROM (SELECT 1 AS x UNION ALL SELECT 'abc' AS x) ORDER BY x;

SELECT (x), x FROM (SELECT 1 AS x) ORDER BY x;

SELECT (x) y, x FROM (SELECT 1 AS x) ORDER BY x;

SELECT table.a, row.b FROM VALUES (1) table(a) JOIN VALUES (1, 'p') row(a, b) ON table.a = row.a;

SELECT * FROM VALUES (1, 2) interval(a, b);

SELECT a FROM VALUES (1) t(a) WHERE a IN (SELECT b FROM VALUES (1) limit(b));

SELECT regexp FROM VALUES (1) where(regexp);

SELECT b FROM VALUES (1) qualify(b);

SELECT summarize > 1, array(summarize) FROM VALUES (1) t(summarize);

SELECT * FROM VALUES (1), (2)(a);

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW struct(r) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW abs(a) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW array(a) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW sum(a) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW named_struct('a', a) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW map(a, a) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW if(true, 1, 2) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW coalesce(r) v AS e;

SELECT a, e FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW date(a) v AS e;

SELECT a, using FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW explode(r) AS using;

SELECT a, using FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW explode(r) v AS using WHERE a = 1;

SELECT left, using FROM VALUES (1, map(1, 2)) t(a, r) LATERAL VIEW explode(r) AS left, using;

SELECT a, where FROM VALUES (1, array(1, 2)) t(a, r) LATERAL VIEW explode(r) AS where WHERE a = 1;

SELECT regexp FROM VALUES (1) limit(regexp);

SELECT 1 FROM VALUES (1) t(a) JOIN VALUES (1, 'p') row(a, b) ON t.a = 1;

SELECT a, a_1 FROM (SELECT 1 a, 2 b, 3 a_1) ORDER BY a_1;

SELECT t.a_1 + 1, b FROM (SELECT 1 a, 2 a, 3 a_1, 4 b) t WHERE a_1 = 3 ORDER BY t.a_1;

SELECT count(*) FROM (SELECT x.a, y.a FROM VALUES (1) x(a) JOIN VALUES (1) y(a) ON x.a = y.a);

SELECT a FROM (SELECT y.* FROM VALUES (1) x(a) JOIN VALUES (1) y(a) ON x.a = y.a);

SELECT 1 a ORDER BY false;

SELECT 1 false ORDER BY false;

SELECT a, count(*) AS false FROM VALUES (1) t(a) GROUP BY a ORDER BY false;

SELECT a, count(*) AS false FROM VALUES (1) t(a) GROUP BY a HAVING count(*) > 0 ORDER BY false;

SELECT a, count(*) AS c FROM VALUES (1) t(a) GROUP BY a ORDER BY true;

SELECT a, count(*) AS null FROM VALUES (1) t(a) GROUP BY a ORDER BY null;

SELECT a FROM VALUES (1) t(a) ORDER BY 'x';

SELECT x FROM VALUES (1) t("x");

SELECT x FROM VALUES (1) AS "t"(x);

SELECT time FROM VALUES (1), (2) tablesample(time);

SELECT time FROM VALUES (1), (2) tablesample(time) WHERE time = 1;

SELECT a FROM VALUES (1, 2) as(a, b) TABLESAMPLE (100 PERCENT);

SELECT a FROM VALUES (1, 2), (1, 3)(a, b) GROUP BY a;

SELECT a, count(*) AS div FROM VALUES (1, 2), (1, 3), (2, 4)(a, b) GROUP BY a HAVING count(*) > 1 ORDER BY div;

SELECT count(*) AS div FROM VALUES (1, 2), (1, 3)(a, b);

SELECT count(*) AS as FROM VALUES (1, 2) regexp(a, b);

SELECT a FROM VALUES (2), (1) t(a) ORDER BY 'x', a;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY true DESC, a LIMIT 1;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY 1.5, a;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY 1L;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY null, 1;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY DATE '2024-01-01', a;

SELECT DISTINCT a FROM VALUES (2), (1) t(a) ORDER BY 'x', a;

SELECT a FROM VALUES (2) t(a) UNION ALL SELECT 1 ORDER BY 'x', a;

SELECT a FROM VALUES (2) t(a) UNION ALL SELECT 1 ORDER BY 'x', 1;

SELECT a, row_number() OVER (ORDER BY 'x', a) FROM VALUES (2), (1) t(a) ORDER BY a;

SELECT a FROM VALUES (2) t(a) SORT BY 'x';

SELECT a, count(*) FROM VALUES (2), (1) t(a) GROUP BY a ORDER BY 'x', a;

SELECT a, count(*) FROM VALUES (2), (1) t(a) GROUP BY 'x', a ORDER BY a;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY -1;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY 5;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY X'41', a;

SELECT a FROM VALUES (2), (1) t(a) ORDER BY INTERVAL '1' DAY, a;

SELECT max(a) FROM VALUES (2), (1) t(a) ORDER BY 'x';

SELECT a FROM VALUES (2), (1) t(a) ORDER BY 2S, a;

SELECT count(*) AS and FROM VALUES (1, 2) t(a, b);

SELECT count(*) AS in FROM VALUES (1, 2) t(a, b);

SELECT current_time FROM VALUES (1) t(current_time);

SELECT current_time + 1, abs(current_time) FROM VALUES (1) t(current_time) WHERE current_time = 1 ORDER BY current_time;

SELECT e FROM VALUES (array(1, 2)) t(current_time) LATERAL VIEW explode(current_time) v AS e;

SELECT e FROM VALUES (array(1, 2)) t(current_date) LATERAL VIEW explode(current_date) v AS e;

SELECT e FROM VALUES (array(1, 2)) t(user) LATERAL VIEW explode(user) v AS e;

SELECT e FROM VALUES (array(1, 2)) t(localtime) LATERAL VIEW explode(localtime) v AS e;

SELECT e FROM VALUES (array(1, 2)) t(localtimestamp) LATERAL VIEW explode(localtimestamp) v AS e;

SELECT b FROM VALUES (1) t(current_time) JOIN VALUES (1, 2) u(a, b) ON current_time = a;

SELECT * FROM (SELECT 1 AS a, 'x' AS join) PIVOT (max(a) FOR join IN ('x', 'y'));

SELECT * FROM (SELECT 1 AS a, 'x' AS where) PIVOT (max(a) FOR where IN ('x', 'y'));

SELECT * FROM (SELECT 1 AS a, 'x' AS from) PIVOT (max(a) FOR from IN ('x', 'y'));

SELECT * FROM (SELECT 1 AS a, 'x' AS left, 2 AS on) PIVOT (max(a) FOR (left, on) IN (('x', 2) AS m));

SELECT a, join FROM VALUES (1, 'x'), (2, 'y') t(a, join);

SELECT 1 FROM VALUES () AS t(a);

SELECT a FROM VALUES (1, 2) tablesample(a, b) TABLESAMPLE (100 PERCENT);

SELECT a FROM VALUES (1, 2) tablesample(a, b) WHERE b = 2;

SELECT e FROM VALUES ('a,b') t(user) LATERAL VIEW explode(split(user, ',')) v AS e;

SELECT e FROM VALUES ('a,b') t(user) JOIN VALUES (1) u(k) LATERAL VIEW explode(split(user, ',')) v AS e LATERAL VIEW explode(array(user, e)) w AS f;

SELECT f FROM VALUES ('a,b') t(a) LATERAL VIEW explode(split(a, ',')) v AS user LATERAL VIEW explode(array(user)) w AS f;

SELECT 1 FROM VALUES ('a') t(user) WHERE EXISTS (SELECT 1 FROM VALUES ('a') u(a) WHERE a = user);

SELECT e FROM VALUES (1) t(a) LATERAL VIEW explode(array(current_date > DATE '2000-01-01')) v AS e;

SELECT e FROM (SELECT 'a,b' AS user) LATERAL VIEW explode(split(user, ',')) v AS e;

SELECT e FROM (SELECT 'a,b' AS user) t LATERAL VIEW OUTER explode(split(user, ',')) v AS e;

WITH t AS (SELECT 'a,b' AS user) SELECT e, t.user FROM t LATERAL VIEW explode(split(user, ',')) v AS e;

SELECT e FROM VALUES (array(1, 2)) t(user) LATERAL VIEW explode(transform(user, user -> user + 1)) v AS e;

SELECT 1 FROM VALUES ('a') t(user) JOIN VALUES ('b') u(user) LATERAL VIEW explode(array(user)) v AS e;

SELECT a FROM VALUES (1) t(a) LATERAL VIEW all(array(a)) v AS e;

SELECT having.b, u.into FROM VALUES (1), (2) having(b) JOIN VALUES (1, 'p') u(b, into) ON having.b = u.b WHERE u.into IS NOT NULL;

SELECT distinct FROM VALUES (1, 2) only(distinct, b) TABLESAMPLE (100 PERCENT);

SELECT a IS DISTINCT FROM b FROM VALUES (1, 2) t(a, b);

SELECT a, distinct FROM VALUES (1, 2) t(a, distinct);

WITH s AS (SELECT 1 a, 2 b) SELECT as.a, b FROM s as WHERE as.a = 1 LIMIT 3;

SELECT a FROM VALUES (1) t(a) as WHERE a = 1;

SELECT where.a FROM (SELECT 1 a) AS where WHERE where.a = 1;

SELECT * FROM (SELECT for, x FROM VALUES (1, 'x'), (2, 'y') t(for, x)) PIVOT (max(for) FOR x IN ('x', 'y'));

SELECT row, as FROM ORDER BY row;

SELECT * FROM VALUES null;

SELECT * FROM VALUES 1, 2;

SELECT * FROM VALUES null, 1;

SELECT * FROM VALUES true, false;

SELECT * FROM VALUES current_date;

WITH values AS (SELECT 1 a) SELECT * FROM values;

WITH values AS (SELECT 1 a) SELECT * FROM values, values y;

WITH values AS (SELECT 1 a) SELECT * FROM values AS y;

WITH values AS (SELECT 1 a, 2 b) SELECT x.a, b FROM values x WHERE x.a = 1;

SELECT a, sum(b) OVER (PARTITION BY a ORDER BY b) over FROM VALUES (1, 2) t(a, b);

SELECT a, sum(b) OVER w over FROM VALUES (1, 2) t(a, b) WINDOW w AS (ORDER BY a);

SELECT a, sum(b) OVER from FROM VALUES (1, 2) t(a, b) WINDOW from AS (ORDER BY a);

SELECT (), 1;

SELECT a FROM VALUES (1) t(a) LATERAL VIEW distinct(array(a)) v AS e;

SELECT integer('1');

SELECT 1 % integer(a) FROM VALUES ('a, b') t(a);

SELECT int('1'), CAST('1' AS integer), integer FROM VALUES (1) t(integer);

SELECT x.a FROM VALUES (1) integer(a) JOIN VALUES (1) x(a) ON x.a = integer.a;

SELECT a, sum(b) OVER (PARTITION BY a ORDER BY b) by FROM VALUES (1, 2) where(a, b);

SELECT max(CAST(from AS INT)) FROM (SELECT 9 from);

SELECT count(a) FILTER (a <> 'b') FROM VALUES ('a'), ('b') t(a);

SELECT filter.a, b FROM VALUES (1, 2) filter(a, b);

SELECT filter(array(1, 2), x -> x > 1);

SELECT a, sum(b) OVER (PARTITION BY a ORDER BY b) set FROM VALUES (1, 2) offset(a, b);

SELECT * FROM VALUES ((1, 2)) t(a, b);

SELECT * FROM VALUES ((1, 2)), (3, 4);

SELECT * FROM VALUES ((1, 2)), ((3, 4)) t(a);

SELECT * FROM VALUES (((1, 2)));

SELECT * FROM VALUES ((1));

SELECT * FROM VALUES (struct(1, 2));

SELECT * FROM VALUES (struct(1, 2)) t(a, b);

SELECT * FROM VALUES ((1, 2), 3);

SELECT * FROM VALUES (named_struct('x', 1, 'y', 2)) t(a, b);

SELECT * FROM VALUES (((1, 2), 3));

SELECT * FROM VALUES ((SELECT 1)) t(a);

SELECT * FROM VALUES (((SELECT 1), 2)), struct(3, 4) t(a, b);

SELECT * FROM (VALUES ((1, 'x')), ((2, 'y'))) t(a, b);

SELECT * FROM VALUES (1, 2) t(a);

SELECT * FROM VALUES (1, 2), (3, 4) t(a);

SELECT * FROM VALUES ((1, 2)) t(a);

SELECT * FROM VALUES (struct(1, 2)) t(a);

SELECT a.col1 FROM VALUES ((1, 2), 3) t(a, b);

SELECT typeof(a) FROM VALUES ((1, (2, 3)), 3) t(a, b);

SELECT typeof((1, 2)), typeof((1, (2, 3))), (1, 2).col1;

SELECT * FROM (SELECT (1, 2) AS a);

SELECT a = (1, 2), a IN ((1, 2)) FROM VALUES ((1, 2), 3) t(a, b);

SELECT to_json(a) FROM VALUES ((1, 2), 3) t(a, b);

SELECT s IN ((1, 2)) FROM (SELECT struct(1, 2) s);

SELECT s IN ((1, 2), (3, 4)) FROM (SELECT struct(1, 2) s);

SELECT s NOT IN ((1, 2)) FROM (SELECT struct(1, 2) s);

SELECT s IN (struct(1, 2)) FROM (SELECT struct(1, 2) s);

SELECT s IN (struct(1, 2)) FROM (SELECT named_struct('x', 1, 'y', 2) s);

SELECT s IN ((1, 2)) FROM (SELECT named_struct('x', 1, 'y', 2) s);

SELECT (a, b) IN ((1, 2)) FROM VALUES (1, 2) t(a, b);

SELECT (a, b) IN ((1, 'x'), (2, 'y')) FROM VALUES (1, 'x') t(a, b);

SELECT s = (1, 2), s < (1, 3) FROM (SELECT struct(1, 2) s);

SELECT s IN ((1, 2L)) FROM (SELECT struct(1, 2) s);

SELECT s IN ((1, 'x')) FROM (SELECT struct(1, 2) s);

SELECT s IN ((1, 2, 3)) FROM (SELECT struct(1, 2) s);

SELECT s IN ((1, NULL)) FROM (SELECT struct(1, 2) s);

SELECT CASE s WHEN (1, 2) THEN 1 END FROM (SELECT struct(1, 2) s);

SELECT s BETWEEN (1, 1) AND (1, 3) FROM (SELECT struct(1, 2) s);

SELECT s IN ((1, (2, 3))) FROM (SELECT struct(1, struct(2, 3)) s);
