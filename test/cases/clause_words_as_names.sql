-- Clause words as columns and aliases, subscripted, partitioned by, and before FROM.

SELECT then FROM VALUES (1, 2) t(then, b);

SELECT then, b FROM VALUES (1, 2) t(then, b);

SELECT then, sum(b) OVER (PARTITION BY then ORDER BY b) FROM VALUES (1, 2) t(then, b);

SELECT b, sum(b) OVER (PARTITION BY then ORDER BY b) FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER (PARTITION BY then) FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER (ORDER BY then) FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER (PARTITION BY b ORDER BY then DESC) FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER (PARTITION BY then, b) minus FROM VALUES (1, 2) t(then, b);

SELECT b minus FROM VALUES (1, 2) t(then, b);

SELECT b minus, then FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER () minus FROM VALUES (1, 2) t(then, b);

SELECT sum(b) minus FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER () except FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER () union FROM VALUES (1, 2) t(then, b);

SELECT sum(b) OVER () intersect FROM VALUES (1, 2) t(then, b);

SELECT CASE WHEN b = 2 THEN then ELSE b END FROM VALUES (1, 2) t(then, b);

SELECT CASE WHEN then = 1 THEN then END FROM VALUES (1, 2) t(then, b);

SELECT CASE then WHEN 1 THEN 2 END FROM VALUES (1, 2) t(then, b);

SELECT CASE WHEN b = then THEN 1 END FROM VALUES (1, 2) t(then, b);

SELECT then + 1, then * b, (then), -then FROM VALUES (1, 2) t(then, b);

SELECT max(then) FROM VALUES (1, 2) t(then, b) GROUP BY then HAVING then > 0 ORDER BY then;

SELECT not[0] FROM VALUES (array(1)) t(not);

SELECT not[0] + 1, b FROM VALUES (array(1), 2) t(not, b);

SELECT not['a'] FROM VALUES (map('a', 1)) t(not);

SELECT not FROM VALUES (true) t(not);

SELECT not, 1 FROM VALUES (true) t(not);

SELECT not not FROM VALUES (true) t(not);

SELECT not.a FROM VALUES (named_struct('a', 1)) t(not);

SELECT b FROM VALUES (array(1), 2) t(not, b) WHERE not[0] = 1;

SELECT b FROM VALUES (array(true), 2) t(not, b) WHERE NOT not[0];

SELECT case[0], when[0] FROM VALUES (array(1), array(2)) t(case, when);

SELECT exists[0], in[0], like[0], between[0] FROM VALUES (array(1), array(2), array(3), array(4)) t(exists, in, like, between);

SELECT distinct[0], all[0] FROM VALUES (array(1), array(2)) t(distinct, all);

SELECT interval[0], date[0], timestamp[0] FROM VALUES (array(1), array(2), array(3)) t(interval, date, timestamp);

SELECT end[0], else[0], then[0], from[0], cast[0], null[0] FROM VALUES (array(1), array(2), array(3), array(4), array(5), array(6)) t(end, else, then, from, cast, null);

SELECT select[0], where[0], and[0], or[0], is[0] FROM VALUES (array(1), array(2), array(3), array(4), array(5)) t(select, where, and, or, is);

SELECT not[0] FROM VALUES (array(1)) update(not);

SELECT not FROM VALUES (array(1)) update(not);

SELECT a FROM VALUES (array(1)) update(a);

SELECT when[0] FROM VALUES (array(1)) update(when);

SELECT a minus, a FROM VALUES (1) t(a);

SELECT a minus;

SELECT 1 minus;

SELECT * FROM (SELECT 1 minus);

SELECT 1 AS minus, minus FROM VALUES (1) t(minus);

SELECT a FROM VALUES (1) t(a) minus SELECT 1;

SELECT a minus FROM VALUES (1) t(a) MINUS SELECT 2;

SELECT a MINUS SELECT 2 FROM VALUES (1) t(a);

SELECT 1 a MINUS FROM VALUES (1) t(a) SELECT a;

