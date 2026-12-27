-- columns, relations and windows named like a word of a clause: subscripts, fields, window names

SELECT by[0] FROM VALUES (array(1)) t(by);

SELECT distinct[0] FROM VALUES (array(1)) t(distinct);

SELECT values[0] FROM VALUES (array(1)) t(values);

SELECT like[0] FROM VALUES (array(1)) t(like);

SELECT return[0] FROM VALUES (array(1)) t(return);

SELECT when[0] FROM VALUES (array(1)) t(when);

SELECT then[0] FROM VALUES (array(1)) t(then);

SELECT else[0] FROM VALUES (array(1)) t(else);

SELECT case[0] FROM VALUES (array(1)) t(case);

SELECT qualify[0] FROM VALUES (array(1)) t(qualify);

SELECT over[0] FROM VALUES (array(1)) t(over);

SELECT window[0] FROM VALUES (array(1)) t(window);

SELECT filter[0] FROM VALUES (array(1)) t(filter);

SELECT within[0] FROM VALUES (array(1)) t(within);

SELECT asof[0] FROM VALUES (array(1)) t(asof);

SELECT limit[0] FROM VALUES (array(1)) t(limit);

SELECT offset[0] FROM VALUES (array(1)) t(offset);

SELECT end[0] FROM VALUES (array(1)) t(end);

SELECT not[0] FROM VALUES (array(1)) t(not);

SELECT and[0] FROM VALUES (array(1)) t(and);

SELECT or[0] FROM VALUES (array(1)) t(or);

SELECT in[0] FROM VALUES (array(1)) t(in);

SELECT is[0] FROM VALUES (array(1)) t(is);

SELECT between[0] FROM VALUES (array(1)) t(between);

SELECT interval[0] FROM VALUES (array(1)) t(interval);

SELECT group[0] FROM VALUES (array(1)) t(group);

SELECT order[0] FROM VALUES (array(1)) t(order);

SELECT having[0] FROM VALUES (array(1)) t(having);

SELECT where[0] FROM VALUES (array(1)) t(where);

SELECT select[0] FROM VALUES (array(1)) t(select);

SELECT by[0], by[1] FROM VALUES (array(1, 2)) t(by) WHERE by[0] = 1 ORDER BY by[0];

SELECT default.b.c FROM VALUES (named_struct('b', named_struct('c', 1))) t(default);

SELECT default.b FROM VALUES (named_struct('b', 1)) t(default);

SELECT default.a FROM VALUES (1) default(a);

SELECT sum(a) OVER cross FROM VALUES (1), (2) t(a) WINDOW cross AS (ORDER BY a);

SELECT sum(a) OVER cross over FROM VALUES (1), (2) t(a) WINDOW cross AS (ORDER BY a);

SELECT * FROM (SELECT 1 AS a, 2 AS b) t PIVOT (max(t.a) FOR t.b IN (2, 3));

SELECT a.b FROM VALUES (1) t(a) WHERE (SELECT 1);

SELECT * FROM VALUES (1) t(a) WHERE (SELECT 1 FROM VALUES (1) u(b) WHERE u.b = t.a);

SELECT * FROM VALUES (1) t(a) WHERE (SELECT true FROM VALUES (1) u(b) WHERE u.b = t.a);

SELECT * FROM VALUES (1,2) or(a,b);

SELECT * FROM VALUES (1,2) regexp(a,b);

SELECT * FROM VALUES (1,2) and(a,b);

SELECT * FROM VALUES (1,2) rlike(a,b);

SELECT * FROM VALUES (1,2) like(a,b);

SELECT * FROM VALUES (1,2) is(a,b);

SELECT * FROM VALUES (1,2) in(a,b);

SELECT * FROM VALUES (1,2) between(a,b);

SELECT * FROM VALUES (1,2) not(a,b);

SELECT * FROM VALUES (1,2) div(a,b);

SELECT * FROM (SELECT 1 a) or(a);

SELECT * FROM (SELECT 1 a) in(a);

SELECT substring('abc' FROM true);

SELECT substring('abc' FROM '2');

SELECT substring('abc' FROM 2 FOR true);

SELECT substring('abc' FROM 1.5);

SELECT 9.unset;

SELECT 9.unset, 1.set FROM VALUES (1) t(a);

SELECT 9.a;

SELECT 9.e;

SELECT 9.d;

SELECT 9.dd;

SELECT 1.e2x;

SELECT 1.5a;

SELECT 1.l;

SELECT a, A FROM (SELECT 1 a, 2 b) t;

SELECT sum(x) OVER (ORDER BY y) FROM VALUES (1.5D,1),(1e20D,2),(-1e20D,3) t(x,y);

SELECT cast(X'ff' AS STRING), length(cast(X'ff' AS STRING));

SELECT count(*) FROM VALUES (1) or;

SELECT * FROM VALUES (1) in;

SELECT 1 or, 2 in, 3 like;

SELECT 1 AS or, 2 AS in, 3 AS like, 4 AS between, 5 AS is, 6 AS not;

SELECT or.a FROM VALUES (1) or(a);

SELECT not.a FROM VALUES (1) not(a);

SELECT in.a, `in`.a FROM VALUES (1) in(a);

WITH div AS (SELECT 1 AS div) SELECT div.div FROM div;

WITH div AS (SELECT 1 AS div) SELECT div div FROM div;

WITH div AS (SELECT 1 AS div) SELECT * FROM div;

WITH x AS (SELECT 1 AS div) SELECT div FROM x;

WITH x AS (SELECT 1 AS div) SELECT x.div, div div FROM x;

WITH div AS (SELECT 1 AS a) SELECT div.a, a FROM div;

WITH div AS (SELECT 1 AS a) SELECT 1, 2 div FROM div;

SELECT 9.a.b;

SELECT 1.5.a;

SELECT .5a;

SELECT 1.5e;

SELECT 1.5e5a;

SELECT 1.5BDx;

SELECT 1.5d;

SELECT 1.5 a;

SELECT 1.a + 1;

SELECT 9.5 FROM VALUES (1) t(a) WHERE 1.5=1.5and true;

SELECT 1.5AS b;

SELECT 1.5_a;

SELECT CASE WHEN true THEN 1.5END;

SELECT CASE WHEN true THEN 1.END;

SELECT 1.and true;

SELECT 5.div 2;

SELECT * FROM VALUES (1.5),(2.5)a;

SELECT 1e5a;

SELECT 15a;

CREATE OR REPLACE TEMP VIEW kw AS SELECT 1 AS a, true AS b, 'x' AS s;

SELECT a or FROM kw;

SELECT b or FROM kw;

SELECT b and FROM kw;

SELECT s like FROM kw;

SELECT s rlike FROM kw;

SELECT s regexp FROM kw;

SELECT s ilike FROM kw;

SELECT a div FROM kw;

SELECT a in FROM kw;

SELECT a between FROM kw;

SELECT a is FROM kw;

SELECT a not FROM kw;

SELECT a div FROM kw LIMIT 1;

SELECT a div FROM kw u;

SELECT a div FROM kw JOIN kw u;

SELECT b or FROM kw, kw u;

SELECT b or FROM kw u;

SELECT b or FROM kw WHERE true;

SELECT b or FROM kw JOIN kw u;

SELECT div FROM kw;

SELECT or FROM kw;

SELECT 1, a div FROM kw;

SELECT (SELECT a div FROM kw);

SELECT a as div FROM kw;


SELECT array( describe ) FROM VALUES (1) t(describe);

SELECT array(describe) FROM VALUES (1) t(describe);

SELECT array(desc) FROM VALUES (1) t(desc);

SELECT array(show) FROM VALUES (1) t(show);

SELECT upper(describe) FROM VALUES (1) t(describe);

SELECT (describe) FROM VALUES (1) t(describe);

SELECT describe > 1, describe FROM VALUES (1) t(describe);

SELECT array(describe, 1), array(1, describe) FROM VALUES (1) t(describe);

SELECT a IN (describe) FROM VALUES (1, 1) t(a, describe);

SELECT a IN (show) FROM VALUES (1, 1) t(a, show);

SELECT a IN (summarize) FROM VALUES (1, 1) t(a, summarize);

SELECT a IN (values) FROM VALUES (1, 1) t(a, values);

SELECT array(values) FROM VALUES (1, 1) t(a, values);

SELECT array(from) FROM VALUES (1, 1) t(a, from);

SELECT array(pivot), array(unpivot), array(table) FROM VALUES (1, 1, 2) t(pivot, unpivot, table);

SELECT typeof(grouping()) FROM VALUES (1) t(a) GROUP BY CUBE(a);

SELECT grouping() FROM VALUES (1) t(a) GROUP BY CUBE(a);

SELECT grouping(a, a) FROM VALUES (1) t(a) GROUP BY CUBE(a);

SELECT 1 + grouping() FROM VALUES (1) t(a) GROUP BY CUBE(a);

SELECT grouping_id() FROM VALUES (1) t(a) GROUP BY CUBE(a);

SELECT count(*) FROM VALUES (1) t(a) GROUP BY CUBE(a) HAVING grouping() = 0;

SELECT count(*) FROM VALUES (1) t(a) GROUP BY CUBE(a) ORDER BY grouping();

SELECT count(CAST(d AS INT)), count(CAST(CAST(d AS DECIMAL(4,2)) AS SMALLINT)) FROM VALUES (2.5D), (1.5D) t(d);

SELECT CAST(2.0 AS INT) IS NULL, isnotnull(CAST(d AS INT)) FROM VALUES (2.5BD) t(d);

SELECT coalesce(CAST(d AS INT), 1) FROM VALUES (2.5BD) t(d);

SELECT * FROM VALUES (map('a',1)) t(m) WHERE m['a'] = 1;

SELECT NATURAL FROM VALUES (1) t(natural);

SELECT CASE id WHEN 1 THEN INTERVAL '1' DAY / 0 END FROM range(3) offset(id);

SELECT id FROM range(3) limit(id);

SELECT id FROM range(3) offset(id);

SELECT offset.id FROM range(3) offset(id);

SELECT id FROM range(3) window(id);

SELECT id FROM explode(array(1)) offset(id);

SELECT CAST(INTERVAL DAY AS INTERVAL) FROM VALUES (1) t(interval);

SELECT CAST(INTERVAL '1' DAY AS INTERVAL);

SELECT CAST(INTERVAL 1 DAY AS INTERVAL);

SELECT INTERVAL DAY FROM VALUES (1) t(interval);

SELECT CAST(a AS INTERVAL) FROM VALUES (INTERVAL '1' DAY) t(a);

SELECT CAST(a AS INTERVAL) FROM VALUES (INTERVAL '1' MONTH) t(a);

SELECT try_cast(INTERVAL '1' DAY AS INTERVAL);

SELECT CAST(date'2020-01-02' - date'2020-01-01' AS INTERVAL);

SELECT a FROM (SELECT 1 a) limit(a) LIMIT (1);

