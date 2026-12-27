-- Generated names that depend on a column's type, under ORDER BY of a hidden column, in subqueries and set operations.

-- @setup
CREATE TABLE name_q(id INT, i INT, d DATE, s STRING, w DOUBLE, l BIGINT, g STRING, v INT, ts TIMESTAMP) USING parquet;

SELECT id = '1' FROM name_q;

SELECT id = '1', d = '2024-01-01' FROM name_q;

SELECT id = '1', w > '1', s < 5, id = 7.0 FROM name_q;

SELECT id = 1, id FROM name_q;

SELECT id = '1', id FROM name_q;

SELECT d + 1, date_add(d, 1), date_sub(d, i) FROM name_q;

SELECT d + 1 FROM name_q;

SELECT d + 1, d - 1 FROM name_q;

SELECT d + i, d - i, i + d, d + 1Y, date_sub(d, 1) FROM name_q;

SELECT d - d, d - DATE'2024-01-01', ts - ts, ts - d FROM name_q;

SELECT s + 1, s = 1, s || id, s > 1.5, l = id, w = id, s = d, ts > '2024-01-01', s IN (1, 2), id IN ('1') FROM name_q;

SELECT id = '1' FROM name_q ORDER BY id;

SELECT id = '1', d = '2024-01-01' FROM name_q ORDER BY id;

SELECT id = '1', d = '2024-01-01', w > '1', g < 5, v = 7.0 FROM name_q ORDER BY id;

SELECT d + 1, date_add(d, 1), date_sub(d, i) FROM name_q ORDER BY id;

SELECT d + 1 FROM name_q ORDER BY id;

SELECT d + 1, id FROM name_q ORDER BY id;

SELECT d + 1 FROM name_q ORDER BY d;

SELECT id + 1, s || 'x' FROM name_q ORDER BY l;

SELECT d + 1 FROM name_q LIMIT 1;

SELECT DISTINCT d + 1 FROM name_q;

SELECT d + 1, count(*) FROM name_q GROUP BY d;

SELECT d + 1 FROM name_q UNION ALL SELECT d FROM name_q;

SELECT * FROM (SELECT d + 1 FROM name_q);

SELECT d + 1, sum(id) OVER () FROM name_q;

SELECT g < 5 FROM name_q ORDER BY id;

SELECT id > '1' AND g = 3 FROM name_q ORDER BY id;

SELECT id BETWEEN '1' AND 3 FROM name_q ORDER BY id;

SELECT concat(id = '1') FROM name_q ORDER BY id;

SELECT if(id = '1', 1, 2) FROM name_q ORDER BY id;

SELECT * FROM (SELECT id = '1', d + 1 FROM name_q ORDER BY id) ORDER BY 1;

SELECT d + 1 FROM name_q INTERSECT SELECT d FROM name_q;

SELECT d - 1 FROM name_q EXCEPT SELECT d FROM name_q ORDER BY 1;

SELECT id = '1' FROM name_q UNION SELECT true;

SELECT * FROM (SELECT d + 1 AS x, i FROM name_q) ORDER BY i;

SELECT x + 1 FROM (SELECT d + 1 AS x, i FROM name_q) ORDER BY i;

SELECT x FROM (SELECT d + 1 AS x FROM name_q) UNION ALL SELECT d FROM name_q;

SELECT a.*, b.* FROM (SELECT d + 1 FROM name_q) a, (SELECT id = '1' FROM name_q) b;

SELECT (SELECT max(d) + 1 FROM name_q) FROM name_q ORDER BY id;

SELECT max(d) + 1, count(*) = '1' FROM name_q GROUP BY id ORDER BY id;

SELECT d + INTERVAL '1' DAY, d + INTERVAL 1 MONTH FROM name_q ORDER BY id;

SELECT v = 1, g = true FROM name_q ORDER BY id;

SELECT sum(l) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM name_q ORDER BY i;

-- @setup
CREATE TABLE name_r(id INT, d DATE, s STRING, i INTERVAL DAY TO SECOND, m MAP<STRING,INT>, st STRUCT<a:INT>, bo BOOLEAN, b BINARY) USING parquet;

-- @setup
CREATE VIEW name_v AS SELECT d + 1 AS x, id FROM name_r;

-- @setup
CREATE TABLE name_s(id INT, d DATE, s STRING, i INTERVAL DAY TO SECOND, m MAP<STRING,INT>, st STRUCT<a:INT>, bo BOOLEAN, b BINARY, ts TIMESTAMP, v INT) USING parquet;

WITH t AS (SELECT d + 1 FROM name_r) SELECT * FROM t;

WITH t AS (SELECT d + 1, id FROM name_r) SELECT * FROM t a JOIN t b USING (id);

SELECT * FROM name_v;

SELECT i + d, m.a, m['a'], st.a, st['a'], bo = 1, lpad(b, 3), d - d FROM name_r ORDER BY id;

SELECT * FROM (SELECT i + d, m.a, st['a'], bo = 1, lpad(b, 3) FROM name_r);

SELECT * FROM (SELECT DISTINCT d + 1 FROM name_r LIMIT 3);

SELECT i + d FROM name_r UNION ALL SELECT d FROM name_r ORDER BY 1;

SELECT count(d + 1), max(d + 1), collect_list(bo = 1) FROM name_r;

SELECT max(d + 1) FROM name_r GROUP BY id ORDER BY id;

SELECT max(d + 1) OVER (PARTITION BY d + 1 ORDER BY id) FROM name_r;

SELECT d + 1 FROM name_r GROUP BY d + 1 ORDER BY d + 1;

SELECT d + 1, count(*) FROM name_r GROUP BY 1 HAVING count(*) > 0 ORDER BY 2;

SELECT if(bo = 1, d + 1, d) FROM name_r WHERE id > 0 ORDER BY id;

SELECT explode(array(d + 1)) FROM name_r;

SELECT inline(array(struct(d + 1, id))) FROM name_r;

SELECT struct(d + 1, id), named_struct('a', d + 1) FROM name_r;

SELECT (SELECT d + 1 FROM name_r LIMIT 1);

SELECT x.* FROM name_r LATERAL VIEW explode(array(d + 1)) x;

SELECT * FROM name_r PIVOT (max(d) FOR id IN (1, 2));

SELECT * FROM (SELECT id, bo FROM name_r) PIVOT (count(1) FOR bo IN (true, false));

SELECT sum(id) FILTER (WHERE bo = 1) FROM name_r;

SELECT CASE WHEN bo = 1 THEN d + 1 END FROM name_r ORDER BY id;

SELECT s || (d + 1), CAST(d + 1 AS STRING), string(d + 1), year(d + 1) FROM name_r ORDER BY id;

SELECT -(id), +id, NOT bo, ~id, !bo FROM name_r ORDER BY s;

SELECT sum(id) OVER (PARTITION BY m.a ORDER BY st['a']) FROM name_s;

SELECT sum(id) OVER (PARTITION BY bo = 1 ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM name_s;

SELECT lag(d + 1) OVER (ORDER BY id), sum(m.a) OVER (), first(ts + i) OVER (ORDER BY id) FROM name_s;

SELECT max(ts + i), min(i + ts), max(ts) + INTERVAL 1 DAY FROM name_s GROUP BY id;

SELECT ts + i, count(*) FROM name_s GROUP BY ts + i;

SELECT m.a, sum(m.a), st['a'] FROM name_s GROUP BY m.a, st['a'];

SELECT sum(id) AS x, max(d + 1) y FROM name_s GROUP BY bo = 1;

SELECT x, count(*) FROM (SELECT d + 1 AS x FROM name_s) GROUP BY x;

SELECT x + 1, max(x) FROM (SELECT d + 1 AS x FROM name_s) GROUP BY x;

SELECT x = 1, max(x) FROM (SELECT id = 1 AS x FROM name_s) GROUP BY x;

WITH a AS (SELECT id = 1 AS x, d - 1 AS y FROM name_s) SELECT x, y, x = 1, y - 1, max(y) + 1 FROM a GROUP BY x, y;

WITH a AS (SELECT max(d + 1), count(bo = 1) FROM name_s), b AS (SELECT * FROM a) SELECT * FROM b;

SELECT rank() OVER (ORDER BY max(d + 1)) FROM name_s GROUP BY id;

SELECT lpad(b, 2), max(lpad(b, 2)) FROM name_s GROUP BY lpad(b, 2);

SELECT max(d + v), max(d - v), max(v + d) FROM name_s;

SELECT array_agg(d - 1), first(d + 1, true), collect_set(m['a']) FROM name_s;

SELECT count(DISTINCT d + 1), count(DISTINCT d + 1, id), sum(DISTINCT m.a) FROM name_s;

SELECT (SELECT max(d + 1) FROM name_s), id FROM name_s ORDER BY v;
