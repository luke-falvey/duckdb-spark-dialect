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
