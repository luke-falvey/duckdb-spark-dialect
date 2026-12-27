-- Windows, grouping, joins, subqueries and set operations over one small table.

-- @setup
CREATE TABLE lz_h1(id INT, g STRING, v INT, w DOUBLE, d DATE) USING parquet;

-- @setup
INSERT INTO lz_h1 VALUES (1,'a',5,1.5,DATE'2024-01-01'),(2,'a',NULL,2.5,DATE'2024-01-02'),(3,'b',7,NULL,NULL),(4,'b',7,-1.0,DATE'2024-02-01'),(5,NULL,0,0.0,DATE'2024-02-01');

SELECT g, sum(v) OVER w1 s, avg(w) OVER w2 a FROM lz_h1 WINDOW w1 AS (PARTITION BY g ORDER BY id), w2 AS (ORDER BY id ROWS 1 PRECEDING) ORDER BY id;

SELECT id, sum(v) OVER (ORDER BY d RANGE BETWEEN INTERVAL 1 DAY PRECEDING AND CURRENT ROW), count(*) OVER (ORDER BY w RANGE BETWEEN 1.0 PRECEDING AND 1.0 FOLLOWING) FROM lz_h1 ORDER BY id;

SELECT id, variance(w) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), collect_list(v) OVER (PARTITION BY g ORDER BY id), max_by(id, v) OVER (PARTITION BY g) FROM lz_h1 ORDER BY id;

SELECT g, sum(sum(v)) OVER (ORDER BY g), rank() OVER (ORDER BY sum(v) DESC) FROM lz_h1 GROUP BY g ORDER BY g;

SELECT * FROM (SELECT id, row_number() OVER (PARTITION BY g ORDER BY v DESC, id) rn FROM lz_h1) WHERE rn = 1 ORDER BY id;

SELECT g, count(*) FILTER (WHERE v > 5), sum(CASE WHEN w > 0 THEN 1 END) FROM lz_h1 GROUP BY g ORDER BY g;

SELECT coalesce(g, 'z') AS g, count(*) FROM lz_h1 GROUP BY g ORDER BY 1;

SELECT g AS v, sum(v) FROM lz_h1 GROUP BY v ORDER BY 1;

SELECT v % 2 AS m, count(*) FROM lz_h1 GROUP BY m ORDER BY m;

SELECT g, v FROM lz_h1 GROUP BY ALL ORDER BY ALL;

SELECT id FROM lz_h1 ORDER BY ALL DESC;

SELECT g, id FROM lz_h1 GROUP BY g;

SELECT g, sum(v) FROM lz_h1 GROUP BY g HAVING sum(w) > 0 ORDER BY sum(w);

SELECT year(d) y, month(d) m, count(*) FROM lz_h1 GROUP BY year(d), month(d) WITH ROLLUP ORDER BY 1, 2, 3;

SELECT g, v, grouping(g), count(*) FROM lz_h1 GROUP BY g, v WITH CUBE ORDER BY 1, 2, 3, 4;

SELECT id, explode(array(id, v)) FROM lz_h1 ORDER BY id, 2;

SELECT id, posexplode(array(g)) AS (p, c) FROM lz_h1 ORDER BY id;

SELECT id, inline(array(struct(id, g), struct(v, 'q'))) FROM lz_h1 ORDER BY id, 2;

SELECT * FROM lz_h1 a, lz_h1 b WHERE a.id = b.id + 1 ORDER BY a.id;

SELECT a.*, b.v AS bv FROM lz_h1 a LEFT JOIN lz_h1 b ON a.v = b.v AND b.id > 3 ORDER BY a.id, bv;

SELECT * FROM lz_h1 a RIGHT JOIN (SELECT 5 AS id, 'q' AS q) b USING (id);

SELECT id, a.g FROM lz_h1 a FULL JOIN (SELECT 9 AS id) b USING (id) ORDER BY id;

SELECT id, (SELECT max(v) FROM lz_h1 i WHERE i.g = o.g AND i.id < o.id) FROM lz_h1 o ORDER BY id;

SELECT id FROM lz_h1 o WHERE v = (SELECT max(v) FROM lz_h1 i WHERE i.g = o.g) ORDER BY id;

SELECT id FROM lz_h1 WHERE (g, v) IN (SELECT g, v FROM lz_h1 WHERE id > 3) ORDER BY id;

SELECT id FROM lz_h1 WHERE v > ALL (SELECT 5);

SELECT id, (SELECT v FROM lz_h1) FROM lz_h1;

SELECT * FROM lz_h1 MINUS SELECT * FROM lz_h1 WHERE id > 1;

SELECT g FROM lz_h1 EXCEPT ALL SELECT 'a' ORDER BY g;

SELECT g FROM lz_h1 INTERSECT ALL SELECT g FROM lz_h1 WHERE id IN (1, 3, 4) ORDER BY g;

SELECT 1 a UNION SELECT 2 b ORDER BY a DESC;

SELECT 1, 2 UNION SELECT 1;

SELECT array(1) UNION SELECT map(1, 2);

SELECT v + g FROM lz_h1 ORDER BY 1;

SELECT upper(id), length(w), concat(id, d), substring(w, 1, 2) FROM lz_h1 ORDER BY id;

SELECT id = '1', d = '2024-01-01', w > '1', g < 5, v = 7.0 FROM lz_h1 ORDER BY id;

SELECT * EXCEPT (g, w) FROM lz_h1 ORDER BY id;

SELECT lz_h1.*, id AS i2 FROM lz_h1 LIMIT 0;

SELECT /* c */ id -- tail;

SELECT "a" "b", 'a' 'b', r'\n', 'a\tb', '\u0041', 'it''s';

SELECT id FROM lz_h1 WHERE g = 'a' AND (v IS NULL OR v <> 5) OR NOT (w > 0) ORDER BY id;

SELECT id FROM lz_h1 WHERE id BETWEEN SYMMETRIC 3 AND 1;

SELECT max(struct(v, id)), min(array(v)), max(named_struct('a', g)) FROM lz_h1;

SELECT count(*), count(1), count(v), count(v, w), count(DISTINCT v, w), count(DISTINCT *) FROM lz_h1;

SELECT avg(v), sum(w), sum(v) / count(v), stddev_pop(v), var_samp(w) FROM lz_h1;

SELECT approx_percentile(v, array(0.1, 0.9)), percentile(v, 0.3), median(w), mode(v) FROM lz_h1;

SELECT INTERVAL 5 DAYS > INTERVAL 1 DAY, DATE'2024-01-01' BETWEEN '2023-01-01' AND '2025-01-01';

SELECT id FROM lz_h1 DISTRIBUTE BY g SORT BY id;

SELECT id FROM lz_h1 CLUSTER BY id;

SELECT IDENTIFIER('i' || 'd') FROM IDENTIFIER('lz_h1') ORDER BY 1;

SELECT transform(array(3, 1), x -> x + id) FROM lz_h1 ORDER BY id;

SELECT reduce(sequence(1, id), 0, (a, x) -> a + x) FROM lz_h1 ORDER BY id;

EXECUTE IMMEDIATE 'SELECT 1';

SELECT id, lag(v, 2, -1) OVER (ORDER BY id), lead(v, -1) OVER (ORDER BY id), first(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) FROM lz_h1 ORDER BY id;
