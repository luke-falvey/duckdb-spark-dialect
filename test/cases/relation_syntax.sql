-- Relations, inline tables and default values as Spark's grammar reads them: parentheses around one relation, an alias
-- after TABLESAMPLE, clause words as relation names and aliases, rows of VALUES that are expressions, WITH and generator
-- aliases without AS, INSERT ... SELECT default

CREATE TABLE rs_t (a INT, b INT) USING parquet;

INSERT INTO rs_t VALUES (1, 2), (3, 4);

SELECT * FROM (rs_t);

SELECT t.a FROM (rs_t) t;

SELECT * FROM (rs_t x);

SELECT x.a FROM (rs_t x) y;

SELECT y.a FROM (rs_t x) y;

SELECT * FROM ((rs_t));

SELECT * FROM (rs_t JOIN rs_t u ON rs_t.a = u.a);

SELECT * FROM (rs_t) JOIN (rs_t) u ON rs_t.a = u.a;

SELECT * FROM lateral lateral;

SELECT * FROM lateral rs_t;

SELECT * FROM (rs_t) AS t(c, d);

SELECT foo.a FROM rs_t TABLESAMPLE (100 PERCENT) foo ORDER BY 1;

SELECT foo.a FROM rs_t TABLESAMPLE (5 ROWS) AS foo ORDER BY 1;

SELECT c FROM (SELECT * FROM rs_t) TABLESAMPLE (100 PERCENT) AS foo(c, d) ORDER BY 1;

SELECT rs_t.a FROM rs_t x TABLESAMPLE (5 ROWS);

SELECT * FROM VALUES (1) + 1, 2;

SELECT * FROM VALUES (1), abs(-2), (3) AS t(a) WHERE a > 1;

SELECT * FROM VALUES struct(1, 2), struct(3, 4);

SELECT * FROM VALUES struct(1 AS x, 2), (3, 4) AS t;

SELECT * FROM VALUES named_struct('a', 1);

SELECT * FROM VALUES CAST(1 AS STRING), 'x';

SELECT * FROM VALUES CASE WHEN true THEN 1 END, 2 t(a);

SELECT * FROM VALUES 1 + 1, -2, array(1)[0];

SELECT * FROM VALUES (1 AS a), (2);

SELECT * FROM VALUES (1), (null);

VALUES 1 + 1, 2;

VALUES abs(-1), (2) ORDER BY 1 LIMIT 1;

SELECT explode(map('a', 1)) (k, v);

SELECT explode(array(1, 2)) (k);

SELECT 1, posexplode(array(5)) (p, c), 2;

WITH c (SELECT 1 AS a) SELECT * FROM c;

WITH c (SELECT 1 AS a), d (SELECT a + 1 AS b FROM c) SELECT * FROM c, d;

WITH AS (SELECT 1 AS a) SELECT * FROM AS;

SELECT * FROM (null);

SELECT * FROM rs_t where JOIN rs_t window ON where.a = window.a ORDER BY 1;

SELECT * FROM rs_t order JOIN rs_t group USING (a) ORDER BY order.b;

SELECT sort.a, limit.b FROM rs_t sort JOIN rs_t limit ON sort.a = limit.a ORDER BY 1;

SELECT count(*) FROM rs_t JOIN rs_t cluster;

SELECT count(*) FROM rs_t pivot, rs_t unpivot;

SELECT count(*) FROM rs_t select JOIN rs_t from;

SELECT window, count(*) FROM (SELECT a AS window FROM rs_t) GROUP BY window WITH ROLLUP ORDER BY 1;

SELECT limit, count(*) FROM (SELECT a AS limit FROM rs_t) GROUP BY limit GROUPING SETS ((limit), ()) ORDER BY 1;

SELECT * FROM (SELECT 1 a) UNPIVOT (v FOR n IN (a)) AS left;

SELECT left.v FROM (SELECT 1 a) UNPIVOT (v FOR n IN (a)) AS left;

SELECT * FROM rs_t PIVOT (sum(b) FOR a IN (1)) p;

SELECT * FROM rs_t minus;

SELECT window.a FROM VALUES (1), (2) window(a);

SELECT window.a FROM range(2) AS window(a);

SELECT * FROM rs_t lateral;

SELECT * FROM rs_t AS where WHERE where.a = 1;

SELECT * FROM rs_t where WHERE where.a = 1;

SELECT limit FROM (SELECT 1 limit) limit LIMIT 1;

SELECT * FROM rs_t limit LIMIT 1;

SELECT count(*) FROM rs_t having HAVING count(*) > 1;

SELECT * FROM rs_t asof JOIN rs_t b ORDER BY ALL;

SELECT * FROM rs_t asof JOIN rs_t;

SELECT count(*) FROM (rs_t) TABLESAMPLE (100 PERCENT);

SELECT u.a FROM rs_t TABLESAMPLE (100 PERCENT) t JOIN rs_t TABLESAMPLE (100 PERCENT) AS u ON t.a = u.a ORDER BY 1;

SELECT * FROM (rs_t t JOIN (rs_t) u ON t.a = u.a) WHERE t.a = 1;

SELECT * FROM (range(2)) r;

SELECT * FROM (VALUES (1), (2)) v;

SELECT * FROM (VALUES struct(1, 2)) v;

SELECT * FROM VALUES (1, 2), struct(3, 4) AS v(a, b) ORDER BY a DESC;

SELECT * FROM VALUES struct(1);

SELECT * FROM VALUES INTERVAL 1 DAY, INTERVAL '2' DAY AS v(a);

SELECT * FROM VALUES (1) IS NULL, NOT true, 1 BETWEEN 0 AND 2 v;

SELECT * FROM VALUES (SELECT 1), (2);

SELECT * FROM VALUES (1) + 1, 2 JOIN VALUES 3 u ON true;

SELECT * FROM VALUES DATE '2024-01-01', DATE '2024-01-02' v(d) WHERE d > '2024-01-01';

SELECT order.a, group.b FROM rs_t order, rs_t group WHERE order.a = group.a ORDER BY 1;

SELECT sum(a) OVER (PARTITION BY limit ORDER BY order) x FROM VALUES (1, 2, 3) t(a, limit, order);

SELECT a FROM VALUES (2, 1), (1, 2) t(a, limit) ORDER BY limit, a LIMIT 1;

SELECT limit FROM VALUES (2), (1) t(limit) SORT BY limit LIMIT 5;

SELECT 1 AS a WHERE EXISTS (SELECT 1 FROM (rs_t));

WITH a (SELECT 1 AS x), b (y) (SELECT x FROM a) SELECT * FROM b, a;

SELECT inline(array(struct(1, 2), struct(3, 4))) (x, y);

SELECT * FROM rs_t left JOIN rs_t b ON rs_t.a = b.a ORDER BY 1;

SELECT * FROM rs_t where LEFT JOIN rs_t having USING (a) WHERE where.a = 1;

INSERT INTO rs_t SELECT nope, 1;

INSERT INTO rs_t SELECT rs_t.nope, 1 FROM rs_t;

CREATE TABLE rs_x USING parquet AS SELECT nope FROM rs_t;

CREATE TABLE rs_u (a INT, b INT, limit INT, where INT) USING parquet;

INSERT INTO rs_u VALUES (1, 2, 3, 4), (3, 4, 5, 6);

SELECT limit BETWEEN 1 AND 4 x, where NOT IN (1) y FROM rs_u;

CREATE TEMPORARY VIEW rs_v AS SELECT from FROM (SELECT 1 AS from);

SELECT * FROM rs_v;

CREATE SCHEMA rs_db;

CREATE TABLE rs_db.from (a INT) USING parquet;

INSERT INTO rs_db.from VALUES (1);

SELECT * FROM rs_db.from;

CREATE TABLE using (a INT) USING parquet;

ALTER TABLE using ADD COLUMNS (using INT);

SELECT * FROM using;

ALTER TABLE using ADD COLUMNS (values INT, limit STRING);

SELECT * FROM using;

SELECT * FROM rs_u JOIN lateral rs_u;

SELECT * FROM rs_u, lateral rs_u x;

SELECT * FROM rs_u using JOIN rs_u b;

SELECT 1 from UNION SELECT 2;

INSERT INTO rs_u SELECT 1, 2, 3, default;

SELECT * FROM rs_u ORDER BY a, b, limit, where NULLS FIRST;

INSERT INTO rs_u SELECT default, default, 7, 8;

INSERT INTO rs_u (a, b) SELECT 9, default;

INSERT INTO rs_u SELECT 1, 2, 3, default + 1;

SELECT * FROM rs_u ORDER BY a NULLS FIRST, b NULLS FIRST, limit NULLS FIRST;

CREATE TABLE rs_d (a INT, b INT DEFAULT 42) USING parquet;

INSERT INTO rs_d SELECT 1, default;

INSERT INTO rs_d SELECT default, 5 UNION ALL SELECT 2, default;

INSERT INTO rs_d SELECT 7, default FROM rs_d;

INSERT INTO rs_d WITH c AS (SELECT 1) SELECT 8, default FROM c;

INSERT INTO rs_d (b, a) SELECT default, 10;

INSERT INTO rs_d SELECT * FROM (SELECT 11, default);

INSERT INTO rs_d SELECT DISTINCT 12, default;

INSERT INTO rs_d SELECT 13, default AS x;

INSERT INTO rs_d SELECT 14, default LIMIT 1;

INSERT INTO rs_d FROM rs_d SELECT 15, default;

SELECT * FROM rs_d ORDER BY a NULLS FIRST, b;

CREATE TABLE rs_e (a INT, b INT DEFAULT 42) USING parquet;

INSERT INTO rs_e SELECT 13, default AS x;

INSERT INTO rs_e SELECT 14, default + 1;

INSERT INTO rs_e SELECT 14, coalesce(default, 1);

INSERT INTO rs_e SELECT 14, default + 1 FROM (SELECT 1 AS default);

INSERT INTO rs_e SELECT 15, default FROM (SELECT 1 AS default);

INSERT INTO rs_e (SELECT 16, default);

INSERT INTO rs_e SELECT 17, `default`;

INSERT INTO rs_e SELECT 18, default WHERE true;

INSERT INTO rs_e SELECT 19, default ORDER BY 1;

INSERT INTO rs_e SELECT max(a), default FROM rs_e;

INSERT INTO rs_e SELECT 20, default FROM rs_e GROUP BY a;

INSERT INTO rs_e SELECT 21, 1 UNION SELECT 22, default;

INSERT INTO rs_e SELECT 23, default, 3;

INSERT INTO rs_e SELECT 24, (SELECT default);

INSERT INTO rs_e SELECT * FROM VALUES (25, default);

INSERT INTO rs_e VALUES (26, default + 1);

SELECT * FROM rs_e ORDER BY a NULLS FIRST, b;

INSERT OVERWRITE rs_e SELECT 27, default;

SELECT * FROM rs_e ORDER BY a NULLS FIRST, b;

CREATE TABLE rs_p (a INT, b INT DEFAULT 5, p INT) USING parquet PARTITIONED BY (p);

INSERT INTO rs_p PARTITION (p = 3) SELECT 1, default;

INSERT OVERWRITE rs_p PARTITION (p = 3) SELECT 2, default;

SELECT * FROM rs_p;

INSERT INTO rs_p PARTITION (p) SELECT 3, default, 7;

INSERT INTO rs_p PARTITION (p = 4) VALUES (4, DEFAULT);

INSERT INTO rs_p VALUES (5, DEFAULT, 6), (6, 1, DEFAULT);

INSERT INTO rs_p (b, a) VALUES (DEFAULT, 5);

SELECT * FROM rs_p ORDER BY a, p;

UPDATE rs_p SET b = DEFAULT;

-- FROM is the alias of the item before it where a whole clause follows
SELECT 1 FROM WHERE 1 = 1;

SELECT 1 FROM LIMIT 5;

SELECT 2 FROM ORDER BY 1;

SELECT count(*) FROM HAVING count(*) > 0;

SELECT sum(1) OVER w FROM WINDOW w AS (ORDER BY 1);

SELECT where.a FROM VALUES (1), (2) between(a) JOIN VALUES (1) where(a) USING (a);

SELECT over.col FROM VALUES (1) over(col);

SELECT with IN (SELECT 1) FROM (SELECT 1 AS with);

SELECT 1 WHERE 1 IN (SELECT regexp FROM (SELECT 1 AS regexp) WHERE regexp IS NOT NULL);

SELECT FROM.a, limit.b FROM VALUES (1, 2) from(a, b) JOIN VALUES (1, 2) limit(a, b) USING (a);

WITH from AS (SELECT 1 AS a, 2 AS from) SELECT from.a, from + 1, x.from FROM (SELECT * FROM from) x JOIN from USING (a);

WITH from AS (SELECT 1 AS a, 2 AS from) SELECT x.a from FROM from x;

SELECT minus IN (SELECT 1), left, natural FROM (SELECT minus, 1 left, 2 natural FROM (SELECT 1 AS minus) a) b;

SELECT a FROM rs_t as ORDER BY a;

SELECT as.a FROM rs_t as LEFT JOIN rs_t b ON as.a = b.a ORDER BY 1;

CREATE TABLE from (a INT) USING parquet;

INSERT INTO from VALUES (1), (1);

SELECT a FROM from GROUP BY a;

SELECT a FROM from WHERE a = 1;

CREATE TABLE rs_w (flag BOOLEAN) USING parquet;

INSERT INTO rs_w VALUES (true), (false), (NULL);

SELECT * FROM rs_w WHERE flag ORDER BY 1;

SELECT * FROM rs_w w WHERE (flag);

SELECT * FROM rs_w WHERE (flag) = true;

SELECT * FROM rs_w WHERE (rs_w.flag);

SELECT * FROM rs_w WHERE (NOT flag);

SELECT where.a FROM rs_t WHERE (a, b) ORDER BY 1;

SELECT a FROM rs_t WHERE (a);

SELECT count(*) FROM rs_w JOIN rs_w b WHERE (flag);

SELECT * FROM (SELECT true AS flag) WHERE (flag);

SELECT id FROM (SELECT 1 AS id) WHERE nullif(id, 1) IS NULL AND id IN (1);

SELECT * FROM (SELECT limit compute FROM (SELECT 1 AS limit) UNION ALL SELECT 9 compute) ORDER BY 1;

SELECT intersect FROM (SELECT intersect FROM VALUES (2) AS t(intersect));

SELECT array_sort(array(2, 1), (left, right) -> CASE WHEN left IS NULL THEN 0 WHEN left < right THEN -1 ELSE 1 END);

SELECT minus + 1, 1 left, 2 natural FROM (SELECT 1 AS minus);

CREATE TABLE rs_l (a INT, limit INT, offset INT, s STRING) USING parquet;

INSERT INTO rs_l VALUES (1, 5, 2, 'x'), (2, 1, 2, 'y');

SELECT a FROM rs_l WHERE limit IN (5);

SELECT a FROM rs_l WHERE limit NOT IN (5, 6) AND a > 0;

SELECT a FROM rs_l WHERE offset IN (2);

SELECT a FROM rs_l WHERE limit LIKE '5';

SELECT a FROM rs_l WHERE limit NOT RLIKE '5';

SELECT a FROM rs_l WHERE limit IN (SELECT 5);

SELECT a FROM rs_l x WHERE limit IN (5);

SELECT a FROM rs_l x WHERE limit LIKE '5';

SELECT a FROM rs_l WHERE rs_l.limit IN (5);

SELECT a FROM rs_l WHERE (limit IN (5));

SELECT x.a FROM rs_l x JOIN rs_l WHERE limit IN (5);

SELECT x.a FROM rs_l x JOIN rs_l y ON x.a = y.a WHERE x.limit IN (5);

SELECT * FROM ORDER BY 1;

SELECT * FROM LIMIT 5;

SELECT 1, * FROM WHERE true;

SELECT 1 AS a, rs_l.* FROM WHERE true;
