-- Generators of a select list (their product, window functions and aliases over them), and the aliases of a select
-- list where Spark does not see them

-- @setup
CREATE TABLE ga(id INT, dept STRING, tags ARRAY<STRING>, m MAP<STRING,INT>) USING parquet;

-- @setup
INSERT INTO ga VALUES (1,'eng',array('a','b'),map('k',1)),(2,'eng',array('b'),map()),(3,'ops',NULL,NULL);

SELECT id AS x FROM ga e WHERE x > 1;

SELECT id AS x FROM ga e WHERE x = 1 AND id > 0;

SELECT id + 1 AS x FROM ga e WHERE x > 1;

SELECT id + 1 AS x FROM ga e GROUP BY id HAVING x > 1;

SELECT id AS x, x + 1 AS y FROM ga e WHERE y > 1;

SELECT count(*) c FROM ga e WHERE c > 1;

SELECT id AS x FROM ga e JOIN (SELECT 1 z) ON x = z;

SELECT id AS x FROM (SELECT id FROM ga e) WHERE x > 1;

SELECT (SELECT max(id) FROM ga e WHERE x = 1) FROM (SELECT 1 y);

WITH a(x) AS (SELECT id, dept FROM ga e) SELECT x FROM a;

WITH a(x, y, z) AS (SELECT id, dept FROM ga e) SELECT x FROM a;

SELECT * FROM (SELECT id, dept FROM ga e) a(x);

SELECT * FROM ga a(x);

SELECT DISTINCT ON (dept) id FROM ga e;

SELECT id FROM ga e FETCH FIRST 1 ROW ONLY;

SELECT id FROM ga e OFFSET 1 LIMIT 1;

SELECT id FROM ga e LIMIT 50 PERCENT;

SELECT id FROM ga e LIMIT 50%;

SELECT explode(tags), explode(tags) FROM ga e;

SELECT explode(tags), explode(array(1, 2)) FROM ga e;

SELECT explode(tags) a, id, explode(array(1, 2, 3)) b FROM ga e;

SELECT explode(tags), posexplode(tags) FROM ga e;

SELECT explode(tags), explode_outer(array(1, 2)) FROM ga e;

SELECT id, explode(m), explode(tags) FROM ga e;

SELECT inline(array(struct(1, 2))), explode(tags) FROM ga e;

SELECT stack(2, 1, 2), explode(tags) FROM ga e;

SELECT explode(array(1, 2)), explode(array(3, 4));

SELECT explode(array(1, 2)) a, explode(array(3, 4)) b, explode(array(5, 6)) c;

SELECT count(*), explode(array(1, 2)) FROM ga e;

SELECT id, explode(tags), rank() OVER (ORDER BY id) FROM ga e;

SELECT DISTINCT explode(tags) FROM ga e;

SELECT explode(tags) t FROM ga e ORDER BY t;

SELECT explode(tags) t FROM ga e WHERE t = 'a';

SELECT explode(tags) FROM ga e LIMIT 1;

SELECT explode(tags) + 1 FROM ga e;

SELECT dept, explode(collect_list(id)) FROM ga e GROUP BY dept;

SELECT explode(explode(array(array(1)))) FROM ga e;

SELECT explode(tags) x, x FROM ga e;

SELECT id, explode(array(id, id + 1)) AS v, id * 2 FROM ga e;

SELECT explode(tags), * FROM ga e;

SELECT id AS dept FROM ga e WHERE dept = 'eng';

SELECT upper(dept) AS u FROM ga e WHERE u = 'ENG';

SELECT id AS x FROM ga e ORDER BY x + 1;

SELECT id AS x, sum(id) OVER (ORDER BY x) FROM ga e;

SELECT id AS x, x AS y FROM ga e;

SELECT id AS x FROM ga e GROUP BY x HAVING x > 1;

SELECT id AS x FROM ga e DISTRIBUTE BY x;

SELECT id x FROM ga e WHERE EXISTS (SELECT 1 FROM ga f WHERE f.id = x);

SELECT id FROM ga e USE INDEX (a);

SELECT id FROM ONLY ga e;

SELECT * FROM ga e ORDER BY ALL;

SELECT id FROM ga e QUALIFY row_number() OVER (ORDER BY id) = 1;

SELECT id FROM ga e WHERE id == 1;

SELECT id FROM ga e WHERE id ISNULL;

SELECT id FROM ga e WHERE id NOTNULL;

SELECT id::STRING FROM ga e;

SELECT tags[1:2] FROM ga e;

SELECT [1, 2];

SELECT {'a': 1};

SELECT 1 AS "a";

SELECT 'a' 'b';

SELECT E'a\nb';

SELECT id FROM ga e POSITIONAL JOIN ga f;

SELECT * FROM ga e ASOF JOIN ga f ON e.id >= f.id;

SELECT COLUMNS('i.*') FROM ga e;

SELECT * REPLACE (1 AS id) FROM ga e;

SELECT * RENAME (id AS i) FROM ga e;

SELECT * LIKE 'i%' FROM ga e;

SELECT * EXCLUDE (id) FROM ga e;

SELECT x FROM (VALUES (1)) t(x);

FROM ga e SELECT id;

FROM ga e;

SELECT id FROM ga e WHERE id IN (1, 2,);

SELECT id FROM ga e WHERE dept SIMILAR TO 'e.*';

SELECT id FROM ga e WHERE dept GLOB 'e*';

SELECT id FROM ga e WHERE dept ~ 'e';

SELECT id // 2 FROM ga e;

SELECT id ** 2 FROM ga e;

SELECT id ^@ 2 FROM ga e;

SELECT [x FOR x IN tags] FROM ga e;

SELECT count() FROM ga e;

SELECT * FROM range(3) t(i) WHERE i = 1;

SELECT unnest(tags) FROM ga e;

SELECT list_value(1, 2);

SELECT DATE '2020-01-01' + 1, INTERVAL 1 DAY, INTERVAL '1 day';

SELECT id FROM ga t1 LEFT SEMI JOIN ga t2 USING (id);

SELECT id FROM ga t1 SEMI JOIN ga t2 USING (id);

SELECT id FROM ga t1 ANTI JOIN ga t2 USING (id);

SELECT id FROM ga e CROSS JOIN ga t2 ON true;

SELECT id FROM ga t1 FULL JOIN ga t2 USING (id);

SELECT * FROM ga e WHERE row(id, dept) = (1, 'eng');

SELECT rowid FROM ga e;

SELECT filename FROM ga e;

SELECT id FROM ga e;

SELECT explode(tags) AS t, t FROM ga e;

SELECT explode(tags) AS t, upper(t), t || 'x' AS u FROM ga e;

SELECT posexplode(tags) AS (p, t), p + 1, t FROM ga e;

SELECT explode(m) AS (k, v), v * 2, k FROM ga e;

SELECT explode(tags) AS t, explode(array(1, 2)) AS n, t || n FROM ga e;

SELECT explode(tags) AS dept, dept FROM ga e;

SELECT explode_outer(tags) AS t, t FROM ga e;

SELECT inline(array(struct(1, 'a'), struct(2, 'b'))) AS (x, y), x + 1 FROM ga e;

SELECT explode(array(struct(1 AS a, 2 AS b))) AS s, s FROM ga e;

SELECT explode(array(struct(1 AS a, 2 AS b))) AS s, s.a FROM ga e;

SELECT explode(array(array(1, 2), array(3))) AS a, explode(a) AS b;

SELECT json_tuple('{"a":1}', 'a', 'b'), explode(array(1, 2)) AS x;

SELECT id, explode(tags) AS t, count(*) OVER () FROM ga e;

SELECT id, explode(tags) AS t, count(*) OVER (PARTITION BY id) AS c, explode(array(1, 2)) AS n FROM ga e;

SELECT e.id, explode(e.tags), row_number() OVER (ORDER BY e.id) FROM ga e WHERE e.id < 3;

SELECT *, explode(tags) AS t, sum(id) OVER () FROM ga e WHERE id = 1;

SELECT a.id, explode(b.tags), count(*) OVER () FROM ga a JOIN ga b ON a.id = b.id;

SELECT a.id, explode(b.tags), count(*) OVER () FROM ga a JOIN ga b USING (id);

SELECT explode(array(1, 2)), count(*) OVER ();

SELECT DISTINCT dept, explode(array(1, 2)), count(*) OVER () FROM ga e ORDER BY dept, 2;

SELECT dept, explode(collect_list(id)), explode(array(1, 2)) FROM ga e GROUP BY dept;

SELECT explode(array()), explode(array(1, 2)) FROM ga e;

SELECT explode_outer(array()), explode(array(1, 2)) FROM ga e;

SELECT id, explode(tags), explode(tags), explode(tags) FROM ga e WHERE id = 1;

SELECT id AS x FROM ga e WHERE x IS NULL;

SELECT upper(dept) AS dept FROM ga e WHERE dept = 'eng';

SELECT upper(dept) AS u FROM ga e WHERE lower(u) = 'eng';

SELECT id AS x FROM ga e WHERE exists(tags, x -> x = 'a');

SELECT id AS x FROM ga e WHERE e.id > 1;

SELECT y, (SELECT max(id) AS y FROM ga e WHERE id = y) FROM (SELECT 1 y);

SELECT y, (SELECT max(id) + 10 AS y FROM ga e WHERE e.id <= y) AS r FROM (SELECT 2 y);

SELECT y FROM (SELECT 2 y) t WHERE EXISTS (SELECT id * 5 AS y FROM ga e WHERE id = y);

SELECT y FROM (SELECT 2 y) t WHERE y IN (SELECT id AS y FROM ga e WHERE id = y);

SELECT id * 2 AS id FROM ga e WHERE id = 2;

SELECT s.id AS x FROM (SELECT id FROM ga e) s WHERE x = 1;

SELECT col + 1 AS col FROM (SELECT explode(array(1, 2))) WHERE col > 1;

SELECT col1 + 1 AS col1 FROM VALUES (1), (2) WHERE col1 > 1;

SELECT col1 + 1 AS x FROM VALUES (1), (2) WHERE x > 1;

SELECT id * 2 AS x FROM range(5) WHERE x > 2;

SELECT id * 2 AS id FROM range(5) WHERE id > 2;

SELECT f.a AS x FROM (SELECT struct(1 AS a) f) WHERE x = 1;

SELECT f.* FROM (SELECT struct(1 AS a) f) WHERE a = 1;

SELECT a + 1 AS a FROM (SELECT f.* FROM (SELECT struct(1 AS a) f)) WHERE a = 1;

WITH c AS (SELECT id, id + 1 AS n FROM ga e) SELECT n AS z FROM c WHERE z > 2;

WITH c AS (SELECT id, id + 1 AS n FROM ga e) SELECT n * 2 AS n FROM c WHERE n > 2;

WITH c(a, b) AS (SELECT * FROM (SELECT id, dept FROM ga e)) SELECT a FROM c;

WITH c(a) AS (SELECT * FROM (SELECT id, dept FROM ga e)) SELECT a FROM c;

WITH c(a) AS (SELECT id, dept FROM ga e UNION SELECT 1, 'x') SELECT a FROM c;

WITH RECURSIVE c AS (SELECT 1) SELECT * FROM c;

SELECT id AS x, sum(id) OVER (PARTITION BY x) FROM ga e;

SELECT id + 1 AS id, sum(id) OVER (ORDER BY id) FROM ga e;

SELECT id AS x, sum(x) FROM ga e GROUP BY id;

SELECT id AS x, x + 1 AS y, y + 1 AS z FROM ga e;

SELECT id AS x, id + 1 AS x, x FROM ga e;

SELECT id AS x, (SELECT max(id) FROM ga e WHERE id <= x) FROM ga e;

SELECT id AS x FROM ga e LEFT JOIN (SELECT 1 z) ON x = z;

SELECT id AS x FROM ga e, LATERAL (SELECT id + 1 AS z) WHERE z > 2;

SELECT e.rowid FROM ga e;

SELECT rowid FROM (SELECT 1 AS rowid);

SELECT id FROM ga e WHERE rowid = 0;

SELECT id FROM ga e LIMIT 1 OFFSET 1;

SELECT id FROM ga e OFFSET 1;

SELECT id FROM ga e OFFSET 1 ROW FETCH NEXT 1 ROW ONLY;

SELECT DISTINCT (id) FROM ga e;

FROM ga e WHERE id = 1;

FROM ga e SELECT id WHERE id = 1;

SELECT * FROM ga e WHERE id IN (FROM ga e SELECT id);

SELECT explode(array(array(1, 2), array(3))) AS a, explode(a) AS b, b + 1;

SELECT id, explode(array(tags, tags)) AS a, posexplode(a) AS (p, t), t FROM ga e;

SELECT *, explode(array(tags)) AS a, explode(a) AS b FROM ga e;

SELECT explode(array(struct(1 AS a, 2 AS b))) AS s, s.a + 1, s.b AS z FROM ga e;

SELECT explode(array(struct(1 AS a))) AS s, s.nope FROM ga e;

SELECT id, explode(tags) AS t, count(*) OVER (), upper(t) FROM ga e;

SELECT x.rowid FROM (SELECT struct(1 AS rowid) AS x);

SELECT max(id) AS m, sum(m) FROM ga e;

SELECT 1 AS x, 2 AS x, x;

SELECT explode(array(1,2)) AS x, x + x AS y, y + 1;

SELECT count(explode(tags)) FROM ga e;

SELECT dept, explode(array(1, 2)), sum(count(*)) OVER () FROM ga e GROUP BY dept;

SELECT or FROM VALUES (1), (2) AS t(or) ORDER BY or DESC;

SELECT and FROM VALUES (1), (2) AS t(and) ORDER BY 1, and DESC;

SELECT max(1) AS all, 2 AS b HAVING max(1) > 0 ORDER BY all;
