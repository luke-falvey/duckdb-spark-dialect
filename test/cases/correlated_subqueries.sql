-- Correlated subqueries: the count bug below the topmost aggregate, where a scalar subquery may stand, names
-- (left out: EXISTS / IN of a grouped query, which Spark 3.5.10 fails to plan)

-- @setup
CREATE TABLE sq1(id INT, a INT, s STRING, x DECIMAL(10,2), m MAP<STRING,INT>, st STRUCT<a:INT,q:INT>) USING parquet;

-- @setup
INSERT INTO sq1 VALUES (1,1,'a',1.10,map('k',1),named_struct('a',7,'q',8)),(2,1,'b',2.20,map('k',2),named_struct('a',1,'q',1)),(3,2,'a',NULL,NULL,NULL);

SELECT a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) FROM sq1 z GROUP BY a ORDER BY a;

SELECT a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) + 1 FROM sq1 z GROUP BY a ORDER BY a;

SELECT a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a), count(*) FROM sq1 z GROUP BY a ORDER BY a;

SELECT a, sum((SELECT max(id) FROM sq1 y WHERE y.a = z.a)) FROM sq1 z GROUP BY a ORDER BY a;

SELECT a FROM sq1 z GROUP BY a HAVING (SELECT max(id) FROM sq1 y WHERE y.a = z.a) > 1 ORDER BY a;

SELECT (SELECT max(id) FROM sq1 y WHERE y.a = z.a) q, count(*) FROM sq1 z GROUP BY (SELECT max(id) FROM sq1 y WHERE y.a = z.a) ORDER BY q;

SELECT (SELECT max(id) FROM sq1 y WHERE y.a = z.a) q, count(*) FROM sq1 z GROUP BY 1 ORDER BY q;

SELECT count(*) FROM sq1 z GROUP BY (SELECT max(id) FROM sq1 y WHERE y.a = z.a);

SELECT max(id), (SELECT max(id) FROM sq1 y WHERE y.a = max(z.a)) FROM sq1 z;

SELECT a, (SELECT max(id) FROM sq1 y) FROM sq1 z GROUP BY a ORDER BY a;

SELECT a FROM sq1 z GROUP BY a ORDER BY (SELECT max(id) FROM sq1 y WHERE y.a = z.a);

SELECT DISTINCT a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) FROM sq1 z ORDER BY a;

SELECT id FROM sq1 x WHERE 7 = (SELECT min(x.a) FROM sq1 y);

SELECT id FROM sq1 st WHERE 1 = (SELECT min(st.a) FROM sq1 y WHERE y.id = 1) ORDER BY id;

SELECT id FROM sq1 st WHERE 1 = (SELECT min(st.nope) FROM sq1 y WHERE y.id = 1) ORDER BY id;

SELECT id FROM sq1 m WHERE 1 = (SELECT min(m.k) FROM sq1 y WHERE y.id = 1) ORDER BY id;

SELECT x.a FROM sq1 x ORDER BY id;

SELECT st.a FROM sq1 st ORDER BY id;

SELECT x.id FROM sq1 x JOIN sq1 y USING (m) ORDER BY 1;

SELECT x.id FROM sq1 x JOIN sq1 y ON x.m = y.m ORDER BY 1;

SELECT x.id FROM sq1 x JOIN sq1 y ON x.m <=> y.m ORDER BY 1;

SELECT x.id FROM sq1 x NATURAL JOIN (SELECT m FROM sq1) y ORDER BY 1;

SELECT x.id FROM sq1 x NATURAL JOIN (SELECT 'q' AS id) y;

SELECT x.id FROM sq1 x NATURAL JOIN (SELECT array(1) AS id) y;

SELECT x.id FROM sq1 x JOIN (SELECT array(1) AS id) y USING (id);

SELECT x.id FROM sq1 x JOIN (SELECT DATE'2024-01-01' AS id) y USING (id);

SELECT x.id FROM sq1 x LEFT SEMI JOIN sq1 y USING (m) ORDER BY 1;

SELECT id, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) q FROM sq1 z ORDER BY q, id;

SELECT id, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) q FROM sq1 z ORDER BY q + 1, id;

SELECT id FROM sq1 z ORDER BY (SELECT max(id) FROM sq1 y), id;

SELECT id FROM sq1 z ORDER BY EXISTS (SELECT 1 FROM sq1 y WHERE y.a = z.id), id;

SELECT id FROM sq1 z ORDER BY id LIMIT (SELECT 2);

SELECT a, max(id), (SELECT max(id) FROM sq1 y WHERE y.a = q.a) FROM (SELECT * FROM sq1) q GROUP BY a ORDER BY a;

SELECT a, c, (SELECT max(id) FROM sq1 y WHERE y.a = q.a) FROM (SELECT a, count(*) c FROM sq1 GROUP BY a) q ORDER BY a;

SELECT a FROM sq1 z GROUP BY a HAVING max(id) > (SELECT min(id) FROM sq1 y WHERE y.a = z.a) ORDER BY a;

SELECT a FROM sq1 z GROUP BY a HAVING max(id) >= (SELECT min(id) FROM sq1 y WHERE y.id = max(z.id)) ORDER BY a;

SELECT a FROM sq1 z GROUP BY a HAVING EXISTS (SELECT 1 FROM sq1 y WHERE y.id = max(z.id)) ORDER BY a;

SELECT DISTINCT (SELECT max(id) FROM sq1 y WHERE y.a = z.a) q FROM sq1 z ORDER BY q;

SELECT sum(id) OVER (ORDER BY (SELECT max(id) FROM sq1 y WHERE y.a = z.a)) FROM sq1 z;

SELECT sum((SELECT max(id) FROM sq1 y WHERE y.a = z.a)) OVER () FROM sq1 z;

SELECT a, first((SELECT max(id) FROM sq1 y WHERE y.a = z.a)) FROM sq1 z GROUP BY a ORDER BY a;

SELECT a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) FROM sq1 z GROUP BY a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) ORDER BY a;

SELECT a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) + 1 FROM sq1 z GROUP BY a, 2 ORDER BY a;

SELECT a, count(*) FROM sq1 z GROUP BY a, (SELECT max(id) FROM sq1 y WHERE y.a = z.a) ORDER BY a;

SELECT a, count(*) FROM sq1 z GROUP BY a, (SELECT max(id) FROM sq1 y) ORDER BY a;

SELECT * FROM sq1 z JOIN sq1 y ON z.id = (SELECT max(id) FROM sq1 q WHERE q.a = z.a) ORDER BY 1;

SELECT max((SELECT max(id) FROM sq1 y WHERE y.a = z.a)) FILTER (WHERE (SELECT max(id) FROM sq1 y WHERE y.a = z.a) > 2) FROM sq1 z;

SELECT id FROM sq1 x WHERE s = (SELECT min(s) FROM sq1 y WHERE y.a <=> x.a) ORDER BY id;

SELECT id FROM sq1 x WHERE s = (SELECT min(s) FROM sq1 y WHERE y.a = x.id) ORDER BY id;

SELECT id FROM sq1 st WHERE s = (SELECT min(s) FROM sq1 y WHERE y.a = st.id) ORDER BY id;

SELECT id FROM sq1 st WHERE s = (SELECT min(s) FROM sq1 y WHERE y.a = st.a) ORDER BY id;

SELECT id FROM sq1 m WHERE s = (SELECT min(s) FROM sq1 y WHERE y.a = m.id) ORDER BY id;

SELECT id FROM sq1 x WHERE EXISTS (SELECT 1 FROM sq1 y WHERE y.a = x.id) ORDER BY id;

SELECT id FROM sq1 x WHERE EXISTS (SELECT 1 FROM sq1 x2 WHERE x2.a = x.id) ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT c FROM (SELECT count(*) c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT sum(c) FROM (SELECT count(*) c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT max(c) + 1 FROM (SELECT count(*) + 1 c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT coalesce(max(c), 9) FROM (SELECT count(*) c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT count(c) FROM (SELECT count(*) c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT count(*) FROM (SELECT max(id) c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT count(*) FROM (SELECT id c FROM sq1 z WHERE z.a = sq1.id) y) FROM sq1 ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sq1 z WHERE z.a = sq1.id GROUP BY z.s) y) FROM sq1 ORDER BY id;

-- @setup
CREATE TABLE sqo(id INT, k INT) USING parquet;

-- @setup
INSERT INTO sqo VALUES (1,1),(2,2),(3,NULL);

-- @setup
CREATE TABLE sqi(k INT, v INT) USING parquet;

-- @setup
INSERT INTO sqi VALUES (1,10),(1,20);

SELECT id, (SELECT c FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT c + d FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y, (SELECT count(*) d FROM sqi WHERE sqi.k = sqo.k) z) FROM sqo ORDER BY id;

SELECT id, (SELECT c + d FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y, (SELECT count(*) d FROM sqi) z) FROM sqo ORDER BY id;

SELECT id, (SELECT c FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y WHERE c < 5) FROM sqo ORDER BY id;

SELECT id, (SELECT c FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y LIMIT 1) FROM sqo ORDER BY id;

SELECT id, (SELECT DISTINCT c FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT first(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) OVER () FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k UNION ALL SELECT -5) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k UNION ALL SELECT count(*) FROM sqi WHERE sqi.v = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi) y WHERE y.c = sqo.k) FROM sqo ORDER BY id;

SELECT id, (SELECT count(*) FROM (SELECT count(*) c FROM sqi) y WHERE y.c = sqo.k) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k HAVING count(*) >= 0) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(m) FROM (SELECT max(v) m FROM sqi WHERE sqi.k = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT count(*) FROM (SELECT max(v) m FROM sqi WHERE sqi.k = sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM (SELECT max(v) z FROM sqi WHERE sqi.k = sqo.k) x) y) FROM sqo ORDER BY id;

SELECT id FROM sqo WHERE EXISTS (SELECT count(*) FROM sqi WHERE sqi.k = sqo.k) ORDER BY id;

SELECT id FROM sqo WHERE EXISTS (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) ORDER BY id;

SELECT id FROM sqo WHERE EXISTS (SELECT * FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y WHERE c = 0) ORDER BY id;

SELECT id FROM sqo WHERE NOT EXISTS (SELECT * FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y WHERE c = 0) ORDER BY id;

SELECT id FROM sqo WHERE 0 IN (SELECT count(*) FROM sqi WHERE sqi.k = sqo.k) ORDER BY id;

SELECT id FROM sqo WHERE 0 NOT IN (SELECT count(*) FROM sqi WHERE sqi.k = sqo.k) ORDER BY id;

SELECT id FROM sqo WHERE 0 IN (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) ORDER BY id;

SELECT id FROM sqo WHERE 0 = (SELECT count(*) FROM sqi WHERE sqi.k = sqo.k) ORDER BY id;

SELECT id FROM sqo WHERE 0 = (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) ORDER BY id;

SELECT id, c FROM sqo, LATERAL (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) ORDER BY id;

SELECT id, c FROM sqo, LATERAL (SELECT max(c) c FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) ORDER BY id;

SELECT id, c FROM sqo LEFT JOIN LATERAL (SELECT max(c) c FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y) ORDER BY id;

SELECT id, c FROM sqo, LATERAL (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k GROUP BY sqi.k) ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k > sqo.k) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y WHERE c > -1) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y GROUP BY 1=1) FROM sqo ORDER BY id;

SELECT id, (SELECT count(*) FROM sqi JOIN (SELECT count(*) c FROM sqi WHERE sqi.k = sqo.k) y ON sqi.k = y.c + 1) FROM sqo ORDER BY id;

SELECT id, (SELECT max(c) FROM (SELECT count(*) c FROM (SELECT * FROM sqi WHERE sqi.k = sqo.k) q) y) FROM sqo ORDER BY id;

SELECT id, (SELECT max(sqo.k + c) FROM (SELECT count(*) c FROM sqi) y) FROM sqo ORDER BY id;

SELECT id, k q, (SELECT max(v) FROM sqi WHERE sqi.k = sqo.k) w FROM sqo ORDER BY w + 1 DESC, q;

SELECT id, (SELECT max(v) FROM sqi) w FROM sqo ORDER BY w + id DESC;

SELECT id, (SELECT max(v) FROM sqi) w FROM sqo ORDER BY w + k DESC, id;

SELECT DISTINCT (SELECT max(v) FROM sqi WHERE sqi.k = sqo.k) w FROM sqo ORDER BY -w LIMIT 2;

SELECT id, id IN (SELECT k FROM sqi) w FROM sqo ORDER BY NOT w, id;

SELECT k, count(*) c, (SELECT max(v) FROM sqi) w FROM sqo GROUP BY k ORDER BY w + c, k;

SELECT id, (SELECT max(v) FROM sqi) w FROM sqo ORDER BY coalesce(w, 0), id DESC;

SELECT id, (SELECT max(v) FROM sqi) w, w + 1 FROM sqo ORDER BY id;

SELECT id, (SELECT max(v) FROM sqi) w FROM sqo WHERE id > 1 HAVING w > 1 ORDER BY id;

SELECT id, (SELECT max(v) FROM sqi) w, sum(id) OVER (ORDER BY id) + w FROM sqo ORDER BY id;

SELECT id FROM sqo ORDER BY EXISTS (SELECT 1 FROM sqi), id;

SELECT id FROM sqo ORDER BY id IN (SELECT k FROM sqi), id;

SELECT id, EXISTS (SELECT 1 FROM sqi WHERE sqi.k = sqo.k) e FROM sqo ORDER BY e, id;

SELECT id, (SELECT max(v) FROM sqi) w, w + 1 FROM sqo ORDER BY id;

SELECT id, (SELECT max(v) FROM sqi) w, w FROM sqo ORDER BY id;

SELECT id, (SELECT max(v) FROM sqi) k, k + 1 FROM sqo ORDER BY id;

SELECT id, (SELECT max(v) FROM sqi) w, w + 1 z, z * 2 FROM sqo ORDER BY z, id;

SELECT id, id IN (SELECT k FROM sqi) w, NOT w, if(w, 1, 2) FROM sqo ORDER BY w, id;

SELECT id, (SELECT max(v) FROM sqi) w, (SELECT min(v) FROM sqi) w FROM sqo ORDER BY w + 1;

SELECT id, (SELECT max(v) FROM sqi) w, transform(array(1), w -> w + 1) FROM sqo ORDER BY id;

SELECT id, (SELECT max(v) FROM sqi) k FROM sqo ORDER BY k + 1, id;

SELECT id, EXISTS (SELECT 1 FROM sqi WHERE sqi.k = sqo.k) e FROM sqo ORDER BY NOT e, id;

SELECT k, (SELECT max(v) FROM sqi) w, count(*) + w FROM sqo GROUP BY k ORDER BY k;

SELECT DISTINCT (SELECT max(v) FROM sqi) w FROM sqo ORDER BY w + 1;

-- @setup
CREATE TABLE sqe(id INT, dept INT, sal DOUBLE, mgr INT, nm STRING, hired DATE) USING parquet;

-- @setup
INSERT INTO sqe VALUES (1,10,100,NULL,'a',DATE'2020-01-01'),(2,10,200,1,'b',DATE'2021-01-01'),(3,20,150,1,'c',NULL),(4,20,150,3,'d',DATE'2022-05-05'),(5,NULL,50,3,NULL,DATE'2020-01-01');

-- @setup
CREATE TABLE sqd(id INT, nm STRING, st STRUCT<x:INT,y:STRING>) USING parquet;

-- @setup
INSERT INTO sqd VALUES (10,'eng',named_struct('x',1,'y','p')),(20,'ops',NULL),(30,'hr',named_struct('x',3,'y','q'));

SELECT d.nm, (SELECT count(*) FROM sqe e WHERE e.dept = d.id AND sal > 100) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT avg(sal) FROM sqe e WHERE e.dept = d.id HAVING count(*) > 1) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT count(*) + sum(sal) FROM sqe e WHERE e.dept = d.id) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT if(count(*) = 0, 'none', 'some') FROM sqe e WHERE e.dept = d.id) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT count(DISTINCT mgr) FROM sqe e WHERE e.dept = d.id) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT collect_list(nm) FROM sqe e WHERE e.dept = d.id) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT count_if(sal > 100) FROM sqe e WHERE e.dept = d.id) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT approx_count_distinct(sal) FROM sqe e WHERE e.dept = d.id) c FROM sqd d ORDER BY 1;

SELECT d.nm, (SELECT max(c) FROM (SELECT mgr, count(*) c FROM sqe e WHERE e.dept = d.id GROUP BY mgr)) c FROM sqd d ORDER BY 1;

SELECT d.nm FROM sqd d WHERE d.id NOT IN (SELECT dept FROM sqe e) ORDER BY 1;

SELECT d.nm FROM sqd d WHERE d.id NOT IN (SELECT dept FROM sqe e WHERE dept IS NOT NULL) ORDER BY 1;

SELECT d.nm FROM sqd d WHERE NOT EXISTS (SELECT 1 FROM sqe e WHERE e.dept = d.id) ORDER BY 1;

SELECT d.nm FROM sqd d WHERE (d.id, d.nm) IN (SELECT dept, 'eng' FROM sqe e) ORDER BY 1;

SELECT d.nm FROM sqd d WHERE d.id IN (SELECT dept FROM sqe e WHERE e.nm > d.nm) ORDER BY 1;

SELECT d.nm FROM sqd d WHERE d.id IN (SELECT dept FROM sqe e GROUP BY dept HAVING count(*) > 1) ORDER BY 1;

SELECT d.nm FROM sqd d WHERE EXISTS (SELECT dept, count(*) FROM sqe e WHERE e.dept = d.id GROUP BY dept HAVING count(*) > 5) ORDER BY 1;

SELECT id FROM sqe a WHERE sal > (SELECT avg(sal) FROM sqe b WHERE b.dept = a.dept) ORDER BY 1;

SELECT id FROM sqe a WHERE sal >= ALL (SELECT sal FROM sqe e) ORDER BY 1;

SELECT id FROM sqe a WHERE (SELECT count(*) FROM sqe b WHERE b.mgr = a.id) = 0 ORDER BY 1;

SELECT id FROM sqe a WHERE (SELECT count(*) FROM sqe b WHERE b.mgr = a.id) IS NULL ORDER BY 1;

SELECT id FROM sqe a WHERE (SELECT sum(sal) FROM sqe b WHERE b.mgr = a.id) IS NULL ORDER BY 1;

SELECT id FROM sqe a WHERE coalesce((SELECT sum(sal) FROM sqe b WHERE b.mgr = a.id), -1) < 0 ORDER BY 1;

SELECT id, CASE WHEN EXISTS (SELECT 1 FROM sqe b WHERE b.mgr = a.id) THEN 'm' ELSE 'w' END c FROM sqe a ORDER BY 1;

SELECT id, id IN (SELECT mgr FROM sqe e) c FROM sqe a ORDER BY 1;

SELECT id, id NOT IN (SELECT mgr FROM sqe e) c FROM sqe a ORDER BY 1;

SELECT id, dept IN (SELECT id FROM sqd d) c, dept IN (SELECT id FROM sqd d WHERE false) c2 FROM sqe a ORDER BY 1;

SELECT id FROM sqe e WHERE dept = 10 OR id IN (SELECT mgr FROM sqe e) ORDER BY 1;

SELECT id FROM sqe a WHERE dept = 10 OR EXISTS (SELECT 1 FROM sqe b WHERE b.mgr = a.id) ORDER BY 1;

SELECT dept, max(sal) FROM sqe e GROUP BY dept HAVING max(sal) > (SELECT avg(sal) FROM sqe e) ORDER BY 1;

SELECT dept, max(sal) FROM sqe e GROUP BY dept HAVING dept IN (SELECT id FROM sqd d WHERE nm = 'eng') ORDER BY 1;

SELECT dept, max(sal), max(sal) IN (SELECT sal FROM sqe e) z FROM sqe e GROUP BY dept ORDER BY 1;

SELECT d.st.x, d.st.y FROM sqd d WHERE d.st.x IN (SELECT id FROM sqe e) ORDER BY 1;

SELECT d.nm, l.* FROM sqd d, LATERAL (SELECT id, sal FROM sqe e WHERE e.dept = d.id ORDER BY sal DESC, id LIMIT 1) l ORDER BY 1;

SELECT d.nm, l.* FROM sqd d LEFT JOIN LATERAL (SELECT max(sal) m, count(*) c FROM sqe e WHERE e.dept = d.id) l ON l.c > 0 ORDER BY 1;

SELECT d.nm, l.* FROM sqd d JOIN LATERAL (SELECT sal FROM sqe e WHERE e.dept = d.id) l ON l.sal > 100 ORDER BY 1, 2;

SELECT d.nm, a, b FROM sqd d, LATERAL (SELECT id + 1 a), LATERAL (SELECT a * 2 b) ORDER BY 1;

SELECT d.nm, x FROM sqd d, LATERAL (SELECT explode(sequence(1, d.id / 10)) x) ORDER BY 1, 2;

SELECT d.nm, x FROM sqd d, LATERAL explode(sequence(1, CAST(d.id / 10 AS INT))) t(x) ORDER BY 1, 2;

SELECT (SELECT nm FROM sqd d WHERE id = 99) x;

SELECT (SELECT nm FROM sqd d) x;

SELECT (SELECT nm, id FROM sqd d WHERE id = 10) x;

SELECT (SELECT struct(nm, id) FROM sqd d WHERE id = 10) x;

SELECT (SELECT max(d.id) FROM sqd d) + (SELECT min(e.id) FROM sqe e) x;

SELECT array((SELECT max(id) FROM sqd d), (SELECT min(id) FROM sqe e)) x;

WITH t AS (SELECT dept, sum(sal) s FROM sqe e GROUP BY dept) SELECT * FROM t WHERE s = (SELECT max(s) FROM t);

WITH t AS (SELECT dept, sum(sal) s FROM sqe e GROUP BY dept) SELECT d.nm, (SELECT max(s) FROM t WHERE t.dept = d.id) FROM sqd d ORDER BY 1;

SELECT id, (WITH q AS (SELECT count(*) c FROM sqe b WHERE b.mgr = 1) SELECT c FROM q) z FROM sqe e ORDER BY 1;

SELECT id FROM sqe e WHERE (dept, sal) = (SELECT 10, 100D);

SELECT id FROM sqe e WHERE hired = (SELECT min(hired) FROM sqe e) ORDER BY 1;

SELECT id FROM sqe e WHERE hired = (SELECT '2020-01-01') ORDER BY 1;

SELECT id FROM sqe e WHERE sal BETWEEN (SELECT min(sal) FROM sqe e) AND (SELECT avg(sal) FROM sqe e) ORDER BY 1;

SELECT e.id, d.nm FROM sqe e LEFT JOIN sqd d ON e.dept = d.id AND d.id IN (SELECT dept FROM sqe e WHERE sal > 180) ORDER BY 1;

SELECT e.id, d.nm FROM sqe e FULL JOIN sqd d ON e.dept = d.id ORDER BY 1, 2;

SELECT e.id FROM sqe e LEFT ANTI JOIN sqd d ON e.dept = d.id ORDER BY 1;

SELECT e.id FROM sqe e LEFT SEMI JOIN sqd d ON e.dept = d.id AND d.nm = 'eng' ORDER BY 1;

SELECT nm FROM sqe e INTERSECT SELECT nm FROM sqd d;

SELECT dept FROM sqe e EXCEPT SELECT id FROM sqd d;

SELECT dept FROM sqe e EXCEPT ALL SELECT id FROM sqd d ORDER BY 1;

SELECT dept FROM sqe e INTERSECT ALL SELECT id FROM sqd d ORDER BY 1;

SELECT dept FROM sqe e MINUS SELECT 10 ORDER BY 1;
