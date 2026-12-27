-- Correlated scalar subqueries over CTEs, derived tables and HAVING: which Spark accepts, and the value an outer row
-- without a match gets (the aggregate over no rows).

-- @setup
CREATE OR REPLACE TEMP VIEW sc_o AS SELECT * FROM VALUES (0, 1), (1, 2), (3, 0) t(c1, c2);

-- @setup
CREATE OR REPLACE TEMP VIEW sc_i AS SELECT * FROM VALUES (0, 2), (0, 3), (1, 0) t(c1, c2);

WITH v AS (SELECT * FROM sc_i) SELECT * FROM sc_o WHERE c1 > (SELECT COUNT(*) FROM v WHERE c1 = sc_o.c1 AND c1 > (SELECT SUM(c2) FROM sc_i WHERE c1 = v.c1));

WITH v AS (SELECT * FROM sc_i) SELECT * FROM sc_o WHERE c1 > (SELECT COUNT(*) FROM v WHERE c1 = sc_o.c1);

SELECT * FROM sc_o WHERE c1 > (WITH t AS (SELECT * FROM sc_i) SELECT COUNT(*) FROM t WHERE c1 = sc_o.c1);

SELECT * FROM sc_o WHERE c1 > (WITH t AS (SELECT * FROM sc_i) SELECT COUNT(*) FROM sc_i v WHERE c1 = sc_o.c1 AND c1 > (SELECT SUM(c2) FROM t WHERE c1 = v.c1));

SELECT * FROM sc_o WHERE c1 > (WITH t AS (SELECT * FROM sc_i) SELECT COUNT(*) FROM sc_i v WHERE c1 = sc_o.c1 AND c1 > (SELECT SUM(c2) FROM t WHERE t.c1 = v.c1));

SELECT c1, (WITH t AS (SELECT * FROM sc_i) SELECT COUNT(*) FROM sc_i v WHERE c1 = sc_o.c1 AND c1 > (SELECT SUM(c2) FROM t WHERE t.c1 = v.c1)) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT COUNT(*) FROM v WHERE c1 = sc_o.c1 AND c1 IN (SELECT c2 FROM v)) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT COUNT(*) + 1 FROM v WHERE c1 = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i), w AS (SELECT * FROM v) SELECT COUNT(*) FROM v, w WHERE v.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT c2 FROM v WHERE c1 = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM VALUES (1, 2), (2, 3) q(c1, c2)) SELECT c2 FROM v WHERE c1 = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT c1 + max(c2) FROM v WHERE c1 = sc_o.c1 GROUP BY c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT c1, count(*) n FROM sc_i GROUP BY c1) SELECT sum(n) FROM v WHERE c1 = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT count(*) n FROM sc_i) SELECT sum(n) + sc_o.c1 FROM v) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT count(*) FROM v a JOIN v b ON a.c1 = b.c1 WHERE a.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT count(*) FROM v WHERE c1 = sc_o.c1 HAVING count(*) = 0) FROM sc_o;

SELECT c1, (WITH v AS (SELECT * FROM sc_i) SELECT coalesce(sum(c2), -1) FROM v WHERE c1 = sc_o.c1) FROM sc_o;

SELECT * FROM sc_o WHERE EXISTS (WITH v AS (SELECT * FROM sc_i) SELECT count(*) FROM v WHERE c1 = sc_o.c1);

SELECT * FROM sc_o WHERE c2 IN (WITH v AS (SELECT * FROM sc_i) SELECT count(*) FROM v WHERE v.c1 = sc_o.c1);

SELECT * FROM sc_o WHERE c1 NOT IN (WITH v AS (SELECT * FROM sc_i) SELECT c1 FROM v WHERE v.c2 > sc_o.c2);

SELECT * FROM sc_o, LATERAL (WITH v AS (SELECT * FROM sc_i) SELECT count(*) n FROM v WHERE v.c1 = sc_o.c1);

SELECT c1, (SELECT count(*) FROM (WITH v AS (SELECT * FROM sc_i) SELECT * FROM v WHERE c1 = sc_o.c1)) AS n FROM sc_o;

SELECT c1, (SELECT n FROM (WITH v AS (SELECT * FROM sc_i) SELECT count(*) n FROM v WHERE c1 = sc_o.c1)) FROM sc_o;

SELECT c1, (SELECT max(n) FROM (WITH v AS (SELECT * FROM sc_i) SELECT count(*) n FROM v WHERE c1 = sc_o.c1)) FROM sc_o;

SELECT c1, (WITH v AS (SELECT count(*) n FROM sc_i) SELECT n FROM v WHERE n = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT count(*) n FROM sc_i) SELECT n + sc_o.c1 FROM v) FROM sc_o;

WITH v AS (SELECT count(*) n FROM sc_i) SELECT c1, (SELECT n FROM v WHERE n = sc_o.c1) FROM sc_o;

WITH v AS (SELECT count(*) n FROM sc_i) SELECT c1, (SELECT n FROM v WHERE n = sc_o.c1), (SELECT max(n) FROM v) FROM sc_o;

WITH v AS (SELECT * FROM sc_i) SELECT c1, (SELECT c2 FROM v WHERE c1 = sc_o.c1) FROM sc_o;

WITH v AS (SELECT 5 n) SELECT c1, (SELECT n FROM v WHERE n = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT count(*) n FROM sc_i) WHERE n = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT 5 n) WHERE n = sc_o.c1) FROM sc_o;

SELECT c1, (WITH v AS (SELECT 5 n) SELECT n FROM v) FROM sc_o;

SELECT c1, (SELECT c2 FROM (SELECT * FROM sc_i LIMIT 1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT DISTINCT c1 FROM sc_i WHERE sc_i.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT a.c2 FROM sc_i a JOIN sc_i b ON a.c1 = b.c2 WHERE a.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n + 1 FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT s FROM (SELECT c1, sum(c2) s FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT coalesce(s, -1) FROM (SELECT c1, sum(c2) s FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT 7 FROM (SELECT c1, sum(c2) s FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT q.c1 FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n + sc_o.c1 FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1 AND n > 1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1 AND n < 2) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1 HAVING count(*) > 1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1 HAVING count(*) < 5) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT count(*) + 5 FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i GROUP BY sc_i.c1 HAVING sc_i.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT sum(c2) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT count(*) n, max(c1) m FROM sc_i) WHERE m = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT count(*) n FROM sc_i) WHERE n > sc_o.c1 AND n = 3) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT count(*) n FROM sc_i) WHERE n > sc_o.c1 AND n = 0) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT count(*) n FROM sc_i WHERE sc_i.c1 = sc_o.c1) WHERE n > sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT count(*) n FROM sc_i WHERE sc_i.c1 = sc_o.c1) WHERE n > 0) FROM sc_o;

SELECT c1, (SELECT sum(n) FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT n FROM (SELECT c1, c2, count(*) n FROM sc_i GROUP BY c1, c2) q WHERE q.c1 = sc_o.c1) FROM sc_o;

SELECT * FROM sc_o WHERE 0 = (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1);

SELECT * FROM sc_o WHERE (SELECT n FROM (SELECT c1, count(*) n FROM sc_i GROUP BY c1) q WHERE q.c1 = sc_o.c1) IS NULL;

SELECT * FROM sc_o WHERE coalesce((SELECT count(*) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1), 9) = 0;

SELECT c1, (SELECT count(c2) IS NULL FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT collect_list(c2) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT size(collect_list(c2)) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY 1 = 1) FROM sc_o;

SELECT c1, (SELECT DISTINCT count(*) FROM sc_i WHERE sc_i.c1 = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1 LIMIT 1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1 ORDER BY 1) FROM sc_o;

SELECT c1, (SELECT count_if(c2 > 0) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT approx_count_distinct(c2) FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT CASE WHEN count(*) > 0 THEN 'y' ELSE 'n' END FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT c2 FROM sc_i WHERE sc_i.c1 = sc_o.c1 LIMIT 1) FROM sc_o;

SELECT c1, (SELECT 1 FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FROM sc_i WHERE sc_i.c1 > sc_o.c1 GROUP BY sc_i.c1) FROM sc_o;

SELECT c1, (SELECT count(*) c FROM sc_i WHERE sc_i.c1 = sc_o.c1 GROUP BY sc_i.c1 UNION ALL SELECT 1 WHERE false) FROM sc_o;

SELECT c1, (SELECT collect_list(c2) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(*) + max(c2) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT coalesce(max(c2), 42) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(DISTINCT c1) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(c1, c2) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count_if(c1 = 0) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT avg(c2) FROM sc_i HAVING count(*) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(*) FILTER (WHERE c2 > 0) FROM sc_i HAVING max(c2) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT named_struct('n', count(*), 'm', max(c2)) FROM sc_i HAVING max(c2) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count(*) = 0 FROM sc_i HAVING max(c2) = sc_o.c1) FROM sc_o;

SELECT * FROM sc_o WHERE (SELECT count(*) FROM sc_i HAVING max(c2) = sc_o.c1) = 0;

SELECT * FROM sc_o WHERE (SELECT count(*) FROM sc_i HAVING max(c2) > sc_o.c1 AND min(c2) = 0) > 0;

SELECT sum((SELECT count(*) FROM sc_i HAVING max(c2) = sc_o.c1)) FROM sc_o;

SELECT c1, (SELECT approx_count_distinct(c2) FROM sc_i HAVING max(c2) = sc_o.c1), (SELECT regr_count(c1, c2) FROM sc_i HAVING max(c2) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT x + 1 FROM (SELECT n * 2 x, n FROM (SELECT count(*) n FROM sc_i)) WHERE n = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT count_min_sketch(c2, 0.5d, 0.5d, 1) IS NULL FROM sc_i HAVING max(c2) = sc_o.c1) FROM sc_o;

SELECT c1, (SELECT first(c2) FROM sc_i HAVING max(c2) = sc_o.c1), (SELECT array_size(collect_set(c2)) FROM sc_i HAVING max(c2) = sc_o.c1) FROM sc_o;

SELECT * FROM sc_o WHERE c1 IN (SELECT count(*) FROM sc_i HAVING max(c2) = sc_o.c1);

SELECT * FROM sc_o WHERE EXISTS (SELECT count(*) FROM sc_i HAVING max(c2) = sc_o.c1);

SELECT c1, n FROM sc_o, LATERAL (SELECT count(*) n FROM sc_i HAVING max(c2) = sc_o.c1);
