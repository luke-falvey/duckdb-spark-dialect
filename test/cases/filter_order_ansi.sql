-- Under ANSI a condition that can raise runs where and when Spark runs it: FilterExec tests its conjuncts in order and
-- stops at the first that is not true, so `length(s) = 1 AND CAST(s AS INT) IN (1, 2)` never casts the other rows;
-- PushDownPredicates carries a conjunct below projections, aggregates, windows, set operations and joins, after the
-- filters already there; EliminateOuterJoin and ConstantPropagation run first. Live 3.5.10 goldens.
-- @config spark.sql.ansi.enabled=true

-- @setup
CREATE TABLE tn(id INT, k INT, ai ARRAY<INT>, s STRING) USING parquet;

-- @setup
INSERT INTO tn VALUES (NULL, 3, array(1), 'a'), (6, 4, array(1, 2, 3, 4, 5), '1'), (5, 0, array(2), 'b');

-- @setup
CREATE TABLE tm(id INT, j INT) USING parquet;

-- @setup
INSERT INTO tm VALUES (6, 1), (5, 2), (NULL, 3);

SELECT k FROM tn WHERE id + 1 = 7 AND 10 / k > 1;

SELECT k FROM tn WHERE abs(id) = 6 AND (CAST(s AS INT) > 0 OR k = 3);

SELECT k FROM tn WHERE id * 2 > 11 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM tn WHERE id * 2 > 11 AND CAST(s AS INT) IS NOT NULL;

SELECT k FROM tn WHERE id * 2 > 11 AND NOT (CAST(s AS INT) = 3);

SELECT k FROM tn WHERE id * 2 > 11 AND CAST(s AS INT) BETWEEN 0 AND 4;

SELECT k FROM tn WHERE id * 2 > 11 AND id % 2 = 0 AND CAST(s AS INT) = 1;

SELECT k FROM tn WHERE k + 1 > 1 AND id * 2 > 11 AND 1 = CAST(s AS INT);

SELECT k FROM tn WHERE length(s) = 1 AND id * 2 > 11 AND CAST(s AS INT) < 3;

SELECT k FROM tn WHERE upper(s) = '1' AND CAST(s AS INT) < 3;

SELECT k FROM tn WHERE upper(s) = '1' AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE upper(s) = '1' AND CAST(s AS BOOLEAN);

SELECT k FROM tn WHERE k = id - 2 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE k < id - 1 AND id - 1 = 5 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT tn.k, j FROM tn JOIN tm ON tn.id = tm.id AND tn.k + 1 = 5 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT tn.k, j FROM tn JOIN tm ON tn.id = tm.id WHERE tn.k + 1 = 5 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT tn.k, j FROM tn JOIN tm ON tn.id = tm.id WHERE tn.k + j = 5 AND (CAST(s AS INT) < 3 OR j = 0);

SELECT tn.k, j FROM tn LEFT JOIN tm ON tn.id = tm.id WHERE tn.k + 1 = 5 AND (CAST(s AS INT) < 3 OR j = 0);

SELECT k, count(*) FROM tn GROUP BY k, s HAVING k + 1 = 5 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM (SELECT k + 1 AS q, k, s FROM tn) WHERE q = 5 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE (CAST(s AS INT) < 3 OR k = 0) AND abs(id) = 6;

SELECT k FROM tn WHERE abs(id) = 6 AND (SELECT max(j) FROM tm) > 0 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE s = '1' AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE s <=> '1' AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE id <> 5 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE s > '0' AND s < '5' AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE s LIKE '1%' AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE s RLIKE '^[0-9]+$' AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE length(s) > 1 AND (CAST(s AS INT) < 3 OR k = 0);

SELECT k FROM tn WHERE size(ai) >= 5 AND (ai[4] = 5 OR k = 0);

SELECT k FROM tn WHERE size(ai) >= 5 AND ai[4] IN (5, 6);

SELECT k FROM tn WHERE k + 0 != 0 AND 12 / k NOT IN (2);

SELECT k FROM tn WHERE k + 0 != 0 AND (12 / k = 3 OR s = 'a');

-- @setup
CREATE VIEW vn AS SELECT * FROM tn WHERE k + 0 = 4;

-- @setup
CREATE VIEW vs AS SELECT * FROM tn WHERE s = '1';

SELECT k FROM (SELECT * FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT * FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) = 1;

SELECT k FROM vn WHERE CAST(s AS INT) IN (1, 2);

SELECT k FROM vs WHERE CAST(s AS INT) IN (1, 2);

SELECT k, CAST(s AS INT) FROM vn;

WITH c AS (SELECT * FROM tn WHERE k + 0 = 4) SELECT k FROM c WHERE CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT *, row_number() OVER (ORDER BY k DESC) rn FROM tn) WHERE rn = 1 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT *, row_number() OVER (ORDER BY k DESC) rn FROM tn) WHERE rn = 1 AND CAST(s AS INT) = 1;

SELECT k FROM (SELECT s, max(k) k, count(*) c FROM tn GROUP BY s) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT max(k) FROM tn GROUP BY s HAVING max(k) = 4 AND CAST(s AS INT) IN (1, 2);

SELECT max(k) FROM tn GROUP BY s HAVING max(k) = 4 AND CAST(s AS INT) + count(*) IN (1, 2);

SELECT tn.k, j FROM tm LEFT JOIN tn ON tn.id = tm.id WHERE tn.k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT tn.k, j FROM tm LEFT JOIN tn ON tn.id = tm.id WHERE coalesce(tn.k, 0) = 4 AND coalesce(CAST(s AS INT), 1) IN (1, 2);

SELECT tn.k, j FROM tn LEFT JOIN tm ON tn.id = tm.id WHERE j = 1 AND CAST(s AS INT) + j IN (1, 2);

SELECT k FROM VALUES (1, 'a'), (4, '1') t(k, s) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT DISTINCT k, s FROM tn) WHERE k + 1 = 5 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT k, s FROM tn UNION ALL SELECT k, s FROM tn) WHERE k + 1 = 5 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT k, s FROM tn UNION SELECT k, s FROM tn) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT k, s FROM tn ORDER BY k LIMIT 10) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT k FROM tn WHERE k + 1 = 5 AND EXISTS (SELECT 1 FROM tm WHERE tm.id = tn.id) AND CAST(s AS INT) IN (1, 2);

SELECT j FROM tm WHERE EXISTS (SELECT 1 FROM tn WHERE tm.id = tn.id AND k + 1 = 5 AND CAST(s AS INT) IN (1, 2));

SELECT count(*) FILTER (WHERE k + 1 = 5 AND CAST(s AS INT) IN (1, 2)) FROM tn;

SELECT sum(CASE WHEN k + 1 = 5 AND CAST(s AS INT) IN (1, 2) THEN 1 END) FROM tn;

SELECT k + 1 = 5 AND CAST(s AS INT) IN (1, 2) FROM tn;

SELECT tn.k, j FROM tn JOIN tm ON tn.id = tm.id AND tn.k + tm.j = 5 AND CAST(tn.s AS INT) + tm.j IN (1, 2);

SELECT tn.k, j FROM tn LEFT JOIN tm ON tn.id = tm.id AND tn.k + tm.j = 5 AND CAST(tn.s AS INT) + tm.j IN (1, 2);

SELECT tn.k, j FROM tn LEFT JOIN tm ON tn.id = tm.id AND tn.k = 4 AND CAST(tn.s AS INT) IN (1, 2);

SELECT tn.k, j FROM tm LEFT JOIN tn ON tn.id = tm.id AND tn.k + 0 = 4 AND CAST(tn.s AS INT) IN (1, 2);

SELECT tn.k, j FROM tm LEFT JOIN tn ON tn.k + 0 = 4 AND CAST(tn.s AS INT) IN (1, 2);

SELECT tn.k, j FROM tn JOIN tm ON tn.k + tm.j > 4 AND CAST(tn.s AS INT) + tm.j IN (1, 2);

SELECT tn.k, j FROM tn JOIN tm ON tn.k > tm.j + 2 AND CAST(tn.s AS INT) + tm.j IN (1, 2);

-- @setup
CREATE TABLE tm6(id INT, j INT) USING parquet;

-- @setup
INSERT INTO tm6 VALUES (6, 1), (7, 2), (NULL, 3);

SELECT * FROM (SELECT CAST(s AS INT) x, j FROM tn JOIN tm6 ON tn.id = tm6.id) WHERE x = 1;

SELECT * FROM (SELECT CAST(s AS INT) x, j FROM tn JOIN tm6 ON tn.id = tm6.id) WHERE x + j IN (1, 2);

SELECT * FROM (SELECT CAST(s AS INT) x, j FROM tn LEFT JOIN tm6 ON tn.id = tm6.id WHERE tn.k = 4) WHERE x IN (1, 2);

SELECT * FROM (SELECT CAST(s AS INT) x, j FROM tn LEFT JOIN tm6 ON tn.id = tm6.id) WHERE x IN (1, 2);

SELECT * FROM (SELECT coalesce(CAST(s AS INT), 1) x, j FROM tm6 LEFT JOIN tn ON tn.id = tm6.id) WHERE x IN (1, 2);

SELECT * FROM (SELECT CAST(s AS INT) x, max(k) k FROM tn GROUP BY s) WHERE x IN (1, 2);

SELECT * FROM (SELECT CAST(s AS INT) x, max(k) k FROM tn GROUP BY s HAVING max(k) = 4) WHERE x IN (1, 2);

SELECT * FROM (SELECT CAST(s AS INT) x, max(k) k FROM tn GROUP BY s) WHERE k = 4;

SELECT * FROM (SELECT s, k, row_number() OVER (PARTITION BY s ORDER BY k) rn FROM tn) WHERE CAST(s AS INT) IN (1, 2) AND rn = 1;

SELECT * FROM (SELECT s, k, row_number() OVER (PARTITION BY k ORDER BY s) rn FROM tn) WHERE k = 4 AND CAST(s AS INT) IN (1, 2) AND rn = 1;

SELECT * FROM (SELECT s, k, row_number() OVER (ORDER BY k) rn FROM tn) WHERE rn = 3 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn WHERE k = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn ORDER BY k DESC LIMIT 1) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn ORDER BY k DESC LIMIT 2) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn UNION ALL SELECT 'z', 1) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT DISTINCT s, k FROM tn) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn INTERSECT SELECT '1', 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn EXCEPT SELECT 'a', 3) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, explode(ai) e FROM tn) WHERE e = 5 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, explode(ai) e FROM tn) WHERE CAST(s AS INT) IN (1, 2);

SELECT s, e FROM tn LATERAL VIEW explode(ai) t AS e WHERE e = 5 AND CAST(s AS INT) IN (1);

SELECT k FROM tn LEFT SEMI JOIN tm6 ON tn.id = tm6.id WHERE CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT tn.* FROM tn LEFT SEMI JOIN tm6 ON tn.id = tm6.id) WHERE CAST(s AS INT) IN (1, 2);

SELECT k FROM (SELECT tn.* FROM tn LEFT ANTI JOIN tm6 ON tn.id = tm6.id WHERE k > 100) WHERE CAST(s AS INT) IN (1, 2);

SELECT k, (SELECT max(j) FROM tm6 WHERE tm6.id = tn.id) m FROM tn WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT k, s, (SELECT max(j) FROM tm6 WHERE tm6.id = tn.id) m FROM tn) WHERE m = 1 AND CAST(s AS INT) IN (1, 2);

WITH c AS (SELECT s, k FROM tn WHERE k = 4) SELECT a.k FROM c a JOIN c b ON a.k = b.k WHERE CAST(a.s AS INT) IN (1, 2);

SELECT tn.k FROM tn JOIN tm6 USING (id) WHERE CAST(s AS INT) IN (1, 2);

SELECT tn.k FROM tn FULL JOIN tm6 USING (id) WHERE CAST(s AS INT) IN (1, 2);

SELECT tn.k FROM tn RIGHT JOIN tm6 USING (id) WHERE CAST(s AS INT) IN (1, 2);

SELECT tn.k FROM tn RIGHT JOIN tm6 USING (id) WHERE coalesce(CAST(s AS INT), 1) IN (1, 2);

SELECT tn.k FROM tn, tm6 WHERE tn.id = tm6.id AND CAST(s AS INT) IN (1, 2);

SELECT tn.k FROM tn, tm6 WHERE tn.id = tm6.id AND CAST(s AS INT) < tm6.j + 5;

SELECT tn.k FROM tn, tm6 WHERE tn.id = tm6.id AND CAST(s AS INT) + tm6.j IN (2, 3);

SELECT s FROM tn WHERE k + 0 = 4 GROUP BY s HAVING CAST(s AS INT) IN (1, 2);

SELECT s FROM (SELECT DISTINCT s, k FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT s FROM (SELECT s, k FROM tn WHERE k + 0 = 4 UNION ALL SELECT s, k FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT s FROM (SELECT s, k FROM tn WHERE k + 0 = 4 UNION SELECT s, k FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT s FROM (SELECT s, k FROM tn WHERE k + 0 = 4 INTERSECT SELECT s, k FROM tn) WHERE CAST(s AS INT) IN (1, 2);

SELECT s FROM (SELECT s, k FROM tn WHERE k + 0 = 4 EXCEPT SELECT s, k + 1 FROM tn) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn WHERE CAST(s AS INT) IN (1, 2)) WHERE k + 0 = 4;

SELECT * FROM (SELECT s, k FROM tn WHERE CAST(s AS INT) IN (1, 2)) WHERE length(s) > 5;

SELECT * FROM (SELECT tn.*, j FROM tn JOIN tm6 ON tn.id = tm6.id WHERE k + j = 5) WHERE CAST(s AS INT) + j IN (2, 3);

SELECT * FROM (SELECT tn.*, j FROM tn JOIN tm6 ON tn.id = tm6.id AND k + j = 5) WHERE CAST(s AS INT) + j IN (2, 3);

SELECT * FROM (SELECT tn.*, j FROM tn JOIN tm6 ON k + j = 5 AND k > 3) WHERE CAST(s AS INT) + j IN (2, 3);

SELECT * FROM (SELECT tn.*, j FROM tn JOIN tm6 ON k + j = 5 OR k = 100) WHERE CAST(s AS INT) + j IN (2, 3);

SELECT * FROM (SELECT * FROM tn WHERE k + 0 = 4) a LEFT JOIN tm6 ON a.id = tm6.id WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM tm6 LEFT JOIN (SELECT * FROM tn WHERE k + 0 = 4) a ON a.id = tm6.id WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM tm6 LEFT JOIN (SELECT * FROM tn WHERE k + 0 = 4) a ON a.id = tm6.id WHERE coalesce(CAST(s AS INT), 1) IN (1, 2);

SELECT * FROM tm6 FULL JOIN tn ON tn.id = tm6.id WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM tm6 FULL JOIN tn ON tn.id = tm6.id WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM tm6 FULL JOIN tn ON tn.id = tm6.id WHERE j = 1 AND k + 0 = 4 AND CAST(s AS INT) + j IN (1, 2);

SELECT * FROM tn WHERE k = 0 AND 10 / k > 1;

SELECT * FROM tn WHERE k = 4 AND 10 / k > 1 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM tn WHERE k = 4 AND 10 / (k - 4) > 1;

SELECT * FROM tn WHERE k = 40 AND 10 / (k - 40) > 1;

SELECT * FROM tn JOIN tm6 ON tn.id = tm6.id WHERE k = 4 AND CAST(s AS INT) + k = j + 4;

SELECT * FROM tm6 JOIN tn ON tn.id = tm6.id WHERE j = 1 AND CAST(s AS INT) + j IN (2, 3);

SELECT * FROM (SELECT k, count(*) c FROM tn GROUP BY k) WHERE 12 / k IN (3, 4);

SELECT * FROM (SELECT k, count(*) c FROM tn GROUP BY k WITH ROLLUP) WHERE 12 / k IN (3, 4);

SELECT * FROM (SELECT k, count(*) c FROM tn WHERE k <> 0 GROUP BY k) WHERE 12 / k IN (3, 4);

SELECT * FROM (SELECT k, count(*) c FROM tn WHERE k + 0 <> 0 GROUP BY k) WHERE 12 / k IN (3, 4);

SELECT * FROM (SELECT 12 / k x FROM tn WHERE k + 0 <> 0) WHERE x IN (3, 4);

SELECT * FROM (SELECT 12 / k x FROM tn WHERE k + 0 <> 0) WHERE x > 3;

SELECT * FROM (SELECT 12 / k x FROM tn WHERE k + 0 <> 0) WHERE x = 3;

WITH c AS (SELECT 12 / k x FROM tn WHERE k + 0 <> 0) SELECT * FROM c WHERE x IN (3, 4);

WITH c AS (SELECT 12 / k x FROM tn WHERE k + 0 <> 0) SELECT a.x FROM c a JOIN c b ON a.x = b.x WHERE a.x IN (3, 4);

SELECT * FROM (SELECT s, k, sum(k) OVER (PARTITION BY s) z FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn WHERE k + 0 = 4 LIMIT 5) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, explode(ai) e FROM tn WHERE k + 0 = 4) WHERE CAST(s AS INT) IN (1, 2) AND e > 3;

SELECT * FROM (SELECT * FROM VALUES (1, 'a'), (4, '1') t(k, s) WHERE k = 4) WHERE CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT * FROM VALUES (CAST(NULL AS INT), 'a'), (4, '1') t(k, s)) WHERE k = 4 AND CAST(s AS INT) IN (1, 2);

SELECT * FROM (SELECT s, k FROM tn WHERE k + 0 = 4) a JOIN (SELECT s, k FROM tn WHERE k + 0 = 4) b ON a.k = b.k WHERE CAST(a.s AS INT) = CAST(b.s AS INT);

SELECT count(*) FROM tn a WHERE k + 0 = 4 AND CAST(s AS INT) = (SELECT max(j) FROM tm6 WHERE tm6.id = a.id);

SELECT * FROM (SELECT s, k, element_at(ai, 5) e FROM tn WHERE size(ai) = 5) WHERE e > 1 ORDER BY e;
