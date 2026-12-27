-- Checks around everyday statements: sequence's boundaries, LATERAL VIEW without a table name, the column lists of
-- INSERT, DROP of a missing relation, grouping() of a column that is not grouped, UNPIVOT aliases

-- @setup
CREATE TABLE es(k INT, t TIMESTAMP, s STRING, a ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO es VALUES (1,TIMESTAMP'2024-03-10 01:30:00','x,y',array(1,2));

SELECT sequence(1, 3, -1);

SELECT sequence(1, 3, 0);

SELECT sequence(5, 5, 0), sequence(5, 5, -1), sequence(5, 5), sequence(1, 3, 5), sequence(3, 1, -5), sequence(1, 10, 3);

SELECT sequence(k, k + 2, -k) FROM es;

SELECT sequence(k, k + 2, k) FROM es;

SELECT window_time(window) FROM es GROUP BY window(t, '1 day');

SELECT max(window_time(window)) FROM es GROUP BY window(t, '1 day');

SELECT col FROM es LATERAL VIEW explode(a);

SELECT v FROM es LATERAL VIEW explode(a) v ORDER BY 1;

SELECT x FROM es LATERAL VIEW explode(a) AS x ORDER BY 1;

SELECT col FROM es LATERAL VIEW explode(a) t ORDER BY 1;

SELECT t.col FROM es LATERAL VIEW explode(a) t ORDER BY 1;

SELECT count(*) FROM es LATERAL VIEW explode(a) WHERE k = 1;

SELECT count(*) FROM es LATERAL VIEW OUTER explode(a) t AS x, y;

SELECT x FROM es LATERAL VIEW explode(a) t x;

SELECT * FROM es LATERAL VIEW explode(nope) t AS x;

SELECT * FROM es LATERAL VIEW upper(s) t AS x;

SELECT x, y FROM es LATERAL VIEW explode(a) t AS x LATERAL VIEW explode(array(x, x * 10)) u AS y WHERE x > 1 ORDER BY y;

INSERT INTO es (k, K) VALUES (1, 2);

INSERT INTO es VALUES (1);

INSERT INTO es (k, s) VALUES (1);

INSERT INTO es (k, nope) VALUES (1, 2);

DROP TABLE nope_t;

DROP VIEW nope_t;

SELECT k, grouping(s) FROM es GROUP BY CUBE(k);

SELECT k, grouping_id(k, s) FROM es GROUP BY CUBE(k);

SELECT * FROM (SELECT k, k AS b2 FROM es) UNPIVOT (v FOR n IN (k AS 'A', b2));

SELECT * FROM (SELECT k, k AS b2 FROM es) UNPIVOT (v FOR n IN (k AS A, b2));

SELECT k AS a FROM es UNION SELECT k FROM es ORDER BY es.k;

SELECT k AS a FROM es UNION SELECT k FROM es ORDER BY a;

SELECT k FROM es UNION SELECT 2 ORDER BY es.k;

SELECT k FROM es UNION SELECT 2 ORDER BY sum(k);

SELECT lag(k) FROM es;

SELECT k FROM es WHERE rank() = 1;

SELECT sequence(1, 3, 0) IS NULL, sequence(1, 3, -1) IS NOT NULL, sequence(DATE'2024-01-01', DATE'2024-01-03', INTERVAL -1 DAY) IS NULL;

SELECT sequence(k, 3) IS NULL FROM es;
