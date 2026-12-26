-- @config spark.sql.ansi.enabled=true
-- Comparisons and arithmetic with a scalar subquery: planned without invoke() where each operand is used once

CREATE TABLE sj USING parquet AS SELECT * FROM VALUES (1, 10L, 1.5BD, 'a', DATE'2020-01-01'), (2, 20L, 2.5BD, 'b', DATE'2020-01-02'), (3, NULL, NULL, NULL, NULL), (4, 40L, 4.5BD, '4', DATE'2020-01-04') t(i, b, d, s, dt);

SELECT i FROM sj WHERE i = (SELECT max(i) FROM sj) ORDER BY i;

SELECT i FROM sj WHERE b = (SELECT min(i) * 10 FROM sj) ORDER BY i;

SELECT i FROM sj WHERE d > 1.2 * (SELECT avg(d) FROM sj) ORDER BY i;

SELECT i FROM sj WHERE s = (SELECT max(i) FROM sj) ORDER BY i;

SELECT i FROM sj WHERE dt >= (SELECT '2020-01-02') ORDER BY i;

SELECT i FROM sj WHERE i <=> (SELECT max(b) FROM sj WHERE i > 100) ORDER BY i;

SELECT i FROM sj WHERE b <=> (SELECT CAST(NULL AS INT)) ORDER BY i;

SELECT i, b + (SELECT max(i) FROM sj), (SELECT max(d) FROM sj) - d, -(SELECT max(i) FROM sj) FROM sj ORDER BY i;

SELECT i, i / (SELECT 0), i % (SELECT 0), i / (SELECT max(i) FROM sj) FROM sj ORDER BY i;

SELECT x.i FROM sj x WHERE x.d > (SELECT avg(y.d) FROM sj y WHERE y.i <= x.i) ORDER BY x.i;

SELECT x.i, (SELECT sum(y.b) FROM sj y WHERE y.i < x.i) + x.b FROM sj x ORDER BY x.i;

SELECT count(*) FROM sj x JOIN sj y ON x.i = y.i AND x.i <> (SELECT max(i) FROM sj);

SELECT (SELECT max(i) FROM sj) = (SELECT max(i) FROM sj), (SELECT 1) + (SELECT 2), upper((SELECT max(s) FROM sj));

SELECT i FROM sj WHERE i = (SELECT i FROM sj) ORDER BY i;

SELECT CAST((SELECT max(s) FROM sj) AS INT), CAST((SELECT '12') AS INT) + 1, substr((SELECT 'spark'), 2);

SELECT i FROM sj GROUP BY i HAVING sum(b) = (SELECT max(b) FROM sj) ORDER BY i;

SELECT i, CASE WHEN i > 2 THEN i = (SELECT max(i) FROM sj) END FROM sj ORDER BY i;
