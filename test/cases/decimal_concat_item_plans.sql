-- @config spark.sql.ansi.enabled=true
-- What depends on the plan around it: an ANSI out-of-range item beside a one-row subquery, the form of an 18-digit
-- DECIMAL read from a map or a UNION ALL, and CombineConcats over a subquery with a rand() column nothing reads

-- @setup
CREATE TABLE rt (id INT, k INT, bi BIGINT, g STRING, s STRING, vc STRING, d DECIMAL(18,17), ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO rt VALUES (1, 1, 5, 'g1', '9.99999999999999999', 'x', 9.99999999999999999BD, array(1, 2)), (2, NULL, NULL, 'g2', '8.99999999999999999', NULL, 8.99999999999999999BD, array(3));

SELECT coalesce(array(2, bi)[5] + (SELECT 1), id) FROM rt;

SELECT coalesce((SELECT 1) + array(2, bi)[5], id), coalesce(array(2, bi)[5] + (SELECT 1) + 1, id) FROM rt;

SELECT coalesce(array(2, bi)[5] + (SELECT max(id) FROM rt), id) FROM rt;

SELECT coalesce(array(2, bi)[5] + (SELECT NULL), id) FROM rt;

SELECT coalesce(array(2, bi)[5] + (SELECT 1 + 1), id), coalesce(array(2, bi)[5] + (SELECT CAST('1' AS INT)), id) FROM rt;

SELECT coalesce(upper(array(vc)[2]) || (SELECT 'a'), g), coalesce(concat((SELECT 'a'), array(vc)[2]), g) FROM rt;

SELECT coalesce(array(2, bi)[5] + (SELECT id), id) FROM rt;

SELECT coalesce(array(2, bi)[5] + (SELECT 1 WHERE true), id) FROM rt;

SELECT nvl(array(2, bi)[5] + (SELECT 1), id), ifnull(array(2, bi)[5] + (SELECT 1), id) FROM rt;

SELECT nvl2(array(2, bi)[5] + (SELECT 1), 'a', 'b'), (array(2, bi)[5] + (SELECT 1)) IS NULL, isnotnull(array(2, bi)[5] + (SELECT 1)) FROM rt;

SELECT count(array(2, bi)[5] + (SELECT 1)), count(array(2, bi)[5] + (SELECT 1) + 1) FROM rt;

SELECT id, CAST(element_at(map(1, CAST(s AS DECIMAL(18,17))), 1) AS INT), CAST(map(1, CAST(s AS DECIMAL(18,17)))[1] AS INT), CAST(element_at(map(1, d), 1) AS INT) FROM rt;

SELECT CAST(element_at(array(CAST(s AS DECIMAL(18,17))), 1) AS INT), CAST(element_at(map(1, CAST(s AS DECIMAL(18,17)), 2, d), 2) AS INT), CAST(element_at(map(1, CAST(s AS DECIMAL(18,17)), 2, d), 1) AS INT) FROM rt;

SELECT CAST(x AS INT) FROM (SELECT d AS x FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)) FROM rt);

SELECT CAST(x AS INT), count(*) FROM (SELECT DISTINCT d AS x FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)) FROM rt) GROUP BY 1;

SELECT CAST(x AS INT), y FROM (SELECT d AS x, 1 AS y FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)), 2 FROM rt) WHERE y > 0;

SELECT CAST(x AS INT) FROM (SELECT d AS x FROM rt UNION SELECT CAST(s AS DECIMAL(18,17)) FROM rt);

SELECT CAST(x AS INT) FROM (SELECT x, 1 AS z FROM (SELECT d AS x FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)) FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)) FROM rt));

SELECT CAST(-x AS INT), CAST(x AS TINYINT), CAST(x AS BIGINT), x FROM (SELECT d AS x FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)) FROM rt);

SELECT y FROM (SELECT d AS x, 1 AS y FROM rt UNION ALL SELECT CAST(s AS DECIMAL(18,17)), 2 FROM rt) WHERE CAST(x AS INT) = 10;

SELECT a.id FROM (SELECT id, g, CAST(ai || array(1) AS STRING) x, rand() r FROM rt) a JOIN rt b ON a.id = b.id WHERE a.g || a.x LIKE '%][%';

SELECT a.id, a.r >= 0 FROM (SELECT id, g, CAST(ai || array(1) AS STRING) x, rand() r FROM rt) a JOIN rt b ON a.id = b.id WHERE a.g || a.x LIKE '%][%';

SELECT id FROM (SELECT id, g, CAST(ai || array(1) AS STRING) x, rand() r FROM rt) WHERE g || x LIKE '%][%';

SELECT count(*) FROM (SELECT id, g, CAST(ai || array(1) AS STRING) x, rand() r FROM rt) WHERE g || x LIKE '%][%';
