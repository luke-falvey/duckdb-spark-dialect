-- Conditions Spark's analyzer checks: an aggregate's FILTER in a window (the condition's own errors before
-- _LEGACY_ERROR_TEMP_1030) and a JOIN ... ON condition in a branch of a set operation.

-- @setup
CREATE TEMPORARY VIEW cc AS SELECT * FROM VALUES (1, 'a', true), (2, 'b', false) AS t(x, s, f);

SELECT count(*) FILTER (WHERE x) OVER () FROM cc;

SELECT count(*) FILTER (WHERE 1) OVER () FROM cc;

SELECT sum(x) FILTER (WHERE s) OVER (PARTITION BY s) FROM cc;

SELECT count(*) FILTER (WHERE x > 1) OVER () FROM cc;

SELECT count(*) FILTER (WHERE f) OVER () FROM cc;

SELECT count(*) FILTER (WHERE rand() > 0.5) OVER () FROM cc;

SELECT 1 FROM cc a JOIN cc b ON a.x UNION SELECT 2;

SELECT 1 UNION ALL SELECT 1 FROM cc a JOIN cc b ON 1;

SELECT a.x FROM cc a JOIN cc b ON a.s EXCEPT SELECT 3;

SELECT a.x FROM cc a JOIN cc b ON a.x = b.x UNION SELECT 3;

SELECT * FROM (SELECT 1 AS k FROM cc a LEFT JOIN cc b ON a.x INTERSECT SELECT 1);
