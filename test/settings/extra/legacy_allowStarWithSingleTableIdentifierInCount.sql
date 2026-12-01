-- count(t.*): an analysis error unless the legacy setting is on, then the star expands to t's columns, count(x, y)
-- counts the rows where none of them is NULL; with DISTINCT, per group, over a subquery, as a window function, with
-- another table in FROM; count(t.*, 1) expands with the setting off too; count(*) is the negative control

SELECT count(t.*) FROM VALUES (1, NULL), (2, 3), (NULL, NULL) t(x, y);

SELECT count(DISTINCT t.*) FROM VALUES (1, NULL), (2, 3), (2, 3), (4, 5) t(x, y);

SELECT x, count(t.*) FROM VALUES (1, NULL), (2, 3), (2, 4) t(x, y) GROUP BY x ORDER BY x;

SELECT count(s.*) FROM (SELECT 1 AS a, NULL AS b UNION ALL SELECT 2, 3) s;

SELECT count(u.*), count(t.*) FROM VALUES (1, NULL), (2, 3) t(x, y), VALUES (4) u(z);

SELECT x, count(t.*) OVER () FROM VALUES (1, NULL), (2, 3) t(x, y) ORDER BY x;

SELECT count(t.*) FROM VALUES (1) t(x) WHERE false;

SELECT count(t.*, 1), count(t.*, y) FROM VALUES (1, NULL), (2, 3) t(x, y);

SELECT count(*), count(x) FROM VALUES (1, NULL), (NULL, NULL) t(x, y);
