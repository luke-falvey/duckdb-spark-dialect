-- JOIN before the comma (with ANSI mode): in `FROM a, b JOIN c ON ...` the condition sees b and c only, or with the
-- setting off the comma joins first and the condition sees a too; outer joins (a FULL / RIGHT join after a comma
-- keeps one unmatched row in Spark's default), several comma items, joins on both sides of a comma; FROM lists
-- without a join and joins without a comma are the negative controls

SELECT * FROM VALUES (1) a(x), VALUES (2) b(y) JOIN VALUES (3) c(z) ON b.y < c.z;

SELECT * FROM VALUES (1), (2) a(x), VALUES (2) b(y) LEFT JOIN VALUES (2) c(z) ON a.x = c.z ORDER BY x;

SELECT * FROM VALUES (1), (2) a(x), VALUES (2) b(y) LEFT JOIN VALUES (2) c(z) ON b.y = c.z ORDER BY x;

SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(y) ON a.x = b.y, VALUES (3) c(z) JOIN VALUES (3) d(w) ON c.z = d.w;

SELECT * FROM VALUES (1) a(x) JOIN VALUES (1) b(y) ON a.x = b.y, VALUES (3) c(z) JOIN VALUES (3) d(w) ON a.x < d.w;

SELECT * FROM VALUES (1) a(x), VALUES (2) b(y), VALUES (3) c(z) JOIN VALUES (3) d(w) ON b.y < d.w;

SELECT * FROM (SELECT 1 AS x) a, (SELECT 2 AS y) b JOIN (SELECT 3 AS z) c ON a.x + b.y = c.z;

SELECT * FROM VALUES (1) a(x), VALUES (2) b(y) FULL JOIN VALUES (2), (3) c(z) ON b.y = c.z ORDER BY z;

SELECT * FROM VALUES (1), (2) a(x), VALUES (2) b(y) RIGHT JOIN VALUES (2), (3) c(z) ON b.y = c.z ORDER BY z, x;

SELECT count(*) FROM VALUES (1), (2) a(x), VALUES (2) b(y) JOIN VALUES (2), (3) c(z) ON b.y <= c.z WHERE a.x < c.z;

SELECT * FROM VALUES (1) a(x), VALUES (2) b(y), VALUES (3) c(z);

SELECT * FROM VALUES (1) a(x) JOIN VALUES (2) b(y) ON a.x < b.y JOIN VALUES (3) c(z) ON a.x < c.z;

-- @set spark.sql.ansi.enabled=false
SELECT * FROM VALUES (1) a(x), VALUES (2) b(y) JOIN VALUES (3) c(z) ON a.x < c.z;
