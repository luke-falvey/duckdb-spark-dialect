-- ORDER BY and SORT BY have no correlated subquery in Spark, read through a select alias or not.

SELECT id FROM VALUES (1), (2) t(id) ORDER BY (SELECT max(id) FROM VALUES (1) u(id));

SELECT id FROM VALUES (1), (2) t(id) ORDER BY (SELECT max(x) FROM VALUES (1) u(x) WHERE x = t.id);

SELECT id FROM VALUES (1), (2) t(id) ORDER BY (SELECT max(x) FROM VALUES (1) u(x) WHERE x = id);

SELECT id a FROM VALUES (1), (2) t(id) ORDER BY (SELECT max(x) FROM VALUES (1) u(x) WHERE x = a);

SELECT id, (SELECT max(x) FROM VALUES (1) u(x) WHERE x = t.id) m FROM VALUES (1), (2) t(id) ORDER BY m;

SELECT a FROM VALUES (1, 2), (2, 3) AS t(a, b) ORDER BY (SELECT a);

SELECT a x FROM VALUES (1, 2), (2, 3) AS t(a, b) ORDER BY (SELECT x);

SELECT a x FROM VALUES (1, 2), (2, 3) AS t(a, b) ORDER BY EXISTS (SELECT 1 FROM VALUES (1) u(z) WHERE z = x), 1;

SELECT a x, count(*) FROM VALUES (1, 2), (2, 3) AS t(a, b) GROUP BY a ORDER BY (SELECT max(z) FROM VALUES (1) u(z) WHERE z = x);

SELECT a x FROM VALUES (1, 2), (2, 3) AS t(a, b) ORDER BY (SELECT max(z) + x FROM VALUES (1) u(z));

SELECT a x FROM VALUES (1, 2), (2, 3) AS t(a, b) ORDER BY (SELECT max(x) FROM VALUES (1) u(x));

SELECT a x FROM VALUES (1, 2), (2, 3) AS t(a, b) SORT BY (SELECT max(z) FROM VALUES (1) u(z) WHERE z = x);

