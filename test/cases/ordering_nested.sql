-- ORDER BY: names / aliases / ordinals resolve like Spark; arrays and structs order a NULL element / field first.

-- @setup
CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES (1, 5), (2, 4), (3, 9) AS t(id, b);

-- @setup
CREATE TEMPORARY VIEW arrs AS SELECT * FROM VALUES (1, array(1, NULL)), (2, array(1, 0)), (3, array(0)), (4, CAST(NULL AS ARRAY<INT>)) AS arrs(i, a);

SELECT id x, -id id FROM t ORDER BY id;

SELECT id AS k, sum(b) AS b FROM t GROUP BY id ORDER BY b;

SELECT b AS id, id AS b FROM t ORDER BY id;

SELECT *, id FROM t ORDER BY 2;

SELECT b, id FROM t ORDER BY ALL;

SELECT i, a FROM arrs ORDER BY a;

SELECT i, a FROM arrs ORDER BY 2 DESC;

SELECT DISTINCT a FROM arrs ORDER BY a;

SELECT a FROM arrs UNION SELECT array(1) ORDER BY 1;

SELECT i, row_number() OVER (ORDER BY a) FROM arrs ORDER BY i;

SELECT i FROM arrs ORDER BY a LIMIT 2;

SELECT s FROM VALUES (named_struct('x', 1, 'y', CAST(NULL AS INT))), (named_struct('x', 1, 'y', 0)) AS v(s) ORDER BY s;

SELECT array(CAST(NULL AS INT)) < array(1), array(1) > array(CAST(NULL AS INT)), array(NULL) < array(1);

SELECT greatest(array(1), NULL, array(CAST(NULL AS INT))), least(array(1), array(CAST(NULL AS INT)));

SELECT greatest(array(1, NULL), array(1, 0)), least(array(1, NULL), array(1, 0));

SELECT a FROM VALUES (array(array(1, NULL))), (array(array(1, 0))), (array(CAST(NULL AS ARRAY<INT>))), (CAST(NULL AS ARRAY<ARRAY<INT>>)) AS t(a) ORDER BY a;

SELECT a FROM VALUES (array(1, NULL)), (array(1, 0)), (array(0)) AS t(a) ORDER BY a DESC;
