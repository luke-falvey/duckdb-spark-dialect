-- count(slice(<constant array>, 2, -1)): Slice is not nullable over non-nullable children, so Count counts every row
-- without evaluating it (NullPropagation's count(1)); the constant array's length is folded into the dialect's error
-- message, which is still read as not nullable. Grouped, WITH ROLLUP, CUBE, GROUPING SETS, FILTER and OVER () (CI seed
-- 9175). A nullable array is evaluated and raises. Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE csc (id INT, g STRING, k INT, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO csc SELECT * FROM VALUES (1, 'x', 1, array(1, 2)), (2, 'y', NULL, NULL), (3, 'x', 2, array(3)), (4, NULL, 1, array()) AS v(id, g, k, ai);

SELECT count(slice(array(0, 2), 2, -1)) FROM csc;

SELECT g, count(slice(array(0, 2), 2, -1)) FROM csc GROUP BY g ORDER BY g, 2;

SELECT g, k, count(slice(array(0, 2), 2, -1)) FROM csc GROUP BY g, k WITH ROLLUP ORDER BY g, k, 3;

SELECT g, k, count(slice(array(0, 2), 2, -1)) FROM csc GROUP BY CUBE(g, k) ORDER BY g, k, 3;

SELECT g, count(slice(array(0, 2), 2, -1)) FROM csc GROUP BY GROUPING SETS ((g), ()) ORDER BY g, 2;

SELECT g, k, count(slice(array(0, 2), 2, -1)) FILTER (WHERE id > 2) FROM csc GROUP BY g, k WITH ROLLUP ORDER BY g, k, 3;

SELECT g, k, count(slice(array(shiftleft(3L, 3), 2), 2, -1)) AS a0, count(*) AS gid FROM csc GROUP BY g, k WITH ROLLUP ORDER BY g, k, 3;

SELECT id, count(slice(array(0, 2), 2, -1)) OVER () FROM csc ORDER BY id;

SELECT count(slice(array(0, 2), 0, 1)) FROM csc;

SELECT count(slice(array(0, k), 2, -1)) FROM csc;

SELECT count(slice(ai, 2, -1)) FROM csc;
