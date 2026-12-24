-- grouping_id(): BIGINT (false) or INT (true) under GROUPING SETS / CUBE / ROLLUP / WITH ROLLUP, with arguments, in
-- expressions (INT arithmetic wraps, or overflows under ANSI), HAVING / ORDER BY, the 32-column limit of the INT mask,
-- grouping() as a negative control, and a view

SELECT x, y, grouping_id() AS g, typeof(grouping_id()) FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY GROUPING SETS ((x, y), (x), ()) ORDER BY g, x;

SELECT x, y, grouping_id() AS g FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY g, x, y;

SELECT x, y, grouping_id() AS g FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY ROLLUP(x, y) ORDER BY g, x, y;

SELECT x, grouping_id() AS g, typeof(grouping_id()) FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY x WITH ROLLUP ORDER BY g, x;

SELECT grouping_id(x, y) AS g, typeof(grouping_id(x, y)) FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY g;

SELECT grouping(x), typeof(grouping(x)) FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY 1;

SELECT grouping_id() + 1 AS g, typeof(grouping_id() + 1) FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY g;

SELECT grouping_id() * 2147483647 AS g FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY g;

SELECT x, y FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) HAVING grouping_id() = 1 ORDER BY x;

SELECT x, y, sum(z) FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY grouping_id() DESC, x, y;

-- @set spark.sql.ansi.enabled=true
SELECT grouping_id() * 2147483647 AS g FROM VALUES (1, 'a', 10), (2, 'b', 20) AS t(x, y, z) GROUP BY CUBE(x, y) ORDER BY g;

SELECT grouping_id() AS g FROM VALUES (1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1) AS t(c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31) GROUP BY GROUPING SETS ((c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31), (c1), ()) ORDER BY g;

SELECT grouping_id() AS g FROM VALUES (1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1) AS t(c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32) GROUP BY GROUPING SETS ((c0, c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32), (c1), ()) ORDER BY g;

-- a view keeps the value of its creation
-- @setup
CREATE OR REPLACE TEMPORARY VIEW gid_v AS SELECT x, grouping_id() AS g FROM VALUES (1), (2) AS t(x) GROUP BY ROLLUP(x);

-- @set spark.sql.legacy.integerGroupingId=false
SELECT typeof(g), sum(g) FROM gid_v;

-- @set spark.sql.legacy.integerGroupingId=true
SELECT typeof(g), sum(g) FROM gid_v;
