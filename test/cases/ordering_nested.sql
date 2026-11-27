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

-- max / min of arrays and structs: a NULL element / field is the smallest
SELECT max(a), min(a) FROM VALUES (array(1, NULL)), (array(1, 2)), (CAST(NULL AS ARRAY<INT>)) AS t(a);

SELECT max(DISTINCT a), min(a) FILTER (WHERE size(a) > 0) FROM VALUES (array(1, NULL)), (array(1, 2)), (array(1, 2)) AS t(a);

SELECT g, max(s), min(s) FROM VALUES (1, named_struct('x', 1, 'y', CAST(NULL AS INT))), (1, named_struct('x', 1, 'y', 0)), (2, CAST(NULL AS STRUCT<x: INT, y: INT>)) AS t(g, s) GROUP BY g ORDER BY g;

SELECT i, max(a) OVER (), min(a) OVER (ORDER BY i) FROM VALUES (1, array(1, NULL)), (2, array(1, 2)) AS t(i, a) ORDER BY i;

SELECT array_max(array(array(1, NULL), array(1, 2))), array_min(array(array(1, NULL), array(1, 2))), array_max(array(1, NULL, 3)), array_min(array(1, NULL, 3)), array_max(array(CAST(NULL AS INT))), array_min(CAST(NULL AS ARRAY<ARRAY<INT>>));

SELECT max(x), min(x) FROM VALUES (1), (CAST(NULL AS INT)), (3) AS t(x);

-- ORDER BY ALL: NULLs first for ASC, last for DESC
SELECT x FROM VALUES (1), (CAST(NULL AS INT)), (2) AS t(x) ORDER BY ALL;

SELECT x FROM VALUES (1), (CAST(NULL AS INT)), (2) AS t(x) ORDER BY ALL DESC;

SELECT x, y FROM VALUES (1, 2), (1, CAST(NULL AS INT)), (CAST(NULL AS INT), 1) AS t(x, y) ORDER BY ALL;

SELECT x FROM VALUES (1), (CAST(NULL AS INT)), (2) AS t(x) ORDER BY ALL ASC NULLS LAST;

-- try_sum / try_avg as window functions
SELECT x, try_sum(x) OVER (ORDER BY x), try_avg(x) OVER () FROM VALUES (1), (2) AS t(x) ORDER BY x;

SELECT try_sum(x) OVER (), try_avg(x) OVER () FROM VALUES (9223372036854775807L), (1L) AS t(x);

SELECT i, try_sum(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM VALUES (1, 1.5D), (2, 2.5D), (3, CAST(NULL AS DOUBLE)) AS t(i, x) ORDER BY i;

SELECT try_sum(x) OVER () = INTERVAL '3' DAY, try_avg(x) OVER () = INTERVAL '1 12:00:00' DAY TO SECOND FROM VALUES (INTERVAL '1' DAY), (INTERVAL '2' DAY) AS t(x);

SELECT try_sum(x) OVER (), try_avg(x) OVER () FROM VALUES (CAST(NULL AS INT)) AS t(x);

-- narrow scalar elements (flat sort keys): booleans, dates, small decimals, structs of them
SELECT a FROM VALUES (array(true, NULL)), (array(true, false)), (array(false)), (array(NULL, true)) AS t(a) ORDER BY a;

SELECT a FROM VALUES (array(DATE '2024-01-02', NULL)), (array(DATE '2024-01-02', DATE '2023-05-06')), (array(NULL, DATE '2020-01-01')) AS t(a) ORDER BY a DESC;

SELECT a FROM VALUES (array(CAST(1.5 AS DECIMAL(5, 1)), NULL)), (array(CAST(1.5 AS DECIMAL(5, 1)), CAST(-2.5 AS DECIMAL(5, 1)))), (array(CAST(NULL AS DECIMAL(5, 1)), CAST(9.9 AS DECIMAL(5, 1)))) AS t(a) ORDER BY a;

SELECT s, rank() OVER (ORDER BY s) FROM VALUES (named_struct('x', CAST(1 AS TINYINT), 'y', CAST(NULL AS SMALLINT))), (named_struct('x', CAST(1 AS TINYINT), 'y', CAST(-3 AS SMALLINT))), (named_struct('x', CAST(NULL AS TINYINT), 'y', CAST(7 AS SMALLINT))) AS t(s) ORDER BY 2;

SELECT max(a), min(a) FROM VALUES (array(CAST(2147483647 AS INT), NULL)), (array(CAST(-2147483648 AS INT), 0)), (array(NULL, CAST(-2147483648 AS INT))) AS t(a);

-- max_by / min_by with an array / struct ordering key: a NULL element / field orders first
SELECT max_by(i, a), min_by(i, a) FROM VALUES (1, array(1, NULL)), (2, array(1, 0)) AS t(i, a);

SELECT max_by(i, s), min_by(i, s) FROM VALUES (1, named_struct('x', 1, 'y', CAST(NULL AS INT))), (2, named_struct('x', 1, 'y', 0)) AS t(i, s);

SELECT max_by(x, a), min_by(x, a) FROM VALUES (CAST(NULL AS INT), array(1, 0)), (7, array(1, NULL)) AS t(x, a);

SELECT i, max_by(i, a) OVER (ORDER BY i), min_by(i, a) OVER () FROM VALUES (1, array(1, NULL)), (2, array(1, 0)) AS t(i, a) ORDER BY i;

-- try_sum: an overflow of the running sum is kept (NULL), whatever follows; decimals add exactly and are checked at the end.
-- (REPARTITION(1): Spark adds the partitions of a VALUES list separately, which would change where the sum overflows)
SELECT try_sum(x) FROM (SELECT /*+ REPARTITION(1) */ * FROM VALUES (9223372036854775807L), (1L), (-5L) AS t(x));

SELECT try_sum(x), try_avg(x) FROM (SELECT /*+ REPARTITION(1) */ * FROM VALUES (1L), (-5L), (9223372036854775807L) AS t(x));

SELECT i, try_sum(x) OVER (ORDER BY i), try_avg(x) OVER (ORDER BY i) FROM VALUES (1, 9223372036854775807L), (2, 1L), (3, -5L), (4, 2L) AS t(i, x) ORDER BY i;

-- @xfail decimal-sum-ungrouped-exact Spark's ungrouped and window decimal sums keep the exact running total (it passes 10^38 and comes back); the dialect checks the sum on every row like a grouped one (the aggregate cannot tell them apart)
SELECT try_sum(x), try_avg(x) FROM VALUES (CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))), (CAST(1 AS DECIMAL(38, 0))), (CAST(-5 AS DECIMAL(38, 0))) AS t(x);

SELECT try_sum(x), try_avg(x) FROM VALUES (CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))), (CAST(1 AS DECIMAL(38, 0))) AS t(x);

-- @xfail decimal-sum-ungrouped-exact Spark's ungrouped and window decimal sums keep the exact running total (it passes 10^38 and comes back); the dialect checks the sum on every row like a grouped one (the aggregate cannot tell them apart)
SELECT i, try_sum(x) OVER (ORDER BY i) FROM VALUES (1, CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))), (2, CAST(1 AS DECIMAL(38, 0))), (3, CAST(-5 AS DECIMAL(38, 0))) AS t(i, x) ORDER BY i;

SELECT try_avg(x) FROM VALUES (CAST(9999999999999999999999999999999.9 AS DECIMAL(33, 1))), (CAST(9999999999999999999999999999999.9 AS DECIMAL(33, 1))) AS t(x);

SELECT try_sum(x) IS NULL, try_avg(x) IS NULL FROM (SELECT /*+ REPARTITION(1) */ * FROM VALUES (INTERVAL '2147483647' MONTH), (INTERVAL '1' MONTH), (INTERVAL '-5' MONTH) AS t(x));

SELECT try_sum(x), try_avg(x) FROM VALUES (CAST(1e308 AS DOUBLE)), (CAST(1e308 AS DOUBLE)) AS t(x);

SELECT g, try_sum(x) FROM VALUES (1, 4611686018427387904L), (1, 4611686018427387904L), (2, 5L) AS t(g, x) GROUP BY g ORDER BY g;

-- ORDER BY with an aggregate function in a query with HAVING: Spark does not resolve it against the Aggregate
-- (UNRESOLVED_COLUMN, or UNSUPPORTED_EXPR_FOR_OPERATOR when its columns are grouping columns); spark_strict rejects it
SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING sum(a) > 1 ORDER BY max(a);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY count(*);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY max(g) + 1;

SELECT sum(a) FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) HAVING sum(a) > 1 ORDER BY max(a);

SELECT g, max(a) AS m FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY m;

SELECT g, max(a) AS m FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY 2 DESC;

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY (SELECT max(a) FROM VALUES (1) AS u(a)), g;

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g ORDER BY max(a);

SELECT g, sum(a) FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING sum(a) > 1 ORDER BY sum(a);

SELECT sum(a) FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) HAVING sum(a) > 1 ORDER BY sum(a);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY avg(a);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY mean(a);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY sum(DISTINCT a);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY sum(t.a);

SELECT g FROM VALUES (1, 2), (1, 5), (2, 1) AS t(g, a) GROUP BY g HAVING g > 0 ORDER BY try_sum(a);

-- try_sum / try_avg with DISTINCT and FILTER
SELECT try_sum(DISTINCT x), try_avg(DISTINCT x), try_sum(x) FILTER (WHERE x > 1), try_avg(x) FILTER (WHERE x > 1) FROM VALUES (1), (1), (2) AS t(x);

-- A window aggregate with FILTER or DISTINCT: Spark's analyzer rejects both (spark_strict does too; the lenient
-- dialect keeps DuckDB's evaluation)
SELECT sum(x) FILTER (WHERE x > 1) OVER () FROM VALUES (1), (2), (3) AS t(x);

SELECT try_sum(x) FILTER (WHERE x > 1) OVER (ORDER BY x) FROM VALUES (1), (2), (3) AS t(x);

SELECT count(x) FILTER (WHERE x > 1) OVER (PARTITION BY x) FROM VALUES (1), (2), (3) AS t(x);

SELECT sum(DISTINCT x) OVER () FROM VALUES (1), (1), (2) AS t(x);

SELECT count(DISTINCT x) OVER (ORDER BY x) FROM VALUES (1), (1), (2) AS t(x);

SELECT avg(DISTINCT x) OVER (PARTITION BY y) FROM VALUES (1, 1), (1, 2) AS t(x, y);

SELECT sum(x) FILTER (WHERE x > 1), sum(DISTINCT x) FROM VALUES (1), (1), (2) AS t(x);
