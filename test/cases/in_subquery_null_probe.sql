-- @matrix spark.sql.ansi.enabled=false,true
-- x [NOT] IN (subquery) with a NULL x in a select list. Spark rewrites it to an existence join, which is never NULL
-- (IN false, NOT IN false for a non-empty subquery), unless the optimizer has folded x to the NULL literal first:
-- NullPropagation then makes the IN NULL (legacy.nullInEmptyListBehavior, default true), even against an empty
-- subquery. A projection's NULL alias reaches the probe through Project / Filter / Join (not the nullable side of an
-- outer join) / Limit / Distinct / Window / a grouping column / INTERSECT and through every branch of UNION; a VALUES
-- row, a table column and an aggregate's value do not (3b, Spark expert, live 3.5.10; src/spark_functions.cpp
-- ProbeFoldsToNull). WHERE / CASE / NOT contexts filter either way.

-- @setup
CREATE OR REPLACE TEMPORARY VIEW inn_s AS SELECT * FROM VALUES (1), (2), (CAST(NULL AS INT)) AS s(k);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW inn_t AS SELECT * FROM VALUES (1), (2) AS t(y);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW inn_v AS SELECT CAST(NULL AS INT) AS x;

SELECT x IN (SELECT k FROM inn_s WHERE false), x NOT IN (SELECT k FROM inn_s WHERE false) FROM (SELECT CAST(NULL AS INT) AS x) t;

SELECT x, x IN (SELECT k FROM inn_s WHERE false), x NOT IN (SELECT k FROM inn_s WHERE false) FROM VALUES (CAST(NULL AS INT)), (2) AS t(x);

SELECT count(*) FROM VALUES (CAST(NULL AS INT)) AS t(x) WHERE x IN (SELECT k FROM inn_s WHERE false);

SELECT count(*) FROM VALUES (CAST(NULL AS INT)) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s WHERE false));

SELECT CASE WHEN x IN (SELECT k FROM inn_s WHERE false) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s WHERE false)) THEN 'F' ELSE 'N' END FROM (SELECT CAST(NULL AS INT) AS x) t;

SELECT x IN (SELECT k FROM inn_s WHERE k IS NOT NULL), x NOT IN (SELECT k FROM inn_s WHERE k IS NOT NULL) FROM (SELECT CAST(NULL AS INT) AS x) t;

SELECT x, x IN (SELECT k FROM inn_s WHERE k IS NOT NULL), x NOT IN (SELECT k FROM inn_s WHERE k IS NOT NULL) FROM VALUES (CAST(NULL AS INT)), (2) AS t(x);

SELECT count(*) FROM VALUES (CAST(NULL AS INT)) AS t(x) WHERE x IN (SELECT k FROM inn_s WHERE k IS NOT NULL);

SELECT count(*) FROM VALUES (CAST(NULL AS INT)) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s WHERE k IS NOT NULL));

SELECT CASE WHEN x IN (SELECT k FROM inn_s WHERE k IS NOT NULL) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s WHERE k IS NOT NULL)) THEN 'F' ELSE 'N' END FROM (SELECT CAST(NULL AS INT) AS x) t;

SELECT x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x) t;

SELECT x, x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM VALUES (CAST(NULL AS INT)), (2) AS t(x);

SELECT count(*) FROM VALUES (CAST(NULL AS INT)) AS t(x) WHERE x IN (SELECT k FROM inn_s);

SELECT count(*) FROM VALUES (CAST(NULL AS INT)) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s));

SELECT CASE WHEN x IN (SELECT k FROM inn_s) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s)) THEN 'F' ELSE 'N' END FROM (SELECT CAST(NULL AS INT) AS x) t;

SELECT x IN (SELECT k FROM inn_s WHERE false), x NOT IN (SELECT k FROM inn_s WHERE false) FROM (SELECT 1 AS x) t;

SELECT x, x IN (SELECT k FROM inn_s WHERE false), x NOT IN (SELECT k FROM inn_s WHERE false) FROM VALUES (1), (2) AS t(x);

SELECT count(*) FROM VALUES (1) AS t(x) WHERE x IN (SELECT k FROM inn_s WHERE false);

SELECT count(*) FROM VALUES (1) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s WHERE false));

SELECT CASE WHEN x IN (SELECT k FROM inn_s WHERE false) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s WHERE false)) THEN 'F' ELSE 'N' END FROM (SELECT 1 AS x) t;

SELECT x IN (SELECT k FROM inn_s WHERE k IS NOT NULL), x NOT IN (SELECT k FROM inn_s WHERE k IS NOT NULL) FROM (SELECT 1 AS x) t;

SELECT x, x IN (SELECT k FROM inn_s WHERE k IS NOT NULL), x NOT IN (SELECT k FROM inn_s WHERE k IS NOT NULL) FROM VALUES (1), (2) AS t(x);

SELECT count(*) FROM VALUES (1) AS t(x) WHERE x IN (SELECT k FROM inn_s WHERE k IS NOT NULL);

SELECT count(*) FROM VALUES (1) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s WHERE k IS NOT NULL));

SELECT CASE WHEN x IN (SELECT k FROM inn_s WHERE k IS NOT NULL) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s WHERE k IS NOT NULL)) THEN 'F' ELSE 'N' END FROM (SELECT 1 AS x) t;

SELECT x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM (SELECT 1 AS x) t;

SELECT x, x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM VALUES (1), (2) AS t(x);

SELECT count(*) FROM VALUES (1) AS t(x) WHERE x IN (SELECT k FROM inn_s);

SELECT count(*) FROM VALUES (1) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s));

SELECT CASE WHEN x IN (SELECT k FROM inn_s) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s)) THEN 'F' ELSE 'N' END FROM (SELECT 1 AS x) t;

SELECT x IN (SELECT k FROM inn_s WHERE false), x NOT IN (SELECT k FROM inn_s WHERE false) FROM (SELECT 5 AS x) t;

SELECT x, x IN (SELECT k FROM inn_s WHERE false), x NOT IN (SELECT k FROM inn_s WHERE false) FROM VALUES (5), (2) AS t(x);

SELECT count(*) FROM VALUES (5) AS t(x) WHERE x IN (SELECT k FROM inn_s WHERE false);

SELECT count(*) FROM VALUES (5) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s WHERE false));

SELECT CASE WHEN x IN (SELECT k FROM inn_s WHERE false) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s WHERE false)) THEN 'F' ELSE 'N' END FROM (SELECT 5 AS x) t;

SELECT x IN (SELECT k FROM inn_s WHERE k IS NOT NULL), x NOT IN (SELECT k FROM inn_s WHERE k IS NOT NULL) FROM (SELECT 5 AS x) t;

SELECT x, x IN (SELECT k FROM inn_s WHERE k IS NOT NULL), x NOT IN (SELECT k FROM inn_s WHERE k IS NOT NULL) FROM VALUES (5), (2) AS t(x);

SELECT count(*) FROM VALUES (5) AS t(x) WHERE x IN (SELECT k FROM inn_s WHERE k IS NOT NULL);

SELECT count(*) FROM VALUES (5) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s WHERE k IS NOT NULL));

SELECT CASE WHEN x IN (SELECT k FROM inn_s WHERE k IS NOT NULL) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s WHERE k IS NOT NULL)) THEN 'F' ELSE 'N' END FROM (SELECT 5 AS x) t;

SELECT x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM (SELECT 5 AS x) t;

SELECT x, x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM VALUES (5), (2) AS t(x);

SELECT count(*) FROM VALUES (5) AS t(x) WHERE x IN (SELECT k FROM inn_s);

SELECT count(*) FROM VALUES (5) AS t(x) WHERE NOT (x IN (SELECT k FROM inn_s));

SELECT CASE WHEN x IN (SELECT k FROM inn_s) THEN 'T' WHEN NOT (x IN (SELECT k FROM inn_s)) THEN 'F' ELSE 'N' END FROM (SELECT 5 AS x) t;

SELECT CAST(NULL AS INT) IN (SELECT k FROM inn_s), CAST(NULL AS INT) IN (SELECT k FROM inn_s WHERE false);

SELECT y, x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM (SELECT y, CAST(NULL AS INT) AS x FROM inn_t) t;

WITH c AS (SELECT CAST(NULL AS INT) AS x) SELECT x IN (SELECT k FROM inn_s) FROM c;

SELECT x IN (SELECT k FROM inn_s), x NOT IN (SELECT k FROM inn_s) FROM inn_v;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT x FROM (SELECT CAST(NULL AS INT) AS x) a) b;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x FROM inn_t WHERE y > 0) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT x + 1 AS x FROM (SELECT CAST(NULL AS INT) AS x) a) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT nullif(1, 1) AS x) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT DISTINCT CAST(NULL AS INT) AS x) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT max(CAST(NULL AS INT)) AS x) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x UNION ALL SELECT CAST(NULL AS INT)) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x LIMIT 1) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x) t JOIN inn_t ON true;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT x, row_number() OVER (ORDER BY x) AS rn FROM (SELECT CAST(NULL AS INT) AS x) a) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT x FROM (SELECT CAST(NULL AS INT) AS x) a GROUP BY x) t;

SELECT y, x IN (SELECT k FROM inn_s) FROM inn_t LEFT JOIN (SELECT 1 AS j, CAST(NULL AS INT) AS x) b ON y = j;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x) a LEFT JOIN inn_t ON true;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x) a FULL JOIN inn_t ON false;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x) a RIGHT JOIN inn_t ON false;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x INTERSECT SELECT CAST(NULL AS INT)) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT (SELECT CAST(NULL AS INT)) AS x) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CASE WHEN 1 = 2 THEN 1 END AS x) t;

SELECT x IN (SELECT k FROM inn_s) FROM (SELECT CAST(NULL AS INT) AS x) t GROUP BY x;

SELECT y, if(y = 1, CAST(NULL AS INT), 5) IN (SELECT k FROM inn_s) FROM inn_t;
