-- the depth of nested views (temporary and permanent, the session's value when the query is analyzed, never the
-- value of a view's creation); CTEs add no depth, a view in a subquery or CTE of a view counts; values <= 0 are
-- rejected. The cases that set the value themselves come last (the harness RESETs a per-case setting)

-- @setup
CREATE OR REPLACE TEMPORARY VIEW d_t1 AS SELECT * FROM VALUES (1), (2) AS t(x);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW d_t2 AS SELECT * FROM d_t1;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW d_t3 AS SELECT * FROM d_t2;

SELECT * FROM d_t1 ORDER BY x;

SELECT * FROM d_t2 ORDER BY x;

SELECT * FROM d_t3 ORDER BY x;

SELECT * FROM w_v2;

WITH c AS (SELECT * FROM d_t1), d AS (SELECT * FROM c) SELECT * FROM d ORDER BY x;

SELECT * FROM d_t1 WHERE x IN (SELECT x FROM d_t1) ORDER BY x;

SELECT (SELECT max(x) FROM d_t1), count(*) FROM d_t1 a JOIN d_t1 b USING (x);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW d_sq AS SELECT * FROM VALUES (1), (3) AS t(x) WHERE x IN (SELECT x FROM d_t1);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW d_cte AS WITH c AS (SELECT * FROM d_t1) SELECT * FROM c;

SELECT * FROM d_sq;

SELECT * FROM d_cte ORDER BY x;

CREATE OR REPLACE TEMPORARY VIEW d_c2 AS SELECT * FROM d_t1;

CREATE OR REPLACE TEMPORARY VIEW d_c3 AS SELECT * FROM d_t2;

SET spark.sql.view.maxNestedViewDepth=0;

SET spark.sql.view.maxNestedViewDepth=-1;

-- @set spark.sql.view.maxNestedViewDepth=2
SELECT * FROM d_t2 ORDER BY x;

-- @set spark.sql.view.maxNestedViewDepth=2
SELECT * FROM d_t3 ORDER BY x;

-- @set spark.sql.view.maxNestedViewDepth=3
SELECT * FROM d_t3 ORDER BY x;

-- a view created under a larger value is read under the session's value
-- @set spark.sql.view.maxNestedViewDepth=100
CREATE OR REPLACE TEMPORARY VIEW d_t4 AS SELECT * FROM d_t3;

-- @set spark.sql.view.maxNestedViewDepth=100
SELECT count(*) FROM d_t4;

-- @set spark.sql.view.maxNestedViewDepth=3
SELECT count(*) FROM d_t4;
