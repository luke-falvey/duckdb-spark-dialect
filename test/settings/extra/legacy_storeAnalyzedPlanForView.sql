-- a temporary view created with the setting true keeps the views it reads as they were (Spark stores the analyzed
-- plan); with false it re-reads their current definitions. A view that reads itself may be replaced only with true

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_v1 AS SELECT * FROM VALUES (1), (2) AS t(x);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_v2 AS SELECT * FROM s_v1;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_v3 AS SELECT x * 10 AS y FROM s_v2 WHERE x > 0;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_v1 AS SELECT * FROM VALUES (3) AS t(x);

SELECT * FROM s_v2 ORDER BY x;

SELECT * FROM s_v3 ORDER BY y;

SELECT * FROM s_v1;

SELECT a.x, b.y FROM s_v2 a JOIN s_v3 b ON b.y = a.x * 10 ORDER BY a.x;

-- a view read inside a subquery, a CTE and with a column list
-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_w1 AS SELECT 1 AS a, 'p' AS b;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_w2 (c, d) AS WITH q AS (SELECT * FROM s_w1) SELECT a, b FROM q
  WHERE a IN (SELECT a FROM s_w1);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_w3 AS SELECT k.a FROM s_w1 AS k;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_w1 AS SELECT 2 AS a, 'q' AS b;

SELECT * FROM s_w2;

SELECT * FROM s_w3;

-- a view that is dropped or whose columns change after the view over it was created
-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_d1 AS SELECT 5 AS x;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_d2 AS SELECT x FROM s_d1;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_d1 AS SELECT 6 AS x, 7 AS z;

SELECT * FROM s_d2;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_e1 AS SELECT 8 AS x;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW s_e2 AS SELECT * FROM s_e1;

-- @setup
DROP VIEW s_e1;

SELECT * FROM s_e2;

-- a view that replaces itself
CREATE OR REPLACE TEMPORARY VIEW s_r1 AS SELECT 1 AS x;

CREATE OR REPLACE TEMPORARY VIEW s_r1 AS SELECT x + 1 AS x FROM s_r1;

SELECT * FROM s_r1;

-- a cycle through another view
CREATE OR REPLACE TEMPORARY VIEW s_c1 AS SELECT 1 AS x;

CREATE OR REPLACE TEMPORARY VIEW s_c2 AS SELECT x FROM s_c1;

CREATE OR REPLACE TEMPORARY VIEW s_c1 AS SELECT x FROM s_c2;

SELECT * FROM s_c1;

-- a temporary view over a table reads the table's current rows
CREATE TABLE s_t (x INT) USING parquet;

INSERT INTO s_t VALUES (1);

CREATE OR REPLACE TEMPORARY VIEW s_tv AS SELECT x FROM s_t;

INSERT INTO s_t VALUES (2);

SELECT * FROM s_tv ORDER BY x;

DROP TABLE s_t;

-- a temporary view over a permanent view
CREATE TABLE s_pt (x INT) USING parquet;

INSERT INTO s_pt VALUES (4);

CREATE OR REPLACE VIEW s_pv AS SELECT x FROM s_pt;

CREATE OR REPLACE TEMPORARY VIEW s_ptv AS SELECT x FROM s_pv;

CREATE OR REPLACE VIEW s_pv AS SELECT x * 2 AS x FROM s_pt;

SELECT * FROM s_ptv;

SELECT * FROM s_pv;

DROP VIEW s_pv;

DROP TABLE s_pt;

-- a view created under ANSI keeps its ANSI casts
-- @set spark.sql.ansi.enabled=true
CREATE OR REPLACE TEMPORARY VIEW s_n1 AS SELECT CAST(s AS INT) AS i FROM VALUES ('1') AS t(s);

-- @set spark.sql.ansi.enabled=true
CREATE OR REPLACE TEMPORARY VIEW s_n2 AS SELECT * FROM s_n1;

CREATE OR REPLACE TEMPORARY VIEW s_n1 AS SELECT CAST(s AS INT) AS i FROM VALUES ('x') AS t(s);

SELECT * FROM s_n2;

SELECT * FROM s_n1;

-- the nested-view depth of a view that read its views when it was created
CREATE OR REPLACE TEMPORARY VIEW s_m1 AS SELECT 1 AS x;

CREATE OR REPLACE TEMPORARY VIEW s_m2 AS SELECT * FROM s_m1;

CREATE OR REPLACE TEMPORARY VIEW s_m3 AS SELECT * FROM s_m2;

-- @set spark.sql.view.maxNestedViewDepth=2
SELECT * FROM s_m3;

-- @set spark.sql.view.maxNestedViewDepth=1
SELECT * FROM s_m3;
