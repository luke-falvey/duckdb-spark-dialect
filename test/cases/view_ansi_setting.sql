-- A view keeps the ANSI setting it was created under (viewSQLConfigs): its casts, arithmetic, subscripts and Spark's
-- folds of them (ConstantFolding, NullPropagation, conditional branches) follow that setting whatever the reading
-- statement's. Live 3.5.10, parquet tables, both directions.

-- @setup
CREATE TABLE vas (id INT, s STRING) USING parquet;

-- @setup
INSERT INTO vas VALUES (1, 'a'), (2, '5');

-- @set spark.sql.ansi.enabled=false
CREATE OR REPLACE TEMPORARY VIEW vas_off AS SELECT id, CAST(s AS INT) AS n, CAST('a' AS INT) AS c, 2147483647 + id AS o, element_at(array(1), 5) AS e, sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - id) AS x FROM vas;

-- @set spark.sql.ansi.enabled=true
CREATE OR REPLACE TEMPORARY VIEW vas_on AS SELECT id, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) AS x FROM vas;

-- @set spark.sql.ansi.enabled=true
CREATE OR REPLACE TEMPORARY VIEW vas_on2 AS SELECT id, CASE WHEN id > 5 THEN CAST('a' AS INT) ELSE 0 END AS x, coalesce(id, array(1, 2)[5]) AS y, 'a' = CAST(NULL AS INT) AS z FROM vas;

-- @set spark.sql.ansi.enabled=true
CREATE OR REPLACE TEMPORARY VIEW vas_on3 AS SELECT id, array(1, CAST('a' AS INT))[0] AS x FROM vas;

-- @set spark.sql.ansi.enabled=true
SELECT * FROM vas_off ORDER BY id;

-- @set spark.sql.ansi.enabled=true
SELECT id FROM vas_off WHERE c IS NULL ORDER BY id;

-- @set spark.sql.ansi.enabled=true
SELECT count(*), max(o) FROM vas_off;

-- @set spark.sql.ansi.enabled=false
SELECT * FROM vas_on ORDER BY id;

-- @set spark.sql.ansi.enabled=false
SELECT count(*) FROM vas_on WHERE false;

-- @set spark.sql.ansi.enabled=false
SELECT * FROM vas_on2 ORDER BY id;

-- @set spark.sql.ansi.enabled=false
SELECT * FROM vas_on3 ORDER BY id;

SELECT n + 1, c FROM vas_off ORDER BY id;
