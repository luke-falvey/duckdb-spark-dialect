-- CREATE TABLE without USING: a Hive table (true, which needs Hive support) or a data source table (false); CTAS,
-- a column list with comments, and USING as the negative control

-- @setup
CREATE TABLE w_h2 (a INT, b STRING COMMENT 'c');

-- @setup
INSERT INTO w_h2 VALUES (1, 'x');

SELECT * FROM w_h2;

-- @setup
CREATE TABLE w_h3 AS SELECT 1 AS a, 'y' AS b;

SELECT * FROM w_h3;

-- @setup
CREATE TABLE w_h4 (a INT) USING parquet;

-- @setup
INSERT INTO w_h4 VALUES (2);

SELECT * FROM w_h4;
