-- A view's select item whose root is the dialect's guard CASE for a math function that is no conditional in Spark
-- (sqrt, ln, log, log10, log2, log1p): ConstantFolding folds its argument and raises what fails, as written directly
-- in the statement; the same function below a conditional the user wrote keeps the failure (a conditional branch).
-- The CAST fails under ANSI only. Live 3.5.10.

-- @setup
CREATE TABLE vgf (n INT) USING parquet;

-- @setup
INSERT INTO vgf VALUES (-2147483636), (0), (NULL), (2147483000);

CREATE OR REPLACE TEMPORARY VIEW vgf_sqrt AS SELECT n, sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf;

SELECT x FROM vgf_sqrt ORDER BY n;

SELECT n, sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_sqrt_unnamed AS SELECT sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) FROM vgf;

SELECT count(*) FROM (SELECT * FROM vgf_sqrt_unnamed);

CREATE OR REPLACE TEMPORARY VIEW vgf_ln AS SELECT n, ln(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf;

SELECT x FROM vgf_ln ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_log AS SELECT n, log(2, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf;

SELECT x FROM vgf_log ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_log10 AS SELECT n, log10(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf;

SELECT x FROM vgf_log10 ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_log2 AS SELECT n, log2(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf;

SELECT x FROM vgf_log2 ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_log1p AS SELECT n, log1p(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vgf;

SELECT x FROM vgf_log1p ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_if AS SELECT n, if(n > 0, sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n), 0) AS x FROM vgf;

SELECT x FROM vgf_if ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_case AS SELECT n, CASE WHEN n > 0 THEN if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) ELSE 0 END AS x FROM vgf;

SELECT x FROM vgf_case ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_coalesce AS SELECT n, coalesce(n, sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n)) AS x FROM vgf;

SELECT x FROM vgf_coalesce ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vgf_plain AS SELECT n, sqrt(n) AS x, ln(n) AS y, log(2, n) AS z FROM vgf;

SELECT x, y, z FROM vgf_plain ORDER BY n;

SELECT x FROM vgf_sqrt WHERE n > 0 ORDER BY n;
