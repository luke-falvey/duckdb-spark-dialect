-- A view's select item whose root is a CASE the dialect builds for a function that is no conditional in Spark (isnan,
-- regexp_extract, array_max, ...): ConstantFolding folds its argument and raises what fails, as in the statement. A
-- conditional the user wrote (CASE, if, nvl2, nullif, decode, coalesce) at a view's root keeps the failure (a
-- conditional branch). The user's conditions carry their mark in a view too. The CAST fails under ANSI only. Live 3.5.10.

-- @setup
CREATE TABLE vmf (n INT, s STRING, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO vmf VALUES (1, 'a1', array(1, 2)), (NULL, NULL, NULL), (7, 'b7', array(3));

CREATE OR REPLACE TEMPORARY VIEW vmf_isnan AS SELECT n, isnan(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vmf;

SELECT x FROM vmf_isnan ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_regexp AS SELECT n, regexp_extract(s, '([a-z])', if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 0)) AS x FROM vmf;

SELECT x FROM vmf_regexp ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_max AS SELECT n, array_max(array(n, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9))) AS x FROM vmf;

SELECT x FROM vmf_max ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_ascii AS SELECT n, ascii(concat(s, CAST(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) AS STRING))) AS x FROM vmf;

SELECT x FROM vmf_ascii ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_case AS SELECT n, CASE WHEN n > 5 THEN if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) ELSE 0 END AS x FROM vmf;

SELECT x FROM vmf_case ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_if AS SELECT n, if(n > 5, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9), 0) AS x FROM vmf;

SELECT x FROM vmf_if ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_nvl2 AS SELECT n, nvl2(s, 0, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9)) AS x FROM vmf;

SELECT x FROM vmf_nvl2 ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_nullif AS SELECT n, nullif(n, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9)) AS x FROM vmf;

SELECT x FROM vmf_nullif ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_decode AS SELECT n, decode(n, 1, 'one', 7, CAST(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) AS STRING), 'other') AS x FROM vmf;

SELECT x FROM vmf_decode ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_coalesce AS SELECT n, coalesce(n, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9)) AS x FROM vmf;

SELECT x FROM vmf_coalesce ORDER BY n;

CREATE OR REPLACE TEMPORARY VIEW vmf_casekey AS SELECT n, CASE n WHEN 1 THEN 0 WHEN 7 THEN if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) END AS x FROM vmf;

SELECT x FROM vmf_casekey ORDER BY n;

SELECT n, isnan(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM vmf ORDER BY n;

SELECT n, CASE WHEN n > 5 THEN if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) ELSE 0 END AS x FROM vmf ORDER BY n;
