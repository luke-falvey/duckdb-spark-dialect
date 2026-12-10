-- A conditional the user wrote as a view's select item stays a conditional (Spark's ConstantFolding keeps a failure
-- below a non-foldable If / Coalesce / CaseWhen, raising nothing): the view's items carry offsets into the view's own
-- text, which the statement's select items must not decide. Live Spark 3.5.10; each view is created under the run's
-- settings in both engines.

-- @setup
CREATE TABLE cv (n INT) USING parquet;

-- @setup
INSERT INTO cv VALUES (-1), (0), (NULL), (3);

-- @setup
CREATE TEMPORARY VIEW cvx AS SELECT n, if(n > 0, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9), 0) AS x FROM cv;

-- @setup
CREATE TEMPORARY VIEW cvy AS SELECT n, coalesce(n, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9)) AS x FROM cv;

-- @setup
CREATE TEMPORARY VIEW cvz AS SELECT n, CASE WHEN n > 0 THEN if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) ELSE 0 END AS x FROM cv;

-- @setup
CREATE TEMPORARY VIEW cvw AS SELECT n, if(n > 0, regexp_extract('0', '', 3), 'z') AS x FROM cv;

SELECT x FROM cvx ORDER BY n;

SELECT x FROM cvy ORDER BY n;

SELECT x FROM cvz ORDER BY n;

SELECT x FROM cvw WHERE n <= 0 ORDER BY n;

SELECT n, x FROM cvx WHERE   if(true, true, false) ORDER BY n
