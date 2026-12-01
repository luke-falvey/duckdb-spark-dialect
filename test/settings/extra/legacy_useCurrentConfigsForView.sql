-- A view created under one setting and queried under another: the captured settings (false) or the current ones (true,
-- permanent views only); temporary views, nested views, settings of the extension and ANSI

-- @setup
SET spark.sql.legacy.sizeOfNull=true;

-- @setup
CREATE OR REPLACE VIEW w_ucv2 AS SELECT size(CAST(NULL AS ARRAY<INT>)) AS n;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_ucv3 AS SELECT size(CAST(NULL AS ARRAY<INT>)) AS n;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_ucv4 AS SELECT n, n + 1 AS m FROM w_ucv2;

-- @setup
SET spark.sql.legacy.sizeOfNull=false;

SELECT * FROM w_ucv2;

SELECT * FROM w_ucv3;

SELECT * FROM w_ucv4;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_ucv6 AS SELECT map_from_arrays(array(1, 1), array('a', 'b')) AS m;

-- @setup
SET spark.sql.mapKeyDedupPolicy=LAST_WIN;

SELECT * FROM w_ucv6;

-- @setup
RESET spark.sql.mapKeyDedupPolicy;

SELECT size(CAST(NULL AS ARRAY<INT>)) AS n;

-- @setup
CREATE OR REPLACE VIEW w_ucv5 AS SELECT size(CAST(NULL AS ARRAY<INT>)) AS n, CAST('x' AS INT) AS c, to_json(named_struct('a', 1, 'b', CAST(NULL AS INT))) AS j, CAST(array(1, NULL) AS STRING) AS s, base64(repeat('a', 60)) AS b64;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_ucv7 AS SELECT CAST(1 AS DECIMAL(38,10)) / CAST(3 AS DECIMAL(38,10)) AS q, concat(X'61', X'62') AS c;

-- @setup
SET spark.sql.jsonGenerator.ignoreNullFields=false;

-- @setup
SET spark.sql.legacy.castComplexTypesToString.enabled=true;

-- @setup
SET spark.sql.chunkBase64String.enabled=false;

-- @setup
SET spark.sql.decimalOperations.allowPrecisionLoss=false;

-- @setup
SET spark.sql.legacy.sizeOfNull=true;

SELECT * FROM w_ucv5;

-- @setup
SET spark.sql.function.concatBinaryAsString=true;

SELECT * FROM w_ucv7;

-- @setup
RESET;

-- @setup
DROP VIEW IF EXISTS w_ucv4;

-- @setup
DROP VIEW IF EXISTS w_ucv2;

-- @setup
DROP VIEW IF EXISTS w_ucv5;
