-- @config spark.sql.ansi.enabled=true
-- ANSI mode (plan phase 3, second part): an explicit ANSI CAST evaluates a nondeterministic input once, inline-table
-- cells that fail to evaluate, and the run-time errors of group C. Rulings: live pyspark 3.5.10 (Spark expert, see the PR).

-- ===== an ANSI CAST reads a volatile input once: a row is NULL or converts, never an error naming another draw =====

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, '1') AS BIGINT), 1)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, '1') AS INT), 1)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, '1') AS SMALLINT), 1)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, '1.5') AS DECIMAL(5,1)), 1.5)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, '1') AS DOUBLE), 1)) FROM range(1000);

SELECT count(coalesce(CAST(IF(rand() < 0.5, NULL, '2020-01-01') AS DATE), DATE'2020-01-01')) FROM range(1000);

SELECT count(coalesce(CAST(IF(rand() < 0.5, NULL, '2020-01-01 10:00:00') AS TIMESTAMP), TIMESTAMP'2020-01-01 10:00:00')) FROM range(1000);

SELECT count(coalesce(CAST(IF(rand() < 0.5, NULL, 'true') AS BOOLEAN), true)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, 1.0D) AS BIGINT), 1)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, 1L) AS INT), 1)) FROM range(1000);

SELECT sum(coalesce(CAST(IF(rand() < 0.5, NULL, 1.5BD) AS DECIMAL(3,1)), 1.5)) FROM range(1000);

SELECT sum(size(coalesce(CAST(IF(rand() < 0.5, NULL, array('1', '2')) AS ARRAY<INT>), array(1, 2)))) FROM range(1000);

SELECT min(CAST(CAST(rand() * 10 AS BIGINT) AS INT) BETWEEN 0 AND 9) FROM range(1000);
