-- SimplifyCasts' nested-cast rule (SPARK-37922): Cast(Cast(e, FLOAT), DOUBLE) is Cast(e, DOUBLE) when e is an INT or a
-- BIGINT (Cast.canUpCast by numeric precedence), so the FLOAT rounding is dropped and 2147483647 stays exact. Spark runs
-- it in the operator batch: a Project / Filter / Limit chain over VALUES is evaluated first by ConvertToLocalRelation,
-- and a constant operand (also one FoldablePropagation carries through projections and inner joins) by ConstantFolding,
-- both with the rounding (live 3.5.10; conf-fuzz seed 9154).

-- @setup
CREATE TABLE scp (i INT, bi BIGINT, db DOUBLE, f FLOAT, d DECIMAL(10,2)) USING parquet;

-- @setup
INSERT INTO scp VALUES (2147483647, 9007199254740991, 0D, 1.5F, 1.25BD);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW scv AS SELECT CAST(c0 AS INT) AS i, CAST(c1 AS BIGINT) AS bi, CAST(c2 AS DOUBLE) AS db FROM VALUES (2147483647, 9007199254740991, 0D), (NULL, NULL, NULL) AS v(c0, c1, c2) WHERE c0 IS NOT NULL;

-- ===== a table: the rounding is dropped =====
SELECT CAST(i AS FLOAT) + db FROM scp;

SELECT CAST(CAST(i AS FLOAT) AS DOUBLE), CAST(CAST(bi AS FLOAT) AS DOUBLE), CAST(CAST(bi AS DOUBLE) AS DOUBLE) FROM scp;

SELECT try_cast(try_cast(i AS FLOAT) AS DOUBLE) FROM scp;

SELECT CAST(i AS FLOAT) + d, CAST(i AS FLOAT) * 1D, CAST(i + 0 AS FLOAT) + db FROM scp;

SELECT CAST(i AS FLOAT) + i FROM scp;

SELECT CAST(i AS FLOAT) + f FROM scp;

SELECT count(*) FROM scp WHERE CAST(i AS FLOAT) + db = 2147483647D;

SELECT CAST(i AS FLOAT) + db FROM scp LIMIT 1;

SELECT CAST(i AS FLOAT) + db FROM scp UNION ALL SELECT 0D;

SELECT CAST(i AS FLOAT) + c.x FROM scp, (SELECT 0D AS x) c;

SELECT CAST(c.y AS FLOAT) + db FROM scp LEFT JOIN (SELECT 2147483647 AS y) c ON true;

-- ===== not an up-cast chain: kept =====
SELECT CAST(CAST(i AS FLOAT) AS DECIMAL(20,2)), CAST(CAST(i AS FLOAT) AS STRING), CAST(CAST(i AS BIGINT) AS DOUBLE) FROM scp;

SELECT CAST(CAST(si AS FLOAT) AS DOUBLE) FROM (SELECT CAST(32767 AS SMALLINT) AS si FROM scp);

-- ===== a constant operand: folded with the rounding =====
SELECT CAST(2147483647 AS FLOAT) + db FROM scp;

WITH c AS (SELECT 2147483647 AS x) SELECT CAST(x AS FLOAT) + db FROM c, scp;

SELECT CAST(c.y AS FLOAT) + db FROM scp, (SELECT 2147483647 AS y) c;

-- ===== over VALUES (ConvertToLocalRelation first): the rounding is kept =====
SELECT CAST(i AS FLOAT) + db FROM VALUES (2147483647, 0D) AS t(i, db);

SELECT CAST(CAST(i AS FLOAT) AS DOUBLE) FROM VALUES (2147483647) AS t(i);

SELECT CAST(i AS FLOAT) + db FROM scv;

SELECT CAST(i AS FLOAT) + db AS c0 FROM scv ORDER BY c0, bi LIMIT 4;

SELECT count(*) FROM scv WHERE CAST(i AS FLOAT) + db = 2147483647D;

SELECT CAST(i AS FLOAT) + db FROM (SELECT * FROM scv LIMIT 5);

SELECT sum(CAST(i AS FLOAT) + db) OVER () FROM scv;

SELECT CAST(i AS FLOAT) + db FROM scv UNION ALL SELECT 0D;

SELECT (SELECT CAST(i AS FLOAT) + db FROM scv);

SELECT try_add(CAST(i AS FLOAT), least(i, log2(db + 2))) FROM scv;

-- ===== over VALUES, but past a Join / Aggregate / Generate: the rounding is dropped =====
SELECT max(CAST(i AS FLOAT) + db) FROM scv;

SELECT CAST(i AS FLOAT) + db FROM scv GROUP BY i, db;

SELECT CAST(i AS FLOAT) + db FROM (SELECT DISTINCT * FROM scv);

SELECT CAST(i AS FLOAT) + db FROM scv JOIN scp USING (i, db);

SELECT count(*) FROM scv a JOIN scv b ON CAST(a.i AS FLOAT) + a.db = CAST(b.i AS DOUBLE);

SELECT CAST(i AS FLOAT) + db FROM range(1) CROSS JOIN scv;

SELECT CAST(i AS FLOAT) + db FROM scv CROSS JOIN (SELECT 1 AS one);

SELECT CAST(i AS FLOAT) + db FROM scv WHERE i IN (SELECT i FROM scp);

SELECT CAST(i AS FLOAT) + db FROM scv LATERAL VIEW explode(array(1)) e AS z;

-- ===== over VALUES, but with a scalar subquery (Unevaluable when ConvertToLocalRelation runs): the rounding is dropped =====
SELECT CASE WHEN b THEN CAST(hash(s) AS FLOAT) ELSE d END AS r FROM VALUES ('2024-02-29', true, 1.5BD) AS t(s, b, d) WHERE b = (SELECT true);

SELECT CAST(i AS FLOAT) + db FROM scv WHERE db = (SELECT 0D);

SELECT CAST(i AS FLOAT) + (SELECT 0D) FROM scv;

SELECT pow(CAST(i AS FLOAT), 5) FROM (SELECT CAST(id AS INT) + 2147483646 AS i FROM range(1, 2));

-- ===== a function's own DOUBLE widening is no Cast in Spark's plan: the FLOAT value is kept =====
SELECT i % f, CAST(i AS FLOAT) % f, i % 1.5F, mod(i, f), pmod(i, f) FROM scp;

SELECT avg(CAST(i AS FLOAT)), sum(CAST(i AS FLOAT)), try_sum(CAST(i AS FLOAT)), try_avg(CAST(i AS FLOAT)) FROM scp;

SELECT sum(CAST(i AS FLOAT)) OVER () FROM scp;

SELECT percentile(CAST(i AS FLOAT), 0.5), median(CAST(i AS FLOAT)) FROM scp;

SELECT format_number(CAST(i AS FLOAT), 1), round(CAST(i AS FLOAT), 1), nanvl(CAST(i AS FLOAT), f), sort_array(array(CAST(i AS FLOAT))) FROM scp;

-- ===== Spark's coercion casts to DOUBLE (ImplicitTypeCasts, Division, function inputs): dropped =====
SELECT sqrt(CAST(i AS FLOAT)), ceil(CAST(i AS FLOAT)), floor(CAST(bi AS FLOAT)) FROM scp;

SELECT CAST(i AS FLOAT) / 1, CAST(i AS FLOAT) / CAST(1 AS FLOAT), CAST(i AS FLOAT) * 1 FROM scp;

SELECT CAST(i AS FLOAT) = db + 2147483647, CAST(i AS FLOAT) + CAST(1 AS DOUBLE) FROM scp;

SELECT sum(CAST(CAST(i AS FLOAT) AS DOUBLE)) OVER (), stddev_pop(CAST(i AS FLOAT)) FROM scp;

SELECT a.i FROM scp a JOIN scp b ON CAST(CAST(a.i AS FLOAT) AS DOUBLE) = b.db + 2147483647;

SELECT CAST(CAST(i AS FLOAT) AS DOUBLE) g, count(*) FROM scp GROUP BY 1;

SELECT (SELECT max(CAST(CAST(b.i AS FLOAT) AS DOUBLE)) FROM scp b WHERE b.i = a.i) FROM scp a;

-- ===== a user's DOUBLE cast inside those functions is a Spark Cast: dropped =====
SELECT CAST(CAST(i AS FLOAT) AS DOUBLE) % (db + 1e10), (db + 1e10) % CAST(CAST(i AS FLOAT) AS DOUBLE), pmod(CAST(CAST(i AS FLOAT) AS DOUBLE), db + 1e10) FROM scp;

SELECT percentile(CAST(CAST(i AS FLOAT) AS DOUBLE), 0.5), median(CAST(CAST(i AS FLOAT) AS DOUBLE)) FROM scp;

SELECT format_number(CAST(CAST(i AS FLOAT) AS DOUBLE), 1) FROM scp;

-- ===== RegrAvgX / RegrAvgY average their value with no Cast: kept =====
SELECT regr_avgy(CAST(i AS FLOAT), 1), regr_avgx(1, CAST(i AS FLOAT)), regr_avgx(1, CAST(bi AS FLOAT)) FROM scp;

SELECT regr_avgx(1, CAST(i AS FLOAT)) OVER () FROM scp;

-- ===== the FLOAT cast to an integer, DECIMAL or TIMESTAMP: no up-cast, the rounding stays (sign-off seed 109201) =====
SELECT CAST(CAST(i AS FLOAT) AS INT), CAST(CAST(i AS FLOAT) AS BIGINT), CAST(CAST(i AS FLOAT) AS DECIMAL(20,2)) FROM scp;

SELECT CAST(CAST(CAST(i - 100 AS FLOAT) AS TIMESTAMP) AS BIGINT), unix_seconds(timestamp_seconds(CAST(i - 100 AS FLOAT))) FROM scp;

SELECT try_cast(CAST(i AS FLOAT) AS SMALLINT), try_cast(CAST(i - 100 AS FLOAT) AS INT) FROM scp;

SELECT INTERVAL 1 SECOND * CAST(i AS FLOAT) = INTERVAL 1 SECOND * i FROM scp;

SELECT i FROM scp WHERE CAST(CAST(i AS FLOAT) AS BIGINT) = i;

-- ===== FLOAT % integer is a FLOAT, under ANSI a DOUBLE whose operands are Casts: exact there =====
SELECT CAST(i AS FLOAT) % 7, pmod(CAST(i AS FLOAT), 7), 7 % CAST(i AS FLOAT) FROM scp;

SELECT CAST(i AS FLOAT) % 7D, CAST(i AS FLOAT) % CAST(3 AS FLOAT) FROM scp;

-- ===== try_cast of a float at 2^63 to BIGINT is the largest BIGINT, as the ANSI CAST (sign-off seed 209202) =====
SELECT try_cast(CAST(bi AS FLOAT) AS BIGINT), try_cast(CAST(bi AS DOUBLE) AS BIGINT) FROM VALUES (9223372036854775807L), (-9223372036854775808L), (2147483647L) AS t(bi) ORDER BY 1;

SELECT try_cast(d AS BIGINT) FROM VALUES (9223372036854775808D), (9.3E18D), (-9223372036854775808D), (-9.3E18D), (CAST('NaN' AS DOUBLE)), (-1.9D) AS t(d) ORDER BY 1;

-- ===== a checked cast of a DECIMAL to INT or less: more than 18 digits go through a DOUBLE (Decimal.roundToNumeric), BIGINT is exact (sign-off seed 209206) =====
-- @setup
CREATE TABLE scd (id INT, wide DECIMAL(38,23), narrow DECIMAL(18,17)) USING parquet;

-- @setup
INSERT INTO scd VALUES (1, -0.999999999999999999919, 9.99999999999999999), (2, 127.99999999999999999999, -0.99999999999999999), (3, 2147483646.99999999999999999, 5), (4, NULL, NULL);

SELECT id, try_cast(wide AS TINYINT), try_cast(wide AS SMALLINT), try_cast(wide AS INT), try_cast(wide AS BIGINT) FROM scd ORDER BY id;

SELECT id, CAST(wide AS INT), CAST(wide AS BIGINT), CAST(narrow AS INT), try_cast(narrow AS INT) FROM scd ORDER BY id;
