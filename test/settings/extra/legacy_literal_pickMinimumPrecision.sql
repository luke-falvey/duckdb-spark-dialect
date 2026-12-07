-- an integral literal next to a decimal in a binary arithmetic operator: the precision of its digits (true) or of
-- its type (false); TINYINT literals, columns, non-literals, n-ary functions and comparisons are never affected

SELECT 1 + 1.0BD, typeof(1 + 1.0BD);

SELECT 123 * CAST(1 AS DECIMAL(10,2)), typeof(123 * CAST(1 AS DECIMAL(10,2)));

SELECT i * CAST(1 AS DECIMAL(10,2)), typeof(i * CAST(1 AS DECIMAL(10,2))) FROM VALUES (123), (NULL) AS t(i);

SELECT 2 * d, d * 2, typeof(2 * d) FROM VALUES (CAST(1.123456789012345678 AS DECIMAL(38,18))) AS t(d);

-- @set spark.sql.decimalOperations.allowPrecisionLoss=false
SELECT 2 * d, d * 2, typeof(2 * d) FROM VALUES (CAST(1.123456789012345678 AS DECIMAL(38,18))) AS t(d);

SELECT d / 3, typeof(d / 3) FROM VALUES (CAST(1 AS DECIMAL(38,18))) AS t(d);

-- @set spark.sql.decimalOperations.allowPrecisionLoss=false
SELECT d / 3, typeof(d / 3) FROM VALUES (CAST(1 AS DECIMAL(38,18))) AS t(d);

SELECT typeof(d + 100000L), typeof(d + 5S), typeof(d + 5Y), typeof(d + 0), typeof(d - (-12)), typeof(d - -12) FROM VALUES (CAST(1.5 AS DECIMAL(5,1))) AS t(d);

SELECT d + 5Y, typeof(d + 5Y), typeof(5Y * d) FROM VALUES (CAST(1 AS DECIMAL(1,0))) AS t(d);

SELECT d * 9223372036854775807, typeof(d * 9223372036854775807) FROM VALUES (CAST(1.5 AS DECIMAL(5,1))) AS t(d);

SELECT d % 7, pmod(d, 7), d div 7, typeof(d % 7), typeof(pmod(d, 7)), typeof(d div 7) FROM VALUES (CAST(10.5 AS DECIMAL(5,1))) AS t(d);

SELECT 1.5 * 2, typeof(1.5 * 2), typeof(1.0BD + 1 + 1), typeof(2 / 1.5BD), typeof(7 % 1.5BD);

SELECT sum(d * 2), typeof(sum(d * 2)) FROM VALUES (CAST(1.5 AS DECIMAL(5,1))), (NULL) AS t(d);

SELECT typeof(d * (1 + 1)), typeof(d * CAST(2 AS INT)), typeof(coalesce(d, 1)), typeof(CASE WHEN true THEN d ELSE 1 END), typeof(greatest(d, 1)), typeof(d * NULL) FROM VALUES (CAST(1.5 AS DECIMAL(5,1))) AS t(d);

SELECT d = 10, d > 10, d IN (10, 11) FROM VALUES (CAST(10.5 AS DECIMAL(5,1))) AS t(d);

SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) * 10;

SELECT typeof(1 + 1), typeof(1.5D * 2), 3 * 2.5BD;

-- @set spark.sql.ansi.enabled=true
SELECT 123 * CAST(1 AS DECIMAL(10,2)), typeof(123 * CAST(1 AS DECIMAL(10,2))), typeof(d + 0) FROM VALUES (CAST(1.5 AS DECIMAL(5,1))) AS t(d);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) * 10;

-- a view keeps the value of its creation
-- @setup
CREATE OR REPLACE TEMPORARY VIEW pick_v AS SELECT CAST(1.5 AS DECIMAL(5,1)) + 1 AS a;

-- @set spark.sql.legacy.literal.pickMinimumPrecision=true
SELECT a, typeof(a) FROM pick_v;

-- @set spark.sql.legacy.literal.pickMinimumPrecision=false
SELECT a, typeof(a) FROM pick_v;
