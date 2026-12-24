-- an exponent literal (1E2) is a DOUBLE (false) or a DECIMAL like 1E2BD (true; a negative scale is folded to 0, since
-- spark.sql.legacy.allowNegativeScaleOfDecimal stays false); its range errors, arithmetic, casts, aggregates, the
-- suffixed literals and plain decimals as controls

SELECT 1E2, typeof(1E2), 1.5E-3, typeof(1.5E-3);

SELECT -1e10, typeof(-1e10), 1E10, typeof(1E10), .5e1, typeof(.5e1), 1.23E1, typeof(1.23E1);

SELECT 1E-38, typeof(1E-38);

SELECT typeof(1E38);

SELECT typeof(1E39);

SELECT 1E400;

SELECT 1e-400;

SELECT 123456789012345678901234567890123456789.0E0;

SELECT -0E0, typeof(-0E0), 0E-2, typeof(0E-2);

SELECT 1E2BD, typeof(1E2BD), 1.5E2BD, typeof(1.5E2BD), 1E2D, typeof(1E2D), 1.5, typeof(1.5);

SELECT 1E2 + 1, typeof(1E2 + 1), 1E10 + 1, typeof(1E10 + 1), 1E10 * 2, typeof(1E10 * 2);

SELECT 1E10 / 3, typeof(1E10 / 3), 1E2 / 0, typeof(1E2 / 0);

SELECT x * 1E2, typeof(x * 1E2) FROM VALUES (CAST(1.25 AS DECIMAL(5,2))), (NULL) AS t(x);

SELECT CAST(1E10 AS STRING), CAST(1E2 AS STRING), typeof(array(1E2, 1));

SELECT 1E37 * 100, typeof(1E37 * 100), 9.9E37 + 9E37;

SELECT CAST(1E10 AS INT);

SELECT 1E2 + 1E2D, typeof(1E2 + 1E2D), round(1E2, 0), typeof(round(1E2, 0));

SELECT sum(x), typeof(sum(x)) FROM VALUES (1E2), (2.5E1) AS t(x);

SELECT 1E2 = 100, 1E2 IN (100, 200);

-- @set spark.sql.ansi.enabled=true
SELECT 1E2 / 0;

-- @set spark.sql.ansi.enabled=true
SELECT 1E37 * 100;

-- @set spark.sql.ansi.enabled=true
SELECT CAST(1E10 AS INT);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(1E10 AS STRING), 1E2 + 1, typeof(1E2 + 1);

-- a view keeps the value of its creation (the setting is read when the statement is parsed)
-- @setup
CREATE OR REPLACE TEMPORARY VIEW exp_v AS SELECT 1E2 AS e;

-- @set spark.sql.legacy.exponentLiteralAsDecimal.enabled=false
SELECT e, typeof(e) FROM exp_v;

-- @set spark.sql.legacy.exponentLiteralAsDecimal.enabled=true
SELECT e, typeof(e) FROM exp_v;
