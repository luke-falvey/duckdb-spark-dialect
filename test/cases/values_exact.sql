-- @exact
-- Values that must match Spark digit for digit (regressions of silent wrong results): literal typing, decimal and
-- double rendering, rounding, datetime arithmetic. Floats compare bit for bit, decimals exactly.

-- ===== BigDecimal literals with an exponent: Literal(new java.math.BigDecimal(text)) =====
SELECT typeof(1E2BD), 1E2BD, typeof(1.5E-3BD), 1.5E-3BD, typeof(1E-10BD), 1E-10BD;

SELECT typeof(-1E2BD), -1E2BD, typeof(1E+2BD), 1E+2BD, typeof(.5E1BD), .5E1BD;

SELECT typeof(1.0E2BD), 1.0E2BD, typeof(0.0012E1BD), 0.0012E1BD, typeof(123.0E-28BD), 123.0E-28BD;

SELECT typeof(0E5BD), 0E5BD, typeof(0E-5BD), 0E-5BD, typeof(1e-2BD), 1e-2BD;

SELECT typeof(1E37BD), 1E37BD, typeof(1.20E-36BD), 1.20E-36BD;

SELECT 1E2BD + 1, typeof(1E2BD + 1), 1.5E-3BD * 2, typeof(1.5E-3BD * 2), 1E2BD = 100;

SELECT 1e400BD;

SELECT 1.20E-38BD;

SELECT 1E38BD;

SELECT -1e400BD;

-- ===== DECIMAL -> STRING: Spark's Cast uses BigDecimal.toString() (scientific below 1e-6) without ANSI =====
SELECT CAST(0.5 AS STRING), CAST(-12.50 AS STRING), CAST(0.000001 AS STRING), CAST(CAST(0 AS DECIMAL(6,6)) AS STRING);

SELECT CAST(1E-10BD AS STRING), CAST(CAST(0 AS DECIMAL(10,10)) AS STRING), CAST(0.0000001 AS STRING), CAST(0.00000010 AS STRING);

SELECT CAST(-0.0000001234 AS STRING), CAST(123.0E-28BD AS STRING), CAST(CAST(0 AS DECIMAL(7,7)) AS STRING), CAST(CAST(-0.0000001 AS DECIMAL(38,37)) AS STRING);

SELECT string(0.0000001), CAST(0.0000001 AS VARCHAR(20)), CAST(CAST(12345678901234567890.123456789 AS DECIMAL(38,9)) AS STRING);

SELECT concat('x', 0.0000001), 'x' || 0.0000001, 0.0000001 || 1E-10BD, concat_ws(',', 0.0000001, 1, 0.5), concat('', 0.5);

SELECT format_string('%s', 0.0000001), format_string('%s|%10s|%.3s', CAST(0 AS DECIMAL(10,10)), 0.0000001, 0.0000001), format_string('%s', 0.5);

SELECT to_json(named_struct('a', 0.0000001, 'b', 0.5)), to_json(array(0.00000012)), to_json(map('k', CAST(0 AS DECIMAL(9,9))));

SELECT CAST(array(0.0000001, 0.5) AS STRING), CAST(named_struct('a', 0.0000001) AS STRING), CAST(map(0.0000001, 1E-9BD) AS STRING);

SELECT length(0.0000001), upper(0.0000001), lpad(0.5, 5, '*'), replace(0.0000001, 'E', 'e');

SELECT CAST(v AS STRING), v || '' FROM VALUES (CAST(0.00000001 AS DECIMAL(9,8))), (CAST(-0.5 AS DECIMAL(9,8))), (CAST(NULL AS DECIMAL(9,8))) AS t(v);
