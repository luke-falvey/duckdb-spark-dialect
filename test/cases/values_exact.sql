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
