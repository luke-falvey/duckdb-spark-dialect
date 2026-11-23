-- @config spark.sql.ansi.enabled=true
-- @exact
-- Values that must match Spark digit for digit under ANSI mode (see values_exact.sql).

-- ===== DECIMAL -> STRING: under ANSI Spark's Cast uses BigDecimal.toPlainString(); format_string / to_json do not =====
SELECT CAST(0.5 AS STRING), CAST(1E-10BD AS STRING), CAST(CAST(0 AS DECIMAL(10,10)) AS STRING), CAST(0.00000010 AS STRING);

SELECT CAST(-0.0000001234 AS STRING), CAST(123.0E-28BD AS STRING), CAST(CAST(-0.0000001 AS DECIMAL(38,37)) AS STRING);

SELECT concat('x', 0.0000001), 'x' || 0.0000001, 0.0000001 || 1E-10BD, concat_ws(',', 0.0000001, 1), length(0.0000001);

SELECT format_string('%s', 0.0000001), to_json(named_struct('a', 0.0000001)), to_json(array(0.00000012));

SELECT CAST(array(0.0000001, 0.5) AS STRING), CAST(named_struct('a', 0.0000001) AS STRING), CAST(map(0.0000001, 1E-9BD) AS STRING);
