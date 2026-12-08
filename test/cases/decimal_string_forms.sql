-- A decimal as a string: Decimal.toPlainString where the cast is an ANSI cast (ANSI on, or TRY_CAST, whose
-- canUseLegacyCastForTryCast is false into a string), Decimal.toString (scientific below 1E-6) otherwise; format_string
-- and to_json always use toString.

-- @setup
CREATE TEMPORARY VIEW dsf AS SELECT * FROM VALUES (CAST(0 AS DECIMAL(20,10)), CAST(1E-7 AS DECIMAL(38,18)), CAST(0.00001 AS DECIMAL(20,10)), 0, CAST(3 AS DECIMAL(10,0))) AS t(z, s, f, k, dl);

SELECT try_cast(z AS STRING), try_cast(s AS STRING), try_cast(f AS STRING), try_cast(k / dl AS STRING) FROM dsf;

SELECT CAST(z AS STRING), CAST(s AS STRING), CAST(f AS STRING), concat(z, ''), z || '', string(s) FROM dsf;

SELECT array('%', try_cast(z AS STRING)), try_cast(array(z) AS STRING), try_cast(named_struct('a', s) AS STRING), try_cast(map('k', z) AS STRING) FROM dsf;

SELECT CAST(array(z) AS STRING), CAST(named_struct('a', s) AS STRING), format_string('%s', z), to_json(named_struct('a', z)), length(CAST(z AS STRING)) FROM dsf;

SELECT array('%', try_cast((k / dl) AS STRING)) AS c0 FROM dsf UNION SELECT array('a') AS c0;
