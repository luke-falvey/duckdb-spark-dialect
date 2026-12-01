-- @config spark.sql.ansi.enabled=true
-- ANSI mode's implicit casts in comparisons (AnsiTypeCoercion): a boolean is not compared with a number, a binary or a
-- date; a string next to an atomic type is cast with ANSI semantics (BIGINT next to an integer, DOUBLE next to a
-- fraction or a decimal, the other type otherwise); a string next to an untyped NULL in arithmetic has no numeric type

SELECT true = 1;

SELECT CAST(1 AS TINYINT) <=> false;

SELECT true < 1.5D;

SELECT true >= CAST(1 AS DECIMAL(5,2));

SELECT true = X'01';

SELECT DATE'2024-01-01' > false;

SELECT a = b FROM VALUES (true, 1) AS t(a, b);

SELECT nullif(true, 1);

SELECT true = true, true < false, false <=> NULL;

SELECT '1' = 1, 1 = '1', '2' > CAST(1 AS TINYINT), '1.5' = 1.5D, '1.5' = CAST(1.5 AS DECIMAL(3,1)), typeof('1' = 1);

SELECT '1.0' = 1;

SELECT 1 < 'abc';

SELECT 'abc' <=> 1.5D;

SELECT CAST(1.5 AS DECIMAL(5,2)) = 'x';

SELECT 'true' = true, 'false' < true, 't' <=> true;

SELECT 'maybe' = true;

SELECT '2024-01-01' = DATE'2024-01-01', '2024-01-01 10:00:00' < TIMESTAMP'2024-01-02 00:00:00';

SELECT 'abc' = DATE'2024-01-01';

SELECT 'abc' > TIMESTAMP'2024-01-01 00:00:00';

SELECT '1' BETWEEN 0 AND 2, 1 BETWEEN '0' AND '2';

SELECT 1 BETWEEN 'a' AND 2;

SELECT a < b, a = b FROM VALUES ('10', 9), ('9', 10), (NULL, 1) AS t(a, b);

SELECT a = b FROM VALUES ('x', 9) AS t(a, b);

SELECT 'abc' = 'abc', 'a' < 'b', '1' = NULL, NULL < 1;

SELECT typeof(CAST(NULL AS STRING) = 1), CAST(NULL AS STRING) = 1;

SELECT '1' + NULL;

SELECT NULL - '1';

SELECT '1' * CAST(NULL AS INT), typeof('1' * CAST(NULL AS INT));
