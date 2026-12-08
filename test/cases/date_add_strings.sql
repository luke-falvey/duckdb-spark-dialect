-- @matrix spark.sql.ansi.enabled=false,true
-- date_add / date_sub / dateadd of a string day count: StringLiteralCoercion converts a constant string with the ANSI
-- cast to INT (UTF8String.toIntExact: trimmed, a sign, leading zeros; no fraction, no overflow), its failure is
-- SECOND_FUNCTION_ARGUMENT_NOT_INTEGER. Spark results recorded with pyspark 3.5.10.

-- @setup
CREATE OR REPLACE TEMPORARY VIEW das_t AS SELECT * FROM VALUES (DATE'2020-01-01', '3', 2), (DATE'2020-02-29', '+1', -1) AS t(d, s, n);

SELECT date_add(DATE'2020-01-01', '+3'), date_add(DATE'2020-01-01', '007'), date_add(DATE'2020-01-01', '-0');

SELECT date_sub(DATE'2020-01-01', '+3'), date_sub(DATE'2020-01-01', '007');

SELECT dateadd(DATE'2020-01-01', '+3');

SELECT date_add(DATE'2020-01-01', ' 3 '), date_add(DATE'2020-01-01', '\t4\n');

SELECT date_add(DATE'2020-01-01', '-2147483648');

SELECT date_add(DATE'2020-01-01', '3.0');

SELECT date_sub(DATE'2020-01-01', '1.5');

SELECT date_add(DATE'2020-01-01', '2147483648');

SELECT date_add(DATE'2020-01-01', '1e2');

SELECT date_add(DATE'2020-01-01', '');

SELECT date_add(DATE'2020-01-01', '+');

SELECT date_add(DATE'2020-01-01', CAST(NULL AS STRING));

SELECT date_add(d, '+3') FROM das_t ORDER BY d;

SELECT date_add(d, s) FROM das_t ORDER BY d;

SELECT date_add('2020-01-01', '007');

SELECT DATE'2020-01-01' + '3';

SELECT date_add(DATE'2020-01-01', n) FROM das_t ORDER BY d;
