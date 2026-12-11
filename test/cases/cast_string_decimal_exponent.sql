-- @matrix spark.sql.ansi.enabled=false,true
-- @exact
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- A string in exponent notation cast to DECIMAL: Spark parses it exactly with BigDecimal (after String.trim) and
-- changes the precision HALF_UP; a value that does not fit is NULL (ANSI: NUMERIC_VALUE_OUT_OF_RANGE), more than 38
-- integer digits NUMERIC_OUT_OF_SUPPORTED_RANGE under ANSI, a malformed text NULL (ANSI: CAST_INVALID_INPUT). The
-- dialect went through DOUBLE for an exponent and lost digits (P7: 2.33272954785290846208E-18).

SELECT CAST('2.33272954785290853953E-18' AS DECIMAL(38, 38)) AS d;

SELECT CAST('1.23456789012345678901234567890123456789E-1' AS DECIMAL(38, 38)) AS d;

SELECT CAST('12345678901234567890123456789012345678e-38' AS DECIMAL(38, 38)) AS d;

SELECT CAST('1.5e0' AS DECIMAL(2, 0)) AS a, CAST('2.5E0' AS DECIMAL(2, 0)) AS b, CAST('-1.5e0' AS DECIMAL(2, 0)) AS c, CAST('-2.5E+0' AS DECIMAL(2, 0)) AS d;

SELECT CAST('1.2345e2' AS DECIMAL(5, 1)) AS a, CAST('1.2355E2' AS DECIMAL(5, 1)) AS b, CAST('9.99995e1' AS DECIMAL(6, 3)) AS c;

SELECT CAST(' 1.5E+2 ' AS DECIMAL(5, 0)) AS a, CAST('+1E+1' AS DECIMAL(5, 0)) AS b, CAST('.5e1' AS DECIMAL(5, 0)) AS c, CAST('5.e-1' AS DECIMAL(5, 1)) AS d;

SELECT CAST('1E-500' AS DECIMAL(10, 2)) AS a, CAST('-1e-500' AS DECIMAL(10, 2)) AS b, CAST('5e-39' AS DECIMAL(38, 38)) AS c, CAST('4.9e-39' AS DECIMAL(38, 38)) AS d;

SELECT CAST('0e40' AS DECIMAL(10, 2)) AS d;

SELECT CAST('1e5' AS DECIMAL(5, 0)) AS d;

SELECT CAST('99999.5e0' AS DECIMAL(5, 0)) AS d;

SELECT CAST('1e37' AS DECIMAL(38, 0)) AS a, CAST('9.9e37' AS DECIMAL(38, 0)) AS b;

SELECT CAST('1e38' AS DECIMAL(38, 0)) AS d;

SELECT CAST('1e999999999' AS DECIMAL(10, 0)) AS d;

-- (an exponent below about -646,000,000 makes Spark's rounding build a power of ten past BigInteger's range: an
-- unclassified ArithmeticException, a JVM limit the dialect does not emulate; it answers 0)
SELECT CAST('1e-5000' AS DECIMAL(10, 2)) AS a, CAST('-9e-5000' AS DECIMAL(38, 38)) AS b;

SELECT CAST('1e9999999999' AS DECIMAL(10, 0)) AS d;

SELECT CAST('e5' AS DECIMAL(5, 0)) AS d;

SELECT CAST('1e' AS DECIMAL(5, 0)) AS d;

SELECT CAST('1e+' AS DECIMAL(5, 0)) AS d;

SELECT CAST('1.5e1.0' AS DECIMAL(5, 0)) AS d;

SELECT CAST('1_0e1' AS DECIMAL(5, 0)) AS d;

SELECT CAST('1d' AS DECIMAL(5, 0)) AS d;

SELECT try_cast('2.33272954785290853953E-18' AS DECIMAL(38, 38)) AS a, try_cast('1e5' AS DECIMAL(5, 0)) AS b;

SELECT s, CAST(s AS DECIMAL(38, 38)) AS d38, CAST(s AS DECIMAL(10, 4)) AS d10 FROM VALUES ('2.33272954785290853953E-18'), ('-7.5E-5'), ('1.00005e-4'), ('3E-2'), (NULL) AS t(s);

SELECT s, try_cast(s AS DECIMAL(6, 2)) AS d FROM VALUES ('1.235e2'), ('-1.235E2'), ('9.99999e3'), ('1e4'), ('x'), (' 2e1 ') AS t(s);

-- the out-of-range value as Spark prints it (ANSI): the BigDecimal of the text, its scale as written
SELECT CAST('1.50e1' AS DECIMAL(2, 1)) AS d;

SELECT CAST('1.2300E3' AS DECIMAL(3, 0)) AS d;

SELECT CAST('-1.0e1' AS DECIMAL(1, 0)) AS d;
