-- Findings of the differential fuzzer (test/fuzz/differential.py, seed 187007404) fixed to match Spark 3.5.10: an
-- integer with a FLOAT stays FLOAT arithmetic (the integer is cast to FLOAT first). Golden results come from Spark 3.5
-- (test/make_golden.py).

SELECT i, f, i % f, typeof(i % f) FROM VALUES (0, CAST(0.0 AS FLOAT)), (1, CAST(-0.0 AS FLOAT)), (-1, CAST(1.5 AS FLOAT)), (2147483647, CAST(-2.25 AS FLOAT)), (-2147483648, CAST(3.4028235E38 AS FLOAT)), (42, CAST(1.0E-7 AS FLOAT)), (7, CAST(100.0 AS FLOAT)), (-13, CAST(0.1 AS FLOAT)), (100, CAST(7.0 AS FLOAT)), (3, CAST(2.5 AS FLOAT)), (2, CAST(1.5 AS FLOAT)) AS t(i, f);

SELECT i, k, i % k FROM VALUES (0, 1), (1, 1), (-1, 2), (2147483647, 2), (-2147483648, 3), (42, 4), (7, 1), (-13, 2), (100, 5), (3, 3) AS t(i, k);

SELECT i, negative(pow(CAST(i AS FLOAT), 5)) FROM VALUES (0), (1), (-1), (2147483647), (-2147483648), (42), (7), (-13), (100), (3), (2) AS t(i);

SELECT i + f, i - f, i * f, i / f, pmod(i, f), f % i FROM VALUES (2147483647, CAST(-2.25 AS FLOAT)), (16777217, CAST(1.0 AS FLOAT)), (-2147483648, CAST(0.1 AS FLOAT)), (123456789, CAST(7.0 AS FLOAT)) AS t(i, f);

SELECT bi % f, bi + f, si % f FROM VALUES (9223372036854775807L, CAST(-2.25 AS FLOAT), 32767S), (123456789012L, CAST(7.0 AS FLOAT), -5S) AS t(bi, f, si);

-- P6: CASE x WHEN v compares with Spark's EqualTo (an INT key against a STRING value: NULL for a non-number)
SELECT CASE i WHEN coalesce(i, s2) THEN array() ELSE ast END AS r FROM VALUES (CAST(NULL AS INT), ',', array('a')), (1, 'b', array('b')) AS t(i, s2, ast);

SELECT CASE 1 WHEN '1' THEN 'a' WHEN 2 THEN 'b' END AS a, CASE 'x' WHEN 1 THEN 'a' ELSE 'z' END AS b;

-- P6: a DECIMAL remainder whose divisor has more integral digits than DECIMAL(38, scale) holds is exact
SELECT CAST(-97.35841 AS DECIMAL(9,5)) % CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) AS a, CAST(-97.35841 AS DECIMAL(9,5)) % CAST(3 AS DECIMAL(38,0)) AS b, CAST(-97.35841 AS DECIMAL(9,5)) % CAST(0 AS DECIMAL(38,0)) AS c, pmod(CAST(-97.35841 AS DECIMAL(9,5)), CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0))) AS d;

SELECT g, median(try_subtract(3.14159, 100.5BD) % dl0) AS m, grouping_id() AS gid FROM VALUES ('z', CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0))), ('z', CAST(7 AS DECIMAL(38,0))), ('z', CAST(3 AS DECIMAL(38,0))), ('y', CAST(100 AS DECIMAL(38,0))) AS t(g, dl0) GROUP BY g WITH ROLLUP ORDER BY g, gid;

-- 4b seed 4242: a DECIMAL remainder whose dividend has more integral digits than DECIMAL(38, scale) holds is exact
SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) % CAST(-2.25 AS DECIMAL(38,18)) AS a, CAST(-99999999999999999999999999999999999999 AS DECIMAL(38,0)) % CAST(7.3 AS DECIMAL(38,18)) AS b, CAST(12345678901234567890 AS DECIMAL(38,0)) % CAST(0 AS DECIMAL(38,18)) AS c, pmod(CAST(-99999999999999999999999999999999999999 AS DECIMAL(38,0)), CAST(7.3 AS DECIMAL(38,18))) AS d;

SELECT g, k, count(mod(nullif(dl0, 0), CASE WHEN b THEN -2.25 WHEN b THEN dl ELSE d END)) AS a0, grouping_id() AS gid FROM VALUES ('z', 2, CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)), false, CAST(1.5 AS DECIMAL(38,18)), CAST(2.25 AS DECIMAL(10,2))), ('z', 1, CAST(7 AS DECIMAL(38,0)), true, CAST(1 AS DECIMAL(38,18)), CAST(1 AS DECIMAL(10,2))), ('x', 2, CAST(5 AS DECIMAL(38,0)), NULL, CAST(2 AS DECIMAL(38,18)), CAST(3 AS DECIMAL(10,2))) AS t(g, k, dl0, b, dl, d) GROUP BY GROUPING SETS ((g), (k), ()) ORDER BY gid, g, k;

-- P6 seed 20261208: atan2 / atan are java.lang.Math's (fdlibm), an ulp from the C library at times, which % magnifies
SELECT atan2(12345678901234567890.123456789012345678BD, -2.5D) AS a, atan2(-1.0, 0.1D) AS b, atan2(-1.000000000000000001BD, 10000000.0D) AS c, atan2(-0.001BD, 2.5D) AS d, atan(1.0E19D) AS e, atan(0.6D) AS f, atan2(0, -0.0D) AS g, atan2(-0.0D, -1.0D) AS h;

SELECT xxhash64('x') % atan2(12345678901234567890.123456789012345678BD, -2.5D) AS a, 6959616394252558107L % atan2(-1.0, 0.1D) AS b;

-- P6: Double.toString / Float.toString on the JDKs Spark 3.5 runs on (FloatingDecimal, JDK-4511638: at times a
-- digit more than the shortest decimal)
SELECT CAST(expm1(log1p(9223372036854775807L)) AS STRING) AS a, CAST(2e23D AS STRING) AS b, CAST(1e23D AS STRING) AS c, CAST(4.9E-324D AS STRING) AS d, CAST(CAST(1.4E-45 AS FLOAT) AS STRING) AS e, CAST(CAST(3.4028235E38 AS FLOAT) AS STRING) AS f, format_number(1e23D, 0) AS g, round(2.675D, 2) AS h;

SELECT 2e23D, CAST(2e23D AS STRING) || '' AS r;

SELECT try_cast(expm1(log1p(bi)) AS STRING) AS r FROM VALUES (9223372036854775807L), (123456789012L), (NULL) AS t(bi) EXCEPT SELECT 'x';

-- P6 seed 9102: format_number zero-pads FloatingDecimal's digits (1.99173486837272064E17 on JDK 17)
SELECT format_number(1.9917348683727206e17D, 5) AS a, format_number(8.557620465947324e+87D, 0) AS b, format_number(1e23D, 0) AS c;

-- 3b seed 9017: Pmod's (r + n) % n adds bytes and shorts as ints (no wrap); ints and longs wrap like Java
SELECT pmod(-1Y, -32768S) AS a, pmod(CAST(-1 AS SMALLINT), CAST(-32768 AS SMALLINT)) AS b, pmod(-1, -2147483648) AS c, pmod(-1L, -9223372036854775808L) AS d, pmod(-1Y, -128Y) AS e, pmod(-7, 3) AS g;

SELECT pmod(ti, si) AS r FROM VALUES (CAST(-1 AS TINYINT), CAST(-32768 AS SMALLINT)), (CAST(-128 AS TINYINT), CAST(300 AS SMALLINT)), (CAST(5 AS TINYINT), CAST(-3 AS SMALLINT)) AS t(ti, si);

-- seed 9023: timestamp_seconds of a NaN or infinite DOUBLE / FLOAT is NULL (SecondsToTimestamp)
SELECT timestamp_seconds(CAST('NaN' AS DOUBLE)) AS a, timestamp_seconds(CAST('-Infinity' AS DOUBLE)) AS b, timestamp_seconds(CAST('NaN' AS FLOAT)) AS c, timestamp_seconds(1.5D) AS d;

SELECT x, timestamp_seconds(coalesce(try_cast(x AS INT), CAST('NaN' AS DOUBLE))) AS r FROM VALUES ('ab'), ('12') AS t(x);
