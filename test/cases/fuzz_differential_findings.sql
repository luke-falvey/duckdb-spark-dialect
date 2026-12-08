-- Findings of the differential fuzzer (test/fuzz/differential.py, seed 187007404) fixed to match Spark 3.5.10: an
-- integer with a FLOAT stays FLOAT arithmetic (the integer is cast to FLOAT first). Golden results come from Spark 3.5
-- (test/make_golden.py).

SELECT i, f, i % f, typeof(i % f) FROM VALUES (0, CAST(0.0 AS FLOAT)), (1, CAST(-0.0 AS FLOAT)), (-1, CAST(1.5 AS FLOAT)), (2147483647, CAST(-2.25 AS FLOAT)), (-2147483648, CAST(3.4028235E38 AS FLOAT)), (42, CAST(1.0E-7 AS FLOAT)), (7, CAST(100.0 AS FLOAT)), (-13, CAST(0.1 AS FLOAT)), (100, CAST(7.0 AS FLOAT)), (3, CAST(2.5 AS FLOAT)), (2, CAST(1.5 AS FLOAT)) AS t(i, f);

SELECT i, k, i % k FROM VALUES (0, 1), (1, 1), (-1, 2), (2147483647, 2), (-2147483648, 3), (42, 4), (7, 1), (-13, 2), (100, 5), (3, 3) AS t(i, k);

SELECT i, negative(pow(CAST(i AS FLOAT), 5)) FROM VALUES (0), (1), (-1), (2147483647), (-2147483648), (42), (7), (-13), (100), (3), (2) AS t(i);

SELECT i + f, i - f, i * f, i / f, pmod(i, f), f % i FROM VALUES (2147483647, CAST(-2.25 AS FLOAT)), (16777217, CAST(1.0 AS FLOAT)), (-2147483648, CAST(0.1 AS FLOAT)), (123456789, CAST(7.0 AS FLOAT)) AS t(i, f);

SELECT bi % f, bi + f, si % f FROM VALUES (9223372036854775807L, CAST(-2.25 AS FLOAT), 32767S), (123456789012L, CAST(7.0 AS FLOAT), -5S) AS t(bi, f, si);
