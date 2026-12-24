-- pmod binds its operands once (sign-off seed 9204); lpad / rpad cast an operand of any atomic type to STRING
-- @matrix spark.sql.ansi.enabled=false,true

-- ===== pmod: every type, wrapping sums, zero and NULL =====
SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (-1Y, -128Y), (-128Y, 127Y), (7Y, -3Y), (-7Y, 3Y) AS t(a, b);

SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (-1S, -32768S), (-32768S, 32767S), (-7S, 3S) AS t(a, b);

SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (-5, -2147483648), (-2147483648, -1), (-2147483648, 2147483647), (-7, 3), (CAST(NULL AS INT), 3), (3, CAST(NULL AS INT)) AS t(a, b);

SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (-5L, -9223372036854775808L), (-9223372036854775808L, -1L), (-7L, 3L) AS t(a, b);

SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (-7.3D, 2.5D), (-1e308D, 1e308D), (double('-0.0'), 2D), (double('NaN'), 2D), (-7D, double('Infinity')) AS t(a, b);

SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (float(-7.3), float(2.5)), (float('-1e38'), float('3e38')), (float('-0.0'), float(2)) AS t(a, b);

SELECT pmod(a, b), typeof(pmod(a, b)) FROM VALUES (-7.35BD, 2.5BD), (7.35BD, -2.5BD) AS t(a, b);

SELECT pmod(a, b) FROM VALUES (-7, 2.5BD), (7, -2.5BD) AS t(a, b);

SELECT pmod(id, 0) FROM range(2);

SELECT pmod(-7, pmod(-5, 3)), pmod(pmod(pmod(pmod(pmod(-id, 7), 5), 4), 3), 2) FROM range(4);

SELECT array_intersect(array(3, id), array_insert(array(1, 2), 2, int(pmod(pmod(-id, 3L), 5)))) FROM range(4);

-- ===== lpad / rpad over columns that are not strings =====
SELECT lpad(id, 5, '0'), rpad(id, 5, '0'), lpad('ab', 5, id), rpad('ab', 5, id), lpad(id, 4, id) FROM range(3);

SELECT lpad(id = 1, 7, '-'), rpad(date_add(date'2020-01-01', int(id)), 12, '*'), lpad(CAST(id AS DECIMAL(5, 2)), 8), rpad(double(id), 6, 'x') FROM range(3);

SELECT lpad(binary(string(id)), 5, id), rpad(timestamp'2020-01-01 00:00:00', 21, id) FROM range(3);

SELECT lpad(array(id), 5, 'x') FROM range(3);
