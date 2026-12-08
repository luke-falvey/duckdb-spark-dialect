-- A string read as a number: Spark trims the characters up to U+0020 at both ends (Java's String.trim for DOUBLE,
-- FLOAT and DECIMAL; UTF8String's whitespace-or-ISO-control bytes for the integral types, which also trims DEL);
-- nothing else, and nothing in the middle (the fuzz finding: (chr(a) || s) * '1').

-- @setup
CREATE TEMPORARY VIEW sn AS SELECT c, concat(chr(c), '1') AS p, concat('1', chr(c)) AS q, concat('1', chr(c), '2') AS m FROM VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12), (13), (14), (15), (16), (17), (18), (19), (20), (21), (22), (23), (24), (25), (26), (27), (28), (29), (30), (31), (32), (127), (160) AS t(c);

SELECT c, CAST(p AS DOUBLE), CAST(q AS DOUBLE), CAST(m AS DOUBLE), CAST(p AS FLOAT), CAST(q AS FLOAT) FROM sn ORDER BY c;

SELECT c, CAST(p AS INT), CAST(q AS INT), CAST(m AS INT), CAST(p AS BIGINT), CAST(q AS BIGINT) FROM sn ORDER BY c;

SELECT c, CAST(p AS DECIMAL(10,2)), CAST(q AS DECIMAL(10,2)), CAST(m AS DECIMAL(10,2)) FROM sn ORDER BY c;

SELECT c, p * 1.0, q * 1.0, m * 1.0, p * 1, q * 1 FROM sn ORDER BY c;

SELECT c, p * '1', q + '0', (chr(c) || '2') * '1' FROM sn ORDER BY c;

-- Java's Double.parseDouble / Float.parseFloat also read a type suffix (3F, 1.5d, 1e5f) and a hexadecimal literal
-- (0x1.8p1, binary exponent required), not a digit separator (1_000); BigDecimal reads neither form
-- (the fuzz finding: sum(hex(id * 7) - f) reads hex(63) = '3F' as 3.0)
SELECT s, CAST(s AS DOUBLE), CAST(s AS FLOAT), s + 0, s * 2.5D
FROM VALUES ('3F'), ('4d'), ('1e5f'), ('1.5D'), (' 2f '), ('5.f'), ('-.5E-3d'), ('1.5e+3F'), ('0x1p3'), ('0X1.8P1'),
            ('0x.8p1'), ('-0X.Cp+2d'), ('0x1p3f'), ('-0x1p-1074'), ('0x1.fffffffffffffp1023'), ('0x1p128f') AS t(s);

SELECT hex(63) - 0.5D, sum(hex(id * 7) - 1) FROM VALUES (9), (11), (1) AS t(id);

SELECT s, CAST(s AS DOUBLE), CAST(s AS FLOAT), CAST(s AS DECIMAL(10,3)), s + 0
FROM VALUES ('1_000'), ('1_0.5'), ('0x10'), ('0x1p'), ('0xp1'), ('Infinityf'), ('NaNd'), ('1.0dd'), ('1ef'), ('.f'), ('f'), ('d1'), ('1d5') AS t(s);

SELECT CAST('3F' AS DECIMAL(10,3)), CAST('0x1p3' AS DECIMAL(10,3));

SELECT CAST('1_000' AS DOUBLE);

SELECT '1_000' + 1;

SELECT CAST('1_000.5' AS DECIMAL(10,2));
