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
