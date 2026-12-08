-- Spark's Divide, IntegralDivide, Remainder and Pmod evaluate the divisor first: a NULL divisor (or 0 with ANSI off)
-- is NULL without evaluating the dividend, so a dividend that would raise an error (regexp_extract with a group the
-- pattern does not have) is not reached. A divisor that lets the dividend run raises its error.

-- @setup
CREATE TEMPORARY VIEW dfo AS SELECT * FROM VALUES ('abc', CAST(NULL AS INT), array(5)), ('x', 0, array(5, 6)) AS t(s, d, ai);

SELECT regexp_extract(s, '([a-z]+)', 2) / d, CAST(regexp_extract(s, '([a-z]+)', 2) AS INT) div d, regexp_extract(s, '([a-z]+)', 2) % d,
       pmod(regexp_extract(s, '([a-z]+)', 2), d), try_divide(regexp_extract(s, '([a-z]+)', 2), d) FROM dfo;

SELECT regexp_extract(s, '([a-z]+)', 2) / (ai[3] * d), regexp_extract(s || 'a,b', '([a-z]+)', 2) / sqrt(ai[3]) FROM dfo;

SELECT id, regexp_extract('a,b', '([a-z]+)', 2) / (CAST(id AS DOUBLE) % ai[3]) AS c0 FROM (SELECT 1 AS id, array(1) AS ai) ORDER BY c0, id LIMIT 1;

SELECT regexp_extract(s, '([a-z]+)', 2) / 1 FROM dfo;

SELECT x / y, x div y, x % y, pmod(x, y) FROM VALUES (7, 2), (7, 0), (NULL, 2), (7, NULL) AS t(x, y);

-- split_part: NULL for a NULL string before the index is checked; under % a divisor that is NULL (a string the
-- implicit cast cannot read, soundex(b)) skips the dividend
SELECT split_part(NULL, ', ', 0), split_part(CAST(NULL AS STRING), ', ', 0) % 2;

SELECT split_part(b, ', ', 0) FROM VALUES (CAST(NULL AS STRING)) AS t(b);

SELECT DISTINCT cbrt(split_part(b, ', ', 0) % soundex(b)) FROM VALUES ('a, b'), (CAST(NULL AS STRING)), ('') AS t(b);

SELECT split_part(b, ', ', 0) % soundex(b) FROM VALUES ('a, b') AS t(b);

SELECT split_part(b, ', ', 0) % 2 FROM VALUES ('a, b') AS t(b);

-- string operands: the dividend's implicit cast (an error under ANSI) is not reached for a NULL divisor; a string
-- divisor is read as a number ('0' is zero, 'abc' NULL)
SELECT s / d, s div d, s % d FROM VALUES ('abc', CAST(NULL AS INT)) AS t(s, d);

SELECT regexp_extract(s, '([a-z]+)', 2) / z, regexp_extract(s, '([a-z]+)', 2) % z FROM VALUES ('abc', '0'), ('abc', 'abc') AS t(s, z);
