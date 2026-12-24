-- Run-time errors Spark raises for these values (plan phase 3, `runtime-error-other`), with ANSI off; each is also an
-- error with ANSI on. Rulings: live pyspark 3.5.10 (Spark expert, see the PR).

-- ===== getbit / bit_get: the position must be within the bit width of the input type =====

SELECT getbit(11L, 63), getbit(11, 31), getbit(CAST(1 AS TINYINT), 7), getbit(CAST(1 AS SMALLINT), 15);

SELECT getbit(11L, -1);

SELECT getbit(11L, 64);

SELECT getbit(11, 32);

SELECT getbit(CAST(1 AS TINYINT), 8);

SELECT getbit(CAST(1 AS SMALLINT), 16);

SELECT bit_get(11, -3);

SELECT getbit(11L, NULL), getbit(NULL, 70), getbit(CAST(NULL AS BIGINT), -1);

SELECT getbit(id, CAST(id * 20 AS INT)) FROM range(5);

-- ===== HLL sketches: a binary that is not a sketch =====

SELECT hll_sketch_estimate(CAST('abcdefghi0' AS BINARY));

SELECT hll_sketch_estimate(NULL), hll_union(NULL, NULL);

SELECT hll_sketch_estimate(hll_union(hll_sketch_agg(1), hll_sketch_agg(2)));

SELECT hll_union_agg(b) FROM (SELECT X'0102030405' AS b);

-- ===== assert_true =====

SELECT assert_true(false);

SELECT assert_true(1 < 2) AS r;

SELECT assert_true(id < 2) FROM range(3);

SELECT assert_true(IF(id = 2, NULL, true)) FROM range(3);

SELECT assert_true(NULL, 'message');

-- ===== to_number: the input's digit groups must match the format's, right to left =====

SELECT to_number('123,456', '999G999'), to_number('1,234', '9,999'), to_number('234', '9,999'), to_number('1,23', '9,999');

SELECT to_number('11,234', '99,999'), to_number('1,2,3', '9,9,9'), to_number('1,234.5', '9,999.9'), to_number(' 1, 234 ', '9,999');

SELECT to_number('12,3456', '999,999');

SELECT to_number('1234', '9,999');

SELECT to_number('12,345', '9,999');

SELECT to_number('123', '9,9,9');

SELECT to_number('1234.5', '9,999.9');

SELECT to_number('1,234', '9999');

SELECT to_number('1,23', '0,000');

SELECT to_number('234', '0,000');

SELECT to_number('234', '0999');

SELECT try_to_number('123456', '999G999'), try_to_number('1234', '9,999'), try_to_number('234', '0999');

SELECT to_number(s, '9,999') FROM VALUES ('1,234'), ('1234') t(s);

-- ===== LIKE ... ESCAPE: the escape character precedes only _, % or itself =====

SELECT 'a%' LIKE 'a%%' ESCAPE '%', 'ab' LIKE 'a%%' ESCAPE '%', 'a_b' LIKE 'a__b' ESCAPE '_', 'a/b' LIKE 'a//b' ESCAPE '/';

SELECT 'maca' LIKE 'm%aca' ESCAPE '%';

SELECT 'bear' NOT LIKE 'b_ear' ESCAPE '_';

SELECT 'ab' LIKE 'ab/' ESCAPE '/';

SELECT 'MACA' ILIKE 'm%aca' ESCAPE '%';

SELECT 'a' LIKE '\\a';

SELECT 'a' LIKE 'a\\';

SELECT '%' LIKE '\\%';

SELECT s LIKE concat('m%', s) ESCAPE '%' FROM VALUES ('aca') t(s);

SELECT s LIKE concat('m', s) ESCAPE '%' FROM VALUES ('%a'), ('%%') t(s);

-- ===== url_decode: java.net.URLDecoder =====

SELECT url_decode('a+b%20c'), url_decode('%C3%A9'), url_decode('abc%FF'), url_decode('%e2%82'), url_decode('%+1x');

SELECT url_decode('http%3A%2F%2spark.apache.org');

SELECT url_decode('abc%2');

SELECT url_decode('abc%');

SELECT url_decode('%zz');

SELECT url_decode('%-1');

SELECT url_decode(s) FROM VALUES ('a%41'), ('%4') t(s);
