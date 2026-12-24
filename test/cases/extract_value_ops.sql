-- SimplifyExtractValueOps (live Spark 3.5.10, conf-fuzz seed 9164): array(...)[i] and get(array(...), i) over the
-- array constructor with an INT index ConstantFolding makes a literal is that element, the other elements never
-- evaluated (out of range: NULL, negative included; a NULL index: NULL); named_struct(...).f is the field and
-- map(...)[k] a CASE over the keys. element_at / try_element_at, a BIGINT or SMALLINT index, and an index whose own
-- element fails are evaluated as written. Both ANSI modes.

-- @setup
CREATE TABLE xv (id INT, i INT, bi BIGINT, s STRING) USING parquet;

-- @setup
INSERT INTO xv VALUES (1, -2147483648, 5, 'a'), (2, 1, NULL, NULL), (3, 7, -4, 'xyz');

SELECT id, array(abs(i), bi % 1)[1] FROM xv ORDER BY id;

SELECT id, array(regexp_extract(s, '', 3), s)[1] FROM xv ORDER BY id;

SELECT id, array(regexp_extract(s, '', 3), s)[1 + 0] FROM xv ORDER BY id;

SELECT id, array(regexp_extract(s, '', 3), s)[5], array(regexp_extract(s, '', 3), s)[-1] FROM xv ORDER BY id;

SELECT id, array(regexp_extract(s, '', 3), s)[CAST(NULL AS INT)] FROM xv ORDER BY id;

SELECT id, get(array(regexp_extract(s, '', 3), s), 1), get(array(regexp_extract(s, '', 3), s), 5) FROM xv ORDER BY id;

SELECT id, array(regexp_extract(s, '', 3), s)[1] IS NULL FROM xv ORDER BY id;

SELECT id, array(array(regexp_extract(s, '', 3)), array(s))[1][0] FROM xv ORDER BY id;

SELECT id, named_struct('a', regexp_extract(s, '', 3), 'b', s).b FROM xv ORDER BY id;

SELECT id, map('a', regexp_extract(s, '', 3), 'b', s)['b'], map('a', regexp_extract(s, '', 3), 'b', s)['z'] FROM xv ORDER BY id;

SELECT id FROM xv WHERE array(regexp_extract(s, '', 3), s)[1] = 'a' ORDER BY id;

SELECT array(regexp_extract(s, '', 3), s)[0] FROM xv;

SELECT array(regexp_extract(s, '', 3), s)[CAST(1 AS BIGINT)] FROM xv;

SELECT array(regexp_extract(s, '', 3), s)[CAST(1 AS SMALLINT)] FROM xv;

SELECT get(array(regexp_extract(s, '', 3), s), CAST(1 AS BIGINT)) FROM xv;

SELECT element_at(array(regexp_extract(s, '', 3), s), 2) FROM xv;

SELECT try_element_at(array(regexp_extract(s, '', 3), s), 2) FROM xv;

SELECT element_at(map('a', regexp_extract(s, '', 3), 'b', s), 'b') FROM xv;

SELECT array(regexp_extract('a', '', 3), s)[1] FROM xv;

SELECT get(array(regexp_extract('a', '', 3), s), 1) FROM xv;

SELECT get(array(regexp_extract('a', '', 3), s), 5) FROM xv;

SELECT array(regexp_extract('a', '', 3), s)[1] FROM xv WHERE false;

SELECT id, array(regexp_extract('a', '', 3), s)[CAST(NULL AS INT)] FROM xv ORDER BY id;

SELECT id, array(if(id > 0, s, regexp_extract('a', '', 3)), s)[1] FROM xv ORDER BY id;

SELECT map('a', regexp_extract('a', '', 3), 'b', s)['b'] FROM xv;

SELECT array(1 div 0, i)[1] FROM xv;

SELECT array(2147483647 + 1, i)[1] FROM xv;

SELECT array(CAST('x' AS INT), i)[1] FROM xv

-- ===== an ANSI out-of-range item is declared not nullable, NULL only later: COALESCE stops at it, a null test of an expression over it is false (sign-off seed 109204) =====
SELECT coalesce(array(2, bi)[5], id), nvl(array(bi)[-1], id), coalesce(bi, array(2, bi)[5], id) FROM xv;

SELECT max(coalesce(CAST(array(2, bi)[5] AS BOOLEAN), s LIKE '%a%')), max(ifnull(CAST(array(2, bi)[5] AS INT), id)) FROM xv;

SELECT coalesce(array(2, bi)[5] + 1, id), coalesce(CAST(array(2, bi)[5] AS STRING), s), coalesce(array(2, bi)[5], 1 / 0) FROM xv;

SELECT id FROM xv WHERE CAST(array(2, bi)[5] AS INT) IS NULL OR array(2, bi)[5] + 1 IS NULL;

SELECT count(CAST(array(2, bi)[5] AS INT)), count(CAST(array(i)[2] AS BIGINT)) FROM xv;

SELECT coalesce(CAST(array(s)[2] AS INT), id), coalesce(array(2, bi)[1], id), coalesce(array(2, bi)[5] + bi, id) FROM xv;

SELECT id FROM xv WHERE (id IN (SELECT 1)) IS NULL OR coalesce(bi IN (SELECT 5), true);
