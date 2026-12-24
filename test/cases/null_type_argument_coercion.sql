-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- TypeCoercion's ImplicitTypeCasts (ExpectsInputTypes, not ImplicitCastInputTypes): an input of NullType whose expected
-- type does not accept NullType becomes Literal(null, expected.defaultConcreteType) at analysis, so a NULL-typed input
-- that would fail (array()[2] under ANSI: INVALID_ARRAY_INDEX) is never evaluated. max() is not such an expression and
-- raises (local tables fuzz seed 9172, live 3.5.10).

-- @setup
CREATE TABLE nta (id INT, dt DATE) USING parquet;

-- @setup
INSERT INTO nta VALUES (1, DATE '2024-01-01'), (2, DATE '2024-01-01'), (3, DATE '2024-01-02');

SELECT bit_xor(array()[2]) AS a, bit_and(array()[2]) AS b, bit_or(array()[2]) AS c FROM nta;

SELECT dt, bit_xor(array()[2]) AS a FROM nta GROUP BY dt ORDER BY dt;

SELECT max(array()[2]) AS m FROM nta;

-- IntegralType's default concrete type: a NULL literal too, but not a typed NULL
SELECT bit_xor(NULL) AS a, bit_and(NULL) AS b, bit_xor(CAST(NULL AS BIGINT)) AS c, bit_or(CAST(id AS TINYINT)) AS d FROM nta;

SELECT id, format_number(array()[2], 2) AS a, format_number(1.5, array()[2]) AS b, get_json_object('{}', array()[2]) AS c FROM nta ORDER BY id;

SELECT id, map_keys(array()[2]) AS a, map_values(array()[2]) AS b, map_entries(array()[2]) AS c, map_from_arrays(array()[2], array(1)) AS d FROM nta ORDER BY id;

SELECT id, array_distinct(array()[2]) AS a, array_join(array('a'), array()[2]) AS b, array_repeat(1, array()[2]) AS c, sort_array(array()[2]) AS d FROM nta ORDER BY id;

SELECT id, arrays_zip(array()[2]) AS a, str_to_map(array()[2]) AS b, str_to_map('a:1', array()[2]) AS c FROM nta ORDER BY id;

SELECT id, parse_url(array()[2], 'HOST') AS a, parse_url('http://a', array()[2]) AS b, from_json(array()[2], 'a INT') AS c, from_csv(array()[2], 'a INT') AS d FROM nta ORDER BY id;

SELECT id, to_json(array()[2]) AS a, to_csv(array()[2]) AS b, to_csv(NULL) AS c, xpath_int(array()[2], 'a') AS d FROM nta ORDER BY id;

SELECT id, array()[2] + 1 AS a FROM nta ORDER BY id;

SELECT id, upper(array()[2]) AS a FROM nta ORDER BY id;

-- a NullType scalar subquery is replaced too (never run: no SCALAR_SUBQUERY_TOO_MANY_ROWS)
SELECT bit_xor((SELECT NULL FROM range(2))) AS a FROM nta;

-- the window form
SELECT id, bit_or(NULL) OVER () AS a, bit_xor(array()[2]) OVER (ORDER BY id) AS b, bit_and(CAST(NULL AS BIGINT)) OVER () AS c FROM nta ORDER BY id;

-- ===== an untyped NULL divided by a DECIMAL is a DOUBLE (Division runs before ImplicitTypeCasts), a DECIMAL divided by NULL is not (sign-off seed 209207) =====
SELECT typeof(NULL / 2.25), typeof(NULL / d), typeof(try_divide(NULL, 2.25)), typeof(2.25 / NULL), typeof(d / NULL), typeof(NULL * 2.25) FROM VALUES (1, 1.5BD) AS t(id, d);

SELECT string(if(NULL, NULL / 2.25, id)), string(coalesce(NULL / d, id)), string(if(id > 0, id, try_divide(NULL, d))) FROM VALUES (1, 1.5BD), (2147483647, 0BD) AS t(id, d);
