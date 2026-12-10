-- Follow-ups to the higher-order-function and fold-order rounds (live Spark 3.5.10): a subscript of a higher-order
-- function over a NULL array is not folded (the sibling's error is raised per row), and under ANSI an If whose
-- condition is a malformed constant cast raises CAST_INVALID_INPUT while optimizing, whatever its branches (nested
-- constant array_insert included), over no rows too; without ANSI the condition is NULL and the ELSE is taken.

-- @setup
CREATE TABLE foq (s STRING, i INT) USING parquet;

-- @setup
INSERT INTO foq VALUES ('x', 1);

SELECT ascii(regexp_extract(s, '', 2)) + transform(CAST(NULL AS ARRAY<INT>), x -> x)[0] FROM foq;

SELECT ascii(regexp_extract(s, '', 2)) + transform(CAST(NULL AS ARRAY<INT>), x -> x)[5] FROM foq;

SELECT ascii(regexp_extract(s, '', 2)) + filter(CAST(NULL AS ARRAY<INT>), x -> x > 0)[0] FROM foq;

SELECT transform(CAST(NULL AS ARRAY<INT>), x -> x)[0] IS NULL FROM foq;

SELECT if(CAST('x' AS BOOLEAN), array_insert(array_insert(array(1), 1, 2), 1, 3), array(0)) FROM foq;

SELECT if(CAST('x' AS BOOLEAN), array_insert(array_insert(array(1), 1, 2), 1, 3), array(0)) FROM foq WHERE false;

SELECT if(CAST('x' AS BOOLEAN), array(0), array_insert(array_insert(array(1), 0, 2), 1, 3)) FROM foq;

SELECT if(CAST(s AS BOOLEAN), array_insert(array_insert(array(1), 1, 2), 1, 3), array(0)) FROM foq;

SELECT if(CAST('x' AS BOOLEAN), array_insert(array(1), 0, 2), array(0)) FROM foq;
