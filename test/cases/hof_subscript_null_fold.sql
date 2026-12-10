-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- A subscript of a constant higher-order function result (transform, filter) with a constant index that is NULL or out
-- of range: without ANSI the item is NULL (DuckDB's binder folds the subscript to NULL over the NULL index; the
-- dialect kept the higher-order argument out of that fold and raised an internal error, nightly seed 9164); under
-- ANSI an index out of range raises INVALID_ARRAY_INDEX.

SELECT transform(array(1), x -> (x, x * 2))[9223372036854775807L].x AS first_field;

SELECT transform(array(1), x -> (x, x * 2))[9223372036854775807L];

SELECT transform(array(1), x -> x * 2)[9223372036854775807L];

SELECT transform(array(1), x -> x * 2)[9223372036854775807];

SELECT transform(array(1), x -> (x, x * 2))[-1];

SELECT transform(array(1), x -> (x, x * 2))[-1].x;

SELECT transform(array(1), x -> x * 2)[NULL];

SELECT transform(array(1), x -> (x, x * 2))[CAST(NULL AS INT)].x;

SELECT filter(array(1, 2), x -> x > 0)[9223372036854775807L];

SELECT filter(array(1, 2), x -> x > 0)[-2147483648];

SELECT transform(array(1, 2), x -> x + 1)[2147483648L];

SELECT transform(array(1, 2), x -> x + 1)[2147483647];

SELECT transform(array(1, 2), x -> x + 1)[1];

SELECT transform(array(1, 2), x -> x + 1)[0];

SELECT transform(array(1), x -> (x, x * 2))[0].x;

SELECT transform(array(1), x -> x * 2)[-1] IS NULL;

SELECT coalesce(transform(array(1), x -> x * 2)[-1], 7);

SELECT transform(array(1), x -> raise_error('boom'))[-1];

SELECT element_at(transform(array(1), x -> x * 2), -2);

SELECT try_element_at(transform(array(1), x -> x * 2), 5);

SELECT transform(array(array(1)), x -> x)[0][-1];

SELECT get(transform(array(1), x -> x * 2), -1);
