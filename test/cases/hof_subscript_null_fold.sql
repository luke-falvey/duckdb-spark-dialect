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

-- ===== a VOID / NULL-element array (nightly seed 9164 sweep-differential) =====
-- @setup
CREATE TABLE hsn_t (k INT, vc STRING) USING parquet;

-- @setup
INSERT INTO hsn_t VALUES (1, 'ab'), (NULL, NULL), (-3, 'k');

SELECT transform(array(), x -> x)[-1];

SELECT transform(array(), x -> x)[2];

SELECT transform(array(), x -> x)[NULL];

SELECT transform(array(NULL), x -> upper(x))[-1];

SELECT transform(array(NULL), x -> raise_error('boom'))[-1];

SELECT k, transform(array(), x -> x)[-1] || k FROM hsn_t;

SELECT k, startswith(transform(array(NULL), x -> upper(x))[-1] || (~k), substring(vc, -1)) FROM hsn_t;

SELECT k, transform(array(k), x -> x + 1)[-1], transform(array(k), x -> x + 1)[0] FROM hsn_t;

-- concat of a constant higher-order function result with a NULL array: DuckDB's binder folds the call to NULL over the
-- NULL argument, which is Spark's result too (tables fixture seed 9168; an internal error before)
SELECT size(concat(filter(CAST(NULL AS ARRAY<INT>), x -> x = 0), CAST(NULL AS ARRAY<INT>))) AS r;

SELECT concat(filter(CAST(NULL AS ARRAY<INT>), x -> x = 0), CAST(NULL AS ARRAY<INT>)) AS r, concat(CAST(NULL AS ARRAY<INT>), transform(array(1), x -> x + 1)) AS s;

SELECT k, size(concat(filter(CAST(NULL AS ARRAY<INT>), x -> x = 0), CAST(NULL AS ARRAY<INT>))) AS r FROM hsn_t;

SELECT k, concat(transform(array(k), x -> x + 1), CAST(NULL AS ARRAY<INT>)) AS r FROM hsn_t;
