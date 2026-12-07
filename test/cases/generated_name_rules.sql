-- Generated column names of rewritten or folded expressions (phase 7): each statement's names are compared with Spark's.

-- numeric literals: no sign on an integer or decimal zero, BigDecimal's scientific notation, a DOUBLE keeps -0.0
SELECT CAST(-0.0 AS FLOAT), -0, -0.0D, -1.5D, -0.0, -5, CAST(-0.00 AS DOUBLE);

SELECT CAST(0.0000000001 AS STRING), CAST(0.00000010 AS STRING), 1.5, -2.50, 123.45, 1000000.0, 0.000001;

-- aggregates inside an expression keep DISTINCT and FILTER
SELECT typeof(sum(DISTINCT v)), avg(DISTINCT v) FILTER (WHERE v > 0) FROM VALUES (1), (2) AS t(v);

-- <=>, rint, the shorthand casts (no USER_SPECIFIED_CAST tag: named by the argument), binary literals
SELECT true <=> true, rint(12.3456), int('5'), float(CAST(123.45 AS DECIMAL(5,2))), decimal('1.5'), string(5);

SELECT hex(lpad(unhex('aabb'), 5, X'00')), X'1F';

-- percentile_disc
SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY v), percentile_disc(0.5) WITHIN GROUP (ORDER BY v DESC) FILTER (WHERE v > 1)
FROM VALUES (1), (2), (3) AS t(v);

-- higher-order functions the dialect rewrites
SELECT transform_keys(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> k + 1),
       transform_values(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> v + 1),
       map_filter(map(1, 0, 2, 2, 3, -1), (k, v) -> k > v);

SELECT map_zip_with(map(1, 'a', 2, 'b'), map(1, 'x', 2, 'y'), (k, v1, v2) -> concat(v1, v2)),
       zip_with(array(1, 2), array(3, 4), (x, y) -> x + y);

SELECT array_sort(array(5, 6, 1), (left, right) -> CASE WHEN left < right THEN -1 WHEN left > right THEN 1 ELSE 0 END);

-- a CAST / TRY_CAST to ARRAY / MAP / STRUCT is named by its argument
SELECT CAST(named_struct('a', 1, 'b', 'x') AS STRUCT<a:BIGINT,b:STRING>), CAST(named_struct('a', 1, 'b', 'x') AS STRING),
       CAST(array(1, 2) AS ARRAY<STRING>), CAST(map(1, 2) AS MAP<BIGINT,INT>), CAST(array(array(1)) AS ARRAY<ARRAY<BIGINT>>),
       TRY_CAST(array(1) AS ARRAY<BIGINT>), CAST(1 AS BIGINT);

-- a row constructor is named_struct (CreateStruct without the `struct` alias); struct(...) stays struct
SELECT (a, 2), struct(a, 2) FROM VALUES (1) AS t(a);
