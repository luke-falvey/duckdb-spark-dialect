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

-- how a call was written (the token at its query location): negative(x) keeps its name, -x is (- x); extract(f FROM x)
-- is not date_part(f, x); a tuple in a lambda is named_struct
SELECT negative(2), -2, negative(v), -v, positive(v), +v, typeof(negative(CAST(1 AS TINYINT))), negative(-1), - -32767
FROM VALUES (1) AS t(v);

SELECT extract(YEAR FROM TIMESTAMP '2019-08-12 01:00:00.123456'), extract(week FROM DATE '2019-08-12'),
       date_part('YEAR', DATE '2019-08-12'), typeof(extract(MONTH FROM INTERVAL '2021-11' YEAR TO MONTH));

SELECT transform(array(1), x -> (x, 2)), transform(array(1), x -> struct(x, 2)), size(transform(array(1), x -> (x, 2)));

-- date arithmetic: date_add / date_sub for a DATE and an integer or NULL; datetime +- interval has no parentheses
SELECT DATE '2001-09-28' + 7, 7 + DATE '2001-09-28', DATE '2001-09-28' - 7, DATE '2001-09-28' + NULL, CAST(NULL AS DATE) + 1;

SELECT DATE '2024-03-10' + INTERVAL '05' HOUR, INTERVAL '05' HOUR + DATE '2024-03-10', DATE '2024-03-31' - INTERVAL '1' MONTH,
       typeof(DATE '2024-03-10' + INTERVAL '5' MONTH), v + INTERVAL '01' HOUR, CAST(v + INTERVAL '01' HOUR AS STRING),
       INTERVAL '1' DAY + INTERVAL '2' DAY, TIMESTAMP_NTZ '2024-03-10 12:00:00' + INTERVAL '1' DAY
FROM VALUES (TIMESTAMP '2024-01-01 00:00:00') AS t(v);

-- predicates written as functions, percentile_disc as a window function, the smallest DAY TO SECOND interval
SELECT isnotnull(1), isnull(1), INTERVAL '-2562047788:00:54.775808' HOUR TO SECOND;

SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY g) FROM VALUES (1, 1) AS t(x, g);

-- @set spark.sql.legacy.allowParameterlessCount=true
SELECT count();

-- a TIMESTAMP literal with an offset or a zone is named by its instant in the session time zone (UTC here); NULL and an
-- interval keep their parentheses
SELECT TIMESTAMP '2024-07-01 12:30:00+05:30', TIMESTAMP '2024-01-01 10:00:00 UTC', CAST('2024-01-01' AS TIMESTAMP),
       INTERVAL '5' MONTH + NULL, NULL - INTERVAL '1' DAY;
