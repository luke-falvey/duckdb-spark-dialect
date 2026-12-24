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

-- RANGE offsets: an INT offset (of an INT key) stays `n PRECEDING`, an offset of another type is coerced to the key's
-- and printed signed; the window percentile gets its default frequency; SUBSTR(x FROM p) is substring
SELECT sum(x) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW),
       sum(x) OVER (ORDER BY x RANGE BETWEEN 1L PRECEDING AND 2 FOLLOWING),
       count(x) OVER (ORDER BY x RANGE BETWEEN 1.5 PRECEDING AND CURRENT ROW),
       percentile(x, 0.5) OVER (PARTITION BY x > 1),
       substr('Spark SQL' FROM 5)
FROM VALUES (1), (2) AS t(x);

-- binary values: X 'hex' with a space, the zero-byte pad of lpad / rpad; a DATE plus or minus a day interval is
-- date_add; IS DISTINCT FROM / IS NOT TRUE are Not(EqualNullSafe); TRUE / FALSE IS [NOT] UNKNOWN keep the keyword
SELECT X '1010', bitmap_count(X '1010'), hex(lpad(unhex('aabb'), 5)), hex(rpad(X'aa', 3)),
       DATE '2024-01-31' + INTERVAL '1' DAY, DATE '2024-01-31' - INTERVAL '1' DAY, INTERVAL '2' DAY + DATE '2024-01-31',
       1 IS DISTINCT FROM 2, NULL IS NOT FALSE, true IS NOT UNKNOWN, false IS UNKNOWN, (1 > 0) IS UNKNOWN;

-- PIVOT columns: the value alone for one aggregate (also an aliased one), value_name for several
SELECT * FROM (SELECT y, course, earnings FROM VALUES (2012, 'dotNET', 10000), (2012, 'Java', 20000) AS t(y, course, earnings))
PIVOT (sum(earnings) AS s FOR course IN ('dotNET', 'Java'));

SELECT * FROM (SELECT y, course, earnings FROM VALUES (2012, 'dotNET', 10000), (2012, 'Java', 20000) AS t(y, course, earnings))
PIVOT (sum(earnings), avg(earnings) AS a, count(*), count(earnings) FOR course IN ('dotNET' AS d, 'Java'));

-- correlated subqueries are named by their outer references; a macro taking a subquery argument by the function called
SELECT t.i, (SELECT max(v.s) FROM VALUES (1, 'a') AS v(i, s) WHERE v.i = t.i),
       EXISTS (SELECT 1 FROM VALUES (1) AS d(k) WHERE d.k = t.i), t.i IN (SELECT x.a FROM VALUES (1) AS x(a) WHERE x.a = t.i),
       array_repeat((SELECT 'a'), 2), base64((SELECT 'x'))
FROM VALUES (1), (2) AS t(i);

-- names that depend on the bound types: a RANGE offset against the key's type, lpad of a binary column, a DATE
-- column plus a day interval, a bare CURRENT_DATE / USER that is the function
SELECT sum(k) OVER (ORDER BY k RANGE BETWEEN 1L PRECEDING AND CURRENT ROW),
       sum(k) OVER (ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
FROM VALUES (1L), (2L) AS t(k);

SELECT lpad(b, 4), rpad(b, 3), lpad(s, 3), d + INTERVAL '2' DAY, d - INTERVAL 3 DAYS, t + INTERVAL '2' DAY,
       d + INTERVAL '2' HOUR, typeof(current_date), user = current_user()
FROM VALUES (X'01', 'a', DATE '2020-01-01', TIMESTAMP '2020-01-01 00:00:00') AS t(b, s, d, t);

-- outer references are listed in plan order, duplicates kept; LIKE ALL / ANY; struct with aliases; FILTER on any
-- aggregate; count of several columns; assert_true's default message; IS UNKNOWN kept on literal operands only
SELECT (SELECT max(v.s) FROM VALUES (1, 'a') AS v(i, s) WHERE v.i = t.i AND v.i < t.i + t.j) AS m,
       'abc' LIKE ALL ('a%', '%c'), 'abc' NOT LIKE ANY ('a%', 'z%'), struct(t.i AS x, 2), struct(1 AS y).y,
       (true AND false) IS NOT UNKNOWN, (1 = 1) IS UNKNOWN, assert_true(0 < 1)
FROM VALUES (1, 2) AS t(i, j);

SELECT count(x, y), count(DISTINCT x, y) FILTER (WHERE x > 0), skewness(x) FILTER (WHERE x <> 1),
       percentile(x, 0.5) FILTER (WHERE x > 0), -(127Y), -(1.5D), curdate() = current_date()
FROM VALUES (1, 2), (3, 4) AS t(x, y);

-- array_sort's default comparator and arrays_zip are named as Spark's analyzer builds them; DATE literals complete
-- 'yyyy' and drop what follows the date
SELECT array_sort(array(3, NULL, 1)), arrays_zip(array(1, 2), array(2, 3, 4)), size(arrays_zip(array(1), array(4))),
       DATE '0015', DATE '2024-01-01 BC', TIMESTAMP '2019-01-01	';

-- from_json with a MAP schema is `entries`; window(); a struct field of a column; window percentile_cont; named_struct
-- with computed names; reflect as written; datetime and interval columns; PIVOT on two columns
SELECT from_json('{"a":1}', 'map<string,int>'), window(ts, '10 minutes'), nvl(st.col1, 1),
       percentile_cont(0.25) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY x), named_struct(coalesce('a', 'a'), 1, 'b', 2),
       reflect('java.lang.Math', 'abs', -1), d + i, ts - i, DATE '+0015-01-01'
FROM VALUES (TIMESTAMP '2020-01-01 00:00:00', named_struct('col1', 1), 1, DATE '2020-01-01', INTERVAL '1' HOUR) AS t(ts, st, x, d, i);

SELECT * FROM (SELECT y, course, earnings FROM VALUES (2012, 'dotNET', 10000), (2013, 'Java', 20000) AS t(y, course, earnings))
PIVOT (sum(earnings) FOR (course, y) IN (('dotNET', 2012), ('Java', 2013)));

SELECT sum(1) OVER (ORDER BY k RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW),
       sum(1) OVER (ORDER BY v RANGE BETWEEN '1' PRECEDING AND CURRENT ROW)
FROM VALUES (1, 1D), (2, 2D) AS t(k, v);

-- an inline table's columns are col1, col2, ... where no column list names them: rows without parentheses, an alias
-- without a column list
VALUES (1), 2, 1 + 2;

SELECT * FROM VALUES ('one', 1) AS data;

SELECT data.col2 FROM VALUES ('one', 1), ('two', 2) data;

-- ALL is not reserved: a column or alias named `all`, which a lone GROUP BY / ORDER BY all names before it means ALL;
-- the keyword stays where Spark reads it (SELECT ALL x, UNION ALL, LIKE ALL (...), GROUP BY ALL)
SELECT all, count(*) FROM (SELECT 1 AS all, 2 AS id UNION ALL SELECT 1, 3) GROUP BY all ORDER BY all;

SELECT count(1) FROM VALUES (1), (2), (2) AS t(all) GROUP BY all ORDER BY 1;

SELECT * FROM VALUES ('z', 1), ('y', 2) AS t(c, all) ORDER BY all DESC;

SELECT a AS all, sum(b) FROM VALUES (1, 2), (1, 3) AS t(a, b) GROUP BY all;

SELECT ALL a, b FROM VALUES (2, 1), (1, 2) AS t(a, b) WHERE 'ab' LIKE ALL ('a%', '%b') GROUP BY ALL ORDER BY ALL;

SELECT a, b AS all FROM VALUES (1, 9), (2, 5), (3, 7) AS t(a, b) ORDER BY all;

SELECT a, b AS all FROM VALUES (1, 9), (2, 5), (3, 7) AS t(a, b) UNION SELECT 0, 6 ORDER BY all;

SELECT transform(array(1, 2), all -> all * all), transform(array(1, 2), (all, i) -> all + i);

-- LATERAL (SELECT *) without FROM: the columns of the relations to its left
SELECT * FROM VALUES (0, 1), (1, 2) AS t1(c1, c2), LATERAL (SELECT *);

-- a PIVOT value that is a tuple, matched against a struct column: named as Spark prints the struct
SELECT * FROM (SELECT e, y, s FROM VALUES (1, struct(1, 'a'), 10), (2, struct(2, 'b'), 20) AS t(y, s, e))
PIVOT (sum(e) FOR s IN ((1, 'a'), (2, 'b')));

-- @set spark.sql.session.timeZone=America/Los_Angeles
-- a TIMESTAMP literal is named by its instant shown in the session zone: a DST gap moves forward, a zone or offset
-- of its own converts
SELECT hour(TIMESTAMP '2024-03-10 02:30:00'), TIMESTAMP '2024-07-01 12:30:00+05:30',
       TIMESTAMP '2024-03-10 02:30:00 America/Los_Angeles', CAST(TIMESTAMP '2024-07-01 00:00:00 UTC' AS STRING);
