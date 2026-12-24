-- @exact
-- Values that must match Spark digit for digit (regressions of silent wrong results): literal typing, decimal and
-- double rendering, rounding, datetime arithmetic. Floats compare bit for bit, decimals exactly.

-- ===== BigDecimal literals with an exponent: Literal(new java.math.BigDecimal(text)) =====
SELECT typeof(1E2BD), 1E2BD, typeof(1.5E-3BD), 1.5E-3BD, typeof(1E-10BD), 1E-10BD;

SELECT typeof(-1E2BD), -1E2BD, typeof(1E+2BD), 1E+2BD, typeof(.5E1BD), .5E1BD;

SELECT typeof(1.0E2BD), 1.0E2BD, typeof(0.0012E1BD), 0.0012E1BD, typeof(123.0E-28BD), 123.0E-28BD;

SELECT typeof(0E5BD), 0E5BD, typeof(0E-5BD), 0E-5BD, typeof(1e-2BD), 1e-2BD;

SELECT typeof(1E37BD), 1E37BD, typeof(1.20E-36BD), 1.20E-36BD;

SELECT 1E2BD + 1, typeof(1E2BD + 1), 1.5E-3BD * 2, typeof(1.5E-3BD * 2), 1E2BD = 100;

SELECT 1e400BD;

SELECT 1.20E-38BD;

SELECT 1E38BD;

SELECT -1e400BD;

-- ===== DECIMAL -> STRING: Spark's Cast uses BigDecimal.toString() (scientific below 1e-6) without ANSI =====
SELECT CAST(0.5 AS STRING), CAST(-12.50 AS STRING), CAST(0.000001 AS STRING), CAST(CAST(0 AS DECIMAL(6,6)) AS STRING);

SELECT CAST(1E-10BD AS STRING), CAST(CAST(0 AS DECIMAL(10,10)) AS STRING), CAST(0.0000001 AS STRING), CAST(0.00000010 AS STRING);

SELECT CAST(-0.0000001234 AS STRING), CAST(123.0E-28BD AS STRING), CAST(CAST(0 AS DECIMAL(7,7)) AS STRING), CAST(CAST(-0.0000001 AS DECIMAL(38,37)) AS STRING);

SELECT string(0.0000001), CAST(0.0000001 AS VARCHAR(20)), CAST(CAST(12345678901234567890.123456789 AS DECIMAL(38,9)) AS STRING);

SELECT concat('x', 0.0000001), 'x' || 0.0000001, 0.0000001 || 1E-10BD, concat_ws(',', 0.0000001, 1, 0.5), concat('', 0.5);

SELECT format_string('%s', 0.0000001), format_string('%s|%10s|%.3s', CAST(0 AS DECIMAL(10,10)), 0.0000001, 0.0000001), format_string('%s', 0.5);

SELECT to_json(named_struct('a', 0.0000001, 'b', 0.5)), to_json(array(0.00000012)), to_json(map('k', CAST(0 AS DECIMAL(9,9))));

SELECT CAST(array(0.0000001, 0.5) AS STRING), CAST(named_struct('a', 0.0000001) AS STRING), CAST(map(0.0000001, 1E-9BD) AS STRING);

SELECT length(0.0000001), upper(0.0000001), lpad(0.5, 5, '*'), replace(0.0000001, 'E', 'e');

SELECT CAST(v AS STRING), v || '' FROM VALUES (CAST(0.00000001 AS DECIMAL(9,8))), (CAST(-0.5 AS DECIMAL(9,8))), (CAST(NULL AS DECIMAL(9,8))) AS t(v);

-- ===== round / bround of DOUBLE and FLOAT: BigDecimal(Double.toString(x)).setScale(d, HALF_UP | HALF_EVEN) =====
SELECT round(0.285D, 2), round(2.675D, 2), round(2.5D), round(-2.5D), round(0.125D, 2), round(1.45D, 1), round(9.95D, 1);

SELECT bround(2.5D), bround(3.5D), bround(-2.5D), bround(0.125D, 2), bround(0.375D, 2), bround(1.45D, 1), bround(2.675D, 2);

SELECT round(-0.4D), round(-0.0D), bround(-0.5D), round(-0.004D, 2), round(0.0D, 2), bround(-0.0D, 1);

SELECT round(1234.5678D, -2), round(1250D, -2), bround(1250D, -2), round(1.7976931348623157E308D, -308), round(1e300D, -400), round(1e-300D, 400);

SELECT round(CAST('NaN' AS DOUBLE), 2), round(CAST('Infinity' AS DOUBLE)), round(CAST('-Infinity' AS DOUBLE), -1), bround(CAST('NaN' AS DOUBLE)), round(CAST('NaN' AS FLOAT), 1);

SELECT round(CAST(1.1 AS FLOAT), 1), round(CAST(2.675 AS FLOAT), 2), bround(CAST(0.125 AS FLOAT), 2), typeof(round(CAST(1.1 AS FLOAT), 1)), round(CAST(-0.4 AS FLOAT)), round(CAST(3.4028235E38 AS FLOAT), -38);

SELECT round(5.0E-324D, 323), round(4.9E-324D, 324), round(0.1D + 0.2D, 16), round(1.0E16D + 2D, -1), round('2.5'), round(NULL);

SELECT round(v, 1), bround(v, 0), round(v, -1) FROM VALUES (0.05D), (-0.05D), (1.45D), (2.5D), (15D), (CAST(NULL AS DOUBLE)) AS t(v);

-- a seeded sweep of 10,000 doubles and floats: hash() of the results fingerprints them bit for bit
SELECT count(*), sum(hash(round(v, 0))), sum(hash(round(v, 2))), sum(hash(round(v, 3))), sum(hash(round(v, -1))), sum(hash(bround(v, 0))), sum(hash(bround(v, 2))), sum(hash(round(f, 2))), sum(hash(bround(f, 1))), sum(hash(round(t, 3))), sum(hash(bround(t, 3))), sum(hash(round(g, 310))), sum(hash(cbrt(v))), sum(hash(cbrt(g))) FROM (SELECT CAST(hash(id) AS DOUBLE) / 1000D AS v, CAST(CAST(hash(id, 7) AS DOUBLE) / 100000D AS FLOAT) AS f, (id - 5000) * 0.0005D AS t, CAST(hash(id, 11) AS DOUBLE) * 1.0E-310D AS g FROM range(10000));

-- ===== atan2 adds 0.0 to both arguments: -0.0 is 0.0 =====
SELECT atan2(0, -0.0D), atan2(-0.0D, -1), atan2(0.0D, 0.0D), atan2(-0.0D, -0.0D), atan2(0, -1), atan2(1, 0), atan2(NULL, 1);

-- ===== cbrt is fdlibm's (Java's StrictMath.cbrt) =====
SELECT cbrt(27.0), cbrt(-8), cbrt(0.001D), cbrt(-0.0D), cbrt(1000D), cbrt(5E-324D), cbrt(CAST('-Infinity' AS DOUBLE)), cbrt('64');

-- ===== Double.toString keeps two digits where one suffices: 4.9E-324, 1.4E-45 (Java 17 and 21 agree on these) =====
SELECT CAST(4.9E-324D AS STRING), CAST(-4.9E-324D AS STRING), CAST(CAST(1.4E-45 AS FLOAT) AS STRING), CAST(CAST(2.8E-45 AS FLOAT) AS STRING), CAST(2E-322D AS STRING);

-- ===== DATE +/- INTERVAL: a day / year-month interval gives a DATE, a day-time interval with a time part a TIMESTAMP =====
SELECT typeof(DATE'2024-03-10' + INTERVAL '3' HOUR), DATE'2024-03-10' + INTERVAL '3' HOUR, DATE'2024-03-10' + INTERVAL '25' HOUR, DATE'2024-03-10' - INTERVAL '1' HOUR;

SELECT INTERVAL '3' HOUR + DATE'2024-03-10', DATE'2024-11-03' + INTERVAL '1 02:30' DAY TO MINUTE, DATE'2024-03-10' - INTERVAL '0 00:00:00.000001' DAY TO SECOND, DATE'2024-03-10' + INTERVAL 1 DAY 2 HOURS;

SELECT typeof(DATE'2024-03-10' + INTERVAL '1' DAY), DATE'2024-03-10' + INTERVAL '1' DAY, DATE'2024-03-10' - INTERVAL '2' DAY, INTERVAL '1' DAY + DATE'2024-03-10';

SELECT typeof(DATE'2024-01-31' + INTERVAL '1' MONTH), DATE'2024-01-31' + INTERVAL '1' MONTH, DATE'2024-03-31' - INTERVAL '1-1' YEAR TO MONTH, DATE'2024-02-29' + INTERVAL '1' YEAR;

SELECT d + INTERVAL '2' HOUR, d - INTERVAL '1' DAY, d + INTERVAL '1' MONTH FROM VALUES (DATE'2024-03-10'), (CAST(NULL AS DATE)) AS t(d);

SELECT d + i FROM VALUES (DATE'2024-03-10', INTERVAL '1' DAY), (DATE'2024-01-31', INTERVAL '3' DAY) AS t(d, i);

-- a non-constant interval's Spark type is unknown: DATE + a day-time interval column with a time part raises instead of
-- giving Spark's TIMESTAMP (an expected failure)
SELECT d + i FROM VALUES (DATE'2024-03-10', INTERVAL '1' HOUR) AS t(d, i);

-- the session time zone: whole days move the local date, the rest is elapsed time (DST starts 2024-03-10, ends 2024-11-03)
-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT DATE'2024-03-10' + INTERVAL '3' HOUR, DATE'2024-03-10' + INTERVAL '25' HOUR, DATE'2024-03-11' - INTERVAL '23' HOUR, INTERVAL '3' HOUR + DATE'2024-03-10';

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT CAST(DATE'2024-03-10' + INTERVAL '3' HOUR AS STRING), CAST(DATE'2024-11-03' + INTERVAL '2' HOUR AS STRING), CAST(DATE'2024-11-03' + INTERVAL '1 02:30' DAY TO MINUTE AS STRING), CAST(DATE'2024-11-04' - INTERVAL '22' HOUR AS STRING);

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT typeof(DATE'2024-03-10' + INTERVAL '1' DAY), DATE'2024-03-10' + INTERVAL '1' DAY, DATE'2024-03-10' + INTERVAL '1' MONTH;

-- ===== unary minus wraps and keeps the type without ANSI =====
SELECT -v, typeof(-v), negative(v) FROM VALUES (CAST(-128 AS TINYINT)), (CAST(-127 AS TINYINT)), (CAST(NULL AS TINYINT)) AS t(v);

SELECT -v, typeof(-v), negative(v) FROM VALUES (CAST(-32768 AS SMALLINT)), (CAST(5 AS SMALLINT)) AS t(v);

SELECT -(CAST(-128 AS TINYINT)), typeof(-(CAST(-128 AS TINYINT))), -(-128Y), - CAST(-32768 AS SMALLINT), -(-2147483648), -(-9223372036854775808L);

-- ===== INSERT: Spark's ANSI store assignment (truncation toward zero, overflow raises) whatever ansi.enabled says =====
-- @setup
CREATE TABLE ins_i (a INT) USING parquet;

-- @setup
CREATE TABLE ins_ti (a TINYINT, b SMALLINT) USING parquet;

-- @setup
CREATE TABLE ins_d (a DECIMAL(2,1), b DECIMAL(4,1)) USING parquet;

-- @setup
CREATE TABLE ins_f (a FLOAT, s STRING) USING parquet;

-- @setup
CREATE TABLE ins_p (a INT, k INT) USING parquet PARTITIONED BY (k);

INSERT INTO ins_i VALUES (1.5), (-1.5), (2.5E0), (NULL);

INSERT INTO ins_i SELECT -2.7D;

INSERT INTO ins_i SELECT x FROM VALUES (1.5D), (-2.7D), (CAST(9.99 AS DECIMAL(10,2))) AS t(x);

INSERT INTO ins_i (a) VALUES (4.7);

SELECT a FROM ins_i ORDER BY a;

INSERT INTO ins_i VALUES (3000000000);

INSERT INTO ins_i SELECT x FROM VALUES (3000000000L) AS t(x);

INSERT INTO ins_i VALUES (CAST('NaN' AS DOUBLE));

INSERT INTO ins_i VALUES (CAST('Infinity' AS DOUBLE));

INSERT INTO ins_i SELECT x FROM VALUES (-1E10D) AS t(x);

INSERT INTO ins_i VALUES ('7');

INSERT INTO ins_i VALUES (true);

INSERT INTO ins_i SELECT DATE'2020-01-01';

INSERT INTO ins_ti VALUES (127.9, 9.99), (-128.9, -32768.5);

SELECT a, b FROM ins_ti ORDER BY a;

INSERT INTO ins_ti VALUES (128, 1);

INSERT INTO ins_ti VALUES (-129, 1);

INSERT INTO ins_ti VALUES (1, 32768);

INSERT INTO ins_d VALUES (1.25, 1.25), (-1.25, -999.94);

INSERT INTO ins_d VALUES (CAST(0.05 AS DECIMAL(3,2)), 1);

INSERT INTO ins_d VALUES (1, 999.95);

SELECT a, b FROM ins_d ORDER BY a;

INSERT INTO ins_d SELECT 1, CAST(1234.5 AS DECIMAL(5,1));

INSERT INTO ins_d VALUES (10, 1);

INSERT INTO ins_f VALUES (1E300D, 1.5);

INSERT INTO ins_f VALUES (-1E300D, 0.0000001);

INSERT INTO ins_f VALUES (CAST('NaN' AS DOUBLE), true);

INSERT INTO ins_f VALUES (1.5D, DATE'2020-01-02');

INSERT INTO ins_f SELECT 2.5D, x FROM VALUES (CAST(0 AS DECIMAL(10,10))) AS t(x);

SELECT a, s FROM ins_f ORDER BY s;

INSERT INTO ins_p VALUES (2.5, 4.9), (-2.5, -4.9);

SELECT a, k FROM ins_p ORDER BY k;

INSERT INTO ins_p VALUES (1, 3000000000);

CREATE TABLE ins_c USING parquet AS SELECT 1.5 AS a, 3000000000 AS b, 1.5D AS d;

SELECT typeof(a), a, typeof(b), b, typeof(d), d FROM ins_c;

-- ===== from_json: Spark's JacksonParser converts a value only from the JSON token kinds its type accepts =====
SELECT from_json('{"a":"1"}', 'a INT'), from_json('{"a":1.5}', 'a INT'), from_json('{"a":1.0}', 'a INT'), from_json('{"a":1e2}', 'a INT'), from_json('{"a":true}', 'a INT'), from_json('{"a":[1]}', 'a INT'), from_json('{"a":3000000000}', 'a INT');

SELECT from_json('{"a":300}', 'a TINYINT'), from_json('{"a":200}', 'a TINYINT'), from_json('{"a":-129}', 'a TINYINT'), from_json('{"a":40000}', 'a SMALLINT'), from_json('{"a":9223372036854775808}', 'a BIGINT'), from_json('{"a":-0}', 'a INT'), from_json('{"a":"1"}', 'a BIGINT');

SELECT from_json('{"a":1}', 'a DOUBLE'), from_json('{"a":"NaN"}', 'a DOUBLE'), from_json('{"a":"1.5"}', 'a DOUBLE'), from_json('{"a":"-INF"}', 'a DOUBLE'), from_json('{"a":"+Infinity"}', 'a FLOAT'), from_json('{"a":NaN}', 'a DOUBLE'), from_json('{"a":"inf"}', 'a DOUBLE');

SELECT from_json('{"a":1.5}', 'a DECIMAL(5,2)'), from_json('{"a":"1.5"}', 'a DECIMAL(5,2)'), from_json('{"a":1.255}', 'a DECIMAL(5,2)'), from_json('{"a":"1e2"}', 'a DECIMAL(5,2)'), from_json('{"a":12345.6}', 'a DECIMAL(5,2)'), from_json('{"a":"abc"}', 'a DECIMAL(5,2)'), from_json('{"a":true}', 'a DECIMAL(5,2)');

SELECT from_json('{"a":1}', 'a BOOLEAN'), from_json('{"a":"true"}', 'a BOOLEAN'), from_json('{"a":false}', 'a BOOLEAN'), from_json('{"a":1}', 'a BINARY'), from_json('{"a":10}', 'a DATE'), from_json('{"a":"2020-01-02"}', 'a DATE');

SELECT from_json('{"a":{"b":1}}', 'a STRING'), from_json('{"a":1.50}', 'a STRING'), from_json('{"a":1e2}', 'a STRING'), from_json('{"a":[1, "x\\"y", null]}', 'a STRING'), from_json('{"a":true}', 'a STRING'), from_json('{"a":"\\u0041"}', 'a STRING');

SELECT from_json('{"a":1, "b":"x"}', 'a INT, b INT'), from_json('{"a":{"x":"1", "y":2}}', 'a STRUCT<x:INT, y:INT>'), from_json('{"a":[1,"2",3]}', 'a ARRAY<INT>'), from_json('{"a":{"x":1,"y":"z"}}', 'a MAP<STRING,INT>');

SELECT from_json('{"a":1', 'a INT, b INT'), from_json('garbage', 'a INT'), from_json('[1,2]', 'a INT'), from_json('', 'a INT'), from_json(NULL, 'a INT'), from_json('null', 'a INT'), from_json('{"a":1,}', 'a INT');

SELECT from_json('{"A":1}', 'a INT'), from_json('{"a":1,"a":2}', 'a INT'), from_json('{"a":1} trailing', 'a INT'), from_json('{''a'':1}', 'a INT'), from_json('{a:1}', 'a INT'), from_json('{"a":01}', 'a INT');

SELECT from_json('[1,"2",3]', 'ARRAY<INT>'), from_json('[1,2]', 'ARRAY<INT>'), from_json('{"x":1,"y":1.5}', 'MAP<STRING,INT>'), from_json('{"x":1}', 'MAP<STRING,INT>'), from_json('garbage', 'ARRAY<INT>');

-- ===== sum of an untyped NULL column: Spark's implicit cast to DOUBLE (ANSI mode raised an internal error) =====
SELECT sum(col), typeof(sum(col)), avg(col), try_sum(col), typeof(try_sum(col)) FROM VALUES (NULL), (NULL) AS tab(col);

SELECT sum(col) OVER (), typeof(sum(col) OVER ()) FROM VALUES (NULL), (NULL) AS tab(col);

SELECT sum(NULL), typeof(sum(NULL)), sum(x), typeof(sum(x)) FROM VALUES (1), (NULL) AS t(x);

-- ===== DATE / TIMESTAMP literals: Spark's stringToDate / stringToTimestamp forms =====
SELECT date'0015', date'2015-3', date'+0015', date'2015-03-1', date'2015-03-18 x', date'2015-03-18T', date' 2015-03-18 ', date '2015-03-18T12:00';

SELECT date'-0001-1-28', date'999999-03-18', date'0000-01-01', CAST(date'999999-03-18' AS STRING), CAST(date'-0001-1-28' AS STRING);

SELECT timestamp'2015', timestamp'2015-03', timestamp'2015-03-18 12', timestamp'2015-03-18 12:03:17Z', timestamp'2015-03-18 12:03:17 UTC', timestamp'+002015-01-01';

SELECT timestamp'-000001', timestamp'2015-03-18 12:03:17.1234567', timestamp'2015-03-18 12:03:17.9999999', timestamp'2015-03-18T12:03:17.123+01:00', CAST(timestamp'-000001' AS STRING);

SELECT typeof(date'0015'), typeof(timestamp'2015'), date'2015-3' + 1, timestamp'2015-03-18 12' + INTERVAL '1' HOUR;

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT timestamp'2015-03-18 12:03:17Z', timestamp'2015-03-18 12', CAST(timestamp'2015-03-18T12:03:17+01:00' AS STRING);

SELECT date'2015-13-01';

SELECT date'2015-02-30';

SELECT timestamp'2015-03-18 25:00:00';

SELECT date'-15';

SELECT date'';

SELECT timestamp'2015-03-18T';

-- ===== decimal overflow of / * + - is NULL without ANSI =====
SELECT 12345678901234567890123456789012345678BD / 0.1BD, CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) * 10BD, CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) + CAST(1 AS DECIMAL(10,0));

SELECT get(array(1, 2, 3), 3), array(1, 2, 3)[3], element_at(array(1, 2, 3), 4);

SELECT CAST(1.5 AS DECIMAL(38,10)) + CAST(1 AS DECIMAL(38,0)), typeof(CAST(1.5 AS DECIMAL(38,10)) + CAST(1 AS DECIMAL(38,0))), CAST(0.0000005 AS DECIMAL(38,10)) - CAST(1 AS DECIMAL(38,0)), CAST(-0.0000015 AS DECIMAL(38,10)) + CAST(0 AS DECIMAL(38,0)), CAST(1234567890123456789012345678901.0000004 AS DECIMAL(38,7)) - CAST(-1 AS DECIMAL(38,0));

-- ===== x [NOT] IN (subquery) is an existence join in Spark: never NULL (a NULL literal x stays NULL) =====
SELECT 1 IN (SELECT NULL), 1 NOT IN (SELECT NULL), 2 NOT IN (1, NULL), 2 IN (1, NULL);

SELECT a, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), a NOT IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

SELECT a, a IN (SELECT x FROM VALUES (1) AS s(x) WHERE x > 5), a NOT IN (SELECT x FROM VALUES (1) AS s(x) WHERE x > 5) FROM VALUES (1), (NULL) AS t(a) ORDER BY a NULLS FIRST;

SELECT NULL NOT IN (SELECT x FROM VALUES (1) AS s(x) WHERE x > 5), NULL IN (SELECT x FROM VALUES (1) AS s(x) WHERE x > 5);

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE a NOT IN (SELECT x FROM VALUES (1) AS s(x)) ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) OR a = 2 ORDER BY a;

SELECT a, CASE WHEN a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) THEN 'in' ELSE 'out' END, coalesce(CAST(a NOT IN (SELECT x FROM VALUES (3) AS s(x)) AS STRING), 'null') FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

SELECT a, EXISTS (SELECT 1 FROM VALUES (1) AS s(x) WHERE s.x = t.a) FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

-- ===== timestampadd / timestampdiff: unquoted unit; diff counts complete wall clock units, toward zero =====
SELECT timestampadd(day, 1, timestamp'2024-01-31 10:00'), timestampadd(MONTH, 1, timestamp'2024-01-31 10:00'), timestampadd(year, 1, date'2024-02-29'), timestampadd(Quarter, 1, '2024-01-31'), timestampadd(week, -2, date'2024-01-01');

SELECT timestampadd(hour, 25, timestamp'2024-03-09 12:00'), timestampadd(minute, 61, date'2024-01-01'), timestampadd(second, -1, timestamp'2024-01-01'), timestampadd(millisecond, 1500, timestamp'2024-01-01'), timestampadd(microsecond, 7, timestamp'2024-01-01'), timestampadd(dayofyear, 3, date'2024-01-01');

SELECT typeof(timestampadd(day, 1, date'2024-01-01')), typeof(timestampadd(hour, 1, '2024-01-01')), typeof(timestampdiff(day, date'2024-01-01', date'2024-01-02')), timestampadd(week, '2', date'2024-01-01'), timestampadd(day, 1.9, date'2024-01-01'), timestampadd(day, 3000000000L - 2999999999L, date'2024-01-01');

SELECT timestampadd(day, NULL, date'2024-01-01'), timestampadd(day, 1, CAST(NULL AS TIMESTAMP)), timestampadd(day, 1, 'x'), timestampdiff(day, NULL, date'2024-01-01');

SELECT timestampdiff(MICROSECOND, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(millisecond, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(second, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(minute, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(hour, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999');

SELECT timestampdiff(day, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(week, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(month, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(quarter, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999'), timestampdiff(year, timestamp'2024-01-31 10:00', timestamp'2024-03-30 09:59:59.999999');

SELECT timestampdiff(MICROSECOND, timestamp'2024-03-30 09:59:59.999999', timestamp'2024-01-31 10:00'), timestampdiff(second, timestamp'2024-03-30 09:59:59.999999', timestamp'2024-01-31 10:00'), timestampdiff(day, timestamp'2024-03-30 09:59:59.999999', timestamp'2024-01-31 10:00'), timestampdiff(month, timestamp'2024-03-30 09:59:59.999999', timestamp'2024-01-31 10:00'), timestampdiff(week, timestamp'2024-03-30 09:59:59.999999', timestamp'2024-01-31 10:00');

SELECT timestampdiff(month, date'2024-01-31', date'2024-02-29'), timestampdiff(week, date'2024-01-01', date'2024-01-07'), timestampdiff(day, timestamp'2024-01-01 12:00', timestamp'2024-01-02 11:30'), timestampdiff(year, date'2023-02-28', date'2024-02-28'), timestampdiff(month, '2024-01-15', timestamp'2024-02-15 00:00:00');

SELECT a, b, timestampdiff(day, a, b), timestampdiff(month, a, b), timestampadd(month, 1, a) FROM VALUES (timestamp'2024-01-31 10:00', timestamp'2024-02-29 10:00'), (timestamp'2024-05-31 23:59:59', timestamp'2020-02-29 00:00:00') AS t(a, b);

SELECT dateadd(day, 2, date'2024-01-01'), date_add(hour, 2, date'2024-01-01'), datediff(year, date'2023-02-28', date'2024-02-28'), date_diff(day, date'2024-01-03', date'2024-01-01'), typeof(dateadd(day, 1, date'2024-01-01')), typeof(datediff(day, date'2024-01-01', date'2024-01-03'));

SELECT dateadd(date'2024-01-01', 2), date_add(date'2024-01-01', 2), datediff(date'2024-01-03', date'2024-01-01'), date_diff(date'2024-01-03', date'2024-01-01'), typeof(date_add(date'2024-01-01', 2)), typeof(datediff(date'2024-01-03', date'2024-01-01'));

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT CAST(timestampadd(hour, 24, timestamp'2024-03-09 12:00') AS STRING), CAST(timestampadd(minute, 120, timestamp'2024-03-10 01:00') AS STRING), CAST(timestampadd(hour, 1, timestamp'2024-11-03 01:30') AS STRING), CAST(timestampadd(day, 1, timestamp'2024-03-09 02:30') AS STRING), CAST(timestampadd(month, 1, timestamp'2024-02-10 02:30') AS STRING), CAST(timestampadd(hour, -1, timestamp'2024-03-10 03:30') AS STRING);

-- @set spark.sql.session.timeZone=America/Los_Angeles
SELECT timestampdiff(hour, timestamp'2024-03-09 12:00', timestamp'2024-03-10 12:00'), timestampdiff(second, timestamp'2024-03-10 01:00', timestamp'2024-03-10 03:00'), timestampdiff(minute, timestamp'2024-11-03 00:30', timestamp'2024-11-03 02:30'), timestampdiff(day, timestamp'2024-03-09 12:00', timestamp'2024-03-10 11:59');

SELECT timestampadd(day, 2147483647, timestamp'2024-01-01');

SELECT timestampadd(year, 300000, date'2024-01-01');

SELECT timestampadd(second, 9223372036854775807, timestamp'2024-01-01');

SELECT timestampdiff(dayofyear, date'2024-01-01', date'2024-01-03');

SELECT timestampadd('day', 1, date'2024-01-01');

SELECT timestampdiff('DAY', date'2024-01-01', date'2024-01-03');

SELECT timestampadd(days, 1, date'2024-01-01');

SELECT timestampadd(nanosecond, 1, date'2024-01-01');

SELECT timestampdiff(day, 1, 2);

-- ===== make_interval: INT parts and DECIMAL(18,6) seconds; overflow is NULL without ANSI =====
SELECT typeof(make_interval(1)), make_interval(1, 2, 3, 4, 5, 6, 7.008009) IS NULL, make_interval() IS NULL, make_interval(NULL) IS NULL, make_interval(0, 0, 0, 0, 0, 0, NULL) IS NULL, CAST(timestamp'2020-01-31' + make_interval(1, 2) AS STRING), CAST(timestamp'2020-01-31' + make_interval(0, 0, 1, 2) AS STRING), CAST(timestamp'2020-01-31' + make_interval(-1, -2, 0, -3) AS STRING);

SELECT make_interval(2147483647, 1) IS NULL, make_interval(178956970, 8) IS NULL, make_interval(0, 0, 0, 0, 0, 0, 1e20) IS NULL, make_interval(0, 0, 0, 0, 2562047788, 0) IS NULL, make_interval(0, 0, 0, 0, 2562047787, 0) IS NULL;

SELECT timestampadd(hour, 1, timestamp'2024-01-01') + make_interval(0, 0, 0, 0, 1000000000) > timestamp'2024-01-01', date'2020-01-31' + make_interval(1, 2, 3, 4) , timestamp'2020-01-31 00:00' + make_interval(1, 2, 3, 4, 5, 6, 7.008009), timestamp'2020-01-31 00:00' + make_interval(0, 0, 0, 0, 0, 0, 1.1234567), timestamp'2020-01-31 00:00' + make_interval('1', '1.5');

-- ===== raise_error: a run-time error without an error class =====
SELECT typeof(raise_error('x'));

SELECT raise_error('boom');

SELECT raise_error(1);

SELECT raise_error(NULL);

SELECT raise_error('a', 'b');

SELECT a, CASE WHEN a > 5 THEN raise_error('too big') ELSE a END FROM VALUES (1), (2) AS t(a);

-- ===== NOT above AND / OR / NOT around an IN subquery (Spark pushes NOT down first); multi-column IN with a NULL =====
SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT (NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)))) ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) OR a > 5) ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT (a NOT IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) AND a > 0) ORDER BY a;

SELECT a, NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) OR false), NOT (NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)))), CASE WHEN NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) AND true) THEN 'y' ELSE 'n' END FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

SELECT (1, NULL) IN (SELECT 1, 1), (1, NULL) NOT IN (SELECT 1, 1), (1, NULL) NOT IN (SELECT 2, 2);

-- ===== x = true is x and x = false is NOT x (BooleanSimplification): an IN below is null-aware; <=> is not simplified =====
SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) = true ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT (a IN (SELECT x FROM VALUES (1) AS s(x))) = true ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) = false ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1) AS s(x))) = false ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE true = (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE NOT ((a IN (SELECT x FROM VALUES (1) AS s(x))) <=> true) ORDER BY a NULLS FIRST;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1) AS s(x))) <=> false ORDER BY a NULLS FIRST;

SELECT a, (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) = true, NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) = true, (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) = false FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

SELECT a, NOT (a IN (SELECT x FROM VALUES (1) AS s(x))) = true, (a IN (SELECT x FROM VALUES (1) AS s(x))) = false, (a IN (SELECT x FROM VALUES (1) AS s(x))) <=> false, (NOT (a IN (SELECT x FROM VALUES (1) AS s(x)))) = true FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

-- ===== x != true is NOT x and x != false is x (BooleanSimplification), also with the literal on the left =====
SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1) AS s(x))) != true ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1) AS s(x))) <> false ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1) AS s(x))) != false ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE true != (a IN (SELECT x FROM VALUES (1) AS s(x))) ORDER BY a;

SELECT a FROM VALUES (1), (2), (NULL) AS t(a) WHERE (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) != true ORDER BY a;

SELECT a, (a IN (SELECT x FROM VALUES (1) AS s(x))) != true, (a IN (SELECT x FROM VALUES (1) AS s(x))) <> false, (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x))) != true FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

-- ===== Spark folds a CASE / IF whose branch is certain (WHEN true, equal branches) before it rewrites the subquery:
-- the IN then becomes the null-aware Not(InSubquery); the dialect keeps the CASE and evaluates the IN as an existence =====
-- @xfail in-subquery-case-collapse Spark's SimplifyConditionals removes CASE WHEN true / IF(true, ...) / equal branches around an IN subquery before RewritePredicateSubquery, so NOT over it is null-aware; the dialect evaluates the IN inside the CASE (false for no match) and NOT gives true
SELECT a, NOT CASE WHEN true THEN a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) END, NOT IF(true, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), false), NOT CASE WHEN a > 0 THEN a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) ELSE a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) END FROM VALUES (1), (2), (NULL) AS t(a) ORDER BY a NULLS FIRST;

-- ===== an IN subquery over grouping columns in the select list of an aggregate: Spark 3.5's planner fails
-- (IllegalStateException: Couldn't find exists#..) when the query runs; HAVING, max(a) IN and grouping by it work =====
SELECT a, NOT (a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) OR a > 5) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a;

SELECT a, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a;

SELECT count(*), 1 IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a);

SELECT a, count(*) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a HAVING a IN (SELECT x FROM VALUES (1), (NULL) AS s(x));

SELECT a, max(a) IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a ORDER BY a NULLS FIRST;

SELECT a, count(*), a IN (SELECT x FROM VALUES (1) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a HAVING count(*) > 0;

SELECT a, a IN (SELECT x FROM VALUES (1) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a HAVING a > 0;

SELECT a, a IN (SELECT x FROM VALUES (1) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a HAVING a IN (SELECT x FROM VALUES (1) AS s(x));

SELECT a, max(a) IN (SELECT x FROM VALUES (1) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a HAVING count(*) > 0 ORDER BY a NULLS FIRST;

SELECT a, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) ORDER BY a NULLS FIRST;

-- two IN subqueries: Spark plans them when one of them is over an aggregate, and fails when none is
SELECT a, max(a) IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a;

SELECT a, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), max(a) IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a;

SELECT a, max(a) IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), min(a) IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a ORDER BY a NULLS FIRST;

SELECT a, a IN (SELECT x FROM VALUES (1), (NULL) AS s(x)), a + 1 IN (SELECT x FROM VALUES (1), (NULL) AS s(x)) FROM VALUES (1), (2), (NULL) AS t(a) GROUP BY a;

-- ===== from_json modes: FAILFAST raises on a malformed record, DROPMALFORMED is rejected, _corrupt_record =====
SELECT from_json('{"a":1', 'a INT', map('mode', 'FAILFAST'));

SELECT from_json('garbage', 'a INT', map('mode', 'failfast'));

SELECT from_json('{"a":"x"}', 'a INT', map('mode', 'FAILFAST'));

SELECT from_json('{"a":[1, "x"]}', 'a ARRAY<INT>', map('mode', 'FAILFAST'));

SELECT from_json('[1,2]', 'a INT', map('mode', 'FAILFAST'));

SELECT from_json('', 'a INT', map('mode', 'FAILFAST')), from_json('{"a":1} x', 'a INT', map('mode', 'FAILFAST')), from_json('{"a":1}{"a":2}', 'a INT', map('mode', 'FAILFAST')), from_json('{"a":1}', 'a INT', map('mode', 'bogus')), from_json('garbage', 'a INT', map('mode', 'bogus'));

SELECT j, from_json(j, 'a INT', map('mode', 'FAILFAST')) FROM VALUES ('{"a":1}'), ('{"a":2}'), (NULL) AS t(j) ORDER BY j;

SELECT from_json('{"a":1}', 'a INT', map('mode', 'DROPMALFORMED'));

SELECT from_json('garbage', 'a INT, _corrupt_record STRING'), from_json('{"a":1}', 'a INT, _corrupt_record STRING'), from_json('{"a":1,"_corrupt_record":"zz"}', 'a INT, _corrupt_record STRING');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING'), from_json('[1,2]', 'a INT, _corrupt_record STRING');

SELECT from_json('garbage', 'a INT, bad STRING', map('columnNameOfCorruptRecord', 'bad')), from_json('garbage', 'a INT, bad STRING');

-- ===== timestampadd's quantity is an INT parameter (a BIGINT wraps) =====
SELECT timestampadd(SECOND, 3000000000, timestamp'2024-01-01'), timestampadd(MICROSECOND, 9223372036854775807, timestamp'2024-01-01'), timestampadd(day, 1.9, date'2024-01-01'), timestampadd(day, '2', date'2024-01-01');

-- ===== an interval literal cannot mix year-month and day-time fields =====
SELECT INTERVAL 1 MONTH 2 HOURS;

SELECT INTERVAL 1 YEAR 2 MONTHS, INTERVAL 1 DAY 2 HOURS 3 MINUTES;

-- ===== CAST(string AS INTERVAL): Spark's stringToInterval (CalendarInterval), NULL where it does not parse =====
SELECT CAST('interval 3 month 1 hour' AS INTERVAL), CAST('INTERVAL 1 day' AS INTERVAL), CAST('+1 second' AS INTERVAL), CAST('-  1 second' AS INTERVAL), CAST('  1  day   2   hour ' AS INTERVAL);

SELECT CAST('1 hour 1 day' AS INTERVAL), CAST('1 day 2 days' AS INTERVAL), CAST('-1 day -2 hour' AS INTERVAL), CAST('- 1 day 2 hour' AS INTERVAL), CAST('2 weeks' AS INTERVAL), CAST('1 millisecond 1 microsecond' AS INTERVAL);

SELECT CAST('1.5 seconds' AS INTERVAL), CAST('1.9999999 second' AS INTERVAL), CAST('-1.9999999 second' AS INTERVAL), CAST('.5 second' AS INTERVAL), CAST('-. second' AS INTERVAL), CAST('5. second' AS INTERVAL);

SELECT CAST('1.5 days' AS INTERVAL), CAST('1.1234567891 second' AS INTERVAL), CAST('. second' AS INTERVAL), CAST('1 dayss' AS INTERVAL), CAST('1 mins' AS INTERVAL), CAST('1day' AS INTERVAL), CAST('interval' AS INTERVAL), CAST('' AS INTERVAL);

SELECT CAST('1 day 2:03:04' AS INTERVAL), CAST('10-11' AS INTERVAL), CAST('1' AS INTERVAL), CAST('1 2 day' AS INTERVAL), CAST('+-1 day' AS INTERVAL), CAST(NULL AS INTERVAL);

SELECT CAST('2147483648 months' AS INTERVAL), CAST('-2147483649 days' AS INTERVAL), CAST('178956971 years' AS INTERVAL), CAST('-9223372036854775808 microseconds' AS INTERVAL), CAST('106751991 days' AS INTERVAL), CAST('2562047789 hours' AS INTERVAL);

SELECT x, CAST(x AS INTERVAL), TRY_CAST(x AS INTERVAL) FROM VALUES ('1 day'), ('garbage'), ('interval -2 months 3 days'), (NULL) AS t(x) ORDER BY x;

-- ===== nested values convert leaf by leaf with Spark's rules (truncation, not rounding) =====
SELECT CAST(array(1.9D, -1.9D) AS ARRAY<INT>), CAST(map('k', 9.99) AS MAP<STRING, SMALLINT>), CAST(named_struct('p', 1.9) AS STRUCT<x: INT>), CAST(array(array(1.5D), NULL, array()) AS ARRAY<ARRAY<INT>>);

SELECT x, CAST(x AS ARRAY<INT>) FROM VALUES (array(2.7D)), (NULL), (array(-0.5D, 3.9D)) AS t(x) ORDER BY x[0] NULLS FIRST;

-- @setup
CREATE TABLE nested_sa (a ARRAY<INT>, s STRUCT<x: INT>, m MAP<STRING, SMALLINT>) USING parquet;

INSERT INTO nested_sa VALUES (array(1.9D, -1.9D), named_struct('p', 1.9), map('k', 9.99));

INSERT INTO nested_sa SELECT array(2.9D), named_struct('x', -2.9), map('k', 99.9);

INSERT INTO nested_sa SELECT array(3000000000L), NULL, NULL;

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO nested_sa SELECT array(3000000000L, 2.5D), named_struct('p', '7'), map('k', 7.7D);

SELECT a, s, m FROM nested_sa ORDER BY a[0];

-- ===== CalendarInterval: rendering, nesting, ordering; interval arithmetic overflow =====
SELECT CAST(make_interval(1, 2, 3, 4, 5, 6, 7.008009) AS STRING), CAST(make_interval() AS STRING), CAST(make_interval(-1, -2, 0, -3, -5, 0, -1.5) AS STRING), CAST(make_interval(0, 0, 0, 0, 0, 0, 0.000001) AS STRING), CAST(CAST('1 day 2 hours' AS INTERVAL) AS STRING);

SELECT array(make_interval(1), make_interval(0, 0, 0, 30)), named_struct('a', make_interval(0, 1), 'b', 1), map('k', make_interval(0, 2)), make_interval(100000000);

SELECT make_interval(0, 1) = make_interval(0, 0, 0, 30);

SELECT interval 2147483647 month / 0.5;

SELECT make_dt_interval(2147483647);

SELECT make_dt_interval(106751991), try_divide(interval 2147483647 month, 0.5), INTERVAL '10' MONTH / 3, INTERVAL '10' DAY / 4;

-- ===== store assignment edge pairs (Spark 3.5): STRICT up-casts, VOID, LEGACY casts, nested leaf paths =====
-- @setup
CREATE TABLE sae_i (v INT) USING parquet;

-- @setup
CREATE TABLE sae_b (v BIGINT) USING parquet;

-- @setup
CREATE TABLE sae_t (v TIMESTAMP) USING parquet;

-- @setup
CREATE TABLE sae_s (v STRING) USING parquet;

-- @setup
CREATE TABLE sae_n (e ARRAY<INT>, s STRUCT<x: INT, y: TINYINT>, m MAP<INT, SMALLINT>) USING parquet;

-- @setup
CREATE TABLE sae_ri (v INT) USING parquet;

-- @setup
CREATE TABLE sae_ry (v TINYINT) USING parquet;

-- @setup
CREATE TABLE sae_rt (v TIMESTAMP) USING parquet;

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_ri SELECT CAST(7 AS DECIMAL(10,0));

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_i SELECT CAST(7 AS DECIMAL(9,0));

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_ry SELECT CAST(7 AS DECIMAL(3,0));

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_ri VALUES (NULL);

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_ri SELECT NULL;

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_i VALUES (NULL), (8);

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_t SELECT 86400L;

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_b SELECT TIMESTAMP'2024-01-01 00:00:00';

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_rt SELECT 86400;

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_ri SELECT TIMESTAMP'2024-01-01 00:00:00';

-- @setup
CREATE TABLE sae_rn (e ARRAY<INT>, s STRUCT<x: INT, y: TINYINT>, m MAP<INT, SMALLINT>) USING parquet;

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_rn SELECT array(NULL), named_struct('x', 1, 'y', 1Y), map(1, 1S);

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_rn SELECT array(1), named_struct('x', NULL, 'y', 1Y), map(1, 1S);

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO sae_rn SELECT array(1L), named_struct('x', 1, 'y', 1Y), map(1, 1S);

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO sae_s SELECT named_struct('a', 1, 'b', DATE'2024-01-01');

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO sae_s VALUES (named_struct('a', 2, 'b', array(named_struct('c', 'x', 'd', NULL))));

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO sae_i SELECT INTERVAL 1 DAY;

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO sae_i VALUES (INTERVAL '3' MONTH);

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO sae_ry SELECT INTERVAL '200' DAY;

SELECT v FROM sae_i ORDER BY v;

SELECT v FROM sae_b;

SELECT v FROM sae_t;

SELECT v FROM sae_s ORDER BY v;

INSERT INTO sae_n SELECT array(3000000000L), named_struct('x', 1, 'y', 1Y), map(1, 1S);

INSERT INTO sae_n SELECT array(1), named_struct('x', 1, 'y', 300), map(1, 1S);

INSERT INTO sae_n SELECT array(1), named_struct('x', 1, 'y', 1Y), map(1, 100000);

INSERT INTO sae_n SELECT array(1), named_struct('x', 1, 'y', 1Y), map(1, DATE'2020-01-01');

INSERT INTO sae_n SELECT array(2), named_struct('x', 2, 'y', 2.9D), map(2, 2.5BD);

SELECT e, s, m FROM sae_n ORDER BY e[0];

-- @setup
CREATE TABLE sae_src USING parquet AS SELECT named_struct('x', 1) AS s1, named_struct('x', 1, 'y', 'b', 'z', 3) AS s3, array(named_struct('x', 1)) AS a1;

-- @setup
CREATE TABLE sae_q1 (s STRUCT<x: INT, y: STRING>) USING parquet;

-- @setup
CREATE TABLE sae_q2 (a ARRAY<STRUCT<x: INT, y: STRING>>) USING parquet;

INSERT INTO sae_q1 SELECT s1 FROM sae_src;

INSERT INTO sae_q1 SELECT s3 FROM sae_src;

INSERT INTO sae_q2 SELECT a1 FROM sae_src;

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO sae_q2 SELECT a1 FROM sae_src;

-- ===== INSERT with a column list: struct fields inside arrays / maps match by name (not emulated) =====
-- @setup
CREATE TABLE byname_a (a ARRAY<STRUCT<x: INT, y: STRING>>, s STRUCT<x: INT, y: STRING>) USING parquet;

INSERT INTO byname_a (a, s) SELECT array(named_struct('y', 'b', 'x', 1)), named_struct('p', 1, 'q', 'b');

INSERT INTO byname_a (a, s) SELECT array(named_struct('p', 1, 'q', 'b')), named_struct('x', 2, 'y', 'c');

INSERT INTO byname_a (a, s) SELECT array(named_struct('x', 3, 'y', 'd')), named_struct('y', 'd', 'x', 3);

INSERT INTO byname_a SELECT array(named_struct('p', 4, 'q', 'e')), named_struct('x', 4, 'y', 'e');

SELECT a, s FROM byname_a ORDER BY s.x;

-- ===== CAST(interval AS number): the number of end units (the dialect guesses the interval's range from the value) =====
SELECT CAST(INTERVAL 1 DAY AS INT), CAST(INTERVAL '3' MONTH AS SMALLINT), CAST(INTERVAL '10' YEAR AS TINYINT), CAST(INTERVAL '25' HOUR AS INT), CAST(INTERVAL 90 MINUTE AS BIGINT), CAST(INTERVAL '-1.9' SECOND AS INT);

SELECT CAST(INTERVAL '1 02:00:00' DAY TO SECOND AS INT), CAST(INTERVAL '1-6' YEAR TO MONTH AS INT), CAST(INTERVAL '1.5' SECOND AS DECIMAL(5,2)), CAST(INTERVAL '3' MONTH AS DECIMAL(5,2)), CAST(INTERVAL '1 02:00:00' DAY TO SECOND AS DECIMAL(10,4));

SELECT CAST(INTERVAL '200' DAY AS TINYINT);

SELECT CAST(INTERVAL '-40000' HOUR AS SMALLINT);

SELECT CAST(INTERVAL '1000' DAY AS DECIMAL(3,0));

SELECT TRY_CAST(INTERVAL '200' DAY AS TINYINT), TRY_CAST(INTERVAL '1000' DAY AS DECIMAL(3,0)), TRY_CAST(INTERVAL '2' DAY AS TINYINT);

SELECT CAST(DATE'2024-01-01' AS INT), CAST(DATE'2024-01-01' AS DOUBLE), CAST(named_struct('a', 1, 'b', DATE'2024-01-01') AS STRING);

-- ===== CAST between maps: without ANSI a key must not become NULL (Cast.forceNullable) =====
SELECT CAST(map(1.9D, 'v') AS MAP<INT, STRING>);

SELECT CAST(map(1.5BD, 'v') AS MAP<INT, STRING>);

SELECT CAST(map('1', 'v') AS MAP<INT, STRING>);

SELECT CAST(map(1, 'v') AS MAP<DECIMAL(5,2), STRING>);

SELECT CAST(map(DATE'2020-01-01', 'v') AS MAP<INT, STRING>);

SELECT CAST(map(1L, 'v') AS MAP<INT, STRING>), CAST(map(1, 'v') AS MAP<STRING, STRING>), CAST(map(1, 1.9D) AS MAP<INT, INT>), CAST(map(1, 'v') AS MAP<DECIMAL(10,0), STRING>);

SELECT TRY_CAST(map(1.9D, 'v') AS MAP<INT, STRING>);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(map(1.9D, 'v') AS MAP<INT, STRING>), CAST(map('1', 'v') AS MAP<INT, STRING>);

-- ===== ANSI casts name the value in the error =====
-- @set spark.sql.ansi.enabled=true
SELECT CAST(3000000000L AS INT);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(1e10D AS INT);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(12345678901.5BD AS INT);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(1234.5BD AS DECIMAL(3,1));

-- @set spark.sql.ansi.enabled=true
SELECT CAST('abc' AS INT);

-- @set spark.sql.ansi.enabled=true
SELECT CAST('it''s' AS DATE);

-- ===== from_json / from_csv: the corrupt-record field must be a STRING =====
SELECT from_json('{"a":1}', 'a INT, _corrupt_record INT');

SELECT from_json('{"a":1}', 'a INT, c INT', map('columnNameOfCorruptRecord', 'c'));

SELECT from_csv('1', 'a INT, _corrupt_record INT');

SELECT from_json('{"a":1}', 'a INT, _corrupt_record STRING'), from_json('[{"a":1}]', 'array<struct<a INT, _corrupt_record INT>>');

-- ===== make_date / make_timestamp / next_day answer NULL for invalid fields (java.time rejects them; ANSI raises) =====
SELECT make_date(2024, 2, 30), make_date(2023, 2, 29), make_date(2024, 13, 1), make_date(2024, 2, 29), make_date(2024, 4, 31);

SELECT make_timestamp(2024, 2, 30, 0, 0, 0), make_timestamp(2024, 2, 20, 24, 0, 0), make_timestamp(2024, 2, 20, 0, 60, 0), make_timestamp(2024, 2, 20, 0, 0, 61), make_timestamp(2024, 2, 20, 1, 2, -1), make_timestamp(2024, 2, 20, 0, 0, 60.5), make_timestamp(2024, 2, 20, 0, 0, 60), make_timestamp(2024, 2, 20, 0, 0, 59.9999999);

SELECT make_timestamp(2024, 2, 30, 1, 2, 3, 'UTC'), make_timestamp(2024, 2, 20, 1, 2, 3, 'UTC'), make_timestamp_ltz(2024, 2, 20, 25, 0, 0);

SELECT next_day(DATE '2024-02-20', 'xx'), next_day(DATE '2024-02-20', ''), next_day(DATE '2024-02-20', 'monday '), next_day('2024-02-20', 'foo'), next_day(DATE '2024-02-20', 'Tu'), next_day(DATE '2024-02-20', 'SUNDAY'), next_day(NULL, 'xx');

SELECT from_json(CAST(NULL AS STRING), 't TIMESTAMP'), from_json(CAST(NULL AS STRING), 'd DATE, i INT');

SELECT from_json(CAST(NULL AS STRING), 't TIMESTAMP', map('timestampFormat', 'yyyy/MM/dd'));

SELECT from_json('not json', 't TIMESTAMP, d DATE'), from_json('{bad', 'd DATE, i INT');

SELECT from_json('not json', 't TIMESTAMP, d DATE', map('timestampFormat', 'yyyy/MM/dd', 'dateFormat', 'yyyy/MM/dd'));

-- ===== CAST and TRY_CAST of the same nested value in one query are not merged =====
SELECT CAST(b AS ARRAY<INT>), TRY_CAST(b AS ARRAY<INT>) FROM VALUES (array('1.5')) t(b);

SELECT TRY_CAST(b AS ARRAY<INT>), CAST(b AS ARRAY<INT>) FROM VALUES (array('1.5')) t(b);

SELECT CAST(b AS MAP<STRING, INT>), TRY_CAST(b AS MAP<STRING, INT>) FROM VALUES (map('k', '1.5')) t(b);

SELECT TRY_CAST(b AS MAP<STRING, INT>), CAST(b AS MAP<STRING, INT>) FROM VALUES (map('k', '1.5')) t(b);

SELECT CAST(b AS STRUCT<x: INT>), TRY_CAST(b AS STRUCT<x: INT>) FROM VALUES (named_struct('x', '1.5')) t(b);

SELECT TRY_CAST(b AS STRUCT<x: INT>), CAST(b AS STRUCT<x: INT>) FROM VALUES (named_struct('x', '1.5')) t(b);

SELECT CAST(b AS ARRAY<INT>), TRY_CAST(b AS ARRAY<INT>) FROM VALUES (array('1', '2')), (array('3.5')) t(b) WHERE TRY_CAST(b AS ARRAY<INT>)[0] IS NOT NULL OR CAST(b AS ARRAY<INT>)[0] > 0;

-- ===== interval / 0 raises INTERVAL_DIVIDED_BY_ZERO (try_divide is NULL) =====
SELECT INTERVAL '10' DAY / 0;

SELECT INTERVAL '10' MONTH / 0.0;

SELECT try_divide(INTERVAL '10' DAY, 0) IS NULL, try_divide(INTERVAL '10' MONTH, 0) IS NULL;

-- @set spark.sql.ansi.enabled=true
SELECT INTERVAL '10' DAY / 0;

-- ===== spark_strict: a CalendarInterval is not orderable (max / min, ORDER BY, sort_array, array_max) =====
SELECT max(make_interval(1, 2));

SELECT min(CAST('1 day 2 hours' AS INTERVAL));

SELECT i FROM (SELECT make_interval(1, 2) AS i) t ORDER BY i;

SELECT make_interval(1, 2) AS i ORDER BY 1 DESC;

SELECT sort_array(array(make_interval(1, 2), make_interval(2)));

SELECT array_max(array(make_interval(1, 2)));

SELECT max(INTERVAL '1' DAY) = INTERVAL '1' DAY, min(i) = INTERVAL '3' MONTH, sort_array(array(INTERVAL '2' DAY, INTERVAL '1' DAY))[0] = INTERVAL '1' DAY FROM VALUES (INTERVAL '3' MONTH) t(i);

-- ===== spark_strict gaps: a CalendarInterval ordered through a column the plan cannot trace (DuckDB has one INTERVAL type) =====
SELECT max(i) FROM VALUES (make_interval(1, 2)) t(i);

SELECT i FROM VALUES (make_interval(1, 2)) t(i) ORDER BY i;

SELECT make_interval(1, 2) AS i UNION ALL SELECT make_interval(2) ORDER BY i;

SELECT max(named_struct('a', make_interval(1, 2)));

SELECT max_by(1, make_interval(1, 2));

SELECT DISTINCT make_interval(1, 2);

-- ===== spark_strict: a CalendarInterval ordered through CTEs, VALUES, UNION ALL and window functions =====
WITH t AS (SELECT make_interval(1, 2) AS i) SELECT max(i) FROM t;

WITH t AS (SELECT make_interval(1, 2) AS i) SELECT i FROM t ORDER BY i;

SELECT max(i) FROM VALUES (make_interval(1, 2)), (make_interval(2)) t(i);

SELECT min(i) FROM VALUES (CAST('1 year 2 days' AS INTERVAL)) t(i);

SELECT max(i) FROM (SELECT make_interval(1, 2) AS i UNION ALL SELECT make_interval(2));

SELECT max(i) OVER () FROM (SELECT make_interval(1, 2) AS i);

SELECT min(i) OVER (PARTITION BY g) FROM VALUES (1, make_interval(1, 2)) t(g, i);

SELECT sort_array(a) FROM VALUES (array(make_interval(1, 2), make_interval(2))) t(a);

SELECT sort_array(a) FROM VALUES (array(CAST('1 year 2 days' AS INTERVAL))) t(a);

SELECT array_max(a) FROM VALUES (array(make_interval(1, 2))) t(a);

SELECT i FROM (SELECT make_interval(1, 2) AS i UNION ALL SELECT make_interval(2)) ORDER BY i;

SELECT max(i) = INTERVAL '2' DAY FROM (SELECT INTERVAL '1' DAY AS i UNION ALL SELECT INTERVAL '2' DAY);

SELECT max(i) = INTERVAL '2' DAY FROM VALUES (INTERVAL '1' DAY), (INTERVAL '2' DAY) t(i);

SELECT max(i) = INTERVAL '1' MONTH FROM VALUES (INTERVAL '1' MONTH) t(i);

WITH t AS (SELECT INTERVAL '1' DAY AS i) SELECT max(i) = INTERVAL '1' DAY FROM t;

SELECT max(i) OVER (PARTITION BY g) = INTERVAL '1' DAY FROM VALUES (1, INTERVAL '1' DAY) t(g, i);

SELECT sort_array(a)[0] = INTERVAL '1' DAY FROM VALUES (array(INTERVAL '2' DAY, INTERVAL '1' DAY)) t(a);

-- a constant array is folded before the plan pass sees it: sort_array(array(make_interval(1, 2))) is accepted (Spark rejects)
SELECT sort_array(array(make_interval(1, 2), make_interval(2)));

-- a DECIMAL(38) sum whose running total passes 10^38 (or 2^127) and comes back is exact, with and without GROUP BY
SELECT sum(x), try_sum(x) FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(x);

SELECT k, sum(x), try_sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, sum(x), try_sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT sum(x) FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(x);

-- avg checks its running sum against DECIMAL(min(38, p + 10), s) on every row: once it overflows the average is NULL (an error under ANSI) even when later rows bring it back; try_avg is NULL
SELECT k, avg(x), try_avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, avg(x), try_avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-50000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, avg(x), try_avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

-- ===== a duplicate map key is [DUPLICATED_MAP_KEY] (the dedup policy EXCEPTION) =====
SELECT str_to_map('a:1,a:2');

SELECT str_to_map('a:1,b:2,a:3', ',', ':');

SELECT str_to_map(s) FROM VALUES ('a:1,b:2'), ('x:1,x:2') AS t(s);

SELECT map_from_arrays(array(1, 1), array(2, 3));

SELECT map_from_entries(array(struct(1, 2), struct(1, 3)));

SELECT map(1, 2, 1, 3);

SELECT str_to_map('a:1,b:2'), map_from_arrays(array(1, 2), array(3, 4)), map_from_entries(array(struct(1, 2)));

-- Zone ids are case-sensitive in Spark (ZoneId.of with the short ids): lower-case ids are rejected.

SELECT convert_timezone('utc', 'UTC', TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT convert_timezone('America/los_angeles', 'UTC', TIMESTAMP_NTZ '2024-01-01 00:00:00');

SELECT to_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'gmt+5');

SELECT from_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'est');

SELECT make_timestamp(2024, 1, 1, 0, 0, 0, 'utc');

SELECT make_timestamp_ltz(2024, 1, 1, 0, 0, 0, 'europe/paris');

SELECT to_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'GMT+5'), from_utc_timestamp(TIMESTAMP '2024-01-01 00:00:00', 'Europe/Paris');

-- A NULL value NOT IN / IN a subquery inside a filter is NULL (Spark folds it), so no row is kept.

SELECT 1 FROM VALUES (1) AS t(a) WHERE NULL NOT IN (SELECT x FROM VALUES (2) AS s(x) WHERE x > 5);

SELECT 1 FROM VALUES (1) AS t(a) WHERE CAST(NULL AS INT) NOT IN (SELECT x FROM VALUES (2) AS s(x) WHERE x > 5);

SELECT 1 FROM VALUES (1) AS t(a) WHERE NOT (NULL IN (SELECT x FROM VALUES (2) AS s(x) WHERE x > 5));

SELECT 1 FROM VALUES (1) AS t(a) WHERE NULL NOT IN (SELECT x FROM VALUES (2) AS s(x) WHERE x > 5) AND a = 1;

SELECT a FROM VALUES (1) AS t(a) GROUP BY a HAVING NULL NOT IN (SELECT x FROM VALUES (2) AS s(x) WHERE x > 5);

SELECT 1 FROM VALUES (1) AS t(a) WHERE NULL NOT IN (SELECT x FROM VALUES (2) AS s(x) WHERE x > 5) OR a = 1;

-- ===== round / bround of an integral value: BigDecimal.setScale, a result outside the type wraps (toInt etc.) =====
SELECT round(127Y, -1), bround(127Y, -1), round(-128Y, -1), round(32767S, -1), round(-32768S, -2), round(2147483647, -1), bround(-2147483648, -1), round(9223372036854775807L, -1), round(-9223372036854775807L, -19), round(9223372036854775807L, -18), round(5, -20), round(5L, -100);

SELECT round(15, -1), bround(15, -1), bround(25, -1), round(-25, -1), bround(-25, -1), round(15, 2), typeof(round(127Y, -1)), typeof(bround(5L, -1));

SELECT round(a, -1), bround(b, -1), round(c, -2) FROM VALUES (125Y, 32765S, 2147483599), (CAST(NULL AS TINYINT), CAST(NULL AS SMALLINT), NULL) AS t(a, b, c);

-- ===== a decimal sum next to a DISTINCT aggregate: Spark pre-aggregates it grouped by the distinct columns =====
-- @xfail decimal-sum-distinct-one-distinct-plan owner decision D10: deterministic per input, shaped by Spark's one-distinct plan (AggUtils.planAggregateWithOneDistinct; Spark expert, live 3.5.10, COALESCE(1)): an ungrouped aggregate with one DISTINCT column set (after EliminateDistinct drops it from max / min / bit_and / bit_or / collect_set / first / last) and no FILTER on it sums a decimal sum / avg per distinct key first, checked on every row (a key that overflows: ARITHMETIC_OVERFLOW under ANSI, NULL otherwise), then adds the partials exactly (NUMERIC_VALUE_OUT_OF_RANGE). The dialect sums all rows (exact ungrouped total, or the grouped per-row check for the distinct column itself). Emulation is available at a cost and not enabled: a keyed aggregate (PR #56, commit c59daa5: 6-38x slower, a map that does not spill) or Spark's two-stage plan (parked, D10)
SELECT sum(v), count(DISTINCT k) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (2, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, v));

SELECT sum(v), count(DISTINCT v) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (2, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, v));

-- ===== TIMESTAMP_NTZ rows: VALUES keeps the NTZ type, a row with a TIMESTAMP widens to TIMESTAMP =====

SELECT typeof(v), unix_timestamp(v), CAST(v AS STRING) FROM VALUES (TIMESTAMP_NTZ '2024-01-01 10:00:00'), (TIMESTAMP_NTZ '1970-01-01 00:00:00.5') AS t(v);

SELECT typeof(v), CAST(v AS STRING) FROM VALUES (TIMESTAMP_NTZ '2024-01-01 10:00:00'), (TIMESTAMP '2024-01-01 11:00:00'), (NULL) AS t(v);

SELECT typeof(v), CAST(v AS STRING) FROM VALUES (DATE '2024-01-01'), (TIMESTAMP_NTZ '2024-01-01 10:00:00') AS t(v);

SELECT typeof(v), v FROM VALUES ('abc'), (TIMESTAMP_NTZ '2024-01-01 10:00:00') AS t(v);

-- ===== A time without a date (stringToTimestamp's justTime) is on today's date, in the zone of the text or the session zone; hour 24 is not a time =====

SELECT CAST(CAST('10:00:00' AS TIMESTAMP) AS DATE) = current_date(), date_format(CAST('10:00:00' AS TIMESTAMP), 'HH:mm:ss'), date_format(to_timestamp('T1:2:3.5'), 'HH:mm:ss.SSS'), date_format(to_timestamp('T10:30'), 'HH:mm'), CAST(CAST('10' AS TIMESTAMP) AS STRING), CAST(CAST('10:00:00' AS TIMESTAMP_NTZ) AS STRING), CAST(CAST('10:00:00' AS DATE) AS STRING), CAST(to_date('10:00:00') AS STRING);

SELECT CAST('10:00:00+05:00' AS TIMESTAMP) = CAST(concat(CAST(CAST(from_utc_timestamp(to_utc_timestamp(current_timestamp(), current_timezone()), '+05:00') AS DATE) AS STRING), ' 10:00:00+05:00') AS TIMESTAMP), CAST('10:00:00Z' AS TIMESTAMP) = CAST(concat(CAST(CAST(to_utc_timestamp(current_timestamp(), current_timezone()) AS DATE) AS STRING), ' 10:00:00Z') AS TIMESTAMP), CAST('10:00:00 America/New_York' AS TIMESTAMP) = CAST(concat(CAST(CAST(from_utc_timestamp(to_utc_timestamp(current_timestamp(), current_timezone()), 'America/New_York') AS DATE) AS STRING), ' 10:00:00 America/New_York') AS TIMESTAMP);

SELECT s, CAST(s AS TIMESTAMP) IS NOT NULL FROM VALUES ('10:00:00'), ('T23:59:59.999999'), ('0:0'), ('24:00:00'), ('10:60'), ('T'), (':10'), ('10:00:00 xyz'), ('2024-01-01 24:00:00'), ('2024-01-01T24:00Z'), ('10:'), ('10:00:00.'), ('T10:'), ('10::00'), ('10:00:'), ('10:00.5'), ('100:00'), ('10:000'), ('1:2:3.'), ('10:00:00.5'), ('10:00:00.1234567'), ('T10'), ('10:00:00.Z') AS t(s);

SELECT CAST(CAST((SELECT '10:00:00') AS TIMESTAMP) AS DATE) = current_date(), hour(to_timestamp((SELECT 'T10:30'))), CAST(CAST('2024-01-01 24:00:00' AS TIMESTAMP_NTZ) AS STRING);

-- a zone follows the seconds (or their fraction) only: '10:00-08', '2024-01-01 10:00 UTC' are not timestamps; the zone is
-- the rest of the text, trimmed, as ZoneId.of reads it (SHORT_IDS, +h, +hh:m, GMT+8, exact-case region ids)
SELECT s, date_format(CAST(s AS TIMESTAMP), 'HH:mm:ss.SSSSSS') FROM VALUES ('10:00-08'), ('10:00+08'), ('10:00-08:00'), ('T10:00-08'), ('10:00 UTC'), ('10:00Z'), ('T10Z'), ('T10 UTC'), ('10:00:00 Z'), ('10:00:00UTC'), ('10:00:00.5-08'), ('10:00:00.123+08:00'), ('T10:00:00-08'), ('T10:00:00 UTC'), (' 10:00:00 +08 '), ('10:00:00+8'), ('10:00:00+0800'), ('10:00:00 GMT+8'), ('10:00:00GMT+08:00'), ('10:00:00 Z '), ('10:00:00z'), ('10:00:00 UT'), ('10:00:00 -8:00'), ('10:00:00+08:3'), ('10:00:00. UTC'), ('10:00:00:00'), ('10:00:00.5.5'), ('10:00:00 +08:00:00'), ('10:00:00UTC+8'), ('10:00:00 utc'), ('10:00:00-0830'), ('10:00:00 +5'), ('1:2:3Z'), ('10:0:0 +08'), ('10:00:00 Etc/GMT+8'), ('10:00:00 MST'), ('10:00:00 GMT'), ('T1:2:3 +01'), ('10:60:00Z') AS t(s);

SELECT s, CAST(CAST(s AS TIMESTAMP) AS STRING) FROM VALUES ('2024-01-01 10:00-08'), ('2024-01-01 10:00 UTC'), ('2024-01-01T10:00Z'), ('2024-01-01 10Z'), ('2024-01-01 10:00:00 Z'), ('2024-01-01 10:00:00UTC'), ('2024-01-01 10:00:00+8'), ('2024-01-01 10:00:00 GMT+8'), ('2024-01-01T10:00:00.5-08'), ('2024-01-01 10:00:00z'), ('2024-01-01 10:00:00 PST'), ('2024-01-01 10:00:00:00'), ('2024-01-01Z'), ('2024-01-01 Z'), ('2024-01-01T10:00:00. UTC'), ('2024-01-01 10:00:00 utc'), ('2024-01-01 10:00:00 -8:00'), ('2024-01-01 10:00:00+08:3'), ('2024-01-01 10:00:00 America/New_York'), ('2024-01-01 10:00:00America/New_York'), ('2024-01-01 10:00:00UTC+8'), ('2024-01-01 10:00:00-083015'), ('+2024-01-01 10:00:00Z'), ('2024-1-1T1:2:3.1234567+01:00'), ('2024-01-01 10:00:00 EST'), ('2024-01-01 10:00:00 +19:00'), ('2024-01-01 10:00:00 Europe/Paris '), ('2024-01-01 23:59:59.999999999 Z'), ('2024-01-01 10:00:00 gmt+5'), ('2024-02-30 10:00:00 Z'), ('2024-01-01 24:00:00 Z'), ('2024-01-01 10:00:00 Asia/Kolkata') AS t(s);

-- @set spark.sql.shuffle.partitions=1
with input_rows as (
    select /*+ coalesce(1) */ *
    from values
        (1, 99999999999999999999999999999999999999bd),
        (2, 1bd),
        (2, -1bd)
    as t(g, x)
)
select
    g,
    sum(x) as total
from input_rows
group by rollup(g)
order by g nulls first;

-- @set spark.sql.legacy.timeParserPolicy=LEGACY
select
    cast(from_csv('5', 't timestamp', map('timestampFormat', 'u')).t as string) as weekday_time,
    cast(to_timestamp('2024-01-05', 'EEEEEE') as string) as scalar_time,
    cast(from_csv('2024-01-05', 't timestamp', map('timestampFormat', 'EEEEEE')).t as string) as csv_time;

with
    extremes as (
        select
            greatest(wall, day_value, null) as later,
            least(day_value, wall) as earlier
        from values (timestamp_ntz'2024-03-10 02:30:00', date'2024-03-10') as t(wall, day_value)
    )
select typeof(later), cast(later as string), typeof(earlier), cast(earlier as string) from extremes;
