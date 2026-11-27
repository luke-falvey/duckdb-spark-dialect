-- @config spark.sql.ansi.enabled=true
-- @exact
-- Values that must match Spark digit for digit under ANSI mode (see values_exact.sql).

-- ===== DECIMAL -> STRING: under ANSI Spark's Cast uses BigDecimal.toPlainString(); format_string / to_json do not =====
SELECT CAST(0.5 AS STRING), CAST(1E-10BD AS STRING), CAST(CAST(0 AS DECIMAL(10,10)) AS STRING), CAST(0.00000010 AS STRING);

SELECT CAST(-0.0000001234 AS STRING), CAST(123.0E-28BD AS STRING), CAST(CAST(-0.0000001 AS DECIMAL(38,37)) AS STRING);

SELECT concat('x', 0.0000001), 'x' || 0.0000001, 0.0000001 || 1E-10BD, concat_ws(',', 0.0000001, 1), length(0.0000001);

SELECT format_string('%s', 0.0000001), to_json(named_struct('a', 0.0000001)), to_json(array(0.00000012));

SELECT CAST(array(0.0000001, 0.5) AS STRING), CAST(named_struct('a', 0.0000001) AS STRING), CAST(map(0.0000001, 1E-9BD) AS STRING);

-- ===== unary minus of the minimum value overflows under ANSI; the type is kept =====
SELECT -v FROM VALUES (CAST(-128 AS TINYINT)) AS t(v);

SELECT negative(v) FROM VALUES (CAST(-32768 AS SMALLINT)) AS t(v);

SELECT -(CAST(-128 AS TINYINT));

SELECT -(-128Y);

SELECT - CAST(-32768 AS SMALLINT);

SELECT -v FROM VALUES (CAST(-2147483648 AS INT)) AS t(v);

SELECT -v FROM VALUES (-9223372036854775808L) AS t(v);

SELECT -v, typeof(-v), negative(v) FROM VALUES (CAST(-127 AS TINYINT)), (CAST(NULL AS TINYINT)) AS t(v);

SELECT -(127Y), typeof(-(127Y)), -(-32767S), typeof(-(-32767S)), typeof(-(-128Y)), -(-2147483647), -(1.5D);

-- ===== INSERT: Spark's ANSI store assignment (truncation toward zero, overflow raises) also under ANSI (see values_exact.sql) =====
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

CREATE TABLE ins_c2 USING parquet AS SELECT 1.5 AS a, 3000000000 AS b, 1.5D AS d;

SELECT typeof(a), a, typeof(b), b, typeof(d), d FROM ins_c2;

-- ===== sum of an untyped NULL column: Spark's implicit cast to DOUBLE (ANSI mode raised an internal error) =====
SELECT sum(col), typeof(sum(col)), avg(col), try_sum(col), typeof(try_sum(col)) FROM VALUES (NULL), (NULL) AS tab(col);

SELECT sum(col) OVER (), typeof(sum(col) OVER ()) FROM VALUES (NULL), (NULL) AS tab(col);

SELECT sum(NULL), typeof(sum(NULL)), sum(x), typeof(sum(x)) FROM VALUES (1), (NULL) AS t(x);

-- ===== get() is NULL out of bounds whatever the ANSI setting; [] and element_at raise =====
SELECT get(array(1, 2, 3), 3), get(array(1, 2, 3), -1), get(array(1, 2, 3), NULL), get(array(1, 2, 3), 0), get(array(1, 2, 3), 2);

SELECT get(a, i) FROM VALUES (array(1, 2), 5), (array(1, 2), 1), (NULL, 0) AS t(a, i);

SELECT array(1, 2, 3)[3];

SELECT element_at(array(1, 2, 3), 4);

-- ===== decimal overflow of / * + - is NUMERIC_VALUE_OUT_OF_RANGE under ANSI =====
SELECT 12345678901234567890123456789012345678BD / 0.1BD;

SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) * 10BD;

SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) + CAST(1 AS DECIMAL(10,0));

SELECT d / 0.1BD FROM VALUES (CAST(1 AS DECIMAL(38,0))), (CAST(12345678901234567890123456789012345678 AS DECIMAL(38,0))) AS t(d);

SELECT 1234567890123456789012345678901234567BD / 0.1BD, typeof(1234567890123456789012345678901234567BD / 0.1BD), CAST(9999999999999999999999999999999999999 AS DECIMAL(38,0)) * 10BD, try_divide(12345678901234567890123456789012345678BD, 0.1BD);

-- ===== timestampadd / timestampdiff / make_interval under ANSI (see values_exact.sql) =====
SELECT timestampadd(day, 1, 'x');

SELECT timestampdiff(day, 'x', date'2024-01-01');

SELECT timestampadd(day, 2147483647, timestamp'2024-01-01');

SELECT timestampadd(month, 1, '2024-01-31'), timestampdiff(month, '2024-01-31', '2024-02-29'), CAST(timestamp'2020-01-31' + make_interval(1, 2) AS STRING);

SELECT make_interval(2147483647, 1);

SELECT make_interval(178956970, 8);

SELECT make_interval(0, 0, 0, 0, 0, 0, 1e20);

SELECT make_interval(0, 0, 0, 0, 2562047788, 0);

SELECT date'2020-01-31' + make_interval(1, 2, 3, 4, 5, 6, 7);

-- ===== implicit and explicit casts to INT / DECIMAL under ANSI: CAST_OVERFLOW, CAST_INVALID_INPUT, NUMERIC_VALUE_OUT_OF_RANGE =====
SELECT timestampadd(SECOND, 3000000000, timestamp'2024-01-01');

SELECT make_interval('1.5');

SELECT make_interval(3000000000);

SELECT substring('abc', 3000000000);

SELECT CAST(3000000000 AS INT);

SELECT CAST(1e10 AS INT);

SELECT CAST(1e20 AS DECIMAL(18, 6));

SELECT CAST(12345.678 AS DECIMAL(4, 1));

SELECT CAST(1.9 AS INT), CAST(-1.9D AS SMALLINT), CAST(127 AS TINYINT), try_cast(3000000000 AS INT), try_cast(1e20 AS DECIMAL(18, 6)), make_interval('2'), substring('abc', 2L);

-- ===== CAST(string AS INTERVAL) never raises, also under ANSI =====
SELECT CAST('garbage' AS INTERVAL), CAST('1.5 days' AS INTERVAL), CAST('3000000000 months' AS INTERVAL), CAST('2 hours' AS INTERVAL);

-- ===== make_date / make_timestamp / next_day raise java.time's error under ANSI (NULL otherwise) =====
SELECT make_date(2024, 2, 29), make_date(NULL, 2, 30), make_date(2024, NULL, 30), make_timestamp(2024, 2, 20, 0, 0, 60), make_timestamp(NULL, 2, 30, 0, 0, 0), make_timestamp(2024, 2, 30, 0, 0, NULL), next_day(DATE '2024-02-20', 'mon'), next_day(DATE '2024-02-20', 'FRIDAY'), next_day(CAST(NULL AS DATE), 'xx'), next_day(DATE '2024-02-20', CAST(NULL AS STRING));

SELECT make_date(2024, 2, 30);

SELECT make_date(2023, 2, 29);

SELECT make_date(2024, 13, 1);

SELECT make_date(2024, 1, 32);

SELECT make_date(2024, 4, 31);

SELECT make_timestamp(2024, 2, 30, 0, 0, 0);

SELECT make_timestamp(2024, 2, 20, 24, 0, 0);

SELECT make_timestamp(2024, 2, 20, 0, 60, 0);

SELECT make_timestamp(2024, 2, 20, 0, 0, 61);

SELECT make_timestamp(2024, 2, 20, 1, 2, -1);

SELECT make_timestamp(2024, 2, 20, 0, 0, 60.5);

SELECT make_timestamp(2024, 2, 30, 1, 2, 3, 'UTC');

SELECT make_timestamp_ntz(2024, 13, 20, 0, 0, 0);

SELECT make_timestamp_ltz(2024, 2, 20, 25, 0, 0);

SELECT next_day(DATE '2024-02-20', 'xx');

SELECT next_day(DATE '2024-02-20', '');

SELECT next_day(DATE '2024-02-20', 'monday ');

SELECT next_day('2024-02-20', 'foo');

SELECT CASE WHEN false THEN make_date(2024, 2, 30) END;

SELECT CASE WHEN x = 0 THEN make_date(2024, 2, 30) END FROM VALUES (1) t(x);

SELECT IF(x > 5, make_timestamp(2024, 1, 1, 0, 0, 60.5), NULL) FROM VALUES (1) t(x);

SELECT coalesce(DATE '2024-01-01', make_date(2024, 2, 30));

SELECT coalesce(TIMESTAMP '2024-01-01 00:00:00', make_timestamp(2024, 2, 30, 0, 0, 0));

SELECT CASE WHEN false THEN make_timestamp_ltz(2024, 2, 30, 0, 0, 0, 'UTC') END;

SELECT make_timestamp(2024, 1, 1, 0, 0, 60);

SELECT from_csv('x', 'i int'), from_csv('x,1', 'i int, j int'), from_csv('x', 'd date'), from_csv('x', 't timestamp');

SELECT from_json('{"d":"x"}', 'd date'), from_json('{"d":"2024-01-05 x"}', 'd date');

-- ===== nested values are cast element by element with the ANSI rules: invalid input and overflow raise =====
SELECT CAST(array('1', 'x') AS ARRAY<INT>);

SELECT CAST(array(1e20D) AS ARRAY<INT>);

SELECT CAST(map('k', 'x') AS MAP<STRING, INT>);

SELECT CAST(map('x', 1) AS MAP<INT, INT>);

SELECT CAST(named_struct('a', 'x') AS STRUCT<a: INT>);

SELECT CAST(named_struct('a', array(1e20D)) AS STRUCT<a: ARRAY<INT>>);

SELECT TRY_CAST(array('1', 'x') AS ARRAY<INT>), TRY_CAST(array(1e20D) AS ARRAY<INT>), TRY_CAST(map('k', 'x') AS MAP<STRING, INT>), TRY_CAST(named_struct('a', 'x') AS STRUCT<a: INT>);

SELECT CAST(array('1', '2') AS ARRAY<INT>), CAST(array(1.9D, NULL) AS ARRAY<INT>), CAST(map('k', '3') AS MAP<STRING, INT>), CAST(named_struct('a', '4') AS STRUCT<a: INT>);

-- ===== only the rows that reach the cast are converted (a filter or CASE leaves other rows' elements in the vector) =====
SELECT CAST(b AS ARRAY<INT>) FROM VALUES (array('1')),(array('x')) t(b) WHERE b[0] <> 'x';

SELECT CAST(b AS MAP<STRING,INT>) FROM VALUES (map('k','1')),(map('k','x')) t(b) WHERE b['k'] <> 'x';

SELECT CASE WHEN b[0]='x' THEN NULL ELSE CAST(b AS ARRAY<INT>) END FROM VALUES (array('1')),(array('x')) t(b);

-- ===== a string that is a number but does not fit the decimal type: NUMERIC_VALUE_OUT_OF_RANGE, not CAST_INVALID_INPUT =====
SELECT CAST('123.45' AS DECIMAL(3,1));

SELECT CAST('1e3' AS DECIMAL(3,1));

SELECT CAST(' 0123.450 ' AS DECIMAL(3,1));

SELECT CAST(array('123.45') AS ARRAY<DECIMAL(3,1)>);

SELECT CAST('abc' AS DECIMAL(3,1));

-- ===== string -> DECIMAL beyond DECIMAL(38,18): out of range, or more than 38 integer digits =====
SELECT CAST('1e40' AS DECIMAL(5,2));

SELECT CAST('-1e40' AS DECIMAL(5,2));

SELECT CAST(' 1e40 ' AS DECIMAL(5,2));

SELECT CAST('1e38' AS DECIMAL(5,2));

SELECT CAST('1e37' AS DECIMAL(5,2));

SELECT CAST('1.5e37' AS DECIMAL(5,2));

SELECT CAST('1234567890123456789012345678901234567890123' AS DECIMAL(5,2));

SELECT CAST('123456789012345678901234.50' AS DECIMAL(5,2));

SELECT CAST('1e-40' AS DECIMAL(5,2)), TRY_CAST('1e40' AS DECIMAL(5,2)), TRY_CAST('123456789012345678901234' AS DECIMAL(5,2));

SELECT CAST('-1e-3e' AS DECIMAL(5,2));

SELECT CAST('0e40' AS DECIMAL(5,2));

SELECT CAST('0e38' AS DECIMAL(5,2));

SELECT CAST('0e37' AS DECIMAL(5,2)), TRY_CAST('0e40' AS DECIMAL(5,2));

SELECT CAST(v AS DECIMAL(5,2)) FROM VALUES ('0e40') t(v);

-- ===== a DECIMAL(38) sum or avg that overflows is an error (ARITHMETIC_OVERFLOW; an ungrouped sum over several partitions is NUMERIC_VALUE_OUT_OF_RANGE, which the dialect cannot tell apart), try_sum is NULL =====
SELECT sum(x) FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(x);

SELECT avg(x) FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(x);

SELECT k, try_sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

-- the running total passes 10^38 (or 2^127) and comes back: exact, with and without GROUP BY
-- @xfail decimal-sum-ungrouped-exact Spark's ungrouped decimal sum keeps the exact running total (it passes 10^38 and comes back); the dialect checks the sum on every row like a grouped one, which Spark does (the aggregate cannot tell the two apart)
SELECT sum(x) FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(x);

SELECT k, sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

-- @xfail decimal-sum-ungrouped-exact Spark's ungrouped decimal sum keeps the exact running total (it passes 10^38 and comes back); the dialect checks the sum on every row like a grouped one, which Spark does (the aggregate cannot tell the two apart)
SELECT sum(x) FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(x);

-- avg of a DECIMAL(38) whose running sum overflows raises ARITHMETIC_OVERFLOW (even when later rows bring it back); try_avg is NULL
SELECT k, avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-50000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, try_avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, try_avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('-50000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

SELECT k, try_avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('50000000000000000000000000000000000000' AS DECIMAL(38,0))), (1, CAST('-60000000000000000000000000000000000000' AS DECIMAL(38,0))) AS t(k, x)) GROUP BY k;

-- ===== a final decimal total that does not fit raises ARITHMETIC_OVERFLOW (sum and avg, grouped and not) =====
SELECT k, sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)))) AS t(k, x) GROUP BY k;

SELECT k, avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (1, CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)))) AS t(k, x) GROUP BY k;

SELECT sum(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)))) AS t(x);

SELECT avg(x) FROM (SELECT /*+ COALESCE(1) */ * FROM VALUES (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0))), (CAST('99999999999999999999999999999999999999' AS DECIMAL(38,0)))) AS t(x);

-- ===== ANSI integral + - * and abs: ARITHMETIC_OVERFLOW (INT, BIGINT) / BINARY_ARITHMETIC_OVERFLOW (TINYINT, SMALLINT) =====
SELECT x + 1 FROM VALUES (2147483647) AS t(x);

SELECT x - 1 FROM VALUES (-2147483648) AS t(x);

SELECT x * 2 FROM VALUES (2147483647) AS t(x);

SELECT x + 1 FROM VALUES (9223372036854775807L) AS t(x);

SELECT x * 2L FROM VALUES (9223372036854775807L) AS t(x);

SELECT CAST(x AS TINYINT) + CAST(x AS TINYINT) FROM VALUES (100) AS t(x);

SELECT CAST(x AS SMALLINT) * CAST(x AS SMALLINT) FROM VALUES (30000) AS t(x);

SELECT CAST(x AS SMALLINT) - CAST(30000 AS SMALLINT) FROM VALUES (-30000) AS t(x);

SELECT abs(x) FROM VALUES (-2147483648) AS t(x);

SELECT abs(x) FROM VALUES (-9223372036854775808L) AS t(x);

SELECT x + y, x - y, x * y, abs(x) FROM VALUES (1, 2), (-3, 4), (NULL, 5) AS t(x, y);

SELECT -x FROM VALUES (INTERVAL '-178956970-8' YEAR TO MONTH) AS t(x);
