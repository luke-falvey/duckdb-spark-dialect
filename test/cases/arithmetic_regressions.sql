-- @exact
-- Arithmetic, decimal precision, casts, literals and store assignment (workstream C burn-down of types-open-c1,
-- c2, c3, c7, c8, c9, c10, c15 and runtime-arithmetic-error): each block pins a fix, checked against Spark 3.5.

-- ===== pmod has the type of `%` (DecimalPrecision), the value is cast into it (NULL when it does not fit) =====
SELECT typeof(pmod(CAST(1 AS TINYINT), CAST(1234567890 AS DECIMAL(10,0)))), pmod(CAST(-1 AS TINYINT), CAST(100 AS DECIMAL(10,0))), pmod(CAST(-1 AS TINYINT), CAST(1234567890 AS DECIMAL(10,0)));

SELECT pmod(-7.5, 2), typeof(pmod(-7.5, 2)), pmod(CAST(123.45 AS DECIMAL(5,2)), CAST(1.5 AS DECIMAL(38,18))), typeof(pmod(CAST(123.45 AS DECIMAL(5,2)), CAST(1.5 AS DECIMAL(38,18)))), pmod(-7, 3), pmod(7, -3);

SELECT x, pmod(x, CAST(7 AS DECIMAL(3,1))), typeof(pmod(x, CAST(7 AS DECIMAL(3,1)))) FROM VALUES (CAST(-20 AS SMALLINT)), (CAST(20 AS SMALLINT)), (NULL) AS t(x);

-- ===== shifts of TINYINT / SMALLINT are INT =====
SELECT typeof(shiftleft(CAST(1 AS TINYINT), CAST(1 AS TINYINT))), shiftleft(CAST(-1 AS SMALLINT), 3L), shiftright(CAST(-128 AS TINYINT), 1), shiftrightunsigned(CAST(-1 AS TINYINT), 1), typeof(shiftrightunsigned(CAST(-1 AS SMALLINT), 33));

-- ===== `div` of decimals: the truncated quotient wrapped to a BIGINT like Decimal.toLong =====
SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) div CAST(1 AS DECIMAL(38,0)), CAST(999999999999999.99999 AS DECIMAL(20,5)) div CAST(0.00001 AS DECIMAL(20,5));

SELECT 7.5 div 2, -7 div 2.5BD, CAST(1 AS BIGINT) div CAST(0.3 AS DECIMAL(2,1)), 7.5 div 0, typeof(7.5 div 2);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) div CAST(1 AS DECIMAL(38,0)), 1 div '2', '7' div 2;

-- ===== decimal products wider than 128 bits are exact before rounding (HALF_UP) =====
SELECT CAST(999999999999999.99999 AS DECIMAL(20,5)) * CAST(999999999999999.99999 AS DECIMAL(20,5)), CAST(-999999999999999.99999 AS DECIMAL(20,5)) * CAST(999999999999999.99999 AS DECIMAL(20,5));

SELECT CAST(99999999999999999999.999999999999999999 AS DECIMAL(38,18)) * CAST(99999999999999999999.999999999999999999 AS DECIMAL(38,18)), CAST(12345678901234567890.123456789 AS DECIMAL(29,9)) * CAST(98765432109876543210.987654321 AS DECIMAL(29,9));

-- @set spark.sql.ansi.enabled=true
SELECT CAST(999999999999999.99999 AS DECIMAL(20,5)) * CAST(999999999999999.99999 AS DECIMAL(20,5));

-- ===== decimal division under spark.sql.decimalOperations.allowPrecisionLoss=false =====
-- @set spark.sql.decimalOperations.allowPrecisionLoss=false
SELECT typeof(CAST(1 AS TINYINT) / CAST(1.5 AS DECIMAL(38,18))), CAST(1 AS TINYINT) / CAST(1.5 AS DECIMAL(38,18)), typeof(CAST(1 AS DECIMAL(38,0)) / CAST(1 AS INT)), CAST(123.45 AS DECIMAL(5,2)) / CAST(1 AS DECIMAL(38,0));

-- @set spark.sql.decimalOperations.allowPrecisionLoss=false
SELECT typeof(CAST(1.5 AS DECIMAL(38,18)) / CAST(123.45 AS DECIMAL(5,2))), CAST(1.5 AS DECIMAL(38,18)) / CAST(123.45 AS DECIMAL(5,2)), typeof(CAST(1 AS BIGINT) / CAST(123456789012345.12345 AS DECIMAL(20,5)));

-- ===== an untyped NULL next to a decimal takes the decimal's type =====
SELECT typeof(CAST(1.5 AS DECIMAL(5,2)) + NULL), typeof(NULL - CAST(1.5 AS DECIMAL(5,2))), typeof(NULL * CAST(1.5 AS DECIMAL(5,2))), typeof(CAST(1.5 AS DECIMAL(5,2)) / NULL), typeof(NULL % CAST(1.5 AS DECIMAL(5,2)));

-- ===== a string or NULL minus a DATE is a date difference; a NULL next to a TIMESTAMP is a TIMESTAMP =====
SELECT typeof('abc' - DATE'2024-02-29'), 'abc' - DATE'2024-02-29', '2024-03-12' - DATE'2024-03-10', typeof(NULL - DATE'2024-03-10'), typeof(TIMESTAMP'2024-03-10 10:30:00' - NULL), typeof(NULL - TIMESTAMP'2024-03-10 10:30:00');

-- @set spark.sql.ansi.enabled=true
SELECT 'abc' - DATE'2024-02-29';

-- ===== round / bround / floor / ceil to a scale: Spark's RoundBase result types =====
SELECT typeof(round(CAST(1 AS DECIMAL(1,0)))), typeof(round(CAST(1 AS DECIMAL(1,1)), 1)), typeof(round(CAST(1 AS DECIMAL(1,0)), -1)), typeof(bround(CAST(1 AS DECIMAL(5,4)), 1)), round(9.95, 1), bround(2.25, 1), round(CAST(999.99 AS DECIMAL(5,2)), -3), typeof(round(CAST(999.99 AS DECIMAL(5,2)), -3));

SELECT floor(-1.234, 2), ceil(-1.234, 2), floor(1234.5, -2), ceil(1234.5, -2), typeof(ceil(1234.5, -2)), floor(CAST(1 AS DECIMAL(5,4)), 1), typeof(floor(CAST(1 AS DECIMAL(5,4)), 1)), ceil(CAST(9.99 AS DECIMAL(3,2)), 0), typeof(ceil(CAST(9.99 AS DECIMAL(3,2)), 0));

SELECT ceil(99, -1), typeof(ceil(99, -1)), floor(3.1411D, 2), typeof(floor(3.1411D, 2)), ceil(CAST(5 AS TINYINT), 1), typeof(ceil(CAST(5 AS TINYINT), 1)), floor('3.7', 0), typeof(floor('3.7', 0)), floor(CAST(2.5 AS FLOAT), 0), typeof(floor(CAST(2.5 AS FLOAT), 0));

SELECT x, floor(x, 1), ceil(x, -1), round(x, 1) FROM VALUES (CAST(-12.34 AS DECIMAL(4,2))), (CAST(12.35 AS DECIMAL(4,2))), (NULL) AS t(x);

-- ===== casts: TIMESTAMP to DECIMAL is exact, TIMESTAMP to BOOLEAN, wide decimals to TIMESTAMP =====
SELECT CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS DECIMAL(38,18)), CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS DECIMAL(16,2)), CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS DECIMAL(5,2)), CAST(TIMESTAMP'0001-01-01 00:00:00' AS DECIMAL(38,18));

SELECT CAST(TIMESTAMP'1970-01-01 00:00:00' AS BOOLEAN), CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS BOOLEAN), CAST(TIMESTAMP'0001-01-01 00:00:00' AS BOOLEAN), boolean(TIMESTAMP'1970-01-01 00:00:00.000001');

SELECT CAST(CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)) AS TIMESTAMP), CAST(CAST(12345678901234567890123456789.5 AS DECIMAL(30,1)) AS TIMESTAMP), CAST(CAST(1.5 AS DECIMAL(38,18)) AS TIMESTAMP);

-- @set spark.sql.ansi.enabled=true
SELECT CAST(CAST('NaN' AS DOUBLE) AS DECIMAL(5,2)), CAST(CAST('Infinity' AS FLOAT) AS DECIMAL(10,0)), CAST(CAST('-Infinity' AS DOUBLE) AS DECIMAL(38,18));

-- @set spark.sql.ansi.enabled=true
SELECT CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS DECIMAL(5,2));

-- ===== conv overflows under ANSI; timestamp_seconds of a decimal below the microsecond =====
-- @set spark.sql.ansi.enabled=true
SELECT conv('92233720368547758070', 10, 16);

-- @set spark.sql.ansi.enabled=true
SELECT conv('100', 10, 16), conv('-10', 16, -10);

SELECT conv('92233720368547758070', 10, 16);

SELECT timestamp_seconds(0.1234567);

SELECT timestamp_seconds(0.123456), timestamp_seconds(CAST(1.5000000 AS DECIMAL(8,7))), timestamp_seconds(1.5D);

-- ===== to_json writes NaN / infinities as strings and binaries as base64; format_string('%s') of maps and structs =====
SELECT to_json(named_struct('v', CAST('NaN' AS FLOAT))), to_json(named_struct('v', CAST('-Infinity' AS DOUBLE))), to_json(array(CAST('NaN' AS DOUBLE), 1.5D)), to_json(map('a', CAST('Infinity' AS DOUBLE)));

SELECT to_json(named_struct('v', X'4142')), to_json(named_struct('v', X'')), to_json(array(X'41')), to_json(map('k', X'4142'));

SELECT format_string('%s', map('a', 1)), format_string('%s', named_struct('a', 1, 'b', 'x')), format_string('%s', map('a', array(1), 'b', NULL)), format_string('%s', named_struct('a', named_struct('x', 1), 'b', array(1, 2))), format_string('%s', map(1, map(2, 3)));

-- ===== a NULL map key is NULL_MAP_KEY =====
SELECT map(x, '2', 3.0, '4') FROM VALUES (1.0), (NULL) AS t(x);

SELECT transform_keys(map_from_arrays(array(1, 2, 3), array(1, 2, 3)), (k, v) -> k + x) FROM VALUES (1), (NULL) AS t(x);

SELECT map(1, 'a', 2, NULL), map_from_arrays(array(1, 2), array(3, NULL));

-- ===== literals: a DOUBLE literal out of range and a decimal literal of more than 38 digits =====
SELECT 1e400;

SELECT 1.23456789012345678901234567890123456789;

SELECT 1e308, 1.2345678901234567890123456789012345678, 0.12345678901234567890123456789012345678;

-- ===== runs of digits and letters are identifiers in Spark (spark_strict) =====
SELECT 0x1F;

SELECT 1_000;

SELECT 1L2;

-- ===== date_add / date_sub: a constant string must be an integer =====
SELECT date_add(DATE'2024-03-10', 'x');

SELECT date_sub(NULL, 'x');

-- @set spark.sql.ansi.enabled=true
SELECT date_sub(NULL, 'x'), typeof(date_add(NULL, 'x'));

-- @set spark.sql.ansi.enabled=true
SELECT date_add(DATE'2024-03-10', 'x');

SELECT date_add(DATE'2024-03-10', ' 2 '), date_sub('2024-03-10', '1'), dateadd(DATE'2024-03-10', 1);

SELECT date_add(d, n) FROM VALUES (DATE'2024-01-01', 3) AS t(d, n);

-- ===== operand types Spark's analyzer rejects (spark_strict) =====
SELECT true / 1;

SELECT 1 div 1.5D;

SELECT 'abc' div 1;

SELECT 1 / 'abc', 1 % '2', 7 div 2, INTERVAL '1' DAY / 2, INTERVAL '2' DAY div INTERVAL '1' DAY;

SELECT DATE'2024-02-29' + CAST(1 AS BIGINT);

SELECT +(true);

SELECT +(1), +('1'), +(INTERVAL '1' DAY);

SELECT ~(1.5D);

SELECT concat(map('a', 1), 'x');

SELECT concat(array(1, 2), 'x');

SELECT concat_ws('-', array(array(1), array(2, 3)), 'x');

SELECT concat_ws('-', array(1, 2), 'x'), concat('a', 1, X'41');

SELECT sort_array(array('b', 'a'), coalesce(true, true));

-- ===== store assignment: LEGACY rejects what CAST rejects, STRICT does not up-cast BIGINT to TIMESTAMP_NTZ =====
-- @setup
CREATE TABLE ar_big (v BIGINT) USING parquet;

-- @setup
CREATE TABLE ar_ntz (v TIMESTAMP_NTZ) USING parquet;

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_big SELECT array(1, 2);

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_big VALUES (named_struct('a', 1));

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_big SELECT TIMESTAMP_NTZ'2024-02-29 10:30:00';

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_big VALUES (1.5D);

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_big SELECT '7';

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_big VALUES (true);

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT INTO ar_ntz SELECT true;

-- @set spark.sql.storeAssignmentPolicy=STRICT
INSERT INTO ar_ntz SELECT CAST(1 AS BIGINT);

SELECT v FROM ar_big ORDER BY v;

-- ===== INSERT OVERWRITE that Spark rejects when it is analyzed leaves the table as it was =====
-- @setup
CREATE TABLE ar_ow (v BIGINT, w STRING) USING parquet;

INSERT INTO ar_ow VALUES (1, 'a');

-- @set spark.sql.storeAssignmentPolicy=LEGACY
INSERT OVERWRITE ar_ow SELECT array(1), 'b';

SELECT * FROM ar_ow;

INSERT OVERWRITE TABLE ar_ow (w, v) VALUES ('c', 3), ('d', 4);

SELECT * FROM ar_ow ORDER BY v;

INSERT OVERWRITE ar_ow WITH q AS (SELECT 5 AS a) SELECT a, 'e' FROM q;

SELECT * FROM ar_ow;

SELECT map_filter(map(1, 2), 1);

SELECT map_filter(map(1, 2), (k, v) -> k);

SELECT map_filter(map(1, 2), 'true');

SELECT map_filter(map(1, 2, 3, 4), (k, v) -> k > 1);

SELECT map_filter(map(1, 2), (k, v) -> NULL);
