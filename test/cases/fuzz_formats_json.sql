-- Number formats and JSON functions: reduced reproducers of the args_sweep findings (seeds 187007404, 11, 2026),
-- checked against Spark 3.5.

-- ===== to_char / to_varchar of a value that does not fit: '#' digits formatted like a number =====
SELECT to_char(x, '000D00') FROM VALUES (1.005), (454.00), (NULL) AS t(x);

SELECT to_varchar(x, '99G999') FROM VALUES (2147483647), (12454), (NULL) AS t(x);

SELECT to_char(123456.5, '99G999D9'), to_char(1234567, '9,999'), to_char(-123456, 'S9G999'), to_char(123456, 'S9G999');

SELECT to_char(-123456, '9G999MI'), to_char(123456, '9G999MI'), to_char(-123456, '9G999PR'), to_char(123456, '9G999PR');

SELECT to_char(123456, '$9G999'), to_char(123456, '0G000'), to_char(-1.5, 'S9'), to_char(12345.678, '.99'), to_char(1234, '9,9,9');

-- ===== to_number / try_to_number with no digits: zero when the format has a fraction =====
SELECT to_number('\t\n', '99,999.9S'), to_number('', '$99.99'), to_number('  ', '99.9'), to_number(' 1', '99');

SELECT try_to_number(x, '$99.99') FROM VALUES (''), ('$78.12'), (NULL) AS t(x);

SELECT try_to_number(x, '99,999.9S') FROM VALUES ('\t\n'), ('12,454.8-'), (NULL) AS t(x);

-- ===== format_number with a pattern: DecimalFormat's prefix / suffix, separator shown, implied digits =====
SELECT format_number(12332.123456, '-1.5'), format_number(0.0, '-1.5'), format_number(-3, '-1.5');

SELECT format_number(12332.5, '#.'), format_number(12332.5, '0.'), format_number(1.5, '#,##0.'), format_number(12, 'x#.y');

SELECT format_number(12, '.#'), format_number(0.25, '.0'), format_number(0.5, '#.#'), format_number(0, '.#'), format_number(-0.25, '.0');

-- ===== format_number with a malformed pattern: a foldable call formats with what the swallowed throw left =====
SELECT format_number(12332.123456, 'a,b,,c,'), format_number(1234567.891, 'a,b'), format_number(0.12345, ','), format_number(-1234567.891D, '#,'), format_number(5, 'x,y.z');

SELECT format_number(0.5D, 'ab,'), format_number(0, 'a#,b'), format_number(-0.25, ','), format_number(1234567, '#.#,#');

SELECT format_number(1234.56, '0.0;x%%'), format_number(12.345, '#,##0%;x%%'), format_number(12.5, '#;#;'), format_number(-1234.56, '0.0;x%%');

-- only the first malformed call of a query is rescued (above: the second raises); one call per query
SELECT format_number(12332.123456, 'a,b,,c,');

SELECT format_number(0.12345, ',') AS a, 1 AS b;

SELECT format_number(-1234567.891D, '#,');

SELECT format_number(5, 'x,y.z');

SELECT format_number(0, 'a#,b');

SELECT format_number(1e-7D, ',');

SELECT format_number(1234.56, '0.0;x%%');

SELECT format_number(-1234.56, '0.0;x%%');

SELECT format_number(12.345, '#,##0%;x%%');

SELECT format_number(12.5, '#;#;');

SELECT format_number(CAST(-0.5 AS DECIMAL(3, 1)), '#.#,#');

-- a column value or pattern is not folded: the IllegalArgumentException
SELECT format_number(x, 'a,b') FROM VALUES (1.5), (2.5) AS t(x);

SELECT format_number(1.5, p) FROM VALUES ('#,') AS t(p);

SELECT format_number(x, '0.0;x%%') FROM VALUES (1.25) AS t(x);

-- ===== get_json_object / json_tuple: numbers as Spark's Jackson writes them =====
SELECT get_json_object(x, '$.a') FROM VALUES ('{"a":1e400}'), ('{"a":"b"}'), (NULL) AS t(x);

SELECT json_tuple(x, 'a', 'b') FROM VALUES ('{"a":1e400}'), ('{"a":1, "b":2}'), (NULL) AS t(x);

SELECT get_json_object('{"a":-1e400}', '$.a'), get_json_object('{"a":1e-400}', '$.a'), get_json_object('{"a":1.50}', '$.a'), get_json_object('{"a":1e10}', '$.a');

SELECT get_json_object('{"a":123456789012345678901234567890}', '$.a'), get_json_object('{"a":0.0001}', '$.a'), get_json_object('{"a":12345678.9}', '$.a');

SELECT get_json_object('{"a":[1e400, 2]}', '$.a'), get_json_object('{"a":{"b":1e400}}', '$.a'), get_json_object('{"a":1e400}', '$');

SELECT get_json_object('{"a":"x\\"y\\u00e9"}', '$.a'), get_json_object('{"a":null}', '$.a'), get_json_object('{"a":true}', '$.a'), get_json_object('{"a":"1e400"}', '$.a');

SELECT json_tuple('{"a":-1e400, "b":1e-400, "c":null}', 'a', 'b', 'c');

-- ===== schema_of_json: no token is a STRING, a null anywhere a STRING; the argument must be foldable =====
SELECT schema_of_json(''), schema_of_json(' '), schema_of_json('null'), schema_of_json('{"a":null}');

SELECT schema_of_json('[null]'), schema_of_json('{"a":[null]}'), schema_of_json('{"a":{"b":null}}'), schema_of_json('{"a":null, "b":1}');

SELECT schema_of_json(x) FROM VALUES ('not json'), ('[{"col":0}]'), (NULL) AS t(x);

-- ===== an unescaped control character in a JSON string: allowed by get_json_object / json_tuple / json_array_length /
-- json_object_keys (Spark's shared Jackson factory) and by from_json with allowUnquotedControlChars =====
SELECT get_json_object('{"a":"x
y"}', '$.a'), get_json_object('{"a":"x	y"}', '$'), json_tuple('{"a":"x
y"}', 'a'), json_array_length('["x
y"]');

SELECT json_object_keys('{"a
b":1}'), from_json('{"a":"x
y"}', 'a STRING'), from_json('{"a":"x
y"}', 'a STRING', map('allowUnquotedControlChars', 'true'));

-- ===== to_char of zero: no integer digits; a position is '0' only in a run that begins with '0' =====
SELECT to_char(0, '999'), to_char(0, '990'), to_char(0, '9.9'), to_char(0, 'S999'), to_char(0.0, '999.99'), to_char(0, '9'), to_char(0, '0');

SELECT to_char(0, '$999'), to_char(0, '999MI'), to_char(0, '999PR'), to_char(0, '9G999'), to_char(x, '999') FROM VALUES (0), (454), (NULL) AS t(x);

-- ===== to_csv: strings trimmed and quoted as univocity writes them, nullValue, a record written as nothing is NULL =====
SELECT to_csv(named_struct('time', to_timestamp('2015-08-26', x)), map('timestampFormat', 'dd/MM/yyyy')) FROM VALUES ('-1.5'), ('yyyy-MM-dd'), (NULL) AS t(x);

SELECT to_csv(named_struct('a', CAST(NULL AS STRING))), to_csv(named_struct('a', CAST(NULL AS STRING), 'b', CAST(NULL AS INT))), to_csv(named_struct('a', '')), to_csv(named_struct('a', ' '));

SELECT to_csv(named_struct('a', CAST(NULL AS STRING)), map('nullValue', 'N')), to_csv(named_struct('a', ' x,y ', 'b', 'q"r'));

-- ===== a double in a string common type (coalesce, nvl, IN): Spark's cast, a Java double =====
SELECT coalesce(1e10D, 'x'), nvl(1e10D, 'x'), coalesce(1e10F, 'x'), 1e10D IN ('1.0E10'), coalesce(x, 'z') FROM VALUES (1e10D), (0.001D), (NULL) AS t(x);

-- ===== the common type of an IN list keeps CHAR padding (a literal next to a CHAR column is padded) =====
CREATE TABLE ffj_char (c7 CHAR(7), c8 CHAR(8), s STRING) USING parquet;

INSERT INTO ffj_char VALUES ('N', 'N', 'N'), ('ab c', 'ab c', 'ab c   ');

SELECT c7 IN ('N', 'x'), c7 IN ('ab c', 'y'), c7 IN (s, 'z'), c7 IN (c8, 'q'), 'N' IN (c7, 'x'), c7 NOT IN ('N'), coalesce(c7, 'x') IN ('N') FROM ffj_char ORDER BY s;

-- ===== to_number / try_to_number with no digits: BigDecimal("") throws even from try_ (with a scale: zero) =====
SELECT try_to_number(' ', '999');

SELECT to_number(' ', '999');

SELECT try_to_number(x, '999') FROM VALUES (' '), ('12') AS t(x);

SELECT try_to_number('$', '$999');

SELECT try_to_number('<>', '999PR');

SELECT try_to_number('-', 'S999');

SELECT try_to_number(' ', '999.99'), to_number('', '999.99'), try_to_number('.', '999.99'), to_number(' ', '999D99'), try_to_number('a', '999');

-- ===== format_number with a huge digit count: Spark runs out of JVM heap (2 GB driver: 10^8 digits) =====
SELECT format_number(12332.123456, 2147483647);

SELECT length(format_number(12332.123456, 100000)), length(format_number(-1.5D, 1000000));

-- ===== format_number of a DOUBLE / FLOAT: Double.toString's digits padded with zeros, at most 340 fraction digits =====
SELECT format_number(0.1D, 30), format_number(1234567.891D, 25), format_number(CAST(0.1 AS FLOAT), 20), format_number(1e-7D, 10);

SELECT format_number(2.675D, 2), format_number(0.125D, 2), format_number(1.005D, 2), format_number(-0.0D, 3), format_number(1e300D, 2);

SELECT length(format_number(1.5D, 341)), length(format_number(CAST(2.5 AS FLOAT), 400)), format_number(x, 18) FROM VALUES (0.3D), (1e20D), (-2.5e-5D) AS t(x);

-- (cases from Phase 7, recorded on Spark 3.5.10: integral padding beyond the digits, ties on the exact value, sign)
SELECT format_number(CAST(3.4028235E38 AS FLOAT), 0), format_number(1e30D, 0), format_number(0.15D, 1), format_number(0.45D, 1), format_number(-0.001D, 1), format_number(1e-300D, 3);

SELECT format_number(CASE si WHEN 1S THEN i ELSE f END, 0) FROM VALUES (1S, 7, CAST(3.4028235E38 AS FLOAT)), (2S, 7, CAST(3.4028235E38 AS FLOAT)) AS t(si, i, f);

-- ===== CAST(<DOUBLE / FLOAT> AS DECIMAL): Spark's Decimal(d) is BigDecimal(Double.toString(d)) (a FLOAT widened to
-- DOUBLE first) changed to the scale with HALF_UP, not the double's binary expansion; NaN and the infinities are NULL. So
-- to_char of a DOUBLE (implicitly DECIMAL(30, 15)) formats 128.92, not an overflow (P8, conf-fuzz seed 9131) =====
SELECT CAST(128.92D AS DECIMAL(30,15)), CAST(-128.92D AS DECIMAL(30,15)), CAST(0.1D AS DECIMAL(38,18)), CAST(123456789.123456789D AS DECIMAL(30,15));

SELECT CAST(CAST(1.1 AS FLOAT) AS DECIMAL(20,15)), CAST(1.005D AS DECIMAL(10,2)), CAST(2.5D AS DECIMAL(10,0)), CAST(-2.5D AS DECIMAL(10,0)), CAST(1E-7D AS DECIMAL(20,10));

SELECT CAST(CAST('NaN' AS DOUBLE) AS DECIMAL(10,2)), CAST(CAST('Infinity' AS DOUBLE) AS DECIMAL(10,2)), CAST(1E300D AS DECIMAL(10,2));

SELECT to_char(-128.92D, '999.99'), to_char(128.92D, '999.99'), to_char(-128.92D, 'S999.99'), to_char(128.925D, '999.99'), to_char(-128.92D, '999.99MI');

SELECT x, to_char(x, '999.99'), CAST(x AS DECIMAL(30,15)) FROM VALUES (-128.92D), (0.1D), (99.995D) AS v(x) CROSS JOIN (SELECT 1);

-- edge cases of the DOUBLE / FLOAT -> DECIMAL cast (subnormal, -0.0, >= 1e21, Double.toString's 1e-3 / 1e7 notation boundary, FLOAT
-- widening, HALF_UP at the scale, precision 38, DECIMAL(p, p), INT32 widths past E7; live 3.5.10, engine review)
SELECT CAST(4.9E-324D AS DECIMAL(38,18)), CAST(-0.0D AS DECIMAL(10,2)), CAST(1E21D AS DECIMAL(38,0)), CAST(1.2345678901234567E20D AS DECIMAL(38,0));

SELECT CAST(0.001D AS DECIMAL(10,5)), CAST(0.0009999D AS DECIMAL(10,7)), CAST(9999999.0D AS DECIMAL(20,2)), CAST(10000000.0D AS DECIMAL(20,2)), CAST(1.0E7D AS DECIMAL(20,2));

SELECT CAST(CAST(0.1 AS FLOAT) AS DECIMAL(20,10)), CAST(CAST(16777217 AS FLOAT) AS DECIMAL(20,2)), CAST(CAST(1.0E-10 AS FLOAT) AS DECIMAL(20,15));

SELECT CAST(0.125D AS DECIMAL(10,2)), CAST(-0.125D AS DECIMAL(10,2)), CAST(0.135D AS DECIMAL(10,2)), CAST(2.675D AS DECIMAL(10,2)), CAST(1.5D AS DECIMAL(1,0)), CAST(9.5D AS DECIMAL(1,0));

SELECT CAST(1.7976931348623157E308D AS DECIMAL(38,0)), CAST(123456789012345678.0D AS DECIMAL(38,0)), CAST(0.1D AS DECIMAL(38,37)), CAST(1.0D AS DECIMAL(38,37));

SELECT CAST(1E-38D AS DECIMAL(38,38)), CAST(5E-39D AS DECIMAL(38,38)), CAST(3.4028235E38D AS DECIMAL(38,0));


SELECT CAST(1E-7D AS DECIMAL(3,3)), CAST(0.05D AS DECIMAL(3,3)), CAST(4.9E-324D AS DECIMAL(38,38)), CAST(1E-7D AS DECIMAL(10,10));

SELECT CAST(1.2345678951E7D AS DECIMAL(9,1)), CAST(1.2345678951E7D AS DECIMAL(18,1)), CAST(12345678.95D AS DECIMAL(9,1)), CAST(1.23456785E8D AS DECIMAL(9,0));
