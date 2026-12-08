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
