-- lpad / rpad of BINARY: binary padded with zero bytes (false) or the string pad of the binary cast to STRING (true);
-- literals, columns, NULLs, the 2- and 3-argument forms, nesting, and string controls (bytes that are valid UTF-8:
-- a DuckDB VARCHAR holds only UTF-8, so the dialect's BINARY to STRING conversion replaces invalid bytes, setting or not)

SELECT hex(lpad(X'4142', 5)), hex(rpad(X'4142', 5)), typeof(lpad(X'4142', 5)), typeof(rpad(X'4142', 5));

SELECT lpad(X'4142', 5);

SELECT hex(lpad(X'4142', 5, X'3132')), hex(rpad(X'4142', 5, X'3132')), typeof(rpad(X'4142', 5, X'3132'));

SELECT lpad(X'4142', 5, 'xy'), lpad('ab', 5, X'4142'), typeof(lpad(X'41', 5, NULL)), typeof(lpad(NULL, 5, X'00')), typeof(lpad(X'4142', 5, 'xy'));

SELECT lpad('ab', 5), rpad('ab', 5, 'xy'), typeof(lpad('ab', 5));

SELECT hex(lpad(X'414243', 2)), hex(rpad(X'414243', 2, X'31'));

SELECT hex(lpad(X'4142', 0)), typeof(lpad(X'4142', 0)), hex(lpad(X'4142', 4, X'')), hex(lpad(X'', 3)), hex(rpad(X'', 3));

SELECT lpad(CAST(NULL AS BINARY), 5), lpad(X'AA', NULL), lpad(X'AA', 3, CAST(NULL AS BINARY)), typeof(lpad(CAST(NULL AS BINARY), 5)), typeof(lpad(X'AA', 3, CAST(NULL AS BINARY)));

SELECT lpad(NULL, 5), typeof(lpad(NULL, 5)), typeof(lpad(NULL, 5, X'00'));

SELECT hex(lpad(b, 4)), hex(rpad(b, 4, p)), typeof(lpad(b, 4)), typeof(rpad(b, 4, p)) FROM VALUES (X'41', X'42'), (NULL, X'42'), (X'414243', NULL) AS t(b, p);

SELECT lpad(X'41', 3), rpad(X'41', 3);

SELECT lpad(X'41', '3'), typeof(lpad(X'41', '3'));

SELECT concat(lpad(X'41', 3), 'z'), length(lpad(X'41', 3)), upper(rpad(X'61', 3));

SELECT lpad(123, 5, 0), rpad(1.5, 5, '*');

-- @set spark.sql.ansi.enabled=true
SELECT hex(lpad(X'4142', 5)), typeof(rpad(X'4142', 5, X'11')), lpad(X'4142', 5, 'xy');

-- a view keeps the value of its creation
-- @setup
CREATE OR REPLACE TEMPORARY VIEW pad_v AS SELECT lpad(X'41', 3) AS p;

-- @set spark.sql.legacy.lpadRpadAlwaysReturnString=false
SELECT hex(p), typeof(p) FROM pad_v;

-- @set spark.sql.legacy.lpadRpadAlwaysReturnString=true
SELECT hex(p), typeof(p) FROM pad_v;
