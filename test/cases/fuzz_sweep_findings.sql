-- Findings of the function argument sweep (test/fuzz/args_sweep.py, seed 187007404) fixed to match Spark 3.5.10:
-- acosh / asinh ranges, slice past INT range, map_from_entries with a NULL entry, NULL next to a TINYINT / SMALLINT,
-- percentile with an empty, NULL or NaN percentage. Golden results come from Spark 3.5 (test/make_golden.py).

SELECT slice(array(1, 2, 3, 4), 2, 2147483647);

SELECT slice(a, s, l) FROM VALUES (array(1, 2, 3, 4), 2, 2147483647) AS t(a, s, l);

SELECT slice(a, s, 2) FROM VALUES (array(1, 2, 3, 4), 2147483647), (array(1, 2, 3, 4), 2) AS t(a, s);

SELECT slice(a, -2, l) FROM VALUES (array(1, 2, 3, 4), 2147483647) AS t(a, l);

SELECT slice(array(1, 2, 3, 4), -2, 2147483647);

SELECT acosh(-2147483648), acosh(0.5), acosh(1e200), asinh(-1e200), asinh(1e300), acosh(cast('NaN' as double));

SELECT map_from_entries(x) FROM VALUES (array(NULL)), (array(struct(1, 'a'))), (NULL) AS t(x);

SELECT map_from_entries(array(struct(1, 'a'), NULL));

SELECT aggregate(array(), 32767S, (acc, x) -> acc + x);

SELECT regr_slope(y, x) FROM VALUES (1D, -9223372036854775808L), (2D, 0L), (3D, 5L) AS t(y, x);

SELECT regr_slope(y, x) FROM VALUES (-9223372036854775808L, 1), (0L, 2), (5L, 3) AS t(y, x);

SELECT typeof(1Y + NULL), typeof(1S - NULL), typeof(1S * NULL), typeof(NULL + 1S), typeof(1S % NULL), typeof(NULL % 1Y), typeof(pmod(1S, NULL)), typeof(1S div NULL), typeof(1S / NULL);

SELECT 1Y + NULL, NULL * 2S, mod(3S, NULL);

SELECT aggregate(array(NULL), 1Y, (acc, x) -> acc * x);

SELECT percentile(col, array()) FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col);

SELECT percentile(col, array(-0.0D, 0.0D, CAST('NaN' AS DOUBLE))) FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col);

SELECT percentile(col, CAST('NaN' AS DOUBLE)), percentile(col, array(CAST('NaN' AS DOUBLE), 0.5D)) FROM VALUES (3D), (1D), (2D) AS tab(col);

SELECT percentile(col, CAST(NULL AS ARRAY<INT>)) FROM VALUES (INTERVAL '0' SECOND), (INTERVAL '10' SECOND) AS tab(col);

SELECT percentile(col, CAST(NULL AS ARRAY<DOUBLE>)) FROM VALUES (1), (2) AS tab(col);

-- regr_* / covar_pop on Spark's CovPopulation / VariancePop / PearsonCorrelation states (operand order matters)
SELECT regr_slope(y, x), regr_intercept(y, x), regr_r2(y, x), regr_sxx(y, x), regr_syy(y, x), regr_sxy(y, x), covar_pop(x, y) FROM VALUES (1, 1), (9223372036854775807L, 2), (3, 3) AS tab(y, x);

SELECT regr_slope(y, x), regr_intercept(y, x), regr_r2(y, x), regr_sxy(y, x), covar_pop(y, x) FROM VALUES (1D, 0.1D), (2.5D, 0.7D), (NULL, 3D), (4D, NULL), (7.25D, 1.3D) AS tab(y, x);

SELECT regr_slope(y, x), regr_intercept(y, x), regr_r2(y, x), regr_sxx(y, x) FROM VALUES (1D, 2D), (3D, 2D) AS tab(y, x);

SELECT regr_r2(y, x), regr_syy(y, x), covar_pop(y, x) FROM VALUES (5D, 1D), (5D, 2D) AS tab(y, x);

SELECT regr_slope(y, x), regr_sxx(y, x), covar_pop(x, y) FROM VALUES (CAST(NULL AS DOUBLE), 1D) AS tab(y, x);

-- to_csv as Spark's UnivocityGenerator writes a record: nullValue, emptyValue (""), trimming, quoting (separator, quote,
-- line break, a leading #), escaping, quoteAll, sep / quote / escape options; an empty line is NULL

SELECT to_csv(named_struct('a', CAST(NULL AS INT)));

SELECT to_csv(named_struct('a', CAST(NULL AS INT), 'b', CAST(NULL AS INT)));

SELECT to_csv(named_struct('a', ''));

SELECT to_csv(named_struct('a', CAST(NULL AS STRING)), map('nullValue', 'N'));

SELECT to_csv(named_struct('a', CAST(NULL AS STRING)), map('nullValue', ''));

SELECT to_csv(named_struct('a', '', 'b', CAST(NULL AS INT)));

SELECT to_csv(named_struct('a', ' '));

SELECT to_csv(named_struct('a', CAST(NULL AS TIMESTAMP)), map('timestampFormat', 'dd/MM/yyyy'));

SELECT to_csv(named_struct('a', ''), map('emptyValue', ''));

SELECT to_csv(named_struct('a', 'x,y', 'b', 'a"b', 'c', ' a ', 'd', 'l1
l2', 'e', 'p\\q'));

SELECT to_csv(named_struct('a', 'x;y', 'b', 'q'), map('sep', ';'));

SELECT to_csv(named_struct('a', CAST(NULL AS INT), 'b', 'x'), map('nullValue', 'NA'));

SELECT to_csv(named_struct('a', 'x', 'b', 1), map('quoteAll', 'true'));

SELECT to_csv(named_struct('a', '"q"'), map('escapeQuotes', 'false'));

SELECT to_csv(named_struct('a', ' a '), map('ignoreLeadingWhiteSpace', 'false', 'ignoreTrailingWhiteSpace', 'false'));

SELECT to_csv(named_struct('a', 'a"b'), map('escape', '"'));

SELECT to_csv(named_struct('a', 'a,b'), map('quote', ''''));

SELECT to_csv(named_struct('a', '#x', 'b', 'tab	x'));


-- pow over a FLOAT cast of a local relation (rounded through FLOAT as Spark does there), covar_pop / regr_sxy near 2^31,
-- map_from_arrays / transform_values over a NULL values array, aes_decrypt with a NULL mode or padding and an empty ECB input
SELECT i, pow(CAST(i AS FLOAT), 5) FROM VALUES (2147483647), (16777217) AS t(i);

SELECT pow(CAST(2147483647 AS FLOAT), 5), CAST(CAST(2147483647 AS FLOAT) AS DOUBLE);

SELECT covar_pop(x, y), regr_sxy(y, x) FROM VALUES (2147483648D, 1D), (1D, 2D), (3D, 2D) AS t(x, y);

SELECT transform_values(map_from_arrays(array(NULL), CAST(NULL AS ARRAY<INT>)), (k, v) -> v) AS r;

SELECT map_from_arrays(array(1), CAST(NULL AS ARRAY<INT>));

SELECT aes_decrypt(unbase64(' '), '1234567890abcdef', 'ECB', 'PKCS');

SELECT aes_decrypt(unbase64('4Hv0UKCx6nfUeAoPZo1z+w=='), '1234567890abcdef', 'ECB', CAST(NULL AS STRING));

SELECT aes_decrypt(unbase64('4Hv0UKCx6nfUeAoPZo1z+w=='), '1234567890abcdef', CAST(NULL AS STRING), 'PKCS');

-- seeds 2718 / 161803: aes_decrypt with a NULL aad (AesDecrypt is null-safe over every argument)
SELECT aes_decrypt(unbase64('AAAAAAAAAAAAAAAAQiYi+sTLm7KD9UcZ2nlRdYDe/PX4'), 'abcdefghijklmnop12345678ABCDEFGH', 'GCM', 'DEFAULT', NULL) AS r;

-- 4b sweep: an untyped NULL next to a TINYINT / SMALLINT bitwise operand takes that type
SELECT NULL & 32767S AS a, NULL | 32767S AS b, 1Y ^ NULL AS c, NULL & 1L AS d, NULL & NULL AS e;

-- 4b sweep: a typed NULL keys array keeps its element type as the map key type
SELECT map_from_arrays(CAST(NULL AS ARRAY<INT>), array('2', '4')) AS a, map_from_arrays(CAST(NULL AS ARRAY<INT>), array(2, 4)) AS b, map_from_arrays(CAST(NULL AS ARRAY<INT>), CAST(NULL AS ARRAY<STRING>)) AS c;

SELECT transform_values(map_from_arrays(CAST(NULL AS ARRAY<INT>), array(2, 4)), (k, v) -> v) AS r;

SELECT map_from_arrays(CAST(NULL AS ARRAY<INT>), NULL) AS r;

SELECT map_from_arrays(NULL, array(2, 4)) AS r;

-- 4b sweep: NTile's buckets are checked when the call is analyzed (spark_strict; the lenient dialect raises when run)
SELECT ntile(0) OVER (ORDER BY a) FROM VALUES (1) AS t(a);

SELECT ntile(-1) OVER (ORDER BY a) FROM VALUES (1) AS t(a);

SELECT ntile(1 + 1) OVER (ORDER BY a) AS r FROM VALUES (1), (2) AS t(a);

-- 4b seed 9006: a NULL (void) field of an IN operand takes the field type of the other operands (the list's fields are
-- never cast to void); Spark's In compares nested values with the interpreted ordering (a NULL field is unequal to a value)
SELECT named_struct('a', NULL, 'b', 2) IN (named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3)) AS a, named_struct('a', 1, 'b', NULL) IN (named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3)) AS b, named_struct('a', NULL, 'b', 2) IN (named_struct('a', 1, 'b', 2)) AS c;

SELECT named_struct('a', NULL, 'b', 2) NOT IN (named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3)) AS a, named_struct('a', NULL, 'b', 2) NOT IN (named_struct('a', 1, 'b', 2)) AS b;

SELECT named_struct('a', 1, 'b', 2) IN (named_struct('a', NULL, 'b', 2), named_struct('a', 1, 'b', 3)) AS a, named_struct('a', NULL, 'b', 2) IN (named_struct('a', NULL, 'b', 2)) AS b, named_struct('a', NULL, 'b', 2) IN (named_struct('a', 1, 'b', 2), NULL) AS c;

SELECT array(NULL, 2) IN (array(1, 2), array(1, 3)) AS a, array(NULL, 2) IN (array(NULL, 2), array(1, 3)) AS b, array(NULL, 2) NOT IN (array(1, 2)) AS c;

SELECT array(named_struct('a', NULL, 'b', 2)) IN (array(named_struct('a', 1, 'b', 2)), array(named_struct('a', 1, 'b', 3))) AS a, array(named_struct('a', NULL, 'b', 2)) IN (array(named_struct('a', NULL, 'b', 2))) AS b;

SELECT s IN (named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3)) AS a, s NOT IN (named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3)) AS b FROM VALUES (named_struct('a', CAST(NULL AS INT), 'b', 2)), (named_struct('a', 1, 'b', 3)), (CAST(NULL AS STRUCT<a: INT, b: INT>)) AS t(s);

SELECT map('k', named_struct('a', NULL, 'b', 2)) IN (map('k', named_struct('a', 1, 'b', 2))) AS a;
