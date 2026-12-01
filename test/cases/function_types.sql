-- Function and aggregate result types and values (plan workstream C: macro-aggregate, types-to-number,
-- types-ceil-scale, types-to-char, types-percentile-disc, types-pivot, types-lambda-index, types-void).

-- var_samp / variance / stddev(_samp) / std / skewness / kurtosis / covar_samp / corr / median / percentile are
-- aggregates of the dialect: OVER, DISTINCT and FILTER apply to them
SELECT var_samp(x), variance(x), stddev(x), stddev_samp(x), std(x), skewness(x), kurtosis(x), covar_samp(x, y), corr(x, y), median(x), percentile(x, 0.25) FROM VALUES (1, 2), (2, 2), (4, 7), (8, 1), (8, NULL) t(x, y);

SELECT g, var_samp(x), stddev(x), skewness(x), kurtosis(x), covar_samp(x, y), corr(x, y), median(x), percentile(x, 0.5) FROM VALUES (1, 1, 2), (1, 2, 4), (1, 4, 3), (2, 5, 5), (2, 5, 5), (3, 1, NULL) t(g, x, y) GROUP BY g ORDER BY g;

SELECT x, var_samp(x) OVER (), stddev(x) OVER (ORDER BY x), skewness(x) OVER (ORDER BY x ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), kurtosis(x) OVER () FROM VALUES (1), (2), (4), (8) t(x) ORDER BY x;

SELECT x, covar_samp(x, y) OVER (ORDER BY x), corr(x, y) OVER (), median(x) OVER (), percentile(x, 0.75) OVER (PARTITION BY x > 2) FROM VALUES (1, 3), (2, 1), (4, 4), (8, 2) t(x, y) ORDER BY x;

SELECT g, x, variance(x) OVER (PARTITION BY g), std(x) OVER (PARTITION BY g ORDER BY x), median(x) OVER (PARTITION BY g) FROM VALUES (1, 1), (1, 3), (2, 5), (2, 6), (2, 10) t(g, x) ORDER BY g, x;

SELECT var_samp(DISTINCT x), stddev_samp(DISTINCT x), skewness(DISTINCT x), kurtosis(DISTINCT x), median(DISTINCT x), percentile(DISTINCT x, 0.5) FROM VALUES (1), (1), (2), (5), (5), (9) t(x);

SELECT var_samp(x) FILTER (WHERE x > 1), stddev(x) FILTER (WHERE x < 9), kurtosis(x) FILTER (WHERE x <> 2), corr(x, y) FILTER (WHERE y IS NOT NULL), median(x) FILTER (WHERE x > 1), percentile(x, 0.1) FILTER (WHERE x > 1) FROM VALUES (1, 1), (2, 3), (5, 2), (5, 8), (9, 4) t(x, y);

-- empty input, one row, a zero variance, NaN
SELECT var_samp(x), stddev(x), skewness(x), kurtosis(x), covar_samp(x, x), corr(x, x), median(x), percentile(x, 0.5) FROM VALUES (1) t(x) WHERE x > 1;

SELECT var_samp(x), stddev(x), skewness(x), kurtosis(x), covar_samp(x, x), corr(x, x), median(x) FROM VALUES (3) t(x);

SELECT var_samp(x), skewness(x), kurtosis(x), corr(x, y) FROM VALUES (2, 1), (2, 2), (2, 3) t(x, y);

SELECT var_samp(x), skewness(x), kurtosis(x), median(x), percentile(x, array(0.0, 1.0)) FROM VALUES (1.5D), (CAST('NaN' AS DOUBLE)), (2.5D) t(x);

-- spark.sql.legacy.statisticalAggregate: NaN where the statistic divides by zero
-- @set spark.sql.legacy.statisticalAggregate=true
SELECT var_samp(x), stddev(x), covar_samp(x, x), corr(x, x), skewness(x), kurtosis(x), skewness(y), kurtosis(y) FROM VALUES (3, 1) t(x, y);

-- @set spark.sql.legacy.statisticalAggregate=true
SELECT skewness(y), kurtosis(y), corr(x, y), var_samp(x) FROM VALUES (3, 1), (4, 1) t(x, y);

-- @set spark.sql.legacy.statisticalAggregate=true
SELECT var_samp(x) OVER (), corr(x, x) OVER (), skewness(x) OVER () FROM VALUES (7) t(x);

-- string and decimal arguments (a string that is not a number is NULL)
SELECT var_samp(v), stddev(v), skewness(v), kurtosis(v), median(v), percentile(v, 0.5) FROM VALUES ('1'), ('abc'), (' 2 '), ('7'), (CAST(NULL AS STRING)) t(v);

SELECT var_samp(v), kurtosis(v), covar_samp(v, v), median(v), percentile(v, array(0.25, 0.5)) FROM VALUES (CAST(1.25 AS DECIMAL(5,2))), (CAST(3.5 AS DECIMAL(5,2))), (CAST(10 AS DECIMAL(5,2))) t(v);

-- percentile: an array of percentages, a frequency, intervals
SELECT percentile(x, array(0.1, 0.5, 0.9)), percentile(x, 0.5, f), percentile(x, array(0.25, 0.75), f) FROM VALUES (1, 1), (2, 3), (10, 1), (20, 0) t(x, f);

SELECT median(v), percentile(v, 0.25), percentile(v, array(0.5, 1.0)) FROM VALUES (INTERVAL '1' MONTH), (INTERVAL '10' MONTH), (INTERVAL '2-3' YEAR TO MONTH) t(v);

SELECT median(v), percentile(v, 0.75), percentile(v, 0.1) FROM VALUES (INTERVAL '1' HOUR), (INTERVAL '10' HOUR), (INTERVAL '35' HOUR) t(v);

SELECT x, median(v) OVER (PARTITION BY x > 1) FROM VALUES (1, INTERVAL '1' MONTH), (2, INTERVAL '5' MONTH), (3, INTERVAL '12' MONTH) t(x, v) ORDER BY x;

-- ceil / floor with a scale: DECIMAL results
SELECT ceil(3.1411, 3), ceil(3.1411, -3), floor(3.1411, 3), floor(3.1411, -3), ceiling(-3.1411, 2), floor(-3.1411, 2);

SELECT typeof(ceil(3.1411, 3)), typeof(ceil(3.1411, -3)), typeof(ceil(CAST(1 AS INT), 2)), typeof(ceil(1.5D, 2)), typeof(floor(CAST(1.5 AS FLOAT), -2)), typeof(floor(CAST(1 AS BIGINT), -2)), typeof(ceil(CAST(12.345 AS DECIMAL(38,3)), 1)), typeof(floor(CAST(1 AS DECIMAL(5,2)), 5));

SELECT ceil(1.5D, 2), ceil(CAST(155 AS INT), -1), floor(-155, -1), ceil(CAST(9.99 AS DECIMAL(3,2)), 1), floor(-1.25, 1), ceil(-1.25, 1), ceil(1e300D, 2), floor(NULL, 1), typeof(floor(NULL, 1));

SELECT ceil(CAST(99 AS DECIMAL(2,0)), -1), ceil(CAST(99.5 AS DECIMAL(3,1)), 0), floor(CAST(127 AS TINYINT), -2), ceil(CAST(-32768 AS SMALLINT), -3), ceil('2.25', 1), floor(x, 1) FROM VALUES (CAST(-0.05 AS DECIMAL(4,2))) t(x);

SELECT ceil(1.5, x) FROM VALUES (1) t(x);

-- to_number / try_to_number: the result type follows the format
SELECT to_number('454', '999'), to_number('454.00', '000.00'), to_number('$78.12', '$99.99'), to_number('12,454', '99,999'), to_number('-12', 'S99'), to_number('.5', '.9'), to_number('1', 'D99');

SELECT typeof(to_number('454', '999')), typeof(to_number('454.00', '000.00')), typeof(try_to_number('12', '99MI')), typeof(try_to_number(NULL, '99')), typeof(try_to_number('x', '9G9')), try_to_number('x', '99');

SELECT to_number('1', x) FROM VALUES ('9') t(x);

-- to_char of a decimal: digits that do not fit the format (before or after the point) are '#'
SELECT to_char(CAST(1.5 AS DECIMAL(5,2)), '999'), to_char(CAST(1.00 AS DECIMAL(5,2)), '999'), to_char(CAST(1.5 AS DECIMAL(5,2)), '999.9'), to_char(CAST(1.25 AS DECIMAL(5,2)), '999.9'), to_char(CAST(1.5 AS DECIMAL(5,2)), '99.0'), to_char(CAST(123.5 AS DECIMAL(5,2)), '99'), to_char(0.5, '.9');

-- percentile_disc is DOUBLE
SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY v), percentile_disc(0.75) WITHIN GROUP (ORDER BY v DESC), percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM VALUES (0), (1), (2), (10) AS t(v);

-- the index of transform / filter lambdas is an INT
SELECT transform(array(10, 20, 30), (x, i) -> i), filter(array(10, 20, 30), (x, i) -> i > 0), transform(array(1, 2), (x, i) -> typeof(i));

-- PIVOT count is a BIGINT
SELECT * FROM (SELECT g, k, v FROM VALUES (1, 'a', 10), (1, 'b', 20), (2, 'a', 5) t(g, k, v)) PIVOT (count(v) AS c, sum(v) AS s FOR k IN ('a', 'b')) ORDER BY g;

-- concat of untyped NULLs is a STRING
SELECT concat(NULL, NULL), typeof(concat(NULL, NULL)), NULL || NULL;

-- shiftleft / shiftright / shiftrightunsigned: INT unless the value is a BIGINT; numbers and strings convert to INT
SELECT shiftleft(1.5D, 1), shiftleft(CAST(1.5 AS DECIMAL(5,2)), 1), shiftleft('a', 1), shiftleft('3', 1), typeof(shiftleft('3', 1)), shiftleft(CAST(-8 AS TINYINT), 1), shiftright(CAST(-8 AS SMALLINT), 1), shiftrightunsigned(CAST(-8 AS TINYINT), 1), typeof(shiftright(1.5D, 1)), shiftleft(4294967297L, 1), shiftleft(1, 2.5D), typeof(shiftleft(NULL, 1));

SELECT shiftleft(true, 1);

-- lpad / rpad with a padding of another type: both convert to STRING unless both are binary
SELECT lpad('hi', 5, 1), lpad('hi', 5, true), lpad('hi', 5, 1.5D), lpad('hi', 5, DATE'2024-01-01'), lpad('hi', 5, NULL), lpad(X'41', 5, '??'), rpad('hi', 5, X'41'), rpad(X'41', 3, X'42');

-- round / bround of a DECIMAL with a scale: Spark's result type
SELECT round(CAST(1.5 AS DECIMAL(5,2)), 0), typeof(round(CAST(1.5 AS DECIMAL(5,2)), 0)), typeof(bround(CAST(15.5 AS DECIMAL(5,2)), -1)), round(CAST(999.99 AS DECIMAL(5,2)), 1), bround(CAST(2.5 AS DECIMAL(3,1)), 0), round(x, 1) FROM VALUES (CAST(1.25 AS DECIMAL(10,2))) t(x);

-- try_to_binary / try_aes_decrypt with a format or mode that is not a string: NULL
SELECT try_to_binary('abc', true), try_to_binary('abc', CAST(1 AS TINYINT)), try_aes_decrypt(unhex('6E7CA17BBB468D3084B5744BCA729FB7B2B7BCB8E4472847D02670489D95FA97DBBA7D3210'), '0000111122223333', true);

-- array_remove / array_position: the array and the value widen to their tightest common type
SELECT array_remove(array(1, 2, 3, NULL, 3), CAST(1 AS BIGINT)), array_position(array(1, 2), 2L), array_remove(array(1.5D), 1), array_remove(array(1, 2), NULL), array_position(array(CAST(1 AS DECIMAL(20,0))), 1), array_remove(array(DATE'2024-01-01'), TIMESTAMP'2024-01-01 00:00:00');

SELECT array_position(array(1.0, 2.0), 2);

SELECT array_remove(array(true), 'abc');

SELECT array_remove(array('a'), 3);

-- try_sum / try_avg of a TIMESTAMP: seconds since the epoch, like sum / avg
SELECT typeof(try_sum(v)), try_sum(v), typeof(try_avg(v)), try_avg(v) FROM VALUES (TIMESTAMP'2024-02-29 10:30:00.123456'), (TIMESTAMP'2001-01-01 00:00:00'), (CAST(NULL AS TIMESTAMP)) AS t(v);

-- named_struct field names must be foldable strings
SELECT named_struct(true, 1);

SELECT named_struct(NULL, 1, 'b', 2);
