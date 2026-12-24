-- @exact
-- Spark's CentralMomentAgg (var_pop / var_samp / stddev_pop / stddev_samp / skewness / kurtosis) and Covariance /
-- PearsonCorrelation update a partition's rows with updateExpressions and merge the partitions with
-- mergeExpressions; the dialect merges every row as a one-row state. They agree whenever no partition holds more than
-- one row (two rows of a VALUES table under the harness's local[2]) and whenever the arithmetic is exact; a large-mean
-- input of more rows differs in the last bits by partition layout (known_differences.toml, rel_tol 1e-7).

-- two rows, large mean: one row per partition
SELECT var_pop(x), var_samp(x), stddev_pop(x), stddev_samp(x), skewness(x), kurtosis(x)
FROM VALUES (2147483664D), (2147483672D) AS v(x);

SELECT covar_pop(x, y), covar_samp(x, y), corr(x, y), regr_slope(y, x), regr_sxx(y, x)
FROM VALUES (2147483664D, 3D), (2147483672D, 11D) AS v(x, y);

-- one row: the sample statistics and skewness / kurtosis divide by zero
SELECT var_pop(x), var_samp(x), stddev_samp(x), skewness(x), kurtosis(x) FROM VALUES (2147483664D) AS v(x);

-- exact arithmetic: small integers whose deltas and means are dyadic
SELECT var_pop(x), var_samp(x), stddev_pop(x), skewness(x), kurtosis(x) FROM VALUES (1D), (3D), (5D), (7D) AS v(x);

-- NULLs are skipped
SELECT var_pop(x), stddev_samp(x), skewness(x) FROM VALUES (2147483664D), (CAST(NULL AS DOUBLE)), (2147483672D) AS v(x);

-- grouped, two rows a group
SELECT k, var_pop(x), var_samp(x), stddev_pop(x) FROM VALUES (1, 2147483664D), (2, 2147483656D), (1, 2147483672D), (2, 2147483664D) AS v(k, x) GROUP BY k ORDER BY k;

-- ROLLUP over exact inputs
SELECT k, var_pop(x), var_samp(x), skewness(x), kurtosis(x) FROM VALUES (1, 1D), (1, 3D), (2, 5D), (2, 7D) AS v(k, x) GROUP BY ROLLUP (k) ORDER BY k NULLS LAST;

-- window frames over exact inputs
SELECT i, var_pop(x) OVER (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), var_samp(x) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), skewness(x) OVER () FROM VALUES (1, 1D), (2, 3D), (3, 5D), (4, 7D) AS v(i, x) ORDER BY i;
