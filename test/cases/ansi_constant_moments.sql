-- corr and the other moments of constants under ANSI: a zero variance is DIVIDE_BY_ZERO for corr alone.
-- @config spark.sql.ansi.enabled=true

SELECT corr(1, 2) FROM range(4);

SELECT corr(id, 2) FROM range(4);

SELECT corr(id, id - id) FROM range(4);

SELECT corr(1, 2) FROM range(1);

SELECT corr(id, 2) FROM range(0);

SELECT corr(1D, 2D) FROM range(4);

SELECT covar_samp(1, 2), covar_pop(1, 2), regr_count(1, 2), regr_sxx(1, 2) FROM range(4);

SELECT regr_slope(1, 2) FROM range(4);

SELECT regr_r2(1, 2) FROM range(4);

SELECT regr_intercept(1, 2) FROM range(4);

SELECT stddev(1), variance(1), skewness(1), kurtosis(1) FROM range(4);

SELECT skewness(1) FROM range(4);

SELECT kurtosis(1) FROM range(4);

SELECT corr(1, 2) OVER () FROM range(4);

SELECT corr(cast(1.5 as decimal(3,1)), -1) FROM range(4);

SELECT DATE'2024-03-10' + make_interval(0,0,0,0,26);

SELECT DATE'2024-03-10' + make_interval(0,0,0,1,0);
