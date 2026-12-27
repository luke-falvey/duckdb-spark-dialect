-- Which operands of an aggregate Spark evaluates in a row where another one is NULL: an ANSI error of the skipped one is not raised.
-- @config spark.sql.ansi.enabled=true

-- @setup
CREATE TABLE lz_rg(n INT, s STRING) USING parquet;

-- @setup
INSERT INTO lz_rg VALUES (NULL, 'x'), (1, '2'), (2, '5');

-- @setup
CREATE TABLE lz_ag(n INT, s STRING, z INT, k STRING) USING parquet;

-- @setup
INSERT INTO lz_ag VALUES (NULL, 'x', 0, 'a'), (1, '2', 1, 'a'), (2, '5', 2, 'b'), (3, NULL, 0, 'b');

-- @setup
CREATE TABLE lz_ah(n INT, s STRING, z INT, k STRING) USING parquet;

-- @setup
INSERT INTO lz_ah VALUES (NULL, 'x', 0, 'a'), (1, '2', 1, 'a'), (2, '5', 2, 'b'), (3, NULL, 0, 'b');

SELECT regr_slope(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_slope(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_intercept(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_intercept(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_r2(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_r2(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_count(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_count(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_avgx(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_avgx(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_avgy(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_avgy(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_sxx(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_sxx(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_syy(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_syy(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_sxy(s, NULL) FROM VALUES ('x') t(s);

SELECT regr_sxy(NULL, s) FROM VALUES ('x') t(s);

SELECT corr(s, NULL) FROM VALUES ('x') t(s);

SELECT corr(NULL, s) FROM VALUES ('x') t(s);

SELECT covar_pop(s, NULL) FROM VALUES ('x') t(s);

SELECT covar_pop(NULL, s) FROM VALUES ('x') t(s);

SELECT covar_samp(s, NULL) FROM VALUES ('x') t(s);

SELECT covar_samp(NULL, s) FROM VALUES ('x') t(s);

SELECT regr_slope(s, n) FROM lz_rg;

SELECT regr_slope(n, s) FROM lz_rg;

SELECT regr_intercept(s, n) FROM lz_rg;

SELECT regr_intercept(n, s) FROM lz_rg;

SELECT regr_r2(s, n) FROM lz_rg;

SELECT regr_r2(n, s) FROM lz_rg;

SELECT regr_count(s, n) FROM lz_rg;

SELECT regr_count(n, s) FROM lz_rg;

SELECT regr_avgx(s, n) FROM lz_rg;

SELECT regr_avgx(n, s) FROM lz_rg;

SELECT regr_avgy(s, n) FROM lz_rg;

SELECT regr_avgy(n, s) FROM lz_rg;

SELECT regr_sxx(s, n) FROM lz_rg;

SELECT regr_sxx(n, s) FROM lz_rg;

SELECT regr_syy(s, n) FROM lz_rg;

SELECT regr_syy(n, s) FROM lz_rg;

SELECT regr_sxy(s, n) FROM lz_rg;

SELECT regr_sxy(n, s) FROM lz_rg;

SELECT corr(s, n) FROM lz_rg;

SELECT corr(n, s) FROM lz_rg;

SELECT covar_pop(s, n) FROM lz_rg;

SELECT covar_pop(n, s) FROM lz_rg;

SELECT covar_samp(s, n) FROM lz_rg;

SELECT covar_samp(n, s) FROM lz_rg;

SELECT max_by(n, CAST(s AS INT)) FROM lz_rg;

SELECT count(n, CAST(s AS INT)) FROM lz_rg;

SELECT percentile(s, 0.5) FROM lz_rg;

SELECT count(n, 1 / z) FROM lz_ag;

SELECT count(DISTINCT n, 1 / z) FROM lz_ag WHERE n IS NULL;

SELECT count(s, CAST(s AS INT)) FROM lz_ag;

SELECT max_by(k, CAST(s AS INT)) FROM lz_ag;

SELECT max_by(CAST(s AS INT), n) FROM lz_ag;

SELECT min_by(CAST(s AS INT), n) FROM lz_ag;

SELECT percentile(n, 0.5, z) FROM lz_ag;

SELECT percentile(CAST(s AS INT), 0.5) FROM lz_ag;

SELECT corr(n, 1 / z) FROM lz_ag WHERE n IS NULL;

SELECT corr(n, 10 / z) FROM lz_ag WHERE z > 0;

SELECT regr_count(n, 1 / z) FROM lz_ag WHERE n IS NULL OR z > 0;

SELECT regr_count(1 / z, n) FROM lz_ag;

SELECT regr_slope(1 / z, CAST(NULL AS INT)) FROM lz_ag;

SELECT k, corr(n, s) OVER (PARTITION BY k) FROM lz_ag ORDER BY k, n;

SELECT sum(1 / z) FILTER (WHERE z > 0) FROM lz_ag;

SELECT sum(CASE WHEN z > 0 THEN 1 / z END), avg(if(z = 0, NULL, 1 / z)) FROM lz_ag;

SELECT bool_and(1 / z > 0) FROM lz_ag;

SELECT collect_list(CAST(s AS INT)) FROM lz_ag;

SELECT approx_count_distinct(CAST(s AS INT)) FROM lz_ag;

SELECT first(CAST(s AS INT)) FROM lz_ag;

SELECT listagg(CAST(s AS INT)) FROM lz_ag;

SELECT coalesce(n, 1 / z) FROM lz_ag WHERE k = 'b';

SELECT nvl2(n, 1, 1 / z) FROM lz_ag WHERE n IS NOT NULL;

SELECT n > 0 AND 1 / z > 0 FROM lz_ag WHERE n IS NULL;

SELECT n > 5 AND 1 / z > 0 FROM lz_ag WHERE n = 3;

SELECT n + 1 / z FROM lz_ag WHERE n IS NULL;

SELECT 1 / z + n FROM lz_ag WHERE n IS NULL;

SELECT concat(k, 1 / z), greatest(n, 1 / z) FROM lz_ag WHERE n IS NULL;

SELECT concat_ws(',', n, 1 / z) FROM lz_ag WHERE n IS NULL;

SELECT pow(n, 1 / z), atan2(n, 1 / z) FROM lz_ag WHERE n IS NULL;

SELECT substring(s, n, 1 / z) FROM lz_ag WHERE n IS NULL;

SELECT lpad(CAST(NULL AS STRING), n, CAST(1 / z AS STRING)) FROM lz_ag;

SELECT n IN (1, 1 / z) FROM lz_ag WHERE n = 1 OR n IS NULL;

SELECT array(1, 1 / z)[0] FROM lz_ag;

SELECT size(array(1, 1 / z)) FROM lz_ag;

SELECT map(1, 1 / z)[1] FROM lz_ag;

SELECT struct(1 AS a, 1 / z AS b).a FROM lz_ag;

SELECT element_at(array(1, 2), z) FROM lz_ag;

SELECT make_date(n, 1 / z, 1) FROM lz_ag WHERE n IS NULL;

SELECT date_add(CAST(NULL AS DATE), CAST(s AS INT)) FROM lz_ag;

SELECT round(1 / z, 1), ceil(1 / z) FROM lz_ag WHERE z > 0;

SELECT k, corr(n, s) FROM lz_ah GROUP BY k ORDER BY k;

SELECT corr(n, s), covar_samp(n, s) FROM lz_ah;

SELECT corr(n, s), count(*) FROM lz_ah;

SELECT covar_samp(n, s), covar_pop(n, s) FROM lz_ah;

SELECT k, regr_count(n, s) FROM lz_ah GROUP BY k ORDER BY k;

SELECT k, max_by(CAST(s AS INT), n) FROM lz_ah GROUP BY k ORDER BY k;

SELECT corr(n, s), sum(CAST(s AS DOUBLE)) FROM lz_ah;

SELECT k, corr(n, 1/z), count(DISTINCT n) FROM lz_ah WHERE n IS NULL GROUP BY k;

SELECT corr(n, 1/z) FROM lz_ah WHERE n IS NULL;

SELECT corr(n, 1/z) FROM VALUES (CAST(NULL AS INT), 0) t(n, z);

SELECT corr(n, s) FROM VALUES (CAST(NULL AS INT), 'x') t(n, s);

SELECT corr(n, 1/z) OVER () FROM lz_ah WHERE n IS NULL;

SELECT covar_pop(n, s) OVER () FROM lz_ah WHERE n IS NULL;

SELECT regr_count(n, s) OVER () FROM lz_ah WHERE n IS NULL;

SELECT regr_avgx(n, s) OVER () FROM lz_ah WHERE n IS NULL;

SELECT max_by(CAST(s AS INT), n) OVER () FROM lz_ah WHERE n IS NULL;

SELECT count(n, 1/z) OVER () FROM lz_ah WHERE n IS NULL;

SELECT count(n, 1/z), sum(1/z) FROM lz_ah WHERE n IS NULL;

SELECT corr(n, s) FROM lz_ah WHERE n IS NULL GROUP BY s;
