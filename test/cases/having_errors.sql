-- HAVING: an unresolved name is UNRESOLVED_COLUMN.WITH_SUGGESTION (the message lists the Aggregate's output columns,
-- nearest first); without GROUP BY a select list reading a column outside an aggregate is MISSING_GROUP_BY.

SELECT a FROM VALUES (1) t(a) GROUP BY a HAVING b > 1;

SELECT a FROM VALUES (1) t(a) GROUP BY a HAVING abc > 1;

SELECT a FROM VALUES (1, 2) t(a, bcd) GROUP BY a HAVING bcx > 1;

SELECT a FROM VALUES (1, 2, 3, 4, 5, 6, 7) t(a, abcd1, abcd2, abcd3, abcd4, abcd5, abcd6) GROUP BY a HAVING abcd > 1;

SELECT a FROM VALUES (1, 2) t(a, b) HAVING b > 1;

SELECT a FROM VALUES (1, 2) t(a, b) HAVING a > 1;

SELECT a FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0 AND b > 1;

SELECT 1 FROM VALUES (1, 2) t(a, b) HAVING a > 1;

SELECT a FROM VALUES (1) t(a) GROUP BY a HAVING abs(zz) > 1;

SELECT a FROM VALUES (1) t(a) GROUP BY a HAVING abs(a) > 1 AND zz > 2;

SELECT a FROM VALUES (1) t(a) GROUP BY a HAVING t.zz > 1;

SELECT a FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING b > 1;

SELECT a, count(*) c FROM VALUES (1) t(a) GROUP BY a HAVING cc > 1;

SELECT count(*) c, a FROM VALUES (1) t(a) GROUP BY a HAVING cc > 1;

SELECT t.a FROM VALUES (1) t(a) GROUP BY a HAVING cc > 1;

SELECT a AS x FROM VALUES (1) t(a) GROUP BY a HAVING cc > 1;

SELECT a, b FROM VALUES (1, 2) t(a, b) GROUP BY a, b HAVING cc > 1;

SELECT a, sum(b) sb, count(*) cnt, max(b) mb, min(b) nb, avg(b) ab, first(b) fb FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sbx > 1;

SELECT a, sum(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sbx > 1;

SELECT a, a + 1 FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sbx > 1;

SELECT a, b FROM VALUES (1, 2) t(a, b) GROUP BY a, b HAVING a_ > 1 AND b_ > 1;

SELECT b, a FROM VALUES (1, 2) t(a, b) GROUP BY a, b HAVING ab > 1;

SELECT a FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING t.b > 1;

SELECT a FROM VALUES (1) t(a) GROUP BY a HAVING zz > 1 AND yy > 1;

SELECT 1 AS one FROM VALUES (1) t(a) GROUP BY a HAVING zz > 1;

SELECT count(*) FROM VALUES (1, 2) t(a, b) HAVING a > 1;

SELECT count(*) c FROM VALUES (1, 2) t(a, b) HAVING a > 1 AND c > 1;

SELECT count(*) c FROM VALUES (1, 2) t(a, b) HAVING zz > 1;

SELECT 1 FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT 1 FROM VALUES (1, 2) t(a, b) HAVING zz > 0;

SELECT a FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT a + 1 FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT count(*), a FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT sum(a) FROM VALUES (1, 2) t(a, b) HAVING sum(b) > 0;

SELECT 1 FROM VALUES (1, 2) t(a, b) HAVING true;

SELECT 1 AS one FROM VALUES (1, 2) t(a, b) HAVING one > 0;

SELECT a AS x, count(*) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING x > 0;

SELECT a AS x, count(*) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING b > 0;

SELECT a AS x FROM VALUES (1, 2) t(a, b) HAVING x > 0;

SELECT a FROM VALUES (1, 2) t(a, b) HAVING a > 0;

SELECT a FROM VALUES (1, 2) t(a, b) HAVING abs(zz) > 0;

SELECT count(*) FROM VALUES (1, 2) t(a, b) HAVING abs(zz) > 0;

SELECT a AS zzzz, a AS q, a AS aa FROM VALUES (1) t(a) GROUP BY a HAVING x > 1;

SELECT a AS zzzz, a AS q, a AS aa FROM VALUES (1) t(a) GROUP BY a HAVING qq > 1;

SELECT a AS abcdef, a AS ab, a AS a1 FROM VALUES (1) t(a) GROUP BY a HAVING abc > 1;

SELECT a AS xbx, a AS Zz, a AS sum_b FROM VALUES (1) t(a) GROUP BY a HAVING sbx > 1;

SELECT a AS sum_b, a AS z FROM VALUES (1) t(a) GROUP BY a HAVING sbx > 1;

SELECT a, sum(a) AS s, sum(a) FROM VALUES (1) t(a) GROUP BY a HAVING sbx > 1;

SELECT a, a AS Bx FROM VALUES (1) t(a) GROUP BY a HAVING bX2 > 1;

SELECT a, a AS s FROM VALUES (1) t(a) GROUP BY a HAVING sbx > 1;

-- keyword functions (currentLike) are not column names; aggregates and lateral aliases are not ungrouped reads

SELECT a FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING current_date IS NOT NULL;

SELECT a FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING user IS NOT NULL;

SELECT count(*) FROM VALUES (1, 2) t(a, b) HAVING current_date IS NOT NULL;

SELECT count(*) FROM VALUES (1, 2) t(a, b) HAVING current_timestamp IS NOT NULL AND current_user IS NOT NULL;

SELECT current_date IS NOT NULL FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT count(*) AS c, c + 1 FROM VALUES (1, 2) t(a, b) HAVING c > 0;

SELECT hll_sketch_agg(b) IS NOT NULL FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY b) FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT count(*) FILTER (WHERE b > 0) FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT a, count(*) FROM VALUES (1, 2) t(a, b) HAVING current_date IS NOT NULL;

SELECT current_date, b FROM VALUES (1, 2) t(a, b) HAVING count(*) > 0;

SELECT a, first(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sbx > 1;

SELECT a, collect_list(b), stddev(b), var_pop(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sbx > 1;

SELECT a, count(DISTINCT b), sum(b + 1), max(b) FILTER (WHERE b > 1) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sbx > 1;

SELECT a, sum(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING sum(b) > 1 AND zz > 1;

SELECT a, sum(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING zz > 1 AND exists(array(1), x -> x > a);

SELECT a, sum(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING zz > 1 AND sum(b) OVER () > 1;

SELECT a, sum(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING a IN (SELECT 1) AND zz > 1;

SELECT a, sum(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING exists(array(1), x -> x > 0) AND sum(b) > 0;

-- the suggestion list names median / mode / corr / skewness / kurtosis / percentile / approx_percentile / regr_* /
-- covar_* columns like Spark (with the defaulted arguments)
SELECT a, median(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, mode(b), corr(b, a) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, skewness(b), kurtosis(b) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, percentile(b, 0.5), percentile(b, array(0.5, 0.2)) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, approx_percentile(b, 0.5), approx_percentile(b, 0.5, 100), percentile_approx(b, 0.5) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, regr_slope(b, a), regr_intercept(b, a), regr_r2(b, a), regr_count(b, a) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, regr_avgx(b, a), regr_avgy(b, a), regr_sxx(b, a), regr_syy(b, a), regr_sxy(b, a) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

SELECT a, covar_pop(b, a), covar_samp(b, a), median(b + 1) FROM VALUES (1, 2) t(a, b) GROUP BY a HAVING c > 0;

select
    a,
    percentile(b, 0.25D)
from values (1, 2) as t(a, b)
group by a
having c > 0;
