-- percentile_disc: the element at max(ceil(n * p), 1) - 1 (false) or floor((n - 1) * p) (true) of the sorted non-NULL
-- values; sizes 1 to 6, DESC, duplicates, NULLs, doubles, decimals, intervals, an array of fractions, GROUP BY, window
-- (OVER / PARTITION BY), FILTER, nesting, the IEEE product (100 * 0.07), and percentile_cont / percentile / median as
-- controls

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(0.9) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(0.9) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(0.9) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2), (3) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(0.9) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2), (3), (4) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(0.9) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2), (3), (4), (5) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.1) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.25) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.4) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.5) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.6) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.75) WITHIN GROUP (ORDER BY x DESC), percentile_disc(0.9) WITHIN GROUP (ORDER BY x DESC), percentile_disc(1) WITHIN GROUP (ORDER BY x DESC) FROM VALUES (1), (2), (3), (4), (5) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(0.9) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (1), (2), (2), (3), (10) AS t(x);

SELECT percentile_disc(0) WITHIN GROUP (ORDER BY x), percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x), percentile_disc(1) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2), (3), (4), (NULL) AS t(x);

SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM VALUES (CAST(NULL AS INT)), (NULL) AS t(x);

SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2) AS t(x) WHERE x > 5;

SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x) FROM VALUES (1.5D), (2.5D), (10.0D) AS t(x);

SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x), typeof(percentile_disc(0.5) WITHIN GROUP (ORDER BY x)) FROM VALUES (CAST(1 AS DECIMAL(5,2))), (CAST(4 AS DECIMAL(5,2))) AS t(x);

SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FROM VALUES (1.0F), (2.0F), (NULL) AS t(x);

SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x) FROM VALUES (INTERVAL '1' MONTH), (INTERVAL '2' MONTH), (INTERVAL '3' MONTH), (INTERVAL '4' MONTH) AS t(x);

SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x), percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.75) WITHIN GROUP (ORDER BY x) FROM VALUES (INTERVAL '1' DAY), (INTERVAL '2' DAY), (INTERVAL '3' DAY), (INTERVAL '4' DAY) AS t(x);

SELECT percentile_disc(0.07) WITHIN GROUP (ORDER BY id), percentile_disc(0.14) WITHIN GROUP (ORDER BY id), percentile_disc(0.57) WITHIN GROUP (ORDER BY id) FROM range(1, 101);

SELECT percentile_disc(0.3) WITHIN GROUP (ORDER BY id), percentile_disc(0.7) WITHIN GROUP (ORDER BY id), percentile_disc(0.1) WITHIN GROUP (ORDER BY id) FROM range(1, 11);

SELECT g, percentile_disc(0.5) WITHIN GROUP (ORDER BY x), percentile_disc(0.4) WITHIN GROUP (ORDER BY x) FROM VALUES (1, 1), (1, 2), (1, 3), (1, 4), (2, 5), (2, 6), (2, 7) AS t(g, x) GROUP BY g ORDER BY g;

SELECT g, x, percentile_disc(0.5) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY g), percentile_disc(0.4) WITHIN GROUP (ORDER BY x) OVER (PARTITION BY g) FROM VALUES (1, 1), (1, 2), (1, 3), (1, 4), (2, 5), (2, 6), (2, 7) AS t(g, x) ORDER BY g, x;

SELECT x, percentile_disc(0.6) WITHIN GROUP (ORDER BY x) OVER () FROM VALUES (1), (2), (3), (4) AS t(x) ORDER BY x;

SELECT x, percentile_disc(0.5) WITHIN GROUP (ORDER BY x) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM VALUES (1), (5), (9) AS t(x);

SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x) FILTER (WHERE x > 1), percentile_disc(0.4) WITHIN GROUP (ORDER BY x) FILTER (WHERE x > 1) FROM VALUES (1), (2), (3), (4), (5) AS t(x);

SELECT percentile_disc(array(0.25, 0.5, 0.6)) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2), (3), (4) AS t(x);

SELECT percentile_disc(0.6) WITHIN GROUP (ORDER BY x) + 0, abs(percentile_disc(0.25) WITHIN GROUP (ORDER BY x)) FROM VALUES (1), (2), (3), (4) AS t(x);

SELECT percentile_disc(1.5) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2) AS t(x);

SELECT percentile_disc(CAST(NULL AS DOUBLE)) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2) AS t(x);

SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY x), percentile_cont(0.5) WITHIN GROUP (ORDER BY x), percentile(x, 0.25), median(x) FROM VALUES (1), (2), (3), (4) AS t(x);

-- @set spark.sql.ansi.enabled=true
SELECT percentile_disc(0.4) WITHIN GROUP (ORDER BY x), percentile_disc(0.6) WITHIN GROUP (ORDER BY x) FROM VALUES (1), (2), (3), (4) AS t(x);

-- a view keeps the value of its creation (the setting is read when the statement is parsed)
-- @setup
CREATE OR REPLACE TEMPORARY VIEW pdisc_v AS SELECT percentile_disc(0.6) WITHIN GROUP (ORDER BY x) AS p FROM VALUES (1), (2), (3), (4) AS t(x);

-- @set spark.sql.legacy.percentileDiscCalculation=false
SELECT p FROM pdisc_v;

-- @set spark.sql.legacy.percentileDiscCalculation=true
SELECT p FROM pdisc_v;
