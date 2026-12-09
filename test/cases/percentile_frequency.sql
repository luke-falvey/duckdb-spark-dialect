-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- percentile(col, percentage, frequency): Spark's Percentile keeps a value -> count map and interpolates over the
-- accumulated counts, so a huge frequency costs nothing (the dialect must not repeat the value that many times)

SELECT percentile(col, 0.5, f) FROM VALUES (0, 2147483647), (10, 3) AS tab(col, f);

SELECT percentile(col, 1.0, f) FROM VALUES (0, 2147483647), (10, 3) AS tab(col, f);

SELECT percentile(col, 0.0, f) FROM VALUES (0, 2147483647), (10, 3) AS tab(col, f);

SELECT percentile(col, array(0.0, 0.25, 0.5, 0.9999999, 1.0), f) FROM VALUES (0, 2147483647), (10, 3), (5, 2147483647) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, 9223372036854775807), (2, 1) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, 4611686018427387904), (2, 4611686018427387903) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, 1), (2, 2), (3, 3), (4, 4) AS tab(col, f);

SELECT percentile(col, 0.3, f) FROM VALUES (1, 1), (2, 2), (3, 3), (4, 4) AS tab(col, f);

SELECT percentile(col, array(0.1, 0.35, 0.6, 0.85), f) FROM VALUES (1, 1), (2, 2), (3, 3), (4, 4) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (4, 1), (1, 3), (4, 2), (1, 1) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, 0), (2, 1), (3, 0) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, 0), (2, 0) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, NULL), (2, 3), (NULL, 5) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, -1), (2, 3) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (1, 1), (2, 3) AS tab(col, f) WHERE f > 5;

SELECT percentile(col, 0.75, CAST(f AS TINYINT)) FROM VALUES (1.5D, 2), (2.5D, 1), (CAST('NaN' AS DOUBLE), 3) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (CAST(-0.0 AS DOUBLE), 2), (CAST(0.0 AS DOUBLE), 2), (-1.0D, 1) AS tab(col, f);

SELECT k, percentile(col, 0.5, f) FROM VALUES (1, 0, 2000000000), (1, 10, 3), (2, 7, 1000000000000), (2, 8, 1000000000001) AS tab(k, col, f) GROUP BY k ORDER BY k;

SELECT k, percentile(col, 0.5, f) OVER (PARTITION BY k) FROM VALUES (1, 0, 2000000000), (1, 10, 3), (2, 7, 5), (2, 8, 6) AS tab(k, col, f) ORDER BY k, col;

SELECT k, col, percentile(col, 0.5, f) OVER (ORDER BY col ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM VALUES (1, 0, 3), (1, 10, 3), (2, 7, 1), (2, 8, 4) AS tab(k, col, f) ORDER BY col;

SELECT percentile(col, 0.5, f) FILTER (WHERE col > 0) FROM VALUES (0, 2147483647), (10, 3), (20, 4) AS tab(col, f);

SELECT percentile(DISTINCT col, 0.5, f) FROM VALUES (0, 5), (0, 5), (10, 3) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES (INTERVAL '1' MONTH, 2147483647), (INTERVAL '3' MONTH, 2147483647) AS tab(col, f);

SELECT percentile(col, array(0.25, 0.75), f) FROM VALUES (INTERVAL '1' DAY, 3), (INTERVAL '5' DAY, 1000000) AS tab(col, f);

SELECT percentile(col, 0.5, f) FROM VALUES ('3', 4), ('1.5', 1000000000) AS tab(col, f);

SELECT percentile(col, 0.5, 1000000000000) FROM VALUES (3), (1), (2) AS tab(col);

SELECT percentile(col, 0.5, CAST(NULL AS INT)) FROM VALUES (3), (1) AS tab(col);

SELECT percentile(col, 0.5, 0) FROM VALUES (3), (1) AS tab(col);

SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY col DESC) FROM VALUES (0), (10), (3) AS tab(col);

SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY col DESC) FROM VALUES (0), (10), (3), (7) AS tab(col);
