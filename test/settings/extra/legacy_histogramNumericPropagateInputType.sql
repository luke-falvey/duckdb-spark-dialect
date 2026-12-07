-- histogram_numeric's x: the input's type (true) or DOUBLE (false), for every input type; with at least as many bins
-- as distinct values (Spark's result is exact there; the dialect does not merge bins); a view analyzed under the other
-- value fails when it runs for a non-DOUBLE input (Spark re-reads the setting when the plan runs)

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (0), (1), (2), (10) AS t(x);

SELECT histogram_numeric(x, 5) FROM VALUES (0), (1), (2), (NULL) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (NULL), (NULL) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (CAST(NULL AS INT)) AS t(x);

SELECT histogram_numeric(x, 5) FROM VALUES (1), (2) AS t(x) WHERE x > 5;

SELECT typeof(histogram_numeric(CAST(x AS TINYINT), 5)), typeof(histogram_numeric(CAST(x AS SMALLINT), 5)), histogram_numeric(CAST(x AS SMALLINT), 5) FROM VALUES (1), (3) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (0L), (1L), (2L), (10L) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (1.5F), (2.5F) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (1.5D), (2.25D), (10.0D) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (1.25BD), (3.50BD) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (CAST(1.255 AS DECIMAL(10,3))), (CAST(3.5 AS DECIMAL(10,3))) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (DATE'2020-01-01'), (DATE'2020-01-03') AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (TIMESTAMP'2020-01-01 00:00:00'), (TIMESTAMP'2020-01-01 00:00:01') AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (TIMESTAMP_NTZ'2020-01-01 00:00:00'), (TIMESTAMP_NTZ'2020-01-01 00:00:01') AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (INTERVAL '1' MONTH), (INTERVAL '3' MONTH) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (INTERVAL '1' YEAR), (INTERVAL '3' YEAR) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (INTERVAL '1' DAY), (INTERVAL '3' DAY) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (INTERVAL '1' SECOND), (INTERVAL '2' SECOND) AS t(x);

SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES ('1'), ('3'), ('10') AS t(x);

SELECT histogram_numeric(x, 3)[0].x, typeof(histogram_numeric(x, 3)[0].x) FROM VALUES (7) AS t(x);

SELECT g, histogram_numeric(x, 5) FROM VALUES (1, 1), (1, 2), (2, 5) AS t(g, x) GROUP BY g ORDER BY g;

-- @set spark.sql.ansi.enabled=true
SELECT histogram_numeric(x, 5), typeof(histogram_numeric(x, 5)) FROM VALUES (0), (1), (2), (10) AS t(x);

-- a view analyzed under one value and run under the other
-- @setup
CREATE OR REPLACE TEMPORARY VIEW hist_v AS SELECT histogram_numeric(x, 5) AS h FROM VALUES (1), (3) AS t(x);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW hist_d AS SELECT histogram_numeric(x, 5) AS h FROM VALUES (1.5D), (3.0D) AS t(x);

-- @set spark.sql.legacy.histogramNumericPropagateInputType=true
SELECT h FROM hist_v;

-- @set spark.sql.legacy.histogramNumericPropagateInputType=false
SELECT h FROM hist_v;

-- @set spark.sql.legacy.histogramNumericPropagateInputType=false
SELECT h FROM hist_d;
