-- @config spark.sql.ansi.enabled=true
-- A DATE or an integer IN a list of strings: compared as text by Spark, as values where the texts are canonical

CREATE TEMPORARY VIEW in_text AS SELECT * FROM VALUES (DATE'2000-06-30', 1, 10L), (DATE'2000-11-17', -2, 9999999999L), (DATE'0001-01-01', 0, 0L), (NULL, NULL, NULL), (DATE'9999-12-31', 2147483647, -1L) t(d, i, b);

SELECT i FROM in_text WHERE d IN ('2000-06-30', '2000-11-17') ORDER BY i;

SELECT i FROM in_text WHERE d NOT IN ('2000-06-30', '2000-11-17') ORDER BY i;

SELECT i, d IN ('2000-06-30', NULL), d NOT IN ('2000-06-30', NULL) FROM in_text ORDER BY i;

SELECT i, d IN (NULL, CAST(NULL AS STRING)) FROM in_text ORDER BY i;

SELECT i, d IN ('2000-06-30', DATE'2000-11-17'), i IN ('1', 0) FROM in_text ORDER BY i;

SELECT count(*) FROM in_text a JOIN in_text b ON a.d = b.d AND a.d IN ('2000-06-30', '2000-11-17');

SELECT DATE'2000-06-30' IN ('2000-06-30'), 1 IN ('1'), 1L IN ('2');

SELECT CASE WHEN d IN ('2000-06-30') THEN 'x' ELSE 'y' END, count(*) FROM in_text GROUP BY 1 ORDER BY 1;
