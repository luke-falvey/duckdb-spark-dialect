-- A DATE or an integer IN a list of strings: compared as text by Spark, as values where the texts are canonical

CREATE TEMPORARY VIEW in_text AS SELECT * FROM VALUES (DATE'2000-06-30', 1, 10L), (DATE'2000-11-17', -2, 9999999999L), (DATE'0001-01-01', 0, 0L), (NULL, NULL, NULL), (DATE'9999-12-31', 2147483647, -1L) t(d, i, b);

SELECT i FROM in_text WHERE d IN ('2000-06-30', '2000-11-17') ORDER BY i;

SELECT i FROM in_text WHERE d NOT IN ('2000-06-30', '2000-11-17') ORDER BY i;

SELECT i, d IN ('2000-06-30', NULL), d NOT IN ('2000-06-30', NULL) FROM in_text ORDER BY i;

SELECT i, d IN (NULL, CAST(NULL AS STRING)) FROM in_text ORDER BY i;

SELECT i, d IN ('2000-6-30'), d IN ('2000-06-30 '), d IN (' 2000-06-30', '2000-11-17') FROM in_text ORDER BY i;

SELECT i, d IN ('2000-06-30 00:00:00'), d IN ('2000-06-30T', '2000'), d IN ('0001-01-01', '1-01-01') FROM in_text ORDER BY i;

SELECT i, d IN ('9999-12-31', '+10000-01-01'), d IN ('') FROM in_text ORDER BY i;

SELECT i, i IN ('1', '-2'), i NOT IN ('1', '0'), i IN ('01', '0'), i IN ('+1'), i IN ('1.0'), i IN (' 1') FROM in_text ORDER BY i;

SELECT b, b IN ('10', '9999999999'), b IN ('-1', '-0'), b IN ('1e1'), b IN ('0') FROM in_text ORDER BY b;

SELECT i, i IN ('2147483647', '1'), i IN ('2147483648', '1'), i IN ('1', NULL) FROM in_text ORDER BY i;

SELECT i, d IN ('2000-06-30', DATE'2000-11-17'), i IN ('1', 0) FROM in_text ORDER BY i;

SELECT count(*) FROM in_text a JOIN in_text b ON a.d = b.d AND a.d IN ('2000-06-30', '2000-11-17');

SELECT DATE'2000-06-30' IN ('2000-06-30'), 1 IN ('1'), 1L IN ('2');

SELECT CASE WHEN d IN ('2000-06-30') THEN 'x' ELSE 'y' END, count(*) FROM in_text GROUP BY 1 ORDER BY 1;
