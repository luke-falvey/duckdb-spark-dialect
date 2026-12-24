-- lag / lead with a window frame of their own (Spark's ResolveWindowFrame, _LEGACY_ERROR_TEMP_1035 at analysis, in both
-- dialects): only ROWS BETWEEN k FOLLOWING AND k FOLLOWING, k the rows ahead (lead's offset, minus lag's) > 0, is
-- accepted. Ruling: live pyspark 3.5.10.

SELECT lead(v, 1, 0) OVER (ORDER BY n ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v) OVER (ORDER BY n ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v, 2) OVER (ORDER BY n ROWS BETWEEN 2 FOLLOWING AND 2 FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lag(v, -1) OVER (ORDER BY n ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v, 2) OVER (ORDER BY n ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v, 1) OVER (ORDER BY n RANGE BETWEEN 1 FOLLOWING AND 1 FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lag(v) OVER (ORDER BY n ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v, 0) OVER (ORDER BY n ROWS BETWEEN CURRENT ROW AND CURRENT ROW) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v, 1) OVER (ORDER BY n ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lag(v, 1) OVER w FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v) WINDOW w AS (ORDER BY n ROWS BETWEEN 1 PRECEDING AND CURRENT ROW);

SELECT lead(v, 1, 'x') OVER (ORDER BY n) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);

SELECT lead(v, 1, 2.6D) OVER (ORDER BY n) FROM VALUES (1, 7), (2, 8), (3, 9) AS t (n, v);
