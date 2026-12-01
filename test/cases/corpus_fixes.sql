-- Behaviour fixed from findings of Spark's own SQL test inputs (test/cases/spark_corpus/, corpus-open).
-- Golden results come from Spark 3.5 (test/make_golden.py).

-- ===== a VALUES list as a query: Spark's alias and column names =====

VALUES (1, 2) AS t(a, b);

VALUES (1, 'x'), (2, 'y');

VALUES (1, 'x'), (2, 'y') t(n, s);

SELECT * FROM (VALUES (1, 2) AS t(a, b));

SELECT a + b FROM (VALUES (1, 2), (3, 4) AS t(a, b)) ORDER BY 1;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW cf_v1 AS VALUES (1, array(32, 97)), (2, array(77)) AS t(x, ys);

SELECT x, ys FROM cf_v1 ORDER BY x;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW cf_v2 AS VALUES (1, 'a');

SELECT col1, col2 FROM cf_v2;

SELECT 1 AS n UNION ALL VALUES (2) ORDER BY n;

VALUES 1, 2, 3;

WITH v AS (VALUES (5, 6) AS t(p, q)) SELECT q, p FROM v;

-- ===== transform: an INT index, an expression without a lambda =====

SELECT transform(array(10, 20), (x, i) -> i), typeof(transform(array(10, 20), (x, i) -> i));

SELECT transform(array(10, 20), (x, i) -> x + i);

SELECT transform(array(1, 2, 3), 0);

SELECT transform(array('a', 'b'), (s, n) -> concat(s, CAST(n AS STRING)));

SELECT transform(array(1, 2), all -> all * 10), transform(array(32, 97), (all, i) -> all + i);

SELECT filter(array(1, 2, 3), any -> any > 1), exists(array(1, 2), some -> some > 1);

-- ===== string functions =====

SELECT right(NULL, -2), right(NULL, 2), right('abc', 0), right('abc', -1), right('abc', 2);

SELECT split_part('11.12.13', '', 1), split_part('11.12.13', '', -1), split_part('11.12.13', '', 2), split_part('a.b', '.', 2);

SELECT lpad('abc', 5, x'57'), rpad('abc', 6, x'5758'), lpad(x'57', 5, 'abc'), rpad(x'57', 3, 'z');

SELECT typeof(lpad('abc', 5, x'57')), typeof(lpad(x'57', 5, x'58')), lpad(x'57', 3, x'58');

SELECT to_binary(' ab cd ', 'base64'), to_binary('  ', 'base64'), to_binary(' ab c=', 'base64'), to_binary('YWJj', 'base64');

SELECT to_binary(' ab cdef= = ', 'base64');

SELECT to_binary('ab$c', 'base64');

SELECT to_binary(CAST(NULL AS STRING), 'base64');

-- ===== timestamp_seconds of a fraction truncates the microseconds =====

SELECT timestamp_seconds(0.1234567D), timestamp_seconds(FLOAT(0.1234567)), timestamp_seconds(-0.0000015D), timestamp_seconds(1.9999999D);

SELECT timestamp_seconds(1230219000.1234567D), timestamp_seconds(CAST(1.5 AS DECIMAL(5, 1)));

-- ===== date_format: era names, 'F' =====

SELECT date_format(TIMESTAMP '2024-03-31 10:00:00', 'G GG GGG GGGG GGGGG');

SELECT date_format(DATE '2024-03-07', 'G'), date_format(DATE '2024-03-08', 'GGGG');

-- ===== session_window over a join with USING =====

-- @setup
CREATE OR REPLACE TEMPORARY VIEW cf_sa AS SELECT * FROM VALUES (1, TIMESTAMP '2024-01-01 00:00:00'), (1, TIMESTAMP '2024-01-01 00:03:00'), (2, TIMESTAMP '2024-01-01 00:30:00') AS t(k, ts);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW cf_sb AS SELECT * FROM VALUES (1, 'x'), (2, 'y') AS t(k, s);

SELECT b.s, session_window.start, session_window.end, count(*) FROM cf_sa a JOIN cf_sb b USING (k) GROUP BY b.s, session_window(a.ts, '5 minutes') ORDER BY 1, 2;

SELECT b.s, count(*) FROM cf_sa a LEFT JOIN cf_sb b USING (k) GROUP BY b.s, session_window(a.ts, '1 minute') ORDER BY 1, 2;

SELECT k, count(*) FROM cf_sa JOIN cf_sb USING (k) GROUP BY k, session_window(ts, '5 minutes') ORDER BY 1, 2;

SELECT k, s, session_window.start FROM cf_sa a JOIN cf_sb b USING (k) GROUP BY k, s, session_window(ts, '5 minutes') ORDER BY 1, 3;
