-- @matrix spark.sql.ansi.enabled=false,true
-- lag / lead offsets of every integral type, a decimal, a string, NULL and expressions: Spark's analyzer checks the
-- function's frame (built from the offset as written) against the window's frame after the offset's implicit cast.
CREATE TEMPORARY VIEW lo AS SELECT * FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) AS lo(a, b);

SELECT a, b, lag(b, 32767S, 0) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1S) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1Y) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1L) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 9223372036854775807L, 0) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lead(b, 32767S, -1) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lead(b, 1L) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 2147483647) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, -1) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 0) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1.0) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1.5D) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, '1') OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, NULL) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1 + 1) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, CAST(1 AS INT)) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, CAST(1 AS BIGINT)) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lead(b, 2S, 0) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, lag(b, 1S) IGNORE NULLS OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, nth_value(b, 1L) OVER (PARTITION BY a ORDER BY b) FROM lo;

SELECT a, b, ntile(2L) OVER (PARTITION BY a ORDER BY b) FROM lo;
