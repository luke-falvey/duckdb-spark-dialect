-- @config spark.sql.ansi.enabled=true
-- Decimal division, round() and avg() on their 64-bit and 128-bit paths: signs, halves, limits, zero divisors, overflow

-- @setup
CREATE TABLE dq USING parquet AS SELECT * FROM VALUES (1, 1.25BD, 3BD, 12345678901234567.89BD, 0.00BD, 99999999999999999999999999999999999.999BD), (2, -1.25BD, 7BD, -99999999999999999.99BD, 0.01BD, -0.001BD), (3, 99999999.99BD, 1BD, 0.05BD, -0.07BD, 0.005BD), (4, NULL, 9BD, 0.04BD, 99.99BD, -0.005BD), (5, -99999999.99BD, -6BD, 1.00BD, NULL, 1.115BD), (6, 0.00BD, 2BD, -0.05BD, -33.33BD, 12345678901234567890123456789012345.678BD) t(k, a, b, w, z, h);

SELECT k, a / b, a / 2, a / -3, a / 0.5BD, b / 9 FROM (SELECT k, CAST(a AS DECIMAL(10, 2)) a, CAST(b AS DECIMAL(5, 0)) b FROM dq) ORDER BY k;

SELECT k, a / z, z / a, b / z FROM (SELECT k, CAST(a AS DECIMAL(10, 2)) a, CAST(b AS DECIMAL(5, 0)) b, CAST(z AS DECIMAL(4, 2)) z FROM dq) WHERE z <> 0 AND a <> 0 ORDER BY k;

SELECT k, a / z FROM dq ORDER BY k;

SELECT k, w / a, w / b, w / z, a / w FROM dq WHERE z <> 0 AND a <> 0 ORDER BY k;

SELECT k, h / a, h / 0.001BD, h / h, a / h FROM dq WHERE a <> 0 ORDER BY k;

SELECT k, h / 0.0000000001BD FROM dq WHERE k <> 1 AND k <> 6 ORDER BY k;

SELECT k, h / 0.0000000001BD FROM dq ORDER BY k;

SELECT k, round(h, 2), round(h, 1), round(h, 0), round(h), round(h, 3), round(h, 5), round(h, -1), round(h, -3) FROM dq ORDER BY k;

SELECT k, bround(h, 2), bround(h, 1), bround(h, 0) FROM dq ORDER BY k;

SELECT k, round(w / b, 2), round(w / b, 0), round(w, 1), round(a, 1), round(CAST(a AS DECIMAL(38, 20)), 1) FROM dq ORDER BY k;

SELECT typeof(round(h, 2)), typeof(round(h, 0)), typeof(round(w / b, 2)), typeof(CAST(1 AS DECIMAL(10, 2)) / 2), typeof(avg(h)) FROM dq GROUP BY 1, 2, 3, 4;

SELECT avg(a), avg(b), avg(w), avg(z) FROM dq;

SELECT k % 2 AS g, avg(a), avg(b), avg(w), avg(z), avg(h) FROM dq WHERE k BETWEEN 2 AND 5 GROUP BY 1 ORDER BY 1;

SELECT avg(x) FROM VALUES (0.00005BD), (0.00004BD) t(x);

SELECT avg(x), avg(-x) FROM VALUES (CAST(1 AS DECIMAL(38, 0))), (CAST(2 AS DECIMAL(38, 0))) t(x);

SELECT avg(CAST(x AS DECIMAL(38, 38))), avg(CAST(x AS DECIMAL(18, 18))) FROM VALUES (0.1BD), (0.2BD), (0.2BD) t(x);

SELECT avg(x) FROM VALUES (99999999999999999999999999999999999999BD), (99999999999999999999999999999999999999BD) t(x);

SELECT avg(CAST(id AS DECIMAL(20, 0))), avg(CAST(id AS DECIMAL(7, 2))), round(avg(CAST(id AS DECIMAL(7, 2))), 1) FROM range(1, 1001);
