-- A FILTERed aggregate's argument and the ANSI divide check: Spark's DivModLike (IntegralDivide, Divide, Remainder)
-- evaluates each operand once, so a dividend used once is no common subexpression of the update expressions and the
-- FILTER protects it (min(CAST(f AS SMALLINT) div 100) FILTER (WHERE ...) casts no excluded row; conf-fuzz seed 9169).
-- A FILTERed DISTINCT aggregate (other than a duplicate-agnostic one, whose DISTINCT EliminateDistinct drops) goes
-- through RewriteDistinctAggregates, whose Expand evaluates the argument for every row; EliminateAggregateFilter drops
-- a FILTER that is a literal true or false first, but not a NULL one. Live 3.5.10, parquet tables.

-- @setup
CREATE TABLE fai_u (id INT, g STRING, ti TINYINT, f FLOAT, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO fai_u VALUES (1, 'a', 1, CAST('3.4028235E38' AS FLOAT), true), (2, 'a', 1, 2.0, NULL), (3, 'b', 2, 5.0, false);

SELECT count(*) FILTER (WHERE id > 1), min(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u;

SELECT count(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u;

SELECT count(CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE false) FROM fai_u;

SELECT count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT g, avg(DISTINCT CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE 1 > 2) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE CAST(NULL AS BOOLEAN)) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u WHERE id > 1 GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), count(DISTINCT id) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, count(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), count(id) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, max(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT) div 100) FILTER (WHERE CAST(NULL AS BOOLEAN)) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT) div 100) FILTER (WHERE b) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1), max(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1), min(CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1), sum(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT)) FILTER (WHERE b) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(CAST(f AS SMALLINT)) FILTER (WHERE id > 1), max(CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, min(DISTINCT CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, sum(CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, sum(CAST(f AS SMALLINT)) FILTER (WHERE id > 1), min(CAST(f AS SMALLINT)) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, sum(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u GROUP BY g ORDER BY g;

SELECT g, ti, min((CAST(f AS SMALLINT) div 100)) FILTER (WHERE CAST(NULL AS BOOLEAN)) AS a0 FROM fai_u GROUP BY g, ti ORDER BY g;

SELECT g, ti, min((CAST(f AS SMALLINT) div 100)) FILTER (WHERE CAST(NULL AS BOOLEAN)) AS a0, sum(month(date_sub(DATE '2000-01-31', 1))) AS a2 FROM fai_u WHERE b GROUP BY g, ti;

SELECT min(CAST(f AS SMALLINT) div 0) FILTER (WHERE CAST(NULL AS BOOLEAN)) FROM fai_u GROUP BY g, ti;

SELECT min(CAST(f AS SMALLINT) div 100) FILTER (WHERE CAST(NULL AS BOOLEAN)) FROM fai_u;

SELECT min(CAST(f AS SMALLINT) div 100) FILTER (WHERE false) FROM fai_u;

SELECT min(CAST(f AS SMALLINT) div 100) FILTER (WHERE id < 0) FROM fai_u;

SELECT min(id div CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), bit_or(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), max(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT max(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), max(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), max(CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), count(DISTINCT id) FROM fai_u;

SELECT g, min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), bit_and(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 2) FROM fai_u GROUP BY g ORDER BY g;

SELECT min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), first(CAST(f AS SMALLINT)) FILTER (WHERE id > 1) FROM fai_u;

SELECT max(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 1), min(DISTINCT CAST(f AS SMALLINT)) FILTER (WHERE id > 2) FROM fai_u;

SELECT min(DISTINCT CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1), max(DISTINCT CAST(f AS SMALLINT) div 100) FILTER (WHERE id > 1) FROM fai_u;

