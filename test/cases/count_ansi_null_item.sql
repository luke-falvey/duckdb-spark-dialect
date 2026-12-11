-- An item of the array constructor at a literal ordinal out of range (negative included) is NULL
-- (SimplifyExtractValueOps) but declared not nullable under ANSI (GetArrayItem.nullable, computeNullabilityFromArray),
-- as is a null-intolerant call over it: count counts every row without reading it, in a window too. Without ANSI it is
-- nullable, counted as NULL (4b conf-fuzz seed 109176). Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cni (id INT, k INT, s STRING, g STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO cni SELECT * FROM VALUES (1, 1, 'a', 'x', true), (2, NULL, NULL, 'y', false), (3, 2, 'b', NULL, NULL), (4, 3, NULL, NULL, true), (5, NULL, 'c', 'z', NULL) AS v(id, k, s, g, b);

SELECT count(array(-2147483648, k)[-1]) FROM cni;

SELECT count(array(1, k)[-1]), count(array(1, k)[2]), count(array(1, k)[5]), count(array(1, k)[1]) FROM cni;

SELECT count(array(1, 7)[5]) FROM cni;

SELECT count(array(1, k)[-1]) OVER () FROM cni LIMIT 1;

SELECT id, count(array(1, k)[-1]) OVER (PARTITION BY k) FROM cni ORDER BY id;

SELECT array(1, k)[-1] IS NULL, count(*) FROM cni GROUP BY 1;

SELECT count(DISTINCT array(1, k)[-1]) FROM cni;

SELECT sum(array(1, k)[5]) FROM cni;

SELECT count(array(1, k)[5] + 1) FROM cni;

SELECT count(array(s, g)[-1]) FROM cni;

SELECT count(array(1, k)[5]) FILTER (WHERE id > 2) FROM cni;

SELECT count(CAST(array(1, k)[5] AS STRING)) FROM cni;

SELECT count(coalesce(array(1, k)[5], 3)) FROM cni;

SELECT count(array(1, k)[5] + k) FROM cni;

SELECT k, count(array(s, g)[3]) FROM cni GROUP BY k ORDER BY k;

-- a CASE over the item is nullable (no ELSE, or a NULL one): its rows are read
SELECT count(CASE WHEN array(true, b)[5] THEN 1 END) FROM cni;

SELECT count(CASE WHEN array(true, b)[5] THEN 1 ELSE NULL END) FROM cni;

SELECT count(CASE WHEN array(true, b)[5] OR b THEN 1 END) FROM cni;

SELECT count(if(array(true, b)[5], 1, 2)) FROM cni;

SELECT count(DISTINCT array(1, k)[-1]) FROM cni WHERE id = 1;
