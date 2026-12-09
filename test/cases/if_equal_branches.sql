-- SimplifyConditionals over equal values (Spark 3.5.10, live): If(c, t, f) with t semanticEquals f (after ConstantFolding,
-- c deterministic) is t, CaseWhen(..., else) is its else. Literal.equals reads -0.0 as 0.0 (nested too) and NaN as NaN,
-- so the choice shows in the sign of a zero. Nvl2 is an If.

-- ===== If keeps its true value =====
SELECT id, CAST(if(id > 0, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, 0.0D, -0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, -0.0D, 0.0D + 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, 1 / if(id > 0, -0.0D, 0.0D) IS NULL, CAST(if(id > 0, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, array(-0.0D), array(0.0D)) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, named_struct('a', -0.0D), named_struct('a', 0.0D)) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(nvl2(id, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(nvl2(id, 0.0D, -0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

-- ===== CaseWhen keeps its else =====
SELECT id, CAST(CASE WHEN id > 0 THEN -0.0D ELSE 0.0D END AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(CASE WHEN id > 0 THEN 0.0D ELSE -0.0D END AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(CASE WHEN id > 0 THEN -0.0D WHEN id > 5 THEN 0.0D ELSE 0.0D END AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(CASE WHEN id > 0 THEN array(-0.0D) ELSE array(0.0D) END AS STRING) FROM range(2) t(id) ORDER BY id;

-- ===== NaN, FLOAT, DECIMAL =====
SELECT id, CAST(if(id > 0, CAST('NaN' AS DOUBLE), -CAST('NaN' AS DOUBLE)) AS STRING) AS v FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, CAST('NaN' AS DOUBLE), 0.0D / 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, CAST('NaN' AS FLOAT), CAST('-NaN' AS FLOAT)) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, -CAST(0.0 AS FLOAT), CAST(0.0 AS FLOAT)) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(CASE WHEN id > 0 THEN -CAST(0.0 AS FLOAT) ELSE CAST(0.0 AS FLOAT) END AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, CAST(-0.0 AS DECIMAL(3, 1)), CAST(0.0 AS DECIMAL(3, 1))) AS STRING) FROM range(2) t(id) ORDER BY id;

-- ===== not folded: a nondeterministic condition, values that differ =====
SELECT id, CAST(if(rand(1) > 2, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, -0.0D, 1.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(id > 0, make_interval(0, 1), make_interval(0, 0, 0, 30)) AS STRING) FROM range(2) t(id) ORDER BY id;
