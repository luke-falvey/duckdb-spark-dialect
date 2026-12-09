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

-- ===== a condition ConstantFolding evaluates: the whole If is folded first (its false value) =====
SELECT CAST(if(false, -0.0D, 0.0D) AS STRING), CAST(if(1 > 2, -0.0D, 0.0D) AS STRING), CAST(if(NULL, -0.0D, 0.0D) AS STRING);

SELECT id, CAST(if(false, -0.0D, 0.0D) AS STRING), CAST(nvl2(NULL, -0.0D, 0.0D) AS STRING), CAST(nvl2(CAST(NULL AS INT), -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT CAST(transform(array(1), x -> if(false, -0.0D, 0.0D))[0] AS STRING);

SELECT id, CAST(if(hour(TIMESTAMP'2024-01-01 05:00:00') = 5, -0.0D, 0.0D) AS STRING), CAST(if(hour(TIMESTAMP'2024-01-01 05:00:00') = 6, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(current_date() < DATE'2000-01-01', -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

-- a lambda's own condition reads its variable: not folded first
SELECT CAST(transform(array(1, 0), x -> if(x > 0, -0.0D, 0.0D)) AS STRING);

-- a one-row scalar subquery is inlined and folded
SELECT id, CAST(if((SELECT 1) > 2, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

-- plain array / string functions of literals are folded (the dialect's internal lambdas are not higher-order functions)
SELECT id, CAST(if(size(array_distinct(array(1))) > 5, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if(base64('a') = 'x', -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if((SELECT 1 LIMIT 1) > 5, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

-- a scalar subquery over an aggregate, a sort, a distinct or a filter is not inlined (live 3.5.10): not folded first
SELECT id, CAST(if((SELECT max(1)) > 5, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if((SELECT 1 ORDER BY 1) > 5, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if((SELECT DISTINCT 1) > 5, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;

SELECT id, CAST(if((SELECT 1 WHERE true) > 5, -0.0D, 0.0D) AS STRING) FROM range(2) t(id) ORDER BY id;
