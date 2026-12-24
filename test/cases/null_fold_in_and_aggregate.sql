-- NullPropagation / OptimizeIn folds that never evaluate the other side (live 3.5.10 goldens, over a table):
-- EqualNullSafe(agg, NULL) is IsNull(agg), false for a non-nullable aggregate (count), which is then not computed;
-- an IN list whose values are all NULL (after ConstantFolding: one distinct value) is EqualTo(v, NULL), NULL.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE nfi_t (i INT, x INT, s STRING, g INT) USING parquet;

-- @setup
INSERT INTO nfi_t VALUES (0, 1, 'a', 1), (1, NULL, NULL, 1), (2, 3, '5', 2);

SELECT count(1 DIV i) <=> NULL FROM nfi_t;

SELECT count(1 DIV i) <=> NULL, count(*) FROM nfi_t;

SELECT NULL <=> count(1 DIV i) FROM nfi_t;

SELECT count(1 DIV i) <=> CAST(NULL AS BIGINT) FROM nfi_t;

SELECT count(1 DIV i) IS DISTINCT FROM NULL FROM nfi_t;

SELECT count(DISTINCT 1 DIV i) <=> NULL FROM nfi_t;

SELECT g FROM nfi_t GROUP BY g HAVING count(1 DIV i) <=> NULL ORDER BY g;

SELECT g FROM nfi_t GROUP BY g HAVING NOT (count(1 DIV i) <=> NULL) ORDER BY g;

SELECT g, count(1 DIV i) <=> NULL, count(x) FROM nfi_t GROUP BY g ORDER BY g;

SELECT sum(1 DIV i) <=> NULL FROM nfi_t;

SELECT sum(x) <=> NULL FROM nfi_t WHERE i > 0;

SELECT max(x) <=> CAST(NULL AS INT) FROM nfi_t WHERE i = 1;

SELECT i, (1 DIV i) IN (NULL) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (NULL, NULL) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (CAST(NULL AS INT)) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (NULL + 1) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (NULL, CAST(NULL AS STRING)) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) NOT IN (NULL) FROM nfi_t ORDER BY i;

SELECT i FROM nfi_t WHERE (1 DIV i) IN (NULL) ORDER BY i;

SELECT i FROM nfi_t WHERE NOT ((1 DIV i) IN (NULL)) ORDER BY i;

SELECT i, coalesce((1 DIV i) IN (NULL), true) FROM nfi_t ORDER BY i;

SELECT i, array(CAST(s AS INT)) IN (NULL) FROM nfi_t ORDER BY i;

SELECT i, array(1 DIV i) IN (NULL) FROM nfi_t ORDER BY i;

SELECT i, named_struct('a', 1 DIV i) IN (NULL) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (NULL, 1) FROM nfi_t ORDER BY i;

SELECT i, x IN (NULL) FROM nfi_t ORDER BY i;

SELECT i, x NOT IN (NULL, NULL + 1) FROM nfi_t ORDER BY i;


-- not where Spark evaluates the value first (ConstantFolding of a foldable value; ConvertToLocalRelation over local
-- data, except an aggregate's arguments), nor for a list item Spark never makes a NULL literal (a higher-order
-- function); a foldable item ConstantFolding makes NULL is one (round(NULL), size(NULL), array_union(NULL, a))

SELECT (1 DIV 0) IN (NULL);

SELECT (1 DIV 0) NOT IN (NULL);

SELECT (1 DIV 0) IN (CAST(NULL AS INT));

SELECT CASE WHEN (1 DIV 0) IN (NULL) THEN 1 ELSE 2 END;

SELECT (1 DIV x) IN (NULL) FROM (SELECT 0 AS x);

SELECT (1 DIV x) IN (NULL) FROM VALUES (0) AS v(x);

SELECT i, (1 DIV i) IN (NULL) FROM range(2) t(i) ORDER BY i;

SELECT i, array(1 DIV i) IN (transform(CAST(NULL AS ARRAY<INT>), y -> y)) FROM nfi_t ORDER BY i;

SELECT count(1 DIV x) <=> NULL FROM VALUES (0) AS v(x);

SELECT count(1 DIV x) IS NULL FROM VALUES (0) AS v(x);

WITH c AS (SELECT * FROM VALUES (0) AS v(x)) SELECT y IS NULL FROM (SELECT (1 DIV x) IN (NULL) AS y FROM c);

SELECT count((1 DIV x) IN (NULL)) FROM VALUES (0) AS v(x);

SELECT i, (1 DIV i) IN (round(NULL)) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (greatest(NULL, NULL)) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (CAST(NULL AS STRING) || 'a') FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (size(CAST(NULL AS ARRAY<INT>))) FROM nfi_t ORDER BY i;

SELECT i, (1 DIV i) IN (NULL + (1 DIV 0)) FROM nfi_t ORDER BY i;

SELECT i, array(1 DIV i) IN (array_union(CAST(NULL AS ARRAY<INT>), array(1))) FROM nfi_t ORDER BY i;
