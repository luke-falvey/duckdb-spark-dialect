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

