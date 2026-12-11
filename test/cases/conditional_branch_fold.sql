-- Spark's ConstantFolding leaves a foldable expression whose evaluation fails unfolded inside a conditional expression
-- (If / CaseWhen / Coalesce / NaNvl that is not foldable: every child, the condition too, is a conditional branch), and
-- an And / Or there reaches it only where the operands before it do not decide; outside one it raises at planning.
-- count_if(x) is count(if(x, null, ...)) (NullIf), so count_if(NOT (isnan(id) AND '')) is 8 (fuzz seed 9172).
-- Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cbf_t (id INT, g STRING) USING parquet;

-- @setup
INSERT INTO cbf_t VALUES (1, 'a'), (2, NULL), (3, 'true'), (NULL, 'x');

SELECT count_if(NOT (isnan(id) AND '')) FROM cbf_t;

SELECT count_if(NOT (isnan(id) AND CAST('abc' AS BOOLEAN))) FROM cbf_t;

SELECT count(if(NOT (isnan(id) AND ''), 1, NULL)) FROM cbf_t;

SELECT sum(if(NOT (isnan(id) AND ''), 1, 0)) FROM cbf_t;

SELECT sum(if(isnan(id) AND '', 1, 0)) FROM cbf_t;

SELECT id, if(NOT (isnan(id) AND ''), 1, 0) FROM cbf_t ORDER BY id;

SELECT id, CASE WHEN id > 1 THEN NOT (isnan(id) AND '') END FROM cbf_t ORDER BY id;

SELECT id, if(id > 0, NOT (isnan(id) OR ''), NULL) FROM cbf_t ORDER BY id;

SELECT id, nvl(NOT (isnan(id) AND ''), true) FROM cbf_t ORDER BY id;

SELECT id, coalesce(NOT (isnan(id) AND 1 div 0 = 1), false) FROM cbf_t ORDER BY id;

SELECT id, if(NOT (id IS NULL OR 1 div 0 = 1), 'a', 'b') FROM cbf_t ORDER BY id;

SELECT id, NOT (isnan(id) AND '') FROM cbf_t ORDER BY id;

SELECT id, NOT (isnan(id) AND 1 div 0 = 1) FROM cbf_t ORDER BY id;

SELECT id, if(NOT (id > 0 AND 1 div 0 = 1), 'a', 'b') FROM cbf_t ORDER BY id;
