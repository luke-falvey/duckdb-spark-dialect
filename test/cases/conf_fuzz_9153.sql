-- ANSI conf-fuzz finding (seed 9153): ReplaceNullWithFalseInPredicate rewrites a Boolean CASE's values in a predicate,
-- after UnwrapCastInBinaryComparison made a comparison that is never true falseIfNotNull (CAST(k AS DOUBLE) = 0.1):
-- CASE WHEN c THEN false END is false and the filter is pruned, c never evaluated (a DIVIDE_BY_ZERO in it does not
-- raise). A parquet table, not a VALUES list: Spark evaluates a plan over a LocalRelation early.

-- @setup
CREATE TABLE cf53_t (id INT, k INT, a INT, bi BIGINT) USING parquet;

-- @setup
INSERT INTO cf53_t VALUES (1, 1, 5, 0), (2, 3, 7, 2), (3, NULL, 0, 0);

SELECT id FROM cf53_t WHERE CASE WHEN a IN (0, id, id div bi) THEN 0.1D = k END ORDER BY id;

SELECT id FROM cf53_t WHERE CASE WHEN a IN (0, id, id div bi) THEN 0.1D = k ELSE false END ORDER BY id;

SELECT id FROM cf53_t WHERE if(a IN (0, id, id div bi), 0.1D = k, false) ORDER BY id;

SELECT id FROM cf53_t WHERE CASE WHEN a IN (0, id, id div bi) THEN k = 2147483648 END ORDER BY id;

-- the control: a comparison that can be true, so the condition is evaluated (DIVIDE_BY_ZERO under ANSI)
SELECT id FROM cf53_t WHERE CASE WHEN a IN (0, id, id div bi) THEN k = 1 END ORDER BY id;

-- a branch value that can be true keeps the CASE (and its condition)
SELECT id FROM cf53_t WHERE CASE WHEN a IN (0, id, id div bi) THEN 0.1D = k WHEN id > 1 THEN true END ORDER BY id;

-- under an OR the CASE is still a predicate operand
SELECT id FROM cf53_t WHERE CASE WHEN a IN (0, id, id div bi) THEN 0.1D = k END OR id > 5 ORDER BY id;

-- not in a projection: there the value is NULL or false per row and the condition is evaluated
SELECT id, CASE WHEN a IN (0, id, id div bi) THEN 0.1D = k END FROM cf53_t ORDER BY id;
