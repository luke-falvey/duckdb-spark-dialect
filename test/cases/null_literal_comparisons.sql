-- A comparison or NullIntolerant call with a NULL literal operand is NULL before ConstantFolding evaluates its other
-- operands (NullPropagation runs first): a failing string cast on the other side is never evaluated under ANSI. A cast
-- of NULL counts as a literal, and so does a projection's NULL-literal column that CollapseProject /
-- PushDownPredicates / InlineCTE / PushProjectionThroughUnion inline before NullPropagation. A NULL that only
-- ConstantFolding produces (nullif(1, 1), if(true, NULL, 1)), <=> (not NullIntolerant), and a column that only
-- FoldablePropagation carries (a join's condition, below a LIMIT, the nullable side of an outer join) are folded
-- whole and raise. Live 3.5.10, parquet tables; conf-fuzz seed 9168.

-- @setup
CREATE TABLE nlc (id INT, y STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO nlc VALUES (1, NULL, NULL), (7, NULL, true), (8, 'a', false);

WITH c AS (SELECT id, NULL y FROM nlc) SELECT id FROM c WHERE '' <> contains(y, y) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) y FROM nlc) SELECT id FROM c WHERE '' <> contains(y, y) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS BOOLEAN) y FROM nlc) SELECT id FROM c WHERE '' <> y OR id > 6 ORDER BY id;

WITH c AS (SELECT id, NULL y FROM nlc) SELECT id, '' <> contains(y, y) AS r FROM c ORDER BY id;

WITH c AS (SELECT id, NULL y FROM nlc) SELECT id FROM c WHERE '' <> (y IS NULL) OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, NULL y FROM nlc) c WHERE '' <> contains(y, 'a') OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nlc) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nlc) c WHERE 'a' = z + 1 OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) + 1 z FROM nlc) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nlc) c WHERE CAST('a' AS INT) = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS STRING) z FROM nlc) c WHERE CAST('a' AS INT) + length(z) > 0 OR id > 6 ORDER BY id;

SELECT z = 'a' FROM (SELECT id, CAST(NULL AS INT) z FROM nlc) c;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nlc UNION ALL SELECT id, CAST(NULL AS INT) z FROM nlc) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, nullif(1, 1) z FROM nlc) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, if(true, NULL, 1) z FROM nlc) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nlc) c WHERE 'a' <=> z OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, CAST(NULL AS INT) z FROM nlc ORDER BY id LIMIT 5) c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT t1.id FROM nlc t1 JOIN (SELECT id, CAST(NULL AS INT) z FROM nlc) c ON 'a' = c.z OR t1.id = c.id ORDER BY 1;

SELECT c.id FROM nlc t2 LEFT JOIN (SELECT id, CAST(NULL AS INT) z FROM nlc) c USING (id) WHERE 'a' = c.z OR c.id > 6 ORDER BY 1;

SELECT 'a' = CAST(NULL AS INT), 'a' < CAST(NULL AS INT), 'a' >= CAST(NULL AS BIGINT), 'a' <> CAST(NULL AS SMALLINT) FROM nlc;

SELECT id FROM nlc WHERE 'a' = CAST(NULL AS INT) OR id > 6 ORDER BY id;

SELECT 'a' = CAST(NULL AS DOUBLE), CAST(NULL AS INT) = 'a', CAST(NULL AS INT) + 'a', '' = CAST(NULL AS BOOLEAN) FROM nlc;

SELECT 'a' = nullif(1, 1) FROM nlc;

SELECT '' <=> CAST(NULL AS BOOLEAN) FROM nlc;

SELECT 'x' = b FROM nlc;

SELECT t1.id FROM nlc t1 JOIN nlc t2 ON '' <> contains(NULL, NULL) OR t1.id = t2.id ORDER BY 1;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nlc) SELECT id FROM c WHERE round(z, CAST('a' AS INT)) > 0 OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nlc) SELECT id FROM c WHERE bround(z, CAST('a' AS INT)) > 0 OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) w FROM nlc) SELECT id FROM c WHERE upper(w) <> CAST(CAST('a' AS INT) AS STRING) OR id > 6 ORDER BY id;

SELECT id FROM (SELECT id, z FROM (SELECT id, CAST(NULL AS INT) z FROM nlc) c0) c WHERE 'a' = z OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS INT) z FROM nlc) SELECT id FROM c WHERE make_date(z, CAST('a' AS INT), 1) IS NULL AND id > 6 ORDER BY id;

WITH l AS (SELECT * FROM VALUES (1), (2) AS v(id)), c AS (SELECT l.id, CAST(NULL AS INT) z FROM l) SELECT id FROM c WHERE 'a' = z OR id > 6 ORDER BY id;

SELECT round(CAST(NULL AS INT), CAST('a' AS INT)) FROM nlc;

SELECT round(NULL, CAST('a' AS INT)), id FROM nlc ORDER BY id;

SELECT bround(CAST(NULL AS DOUBLE), CAST('a' AS INT)) FROM nlc;

SELECT id FROM nlc WHERE round(CAST(NULL AS INT), CAST('a' AS INT)) IS NULL ORDER BY id;

SELECT id, round(CAST(NULL AS INT), 1), bround(CAST(NULL AS DOUBLE), 0), round(CAST(id AS DOUBLE), NULL) FROM nlc ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) w FROM nlc) SELECT id, concat(w, CAST(CAST('a' AS INT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) w FROM nlc) SELECT id FROM c WHERE concat(w, CAST(CAST('a' AS INT) AS STRING)) = 'x' OR id > 6 ORDER BY id;

WITH c AS (SELECT id, CAST(NULL AS STRING) w FROM nlc) SELECT id, concat(w, 'x'), w || y FROM c, (SELECT 'q' y) ORDER BY id;
