-- And / Or with an operand that is never NULL (IS [NOT] NULL, <=>, isnull) before operands that can raise: the
-- dialect evaluates the later operands only where that one does not decide (CASE WHEN x THEN true ELSE rest END),
-- as Spark's Or / And do; nested under IS NULL these planned exponentially before. Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE aon_t (id INT, s STRING, t STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO aon_t VALUES (1, '0', '5', true), (2, '5', '0', false), (3, NULL, '2', NULL), (4, '7', NULL, true), (5, '10', '0', false), (6, '2', '9', NULL), (7, NULL, '0', true);

SELECT id, (CAST(s AS INT) > 1 OR (10 DIV CAST(t AS INT) > 1)) IS NULL OR CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 OR (10 DIV CAST(t AS INT) > 1)) IS NULL OR CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR (10 DIV CAST(t AS INT) > 1)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR (10 DIV CAST(t AS INT) > 1)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 OR (b)) IS NULL OR CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 OR (b)) IS NULL OR CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR (b)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR ((CAST(s AS INT) > 1 OR (b)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9)) IS NULL OR CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1)) IS NOT NULL AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1)) IS NOT NULL AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 AND (b)) IS NOT NULL AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 AND (b)) IS NOT NULL AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND (b)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND ((CAST(s AS INT) > 1 AND (b)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9)) IS NOT NULL AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, b IS NULL OR CAST(s AS INT) > 3 OR (10 DIV CAST(t AS INT) > 1) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE b IS NULL OR CAST(s AS INT) > 3 OR (10 DIV CAST(t AS INT) > 1) ORDER BY id;

SELECT id, b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (10 DIV CAST(t AS INT) > 1))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (10 DIV CAST(t AS INT) > 1))) ORDER BY id;

SELECT id, b IS NULL OR CAST(s AS INT) > 3 OR (b) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE b IS NULL OR CAST(s AS INT) > 3 OR (b) ORDER BY id;

SELECT id, b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (b))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (b IS NULL OR CAST(s AS INT) > 3 OR (b))) ORDER BY id;

SELECT id, s IS NOT NULL AND CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE s IS NOT NULL AND CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1) ORDER BY id;

SELECT id, s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (10 DIV CAST(t AS INT) > 1))) ORDER BY id;

SELECT id, s IS NOT NULL AND CAST(s AS INT) > 1 AND (b) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE s IS NOT NULL AND CAST(s AS INT) > 1 AND (b) ORDER BY id;

SELECT id, s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (b))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (s IS NOT NULL AND CAST(s AS INT) > 1 AND (b))) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 OR (t <=> '5') OR (10 DIV CAST(t AS INT) > 1) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 OR (t <=> '5') OR (10 DIV CAST(t AS INT) > 1) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (10 DIV CAST(t AS INT) > 1))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (10 DIV CAST(t AS INT) > 1))) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 OR (t <=> '5') OR (b) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 OR (t <=> '5') OR (b) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (b))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (CAST(s AS INT) > 1 OR (t <=> '5') OR (b))) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 AND (t IS NULL) AND (10 DIV CAST(t AS INT) > 1) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 AND (t IS NULL) AND (10 DIV CAST(t AS INT) > 1) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (10 DIV CAST(t AS INT) > 1))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (10 DIV CAST(t AS INT) > 1))) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 AND (t IS NULL) AND (b) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 AND (t IS NULL) AND (b) ORDER BY id;

SELECT id, CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (b))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (CAST(s AS INT) > 1 AND (t IS NULL) AND (b))) ORDER BY id;

SELECT id, isnull(b) OR (10 DIV CAST(t AS INT) > 1) OR CAST(t AS INT) = 2 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE isnull(b) OR (10 DIV CAST(t AS INT) > 1) OR CAST(t AS INT) = 2 ORDER BY id;

SELECT id, isnull(b) OR (isnull(b) OR (isnull(b) OR (10 DIV CAST(t AS INT) > 1) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE isnull(b) OR (isnull(b) OR (isnull(b) OR (10 DIV CAST(t AS INT) > 1) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2 ORDER BY id;

SELECT id, isnull(b) OR (b) OR CAST(t AS INT) = 2 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE isnull(b) OR (b) OR CAST(t AS INT) = 2 ORDER BY id;

SELECT id, isnull(b) OR (isnull(b) OR (isnull(b) OR (b) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE isnull(b) OR (isnull(b) OR (isnull(b) OR (b) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2) OR CAST(t AS INT) = 2 ORDER BY id;

SELECT id, t <=> '0' OR (10 DIV CAST(t AS INT) > 1) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE t <=> '0' OR (10 DIV CAST(t AS INT) > 1) ORDER BY id;

SELECT id, t <=> '0' OR (t <=> '0' OR (t <=> '0' OR (10 DIV CAST(t AS INT) > 1))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE t <=> '0' OR (t <=> '0' OR (t <=> '0' OR (10 DIV CAST(t AS INT) > 1))) ORDER BY id;

SELECT id, t <=> '0' OR (b) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE t <=> '0' OR (b) ORDER BY id;

SELECT id, t <=> '0' OR (t <=> '0' OR (t <=> '0' OR (b))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE t <=> '0' OR (t <=> '0' OR (t <=> '0' OR (b))) ORDER BY id;

SELECT id, NOT (t <=> '0') AND (10 DIV CAST(t AS INT) > 1) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE NOT (t <=> '0') AND (10 DIV CAST(t AS INT) > 1) ORDER BY id;

SELECT id, NOT (t <=> '0') AND (NOT (t <=> '0') AND (NOT (t <=> '0') AND (10 DIV CAST(t AS INT) > 1))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE NOT (t <=> '0') AND (NOT (t <=> '0') AND (NOT (t <=> '0') AND (10 DIV CAST(t AS INT) > 1))) ORDER BY id;

SELECT id, NOT (t <=> '0') AND (b) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE NOT (t <=> '0') AND (b) ORDER BY id;

SELECT id, NOT (t <=> '0') AND (NOT (t <=> '0') AND (NOT (t <=> '0') AND (b))) AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE NOT (t <=> '0') AND (NOT (t <=> '0') AND (NOT (t <=> '0') AND (b))) ORDER BY id;


-- the decision as an earlier operand of an enclosing And / Or (tested, not copied, by the later operand's guard)

SELECT id, (s IS NOT NULL AND (10 DIV CAST(t AS INT) > 1)) OR CAST(s AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NOT NULL AND (10 DIV CAST(t AS INT) > 1)) OR CAST(s AS INT) < 9 ORDER BY id;

SELECT id, (s IS NOT NULL AND ((s IS NOT NULL AND ((s IS NOT NULL AND (10 DIV CAST(t AS INT) > 1)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NOT NULL AND ((s IS NOT NULL AND ((s IS NOT NULL AND (10 DIV CAST(t AS INT) > 1)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9 ORDER BY id;

SELECT id, (s IS NOT NULL AND (b)) OR CAST(s AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NOT NULL AND (b)) OR CAST(s AS INT) < 9 ORDER BY id;

SELECT id, (s IS NOT NULL AND ((s IS NOT NULL AND ((s IS NOT NULL AND (b)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NOT NULL AND ((s IS NOT NULL AND ((s IS NOT NULL AND (b)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9)) OR CAST(s AS INT) < 9 ORDER BY id;

SELECT id, (s IS NULL OR (10 DIV CAST(t AS INT) > 1)) AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NULL OR (10 DIV CAST(t AS INT) > 1)) AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (s IS NULL OR ((s IS NULL OR ((s IS NULL OR (10 DIV CAST(t AS INT) > 1)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NULL OR ((s IS NULL OR ((s IS NULL OR (10 DIV CAST(t AS INT) > 1)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (s IS NULL OR (b)) AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NULL OR (b)) AND CAST(t AS INT) < 9 ORDER BY id;

SELECT id, (s IS NULL OR ((s IS NULL OR ((s IS NULL OR (b)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9 AS r FROM aon_t ORDER BY id;

SELECT id FROM aon_t WHERE (s IS NULL OR ((s IS NULL OR ((s IS NULL OR (b)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9)) AND CAST(t AS INT) < 9 ORDER BY id;

-- a chain of null tests before a raising operand: guarded once
SELECT id FROM aon_t WHERE s IS NULL OR t IS NULL OR b IS NULL OR 10 DIV CAST(t AS INT) > CAST(s AS INT) ORDER BY id;
