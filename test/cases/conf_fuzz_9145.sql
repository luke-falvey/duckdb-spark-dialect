-- ANSI conf-fuzz findings (seed 9145): expressions Spark 3.5 never evaluates. UnwrapCastInBinaryComparison folds a
-- comparison of a widened integral / BOOLEAN value with a literal outside its range (falseIfNotNull in a predicate,
-- FalseLiteral for <=>); Elt is never foldable, so PruneFilters drops it before a row reaches it; And evaluates its
-- right side only when its left one is not false (BETWEEN under OR). A parquet table, not a VALUES list: Spark evaluates
-- a plan over a LocalRelation early (ConvertToLocalRelation).

-- @setup
CREATE TABLE cf_t (id INT, si SMALLINT, a INT, i INT, dt DATE, ch STRING) USING parquet;

-- @setup
INSERT INTO cf_t VALUES (1, 300, -2147483648, 1, DATE'2024-01-01', 'x'), (0, 2, 0, 0, DATE'2024-01-02', '2024-01-01');

-- ===== UnwrapCastInBinaryComparison: a literal outside the narrower type's range =====
SELECT count(*) FROM cf_t WHERE equal_null(si * -128Y, 2147483648);

SELECT count(*) FROM cf_t WHERE si * -128Y = 2147483648;

SELECT count(*) FROM cf_t WHERE si * -128Y <=> 2147483648;

SELECT count(*) FROM cf_t WHERE si * -128Y > 2147483648;

SELECT count(*) FROM cf_t WHERE si * -128Y >= 40000;

SELECT count(*) FROM cf_t WHERE si * -128Y < -32769;

SELECT count(*) FROM cf_t WHERE si * -128Y = 2147483648 OR id > 5;

-- trueIfNotNull of a nullable value is isnotnull(value): evaluated
SELECT count(*) FROM cf_t WHERE si * -128Y < 2147483648;

-- at the edge of the range, or inside it: the comparison is evaluated
SELECT count(*) FROM cf_t WHERE si * -128Y = 32767;

SELECT count(*) FROM cf_t WHERE si * -128Y >= 32767.0;

SELECT count(*) FROM cf_t WHERE si * -128Y = 4000;

-- a fraction: = is falseIfNotNull, <=> FalseLiteral, > is evaluated
SELECT count(*) FROM cf_t WHERE si * -128Y = 3.5;

SELECT count(*) FROM cf_t WHERE si * -128Y <=> 3.5D;

SELECT count(*) FROM cf_t WHERE si * -128Y > 32767.5;

-- in a projection: <=> is FalseLiteral; = of a nullable value is evaluated
SELECT id, si * -128Y <=> 2147483648 FROM cf_t ORDER BY id;

SELECT id, si * -128Y = 2147483648 FROM cf_t ORDER BY id;

-- ===== a BOOLEAN cast to a number: its range is 0 to 1 =====
SELECT count(*) FROM cf_t WHERE CAST(dt >= to_date(ch) AS TINYINT) <=> 3Y;

SELECT count(*) FROM cf_t WHERE CAST(dt >= to_date(ch) AS TINYINT) = 3Y;

SELECT count(*) FROM cf_t WHERE CAST(dt >= to_date(ch) AS INT) <=> -1;

SELECT count(*) FROM cf_t WHERE CAST(dt >= to_date(ch) AS DOUBLE) <=> 0.5D;

SELECT id, CAST(dt >= to_date(ch) AS TINYINT) <=> 3Y FROM cf_t ORDER BY id;

SELECT count(*) FROM cf_t WHERE CAST(dt >= to_date(ch) AS TINYINT) <=> 1Y;

SELECT count(*) FROM cf_t WHERE CAST(dt >= to_date(ch) AS TINYINT) < 3Y;

-- ===== Elt is not foldable: no row reaches it, no error =====
SELECT elt(0, 'a', 'a') FROM cf_t WHERE false;

SELECT elt(0, 'a', 'a') FROM cf_t WHERE CAST(NULL AS BOOLEAN);

SELECT elt(3, 'a', 'b') FROM cf_t WHERE id > 5;

SELECT elt(0, 'a', 'a') FROM cf_t;

SELECT elt(2, 'a', 'b') FROM cf_t WHERE false;

-- its foldable children are folded (and raise) while optimizing
SELECT elt(1, 'a', CAST('x' AS INT)) FROM cf_t WHERE false;

SELECT elt(1 / 0, 'a', 'b') FROM cf_t WHERE false;

SELECT 1 / 0 FROM cf_t WHERE false;

-- ===== BETWEEN: the upper comparison only where the lower one is not false =====
SELECT id FROM cf_t WHERE -length('') BETWEEN id AND a - i OR id > 6 ORDER BY id;

SELECT id FROM cf_t WHERE -length('') NOT BETWEEN id AND a - i OR id > 6 ORDER BY id;

SELECT id, -length('') BETWEEN id AND a - i FROM cf_t ORDER BY id;

SELECT id FROM cf_t WHERE -length('') BETWEEN id AND a - i ORDER BY id;

SELECT id FROM cf_t WHERE id BETWEEN 0 AND id + 1 OR id > 6 ORDER BY id;
