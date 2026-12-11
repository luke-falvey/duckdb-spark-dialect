-- A higher-order function is never foldable in Spark, also over a constant array: an operand built on one is
-- evaluated for a row only, and only where the null-intolerant call reaches it (BinaryArithmetic evaluates its right
-- side only for a non-NULL left side), so si * transform(array(), x -> 0)[2] is NULL for a NULL si under ANSI
-- (conf-fuzz seed 109178). A foldable operand without one (array(1)[2]) still raises while optimizing. Live 3.5.10.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE hng (id INT, si SMALLINT, dl DECIMAL(38,18), ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO hng VALUES (1, 2, 1.5, array(1, 2)), (2, NULL, NULL, array(3));

SELECT id, si * transform(array(), x -> 0)[2] FROM hng WHERE id = 2;

SELECT id, si * element_at(transform(array(), x -> 0), 2) FROM hng WHERE id = 2;

SELECT id, si + transform(array(1), x -> x)[2] FROM hng WHERE id = 2;

SELECT count(DISTINCT (si * transform(array(), x -> 0)[2]) + dl) FROM hng WHERE id = 2;

SELECT count(DISTINCT si * transform(array(), x -> 0)[2]) FROM hng WHERE id > 100;

SELECT count(DISTINCT si * array(1)[2]) FROM hng WHERE id = 2;

SELECT id, si * transform(array(), x -> 0)[2] FROM hng ORDER BY id;
