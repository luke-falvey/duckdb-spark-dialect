-- A decimal division under ANSI raises NUMERIC_VALUE_OUT_OF_RANGE from the quotient it computes (Decimal.toPrecision
-- without nullOnOverflow), only where Spark divides: a comparison's right side only where its left side is not NULL,
-- whatever the divisor expression (dl0 / (d - 0.00), dl0 / (1 / d), dl0 / element_at(array(d), 1)). The zero check
-- still raises DIVIDE_BY_ZERO where the division runs. Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE ddx_t (id INT, k INT, d DECIMAL(10, 2), dl0 DECIMAL(38, 0), i INT) USING parquet;

-- @setup
INSERT INTO ddx_t VALUES (1, NULL, 0.00, 5, 0), (2, 5, 1.00, 7, 1), (3, 1, 2.00, NULL, 2);

-- @setup
CREATE TABLE ddx_n (id INT, k INT) USING parquet;

-- @setup
INSERT INTO ddx_n VALUES (1, NULL), (2, NULL);

-- @setup
CREATE TABLE ddx_big (id INT, k INT, big DECIMAL(38, 0), small DECIMAL(38, 10)) USING parquet;

-- @setup
INSERT INTO ddx_big VALUES (1, NULL, 99999999999999999999999999999999999999, 0.0000000001), (2, 1, 10, 3.0000000000);

SELECT id, k <= dl0 / (d - 0.00) FROM ddx_t ORDER BY id;

SELECT id, k <= dl0 / d FROM ddx_t ORDER BY id;

SELECT id, k <= dl0 / element_at(array(d), 1) FROM ddx_t ORDER BY id;

SELECT id, k <= dl0 / (1 / d) FROM ddx_t ORDER BY id;

SELECT id, k <= dl0 / (5 div i) FROM ddx_t ORDER BY id;

SELECT id, k <= (10 % d) / dl0 FROM ddx_t ORDER BY id;

SELECT id, k <= dl0 / (10 % d) FROM ddx_t ORDER BY id;

SELECT id FROM ddx_t WHERE k <= dl0 / (d - 0.00) ORDER BY id;

-- the overflow: raised where the quotient is computed, NULL without ANSI
SELECT id, big / small FROM ddx_big ORDER BY id;

SELECT id, k <= big / small FROM ddx_big ORDER BY id;

SELECT id, k <= big / (small - 0.0) FROM ddx_big ORDER BY id;

SELECT id, try_divide(big, small) FROM ddx_big ORDER BY id;

-- a foldable subtree that fails stays unfolded (ConstantFolding keeps it under a conditional): once per branch, Spark's
-- codegen does not hoist it
SELECT id, CASE WHEN k IS NULL THEN NULL ELSE CAST('x' AS INT) - CAST('x' AS INT) END FROM ddx_n ORDER BY id;
