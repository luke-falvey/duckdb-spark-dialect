-- Decimal + / - / * under ANSI raises NUMERIC_VALUE_OUT_OF_RANGE from the result it computes (Decimal.toPrecision
-- without nullOnOverflow), only where Spark evaluates the arithmetic: a comparison's right side only where its left
-- side is not NULL, whatever the operand expressions (1 / d, 5 div i). Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE dax_t (id INT, k INT, d DECIMAL(10, 2), dl0 DECIMAL(38, 0), i INT, ds DECIMAL(20, 2)) USING parquet;

-- @setup
INSERT INTO dax_t VALUES (1, NULL, 0.00, 5, 0, 1.00), (2, 5, 1.00, 7, 1, 2.00), (3, 1, 2.00, NULL, 2, 3.00);

-- @setup
CREATE TABLE dax_big (id INT, a DECIMAL(38, 0), b DECIMAL(38, 0), c DECIMAL(20, 10)) USING parquet;

-- @setup
INSERT INTO dax_big VALUES (1, 99999999999999999999999999999999999999, 1, 1234567890.0123456789), (2, 5, 7, NULL), (3, NULL, 3, 0.5);

SELECT id, k <= dl0 * (1 / d) FROM dax_t ORDER BY id;

SELECT id, k <= dl0 + (1 / d) FROM dax_t ORDER BY id;

SELECT id, k <= dl0 - (1 / d) FROM dax_t ORDER BY id;

SELECT id, k <= (1 / d) * dl0 FROM dax_t ORDER BY id;

SELECT id, k <= ds * (1 / d) FROM dax_t ORDER BY id;

SELECT id, k <= dl0 * (5 div i) FROM dax_t ORDER BY id;

SELECT id, k <= ds + (5 div i) FROM dax_t ORDER BY id;

SELECT id FROM dax_t WHERE k <= dl0 * (1 / d) ORDER BY id;

SELECT id, k <= CAST(dl0 AS DECIMAL(30, 0)) * (1 / d) FROM dax_t ORDER BY id;

SELECT id, k <= CAST(dl0 AS DECIMAL(36, 0)) + (1 / d) FROM dax_t ORDER BY id;

-- the overflow itself (wide sum, wide product, rescaled product)
SELECT id, a + b FROM dax_big ORDER BY id;

SELECT id, a - (-b) FROM dax_big ORDER BY id;

SELECT id, a * b FROM dax_big ORDER BY id;

SELECT id, c * c FROM dax_big ORDER BY id;

SELECT id, a + c FROM dax_big ORDER BY id;

SELECT id, CASE WHEN id = 2 THEN a * b ELSE 0 END FROM dax_big ORDER BY id;

SELECT id, try_add(a, b), try_multiply(a, a) FROM dax_big ORDER BY id;
