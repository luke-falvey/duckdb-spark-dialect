-- A fallible CTE column Spark inlines into a null-intolerant call is read once by an implicit or explicit cast of it:
-- hex(y) over an INT column y is hex(CAST(y AS BIGINT)), deferred like CAST(y + 0L AS STRING) where the call's earlier
-- child is NULL (the dialect's ANSI cast reads its input a second time for its error message: one use). abs(i) of
-- INT_MIN raises only where g is not NULL (4b conf-fuzz seed 109176). Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE lac (id INT, g STRING, i INT, bi BIGINT, s STRING) USING parquet;

-- @setup
INSERT INTO lac SELECT * FROM VALUES (1, 'x', 0, 0, '1'), (2, 'y', 2147483647, 9223372036854775807, 'true'), (3, 'x', -1, -9223372036854775808, '2024-01-01'), (5, NULL, -2147483648, 1, 'zz'), (6, 'F', 15, NULL, NULL), (7, 'z', NULL, -1, '0') AS v(id, g, i, bi, s);

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, hex(y)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(CAST(y AS BIGINT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, startswith(g, CAST(CAST(y AS SMALLINT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, contains(g, hex(y)), hex(y) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(bi) AS y FROM lac) SELECT id, endswith(g, hex(y)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, hex(y)) FROM c WHERE id > 4 ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(y AS STRING) || CAST(CAST(y AS BIGINT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id FROM c WHERE endswith(g, hex(y)) OR id = 5 ORDER BY id;

-- the other second reads: the divisor check's dividend, the subscript's bounds check, the ANSI null check of a cast
WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(y div 2 AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(10 div y AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(array(1, 2)[y] AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(y % 3 AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, CAST(s AS INT) AS y FROM lac) SELECT id, endswith(g, CAST(y + 1 AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, upper(s) AS y FROM lac) SELECT id, endswith(g, CAST(date_add(DATE'2024-01-01', CAST(y AS INT)) AS STRING)) FROM c ORDER BY id;

-- a second, strict use keeps the column eager
WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, hex(y)), y FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, hex(y)) AND y > 0 FROM c ORDER BY id;

-- a column read once, in a CASE branch never taken: element_at's index 0 raises in either mode (strictIndex), never
-- here (CI seed 9175)
WITH c AS (SELECT id, i AS k, g, ~id AS x, g || element_at(array(id, i), 0) AS y FROM lac) SELECT CASE WHEN equal_null(0 & 0, k) THEN y WHEN isnotnull(x) THEN -1 WHEN CAST(NULL AS BOOLEAN) THEN 5S ELSE if((CAST(x AS BOOLEAN) OR true), (~0), (~(x ^ k))) END AS r FROM c ORDER BY id;
