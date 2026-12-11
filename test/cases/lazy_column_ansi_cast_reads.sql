-- A fallible CTE column Spark inlines into a null-intolerant call is read once by an implicit or explicit cast of it:
-- hex(y) over an INT column y is hex(CAST(y AS BIGINT)), deferred like CAST(y + 0L AS STRING) where the call's earlier
-- child is NULL (the dialect's ANSI cast reads its input a second time for its error message: one use). abs(i) of
-- INT_MIN raises only where g is not NULL (4b conf-fuzz seed 109176). Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE lac (id INT, g STRING, i INT, bi BIGINT) USING parquet;

-- @setup
INSERT INTO lac SELECT * FROM VALUES (1, 'x', 0, 0), (2, 'y', 2147483647, 9223372036854775807), (3, 'x', -1, -9223372036854775808), (5, NULL, -2147483648, 1), (6, 'F', 15, NULL), (7, 'z', NULL, -1) AS v(id, g, i, bi);

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, hex(y)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(CAST(y AS BIGINT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, startswith(g, CAST(CAST(y AS SMALLINT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, contains(g, hex(y)), hex(y) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(bi) AS y FROM lac) SELECT id, endswith(g, hex(y)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, hex(y)) FROM c WHERE id > 4 ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id, endswith(g, CAST(y AS STRING) || CAST(CAST(y AS BIGINT) AS STRING)) FROM c ORDER BY id;

WITH c AS (SELECT id, g, abs(i) AS y FROM lac) SELECT id FROM c WHERE endswith(g, hex(y)) OR id = 5 ORDER BY id;
