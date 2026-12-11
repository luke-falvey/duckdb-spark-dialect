-- Under ANSI a string compared with (or coerced to) another type is an ANSI Cast: CAST_INVALID_INPUT for a string
-- that does not convert, naming the value and both types ("The value 'zz' of the type "STRING" cannot be cast to
-- "DOUBLE""; seed 9167 #5), only where the comparison is evaluated. Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE isc_t (id INT, s STRING, d DATE, t TIMESTAMP, b BOOLEAN, x DECIMAL(5, 3), f FLOAT) USING parquet;

-- @setup
INSERT INTO isc_t VALUES (1, 'zz', DATE'2020-01-01', TIMESTAMP'2020-01-01 00:00:00', true, 1.5, 1.5), (2, '1', DATE'2020-01-02', TIMESTAMP'2020-01-02 00:00:00', false, 2.5, 2.5), (3, NULL, NULL, NULL, NULL, NULL, NULL);

SELECT id, s = d FROM isc_t WHERE id > 1 ORDER BY id;

SELECT id, s = d FROM isc_t WHERE id = 1;

SELECT id, s = t FROM isc_t ORDER BY id;

SELECT id, s = b FROM isc_t ORDER BY id;

SELECT id, s = x FROM isc_t ORDER BY id;

SELECT id, s = f FROM isc_t ORDER BY id;

SELECT id, s < x FROM isc_t WHERE id > 1 ORDER BY id;

SELECT id, s IN (x, 2.5) FROM isc_t WHERE id > 1 ORDER BY id;

SELECT id, s + 1 FROM isc_t ORDER BY id;

SELECT id, s + 1 FROM isc_t WHERE id > 1 ORDER BY id;

SELECT id, coalesce(s, 1.5) FROM isc_t ORDER BY id;

SELECT id, CASE WHEN id = 2 THEN s = x END FROM isc_t ORDER BY id;

SELECT id, if(id > 1, s, x) FROM isc_t ORDER BY id;

SELECT 'a,b00' = CAST(x AS DECIMAL(5, 3)) FROM isc_t;

SELECT bool_or('a,b' || 0 || 0 = CAST(s || NULL AS DECIMAL(5, 3))) FROM isc_t GROUP BY id;

-- PushFoldableIntoBranches pushes the Cast (implicit or written) into a conditional's branches: branches that fold to
-- one value leave no CASE, so its raising condition is not evaluated; different values keep it
-- @setup
CREATE TABLE isc_c (i INT, d DATE, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO isc_c VALUES (0, DATE'2020-01-01', true), (1, DATE'2020-01-02', false);

SELECT CASE WHEN 1 DIV i > 0 THEN '1' ELSE '1.0' END = 1.0 FROM isc_c ORDER BY i;

SELECT CASE WHEN 1 DIV i > 0 THEN '2020-01-01' ELSE '2020-01-01 00:00:00' END = d FROM isc_c ORDER BY i;

SELECT CASE WHEN 1 DIV i > 0 THEN 'true' ELSE 'TRUE' END = b FROM isc_c ORDER BY i;

SELECT CAST(CASE WHEN 1 DIV i > 0 THEN '1' ELSE '1.0' END AS DOUBLE) FROM isc_c ORDER BY i;

SELECT CAST(CASE WHEN 1 DIV i > 0 THEN '1' ELSE '1.0' END AS DOUBLE) = 1.0 FROM isc_c ORDER BY i;

SELECT CAST(CASE WHEN 1 DIV i > 0 THEN '2' ELSE '3' END AS INT) FROM isc_c ORDER BY i;

SELECT CASE WHEN 1 DIV i > 0 THEN '2' ELSE '3' END = 1 FROM isc_c ORDER BY i;

SELECT CAST(if(1 DIV i > 0, 'true', 'TRUE') AS BOOLEAN) FROM isc_c ORDER BY i;
