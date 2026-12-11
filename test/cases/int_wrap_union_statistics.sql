-- datediff is Java int arithmetic (int_wrap): its statistics are its input's bounds when they fit an int, otherwise
-- unknown, never an empty range, which let compressed materialization narrow a UNION column and wrap the values
-- (datediff(DATE '2024-02-29', last_day(dt)) UNION ALL SELECT 0 gave 40 for 19752; conf-fuzz seed 109178). Live 3.5.10.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE iwu (id INT, dt DATE) USING parquet;

-- @setup
INSERT INTO iwu SELECT * FROM VALUES (1, DATE '1970-01-01'), (2, DATE '2024-02-29'), (6, DATE '1582-10-15'), (7, NULL) AS v(id, dt);

SELECT datediff(DATE '2024-02-29', last_day(dt)) AS c FROM iwu UNION ALL SELECT 0 ORDER BY 1;

SELECT datediff(DATE '2024-02-29', last_day(dt)) AS c FROM iwu UNION SELECT 0 ORDER BY 1;

SELECT datediff(DATE '2024-02-29', last_day(dt)) AS c FROM iwu UNION ALL SELECT id FROM iwu ORDER BY 1;

SELECT date_diff(last_day(dt), DATE '1500-01-01') AS c FROM iwu UNION ALL SELECT 0 ORDER BY 1;

SELECT datediff(DATE '2024-02-29', dt) AS c FROM iwu UNION ALL SELECT 0 ORDER BY 1;
