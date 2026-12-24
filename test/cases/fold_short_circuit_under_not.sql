-- A foldable And / Or under another foldable call is evaluated as Spark's eval does, stopping where it is decided:
-- 0 NOT BETWEEN 1 AND x is Not(And(0 >= 1, 0 <= x)), and x is never folded (true over the rows, also over no rows);
-- x is CASE NULL WHEN g THEN .. ELSE array()[0] END, foldable once NullPropagation has made NULL = g NULL (CI seed 9175).
-- Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE fsn (id INT, ti TINYINT, g STRING, dt DATE) USING parquet;

-- @setup
INSERT INTO fsn SELECT * FROM VALUES (1, 1, 'x', DATE '2024-01-01'), (2, 1, NULL, NULL), (3, 2, 'y', DATE '2000-02-29') AS v(id, ti, g, dt);

SELECT 0 NOT BETWEEN 1 AND CASE NULL WHEN g THEN NULL ELSE array()[0] END FROM fsn GROUP BY ti, g ORDER BY 1;

SELECT id, 0 NOT BETWEEN 1 AND CASE NULL WHEN g THEN NULL ELSE array()[0] END FROM fsn ORDER BY id;

SELECT ti, g, count_if((month(DATE '2000-01-31') NOT BETWEEN 1 AND pmod(CASE NULL WHEN g THEN dayofyear(dt) ELSE array()[0] END, size(array(2147483647, 2147483647))))) AS a0 FROM fsn GROUP BY ti, g ORDER BY ti, g;

SELECT id, (0 >= 1) AND (0 <= CASE NULL WHEN g THEN NULL ELSE array()[0] END) FROM fsn ORDER BY id;

SELECT id, NOT ((0 >= 1) AND (0 <= CASE NULL WHEN g THEN NULL ELSE array()[0] END)) FROM fsn ORDER BY id;

SELECT id, 0 BETWEEN 1 AND CASE NULL WHEN g THEN NULL ELSE array()[0] END FROM fsn ORDER BY id;

SELECT id, 5 BETWEEN CASE NULL WHEN g THEN NULL ELSE array()[0] END AND 1 FROM fsn ORDER BY id;

SELECT id, NOT (true OR CASE NULL WHEN g THEN NULL ELSE array()[0] END = 1) FROM fsn ORDER BY id;

SELECT id FROM fsn WHERE 0 NOT BETWEEN 1 AND CASE NULL WHEN g THEN NULL ELSE array()[0] END AND false ORDER BY id;

SELECT 0 <= CASE NULL WHEN g THEN NULL ELSE array()[0] END FROM fsn;
