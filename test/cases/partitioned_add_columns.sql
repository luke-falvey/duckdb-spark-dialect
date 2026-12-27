-- ALTER TABLE ... ADD COLUMNS of a partitioned table: the partition columns stay the last ones (SELECT *, INSERT by
-- position, DESCRIBE); CREATE TABLE with partition columns only; the column list of CREATE VIEW

-- @setup
CREATE TABLE pc (id INT, name STRING COMMENT 'the name', p INT COMMENT 'part', q STRING) USING parquet PARTITIONED BY (p, q);

-- @setup
INSERT INTO pc VALUES (1, 'a', 5, 'x'), (2, 'b', 6, 'y'), (3, NULL, NULL, 'z');

-- @setup
ALTER TABLE pc ADD COLUMNS (z INT COMMENT 'new', w STRING);

-- @setup
ALTER TABLE pc ADD COLUMN one INT;

-- @setup
INSERT INTO pc VALUES (4, 'd', 40, 'w4', 1, 7, 'x');

-- @setup
INSERT INTO pc PARTITION (p = 8, q = 'v') VALUES (5, 'e', 50, 'w5', 2);

SELECT * FROM pc ORDER BY id;

DESCRIBE pc;

SHOW PARTITIONS pc;

SHOW COLUMNS IN pc;

SELECT id, z, p FROM pc WHERE q = 'x' ORDER BY id;

ALTER TABLE pc ADD COLUMNS (z INT);

ALTER TABLE pc ADD COLUMNS (p INT);

SELECT * FROM pc WHERE p = 7;

CREATE TABLE pc_all (a INT) USING parquet PARTITIONED BY (a);

CREATE TABLE pc_all USING parquet PARTITIONED BY (a) AS SELECT 1 AS a;

CREATE TABLE pc_all (a INT, b INT) USING parquet PARTITIONED BY (b, a);

CREATE VIEW pc_v (x) AS SELECT 1, 2;

CREATE VIEW pc_v (x, y, z) AS SELECT 1, 2;

CREATE TEMPORARY VIEW pc_v (x) AS SELECT 1, 2;

CREATE VIEW pc_v (x) AS SELECT * FROM pc;

-- @setup
CREATE VIEW pc_view AS SELECT id FROM pc;

-- @setup
CREATE DATABASE pc_db;

-- @setup
CREATE TABLE pc_db.t (a INT) USING parquet;

CREATE TABLE pc (a INT) USING parquet;

CREATE TABLE pc USING parquet AS SELECT 1 AS a;

CREATE TABLE pc USING parquet AS SELECT nope AS a;

CREATE TABLE pc_view (a INT) USING parquet;

CREATE VIEW pc_view AS SELECT 1 AS a;

CREATE VIEW pc AS SELECT 1 AS a;

DROP TABLE pc_view;

DROP VIEW pc;

CREATE DATABASE pc_db;

DROP DATABASE pc_db;

DROP DATABASE pc_nodb;

ALTER TABLE pc_nope RENAME TO pc_nope2;

ALTER TABLE pc_nope ADD COLUMNS (a INT);

ALTER VIEW pc_nope RENAME TO pc_nope2;

ALTER TABLE pc_db.t ADD COLUMNS (A INT);

-- @setup
CREATE TABLE plain_c (a INT) USING parquet;

-- @setup
ALTER TABLE plain_c ADD COLUMN b INT COMMENT 'its b';

-- @setup
ALTER TABLE plain_c ADD COLUMNS (c STRUCT<x: INT> COMMENT 'outer' FIRST, d STRING);

-- @setup
ALTER TABLE plain_c ADD COLUMNS e INT COMMENT 'no parentheses' AFTER a, `f g` INT;

DESCRIBE plain_c;

SHOW CREATE TABLE plain_c;

SHOW CREATE TABLE pc;

CREATE TABLE two_comments (a INT COMMENT 'x' 'y') USING parquet;

SELECT * FROM (SELECT 1 AS a, 1.5D AS b, 'x' AS c) UNPIVOT (v FOR n IN (b, c));

SELECT * FROM (SELECT 1 AS a, true AS b, 'x' AS c) UNPIVOT (v FOR n IN (a, b));

SELECT * FROM (SELECT 1 AS a, 1.5D AS b, 2.5 AS c, NULL AS d) UNPIVOT (v FOR n IN (a, b, c, d)) ORDER BY n;

SELECT * FROM (SELECT 1 AS a, 'p' AS b, 2 AS c, 'q' AS d) UNPIVOT ((v, w) FOR n IN ((a, b), (c, d))) ORDER BY n;

SELECT * FROM (SELECT 1 AS a, 'p' AS b, 2 AS c, 'q' AS d) UNPIVOT ((v, w) FOR n IN ((a, b), (d, c)));

SELECT * FROM (SELECT DATE'2024-01-01' AS a, TIMESTAMP'2024-01-02 01:00:00' AS b) UNPIVOT (v FOR n IN (a, b)) ORDER BY n;

SELECT 1 AS a LIMIT -1;

SELECT 1 AS a LIMIT 1 OFFSET -1;

SELECT 1 AS a LIMIT a;

SELECT 1 AS a LIMIT nope;
