-- DYNAMIC: INSERT OVERWRITE replaces only the partitions the query writes (no spec, a partial spec, an empty query);
-- a full static spec and a table without partitions are replaced the same way under both values; the table's
-- partitionOverwriteMode option wins over the session's value
-- @setup
CREATE TABLE ow_t (a INT, p INT, q STRING) USING parquet PARTITIONED BY (p, q);

-- @setup
INSERT INTO ow_t VALUES (1, 1, 'x'), (2, 1, 'y'), (3, 2, 'x'), (4, 2, 'y'), (5, NULL, 'x');

-- @setup
INSERT OVERWRITE ow_t VALUES (10, 1, 'x'), (11, NULL, 'x');

SELECT * FROM ow_t ORDER BY a;

-- @setup
INSERT OVERWRITE ow_t PARTITION (p = 2, q) VALUES (20, 'y');

SELECT * FROM ow_t ORDER BY a;

-- @setup
INSERT OVERWRITE ow_t PARTITION (p = 2, q) SELECT 30, 'z' WHERE false;

SELECT * FROM ow_t ORDER BY a;

-- @setup
INSERT OVERWRITE ow_t PARTITION (p = 1, q = 'y') VALUES (40);

SELECT * FROM ow_t ORDER BY a;

-- @setup
CREATE TABLE ow_n (a INT) USING parquet;

-- @setup
INSERT INTO ow_n VALUES (1), (2);

-- @setup
INSERT OVERWRITE ow_n VALUES (3);

SELECT * FROM ow_n;

-- @setup
CREATE TABLE ow_d (a INT, p INT) USING parquet PARTITIONED BY (p) OPTIONS ('partitionOverwriteMode' = 'dynamic');

-- @setup
INSERT INTO ow_d VALUES (1, 1), (2, 2);

-- @setup
INSERT OVERWRITE ow_d VALUES (3, 1);

SELECT * FROM ow_d ORDER BY a;

-- @setup
CREATE TABLE ow_s (a INT, p INT) USING parquet PARTITIONED BY (p) OPTIONS ('partitionOverwriteMode' = 'STATIC');

-- @setup
INSERT INTO ow_s VALUES (1, 1), (2, 2);

-- @setup
INSERT OVERWRITE ow_s VALUES (3, 1);

SELECT * FROM ow_s ORDER BY a;
