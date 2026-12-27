-- INSERT INTO / OVERWRITE t PARTITION (p = 1) with a column list or BY NAME, and ALTER COLUMN of a partition column

CREATE TABLE ipc2(id INT, w INT DEFAULT 1, p INT) USING parquet PARTITIONED BY (p);

INSERT INTO ipc2 (id) VALUES (1);

SELECT * FROM ipc2;

ALTER TABLE ipc2 ALTER COLUMN w DROP DEFAULT;

REFRESH TABLE ipc2;

INSERT INTO ipc2 (id) VALUES (2);

SELECT * FROM ipc2 ORDER BY id;

ALTER TABLE ipc2 ALTER COLUMN p SET DEFAULT 3;

ALTER TABLE ipc2 ALTER COLUMN p COMMENT 'x';

ALTER TABLE ipc2 ALTER COLUMN p TYPE INT;

ALTER TABLE ipc2 ALTER COLUMN p DROP DEFAULT;

ALTER TABLE ipc2 ALTER COLUMN nope COMMENT 'x';

ALTER TABLE ipc2 ALTER COLUMN nope SET DEFAULT 1;

ALTER TABLE ipc2 CHANGE COLUMN p p INT COMMENT 'x';

CREATE TABLE ipc3(id INT, w INT DEFAULT 1, p INT DEFAULT 7) USING parquet PARTITIONED BY (p);

INSERT INTO ipc3 (id) VALUES (1);

INSERT INTO ipc3 PARTITION (p) (id) VALUES (2);

INSERT INTO ipc3 PARTITION (p=1) (id, w) VALUES (3, DEFAULT);

INSERT INTO ipc3 PARTITION (p=1) VALUES (4, DEFAULT);

INSERT INTO ipc3 PARTITION (p=1) (w, id) SELECT 1, 5;

INSERT INTO ipc3 PARTITION (p=1) (p, id) SELECT 1, 5;

INSERT INTO ipc3 PARTITION (p=1) (id, p) SELECT 1, 5;

INSERT INTO ipc3 PARTITION (p=1) (p) SELECT 1;

INSERT INTO ipc3 PARTITION (P=1) (ID) SELECT 6;

INSERT INTO ipc3 PARTITION (w=1) (id) SELECT 7;

INSERT INTO ipc3 PARTITION (p='x') (id) SELECT 8;

INSERT INTO ipc3 PARTITION (p=NULL) (id) SELECT 9;

INSERT INTO ipc3 PARTITION (p=1) (id, w) SELECT 10, 1, 2;

INSERT INTO ipc3 PARTITION (p=1) (`id`) WITH c AS (SELECT 11 AS x) SELECT x FROM c;

INSERT INTO ipc3 PARTITION (p=1) (id) TABLE ipc1;

INSERT INTO ipc3 PARTITION (p=1) BY NAME SELECT 12 AS id;

SELECT * FROM ipc3 ORDER BY id;

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
INSERT OVERWRITE ipc3 (id, p) VALUES (20, 1);

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
SELECT * FROM ipc3 ORDER BY id;

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
INSERT OVERWRITE ipc3 (id) VALUES (21);

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
SELECT * FROM ipc3 ORDER BY id;

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
INSERT OVERWRITE ipc3 (p, id) SELECT 9, 22;

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
SELECT * FROM ipc3 ORDER BY id;

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
INSERT OVERWRITE ipc3 PARTITION (p=1) (id) VALUES (23);

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
SELECT * FROM ipc3 ORDER BY id;

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
INSERT OVERWRITE ipc3 PARTITION (p) (id, p) VALUES (24, 9);

-- @set spark.sql.sources.partitionOverwriteMode=DYNAMIC
SELECT * FROM ipc3 ORDER BY id;

CREATE TABLE ipo(id INT, v STRING, p INT, q INT) USING parquet PARTITIONED BY (p, q);

INSERT OVERWRITE ipo PARTITION (p=1, q=2) (id, v) VALUES (1, 'a');

SELECT * FROM ipo;

INSERT OVERWRITE ipo PARTITION (p=1, q=2) (v, id) SELECT 'b', 2;

SELECT * FROM ipo;

INSERT OVERWRITE ipo PARTITION (p=1, q) (v, q, id) SELECT 'c', 3, 3;

SELECT * FROM ipo ORDER BY id;

INSERT OVERWRITE TABLE ipo (id, v, p, q) VALUES (4, 'd', 5, 5);

SELECT * FROM ipo ORDER BY id;

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (id) VALUES (5);

SELECT * FROM ipo ORDER BY id;

INSERT INTO ipo PARTITION (p=6, q=6) (v) VALUES ('six');

SELECT * FROM ipo ORDER BY id;

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (nope) VALUES (5);

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (id, p) VALUES (5, 1);

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (id, id) VALUES (5, 1);

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (id, v) VALUES (5);

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (SELECT 7, 'g');

SELECT * FROM ipo ORDER BY id;

INSERT OVERWRITE ipo PARTITION (p=5, q=5) (VALUES (8, 'g'));

SELECT * FROM ipo ORDER BY id;

INSERT INTO ipo PARTITION (p=5, q=5) (SELECT 9, 'g');

SELECT * FROM ipo ORDER BY id;

INSERT INTO ipo DEFAULT VALUES;
