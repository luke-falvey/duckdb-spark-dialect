-- a literal other than a string in a PARTITION spec: CAST(literal AS STRING) (05 -> '5', 1.50 -> '1.50', 10L -> '10',
-- 1e2 -> '100.0') or, with the setting, its text as written ('05', '10L'); read when the statement is parsed. INSERT,
-- ALTER TABLE ADD / DROP / RENAME PARTITION, SHOW PARTITIONS, an INT partition column (the string is cast back) and
-- string literals as a control
-- @setup
CREATE TABLE ks_s (a INT, p STRING) USING parquet PARTITIONED BY (p);

-- @setup
INSERT INTO ks_s PARTITION (p = 007) VALUES (1);

-- @setup
INSERT INTO ks_s PARTITION (p = -05) VALUES (2);

-- @setup
INSERT INTO ks_s PARTITION (p = 1.50) VALUES (3);

-- @setup
INSERT INTO ks_s PARTITION (p = 10L) VALUES (4);

-- @setup
INSERT INTO ks_s PARTITION (p = '08') VALUES (5);

-- @setup
INSERT INTO ks_s PARTITION (p = true) VALUES (6);

SELECT a, p FROM ks_s ORDER BY a;

SHOW PARTITIONS ks_s;

SHOW PARTITIONS ks_s PARTITION (p = 007);

-- @setup
ALTER TABLE ks_s ADD PARTITION (p = 0009);

-- @setup
ALTER TABLE ks_s PARTITION (p = 0009) RENAME TO PARTITION (p = 0010);

SHOW PARTITIONS ks_s;

ALTER TABLE ks_s DROP PARTITION (p = 007);

SELECT a, p FROM ks_s ORDER BY a;

-- @setup
CREATE TABLE ks_i (a INT, p INT) USING parquet PARTITIONED BY (p);

-- @setup
INSERT INTO ks_i PARTITION (p = 05) VALUES (1);

SELECT a, p, typeof(p) FROM ks_i;
