-- PARTITION (p = null) is the NULL partition, or with the setting the string 'null'; read when the statement is
-- parsed. INSERT, SHOW / DROP PARTITION, an INT partition column (the string 'null' does not cast) and the string
-- literal 'null' as a control
-- @setup
CREATE TABLE ns_s (a INT, p STRING) USING parquet PARTITIONED BY (p);

-- @setup
INSERT INTO ns_s PARTITION (p = NULL) VALUES (1);

-- @setup
INSERT INTO ns_s PARTITION (p = 'null') VALUES (2);

SELECT a, p, p IS NULL FROM ns_s ORDER BY a;

SHOW PARTITIONS ns_s;

SHOW PARTITIONS ns_s PARTITION (p = null);

ALTER TABLE ns_s DROP PARTITION (p = null);

SELECT a, p, p IS NULL FROM ns_s ORDER BY a;

-- @setup
CREATE TABLE ns_i (a INT, p INT) USING parquet PARTITIONED BY (p);

INSERT INTO ns_i PARTITION (p = null) VALUES (1);

SELECT a, p FROM ns_i;
