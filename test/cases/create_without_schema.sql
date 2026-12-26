-- CREATE TABLE without columns and without files, partition commands of a table without partitions, and the types of
-- DESCRIBE QUERY

-- @setup
CREATE TABLE a (id INT) USING parquet;

ALTER TABLE a ADD PARTITION (id=1);

ALTER TABLE a DROP PARTITION (id=1);

SHOW PARTITIONS a;

MSCK REPAIR TABLE a;

CREATE TABLE b USING csv;

CREATE TABLE b USING json;

CREATE TABLE b USING text;

CREATE TABLE b4 USING orc;

CREATE TABLE b2 USING parquet TBLPROPERTIES ('a'='b');

CREATE TABLE IF NOT EXISTS a USING parquet;

CREATE TABLE b3 USING parquet PARTITIONED BY (x);

DESCRIBE QUERY SELECT array(1) a, map('k', named_struct('X', 1, 'y', array('z'))) m;

DESCRIBE b;
