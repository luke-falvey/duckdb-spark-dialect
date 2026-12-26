-- SET SERDE, partition storage, CREATE TABLE LIKE, overwriting

CREATE TABLE p1 (a INT, b STRING) PARTITIONED BY (k INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ','  LOCATION '$W/p1';

INSERT INTO p1 PARTITION (k=1) VALUES (1,'x');

DESCRIBE EXTENDED p1 PARTITION (k=1);

DESCRIBE EXTENDED p1;

SHOW TABLE EXTENDED LIKE 'p1';

SHOW TBLPROPERTIES p1;

-- differs: refused for a managed table with rows and a table with partitions
ALTER TABLE p1 SET SERDEPROPERTIES ('field.delim'=';');

SELECT * FROM p1;

INSERT INTO p1 PARTITION (k=2) VALUES (2,'y');

SELECT * FROM p1;

SELECT count(*) FROM p1;

-- differs: refused for a managed table with rows and a table with partitions
ALTER TABLE p1 SET SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde';

-- differs: after the refused SET SERDE
DESCRIBE EXTENDED p1;

-- differs: after the refused SET SERDE
SELECT * FROM p1;

CREATE TABLE q1 (a INT, b STRING) STORED AS PARQUET;

INSERT INTO q1 VALUES (1,'a');

INSERT OVERWRITE q1 SELECT a+1,b FROM q1;

SELECT * FROM q1;

CREATE TABLE q2 (a INT) PARTITIONED BY (k INT) STORED AS PARQUET;

INSERT INTO q2 PARTITION(k=1) VALUES (1);

INSERT INTO q2 PARTITION(k=2) VALUES (2);

INSERT OVERWRITE q2 VALUES (3,1);

SELECT * FROM q2;

-- differs: a managed table cannot be overwritten by a query that reads it
INSERT OVERWRITE q2 SELECT a+1,k FROM q2 WHERE k=2;

-- differs: after the refused INSERT OVERWRITE
SELECT * FROM q2;

-- differs: refused for a managed table with rows and a table with partitions
ALTER TABLE q2 SET SERDEPROPERTIES ('x'='y');

-- differs: refused for a managed table with rows and a table with partitions
ALTER TABLE q2 SET SERDE 'nope';

CREATE TABLE ds (a INT) USING parquet OPTIONS ('z'='1');

ALTER TABLE ds SET SERDEPROPERTIES ('x'='y');

SHOW CREATE TABLE ds;

CREATE TABLE lk LIKE p1;

-- differs: after the refused SET SERDE
SHOW CREATE TABLE lk AS SERDE;

LOAD DATA LOCAL INPATH '$W/files/t1' INTO TABLE nosuch;

-- differs: the database in the message
CREATE OR REPLACE TABLE p1 (a INT) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS p1 (a INT) STORED AS PARQUET;

CREATE TABLE ct ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' LOCATION '$W/ct' AS SELECT 1 a, 'x' b;

SELECT * FROM ct;

LS $W/ct;

CREATE TABLE cp PARTITIONED BY (k) STORED AS TEXTFILE AS SELECT 1 a, 2 k;

SET hive.exec.dynamic.partition.mode=nonstrict;

CREATE TABLE cp PARTITIONED BY (k) STORED AS TEXTFILE AS SELECT 1 a, 2 k;

-- differs: the columns of a CTAS are nullable
SHOW CREATE TABLE cp;

SET hive.default.fileformat=parquet;

CREATE TABLE dp (a INT);

SHOW CREATE TABLE dp;

CREATE TABLE dl (a INT, b INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',';

SHOW CREATE TABLE dl AS SERDE;

SET spark.sql.catalogImplementation;

-- differs: after the refused SET SERDE
SELECT * FROM p1 WHERE k=1 ORDER BY 1;
