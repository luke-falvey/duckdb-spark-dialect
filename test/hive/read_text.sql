-- Reading every type from Hive text

CREATE EXTERNAL TABLE s (v STRING) LOCATION '$W/files/t1';

CREATE EXTERNAL TABLE t_tinyint7 (v TINYINT) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_tinyint7);

CREATE EXTERNAL TABLE t_smallint8 (v SMALLINT) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_smallint8);

CREATE EXTERNAL TABLE t_int3 (v INT) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_int3);

CREATE EXTERNAL TABLE t_bigint6 (v BIGINT) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_bigint6);

CREATE EXTERNAL TABLE t_float5 (v FLOAT) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_float5);

CREATE EXTERNAL TABLE t_double6 (v DOUBLE) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_double6);

CREATE EXTERNAL TABLE t_boolean7 (v BOOLEAN) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_boolean7);

CREATE EXTERNAL TABLE t_date4 (v DATE) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_date4);

CREATE EXTERNAL TABLE t_timestamp9 (v TIMESTAMP) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_timestamp9);

CREATE EXTERNAL TABLE t_decimal12 (v DECIMAL(7,2)) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_decimal12);

CREATE EXTERNAL TABLE t_decimal13 (v DECIMAL(10,0)) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_decimal13);

CREATE EXTERNAL TABLE t_binary6 (v BINARY) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_binary6);

CREATE EXTERNAL TABLE t_char7 (v CHAR(4)) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_char7);

CREATE EXTERNAL TABLE t_varchar10 (v VARCHAR(4)) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_varchar10);

CREATE EXTERNAL TABLE t_timestamp_ntz13 (v TIMESTAMP_NTZ) LOCATION '$W/files/t1';

SELECT collect_list(CAST(v AS STRING)), count(*) FROM (SELECT coalesce(CAST(v AS STRING),'~') v FROM t_timestamp_ntz13);

CREATE EXTERNAL TABLE n1 (a INT, b ARRAY<INT>, c MAP<STRING,INT>, d STRUCT<x:INT,y:STRING>, e STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' COLLECTION ITEMS TERMINATED BY '|' MAP KEYS TERMINATED BY ':' LOCATION '$W/files/t2';

SELECT * FROM n1;

CREATE EXTERNAL TABLE n2 (a INT, b ARRAY<INT>, c MAP<STRING,INT>, d STRUCT<x:INT,y:STRING>, e STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ESCAPED BY '\\' COLLECTION ITEMS TERMINATED BY '|' MAP KEYS TERMINATED BY ':' NULL DEFINED AS 'NA' LOCATION '$W/files/t2';

SELECT * FROM n2;

DESCRIBE EXTENDED n2;

SHOW CREATE TABLE n2;

SHOW CREATE TABLE n2 AS SERDE;

CREATE EXTERNAL TABLE n3 (a STRING, b STRING, c STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY '||' LOCATION '$W/files/t2';

SELECT * FROM n3;

CREATE EXTERNAL TABLE c1 (a INT, b STRING, c STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' LOCATION '$W/files/csv';

SELECT * FROM c1;

CREATE EXTERNAL TABLE c2 (a INT, b STRING, c STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' WITH SERDEPROPERTIES ('quoteChar'="'", 'escapeChar'='#') LOCATION '$W/files/csv' TBLPROPERTIES ('skip.header.line.count'='1');

SELECT * FROM c2;

-- differs: RegexSerDe is not supported
CREATE EXTERNAL TABLE r1 (a STRING, b STRING, c STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe' WITH SERDEPROPERTIES ('input.regex'='(\\d+) (\\w+)(?: (\\w))?') LOCATION '$W/files/re';

-- differs: RegexSerDe is not supported
SELECT * FROM r1;

-- differs: RegexSerDe is not supported
CREATE EXTERNAL TABLE r2 (a INT, b STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe' WITH SERDEPROPERTIES ('input.regex'='(\\d+) (\\w+).*') LOCATION '$W/files/re';

-- differs: RegexSerDe is not supported
SELECT * FROM r2;

CREATE EXTERNAL TABLE g1 (a INT, b STRING) LOCATION '$W/files/t3';

SELECT *, regexp_replace(input_file_name(),'.*/','') FROM g1;

CREATE TABLE w1 (a TINYINT, b SMALLINT, c BIGINT, d FLOAT, e DOUBLE, f DECIMAL(10,3), g BOOLEAN, h DATE, i TIMESTAMP, j BINARY, k CHAR(4), l VARCHAR(4), m STRING, n ARRAY<ARRAY<INT>>, o MAP<INT,ARRAY<STRING>>, p STRUCT<a:DOUBLE,b:MAP<STRING,INT>>) LOCATION '$W/w1';

INSERT INTO w1 VALUES (1,2,3,1.5,1e20,1.5,true,date'2024-01-02',timestamp'2024-01-02 03:04:05.120',X'4142FF','ab','cd','a\u0001b\nc\\N',array(array(1,2),array()),map(1,array('x',NULL)),named_struct('a',1.0,'b',map('k',2)));

-- differs: the wording of the column
INSERT INTO w1 (c, d, e, i) VALUES (4,'NaN',double('-Infinity'),timestamp'2024-01-02 03:04:05'),(5,1e-5,1e7,timestamp'0001-01-01 00:00:00.123456');

LS $W/w1;

SELECT * FROM w1;

CREATE TABLE w2 (a STRING, b INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' ESCAPED BY '\\' LOCATION '$W/w2';

INSERT INTO w2 VALUES ('a,b\\c\nd\re',1),('',2),(NULL,3);

LS $W/w2;

SELECT * FROM w2;

CREATE TABLE w3 (a STRING, b INT) ROW FORMAT DELIMITED NULL DEFINED AS 'NA' LOCATION '$W/w3';

INSERT INTO w3 VALUES (NULL,1);

LS $W/w3;

SELECT * FROM w3;

CREATE TABLE w4 (a STRING, b INT, c STRING) ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' LOCATION '$W/w4';

INSERT INTO w4 VALUES ('a"b,c\\d',1,NULL),('',2,'x\ny');

LS $W/w4;

SELECT * FROM w4;

CREATE TABLE d1 (a INT) PARTITIONED BY (k INT, j STRING) LOCATION '$W/d1';

INSERT INTO d1 VALUES (1,2,'x');

INSERT INTO d1 PARTITION (k, j) VALUES (1,2,'x');

INSERT INTO d1 PARTITION (k=1, j) VALUES (1,'x'),(2,NULL),(3,'a/b');

INSERT OVERWRITE d1 PARTITION (k=1, j='x') SELECT 9;

SHOW PARTITIONS d1;

SELECT * FROM d1;

INSERT OVERWRITE d1 PARTITION (k=1, j) SELECT 10, 'n';

SELECT * FROM d1;

LS $W/d1;

ALTER TABLE d1 DROP PARTITION (k=1, j='x');

LS $W/d1/k=1/j=x;

ALTER TABLE d1 ADD PARTITION (k=3, j='q') LOCATION '$W/files/t3';

SELECT * FROM d1 WHERE k=3;

INSERT OVERWRITE d1 SELECT * FROM d1;

INSERT OVERWRITE w2 SELECT concat(a,'!'), b FROM w2;

SELECT * FROM w2;

TRUNCATE TABLE d1;
