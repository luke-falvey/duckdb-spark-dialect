-- Writing files: every type in Parquet files, store assignment, ALTER TABLE ... SET LOCATION

-- @setup
SET spark.sql.session.timeZone=UTC;

CREATE TABLE f0 (a INT, b STRING) USING parquet LOCATION '@FILES@/w/t0';

INSERT INTO f0 VALUES (1, 'one');

CREATE TABLE ty (i TINYINT, s SMALLINT, l BIGINT, f FLOAT, d DOUBLE, e DECIMAL(20,3), b BINARY, dt DATE, ts TIMESTAMP, n TIMESTAMP_NTZ, ch CHAR(4), vc VARCHAR(3), st STRUCT<x:INT,t:TIMESTAMP>, ar ARRAY<TIMESTAMP>, m MAP<STRING,DATE>, iv INTERVAL DAY TO SECOND, ym INTERVAL YEAR TO MONTH) USING parquet LOCATION '@FILES@/w/ty';

INSERT INTO ty VALUES (1,2,3,1.5,2.5,3.125,X'41',date'2024-01-01',timestamp'2024-07-01 01:02:03',timestamp_ntz'2024-07-01 01:02:03','ab','abc',named_struct('x',1,'t',timestamp'2024-01-01 00:00:00'),array(timestamp'2024-01-01 00:00:00'),map('k',date'2024-01-02'),interval '1 02:03:04' day to second,interval '1-2' year to month);

SELECT * FROM ty;

SELECT * FROM parquet.`@FILES@/w/ty`;

DESCRIBE QUERY SELECT * FROM parquet.`@FILES@/w/ty`;

INSERT INTO ty (i, vc) VALUES (1,'toolong');

INSERT INTO ty (i, vc) VALUES (300,'x');

SELECT i,l,ch,vc FROM ty ORDER BY l;

INSERT INTO f1 VALUES ('x','y');

INSERT INTO f1 VALUES (1);

INSERT INTO f1 BY NAME SELECT 'n' b, 5 a;

SELECT * FROM f1 ORDER BY a;

CREATE TABLE cv (a INT, b TIMESTAMP) USING csv LOCATION '@FILES@/w/cv';

INSERT INTO cv VALUES (1, interval 1 day);

CREATE TABLE cz USING csv LOCATION '@FILES@/w/cz' AS SELECT interval 1 day a;

SELECT * FROM cz;

CREATE TABLE cn USING json LOCATION '@FILES@/w/cn' AS SELECT NULL a, 1 b;

CREATE TABLE cp USING parquet LOCATION '@FILES@/w/cp' AS SELECT NULL a, 1 b;

SELECT * FROM cp;

DESCRIBE cp;

DELETE FROM f0;

UPDATE f0 SET a=1;

TRUNCATE TABLE f0;

CREATE TABLE f1 (a INT, b STRING) USING csv LOCATION '@FILES@/w/t1';

FROM (SELECT 1 a, 'q' b) INSERT INTO f0 SELECT a,b INSERT OVERWRITE f1 SELECT a+1,b;

SELECT * FROM f0;

SELECT * FROM f1;

ALTER TABLE f0 SET LOCATION '@FILES@/w/f0b';

SELECT * FROM f0;

INSERT INTO f0 VALUES (3,'moved');

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/f0b`;

SELECT * FROM f0;

CREATE TABLE pl (a INT, k INT) USING csv PARTITIONED BY (k) LOCATION '@FILES@/w/pl';

INSERT INTO pl VALUES (1,1),(2,2);

ALTER TABLE pl PARTITION (k=1) SET LOCATION '@FILES@/w/plx';

SELECT * FROM pl;

INSERT INTO pl VALUES (3,1);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/plx`;

SELECT * FROM pl ORDER BY a;

INSERT OVERWRITE pl VALUES (4,2);

SELECT * FROM pl;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/plx`;

ALTER TABLE pl PARTITION (k=2) RENAME TO PARTITION (k=3);

SELECT * FROM pl;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pl`;

LOAD DATA LOCAL INPATH '@FILES@/w/f1' INTO TABLE f1;

INSERT INTO nope VALUES (1);

CREATE TABLE src (a INT, b STRING, k INT) USING parquet;

INSERT INTO src VALUES (1,'x',1),(2,'y',2),(3,'z',3);

CREATE TABLE w1 (a INT, b STRING, k INT) USING parquet PARTITIONED BY (k) LOCATION '@FILES@/w/w1';

CREATE TABLE w2 (a INT, b STRING) USING json LOCATION '@FILES@/w/w2';

FROM src INSERT INTO w1 SELECT a, b, k INSERT OVERWRITE w2 SELECT a, b WHERE a > 1;

SELECT * FROM w1;

SELECT * FROM w2;

WITH q AS (SELECT a + 10 a, b, k FROM src) INSERT INTO w1 SELECT * FROM q;

INSERT INTO w1 (k, a) VALUES (7, 70);

INSERT INTO w1 BY NAME SELECT 8 k, 'named' b, 80 a;

INSERT INTO w1 TABLE src;

INSERT OVERWRITE w2 TABLE w2;

INSERT OVERWRITE w2 SELECT a, b FROM src ORDER BY a DESC LIMIT 2;

SELECT * FROM w2;

SELECT * FROM w1;

-- @setup
SET spark.sql.sources.partitionOverwriteMode=dynamic;

INSERT OVERWRITE w1 SELECT a * 100, b, k FROM w1 WHERE k = 7;

SELECT * FROM w1 WHERE k = 7;

SELECT count(*) FROM w1;

INSERT OVERWRITE w1 (b, a, k) VALUES ('list', 5, 8);

SELECT * FROM w1 WHERE k = 8;

-- @setup
SET spark.sql.sources.partitionOverwriteMode=static;

INSERT OVERWRITE w1 PARTITION (k = 8) SELECT a, b FROM src WHERE false;

SHOW PARTITIONS w1;

INSERT INTO w1 PARTITION (k = 11) SELECT a, b FROM src WHERE false;

INSERT INTO w1 PARTITION (k = '012') VALUES (12, 'l');

INSERT OVERWRITE w1 PARTITION (k = '0012') VALUES (13, 'm');

SELECT * FROM w1 WHERE k > 8;

SHOW PARTITIONS w1;

INSERT OVERWRITE w1 SELECT * FROM src WHERE k = 2;

SHOW PARTITIONS w1;

ALTER TABLE w1 SET LOCATION '@FILES@/w/w1b';

SELECT * FROM w1;

INSERT INTO w1 VALUES (9, 'new', 9), (22, 'old', 2);

SELECT * FROM w1;

DELETE FROM w1;

UPDATE w1 SET a = 1;

TRUNCATE TABLE w1;

SELECT * FROM w1;

CREATE TABLE w3 (a INT NOT NULL, b STRING) USING parquet LOCATION '@FILES@/w/w3';

INSERT INTO w3 VALUES (NULL, 'x');

INSERT INTO w3 (b) VALUES ('x');

INSERT INTO w3 VALUES (1, NULL);

SELECT * FROM w3;

CREATE TABLE w4 USING csv LOCATION '@FILES@/w/w4' AS SELECT * FROM src ORDER BY a;

CREATE TABLE w5 USING csv PARTITIONED BY (z) LOCATION '@FILES@/w/w5' AS SELECT 1 z;

CREATE TABLE w6 USING parquet PARTITIONED BY (d, t) LOCATION '@FILES@/w/w6' AS SELECT 1 a, date'2024-01-02' d, timestamp'2024-01-02 03:04:05' t;

SHOW PARTITIONS w6;

SELECT a, d, CAST(t AS STRING) FROM w6;

DESCRIBE w6;

CREATE TABLE w7 (a INT, b CHAR(3), c VARCHAR(3)) USING csv LOCATION '@FILES@/w/w7';

INSERT INTO w7 VALUES (1, 'a', 'b');

INSERT INTO w7 VALUES (1, 'abcd', 'b');

SELECT CAST(content AS STRING) FROM binaryFile.`@FILES@/w/w7`;

SELECT to_csv(struct('a\\b', '#x', 'a,b\\c')), to_csv(struct('#x', NULL), map('quoteAll', 'true')), to_csv(struct('a"b'), map('escapeQuotes', 'false'));

SELECT to_json(struct(1 a, array(1, 2) b, named_struct('x', array(), 'y', map('k', 1)) c), map('pretty', 'true'));

SELECT to_json(struct(CAST(NULL AS INT) a, 1 b), map('ignoreNullFields', 'false')), to_json(struct(date'2024-01-02' a), map('DATEFORMAT', 'yyyy'));

INSERT OVERWRITE DIRECTORY '@FILES@/w/w8' USING csv OPTIONS (sep '||', header 'true') SELECT /*+ COALESCE(1) */ * FROM VALUES ('a||b', 1), (NULL, 2), ('', 3), (' t ', 4) AS t(a, b);

SELECT CAST(content AS STRING) FROM binaryFile.`@FILES@/w/w8`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/w9' USING csv SELECT CAST(NULL AS STRING) a UNION ALL SELECT 'x';

SELECT value FROM text.`@FILES@/w/w9`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/w10' USING json OPTIONS (timestampNTZFormat 'yyyy-MM') WITH q AS (SELECT timestamp_ntz'2024-02-01 00:00:00' n) SELECT * FROM q;

SELECT value FROM text.`@FILES@/w/w10`;

CREATE TABLE nn1 (a INT NOT NULL, b STRUCT<x: INT NOT NULL, y: INT>) USING parquet;

INSERT INTO nn1 VALUES (NULL, NULL);

SHOW CREATE TABLE nn1;

DESCRIBE nn1;

ALTER TABLE nn1 ADD COLUMNS (b INT NOT NULL);

CREATE TABLE nn2 (a INT NOT NULL DEFAULT 3, b INT NOT NULL) USING csv PARTITIONED BY (b);

INSERT INTO nn2 (b) VALUES (1);

SHOW CREATE TABLE nn2;

SELECT struct(1 a), struct(1 AS a, 2 AS `B`), struct(id x, id), struct(1 select) FROM range(1);

SELECT to_json(struct(timestamp_ntz'2024-02-01 00:00:00' n, array(timestamp_ntz'2024-02-01 00:00:00') m), map('timestampNTZFormat', 'yyyy-MM'));

SELECT to_csv(struct('a\\b', '#x', 'a,b\\c', '#', '"', 'a\nb', '\\', '\\,'));

SELECT to_csv(struct('a\\"b,', 'x\\"'), map('charToEscapeQuoteEscaping', '|')), to_csv(struct('a\\"b,', 'x"|'), map('escape', '|'));

SELECT to_csv(struct('#a', 'b#'), map('comment', '#')), to_csv(struct(' a ', '\tb'), map('ignoreLeadingWhiteSpace', 'true', 'IGNORETRAILINGWHITESPACE', 'true'));

SELECT to_json(array(1, 2), map('pretty', 'true')), to_json(map('a', array()), map('pretty', 'TRUE')), to_json(array(named_struct('a', 1, 'b', map('"x{', '},[')), named_struct('a', 2, 'b', map())), map('pretty', 'true'));
