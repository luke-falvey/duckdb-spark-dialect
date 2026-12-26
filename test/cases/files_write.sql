-- Writing files: INSERT INTO / OVERWRITE a table with a LOCATION, partitions, CREATE TABLE ... LOCATION ... AS SELECT.
-- @FILES@ is the engine's copy of test/fixtures/files; a file's name is shown without its job's uuid

-- @setup
SET spark.sql.session.timeZone=UTC;

CREATE TABLE f0 (a INT, b STRING) USING parquet LOCATION '@FILES@/w/f0';

INSERT INTO f0 SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'x'),(2,'y,"z'),(3,NULL),(4,'') t(a,b);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/f0`;

SELECT * FROM f0;

INSERT INTO f0 VALUES (9,'n');

SELECT * FROM f0 ORDER BY a;

INSERT OVERWRITE f0 VALUES (7,'o');

SELECT * FROM f0;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/f0`;

INSERT OVERWRITE f0 SELECT * FROM f0;

INSERT INTO f0 SELECT a+1, b FROM f0;

SELECT * FROM f0 ORDER BY a;

INSERT INTO f0 SELECT 1,'e' WHERE false;

INSERT OVERWRITE f0 SELECT 1,'e' WHERE false;

SELECT * FROM f0;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/f0`;

CREATE TABLE f1 (a INT, b STRING) USING csv LOCATION '@FILES@/w/f1';

INSERT INTO f1 SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'x'),(2,'y,"z'),(3,NULL),(4,'') t(a,b);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f1`;

SELECT * FROM f1;

INSERT INTO f1 VALUES (9,'n');

SELECT * FROM f1 ORDER BY a;

INSERT OVERWRITE f1 VALUES (7,'o');

SELECT * FROM f1;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f1`;

INSERT OVERWRITE f1 SELECT * FROM f1;

INSERT INTO f1 SELECT a+1, b FROM f1;

SELECT * FROM f1 ORDER BY a;

INSERT INTO f1 SELECT 1,'e' WHERE false;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f1`;

INSERT OVERWRITE f1 SELECT 1,'e' WHERE false;

SELECT * FROM f1;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f1`;

CREATE TABLE f2 (a INT, b STRING) USING csv OPTIONS (header 'true', sep '|') LOCATION '@FILES@/w/f2';

INSERT INTO f2 SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'x'),(2,'y,"z'),(3,NULL),(4,'') t(a,b);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f2`;

SELECT * FROM f2;

INSERT INTO f2 VALUES (9,'n');

SELECT * FROM f2 ORDER BY a;

INSERT OVERWRITE f2 VALUES (7,'o');

SELECT * FROM f2;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f2`;

INSERT OVERWRITE f2 SELECT * FROM f2;

INSERT INTO f2 SELECT a+1, b FROM f2;

SELECT * FROM f2 ORDER BY a;

INSERT INTO f2 SELECT 1,'e' WHERE false;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f2`;

INSERT OVERWRITE f2 SELECT 1,'e' WHERE false;

SELECT * FROM f2;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f2`;

CREATE TABLE f3 (a INT, b STRING) USING json LOCATION '@FILES@/w/f3';

INSERT INTO f3 SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'x'),(2,'y,"z'),(3,NULL),(4,'') t(a,b);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f3`;

SELECT * FROM f3;

INSERT INTO f3 VALUES (9,'n');

SELECT * FROM f3 ORDER BY a;

INSERT OVERWRITE f3 VALUES (7,'o');

SELECT * FROM f3;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f3`;

INSERT OVERWRITE f3 SELECT * FROM f3;

INSERT INTO f3 SELECT a+1, b FROM f3;

SELECT * FROM f3 ORDER BY a;

INSERT INTO f3 SELECT 1,'e' WHERE false;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f3`;

INSERT OVERWRITE f3 SELECT 1,'e' WHERE false;

SELECT * FROM f3;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/f3`;

CREATE TABLE tx (v STRING) USING text LOCATION '@FILES@/w/tx';

INSERT INTO tx SELECT /*+ COALESCE(1) */ * FROM VALUES ('a b'),(''),(NULL),('é');

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/tx`;

SELECT * FROM tx;

INSERT OVERWRITE tx VALUES ('q');

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/tx`;

CREATE TABLE bf USING binaryFile LOCATION '@FILES@/w/tx';

INSERT INTO bf SELECT * FROM bf;

CREATE TABLE pp (a INT, k INT, j STRING) USING parquet PARTITIONED BY (k, j) LOCATION '@FILES@/w/pp';

INSERT INTO pp SELECT /*+ COALESCE(1) */ * FROM VALUES (1,1,'a b'),(2,NULL,'x/y'),(3,1,''),(4,2,'é%=:');

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/pp`;

SELECT * FROM pp ORDER BY a;

SHOW PARTITIONS pp;

INSERT INTO pp PARTITION (k=5, j='s') VALUES (5);

INSERT INTO pp PARTITION (k=5, j) VALUES (6,'d');

SHOW PARTITIONS pp;

INSERT OVERWRITE pp PARTITION (k=5, j='s') VALUES (50);

SELECT * FROM pp WHERE k=5 ORDER BY a;

INSERT OVERWRITE pp PARTITION (k=5, j) VALUES (60,'z');

SELECT * FROM pp ORDER BY a;

SHOW PARTITIONS pp;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/pp`;

-- @setup
SET spark.sql.sources.partitionOverwriteMode=dynamic;

INSERT OVERWRITE pp VALUES (11,1,'a b');

SELECT * FROM pp ORDER BY a;

SHOW PARTITIONS pp;

-- @setup
SET spark.sql.sources.partitionOverwriteMode=static;

INSERT OVERWRITE pp VALUES (12,9,'only');

SELECT * FROM pp ORDER BY a;

SHOW PARTITIONS pp;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/pp`;

INSERT OVERWRITE pp PARTITION (k=9, j='only') IF NOT EXISTS VALUES (13);

SELECT * FROM pp ORDER BY a;

ALTER TABLE pp ADD PARTITION (k=1, j='loc') LOCATION '@FILES@/w/pp_other';

INSERT INTO pp PARTITION (k=1, j='loc') VALUES (14);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/pp_other`;

SELECT * FROM pp ORDER BY a;

INSERT OVERWRITE pp PARTITION (k=1, j='loc') VALUES (15);

SELECT * FROM pp ORDER BY a;

ALTER TABLE pp DROP PARTITION (k=9);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/pp`;

SELECT * FROM pp ORDER BY a;

TRUNCATE TABLE pp;

DROP TABLE pp;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/pp`;

CREATE TABLE pc (a INT, k INT, j STRING) USING csv PARTITIONED BY (k, j) LOCATION '@FILES@/w/pc';

INSERT INTO pc SELECT /*+ COALESCE(1) */ * FROM VALUES (1,1,'a b'),(2,NULL,'x/y'),(3,1,''),(4,2,'é%=:');

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pc`;

SELECT * FROM pc ORDER BY a;

SHOW PARTITIONS pc;

INSERT INTO pc PARTITION (k=5, j='s') VALUES (5);

INSERT INTO pc PARTITION (k=5, j) VALUES (6,'d');

SHOW PARTITIONS pc;

INSERT OVERWRITE pc PARTITION (k=5, j='s') VALUES (50);

SELECT * FROM pc WHERE k=5 ORDER BY a;

INSERT OVERWRITE pc PARTITION (k=5, j) VALUES (60,'z');

SELECT * FROM pc ORDER BY a;

SHOW PARTITIONS pc;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pc`;

-- @setup
SET spark.sql.sources.partitionOverwriteMode=dynamic;

INSERT OVERWRITE pc VALUES (11,1,'a b');

SELECT * FROM pc ORDER BY a;

SHOW PARTITIONS pc;

-- @setup
SET spark.sql.sources.partitionOverwriteMode=static;

INSERT OVERWRITE pc VALUES (12,9,'only');

SELECT * FROM pc ORDER BY a;

SHOW PARTITIONS pc;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pc`;

INSERT OVERWRITE pc PARTITION (k=9, j='only') IF NOT EXISTS VALUES (13);

SELECT * FROM pc ORDER BY a;

ALTER TABLE pc ADD PARTITION (k=1, j='loc') LOCATION '@FILES@/w/pc_other';

INSERT INTO pc PARTITION (k=1, j='loc') VALUES (14);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pc_other`;

SELECT * FROM pc ORDER BY a;

INSERT OVERWRITE pc PARTITION (k=1, j='loc') VALUES (15);

SELECT * FROM pc ORDER BY a;

ALTER TABLE pc DROP PARTITION (k=9);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pc`;

SELECT * FROM pc ORDER BY a;

TRUNCATE TABLE pc;

DROP TABLE pc;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/pc`;

CREATE TABLE c1 USING csv LOCATION '@FILES@/w/c1' AS SELECT /*+ COALESCE(1) */ * FROM VALUES (1,'x'),(2,'y,"z'),(3,NULL),(4,'') t(a,b);

SELECT * FROM c1;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/c1`;

CREATE TABLE c2 USING parquet LOCATION '@FILES@/w/c1' AS SELECT 1 a;

CREATE TABLE c3 USING json PARTITIONED BY (k) LOCATION '@FILES@/w/c3' AS SELECT 1 a, 2 k, 3 z;

SELECT * FROM c3;

SHOW PARTITIONS c3;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/c3`;

CREATE TABLE IF NOT EXISTS c3 USING json LOCATION '@FILES@/w/c4' AS SELECT 1 a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/c4`;

CREATE TABLE c5 USING csv LOCATION '@FILES@/w/c5' AS SELECT array(1) a;

CREATE TABLE c6 USING text LOCATION '@FILES@/w/c6' AS SELECT 1 a;

CREATE TABLE c7 USING parquet OPTIONS (path '@FILES@/w/c7', compression 'gzip') AS SELECT 1 a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/c7`;

DESCRIBE c7;
