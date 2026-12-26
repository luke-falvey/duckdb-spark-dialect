-- The database `default` named in a statement, and objects named like a clause of CREATE

CREATE TABLE default.t (a INT) USING parquet;

INSERT INTO default.t VALUES (1);

INSERT INTO TABLE default.t SELECT 2;

SELECT default.t.a FROM default.t ORDER BY 1;

SELECT count(*) FROM default.t x JOIN default.t y USING (a);

ALTER TABLE default.t ADD COLUMNS (b INT);

DESCRIBE default.t;

SHOW CREATE TABLE default.t;

CREATE TABLE IF NOT EXISTS default.t USING parquet AS SELECT 1 a;

CREATE TABLE spark_catalog.default.t9 USING parquet AS SELECT 1 a;

SELECT * FROM spark_catalog.default.t9;

CREATE OR REPLACE VIEW default.v AS SELECT 1 a;

SELECT * FROM default.v;

DROP VIEW default.v;

DROP TABLE default.t;

CREATE DATABASE IF NOT EXISTS default;

CREATE TABLE DEFAULT.T10 USING parquet AS SELECT 1 a;

SELECT * FROM default.t10;

CREATE TABLE `default`.t11 USING parquet AS SELECT 1 a, struct(5 x) s;

SELECT default.t11.a, t11.s.x, `default`.t11.s.x FROM `default`.t11;

SELECT d.* FROM default.t11 d;

INSERT OVERWRITE default.t11 SELECT 2, struct(6);

INSERT OVERWRITE TABLE default.t11 SELECT 2, struct(6);

TRUNCATE TABLE default.t11;

SELECT count(*) FROM default.t11, default.t10;

CREATE TABLE default.t12 LIKE default.t11 USING parquet;

SHOW COLUMNS IN default.t11;

SHOW COLUMNS FROM t11 IN default;

SHOW TBLPROPERTIES default.t11;

SHOW TABLES IN default LIKE 't1*';

ANALYZE TABLE default.t11 COMPUTE STATISTICS;

REFRESH TABLE default.t11;

CACHE TABLE default.t11;

UNCACHE TABLE default.t11;

ALTER TABLE default.t11 RENAME TO default.t13;

ALTER TABLE default.t13 RENAME TO t14;

SELECT * FROM default.t14 WHERE EXISTS (SELECT 1 FROM default.t10);

SELECT `default`.a FROM (SELECT 3 a) `default`;

SELECT * FROM default.nope;

SELECT default.t10.b FROM default.t10;

DESCRIBE TABLE EXTENDED default.nope;

CREATE VIEW default.v2 AS SELECT * FROM default.t10;

SELECT * FROM v2;

SHOW CREATE TABLE default.v2;

ALTER VIEW default.v2 AS SELECT 5 z;

SELECT * FROM default.v2;

DROP VIEW IF EXISTS default.v2;

DROP TABLE IF EXISTS default.t10;

COMMENT ON TABLE default.t14 IS 'x';

DELETE FROM default.t14;

TABLE default.t14;

FROM default.t14 SELECT *;

WITH q AS (SELECT * FROM default.t14) SELECT * FROM q;

DESCRIBE DATABASE default;

ALTER TABLE default.t14 SET TBLPROPERTIES ('a'='b');

SHOW TBLPROPERTIES default.t14 ('a');

SELECT /*+ BROADCAST(default.t14) */ count(*) FROM default.t14 JOIN default.t14 b;

SELECT default.nofn(1);

DROP DATABASE default;

DROP TABLE default.t14;

CREATE TABLE options (options INT) USING parquet;

INSERT INTO options VALUES (1);

SELECT options.options FROM options;

DROP TABLE options;

CREATE VIEW options AS SELECT 1 a;

DROP VIEW options;

CREATE DATABASE options;

DROP DATABASE options;

CREATE TABLE tblproperties (tblproperties INT) USING parquet;

INSERT INTO tblproperties VALUES (1);

SELECT tblproperties.tblproperties FROM tblproperties;

DROP TABLE tblproperties;

CREATE VIEW tblproperties AS SELECT 1 a;

DROP VIEW tblproperties;

CREATE DATABASE tblproperties;

DROP DATABASE tblproperties;

CREATE TABLE location (location INT) USING parquet;

INSERT INTO location VALUES (1);

SELECT location.location FROM location;

DROP TABLE location;

CREATE VIEW location AS SELECT 1 a;

DROP VIEW location;

CREATE DATABASE location;

DROP DATABASE location;

CREATE TABLE comment (comment INT) USING parquet;

INSERT INTO comment VALUES (1);

SELECT comment.comment FROM comment;

DROP TABLE comment;

CREATE VIEW comment AS SELECT 1 a;

DROP VIEW comment;

CREATE DATABASE comment;

DROP DATABASE comment;

CREATE TABLE stored (stored INT) USING parquet;

INSERT INTO stored VALUES (1);

SELECT stored.stored FROM stored;

DROP TABLE stored;

CREATE VIEW stored AS SELECT 1 a;

DROP VIEW stored;

CREATE DATABASE stored;

DROP DATABASE stored;

CREATE TABLE partitioned (partitioned INT) USING parquet;

INSERT INTO partitioned VALUES (1);

SELECT partitioned.partitioned FROM partitioned;

DROP TABLE partitioned;

CREATE VIEW partitioned AS SELECT 1 a;

DROP VIEW partitioned;

CREATE DATABASE partitioned;

DROP DATABASE partitioned;

CREATE TABLE clustered (clustered INT) USING parquet;

INSERT INTO clustered VALUES (1);

SELECT clustered.clustered FROM clustered;

DROP TABLE clustered;

CREATE VIEW clustered AS SELECT 1 a;

DROP VIEW clustered;

CREATE DATABASE clustered;

DROP DATABASE clustered;

CREATE TABLE format (format INT) USING parquet;

INSERT INTO format VALUES (1);

SELECT format.format FROM format;

DROP TABLE format;

CREATE VIEW format AS SELECT 1 a;

DROP VIEW format;

CREATE DATABASE format;

DROP DATABASE format;

CREATE TABLE generated (generated INT) USING parquet;

INSERT INTO generated VALUES (1);

SELECT generated.generated FROM generated;

DROP TABLE generated;

CREATE VIEW generated AS SELECT 1 a;

DROP VIEW generated;

CREATE DATABASE generated;

DROP DATABASE generated;
