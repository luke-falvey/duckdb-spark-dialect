-- CREATE TABLE / TEMPORARY VIEW ... USING a data source Spark does not have (DataSource.lookupDataSource). The lenient
-- dialect keeps a table of a source it does not know (USING delta); a Hive table is rejected in both.

CREATE OR REPLACE TABLE dsp1 USING delta AS SELECT 1 AS a;

CREATE OR REPLACE TABLE dsp1 (a INT) USING nosuch;

CREATE TABLE dsp1 USING Delta AS SELECT 1 AS a;

CREATE TABLE dsp1 (a INT) USING com.acme.Foo;

CREATE TABLE dsp1 (a INT) USING `hive`;

CREATE TABLE IF NOT EXISTS dsp1 (a INT) USING hive;

CREATE TABLE dsp1 USING hive AS SELECT 1 AS a;

CREATE OR REPLACE TABLE dsp1 (a INT) USING hive;

CREATE TABLE dsp1 (a INT) USING xml;

CREATE TABLE dsp1 (a INT) USING memory;

CREATE TABLE dsp1 (a INT) USING iceberg PARTITIONED BY (a);

CREATE TABLE dsp1 (a FOO) USING nosuch;

CREATE TABLE dsp1 USING nosuch AS SELECT nocol;

CREATE TABLE dsp1 (a INT) USING kafka;

CREATE TABLE dsp1 (a INT) USING avro;

CREATE TEMPORARY VIEW dspv (a INT) USING nosuch;

CREATE TEMPORARY VIEW dspv (a INT) USING hive;

CREATE TEMPORARY VIEW dspv USING delta;

CREATE TABLE dsp2 (a INT) USING com.databricks.spark.csv;

SELECT count(*) FROM dsp2;

CREATE TABLE dsp3 (a INT) USING ORG.apache.spark.sql.parquet;

DESCRIBE delta.`/x`;

CREATE TABLE dsp5 (a INT) USING orc.nope;

CREATE TABLE dsp5 LIKE dsp2 USING nosuch;
