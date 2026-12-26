-- Reading Parquet files: direct queries, partition directories, tables and temporary views over files.
-- @FILES@ is the engine's copy of test/fixtures/files (test/fixtures/make_files.py)

-- direct queries: every type, names, expansion

SELECT * FROM parquet.`@FILES@/types` ORDER BY i;

DESCRIBE QUERY SELECT * FROM parquet.`@FILES@/types`;

SELECT * FROM parquet.`@FILES@/one/a.parquet`;

SELECT * FROM parquet.`@FILES@/one/*.parquet`;

SELECT * FROM parquet.`@FILES@/{one,nested}`;

SELECT * FROM parquet.`@FILES@/part`;

SELECT * FROM parquet.`@FILES@/part/k=1`;

SELECT * FROM parquet.`@FILES@/part/k=*`;

SELECT * FROM parquet.`@FILES@/nested`;

SELECT * FROM parquet.`@FILES@/hidden`;

SELECT * FROM parquet.`@FILES@/infer/*/p=1`;

SELECT * FROM parquet.`@FILES@/other/ancient.parquet`;

SELECT * FROM parquet.`@FILES@/other/modern.parquet`;

SELECT * FROM parquet.`@FILES@/other/types.parquet`;

SELECT * FROM parquet.`@FILES@/other/time.parquet`;

SELECT * FROM parquet.`@FILES@/nosuch`;

SELECT * FROM parquet.`@FILES@/notparquet`;

SELECT * FROM parquet.`@FILES@/dup.parquet`;

SELECT * FROM parquet.`@FILES@/merge/ok`;

SELECT * FROM parquet.`@FILES@/declared.parquet`;

SELECT * FROM parquet.`@FILES@/infer/int`;

SELECT * FROM parquet.`@FILES@/infer/long`;

SELECT * FROM parquet.`@FILES@/infer/num`;

SELECT * FROM parquet.`@FILES@/infer/date`;

SELECT * FROM parquet.`@FILES@/infer/ts`;

SELECT * FROM parquet.`@FILES@/infer/str`;

SELECT * FROM parquet.`@FILES@/infer/two`;

SELECT * FROM parquet.`@FILES@/infer/col`;

SELECT * FROM parquet.`@FILES@/infer/bad`;

SELECT typeof(k), k, count(*), sum(id) FROM parquet.`@FILES@/part` GROUP BY k;

SELECT id FROM parquet.`@FILES@/part` WHERE k = 2 AND id > 0;

SELECT a.id, b.v FROM parquet.`@FILES@/part` a JOIN parquet.`@FILES@/one` b ON a.id = b.id;

WITH t AS (SELECT * FROM parquet.`@FILES@/one`) SELECT v FROM t WHERE EXISTS (SELECT 1 FROM parquet.`@FILES@/part` p WHERE p.id = t.id);

SELECT `@FILES@/one`.id FROM parquet.`@FILES@/one`;

SELECT parquet.id FROM parquet.`@FILES@/one`;

SELECT * FROM PARQUET.`@FILES@/one`;

SELECT * FROM parquet.``;

DESCRIBE parquet.`@FILES@/one`;

SELECT st.t, m['k'].X, arr[1] FROM parquet.`@FILES@/types`;

SELECT count(*) FROM parquet.`@FILES@/types`;

-- input_file_name()

SELECT input_file_name(), id FROM parquet.`@FILES@/part` WHERE id > 0;

SELECT input_file_name() f, count(*) FROM parquet.`@FILES@/part` GROUP BY 1;

SELECT input_file_name() FROM (SELECT id FROM parquet.`@FILES@/infer/str`);

SELECT input_file_name(), input_file_block_start();

-- the hybrid calendar of Spark 2

SELECT id, d, t, CAST(d AS STRING), CAST(t AS STRING) FROM parquet.`@FILES@/legacy/int96`;

SELECT id, d, t, CAST(d AS STRING), CAST(t AS STRING) FROM parquet.`@FILES@/legacy/micros`;

SELECT id, d, t, CAST(d AS STRING), CAST(t AS STRING) FROM parquet.`@FILES@/legacy/corrected`;

SELECT id, d, t, CAST(d AS STRING), CAST(t AS STRING) FROM parquet.`@FILES@/legacy/mixed`;

SELECT id FROM parquet.`@FILES@/other/ancient.parquet`;

-- temporary views

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_part USING parquet OPTIONS (path '@FILES@/part');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_cols (v STRING, z INT, id INT) USING parquet OPTIONS (path '@FILES@/one');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_merge USING parquet OPTIONS (path '@FILES@/merge/ok', mergeSchema 'true');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_glob USING parquet OPTIONS (path '@FILES@/merge/ok', pathGlobFilter '[ab].parquet');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_rec USING parquet OPTIONS (path '@FILES@/nested', recursiveFileLookup 'true');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_base USING parquet OPTIONS (path '@FILES@/part/k=1', basePath '@FILES@/part');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_corr USING parquet OPTIONS (path '@FILES@/other/ancient.parquet', datetimeRebaseMode 'CORRECTED');

-- @setup
CREATE OR REPLACE TEMPORARY VIEW v_leg USING parquet OPTIONS (path '@FILES@/other/ancient.parquet', datetimeRebaseMode 'LEGACY');

SELECT * FROM v_part;

SELECT * FROM v_cols;

SELECT * FROM v_merge;

SELECT * FROM v_glob;

SELECT * FROM v_rec;

SELECT * FROM v_base;

SELECT * FROM v_corr;

SELECT * FROM v_leg;

DESCRIBE v_merge;

CREATE TEMPORARY VIEW v_bad USING parquet OPTIONS (path '@FILES@/merge/bad', mergeSchema 'true');

CREATE TEMPORARY VIEW v_bad USING parquet OPTIONS (path '@FILES@/nosuch');

CREATE TEMPORARY VIEW v_bad USING parquet OPTIONS (path '@FILES@/one', pathGlobFilter '*.txt');

CREATE TEMPORARY VIEW v_bad USING parquet OPTIONS (path '@FILES@/one', basePath '@FILES@/part');

-- tables

-- @setup
CREATE TABLE t_one USING parquet LOCATION '@FILES@/one';

-- @setup
CREATE TABLE t_part USING parquet LOCATION '@FILES@/part';

-- @setup
CREATE TABLE t_cols (v STRING, z INT, id INT) USING parquet LOCATION '@FILES@/one';

-- @setup
CREATE TABLE t_new (id INT) USING parquet LOCATION '@FILES@/new';

SELECT * FROM t_one;

DESCRIBE t_one;

SELECT * FROM t_part;

DESCRIBE t_part;

SELECT * FROM t_cols;

DESCRIBE t_cols;

SELECT * FROM t_new;

DESCRIBE t_new;

SHOW PARTITIONS t_part;

-- @setup
CREATE TABLE t_msck USING parquet LOCATION '@FILES@/part';

-- @setup
MSCK REPAIR TABLE t_msck;

SELECT * FROM t_msck;

SHOW PARTITIONS t_msck;

-- @setup
CREATE TABLE t_rec USING parquet LOCATION '@FILES@/part';

-- @setup
ALTER TABLE t_rec RECOVER PARTITIONS;

SELECT * FROM t_rec;

SHOW PARTITIONS t_rec;

-- @setup
CREATE TABLE t_decl (v STRING, id BIGINT, k STRING) USING parquet PARTITIONED BY (k) LOCATION '@FILES@/part';

-- @setup
MSCK REPAIR TABLE t_decl;

SELECT * FROM t_decl;

SHOW PARTITIONS t_decl;

-- @setup
CREATE TABLE t_add (id BIGINT, v STRING, k INT) USING parquet PARTITIONED BY (k) LOCATION '@FILES@/part';

-- @setup
ALTER TABLE t_add ADD PARTITION (k = 2);

-- @setup
ALTER TABLE t_add ADD PARTITION (k = 9) LOCATION '@FILES@/part/k=1';

SELECT * FROM t_add;

SHOW PARTITIONS t_add;

-- @setup
CREATE TABLE t_drop USING parquet LOCATION '@FILES@/part';

-- @setup
MSCK REPAIR TABLE t_drop;

-- @setup
ALTER TABLE t_drop DROP PARTITION (k = 1);

SELECT * FROM t_drop;

SHOW PARTITIONS t_drop;

SELECT count(*) FROM t_msck WHERE k = 1;

SELECT count(*) FROM t_msck WHERE k IS NULL;

SELECT input_file_name() FROM t_one;

SELECT * FROM t_part JOIN t_one USING (id);

CREATE TABLE t_x USING parquet PARTITIONED BY (k) LOCATION '@FILES@/part';

CREATE TABLE t_x USING parquet LOCATION '@FILES@/nosuch';

CREATE TABLE t_x USING parquet;

ALTER TABLE t_msck DROP PARTITION (k = 5);

ALTER TABLE t_one ADD PARTITION (k = 1);

MSCK REPAIR TABLE t_one;

-- declared types

-- @setup
CREATE TABLE d_0 (i SMALLINT, j TINYINT, s TINYINT, b STRING, v BINARY) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_0;

-- @setup
CREATE TABLE d_1 (st STRUCT<b: STRING, c: INT>, ls ARRAY<STRUCT<z: INT, a: INT>>, m MAP<STRING, INT>, n TIMESTAMP) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_1;

-- @setup
CREATE TABLE d_2 (st STRUCT<q: INT>) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_2;

-- @setup
CREATE TABLE d_3 (i DATE, s DATE) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_3;

-- @setup
CREATE TABLE d_4 (v CHAR(3)) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_4;

-- @setup
CREATE TABLE d_5 (s INT, n TIMESTAMP_NTZ, de DECIMAL(5, 2)) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_5;

-- @setup
CREATE TABLE d_6 (I INT, x DATE, V STRING) USING parquet LOCATION '@FILES@/declared.parquet';

SELECT * FROM d_6;
