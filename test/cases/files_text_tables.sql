-- CSV, JSON and text files: partitions, declared types, encodings, time zones, input_file_name().
-- @FILES@ is the engine's copy of test/fixtures/files (test/fixtures/make_files.py)

-- timestamps are read as text here: a result holds the instant in Spark, the wall clock in DuckDB
-- @setup
SET spark.sql.session.timeZone=America/New_York;

CREATE TABLE t1 (a INT, b STRING, k INT, j STRING) USING csv PARTITIONED BY (k, j) LOCATION '@FILES@/text/tables/p';

SELECT * FROM t1;

MSCK REPAIR TABLE t1;

SELECT * FROM t1;

SELECT a FROM t1 WHERE k=1;

SELECT count(*) FROM t1 WHERE k IS NULL;

SHOW PARTITIONS t1;

SELECT k, j FROM t1;

SELECT DISTINCT k FROM t1;

CREATE TABLE t2 USING csv LOCATION '@FILES@/text/tables/p';

SELECT * FROM t2;

DESCRIBE t2;

SELECT * FROM json.`@FILES@/text/tables/pj`;

SELECT * FROM csv.`@FILES@/text/tables/p`;

SELECT * FROM text.`@FILES@/text/tables/p`;

CREATE TABLE t4 (a INT, b TIMESTAMP, c CHAR(5)) USING csv OPTIONS (header 'true') LOCATION '@FILES@/text/tables/one.csv';

SELECT a, CAST(b AS STRING) b, c FROM t4;

SELECT typeof(struct(*)) FROM t4 LIMIT 1;

SELECT c FROM t4;

SELECT a FROM t4 WHERE c='abc';

CREATE TABLE t5 (a INT, b TIMESTAMP_NTZ, c VARCHAR(5)) USING csv OPTIONS (header 'true') LOCATION '@FILES@/text/tables/one.csv';

SELECT * FROM t5;

CREATE TABLE t6 (c CHAR(5)) USING text LOCATION '@FILES@/text/tables/one.txt';

SELECT * FROM t6;

CREATE TABLE t7 (a INT) USING text LOCATION '@FILES@/text/tables/one.txt';

CREATE TABLE t8 USING text LOCATION '@FILES@/text/tables/one.txt';

SELECT * FROM t8;

CREATE TABLE t9 (a INT, t TIMESTAMP, s CHAR(5)) USING json LOCATION '@FILES@/text/tables/one.json';

SELECT a, CAST(t AS STRING) t, s FROM t9;

SELECT typeof(struct(*)) FROM t9 LIMIT 1;

CREATE TABLE t10 (s STRING, t TIMESTAMP_NTZ, A BIGINT) USING json LOCATION '@FILES@/text/tables/one.json';

SELECT * FROM t10;

CREATE TABLE t11 USING csv OPTIONS (path '@FILES@/text/tables/one.csv', header 'true', inferSchema 'true');

SELECT a, CAST(b AS STRING) b, c FROM t11;

SELECT typeof(struct(*)) FROM t11 LIMIT 1;

SHOW TBLPROPERTIES t11;

SELECT count(*), min(a), CAST(max(b) AS STRING) FROM t11;

CREATE TABLE t12 (a INT, b ARRAY<INT>) USING csv LOCATION '@FILES@/text/tables/one.csv';

CREATE TABLE t13 USING csv LOCATION '@FILES@/text/tables/none';

CREATE TABLE t14 USING binaryFile LOCATION '@FILES@/text/tables/one.txt';

SELECT length, content FROM t14;

SELECT length, content FROM binaryFile.`@FILES@/text/tables/p`;

SELECT j, k, length FROM binaryFile.`@FILES@/text/tables/p`;

CREATE TEMPORARY VIEW w1 (a INT, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/arr.json');

SELECT * FROM w1;

CREATE TEMPORARY VIEW w2 (a INT) USING json OPTIONS (path '@FILES@/text/tables/arr.json');

SELECT * FROM w2;

SELECT count(*) FROM w2;

CREATE TEMPORARY VIEW w3 (a INT) USING json OPTIONS (path '@FILES@/text/tables/arr.json', mode 'dropmalformed');

SELECT * FROM w3;

SELECT count(*) FROM w3;

CREATE TEMPORARY VIEW w4 USING json OPTIONS (path '@FILES@/text/tables/arr.json');

SELECT * FROM w4;

CREATE TEMPORARY VIEW w5 (a STRING, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/arr.json', mode 'nonsense');

SELECT * FROM w5;

CREATE TEMPORARY VIEW w6 (a DOUBLE, b STRING, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/syn.json');

SELECT * FROM w6;

CREATE TEMPORARY VIEW w7 (a DOUBLE, b STRING, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/syn.json', allowComments 'true', allowUnquotedFieldNames 'true', allowNumericLeadingZeros 'true', allowBackslashEscapingAnyCharacter 'true', allowUnquotedControlChars 'true');

SELECT * FROM w7;

CREATE TEMPORARY VIEW w8 (a DOUBLE, b STRING, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/syn.json', allowSingleQuotes 'false', allowNonNumericNumbers 'false', allowUnquotedFieldNames 'true');

SELECT * FROM w8;

CREATE TEMPORARY VIEW w9 USING json OPTIONS (path '@FILES@/text/tables/syn.json', allowComments 'true', allowUnquotedFieldNames 'true', allowNumericLeadingZeros 'true', allowBackslashEscapingAnyCharacter 'true', allowUnquotedControlChars 'true');

SELECT * FROM w9;

CREATE TEMPORARY VIEW w10 USING json OPTIONS (path '@FILES@/text/tables/syn.json', allowComments 'x');

SELECT * FROM w10;

CREATE TEMPORARY VIEW w11 USING json OPTIONS (path '@FILES@/text/tables/mlarr.json', multiLine 'true');

SELECT * FROM w11;

CREATE TEMPORARY VIEW w12 USING json OPTIONS (path '@FILES@/text/tables/mlarr.json');

SELECT * FROM w12;

CREATE TEMPORARY VIEW w13 (a INT, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/mlarr.json', multiLine 'true');

SELECT * FROM w13;

CREATE TEMPORARY VIEW w14 USING json OPTIONS (path '@FILES@/text/tables/u16.json', multiLine 'true', encoding 'UTF-16');

SELECT * FROM w14;

CREATE TEMPORARY VIEW w15 USING json OPTIONS (path '@FILES@/text/tables/u16.json', multiLine 'true');

SELECT * FROM w15;

CREATE TEMPORARY VIEW w16 USING json OPTIONS (path '@FILES@/text/tables/u16.json', encoding 'UTF-16LE');

SELECT * FROM w16;

CREATE TEMPORARY VIEW w17 (a STRING) USING json OPTIONS (path '@FILES@/text/tables/u16.json', encoding 'UTF-16LE', lineSep '\n');

SELECT * FROM w17;

CREATE TEMPORARY VIEW w18 USING json OPTIONS (path '@FILES@/text/tables/u16.json', encoding 'UTF-16');

SELECT * FROM w18;

CREATE TEMPORARY VIEW w19 (d DATE, t TIMESTAMP, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/tables/dates.json', timestampFormat 'dd/MM/yyyy HH:mm', dateFormat 'yyyy-MM-dd');

SELECT d, CAST(t AS STRING) t, _corrupt_record FROM w19;

SELECT typeof(struct(*)) FROM w19 LIMIT 1;

CREATE TEMPORARY VIEW w20 (d DATE, t TIMESTAMP) USING json OPTIONS (path '@FILES@/text/tables/dates.json', timestampFormat 'dd/MM/yyyy HH:mm', mode 'DROPMALFORMED');

SELECT d, CAST(t AS STRING) t FROM w20;

SELECT typeof(struct(*)) FROM w20 LIMIT 1;

CREATE TEMPORARY VIEW w21 (d DATE, t TIMESTAMP) USING json OPTIONS (path '@FILES@/text/tables/dates.json', timeZone 'UTC');

CREATE TEMPORARY VIEW w22 USING json OPTIONS (path '@FILES@/text/tables/names.json');

SELECT * FROM w22;

CREATE TEMPORARY VIEW w23 USING json OPTIONS (path '@FILES@/text/tables/esc.json');

SELECT * FROM w23;

CREATE TEMPORARY VIEW w24 USING csv OPTIONS (path '@FILES@/text/tables/lat.csv', header 'true', encoding 'ISO-8859-1');

SELECT * FROM w24;

CREATE TEMPORARY VIEW w25 USING csv OPTIONS (path '@FILES@/text/tables/lat.csv', header 'true', charset 'ISO-8859-1', multiLine 'true');

SELECT * FROM w25;

CREATE TEMPORARY VIEW w26 USING csv OPTIONS (path '@FILES@/text/tables/lat.csv', header 'true');

SELECT * FROM w26;

CREATE TEMPORARY VIEW w27 USING csv OPTIONS (path '@FILES@/text/tables/lat.csv', header 'true', encoding 'nope');

SELECT * FROM w27;

CREATE TEMPORARY VIEW w28 USING csv OPTIONS (path '@FILES@/text/tables/u16.csv', header 'true', encoding 'UTF-16', multiLine 'true');

SELECT * FROM w28;

CREATE TEMPORARY VIEW w29 USING csv OPTIONS (path '@FILES@/text/tables/cm.csv', header 'true', comment '#');

SELECT * FROM w29;

CREATE TEMPORARY VIEW w30 USING csv OPTIONS (path '@FILES@/text/tables/cm.csv', header 'true', comment '#', multiLine 'true');

SELECT * FROM w30;

CREATE TEMPORARY VIEW w31 USING csv OPTIONS (path '@FILES@/text/tables/cm.csv', comment '#', inferSchema 'true');

SELECT * FROM w31;

CREATE TEMPORARY VIEW w33 USING csv OPTIONS (path '@FILES@/text/tables/nul.csv', header 'true', inferSchema 'true');

SELECT * FROM w33;

CREATE TEMPORARY VIEW w34 USING csv OPTIONS (path '@FILES@/text/tables/nul.csv', header 'true', inferSchema 'true', nullValue 'NA');

SELECT * FROM w34;

CREATE TEMPORARY VIEW w35 USING csv OPTIONS (path '@FILES@/text/tables/nul.csv', header 'true', inferSchema 'true', nullValue 'NA', emptyValue 'E');

SELECT * FROM w35;

CREATE TEMPORARY VIEW w36 (a STRING, b STRING, c STRING) USING csv OPTIONS (path '@FILES@/text/tables/nul.csv', nullValue 'NA', header 'true');

SELECT * FROM w36;

CREATE TEMPORARY VIEW w37 USING csv OPTIONS (path '@FILES@/text/tables/dt.csv', header 'true', inferSchema 'true');

SELECT d, CAST(t AS STRING) t, CAST(n AS STRING) n FROM w37;

SELECT typeof(struct(*)) FROM w37 LIMIT 1;

CREATE TEMPORARY VIEW w38 USING csv OPTIONS (path '@FILES@/text/tables/dt.csv', header 'true', inferSchema 'true', dateFormat 'dd/MM/yyyy');

SELECT d, CAST(t AS STRING) t, CAST(n AS STRING) n FROM w38;

SELECT typeof(struct(*)) FROM w38 LIMIT 1;

CREATE TEMPORARY VIEW w39 (d DATE, t TIMESTAMP, n TIMESTAMP_NTZ) USING csv OPTIONS (path '@FILES@/text/tables/dt.csv', header 'true', dateFormat 'dd/MM/yyyy');

SELECT d, CAST(t AS STRING) t, n FROM w39;

SELECT typeof(struct(*)) FROM w39 LIMIT 1;

CREATE TEMPORARY VIEW w40 (d DATE, t DATE, n STRING) USING csv OPTIONS (path '@FILES@/text/tables/dt.csv', header 'true');

SELECT * FROM w40;

CREATE TEMPORARY VIEW w41 (d STRING, t TIMESTAMP, n TIMESTAMP) USING csv OPTIONS (path '@FILES@/text/tables/dt.csv', header 'true', timeZone 'UTC');

CREATE TEMPORARY VIEW w42 (d STRING, t STRING) USING csv OPTIONS (path '@FILES@/text/tables/dt.csv', header 'true', timeZone 'UTC');

SELECT * FROM w42;

CREATE TEMPORARY VIEW w43 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/tables/esa', header 'true', enforceSchema 'false');

SELECT * FROM w43;

CREATE TEMPORARY VIEW w44 (B INT, a INT) USING csv OPTIONS (path '@FILES@/text/tables/esa', header 'true', enforceSchema 'false');

SELECT * FROM w44;

CREATE TEMPORARY VIEW w45 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/tables/esa', header 'true');

SELECT * FROM w45;

CREATE TEMPORARY VIEW w46 (b INT, x INT) USING csv OPTIONS (path '@FILES@/text/tables/esa', header 'true', enforceSchema 'false');

SELECT b FROM w46;

SELECT x FROM w46;

CREATE TEMPORARY VIEW w47 USING csv OPTIONS (path '@FILES@/text/tables/mm', header 'true', multiLine 'true');

SELECT * FROM w47;

CREATE TEMPORARY VIEW w48 USING csv OPTIONS (path '@FILES@/text/tables/mm', header 'true', inferSchema 'true', multiLine 'true');

SELECT * FROM w48;

CREATE TEMPORARY VIEW w49 USING csv OPTIONS (path '@FILES@/text/tables/mm', header 'true', samplingRatio '1.0', inferSchema 'true');

SELECT * FROM w49;

CREATE TEMPORARY VIEW w50 USING text OPTIONS (path '@FILES@/text/tables/{one.txt,one.csv}');

SELECT * FROM w50;

CREATE TEMPORARY VIEW w51 USING text OPTIONS (path '@FILES@/text/tables/one.*', pathGlobFilter '*.txt');

SELECT * FROM w51;

SELECT input_file_name(), value FROM text.`@FILES@/text/tables/one.txt` WHERE value LIKE 'a%';

CREATE TEMPORARY VIEW w53 USING csv OPTIONS (path '@FILES@/text/tables/one.csv', header 'true');

SELECT a, regexp_extract(input_file_name(), '[^/]*$', 0) FROM w53;

SELECT x.a FROM w53 x JOIN w53 y ON x.a=y.a;

SELECT * FROM w53 ORDER BY a DESC LIMIT 1;

