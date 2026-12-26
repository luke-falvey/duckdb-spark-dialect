-- CSV, JSON, text and binary files: direct queries, views with options, tables.
-- @FILES@ is the engine's copy of test/fixtures/files (test/fixtures/make_files.py)

SELECT * FROM csv.`@FILES@/text/basic/a.csv`;

SELECT * FROM csv.`@FILES@/text/basic/b.csv`;

SELECT * FROM csv.`@FILES@/text/basic/ty.csv`;

SELECT * FROM csv.`@FILES@/text/basic/dup.csv`;

SELECT * FROM csv.`@FILES@/text/basic/ml.csv`;

SELECT * FROM csv.`@FILES@/text/basic/crlf.csv`;

SELECT * FROM csv.`@FILES@/text/basic/pc`;

SELECT * FROM json.`@FILES@/text/basic/a.json`;

SELECT * FROM json.`@FILES@/text/basic/mix.json`;

SELECT * FROM json.`@FILES@/text/basic/num.json`;

SELECT * FROM json.`@FILES@/text/basic/arr.json`;

SELECT * FROM json.`@FILES@/text/basic/mlj.json`;

SELECT * FROM json.`@FILES@/text/basic/badj.json`;

SELECT * FROM json.`@FILES@/text/basic/dt.json`;

SELECT * FROM json.`@FILES@/text/basic/big.json`;

SELECT * FROM text.`@FILES@/text/basic/t.txt`;

SELECT * FROM text.`@FILES@/text/basic/pt`;

SELECT * FROM text.`@FILES@/text/basic/empty.csv`;

SELECT path, length, content FROM binaryFile.`@FILES@/text/basic/a.csv`;

CREATE TEMPORARY VIEW w1 USING csv OPTIONS (path '@FILES@/text/basic/a.csv', header 'true');

SELECT * FROM w1;

CREATE TEMPORARY VIEW w2 USING csv OPTIONS (path '@FILES@/text/basic/a.csv', header 'true', inferSchema 'true');

SELECT * FROM w2;

CREATE TEMPORARY VIEW w3 USING csv OPTIONS (path '@FILES@/text/basic/ty.csv', header 'true', inferSchema 'true');

SELECT * FROM w3;

CREATE TEMPORARY VIEW w4 USING csv OPTIONS (path '@FILES@/text/basic/hdr', header 'true');

SELECT * FROM w4;

CREATE TEMPORARY VIEW w5 USING csv OPTIONS (path '@FILES@/text/basic/mis', header 'true');

SELECT * FROM w5;

CREATE TEMPORARY VIEW w6 USING csv OPTIONS (path '@FILES@/text/basic/dup.csv', header 'true');

SELECT * FROM w6;

CREATE TEMPORARY VIEW w7 USING csv OPTIONS (path '@FILES@/text/basic/ml.csv', header 'true');

SELECT * FROM w7;

CREATE TEMPORARY VIEW w8 USING csv OPTIONS (path '@FILES@/text/basic/ml.csv', header 'true', multiLine 'true');

SELECT * FROM w8;

CREATE TEMPORARY VIEW w9 USING csv OPTIONS (path '@FILES@/text/basic/crlf.csv', header 'true');

SELECT * FROM w9;

CREATE TEMPORARY VIEW w10 USING csv OPTIONS (path '@FILES@/text/basic/tab.csv', header 'true', sep '\t');

SELECT * FROM w10;

CREATE TEMPORARY VIEW w11 USING csv OPTIONS (path '@FILES@/text/basic/tab.csv', header 'true', delimiter '	');

SELECT * FROM w11;

CREATE TEMPORARY VIEW w12 USING csv OPTIONS (path '@FILES@/text/basic/cmt.csv', header 'true', comment '#');

SELECT * FROM w12;

CREATE TEMPORARY VIEW w13 USING csv OPTIONS (path '@FILES@/text/basic/nulls.csv', header 'true', inferSchema 'true');

SELECT * FROM w13;

CREATE TEMPORARY VIEW w14 USING csv OPTIONS (path '@FILES@/text/basic/nulls.csv', header 'true', inferSchema 'true', nullValue 'NA');

SELECT * FROM w14;

CREATE TEMPORARY VIEW w15 USING csv OPTIONS (path '@FILES@/text/basic/nulls.csv', header 'true', inferSchema 'true', emptyValue 'E');

SELECT * FROM w15;

CREATE TEMPORARY VIEW w17 USING csv OPTIONS (path '@FILES@/text/basic/utf.csv', header 'true', inferSchema 'true');

SELECT * FROM w17;

CREATE TEMPORARY VIEW w18 USING csv OPTIONS (path '@FILES@/text/basic/bom.csv', header 'true', inferSchema 'true');

SELECT * FROM w18;

CREATE TEMPORARY VIEW w19 USING csv OPTIONS (path '@FILES@/text/basic/latin.csv', header 'true');

SELECT * FROM w19;

CREATE TEMPORARY VIEW w20 USING csv OPTIONS (path '@FILES@/text/basic/latin.csv', header 'true', encoding 'ISO-8859-1');

SELECT * FROM w20;

CREATE TEMPORARY VIEW w21 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/basic/bad.csv', header 'true');

SELECT * FROM w21;

CREATE TEMPORARY VIEW w22 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/basic/bad.csv', header 'true', mode 'DROPMALFORMED');

SELECT * FROM w22;

CREATE TEMPORARY VIEW w23 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/basic/bad.csv', header 'true', mode 'FAILFAST');

SELECT * FROM w23;

CREATE TEMPORARY VIEW w24 (a INT, b INT, _corrupt_record STRING) USING csv OPTIONS (path '@FILES@/text/basic/bad.csv', header 'true');

SELECT * FROM w24;

CREATE TEMPORARY VIEW w25 (a STRING) USING csv OPTIONS (path '@FILES@/text/basic/bad.csv', header 'true');

SELECT * FROM w25;

CREATE TEMPORARY VIEW w26 (name STRING, id INT) USING csv OPTIONS (path '@FILES@/text/basic/a.csv', header 'true');

SELECT * FROM w26;

CREATE TEMPORARY VIEW w27 (x STRING, y STRING, z STRING, w INT) USING csv OPTIONS (path '@FILES@/text/basic/a.csv');

SELECT * FROM w27;

CREATE TEMPORARY VIEW w28 (i BIGINT, l LONG, d FLOAT, b BOOLEAN, dt DATE, ts TIMESTAMP) USING csv OPTIONS (path '@FILES@/text/basic/ty.csv', header 'true');

SELECT * FROM w28;

CREATE TEMPORARY VIEW w29 (i DECIMAL(5,2), l INT, d DECIMAL(3,1), b STRING, dt DATE, ts TIMESTAMP) USING csv OPTIONS (path '@FILES@/text/basic/ty.csv', header 'true', dateFormat 'yyyy-MM-dd', timestampFormat 'yyyy-MM-dd HH:mm:ss');

SELECT * FROM w29;

CREATE TEMPORARY VIEW w30 USING csv OPTIONS (path '@FILES@/text/basic/b.csv', ignoreLeadingWhiteSpace 'true', ignoreTrailingWhiteSpace 'true');

SELECT * FROM w30;

CREATE TEMPORARY VIEW w31 USING csv OPTIONS (path '@FILES@/text/basic/b.csv', quote '', escape '');

SELECT * FROM w31;

CREATE TEMPORARY VIEW w32 USING csv OPTIONS (path '@FILES@/text/basic/pc');

SELECT * FROM w32;

CREATE TEMPORARY VIEW w33 USING csv OPTIONS (path '@FILES@/text/basic/a.csv', header 'true', foo 'bar');

SELECT * FROM w33;

CREATE TEMPORARY VIEW w34 (id STRING, o STRUCT<p: INT, q: STRING>, z INT) USING json OPTIONS (path '@FILES@/text/basic/a.json');

SELECT * FROM w34;

CREATE TEMPORARY VIEW w35 USING json OPTIONS (path '@FILES@/text/basic/mlj.json', multiLine 'true');

SELECT * FROM w35;

CREATE TEMPORARY VIEW w36 USING json OPTIONS (path '@FILES@/text/basic/badj.json', mode 'DROPMALFORMED');

SELECT * FROM w36;

CREATE TEMPORARY VIEW w37 USING json OPTIONS (path '@FILES@/text/basic/badj.json', mode 'FAILFAST');

SELECT * FROM w37;

CREATE TEMPORARY VIEW w38 (a INT) USING json OPTIONS (path '@FILES@/text/basic/badj.json');

SELECT * FROM w38;

CREATE TEMPORARY VIEW w39 (a INT, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/basic/badj.json');

SELECT * FROM w39;

CREATE TEMPORARY VIEW w40 (a INT) USING json OPTIONS (path '@FILES@/text/basic/mix.json');

SELECT * FROM w40;

CREATE TEMPORARY VIEW w41 USING json OPTIONS (path '@FILES@/text/basic/a.json', primitivesAsString 'true');

SELECT * FROM w41;

CREATE TEMPORARY VIEW w42 USING json OPTIONS (path '@FILES@/text/basic/num.json', prefersDecimal 'true');

SELECT * FROM w42;

CREATE TEMPORARY VIEW w43 USING json OPTIONS (path '@FILES@/text/basic/dt.json', inferTimestamp 'true');

SELECT * FROM w43;

CREATE TEMPORARY VIEW w44 (d DATE, t TIMESTAMP) USING json OPTIONS (path '@FILES@/text/basic/dt.json');

SELECT * FROM w44;

CREATE TEMPORARY VIEW w45 USING text OPTIONS (path '@FILES@/text/basic/t.txt');

SELECT * FROM w45;

CREATE TEMPORARY VIEW w46 USING text OPTIONS (path '@FILES@/text/basic/t.txt', wholetext 'true');

SELECT * FROM w46;

CREATE TEMPORARY VIEW w47 USING text OPTIONS (path '@FILES@/text/basic/t.txt', lineSep '1');

SELECT * FROM w47;

CREATE TEMPORARY VIEW w48 (x STRING) USING text OPTIONS (path '@FILES@/text/basic/t.txt');

SELECT * FROM w48;

CREATE TEMPORARY VIEW w49 (x INT) USING text OPTIONS (path '@FILES@/text/basic/t.txt');

SELECT * FROM w49;

CREATE TEMPORARY VIEW w50 USING text OPTIONS (path '@FILES@/text/basic/pt');

SELECT * FROM w50;

CREATE TABLE c1 USING csv OPTIONS (header 'true', inferSchema 'true') LOCATION '@FILES@/text/basic/a.csv';

SELECT * FROM c1;

DESCRIBE c1;

CREATE TABLE c2 (a INT, k INT) USING csv PARTITIONED BY (k) LOCATION '@FILES@/text/basic/pc';

MSCK REPAIR TABLE c2;

SELECT * FROM c2;

