-- CSV and JSON files: options, modes, inference and malformed records.
-- @FILES@ is the engine's copy of test/fixtures/files (test/fixtures/make_files.py)

CREATE TEMPORARY VIEW w1 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true', mode 'DROPMALFORMED');

SELECT * FROM w1;

SELECT count(*) FROM w1;

SELECT a FROM w1;

SELECT b FROM w1 WHERE a=2;

CREATE TEMPORARY VIEW w2 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true', mode 'FAILFAST');

SELECT * FROM w2;

SELECT count(*) FROM w2;

SELECT a FROM w2;

SELECT b FROM w2 WHERE a=2;

CREATE TEMPORARY VIEW w3 (a INT, b INT, _corrupt_record STRING) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true');

SELECT * FROM w3;

SELECT count(*) FROM w3;

SELECT a, _corrupt_record FROM w3;

SELECT _corrupt_record FROM w3;

SELECT b FROM w3 WHERE _corrupt_record IS NOT NULL;

SELECT count(_corrupt_record) FROM w3;

CREATE TEMPORARY VIEW w4 (a INT, b INT, cc STRING) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true', columnNameOfCorruptRecord 'cc');

SELECT * FROM w4;

CREATE TEMPORARY VIEW w5 (a INT, _corrupt_record INT) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true');

SELECT * FROM w5;

CREATE TEMPORARY VIEW w6 (a INT, b INT, _corrupt_record STRING) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true', mode 'DROPMALFORMED');

SELECT * FROM w6;

CREATE TEMPORARY VIEW w7 (a INT, b INT) USING csv OPTIONS (path '@FILES@/text/options/bad.csv', header 'true', mode 'DROPMALFORMED', columnPruning 'false');

SELECT * FROM w7;

SELECT count(*) FROM w7;

SELECT a FROM w7;

SELECT b FROM w7 WHERE a=2;

CREATE TEMPORARY VIEW w8 USING csv OPTIONS (path '@FILES@/text/options/m.csv', header 'true', multiLine 'true');

SELECT * FROM w8;

CREATE TEMPORARY VIEW w9 USING csv OPTIONS (path '@FILES@/text/options/m2.csv', header 'true', multiLine 'true');

SELECT * FROM w9;

CREATE TEMPORARY VIEW w10 (a INT, b STRING, _corrupt_record STRING) USING csv OPTIONS (path '@FILES@/text/options/m2.csv', header 'true', multiLine 'true');

SELECT * FROM w10;

CREATE TEMPORARY VIEW w11 (a INT, b STRING) USING csv OPTIONS (path '@FILES@/text/options/m2.csv', header 'true', multiLine 'true', mode 'DROPMALFORMED');

SELECT * FROM w11;

SELECT count(*) FROM w11;

SELECT a FROM w11;

CREATE TEMPORARY VIEW w12 USING csv OPTIONS (path '@FILES@/text/options/cr.csv', header 'true');

SELECT * FROM w12;

CREATE TEMPORARY VIEW w13 USING csv OPTIONS (path '@FILES@/text/options/cr.csv', header 'true', multiLine 'true');

SELECT * FROM w13;

CREATE TEMPORARY VIEW w14 USING csv OPTIONS (path '@FILES@/text/options/sep.csv', header 'true', sep '|', lineSep ';');

SELECT * FROM w14;

CREATE TEMPORARY VIEW w15 USING csv OPTIONS (path '@FILES@/text/options/g.csv.gz', header 'true');

SELECT * FROM w15;

CREATE TEMPORARY VIEW w16 USING csv OPTIONS (path '@FILES@/text/options/ws.csv', header 'true');

SELECT * FROM w16;

CREATE TEMPORARY VIEW w17 USING csv OPTIONS (path '@FILES@/text/options/ws.csv', header 'true', inferSchema 'true');

SELECT * FROM w17;

CREATE TEMPORARY VIEW w18 USING csv OPTIONS (path '@FILES@/text/options/inv.csv', header 'true');

SELECT * FROM w18;

CREATE TEMPORARY VIEW w19 USING csv OPTIONS (path '@FILES@/text/options/hh.csv', header 'true', inferSchema 'true');

SELECT * FROM w19;

CREATE TEMPORARY VIEW w20 USING csv OPTIONS (path '@FILES@/text/options/num.csv', header 'true', inferSchema 'true');

SELECT * FROM w20;

CREATE TEMPORARY VIEW w21 USING csv OPTIONS (path '@FILES@/text/options/dts.csv', header 'true', inferSchema 'true');

SELECT * FROM w21;

CREATE TEMPORARY VIEW w22 USING csv OPTIONS (path '@FILES@/text/options/dts.csv', header 'true', inferSchema 'true', preferDate 'false');

SELECT * FROM w22;

CREATE TEMPORARY VIEW w23 USING csv OPTIONS (path '@FILES@/text/options/dts.csv', header 'true', inferSchema 'true', timestampFormat 'yyyy-MM-dd HH:mm:ss');

SELECT * FROM w23;

CREATE TEMPORARY VIEW w24 USING csv OPTIONS (path '@FILES@/text/options/dts.csv', header 'true', inferSchema 'true', dateFormat 'yyyy-MM-dd', timestampNTZFormat 'x');

SELECT * FROM w24;

CREATE TEMPORARY VIEW w25 USING csv OPTIONS (path '@FILES@/text/options/sq.csv', header 'true');

SELECT * FROM w25;

CREATE TEMPORARY VIEW w26 USING csv OPTIONS (path '@FILES@/text/options/q.csv', header 'true', quote "'");

SELECT * FROM w26;

CREATE TEMPORARY VIEW w27 USING csv OPTIONS (path '@FILES@/text/options/e', header 'true');

SELECT * FROM w27;

CREATE TEMPORARY VIEW w28 USING csv OPTIONS (path '@FILES@/text/options/w', header 'true');

SELECT * FROM w28;

CREATE TEMPORARY VIEW w29 (a INT, c INT) USING csv OPTIONS (path '@FILES@/text/options/w', header 'true', sep ',', enforceSchema 'false');

SELECT * FROM w29;

CREATE TEMPORARY VIEW w30 USING csv OPTIONS (path '@FILES@/text/options/w', header 'x');

SELECT * FROM w30;

CREATE TEMPORARY VIEW w31 USING csv OPTIONS (path '@FILES@/text/options/w', samplingRatio '0');

SELECT * FROM w31;

CREATE TEMPORARY VIEW w32 (a ARRAY<INT>) USING csv OPTIONS (path '@FILES@/text/options/w');

SELECT * FROM w32;

CREATE TEMPORARY VIEW w33 (a BINARY) USING csv OPTIONS (path '@FILES@/text/options/w');

SELECT * FROM w33;

CREATE TEMPORARY VIEW w34 (a CHAR(3), b VARCHAR(1)) USING csv OPTIONS (path '@FILES@/text/options/w');

CREATE TEMPORARY VIEW w35 USING csv OPTIONS (path '@FILES@/text/options/w', header 'true', inferSchema 'true');

SELECT a, input_file_name() FROM w35;

DESCRIBE w35;

CREATE TEMPORARY VIEW w36 USING json OPTIONS (path '@FILES@/text/options/a1.json');

SELECT * FROM w36;

CREATE TEMPORARY VIEW w37 USING json OPTIONS (path '@FILES@/text/options/a1.json', mode 'DROPMALFORMED');

SELECT * FROM w37;

CREATE TEMPORARY VIEW w38 (a INT, b STRING) USING json OPTIONS (path '@FILES@/text/options/a1.json');

SELECT * FROM w38;

SELECT count(*) FROM w38;

SELECT b FROM w38;

CREATE TEMPORARY VIEW w39 (a INT, b STRING) USING json OPTIONS (path '@FILES@/text/options/a1.json', mode 'DROPMALFORMED');

SELECT * FROM w39;

SELECT count(*) FROM w39;

SELECT b FROM w39;

CREATE TEMPORARY VIEW w40 (a INT, b STRING, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/options/a1.json');

SELECT * FROM w40;

SELECT count(*) FROM w40;

SELECT a, _corrupt_record FROM w40;

SELECT _corrupt_record FROM w40;

SELECT b FROM w40 WHERE _corrupt_record IS NOT NULL;

SELECT count(_corrupt_record) FROM w40;

CREATE TEMPORARY VIEW w41 USING json OPTIONS (path '@FILES@/text/options/t.json');

SELECT * FROM w41;

CREATE TEMPORARY VIEW w42 USING json OPTIONS (path '@FILES@/text/options/dup.json');

SELECT * FROM w42;

CREATE TEMPORARY VIEW w43 USING json OPTIONS (path '@FILES@/text/options/dup2.json');

SELECT * FROM w43;

CREATE TEMPORARY VIEW w44 USING json OPTIONS (path '@FILES@/text/options/mo.json');

SELECT * FROM w44;

CREATE TEMPORARY VIEW w45 USING json OPTIONS (path '@FILES@/text/options/scal.json');

SELECT * FROM w45;

CREATE TEMPORARY VIEW w46 USING json OPTIONS (path '@FILES@/text/options/mix2.json');

SELECT * FROM w46;

CREATE TEMPORARY VIEW w47 USING json OPTIONS (path '@FILES@/text/options/inv.json');

SELECT * FROM w47;

CREATE TEMPORARY VIEW w48 USING json OPTIONS (path '@FILES@/text/options/num2.json');

SELECT * FROM w48;

CREATE TEMPORARY VIEW w49 USING json OPTIONS (path '@FILES@/text/options/ts.json');

SELECT * FROM w49;

CREATE TEMPORARY VIEW w50 USING json OPTIONS (path '@FILES@/text/options/nest.json');

SELECT * FROM w50;

CREATE TEMPORARY VIEW w51 USING json OPTIONS (path '@FILES@/text/options/mo.json', multiLine 'true');

SELECT * FROM w51;

CREATE TEMPORARY VIEW w52 USING json OPTIONS (path '@FILES@/text/options/t.json', dropFieldIfAllNull 'true');

SELECT * FROM w52;

CREATE TEMPORARY VIEW w53 USING json OPTIONS (path '@FILES@/text/options/num2.json', prefersDecimal 'true');

SELECT * FROM w53;

CREATE TEMPORARY VIEW w54 USING json OPTIONS (path '@FILES@/text/options/num2.json', allowNumericLeadingZeros 'true');

SELECT * FROM w54;

CREATE TEMPORARY VIEW w55 USING json OPTIONS (path '@FILES@/text/options/ts.json', inferTimestamp 'true');

-- (a time alone is read as that time today)
SELECT a, date_format(b, 'HH:mm'), c, d FROM w55;

CREATE TEMPORARY VIEW w56 USING json OPTIONS (path '@FILES@/text/options/ts.json', prefersDecimal 'true');

SELECT * FROM w56;

CREATE TEMPORARY VIEW w57 USING json OPTIONS (path '@FILES@/text/options/ts.json', inferTimestamp 'true', timestampFormat 'HH:mm');

SELECT * FROM w57;

CREATE TEMPORARY VIEW w58 (a STRUCT<b: INT, c: STRING>, m ARRAY<INT>, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/options/nest.json');

SELECT * FROM w58;

SELECT a.b, _corrupt_record FROM w58;

SELECT m, _corrupt_record FROM w58;

CREATE TEMPORARY VIEW w59 (a STRUCT<b: INT, c: STRING>, m ARRAY<INT>) USING json OPTIONS (path '@FILES@/text/options/nest.json', mode 'FAILFAST');

CREATE TEMPORARY VIEW w60 (a STRING, _corrupt_record STRING) USING json OPTIONS (path '@FILES@/text/options/inv.json');

SELECT * FROM w60;

CREATE TEMPORARY VIEW w61 (a INT) USING json OPTIONS (path '@FILES@/text/options/dup2.json');

SELECT * FROM w61;

CREATE TEMPORARY VIEW w62 (a INT, _corrupt_record INT) USING json OPTIONS (path '@FILES@/text/options/a1.json');

SELECT * FROM w62;

CREATE TEMPORARY VIEW w63 (b MAP<STRING,STRING>) USING json OPTIONS (path '@FILES@/text/options/t.json');

CREATE TEMPORARY VIEW w64 USING text OPTIONS (path '@FILES@/text/options/x.txt');

SELECT * FROM w64;

SELECT count(*) FROM w64;

SELECT value, input_file_name() FROM w64;

CREATE TEMPORARY VIEW w65 USING text OPTIONS (path '@FILES@/text/options/e.txt', wholetext 'true');

SELECT * FROM w65;

CREATE TEMPORARY VIEW w66 USING text OPTIONS (path '@FILES@/text/options/bom.txt');

SELECT * FROM w66;

CREATE TEMPORARY VIEW w67 USING text OPTIONS (path '@FILES@/text/options/bom.txt', wholetext 'true');

SELECT length(value) FROM w67;

CREATE TEMPORARY VIEW w68 USING text OPTIONS (path '@FILES@/text/options/i.txt');

SELECT * FROM w68;

CREATE TEMPORARY VIEW w69 (a STRING, b STRING) USING text OPTIONS (path '@FILES@/text/options/x.txt');

SELECT * FROM w69;

CREATE TEMPORARY VIEW w70 USING text OPTIONS (path '@FILES@/text/options/x.txt', lineSep '');

SELECT * FROM w70;

CREATE TEMPORARY VIEW w71 USING text OPTIONS (path '@FILES@/text/options/x.txt', lineSep '\r\n');

SELECT * FROM w71;

