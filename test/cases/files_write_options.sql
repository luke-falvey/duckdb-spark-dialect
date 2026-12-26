-- INSERT OVERWRITE DIRECTORY and the options of the CSV, JSON and text writers

-- @setup
SET spark.sql.session.timeZone=UTC;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d0' USING csv OPTIONS (header 'true') SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d0`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d1' USING parquet SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/d1`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d2' USING json SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d2`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d3' USING text SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d3`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d5' USING csv OPTIONS (compression 'gzip') SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/d5`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d6' USING nope SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d6`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d7'  SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d7`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d8' STORED AS PARQUET SELECT 1 a, 'x' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d8`;

INSERT OVERWRITE LOCAL DIRECTORY '@FILES@/w/d20' USING csv SELECT 1 a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d20`;

INSERT OVERWRITE DIRECTORY USING csv OPTIONS (path '@FILES@/w/d21') SELECT 1 a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d21`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/d21' USING json SELECT 2 a, NULL b, array(1,NULL) c, named_struct('x',NULL) d, map('k',1) e, date'2024-01-01' f, timestamp'2024-01-01 01:02:03.45' g, X'4142' h, 1.50 i, 1e10 j, double('NaN') k, interval 1 day l;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/d21`;

INSERT OVERWRITE DIRECTORY USING csv SELECT 1 a;

SELECT * FROM json.`@FILES@/w/d21`;

INSERT INTO csv.`@FILES@/w/d20` VALUES (1);

INSERT INTO parquet.`@FILES@/w/d1` VALUES (1,'x');

INSERT OVERWRITE DIRECTORY '@FILES@/w/o1' USING csv OPTIONS (nullValue 'NA', emptyValue 'E') SELECT /*+ COALESCE(1) */ * FROM VALUES (1,NULL,''),(2,'NA','"q"') t(a,b,c);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o1`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o2' USING csv OPTIONS (quoteAll 'true') SELECT 1 a, 'x' b, CAST(NULL AS STRING) c;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o2`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o3' USING csv OPTIONS (escapeQuotes 'false') SELECT 'a"b' a, 'c,"d"' b;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o3`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o4' USING csv OPTIONS (escape '|') SELECT 'a"b' a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o4`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o5' USING csv OPTIONS (ignoreLeadingWhiteSpace 'false', ignoreTrailingWhiteSpace 'false') SELECT ' a ' a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o5`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o6' USING csv  SELECT ' a ' a, 'x
y' b, '#c' c, 'a\\b' d, '"' e;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o6`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o7' USING csv OPTIONS (dateFormat 'dd/MM/yyyy', timestampFormat 'yyyy') SELECT date'2024-02-01' a, timestamp'2024-02-01 01:02:03' b, timestamp_ntz'2024-02-01 01:02:03' c;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o7`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o8' USING csv  SELECT date'2024-02-01' a, timestamp'2024-02-01 01:02:03.123456' b, timestamp_ntz'2024-02-01 01:02:03' c, 1.5BD d, 1e20D e, float(0.1) f, true g, X'41' h;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o8`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o9' USING csv OPTIONS (lineSep ';') SELECT /*+ COALESCE(1) */ * FROM (SELECT 1 a UNION ALL SELECT 2);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o9`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o10' USING csv OPTIONS (encoding 'UTF-16') SELECT 'é' a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o10`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o11' USING csv OPTIONS (quote '') SELECT 'a,b' a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o11`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o12' USING csv OPTIONS (header 'true', sep '\t') SELECT 1 `a b`, 2 `c"d`;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o12`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o13' USING csv OPTIONS (charToEscapeQuoteEscaping '#') SELECT 'a\\"b' a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o13`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o14' USING json OPTIONS (ignoreNullFields 'false') SELECT 1 a, NULL b, named_struct('x',CAST(NULL AS INT)) c;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o14`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o15' USING json OPTIONS (dateFormat 'dd/MM/yyyy', timestampFormat 'yyyy') SELECT date'2024-02-01' a, timestamp'2024-02-01 01:02:03' b, timestamp_ntz'2024-02-01 01:02:03' c;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o15`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o16' USING json OPTIONS (lineSep ';') SELECT /*+ COALESCE(1) */ * FROM (SELECT 1 a UNION ALL SELECT 2);

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o16`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o17' USING json OPTIONS (encoding 'UTF-16LE') SELECT 'é' a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o17`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o18' USING json OPTIONS (pretty 'true') SELECT 1 a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o18`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o19' USING json OPTIONS (compression 'gzip') SELECT 1 a;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f FROM binaryFile.`@FILES@/w/o19`;

INSERT OVERWRITE DIRECTORY '@FILES@/w/o20' USING json  SELECT 'a/b"\n é\u0001' a, map(1,2) b, interval 1 month c, interval 1 hour d;

SELECT regexp_replace(regexp_replace(path, '^.*/w/', ''), '-[0-9a-f]{8}-[0-9a-f-]{27}', '') f, CAST(content AS STRING) c FROM binaryFile.`@FILES@/w/o20`;
