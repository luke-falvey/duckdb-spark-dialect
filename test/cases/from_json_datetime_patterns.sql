-- from_json / from_csv datetime format options the formatter rejects or cannot match: Spark's JSON / CSV readers fail
-- the record (null under PERMISSIVE, MALFORMED_RECORD_IN_PARSING under FAILFAST); a pattern only the legacy formatter
-- takes stays DATETIME_PATTERN_RECOGNITION. Ruling: Spark expert, live pyspark 3.5.10 (see the PR).

SELECT CAST(from_json('{"t":"2024-01-01","a":["2024-01-01"]}', 't DATE, a ARRAY<DATE>', map('dateFormat', 'yyyy-MM-dd VV')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-01 10:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV', 'mode', 'FAILFAST')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-01 10:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-01 10:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss Q')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-01 10:00:00"}', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss Q', 'mode', 'FAILFAST')) AS STRING);

SELECT CAST(from_json('{"a":["2024-01-01 10:00:00"]}', 'a ARRAY<TIMESTAMP>', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss Q')) AS STRING);

SELECT CAST(from_json('{"t":"2024-01-01"}', 't DATE', map('dateFormat', 'yyyy-MM-dd', 'mode', 'FAILFAST')) AS STRING);

SELECT CAST(from_json('{"t":null}', 't DATE', map('dateFormat', 'yyyy-MM-dd VV', 'mode', 'FAILFAST')) AS STRING);

SELECT CAST(from_csv('2024-01-01 10:00:00', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss VV')) AS STRING);

SELECT CAST(from_csv('2024-01-01 10:00:00', 't TIMESTAMP', map('timestampFormat', 'yyyy-MM-dd HH:mm:ss Q')) AS STRING);

SELECT CAST(from_json('{"t":"Friday"}', 't TIMESTAMP', map('timestampFormat', 'EEEEEE')) AS STRING);

SELECT CAST(to_timestamp('2024-01-01 10:00:00', 'yyyy-MM-dd HH:mm:ss Q') AS STRING);
