-- the corrupt-record field of from_json / from_csv: the STRING field named like the setting (an explicit
-- columnNameOfCorruptRecord option wins) receives the text of a malformed record; a non-STRING one is
-- _LEGACY_ERROR_TEMP_1097 when the query runs; nested fields, arrays and maps are never corrupt-record fields

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _bad STRING');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING, _bad STRING');

SELECT from_json('{"a":1,"b":2}', 'a INT, b INT, _corrupt_record STRING, _bad STRING');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING, _bad STRING', map('columnNameOfCorruptRecord', '_corrupt_record'));

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING, _bad STRING', map('columnNameOfCorruptRecord', '_bad'));

SELECT from_json('{"a":"x"}', 'a INT, b STRING', map('columnNameOfCorruptRecord', 'b'));

SELECT from_json('{bad', 'a INT, b INT, _corrupt_record STRING, _bad STRING');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record INT');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _bad INT');

SELECT from_json(CAST(NULL AS STRING), 'a INT, _corrupt_record INT');

SELECT from_json('{"a":1,"_corrupt_record":"lit"}', 'a INT, _corrupt_record STRING');

SELECT from_json('{"a":1,"s":{"x":"bad"}}', 'a INT, s STRUCT<x: INT, _corrupt_record: STRING>, _corrupt_record STRING');

SELECT from_json('{"a":1,"b":"x"}', 'ARRAY<STRUCT<a: INT, b: INT, _corrupt_record: STRING>>');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING').b, from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING')._corrupt_record;

SELECT from_json(x, 'a INT, b INT, _corrupt_record STRING, _bad STRING') FROM VALUES ('{"a":1,"b":"x"}'), ('{"a":1,"b":2}'), (NULL), ('{bad') AS t(x);

SELECT from_csv('1,x', 'a INT, b INT, _corrupt_record STRING');

SELECT from_csv('1,x', 'a INT, b INT, _bad STRING');

SELECT from_csv('1,2', 'a INT, b INT, _corrupt_record STRING');

SELECT from_csv('1,2', 'a INT, b INT, _corrupt_record STRING, _bad STRING');

SELECT from_csv('1', 'a INT, b INT, _corrupt_record STRING'), from_csv('1,2,3', 'a INT, b INT, _corrupt_record STRING');

SELECT from_csv('1,x', 'a INT, b INT, _corrupt_record STRING, _bad STRING', map('columnNameOfCorruptRecord', '_bad'));

SELECT from_csv('1,x', 'a INT, b INT, _corrupt_record INT');

SELECT from_csv('1,x', 'a INT, b INT, _bad INT');

SELECT from_csv('1,x', 'a INT, b INT, _corrupt_record STRING')._corrupt_record, from_csv('1,x', 'a INT, b INT, _bad STRING')._bad;

SELECT from_csv(x, 'a INT, b INT, _corrupt_record STRING') FROM VALUES ('1,2'), ('1,x'), (NULL), ('3') AS t(x);

SELECT schema_of_csv('1,x');
