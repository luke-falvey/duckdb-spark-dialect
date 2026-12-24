-- from_json with a field that does not convert: true keeps the fields that converted in nested structs, arrays of
-- structs and maps of structs; false fails the whole nested value (a top-level struct field is NULL either way).
-- Scalar array elements and scalar map values never keep a partial result; FAILFAST, the corrupt-record field, columns,
-- NULLs and from_csv / schema_of_json as controls

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT'), from_json('{"a":"x","b":2}', 'a INT, b INT');

SELECT from_json('{"a":1,"s":{"x":1,"y":"bad"}}', 'a INT, s STRUCT<x: INT, y: INT>');

SELECT from_json('{"s":{"t":{"u":1,"v":"bad"},"w":5}}', 's STRUCT<t: STRUCT<u: INT, v: INT>, w: INT>');

SELECT from_json('{"a":1,"arr":[1,"x",3]}', 'a INT, arr ARRAY<INT>'), from_json('{"a":1,"arr":[[1],[2,"x"]]}', 'a INT, arr ARRAY<ARRAY<INT>>');

SELECT from_json('{"a":1,"arr":[{"x":1},{"x":"bad"}]}', 'a INT, arr ARRAY<STRUCT<x: INT>>');

SELECT from_json('{"a":1,"arr":[{"x":1,"y":2},{"x":"bad","y":3}]}', 'a INT, arr ARRAY<STRUCT<x: INT, y: INT>>');

SELECT from_json('{"a":1,"m":{"k1":1,"k2":"x"}}', 'a INT, m MAP<STRING, INT>');

SELECT from_json('{"a":1,"m":{"k1":{"x":1},"k2":{"x":"bad"}}}', 'a INT, m MAP<STRING, STRUCT<x: INT>>');

SELECT from_json('[{"a":1,"b":2},{"a":"x","b":3}]', 'ARRAY<STRUCT<a: INT, b: INT>>');

SELECT from_json('[1,"x",3]', 'ARRAY<INT>'), from_json('{"k1":1,"k2":"x"}', 'MAP<STRING, INT>');

SELECT from_json('{"k1":{"x":1,"y":"b"},"k2":{"x":2,"y":3}}', 'MAP<STRING, STRUCT<x: INT, y: INT>>');

SELECT from_json('{"a":1}', 'ARRAY<STRUCT<a: INT>>');

SELECT from_json('{"a":1,', 'a INT, b INT'), from_json('[{"a":1}]', 'a INT'), from_json('', 'a INT'), from_json('{"a":1.5}', 'a INT');

SELECT from_json('{"a":1,"b":"x"}', 'a INT, b INT, _corrupt_record STRING');

SELECT from_json('{"a":1,"s":{"x":1,"y":"bad"}}', 'a INT, s STRUCT<x: INT, y: INT>, _corrupt_record STRING');

SELECT from_json('{"a":1,"s":{"x":1,"y":2}}', 'a INT, s STRUCT<x: INT, y: INT>, _corrupt_record STRING');

SELECT from_json(CAST(NULL AS STRING), 'a INT, s STRUCT<x: INT, y: INT>'), from_json('{"a":null,"s":null}', 'a INT, s STRUCT<x: INT, y: INT>');

SELECT from_json(x, 'a INT, s STRUCT<x: INT, y: INT>') FROM VALUES ('{"a":1,"s":{"x":1,"y":"bad"}}'), ('{"a":2,"s":{"x":3,"y":4}}'), (NULL), ('{bad') AS t(x);

SELECT from_json(x, 'ARRAY<STRUCT<a: INT>>') FROM VALUES ('[{"a":1},{"a":"z"}]'), ('[{"a":2}]'), (NULL) AS t(x);

SELECT from_json('{"a":1,"s":{"x":1,"y":"bad"}}', 'a INT, s STRUCT<x: INT, y: INT>', map('mode', 'FAILFAST'));

SELECT schema_of_json('{"a":1,"s":{"x":"bad"}}'), from_csv('1,x', 'a INT, b INT');

-- after a failure below the top level without partial results, Spark's parser reads on at the top level from the
-- failing value: the keys that follow in the nested input are matched against the top-level fields, and the nested
-- object's closing brace ends the record
SELECT from_json('{"a":{"x":"q","y":5},"b":2,"y":9}', 'a STRUCT<x: INT, y: INT>, b INT, y INT');

SELECT from_json('{"s":{"m":{"k1":"x","a":7}},"a":1}', 'a INT, s STRUCT<m: MAP<STRING, INT>>');

SELECT from_json('{"s":{"arr":[1,"x",{"b":3}],"b":4},"b":5}', 'b INT, s STRUCT<arr: ARRAY<INT>, b INT>');

SELECT from_json('{"s":{"t":{"u":"bad","w":1},"w":2},"w":3}', 's STRUCT<t: STRUCT<u: INT, w: INT>, w: INT>, w INT');

-- @set spark.sql.ansi.enabled=true
SELECT from_json('{"a":1,"s":{"x":1,"y":"bad"}}', 'a INT, s STRUCT<x: INT, y: INT>'), from_json('[{"a":1,"b":2},{"a":"x","b":3}]', 'ARRAY<STRUCT<a: INT, b: INT>>');

-- the value when the query runs, not the view's (JacksonParser reads the session's conf)
-- @setup
CREATE OR REPLACE TEMPORARY VIEW partial_v AS SELECT from_json('{"a":1,"s":{"x":1,"y":"bad"}}', 'a INT, s STRUCT<x: INT, y: INT>') AS j;

-- @set spark.sql.json.enablePartialResults=false
SELECT j FROM partial_v;

-- @set spark.sql.json.enablePartialResults=true
SELECT j FROM partial_v;
