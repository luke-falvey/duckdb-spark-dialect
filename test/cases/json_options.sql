-- from_json and schema_of_json: numbers as timestamps, datetime formats, parser options, half surrogates

SELECT from_json('{"t":6}', 't TIMESTAMP');

SELECT from_json('{"t":6}', 't TIMESTAMP', map('timestampFormat','yyyy'));

SELECT from_json('{"t":6,"u":{"t":7}}', 't TIMESTAMP, u STRUCT<t:TIMESTAMP>, _corrupt_record STRING');

SELECT from_json('{"t":-6.0,"d":5}', 't TIMESTAMP, d DATE, _corrupt_record STRING', map('timestampFormat','yyyy'));

SELECT from_json('{"t":"2020","d":"x","b":1}', 't TIMESTAMP, d DATE, b INT, _corrupt_record STRING', map('timestampFormat','yyyy','dateFormat','dd'));

SELECT from_json(s, 't TIMESTAMP, _corrupt_record STRING', map('timestampFormat','dd/MM/yyyy HH:mm VV')) FROM VALUES ('{"t":"01/02/2020 10:00 Europe/Paris"}'), ('{"t":"01/02/2020"}'), ('{"t":null}'), (null) t(s);

SELECT from_json('{"t":"01/02/2020"}', 't TIMESTAMP_NTZ, _corrupt_record STRING', map('timestampNTZFormat','dd/MM/yyyy'));

SELECT from_json('{"a":"\\ud800x"}', 'a STRING'), from_json('{"a":"\\ud83d\\ude00\\udc00"}', 'a STRING');

SELECT schema_of_json('{"a b":1,"1":2,"x":{"é":[]},"a`c":null}');

SELECT schema_of_json('{"a":1.10,"b":"0.05","c":123456789012345678901234567890}', map('prefersDecimal','true'));

SELECT schema_of_json('[{"a":1},{"b":[null,{"c":1}]}]');

SELECT schema_of_json('{}'), schema_of_json('[{}]'), schema_of_json('[]'), schema_of_json('{"a":{}}'), schema_of_json('null'), schema_of_json('""'), schema_of_json('1e5'), schema_of_json('12345678901234567890');

SELECT schema_of_json('{"t":"2024-01-01"}', map('inferTimestamp','true')), schema_of_json('{t:1}', map('allowUnquotedFieldNames','true')), schema_of_json('{"t":01}', map('allowNumericLeadingZeros','true'));

SELECT schema_of_json('{t:1}');

SELECT schema_of_json('{"a":1,"a":"x"}'), schema_of_json('{"a":null}', map('dropFieldIfAllNull','true')), schema_of_json('[1,"a",true]'), schema_of_json('{"a":NaN}');

SELECT from_json('{a:1}', 'a INT', map('allowUnquotedFieldNames','true')), from_json("{'a':1}", 'a INT', map('allowSingleQuotes','false')), from_json('{"a":007}', 'a INT', map('allowNumericLeadingZeros','true')), from_json('/*c*/{"a":7}', 'a INT', map('allowComments','true')), from_json('{"a":"\\q"}', 'a STRING', map('allowBackslashEscapingAnyCharacter','true')), from_json('{"a":NaN}', 'a DOUBLE', map('allowNonNumericNumbers','false'));

SELECT from_json('{"a``b":1,"a`b":2}', '`a``b` INT');

-- @setup
SET spark.sql.session.timeZone=America/New_York;

SELECT CAST(from_json(s, 't TIMESTAMP, u STRUCT<t:TIMESTAMP>, l ARRAY<TIMESTAMP>, _corrupt_record STRING') AS STRING) FROM VALUES ('{"t":6,"u":{"t":1700000000},"l":[1,"2024-01-01","2024-07-01T00:00:00Z",2.5]}'), ('{"t":99999999999999999999}'), ('{"t":1720000000,"u":{"t":"x"}}') t(s);

SELECT CAST(from_json(s, 't TIMESTAMP, u STRUCT<t:TIMESTAMP>, l ARRAY<TIMESTAMP>, _corrupt_record STRING', map('timestampFormat','dd/MM/yyyy')) AS STRING) FROM VALUES ('{"t":6,"u":{"t":1700000000},"l":[1,"01/01/2024","2024-07-01T00:00:00Z"]}'), ('{"t":"01/07/2024"}'), ('{"t":1720000000,"u":{"t":"x"}}') t(s);

-- @setup
SET spark.sql.session.timeZone=+05:30;

SELECT CAST(from_json(s, 't TIMESTAMP, u STRUCT<t:TIMESTAMP>, l ARRAY<TIMESTAMP>, _corrupt_record STRING', map('timestampFormat','dd/MM/yyyy')) AS STRING) FROM VALUES ('{"t":6,"u":{"t":1700000000},"l":[1,"01/01/2024","2024-07-01T00:00:00Z"]}'), ('{"t":"01/07/2024"}'), ('{"t":1720000000,"u":{"t":"x"}}') t(s);

SELECT CAST(from_json(s, 't TIMESTAMP, u STRUCT<t:TIMESTAMP>') AS STRING) FROM VALUES ('{"t":6,"u":{"t":1700000000}}') t(s);
