-- A NULL literal input and an argument that fails when folded (live Spark 3.5.10). GetJsonObject and ArrayJoin read
-- their json / array first: a foldable call over a NULL one is NULL without evaluating the rest, a call that is not
-- foldable still folds its other children. Concat and ParseUrl are not NullIntolerant and evaluate every child, so a
-- failing argument raises next to a NULL one too (row by row Concat still stops at its first NULL argument).

-- @setup
CREATE TABLE nfe (id INT, s STRING, a ARRAY<STRING>) USING parquet;

-- @setup
INSERT INTO nfe VALUES (1, 'http://a.b/c?x=1', array('a', NULL, 'b')), (2, NULL, NULL);

SELECT get_json_object(CAST(NULL AS STRING), regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT get_json_object(CAST(NULL AS STRING), regexp_extract('0', '', 3));

SELECT get_json_object(CAST(NULL AS STRING), concat(s, regexp_extract('0', '', 3))) FROM nfe WHERE false;

SELECT get_json_object(s, regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT array_join(CAST(NULL AS ARRAY<STRING>), ',', regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT array_join(CAST(NULL AS ARRAY<STRING>), regexp_extract('0', '', 3));

SELECT array_join(a, ',', regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT array_join(CAST(NULL AS ARRAY<STRING>), concat(s, regexp_extract('0', '', 3))) FROM nfe WHERE false;

SELECT concat(CAST(NULL AS STRING), regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT concat(CAST(NULL AS STRING), regexp_extract('0', '', 3));

SELECT concat(s, CAST(NULL AS STRING), regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT concat(regexp_extract('0', '', 3), CAST(NULL AS STRING), s) FROM nfe WHERE false;

SELECT CAST(NULL AS STRING) || regexp_extract('0', '', 3) FROM nfe WHERE false;

SELECT parse_url(CAST(NULL AS STRING), regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT parse_url(CAST(NULL AS STRING), 'QUERY', regexp_extract('0', '', 3)) FROM nfe WHERE false;

SELECT if(id > 0, concat(CAST(NULL AS STRING), regexp_extract('0', '', 3)), 'q') FROM nfe WHERE false;

SELECT if(id > 0, parse_url(CAST(NULL AS STRING), regexp_extract('0', '', 3)), 'q') FROM nfe WHERE false;

SELECT if(id > 0, array_join(a, regexp_extract('0', '', 3)), 'q') FROM nfe WHERE false;

SELECT id, concat(CAST(NULL AS STRING), regexp_extract(s, '', 3)), concat(s, CAST(NULL AS STRING), 'x') FROM nfe ORDER BY id;

SELECT id, get_json_object(CAST(NULL AS STRING), '$.a'), get_json_object('{"a": 1}', '$.a'), array_join(a, ',', '?'), array_join(a, ',') FROM nfe ORDER BY id;

SELECT id, parse_url(s, 'HOST'), parse_url(s, 'QUERY', 'x'), parse_url(CAST(NULL AS STRING), 'QUERY', s), parse_url(s, CAST(NULL AS STRING)) FROM nfe ORDER BY id;
