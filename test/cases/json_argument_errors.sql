-- @matrix spark.sql.ansi.enabled=false,true

-- an error of the JSON argument itself is raised (ANSI) or NULL, never taken for a malformed document
SELECT get_json_object(CAST(CAST(s AS INT) AS STRING), '$') AS v FROM VALUES ('1'), ('x') AS t(s)

SELECT json_array_length(CAST(CAST(s AS INT) AS STRING)) AS v FROM VALUES ('1'), ('x') AS t(s)

SELECT json_object_keys(CAST(CAST(s AS INT) AS STRING)) AS v FROM VALUES ('1'), ('x') AS t(s)

SELECT json_tuple(CAST(CAST(s AS INT) AS STRING), 'a') AS v FROM VALUES ('1'), ('x') AS t(s)

-- malformed, empty and NULL documents between good ones
SELECT id, get_json_object(j, '$.a') AS a, get_json_object(j, '$.b') AS b, json_array_length(j) AS n, json_object_keys(j) AS k FROM VALUES (1, '{"a": 1, "b": "x\\ty"}'), (2, '{"a": '), (3, ''), (4, CAST(NULL AS STRING)), (5, '[1, 2, 3]'), (6, '{"a": -12, "b": "plain"}'), (7, '{"a": "", "b": 1.50}'), (8, '{"a": null, "b": true}'), (9, '{"a": "\\u00e9\\"q\\"", "b": [1, 2.0]}'), (10, '-5'), (11, '"text"') AS t(id, j) ORDER BY id

SELECT id, get_json_object(j, '$') AS v FROM VALUES (1, '"text"'), (2, '-5'), (3, '""'), (4, '-0'), (5, '12345678901234567890123'), (6, 'x') AS t(id, j) ORDER BY id

-- trunc with the unit from a column, and collect_set past its small-set size
SELECT id, trunc(DATE '2024-08-15', u) AS v FROM VALUES (1, 'MM'), (2, 'year'), (3, 'nope'), (4, CAST(NULL AS STRING)), (5, 'week'), (6, 'QUARTER'), (7, 'mon') AS t(id, u) ORDER BY id

SELECT g, size(collect_set(v)) AS n, sort_array(collect_set(v % 5)) AS few FROM (SELECT id % 3 AS g, id % 40 AS v FROM range(2000)) GROUP BY g ORDER BY g

SELECT g, size(collect_set(v)) AS n FROM (SELECT id % 3 AS g, concat('a value past the inline size ', id % 17) AS v FROM range(2000)) GROUP BY g ORDER BY g

-- json_tuple's columns take the aliases of the select item
SELECT id, json_tuple(j, 'a', 'b') AS (x, y) FROM VALUES (1, '{"a": 1, "b": "t"}'), (2, 'bad') AS t(id, j) ORDER BY id

SELECT x, y FROM (SELECT json_tuple(j, 'a', 'b') AS (x, y) FROM VALUES ('{"a": 1, "b": "t"}') AS t(j)) WHERE x = '1'

SELECT v FROM (SELECT json_tuple(j, 'a') v FROM VALUES ('{"a": 1}') AS t(j))

SELECT json_tuple(j, 'a', 'b') AS v FROM VALUES ('{"a": 1}') AS t(j)

SELECT json_tuple(j, 'a', 'b') AS (v) FROM VALUES ('{"a": 1}') AS t(j)

SELECT json_tuple(j, 'a', 'b') FROM VALUES ('{"a": 1}') AS t(j)

SELECT json_tuple((SELECT '{"a": 1, "b": 2}'), 'a', 'b') AS (x, y), get_json_object((SELECT '{"a": 1'), '$.a') AS bad, json_array_length((SELECT '[1, 2]')) AS n
