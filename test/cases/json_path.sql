-- get_json_object, json_tuple, json_array_length and json_object_keys as Spark evaluates them: its path grammar, wildcards,
-- the documents Jackson accepts, and the text it writes

SELECT p, get_json_object(j, '$.a[*]') AS v FROM VALUES (1, '{"a":[1,2]}'), (2, '{"a":[1]}'), (3, '{"a":["x"]}'), (4, '{"a":[]}'), (5, '{"a":{"b":1}}'), (6, '{"a":[[1],[2]]}'), (7, '{"a":["x","y"]}') AS t(p, j) ORDER BY p

SELECT p, get_json_object(j, '$.a[*].b') AS v FROM VALUES (1, '{"a":[{"b":1},{"b":2}]}'), (2, '{"a":[{"b":1}]}'), (3, '{"a":[{"b":"x"},{"c":1}]}'), (4, '{"a":[]}'), (5, '{"a":[{"b":null},{"b":"y"}]}') AS t(p, j) ORDER BY p

SELECT get_json_object('{"a":{"b":1,"c":2}}', '$.*') AS v, get_json_object('{"a":{"b":1}}', '$..b') AS w, get_json_object('{"a":[1,2,3]}', '$.a[-1]') AS x, get_json_object('{"a":[1,2,3]}', '$.a[#-1]') AS y

SELECT get_json_object('{"a b":1}', '$.a b') AS a, get_json_object('{"a b":1}', '$[''a b'']') AS b, get_json_object('{"a-b":1}', '$.a-b') AS c, get_json_object('{"é":1}', '$.é') AS d, get_json_object('{"a":[1,2]}', '$.a[01]') AS e, get_json_object('{"\\"c\\"":1}', '$."c"') AS f, get_json_object('{"c":1}', '$."c"') AS g

SELECT p, get_json_object(j, '$.a') AS v FROM VALUES (1, '{"a":1} x'), (2, '{"a":1,'), (3, '{"a":1,}'), (4, '{"a":1} {"a":2}'), (5, '{"b":2,"a":'), (6, '{"a":1,"a":2}'), (7, '{"a":null,"a":2}'), (8, '{"a":[1,2'), (9, '{"b":[1,2,"a":3'), (10, '{"a":"x" y'), (11, '[{"a":1},{"a":2}]'), (12, '[{"a":1}]'), (13, '{"a":NaN}'), (14, "{'a':1}"), (15, '{a:1}'), (16, '{"a":01}') AS t(p, j) ORDER BY p

SELECT p, get_json_object(j, '$.a.b') AS v FROM VALUES (1, '{"a":[{"b":1},{"b":2}]}'), (2, '{"a":[{"b":1}]}'), (3, '{"a":[[{"b":1}]]}') AS t(p, j) ORDER BY p

SELECT get_json_object('[1,2]', '$[0]') AS a, get_json_object('[[1,2],[3]]', '$[*][0]') AS b, get_json_object('[[1,2],[3]]', '$[*][*]') AS c, get_json_object('[[1,2],[3]]', '$[0][*]') AS d

SELECT get_json_object('{"a":1}', '$.a ') AS a, get_json_object('{"a ":1}', '$.a ') AS b, get_json_object('{"a":1}', '$. a') AS c, get_json_object('{"a":[5]}', '$.a [0]') AS d, get_json_object('{"a":[5]}', '$.a[ 0]') AS e, get_json_object('{"a":[5]}', '$.a[0 ]') AS f, get_json_object('{"a":1}', ' $.a') AS g, get_json_object('{"a":1}', '$ ') AS h, get_json_object('{"*":1}', '$[''*'']') AS i, get_json_object('{"*x":1}', '$.*x') AS j, get_json_object('{"a":1}', '$ [''a'']') AS k, get_json_object('{"a":1}', '') AS l, get_json_object('{"a?":1}', '$[''a?'']') AS m

SELECT get_json_object('[1]', '$[99999999999999999999]') AS a

SELECT get_json_object(concat(repeat('[', 1000), repeat(']', 1000)), '$[0][0][1]') AS a, get_json_object(concat(repeat('[', 1001), repeat(']', 1001)), '$[0][0][1]') AS b, length(get_json_object(concat(repeat('[', 1000), repeat(']', 1000)), '$')) AS c, length(get_json_object(concat(repeat('[', 1001), repeat(']', 1001)), '$')) AS d

SELECT length(get_json_object(repeat('1', 1000), '$')) AS a, length(get_json_object(repeat('1', 1001), '$')) AS b, length(get_json_object(concat('[0.', repeat('1', 999), ']'), '$')) AS c, length(get_json_object(concat('[0.', repeat('1', 1000), ']'), '$')) AS d, length(get_json_object(concat('{"b":', repeat('1', 1001), ',"a":1}'), '$.a')) AS e

SELECT p, get_json_object(j, '$') AS v FROM VALUES (1, '-0'), (2, '-0.0'), (3, '[1.50,1e10,1e400,-1e400,1e-400,12345678901234567890123]'), (4, '{"a" : [ 1 , 2 ] }'), (5, 'true'), (6, 'truex'), (7, 'true x'), (8, '1 x'), (9, '1x'), (10, '1,'), (11, '"a"x'), (12, 'null'), (13, ''), (14, ' '), (15, '[null]'), (16, "['a\"b']"), (17, "'it'"), (18, '01'), (19, '.5'), (20, '1.'), (21, '+1'), (22, '-'), (23, '1e'), (24, '1e+5'), (25, '[1 2]'), (26, '[1,]'), (27, '[,1]'), (28, '[]x'), (29, '[1}'), (30, 'nan'), (31, '["\\/"]'), (32, "[1,/*c*/2]") AS t(p, j) ORDER BY p

SELECT p, get_json_object(j, '$') AS v FROM VALUES (1, concat('["', chr(1), chr(31), chr(9), chr(8), chr(127), '"]')), (2, '["\\u0001\\u001f\\u0008\\u00e9\\u2028"]'), (3, '["\\ud83d\\ude00"]'), (4, '["\\ud83d"]'), (5, '"\\ud83d"'), (6, '["\\ude00"]'), (7, '["\\\\ \\" \\n"]'), (8, '["\\x"]'), (9, "['\\'']"), (10, '["\\''"]'), (11, '["\\u12"]'), (12, concat('[1', chr(11), ']')), (13, concat(chr(65279), '1')), (14, '{"\\u0061":1}'), (15, concat('{"x', chr(1), '":1}')) AS t(p, j) ORDER BY p

SELECT p, json_tuple(j, 'a') AS v FROM VALUES (1, '{"a":1,"a":2}'), (2, '{"a":1,"a":null}'), (3, '{"a":1} x'), (4, '{"a":1,}'), (5, '[{"a":1}]'), (6, '{"a":[1, 2.50]}'), (7, "{'a':'x'}"), (8, '{"a":"x\\ty"}'), (9, '{"a":1,"b":"\\ud83d"}'), (10, '{"a":"\\ud83d"}'), (11, '') AS t(p, j) ORDER BY p

SELECT p, json_array_length(j) AS n, json_object_keys(j) AS k FROM VALUES (1, '[1,2] x'), (2, '[1,]'), (3, '[1,[2,3],{}]'), (4, '{"a":1,"a":2}'), (5, '{"a":1,}'), (6, "{'a':{'b':1}} y"), (7, ''), (8, ' '), (9, '1'), (10, '[1'), (11, '{"a":1'), (12, '{}'), (13, '[]'), (14, '{"\\u0061\\ud83d":1}'), (15, 'null') AS t(p, j) ORDER BY p

SELECT get_json_object('{"a b":1}', "$['a b']") AS b, get_json_object('{"*":1}', "$['*']") AS i, get_json_object('{"a":1}', "$ ['a']") AS k, get_json_object('{"a?":1}', "$['a?']") AS m, get_json_object('{"a]":1}', "$['a]']") AS n, get_json_object('{"a":{"b":2}}', "$['a']['b']") AS o, get_json_object('{" a":1,"a":2}', "$[' a']") AS p, get_json_object('{"a.b":3}', "$['a.b']") AS q, get_json_object('{"a":1}', "$['a' ]") AS r, get_json_object('{"a":[1]}', '$.a.[0]') AS s, get_json_object('{"a":[1]}', '$a') AS t

SELECT p, get_json_object(j, '$') AS a, get_json_object(j, '$[0]') AS b, get_json_object(j, '$[*]') AS c, get_json_object(j, '$[*][*]') AS d FROM VALUES (1, '["😀"]'), (2, '["\\ud83d\\ude00", "é"]'), (3, '["\\ud83d"]'), (4, '[["😀","x"],["y"]]'), (5, '[[["\\ude00"]]]'), (6, '[["a",["b"]],{"c":"😀"},1.0]'), (7, '["\\ud83dx","\\ud83d\\ud83d"]'), (8, '[[],[]]'), (9, '[[1]]'), (10, '"😀"'), (11, '["/","</script>",""]'), (12, '[null,null]'), (13, '[null]')  AS t(p, j) ORDER BY p

SELECT p, get_json_object(j, '$[*].a') AS a, get_json_object(j, '$[*][*].a') AS b, get_json_object(j, '$[0][*].a') AS c, get_json_object(j, '$[*].a[*]') AS d, get_json_object(j, '$[*][0].a') AS e, get_json_object(j, '$[*].a[0]') AS f, get_json_object(j, '$[*][*][*]') AS g, get_json_object(j, '$[*][*][*][*]') AS h, get_json_object(j, '$.a[*][*].b[*]') AS i FROM VALUES (1, '[{"a":1},{"a":[2,3]},{"b":4}]'), (2, '[[{"a":1},{"a":2}],[{"a":"x"}]]'), (3, '[{"a":[1,2]},{"a":[3]}]'), (4, '[[[1,2],[3]],[[4]]]'), (5, '[[[[1,2],[3]],[[4]]]]'), (6, '{"a":[[{"b":[1,2]}],[{"b":["x"]},{"b":[]}]]}'), (7, '{"a":[],"a":[[{"b":[7]}]]}'), (8, '[{"a":"s"}]'), (9, '[[{"a":"s"}]]'), (10, '[{"a":null},{"a":["q"]}]'), (11, '{"a":{"b":5},"a":[[{"b":[7,8]}]]}') AS t(p, j) ORDER BY p

SELECT p, json_tuple(j, 'a', 'b', 'a', 'é', '') AS (a, b, c, d, e) FROM VALUES (1, '{"a":"😀","b":["😀"],"":0}'), (2, '{"b":{"a":9},"é":"\\u00e9"}'), (3, '{"\\u0061":[],"a":{}}'), (4, 'null'), (5, '{"a":1 "b":2}'), (6, '{"a":true,"b":-0}') AS t(p, j) ORDER BY p

SELECT p, get_json_object('{"a":[1,{"b":2}],"b":"c"}', p) AS v FROM VALUES ('$.a'), ('$.b'), ('$.a[1].b'), (CAST(NULL AS STRING)), ('x'), ('$'), ('$.'), ('$..a'), ('$[0]'), ('$.a[1'), ('$.a[1]]'), ('$.a[1]b') AS t(p) ORDER BY p
