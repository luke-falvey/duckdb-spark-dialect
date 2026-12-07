-- INSERT with a column list: the top-level struct is renamed by position, structs inside arrays and maps are
-- matched by name (TableOutputResolver byName)
CREATE TABLE ibn (a ARRAY<STRUCT<x: INT, y: STRING>>, m MAP<STRING, STRUCT<x: INT, y: STRING>>, s STRUCT<x: INT, y: STRING>) USING parquet;

INSERT INTO ibn (a, m, s) SELECT array(named_struct('Y', 'b', 'x', 1)), map('k', named_struct('y', 'c', 'x', 2)), named_struct('p', 3, 'q', 'd');

INSERT INTO ibn (a, m, s) SELECT array(named_struct('x', 4, 'y', 'e', 'z', 1)), map('k', named_struct('x', 4, 'y', 'e')), named_struct('x', 4, 'y', 'e');

INSERT INTO ibn (a, m, s) SELECT array(named_struct('x', 5)), map('k', named_struct('x', 5, 'y', 'f')), named_struct('x', 5, 'y', 'f');

INSERT INTO ibn (a, m, s) SELECT array(named_struct('x', 6, 'y', 'g')), map('k', named_struct('q', 6, 'y', 'g')), named_struct('x', 6, 'y', 'g');

INSERT INTO ibn (s, m, a) SELECT named_struct('y', 7, 'x', 'h'), map('k', named_struct('y', 'h', 'x', 7)), array(named_struct('y', 'h', 'x', 7));

INSERT INTO ibn SELECT array(named_struct('y', 8, 'x', 'i')), map('k', named_struct('y', 8, 'x', 'i')), named_struct('y', 8, 'x', 'i');

SELECT a, m, s FROM ibn ORDER BY s.x;

CREATE TABLE ibn2 (s STRUCT<a: INT, b: STRING>, l ARRAY<STRUCT<a: INT, b: INT>>) USING parquet;

INSERT INTO ibn2 (s, l) VALUES (named_struct('x', 1, 'y', 'v'), array(named_struct('b', 2, 'a', 1)));

INSERT INTO ibn2 (s, l) SELECT named_struct('x', 2, 'y', 'u'), array(named_struct('b', 3, 'a', 2))
UNION ALL SELECT named_struct('x', 3, 'y', 'w'), array(named_struct('a', 3, 'b', 4));

INSERT INTO ibn2 (s, l) SELECT * FROM (SELECT named_struct('x', 4, 'y', 's') AS s, array(named_struct('b', 5, 'a', 4)) AS l);

INSERT OVERWRITE ibn2 (s, l) SELECT named_struct('x', 5, 'y', 'o'), array(named_struct('b', 6, 'a', 5));

INSERT INTO ibn2 SELECT named_struct('x', 6, 'y', 'p'), transform(array(6), x -> (x + 1, x));

INSERT INTO ibn2 (s, l) SELECT (7, 'q'), transform(array(7), x -> (x + 1, x));

SELECT s, l FROM ibn2 ORDER BY s.a;

SELECT to_json((id, id + 1)) = '{"id":0,"col2":1}' AS named_json FROM range(1);
