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
