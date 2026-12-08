-- arr.f of an array of structs (GetArrayStructFields): the array of the field of each element, NULL for a NULL
-- element; a column of a table or view.

-- @setup
CREATE TEMPORARY VIEW asf AS SELECT * FROM VALUES
  (1, array(named_struct('f', 1, 'g', 'a', 'h', named_struct('y', 10)), named_struct('f', 2, 'g', 'b', 'h', named_struct('y', 20))), named_struct('arr', array(named_struct('f', 5)))),
  (2, array(named_struct('f', 3, 'g', NULL, 'h', NULL), NULL), named_struct('arr', CAST(NULL AS ARRAY<STRUCT<f: INT>>))),
  (3, CAST(NULL AS ARRAY<STRUCT<f: INT, g: STRING, h: STRUCT<y: INT>>>), NULL) AS t(id, arr, s);

-- @setup
CREATE TABLE asf_t USING parquet AS SELECT * FROM asf;

SELECT id, arr.f, arr.g FROM asf ORDER BY id;

SELECT id, asf.arr.f, arr.h.y, s.arr.f FROM asf ORDER BY id;

SELECT id, CAST(arr.f AS STRING), size(arr.g), arr.F FROM asf ORDER BY id;

SELECT x.id, x.arr.f FROM asf AS x WHERE array_contains(x.arr.f, 2);

SELECT id, arr.f FROM asf_t ORDER BY id;

SELECT a.id, b.arr.g FROM asf a JOIN asf_t b ON a.id = b.id ORDER BY a.id;

SELECT arr.f, count(*) FROM asf GROUP BY arr.f ORDER BY 2, 1;

SELECT id FROM asf WHERE id IN (SELECT id FROM asf_t WHERE size(arr.f) = 2);

-- @setup
DROP TABLE asf_t;
