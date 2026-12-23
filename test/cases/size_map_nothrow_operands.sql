-- ConstantFolding counts size(map(...)) without building the map where its operands have no side effect: CreateArray,
-- CreateNamedStruct and CreateMap (NoThrow) of columns and literals too, not of a computed value; also as a CASE branch
-- SimplifyConditionals keeps. A NULL key raises only where the map is built. Live 3.5.10, parquet tables; tables seeds
-- 109180, 109184, 409183.

-- @setup
CREATE TABLE smn (id INT, i INT, k INT, s STRING, g STRING, vc VARCHAR(5), m MAP<STRING, INT>, ai ARRAY<INT>, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO smn VALUES (1, 1, 1, 'p', 'x', '1', map('a', 1), array(1, 2), named_struct('a', 1, 'b', 'p')), (2, 2, NULL, NULL, 'x', NULL, NULL, array(3), named_struct('a', NULL, 'b', NULL)), (3, NULL, 3, NULL, 'y', '7', map('b', 2), NULL, NULL);

SELECT g, percentile(size(CASE WHEN arrays_overlap(CAST(NULL AS ARRAY<INT>), array(1, 2, 3)) THEN m WHEN true THEN map(s, i) ELSE m END), 0) FROM smn GROUP BY g ORDER BY g;

SELECT a.id FROM smn a JOIN smn b WHERE size(map(b.s, (a.ai, b.i))) <=> 2 ORDER BY 1;

SELECT size(map(a.st.b, (array(1, 2, 3)[0], 0, a.i))) FROM smn a JOIN smn b;

SELECT size(map(NULL, vc)) FROM smn;

SELECT size(map(s, array(i, k))), size(map(s, struct(i, k))), size(map(s, map(1, i))), size(map(s, array(array(i), array()))) FROM smn;

SELECT size(map(s, map(k, i))) FROM smn;

SELECT size(map(s, array(1, 2, 3)[0])), size(map(s, named_struct('a', i, 'b', array(k)))) FROM smn;

SELECT size(map(s, array(upper(g)))) FROM smn;

SELECT size(map(s, named_struct('a', i, 'b', upper(g)))) FROM smn;

SELECT size(map(s, (if(id > 1, i, k), 1))) FROM smn;
