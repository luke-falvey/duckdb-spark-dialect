-- size(map(...)) and v3.5.10's ConstantFolding: Size(CreateMap) is the pair count when every operand passes
-- hasNoSideEffect (an Attribute, a Literal, a Cast of one when spark.sql.ansi.enabled is false) where ConstantFolding
-- sees it, after NestedColumnAliasing and CollapseProject; otherwise the map is built and a NULL key raises
-- NULL_MAP_KEY. A column read once through a collapsed Project is its producer (an aggregate, upper(s), a CHAR(n)
-- column's read-side padding over a scan); an Aggregate keeps its input's attributes; a struct field is an attribute
-- only where NestedColumnAliasing applies. Live 3.5.10, parquet tables; tables conf-fuzz seeds 9170 / 9171.

-- @setup
CREATE TABLE smo_t (id INT, g STRING, s STRING, ch CHAR(5), vc VARCHAR(5), i INT, b BOOLEAN, ai ARRAY<INT>, m MAP<STRING, INT>, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO smo_t VALUES (1, 'x', 'p', 'c1', 'v1', 1, true, array(1, 2), map('a', 1), named_struct('a', 1, 'b', 'p')), (2, 'x', NULL, NULL, NULL, NULL, NULL, array(3), NULL, named_struct('a', NULL, 'b', NULL)), (3, NULL, 'q', 'c3', 'v3', 3, false, NULL, map('b', 2), NULL), (4, 'y', NULL, 'c4', NULL, 4, true, array(), map('a', 4), named_struct('a', 4, 'b', 'q'));

-- @setup
CREATE TABLE smo_u (id INT, s STRING, b BOOLEAN, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO smo_u VALUES (1, 'p', true, named_struct('a', 1, 'b', 'p')), (2, NULL, NULL, NULL), (3, 'r', false, named_struct('a', 3, 'b', NULL));

SELECT g, x, count(*), size(map(max(st.b), 0)) FROM smo_t t LATERAL VIEW explode(ai) e x GROUP BY g, x ORDER BY 1, 2, 3, 4;

SELECT g, sum(size(map(s, 3L))) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT g, sum(size(map(ch, 3L))) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT id, size(map(ch, 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT id, size(map(s, 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT g, collect_list(map(ch, 3L)) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT g, max(size(map(s, 3L))) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT sum(size(map(s, 3L))) FROM smo_t t ORDER BY 1;

SELECT g, sum(size(map(st.b, 3L))) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT g, sum(size(map(upper(s), 3L))) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT a.id, size(map(b.s, 3L)) FROM smo_t a FULL OUTER JOIN smo_u b ON a.id = b.id ORDER BY 1, 2;

SELECT a.id, size(map(try_cast(b.b AS STRING), 3L)) FROM smo_t a FULL OUTER JOIN smo_u b ON a.id = b.id ORDER BY 1, 2;

SELECT a.id, size(map(try_cast(b.b AS STRING), 3L)) FROM smo_t a JOIN smo_u b ON a.id = b.id ORDER BY 1, 2;

SELECT id, size(map(try_cast(b AS STRING), 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT id, size(map(CAST(b AS STRING), 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT id, size(map(CAST(i AS STRING), 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT sum(size(map(st.b, 3L))) FROM smo_t t ORDER BY 1;

SELECT g, sum(size(map(st.b, 3L))), max(st.a) FROM smo_t t GROUP BY g ORDER BY 1, 2, 3;

SELECT g, sum(size(map(st.b, 3L))) FROM smo_t t GROUP BY g HAVING count(*) > 0 ORDER BY 1, 2;

SELECT st.b, count(*) FROM smo_t t GROUP BY st.b ORDER BY 1, 2;

SELECT size(map(ch, 3L)) FROM smo_t t WHERE id > 0 ORDER BY 1;

SELECT id, size(map(vc, 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT g, size(map(max(st.b), 0)) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT g, size(map(max(s), 0)) FROM smo_t t GROUP BY g ORDER BY 1, 2;

SELECT size(map(max(s), 0)) FROM smo_t t ORDER BY 1;

SELECT id, size(map(max(s), 0)) FROM smo_t t GROUP BY id ORDER BY 1, 2;

SELECT id, size(map(max(st.b), 0)) FROM smo_t t GROUP BY id ORDER BY 1, 2;

SELECT id, size(map(s, 0)) FROM (SELECT id, max(s) s FROM smo_t t GROUP BY id) ORDER BY 1, 2;

SELECT ch, size(map(ch, 3L)) FROM smo_t t ORDER BY 1, 2;

SELECT size(map(t.st.b, 0)) FROM smo_t t LEFT JOIN smo_u u ON t.id = u.id ORDER BY 1;

SELECT max(size(map(t.st.b, 0))) FROM smo_t t JOIN smo_u u ON t.id = u.id ORDER BY 1;

SELECT size(map(k2, 0)) FROM (SELECT upper(s) k2 FROM smo_t t) ORDER BY 1;

SELECT size(map(k2, 0)) FROM (SELECT CAST(i AS STRING) k2 FROM smo_t t) ORDER BY 1;

SELECT size(map(k2, 0)), k2 FROM (SELECT upper(s) k2 FROM smo_t t) ORDER BY 1, 2;

SELECT size(map(k2, 0)) FROM (SELECT st.b k2 FROM smo_t t) ORDER BY 1;

SELECT id, size(map(ch, 3L)) FROM smo_t t JOIN smo_u u USING (id) ORDER BY 1, 2;

SELECT id, size(map(st.b, 0)), rank() OVER (ORDER BY id) FROM smo_t t ORDER BY 1, 2, 3;

WITH c AS (SELECT id, upper(s) k2 FROM smo_t t) SELECT id, size(map(k2, 0)) FROM c ORDER BY 1, 2;

SELECT id, size(map(s, 0)) FROM (SELECT id, max(s) s FROM smo_t t GROUP BY id HAVING count(*) > 0) ORDER BY 1, 2;

SELECT id, size(map(m2, 0)), m2 FROM (SELECT id, max(s) m2 FROM smo_t t GROUP BY id) ORDER BY 1, 2, 3;
