-- size(map(...)) over a struct field: Spark's ConstantFolding makes Size(CreateMap(k, v, ...)) the pair count when its
-- operands have no side effect (columns, literals), the map never built. A struct field st.b is no column, except where
-- NestedColumnAliasing / GeneratorNestedColumnAliasing makes it one first: a Project directly over a Join, or over a
-- Generate (LATERAL VIEW) whose output it reads, with a struct not read whole nor in all its fields. Elsewhere the map
-- is built and a NULL key raises NULL_MAP_KEY. Live 3.5.10, parquet tables; tables conf-fuzz seed 9170.

-- @setup
CREATE TABLE nca_t (id INT, b BOOLEAN, g STRING, ai ARRAY<INT>, m MAP<STRING, INT>, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO nca_t VALUES (1, true, 'x', array(1, 2), map('a', 1), named_struct('a', 1, 'b', 'p')), (2, false, NULL, array(3), map('b', 2), named_struct('a', NULL, 'b', NULL)), (3, NULL, 'y', NULL, NULL, NULL), (4, true, 'x', array(), map('a', 4), named_struct('a', 4, 'b', 'q'));

-- @setup
CREATE TABLE nca_u (id INT, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO nca_u VALUES (1, named_struct('a', 1, 'b', 'p')), (2, NULL), (3, named_struct('a', 3, 'b', NULL));

SELECT id, x + CASE WHEN b THEN 1 ELSE size(map(st.b, 0)) END FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, CASE WHEN b THEN 1 ELSE size(map(st.b, 0)) END FROM nca_t ORDER BY 1, 2;

SELECT id, size(map(st.b, 0)) FROM nca_t ORDER BY 1, 2;

SELECT id, map(st.b, 0) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, x + size(map(st.b, x)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, size(map(g, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, x, size(map(st.a, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(array(st.b)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0, 'k', 1)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x FROM nca_t LATERAL VIEW explode(ai) e x WHERE size(map(st.b, 0)) > 0 ORDER BY 1, 2;

SELECT * FROM (SELECT id, x, size(map(st.b, 0)) c FROM nca_t LATERAL VIEW explode(ai) e x) ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW OUTER explode(ai) e x ORDER BY 1, 2, 3;

SELECT x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, x, map(st.b, 0) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(m['a'], 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, size(map(st.b, 0)) FROM nca_t WHERE id > 0 ORDER BY 1, 2;

SELECT nca_t.id, size(map(nca_t.st.b, 0)) FROM nca_t JOIN nca_u u ON nca_t.id = u.id ORDER BY 1, 2;

SELECT nca_t.id, u.id, size(map(nca_t.st.b, 0)) FROM nca_t JOIN nca_u u ON nca_t.id = u.id ORDER BY 1, 2, 3;

SELECT id, x + 0, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x IS NULL, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2;

SELECT id, x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x WHERE id > 0 ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0)) FROM (SELECT * FROM nca_t WHERE id > 0) LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(ai) e x WHERE x > 0 ORDER BY 1, 2;

SELECT id, x, size(map(st.b, id)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, st.a)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0)), st.a FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3, 4;

SELECT id, x, size(map(st.b, 0)), st FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3, 4;

SELECT id, x, size(map(st.b, CAST('a' AS INT))) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(upper(st.b), 0)) FROM nca_t LATERAL VIEW explode(ai) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW explode(array(1, 2)) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0)) FROM nca_t LATERAL VIEW inline(array(struct(1))) e x ORDER BY 1, 2, 3;

SELECT id, x, size(map(st.b, 0)) FROM nca_t, LATERAL (SELECT explode(ai) AS x) ORDER BY 1, 2, 3;

SELECT id, size(map(g, CAST('a' AS INT))) FROM nca_t ORDER BY 1, 2;

SELECT id, size(map(g, CAST('1' AS INT) + 1)) FROM nca_t ORDER BY 1, 2;

SELECT g, size(map(g, 0)) FROM nca_t GROUP BY g ORDER BY 1, 2;

