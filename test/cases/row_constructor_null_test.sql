-- The row constructor (a, b) is CreateNamedStruct, never NULL: a NULL test of it folds (NullPropagation) and its
-- fields are never evaluated there, also where it is a WHERE / HAVING operand (which keeps DuckDB's row(...)):
-- isnotnull((g, i, element_at(array(NULL, 1), 0))) is true (fuzz seed 9172). Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE rcn_t (id INT, g STRING, i INT) USING parquet;

-- @setup
INSERT INTO rcn_t VALUES (1, 'a', 1), (2, NULL, NULL), (3, 'b', 3);

SELECT id FROM rcn_t WHERE isnotnull((g, i, element_at(array(NULL, 1), 0))) ORDER BY id;

SELECT id FROM rcn_t WHERE (g, element_at(array(NULL, 1), 0)) IS NOT NULL ORDER BY id;

SELECT id FROM rcn_t WHERE NOT isnull((g, i, element_at(array(NULL, 1), 0))) ORDER BY id;

SELECT id FROM rcn_t WHERE isnotnull((g, i, element_at(array(NULL, 1), 0))) AND id > 1 ORDER BY id;

SELECT count(*) FROM rcn_t WHERE isnotnull((g, 1 div 0));

SELECT count(*) FROM rcn_t WHERE isnotnull((1 div 0, g)) OR id > 100;

SELECT count(*) FROM rcn_t WHERE coalesce(isnotnull((g, 1 div 0)), false);

SELECT count(*) FROM rcn_t HAVING isnotnull((max(g), 1 div 0));

SELECT count(*) FROM rcn_t WHERE isnull((g, i));

SELECT count(*) FROM rcn_t WHERE (g, i) IS NULL;

SELECT id, isnotnull((g, i, element_at(array(NULL, 1), 0))) FROM rcn_t ORDER BY id;

SELECT id FROM rcn_t WHERE isnotnull(struct(g, 1 div 0)) ORDER BY id;
