-- count(<not nullable>) is count(1) (NullPropagation), its argument never evaluated; a VALUES (LocalRelation) column
-- is not nullable where no row is NULL, so count(array_insert(ai, 0, 1)) over it counts rows instead of raising
-- INVALID_INDEX_OF_ZERO (conf-fuzz, Phase 8; live 3.5.10). Over a VALUES column with a NULL, or a table's column, the
-- argument is nullable and evaluated.

-- @setup
CREATE TABLE cvn_t (ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO cvn_t VALUES (array(1));

SELECT count(array_insert(ai, 0, 1)) FROM VALUES (array(1)) AS t(ai);

SELECT count(array_insert(ai, 0, 1)) FROM VALUES (array(1)), (array(2, 3)) AS t(ai);

SELECT count(array_insert(ai, 0, 1)) FROM VALUES (array(1)), (CAST(NULL AS ARRAY<INT>)) AS t(ai);

SELECT count(array_insert(ai, 0, 1)) FROM cvn_t;

SELECT count(array_insert(ai, 0, 1)) FROM (SELECT ai FROM VALUES (array(1)) AS t(ai)) s;

WITH c AS (SELECT ai FROM VALUES (array(1)), (array(5)) AS t(ai)) SELECT count(array_insert(ai, 0, 1)) FROM c;

WITH c AS (SELECT ai, x FROM VALUES (array(1), 1), (array(5), 2) AS t(ai, x)) SELECT x, count(array_insert(ai, 0, 1)) FROM c GROUP BY x ORDER BY x;

SELECT count(array_insert(b.ai, 0, 1)) FROM VALUES (1) AS a(x) LEFT JOIN VALUES (array(1), 1) AS b(ai, y) ON a.x = b.y;

SELECT count(array_insert(b.ai, 0, 1)) FROM VALUES (1), (2) AS a(x) LEFT JOIN VALUES (array(1), 1) AS b(ai, y) ON a.x = b.y;

SELECT count(array_insert(ai, 0, 1)) FROM VALUES (array(1), 1), (array(2), 2) AS t(ai, k) WHERE k > 0;

SELECT count(element_at(ai, 0)) FROM VALUES (array(1)) AS t(ai);

SELECT count(ai[5]) FROM VALUES (array(1)) AS t(ai);

SELECT count(array_insert(ai, 0, x)) FROM VALUES (array(1), 1) AS t(ai, x);

SELECT count(array_insert(ai, 0, x)) FROM VALUES (array(1), CAST(NULL AS INT)) AS t(ai, x);

SELECT count(DISTINCT array_insert(ai, 0, 1)) FROM VALUES (array(1)) AS t(ai);

SELECT count(array_insert(ai, 1, 1)) FROM VALUES (array(1)) AS t(ai);
