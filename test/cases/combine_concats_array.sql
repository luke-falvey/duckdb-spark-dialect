-- @matrix spark.sql.ansi.enabled=false,true
-- CombineConcats flattens an array Concat under a cast to STRING into the string Concat around it: s || CAST(a || b AS
-- STRING) is s || CAST(a AS STRING) || CAST(b AS STRING) (conf-fuzz seed 209180). Not over VALUES data, which Spark
-- evaluates before the rule runs, and not where ConstantFolding made the array Concat a literal first.

-- @setup
CREATE TABLE cca (id INT, g STRING, s STRING, b BOOLEAN, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO cca VALUES (1, 'x', 'p', true, array(1, 2)), (2, 'x', 'q', false, array(3)), (3, 'y', NULL, true, array(4, NULL)), (4, 'y', 'r', NULL, NULL), (5, NULL, 't', false, array());

-- @setup
CREATE TEMPORARY VIEW ccv AS SELECT * FROM VALUES (1, 'p', array(5, 9)), (2, 'q', array(5)) AS v(id, s, ai);

SELECT id, s || CAST(ai || array(1) AS STRING), s || CAST(concat(ai, array(id), array(7, 8)) AS STRING) || '!' FROM cca;

SELECT id, CAST(ai || array(1) AS STRING), concat(CAST(ai || array(1) AS STRING)), concat_ws(',', s, CAST(ai || array(1) AS STRING)) FROM cca;

SELECT id, s || string(concat(ai, array(1))), s || TRY_CAST(ai || array(1) AS STRING), s || CAST(ai || array(1) AS VARCHAR(100)), s || CAST(CAST(ai || array(1) AS STRING) AS STRING) FROM cca;

SELECT id, s || CAST(concat(ai) AS STRING), s || CAST(CAST(ai || array(1) AS ARRAY<BIGINT>) AS STRING), s || upper(CAST(ai || array(1) AS STRING)) FROM cca;

SELECT id, s || CAST(array(1) || array(2) AS STRING), CAST(array(1) || array(2) || array(id) AS STRING) || 'x', CAST(array(1) || (array(2) || array(id)) AS STRING) || 'x' FROM cca;

SELECT id, CAST(concat(array(1), array(2), array(id)) AS STRING) || 'x', CAST(concat(array(1), array(2), array(id), array(3), array(4)) AS STRING) || 'x', CAST(array(id) || (array(3) || array(4)) AS STRING) || 'x' FROM cca;

SELECT 'x' || CAST(array(1) || array(2) AS STRING);

SELECT id, CAST(concat(ai, array('s')) AS STRING) || 'x', CAST(concat(ai || array(1), array('s')) AS STRING) || 'x' FROM cca;

SELECT id, 'x' || CAST(array_append(ai, 1) AS STRING), 'x' || CAST(array_union(ai, array(1)) AS STRING), 'x' || CAST(array_insert(ai, 1, 2) AS STRING), 'x' || CAST(flatten(array(ai, array(1))) AS STRING) FROM cca;

SELECT id, s || CAST(array(ai || array(1)) AS STRING), s || CAST(array(ai) || array(ai || array(1)) AS STRING) FROM cca;

SELECT id, s || if(b, CAST(ai || array(1) AS STRING), 'z'), s || if(true, CAST(ai || array(1) AS STRING), 'z'), s || CAST(ai || if(b, array(1), array(2) || array(id)) AS STRING) FROM cca;

SELECT id, s || CAST(ai || CAST(NULL AS ARRAY<INT>) AS STRING), 'a' || CAST(ai || array(1) AS STRING) || NULL FROM cca;

SELECT id FROM cca WHERE s || CAST(ai || array(1) AS STRING) LIKE '%][%';

SELECT id, transform(ai, e -> 'x' || CAST(array(e) || array(1) AS STRING)), aggregate(ai, '', (acc, e) -> acc || CAST(array(e) || array(1) AS STRING)) FROM cca;

SELECT g, b, sort_array(collect_list(s || CAST(concat(ai, array(9)) AS STRING))) FROM cca GROUP BY CUBE(g, b);

SELECT g, b, sort_array(collect_list(s || CAST(concat(ai, array(9)) AS STRING))) FROM cca GROUP BY ROLLUP(g, b);

SELECT g, b, sort_array(collect_list(s || CAST(concat(ai, array(9)) AS STRING))) FROM cca GROUP BY GROUPING SETS ((g, b), (b), ());

SELECT s || CAST(ai || array(1) AS STRING), count(*) FROM cca GROUP BY s || CAST(ai || array(1) AS STRING);

SELECT s || CAST(ai || array(1) AS STRING), count(*) FROM cca GROUP BY s, ai;

SELECT CAST(ai || array(1) AS STRING) c, 'x' || CAST(ai || array(1) AS STRING), count(*) FROM cca GROUP BY 1;

SELECT 'x' || CAST(collect_set(1) || array(2) AS STRING), max(s || CAST(ai || array(1) AS STRING)) FROM cca GROUP BY g;

SELECT 'x' || CAST(collect_set(1) OVER (PARTITION BY g) || array(2) AS STRING), max(s || CAST(ai || array(1) AS STRING)) OVER () FROM cca;

SELECT c1.id, c2.id FROM cca c1 JOIN cca c2 ON c1.id = c2.id AND c1.s || CAST(c1.ai || c2.ai AS STRING) LIKE '%][%';

SELECT id, s || (SELECT CAST(array(1) || array(id) AS STRING)), (SELECT max('p' || CAST(b.ai || array(1) AS STRING)) FROM cca b WHERE b.id = a.id) FROM cca a;

-- a lateral column alias is computed in a projection of its own
SELECT id, CAST(ai || array(1) AS STRING) AS x2, 'q' || x2 FROM cca;

SELECT id, ai || array(1) AS x2, 'q' || CAST(x2 AS STRING) FROM cca;

SELECT id, CAST(ai || array(1) AS STRING) AS x2, 'q' || CAST(ai || array(1) AS STRING) FROM cca;

-- through CollapseProject: a column read once from a projection below
SELECT id, s || x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca);

SELECT id, s || CAST(x AS STRING) FROM (SELECT id, s, ai || array(1) x FROM cca);

SELECT id, s || CAST(ai || z AS STRING) FROM (SELECT id, s, ai, array(1) || array(id) z FROM cca);

SELECT id, s || CAST(ai || z AS STRING) FROM (SELECT id, s, ai, array(1) || array(2) z FROM cca);

SELECT id, s || CAST(z || array(1) AS STRING) FROM (SELECT id, s, array(5) z FROM cca);

SELECT id, s || x || y FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x, CAST(ai || array(3) AS STRING) y FROM cca);

SELECT id, concat(x) FROM (SELECT id, CAST(ai || array(1) AS STRING) x FROM cca);

SELECT id, s || x FROM (SELECT id, s, x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca)) WHERE x LIKE '%1]';

WITH c AS (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) SELECT id, s || x FROM c;

WITH c AS (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) SELECT * FROM (SELECT id, s || x FROM c) UNION ALL (SELECT id, x FROM c);

SELECT id, s || x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca LIMIT 100);

SELECT 'x' || CAST(c AS STRING) FROM (SELECT ai || array(1) c, count(*) n FROM cca GROUP BY ai);

SELECT s || x, count(*) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) GROUP BY s || x;

SELECT id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) WHERE s || x LIKE '%][%';

SELECT id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) WHERE s || x LIKE '%][%' AND x LIKE '%][%';

SELECT s FROM (SELECT s, CAST(ai || array(1) AS STRING) x, count(*) n FROM cca GROUP BY s, ai) WHERE s || x LIKE '%][%';

SELECT s FROM (SELECT s, CAST(ai || collect_set(1) AS STRING) x, count(*) n FROM cca GROUP BY s, ai) WHERE s || x LIKE '%][%';

-- not merged: read twice, or below a DISTINCT, a Sort, an Aggregate or a Join
SELECT id, s || x || x, s || x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca);

SELECT id, s || x, x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca);

SELECT id, s || x FROM (SELECT DISTINCT id, s, CAST(ai || array(1) AS STRING) x FROM cca);

SELECT id, s || x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca ORDER BY id);

SELECT max(s || x) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca);

SELECT s || x, count(*) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) GROUP BY s, x;

SELECT s || x, count(x) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) GROUP BY s || x;

SELECT s || x, x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) GROUP BY s || x, x;

SELECT s || x, x || 'b' FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) GROUP BY s || x, x || 'b';

SELECT g, count(x) FROM (SELECT s || x g, x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca)) GROUP BY g;

WITH c AS (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM cca) SELECT a.id, a.s || a.x FROM c a JOIN c b ON a.id = b.id;

SELECT id, s || r FROM (SELECT id, s, CAST(ai || array(rand()) AS STRING) r FROM cca) WHERE r LIKE '%][%';

SELECT id, s || CAST(ai || array(rand()) AS STRING) LIKE '%][%' FROM cca;

-- VALUES data
SELECT id, s || CAST(ai || array(1) AS STRING) FROM ccv;

SELECT id, s || x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccv);

SELECT max(s || CAST(ai || array(1) AS STRING)) FROM ccv;

SELECT s || CAST(ai || array(1) AS STRING), count(*) FROM ccv GROUP BY 1;

SELECT id, transform(ai, e -> 'p' || CAST(array(e) || array(1) AS STRING)) FROM ccv;

SELECT id FROM ccv WHERE s || CAST(ai || array(1) AS STRING) LIKE '%][%';

SELECT a.id FROM ccv a JOIN ccv b ON a.s || CAST(a.ai || b.ai AS STRING) LIKE '%][%' AND a.id = b.id;

SELECT max(s || CAST(ai || array(1) AS STRING)) OVER () FROM ccv;

-- @ordered
SELECT id FROM ccv ORDER BY 'p' || CAST(ai || array(1) AS STRING);

-- @ordered
SELECT id, 'p' || CAST(ai || array(1) AS STRING) c FROM ccv ORDER BY c;

-- @ordered
SELECT id FROM (SELECT id, CAST(ai || array(1) AS STRING) x FROM ccv) ORDER BY 'p' || x;

-- @setup
DROP VIEW ccv;

-- @setup
DROP TABLE cca;
