-- ElementAt / GetArrayItem with an index the analyzer evaluates (computeNullabilityFromArray: foldable, not nullable,
-- fails): length(regexp_extract('0', '', 3)) is not nullable in Spark (Length and RegExpExtract are their children's),
-- so the error is raised when the query is analyzed, also under a conditional, over a NULL array, in a CTE column that
-- nothing reads, and in the lenient dialect. Live 3.5.10.

-- @setup
CREATE TABLE aif (id INT, i INT, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO aif VALUES (1, 1, array(1, 2)), (2, NULL, NULL);

SELECT element_at(ai, length(regexp_extract('0', '', 3))) FROM aif WHERE false;

SELECT element_at(ai, length(regexp_extract('0', '', 3))) FROM aif;

SELECT try_element_at(ai, length(regexp_extract('0', '', 3))) FROM aif WHERE false;

SELECT ai[length(regexp_extract('0', '', 3))] FROM aif WHERE false;

SELECT element_at(CAST(NULL AS ARRAY<INT>), length(regexp_extract('0', '', 3))) FROM aif WHERE false;

SELECT if(i > 0, element_at(ai, length(regexp_extract('0', '', 3))), 0) FROM aif WHERE false;

SELECT coalesce(i, element_at(ai, length(regexp_extract('0', '', 3)))) FROM aif WHERE false;

WITH c AS (SELECT element_at(ai, length(regexp_extract('0', '', 3))) x FROM aif) SELECT 1 FROM c WHERE false;

SELECT coalesce(1, element_at(ai, length(regexp_extract('0', '', 3)))) FROM aif WHERE false;

SELECT element_at(ai, if(i > 0, length(regexp_extract('0', '', 3)), 1)) FROM aif WHERE false;

SELECT id, length(CAST(id AS STRING)) IS NULL, length(CAST(i AS STRING)) IS NULL FROM aif ORDER BY id;

SELECT id, element_at(ai, length('a')), ai[length('ab') - 1] FROM aif ORDER BY id;
