-- ElementAt / GetArrayItem (element_at, try_element_at, get, []) over an array with a foldable index that is not
-- nullable and fails: computeNullabilityFromArray evaluates the index whenever the analyzer reads the call's
-- nullability, so Spark 3.5.10 raises the index's error at analysis where an output column's nullability reaches the
-- call (through +, coalesce's first operand, abs, CAST, array(), a subquery's column, a grouping expression), and when
-- the query runs elsewhere (a filter, ORDER BY, IS NULL, an aggregate, a map, a nullable index). Live 3.5.10.

-- @setup
CREATE TABLE ain (id INT, i INT, n INT, ai ARRAY<INT>, k STRING) USING parquet;

-- @setup
INSERT INTO ain VALUES (1, 1, NULL, array(1, 2), 'a'), (2, 2, 5, NULL, 'b');

SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT array(1, 2)[if(CAST('a' AS INT) > 0, 1, 2)] FROM ain;

SELECT get(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT try_element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT element_at(ai, if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT ai[if(CAST('a' AS INT) > 0, 1, 2)] FROM ain;

SELECT element_at(array(i, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT id, element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) AS x FROM ain;

SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) + 0 FROM ain;

SELECT coalesce(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)), 0) FROM ain;

SELECT coalesce(0, element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2))) FROM ain;

SELECT n + element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT ifnull(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)), 0) FROM ain;

SELECT abs(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2))) FROM ain;

SELECT array(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2))) FROM ain;

SELECT CAST(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) AS STRING) FROM ain;

SELECT element_at(array(1, 2), coalesce(CAST('a' AS INT), 1)) FROM ain;

SELECT element_at(array(1, 2), 1 + if(CAST('a' AS INT) > 0, 0, 1)) FROM ain;

SELECT element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2)) FROM ain;

SELECT array(1, 2)[if(regexp_extract('0', '', 3) = '', 1, 2)] FROM ain;

SELECT x FROM (SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) AS x FROM ain) WHERE x IS NULL;

SELECT k, element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain GROUP BY k;

SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain GROUP BY 1;

SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain WHERE false;

SELECT id FROM ain WHERE element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) > 0;

SELECT id FROM ain ORDER BY element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2));

SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2)) IS NULL FROM ain;

SELECT max(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2))) FROM ain;

SELECT count(element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2))) FROM ain;

SELECT array(array(1), array(2))[if(CAST('a' AS INT) > 0, 0, 1)][0] FROM ain;

SELECT element_at(map(1, 'a'), if(CAST('a' AS INT) > 0, 1, 2)) FROM ain;

SELECT element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, CAST(NULL AS INT))) FROM ain;

SELECT element_at(array(1, 2), CAST('a' AS INT)) FROM ain;

SELECT element_at(array(1, 2), if(id > 0, 1, 2)) FROM ain ORDER BY 1;

SELECT element_at(array(1, 2), if(1 > 0, 1, 2)), array(1, 2)[if(1 > 0, 0, 1)] FROM ain

SELECT id FROM ain WHERE element_at(CAST(NULL AS ARRAY<INT>), if(regexp_extract('0', '', 3) = '', 1, 2)) > 0;

SELECT id FROM ain WHERE element_at(CAST(NULL AS ARRAY<INT>), if(regexp_extract('0', '', 3) = '', 1, 2)) IS NULL ORDER BY id;

SELECT id FROM ain WHERE CAST(NULL AS ARRAY<INT>)[if(regexp_extract('0', '', 3) = '', 1, 2)] > 0;

SELECT id FROM ain WHERE try_element_at(CAST(NULL AS ARRAY<INT>), if(regexp_extract('0', '', 3) = '', 1, 2)) > 0;

SELECT id FROM ain WHERE get(CAST(NULL AS ARRAY<INT>), if(regexp_extract('0', '', 3) = '', 1, 2)) > 0;

SELECT max(element_at(CAST(NULL AS ARRAY<INT>), if(regexp_extract('0', '', 3) = '', 1, 2))) FROM ain;

SELECT id FROM ain ORDER BY element_at(CAST(NULL AS ARRAY<INT>), if(regexp_extract('0', '', 3) = '', 1, 2)), id;

SELECT element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2)) IS NULL FROM ain GROUP BY element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2));

SELECT greatest(0, element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2))) FROM ain;

SELECT greatest(element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2)), 0) FROM ain

SELECT element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2)) IS NULL AS z, rank() OVER (ORDER BY element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2))) FROM ain GROUP BY element_at(array(1, 2), if(regexp_extract('0', '', 3) = '', 1, 2))
