-- count(x) of an x Spark knows is never NULL (an array / map / struct constructor) does not evaluate x:
-- NullPropagation rewrites it to count(1) and Count.updateExpressions never reads a non-nullable child, so a map
-- constructor with a NULL key is counted, not NULL_MAP_KEY (differential seeds 4242 / 777). A window's count does
-- evaluate it (its argument moves into a Project below the Window), and so does a map built from arrays (nullable).

SELECT count(map(s, 1)) FROM VALUES (CAST(NULL AS STRING)), ('a') AS v(s);

SELECT count(map(s, 1, 'b', 2)) FROM VALUES (CAST(NULL AS STRING)), ('b') AS v(s);

SELECT g, count(map(s, si)) FROM VALUES (1, NULL, 1), (1, 'a', 2), (2, 'b', 3) AS v(g, s, si) GROUP BY g ORDER BY g;

SELECT count(map(s, 1)) FILTER (WHERE g > 1) FROM VALUES (1, NULL), (2, 'a'), (3, NULL) AS v(g, s);

SELECT count(map(s, 1)), count(s) FROM VALUES (CAST(NULL AS STRING)), ('a') AS v(s);

SELECT count(array(1 / 0)), count(named_struct('a', map(CAST(NULL AS STRING), 1))), count(map('a', 1 / 0)) FROM VALUES (1) AS v(x);

SELECT g, count(map(s, 1)) OVER (ORDER BY g) FROM VALUES (1, NULL), (2, 'a') AS v(g, s) ORDER BY g;

SELECT count(map_from_arrays(a, array(1))) FROM VALUES (array(CAST(NULL AS STRING))), (CAST(NULL AS ARRAY<STRING>)) AS v(a);

SELECT count(map_from_arrays(a, array(1))) FROM VALUES (array('x')), (CAST(NULL AS ARRAY<STRING>)) AS v(a);

-- ===== count(DISTINCT <constructor>): Spark never counts distinct maps. Over at most one row OptimizeOneRowPlan drops
-- the DISTINCT (the row count, nothing built); otherwise, or with two distinct sets / a FILTER (RewriteDistinctAggregates
-- runs first), planning fails with an unclassified IllegalStateException =====
SELECT count(DISTINCT map(s, 1)) FROM VALUES (CAST(NULL AS STRING)) AS v(s);

SELECT count(DISTINCT map(s, 1)), sum(x) FROM VALUES (CAST(NULL AS STRING), 1) AS v(s, x);

SELECT count(DISTINCT named_struct('a', map(s, 1))) FROM VALUES (CAST(NULL AS STRING)) AS v(s);

SELECT count(DISTINCT map(s, 1)) FROM VALUES ('a') AS v(s);

SELECT count(DISTINCT map(s, 1)) FROM VALUES (CAST(NULL AS STRING), 1) AS v(s, x) WHERE false;

SELECT count(DISTINCT map(s, 1)) FROM VALUES ('a'), ('b'), ('a') AS v(s);

SELECT count(DISTINCT named_struct('a', map(s, 1))) FROM VALUES ('a'), ('b') AS v(s);

SELECT count(DISTINCT map(s, 1)), count(DISTINCT x) FROM VALUES (CAST(NULL AS STRING), 1) AS v(s, x);

SELECT count(DISTINCT map(s, 1)) FILTER (WHERE x > 0) FROM VALUES (CAST(NULL AS STRING), 1) AS v(s, x);

SELECT sum(DISTINCT size(map(s, 1))), count(DISTINCT array(s)) FROM VALUES ('a'), ('b') AS v(s);

-- element_at over a literal array with the constant index 0 (fewer than its elements) is not nullable in Spark
-- (ElementAt.nullable, computeNullabilityFromArray): NullPropagation makes the count count(1) and the index is never
-- checked, also in a window whose argument is foldable (it stays in the window function); count(DISTINCT ...) and an
-- array of columns indexed by a column still evaluate it (differential seed 9018)
SELECT count(element_at(array(1, 7), 0)) FROM VALUES (1), (2), (NULL) AS v(x) CROSS JOIN (SELECT 1);

SELECT count(element_at(array(1, x), 0)), count(try_element_at(array('a', 'b'), 0)) FROM VALUES (1), (2), (NULL) AS v(x) CROSS JOIN (SELECT 1);

SELECT count(element_at(array(1, 7), 0)) FILTER (WHERE x > 1) FROM VALUES (1), (2), (3) AS v(x) CROSS JOIN (SELECT 1);

SELECT x, count(element_at(array(1, 7), 0)) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM VALUES (1), (2), (3) AS v(x) CROSS JOIN (SELECT 1);

SELECT count(element_at(array(1, 7), 0)) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1) WHERE x > 100;

SELECT count(DISTINCT element_at(array(1, 7), 0)) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

SELECT count(element_at(array(1, 7), x - x)) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

SELECT element_at(array(1, 7), 0) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

SELECT count(element_at(array(1, 7), 5)), count(element_at(array(1, NULL), 2)), count(element_at(array(1, 7), -1)) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

-- Under ANSI (failOnError) element_at / [] over a literal array with a constant index beyond its ends is not nullable
-- either (it raises), whatever the elements: count is count(1) (live 3.5.10). try_element_at stays nullable
-- @set spark.sql.ansi.enabled=true
SELECT count(element_at(array(1, 7), 5)), count(element_at(array(1, 7), -3)), count(element_at(array(1, NULL), 5)) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

-- @set spark.sql.ansi.enabled=true
SELECT count(element_at(array(x, 7), 5)), count(array(1, 7)[5]), count(array(1, 7)[-1]) FROM VALUES (1), (NULL) AS v(x) CROSS JOIN (SELECT 1);

-- @set spark.sql.ansi.enabled=true
SELECT count(try_element_at(array(1, 7), 5)) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

-- @set spark.sql.ansi.enabled=true
SELECT element_at(array(1, 7), 5) FROM VALUES (1), (2) AS v(x) CROSS JOIN (SELECT 1);

-- @set spark.sql.ansi.enabled=true
SELECT count(element_at(array(1, 7), x)) FROM VALUES (5), (2) AS v(x) CROSS JOIN (SELECT 1);

-- other values Spark declares not nullable are counted without being evaluated: hash(...), a cast of a map to STRING
SELECT count(hash(element_at(a, 0))), count(CAST(map(s, 1) AS STRING)) FROM VALUES (array(1), CAST(NULL AS STRING)), (array(2), 'a') AS v(a, s) CROSS JOIN (SELECT 1);

SELECT count(try_cast(map(s, 1) AS STRING)) FROM VALUES (CAST(NULL AS STRING)) AS v(s) CROSS JOIN (SELECT 1);

-- size() with spark.sql.legacy.sizeOfNull (the default, ANSI off) is -1 for NULL, never NULL: the count never builds the
-- map (differential seed 9025); under ANSI Size is nullable as its argument is, and a map constructor is not
SELECT count(size(map_filter(map(s, x), (k, v) -> v IS NULL))) FROM VALUES (CAST(NULL AS STRING), 1), ('a', 2) AS v(s, x) CROSS JOIN (SELECT 1);

-- @set spark.sql.ansi.enabled=true
SELECT count(size(map(s, x))), count(size(a)) FROM VALUES (CAST(NULL AS STRING), 1, CAST(NULL AS ARRAY<INT>)), ('a', 2, array(1)) AS v(s, x, a) CROSS JOIN (SELECT 1);

-- array_insert over a non-nullable array (a literal one, or a CASE of literal ones) and a constant position is not
-- nullable (ArrayInsert.nullable: the array's and the position's): count is count(1), so the index 0 never raises;
-- over a nullable array column it does (differential seed 9133)
SELECT count(array_insert(array(x, y), 0, NULL)), count(array_insert(array(x, y), 0, 5)) FROM VALUES (1, 2), (3, 4) AS v(x, y) CROSS JOIN (SELECT 1);

SELECT count(array_insert(CASE 7 WHEN x THEN array(x, NULL) ELSE array(x, y) END, 0, NULL)) FROM VALUES (1, 2), (3, 4) AS v(x, y) CROSS JOIN (SELECT 1) GROUP BY GROUPING SETS ((x), (y), ());

SELECT count(array_insert(a, 0, 5)) FROM VALUES (array(1)), (CAST(NULL AS ARRAY<INT>)) AS v(a) CROSS JOIN (SELECT 1);

SELECT array_insert(array(x, y), 0, 5) FROM VALUES (1, 2) AS v(x, y) CROSS JOIN (SELECT 1);

-- slice over a non-nullable array with constant start / length is not nullable either (Slice: its children's
-- nullability): count(slice(array(0, k), 0, 0)) is count(1) and the start-0 error never fires; over a nullable array
-- column it does (differential seed 9143)
SELECT count(slice(array(x, y), 0, 0)) FROM VALUES (1, 2), (3, 4) AS v(x, y) CROSS JOIN (SELECT 1) GROUP BY x;

SELECT count(slice(array(x, y), 1, -1)) FROM VALUES (1, 2), (3, 4) AS v(x, y) CROSS JOIN (SELECT 1);

SELECT count(slice(a, 0, 0)) FROM VALUES (array(1)), (CAST(NULL AS ARRAY<INT>)) AS v(a) CROSS JOIN (SELECT 1);

SELECT slice(array(x, y), 0, 0) FROM VALUES (1, 2) AS v(x, y) CROSS JOIN (SELECT 1);
