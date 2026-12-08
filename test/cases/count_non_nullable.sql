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
