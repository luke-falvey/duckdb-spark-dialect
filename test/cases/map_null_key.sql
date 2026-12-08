-- map(k, v) / map_from_arrays with keys of type array<void> that are not empty (all NULL): NULL_MAP_KEY for the row, after
-- map_from_arrays' length check; a NULL array is a NULL map, an empty one an empty map (the dialect returned {} and size 0
-- for map(NULL, x), differential seeds 9001 / 9002). size(map(NULL, 1)) of literals is Spark's ConstantFolding fold.

SELECT size(map(NULL, 1)), size(map(CAST(NULL AS STRING), 1));

SELECT map(NULL, 1);

SELECT size(map(NULL, x)) FROM VALUES (1) AS v(x);

SELECT map(NULL, x) FROM VALUES (1) AS v(x);

SELECT map_from_arrays(array(NULL), array(1));

SELECT map_from_arrays(array(NULL), array(1, 2));

SELECT map_from_arrays(array(NULL), CAST(NULL AS ARRAY<INT>)), map_from_arrays(CAST(NULL AS ARRAY<VOID>), array(1));

SELECT map(), map_from_arrays(array(), array()), size(map());

SELECT x, CASE WHEN x > 5 THEN map(NULL, x) END FROM VALUES (1), (2) AS v(x);
