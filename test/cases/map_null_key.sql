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

-- a constant NULL key is checked when a row builds the map, not when the plan is optimized (Spark's CreateMap with a
-- column value is not foldable): no row, no error (differential seeds 9011 / 9012)
SELECT map(CAST(NULL AS STRING), k) FROM VALUES (1, 5), (2, 6) AS t(id, k) WHERE id > 100;

SELECT map(CAST(NULL AS STRING), k) FROM VALUES (1, 5) AS t(id, k) CROSS JOIN (SELECT 1) WHERE false;

SELECT map(concat(s, CAST(NULL AS STRING)), k) FROM VALUES (1, 'a', 5) AS t(id, s, k) CROSS JOIN (SELECT 1) WHERE id > 100;

SELECT map(CAST(NULL AS STRING), k) FROM VALUES (1, 5), (2, 6) AS t(id, k) WHERE id = 1;

SELECT map('a', k, 'a', 2) FROM VALUES (1, 5), (2, 6) AS t(id, k) WHERE id > 100;

-- a column concatenated with a NULL is NULL for every row but not a constant (Spark's Concat is not NullIntolerant):
-- the map is built per row, so over no rows nothing is raised (differential seed 9021)
SELECT map(s || NULL, 1) FROM VALUES (1, 'a', 5) AS t(id, s, k) CROSS JOIN (SELECT 1) WHERE id > 100;

SELECT map((s || NULL) || k, -2147483648) FROM VALUES (1, 'a', 5) AS t(id, s, k) CROSS JOIN (SELECT 1) WHERE id > 100;

SELECT map(upper(concat(s, NULL)), k) FROM VALUES (1, 'a', 5) AS t(id, s, k) CROSS JOIN (SELECT 1) WHERE id > 100;

SELECT map(s || NULL, 1) FROM VALUES (1, 'a', 5) AS t(id, s, k) CROSS JOIN (SELECT 1) WHERE id = 1;

SELECT id, s || NULL, NULL || k || s, typeof(s || NULL) FROM VALUES (1, 'a', 5), (2, NULL, 6) AS t(id, s, k) CROSS JOIN (SELECT 1);

-- NullPropagation ends a COALESCE at its first argument Spark declares not nullable (a map constructor), and
-- SimplifyExtractValueOps then turns the lookup into CASE WHEN 'a' = k THEN v END: the map is never built (P7
-- differential seed 9026). element_at(map, key) is not simplified and raises
SELECT x, coalesce(map(s, 100), m)['a'] FROM VALUES (1, CAST(NULL AS STRING), map('a', 1)), (2, 'a', map('b', 2)) AS v(x, s, m) CROSS JOIN (SELECT 1);

SELECT x, element_at(coalesce(map(s, 100), m), 'a') FROM VALUES (1, CAST(NULL AS STRING), map('a', 1)) AS v(x, s, m) CROSS JOIN (SELECT 1);

SELECT x, coalesce(m, map(s, 100))['a'] FROM VALUES (1, 'a', CAST(NULL AS MAP<STRING, INT>)), (2, 'b', map('a', 2)) AS v(x, s, m) CROSS JOIN (SELECT 1);

-- with spark.sql.mapKeyDedupPolicy=LAST_WIN too, SimplifyExtractValueOps turns map(k, v, ...)[key] into CaseKeyWhen over
-- the keys as written (the first equal one wins, the map is never built; conf-fuzz seed 9123)
-- @set spark.sql.mapKeyDedupPolicy=LAST_WIN
SELECT x, map(s, x)[0], map(s, 1, s, 2)[s], map('a', 1, 'a', 2)['a'] FROM VALUES (1, CAST(NULL AS STRING)), (2, 'a') AS v(x, s) CROSS JOIN (SELECT 1);

-- Spark's Concat (generated code) evaluates its children left to right and stops at the first NULL: what follows a
-- NULL is never evaluated, what precedes it is (differential seed 9133). Over a table (range): a VALUES table is
-- evaluated early by the interpreted eval, which evaluates every child; one occurrence per query (a repeated
-- subexpression is evaluated up front by Spark's subexpression elimination)
SELECT id, NULL || regexp_extract(s, '', 3) FROM (SELECT id, CAST(id AS STRING) AS s FROM range(2));

SELECT id, concat(s, NULL, regexp_extract(s, '', 3)) FROM (SELECT id, CAST(id AS STRING) AS s FROM range(2));

SELECT id, s || NULL || regexp_extract(s, '', 3) FROM (SELECT id, CAST(id AS STRING) AS s FROM range(2));

SELECT id, regexp_extract(s, '', 3) || NULL FROM (SELECT id, CAST(id AS STRING) AS s FROM range(2));

-- row by row too: an argument that is NULL on a row stops the concatenation there, so an argument after it that would
-- raise is not evaluated on that row; an argument that folds to NULL (not a NULL literal) stops it everywhere
-- (differential seeds 9137 / 9139; shapes over a derived table of range() are rewritten by Spark's optimizer first, the
-- fuzz fixture's are replayed by the differential)
SELECT id, CASE WHEN id > 0 THEN NULL ELSE 'a' END || CAST(element_at(array(1), CASE WHEN id > 0 THEN 0 ELSE 1 END) AS STRING) FROM range(2);

SELECT id, s || element_at(a, 0) FROM (SELECT id, CAST(id AS STRING) AS s, array(id) AS a FROM range(2));
