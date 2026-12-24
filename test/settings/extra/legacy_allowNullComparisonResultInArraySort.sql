-- array_sort with a comparator that returns NULL: COMPARATOR_RETURNS_NULL for a pair TimSort compares (false; a NULL
-- first element is Java's NullPointerException) or 0 (true, so the order is TimSort's); a NULL only for pairs never
-- compared, arrays of 0 / 1 elements and untyped NULL elements need no comparison; consistent comparators and
-- array_sort / sort_array without comparator as controls

SELECT array_sort(array(3, 1, 2), (l, r) -> CAST(NULL AS INT));

SELECT array_sort(array(2, 1), (l, r) -> CAST(NULL AS INT));

SELECT array_sort(array(7), (l, r) -> CAST(NULL AS INT)), array_sort(CAST(array() AS ARRAY<INT>), (l, r) -> CAST(NULL AS INT)), array_sort(CAST(NULL AS ARRAY<INT>), (l, r) -> CAST(NULL AS INT));

SELECT array_sort(array(NULL), (l, r) -> CAST(NULL AS INT)), array_sort(array(NULL, NULL), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array(3, 1, 2), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array(NULL, 1), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array(1, NULL), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array(3, NULL, 1, 2), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array('b', 'a', NULL, 'c'), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array(3, NULL, 1), (l, r) -> r - l);

SELECT size(array_sort(array(3, NULL, 1), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END));

SELECT array_sort(array(CAST(NULL AS INT)), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END);

SELECT array_sort(array(5, 1, 3, 99), (l, r) -> CASE WHEN l = 99 AND r = 42 THEN CAST(NULL AS INT) WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END);

SELECT array_sort(array(3, 1, 2), (l, r) -> CASE WHEN l = 2 OR r = 2 THEN CAST(NULL AS INT) WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END);

SELECT array_sort(array(3, 1, 2), (l, r) -> r - l), array_sort(array(3, NULL, 1, 2)), sort_array(array(3, NULL, 1, 2)), sort_array(array(3, NULL, 1, 2), false);

SELECT array_sort(x, (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 WHEN l = r THEN 0 END) FROM VALUES (array(3, 1, 2)), (array(2, NULL, 1)), (NULL), (CAST(array() AS ARRAY<INT>)) AS t(x);

SELECT array_sort(x, (l, r) -> CAST(NULL AS INT)) FROM VALUES (array(3, 1, 2)) AS t(x);

SELECT array_sort(array(5, 3, 8, 1, 9, 2, 7, 4, 6, 0, 15, 13, 18, 11, 19, 12, 17, 14, 16, 10, 25, 23, 28, 21, 29, 22, 27, 24, 26, 20, 35, 33, 38, 31, 39), (l, r) -> CASE WHEN l % 3 = 0 THEN CAST(NULL AS INT) WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END);

SELECT array_sort(array(5, 3, 8, 1, 9, 2, 7, 4, 6, 0, 15, 13, 18, 11, 19, 12, 17, 14, 16, 10, 25, 23, 28, 21, 29, 22, 27, 24, 26, 20, 35, 33, 38, 31, 39), (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END);

-- @set spark.sql.ansi.enabled=true
SELECT array_sort(array(3, 1, 2), (l, r) -> CASE WHEN l = 2 OR r = 2 THEN CAST(NULL AS INT) WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END);

-- a view keeps the value of its creation
-- @setup
CREATE OR REPLACE TEMPORARY VIEW sort_v AS SELECT array_sort(array(3, 1, 2), (l, r) -> CAST(NULL AS INT)) AS s;

-- @set spark.sql.legacy.allowNullComparisonResultInArraySort=false
SELECT s FROM sort_v;

-- @set spark.sql.legacy.allowNullComparisonResultInArraySort=true
SELECT s FROM sort_v;
