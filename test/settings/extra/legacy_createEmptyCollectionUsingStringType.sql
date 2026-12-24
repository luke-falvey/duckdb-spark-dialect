-- array() / map() without arguments: ARRAY<VOID> / MAP<VOID, VOID> (false) or ARRAY<STRING> / MAP<STRING, STRING>
-- (true), and what is built from them: concatenation, set and membership functions, CASE / if / coalesce, UNION,
-- CAST, comparisons, nesting, generators, inline tables; array(NULL), sequence and split as negative controls

SELECT array(), typeof(array()), map(), typeof(map());

SELECT size(array()), size(map()), array() IS NULL;

SELECT concat(array(), array(1)), typeof(concat(array(), array(1)));

SELECT array() || array(1), typeof(array() || array(1));

SELECT array_union(array(), array(1));

SELECT coalesce(array(), array(1)), typeof(coalesce(array(), array(1)));

SELECT if(true, array(), array(1)), typeof(if(true, array(), array(1)));

SELECT CASE WHEN x > 0 THEN array(x) ELSE array() END, typeof(CASE WHEN x > 0 THEN array(x) ELSE array() END) FROM VALUES (1), (0) AS t(x) ORDER BY x;

SELECT CAST(array() AS ARRAY<INT>), typeof(CAST(array() AS ARRAY<INT>));

SELECT CAST(map() AS MAP<INT, INT>);

SELECT a, typeof(a) FROM (SELECT array() AS a UNION ALL SELECT array(1)) ORDER BY size(a);

SELECT m, typeof(m) FROM (SELECT map() AS m UNION ALL SELECT map(1, 2)) ORDER BY size(m);

SELECT map_concat(map(), map(1, 2)), typeof(map_concat(map(), map(1, 2)));

SELECT map_concat(map(), map('a', 'b')), typeof(map_concat(map(), map('a', 'b')));

SELECT array() = array(1);

SELECT array() = array('a');

SELECT array(array()), typeof(array(array())), typeof(array(array(), array(1)));

SELECT flatten(array(array(), array(1))), typeof(flatten(array(array(), array(1))));

SELECT array_contains(array(), 1);

SELECT array_contains(array(), 'a');

SELECT array_append(array(), 1);

SELECT map_from_arrays(array(), array()), typeof(map_from_arrays(array(), array()));

SELECT map_keys(map()), typeof(map_keys(map())), typeof(map_values(map()));

SELECT element_at(array(), 1), typeof(element_at(array(), 1)), typeof(array_max(array()));

SELECT array_join(array(), ','), array_sort(array()), typeof(array_sort(array()));

SELECT named_struct('a', array()), typeof(named_struct('a', array()));

SELECT to_json(array()), to_json(map()), string(array());

SELECT x, typeof(x) FROM VALUES (array()) AS t(x);

SELECT x, typeof(x) FROM VALUES (array()), (array('a')) AS t(x) ORDER BY size(x);

SELECT x, typeof(x) FROM VALUES (array()), (array(1)) AS t(x) ORDER BY size(x);

SELECT array(NULL), typeof(array(NULL)), typeof(map(1, NULL)), typeof(sequence(1, 0, 1)), typeof(split('', ','));

-- @set spark.sql.ansi.enabled=true
SELECT concat(array(), array(1)), typeof(concat(array(), array(1))), typeof(coalesce(array(), array(1)));

-- @set spark.sql.ansi.enabled=true
SELECT a, typeof(a) FROM (SELECT array() AS a UNION ALL SELECT array(1)) ORDER BY size(a);

-- @set spark.sql.ansi.enabled=true
SELECT map_concat(map(), map(1, 2));

-- a view keeps the value of its creation
-- @setup
CREATE OR REPLACE TEMPORARY VIEW empty_v AS SELECT array() AS a, map() AS m;

-- @set spark.sql.legacy.createEmptyCollectionUsingStringType=false
SELECT typeof(a), typeof(m) FROM empty_v;

-- @set spark.sql.legacy.createEmptyCollectionUsingStringType=true
SELECT typeof(a), typeof(m) FROM empty_v;
