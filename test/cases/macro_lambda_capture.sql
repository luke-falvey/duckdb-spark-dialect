-- Functions defined as macros with a lambda: an argument that names a column like the lambda's parameter (i, x, y, e,
-- kv, w) was captured by the lambda (array_repeat(i, 1) became [0] in WHERE array_contains(array_repeat(i, 1), i),
-- differential seed 777). The macros' lambda parameters are now reserved names; results pinned against Spark.

-- ===== the differential finding =====
SELECT id FROM VALUES (1, NULL), (2, 42), (3, 0), (4, 7) AS w(id, i) WHERE array_contains(array_repeat(i, 1), i) ORDER BY id;

SELECT b, count(*) FROM VALUES (true, 1), (false, 2), (true, 0), (NULL, 5) AS w(b, i) WHERE array_contains(array_repeat(i, 2), i) GROUP BY b ORDER BY b;

-- ===== every macro whose lambda body uses an argument, with columns named after the old parameters =====
SELECT id, array_repeat(x, 2), array_repeat(i, 2), array_remove(array('a', 'b', x), x), array_remove(array(1, 2, i), i) FROM VALUES (1, 'a', 1), (2, 'b', 0), (3, NULL, NULL) AS w(id, x, i) ORDER BY id;

SELECT id, array_distinct(array(x, x, y)), array_distinct(array(i, i, 7)) FROM VALUES (1, 'a', 'b', 1), (2, 'q', 'q', 0) AS w(id, x, y, i) ORDER BY id;

SELECT id, array_intersect(array(x, 'q'), array('q', y)), array_except(array(x, 'q'), array(y)), array_union(array(x), array(y)) FROM VALUES (1, 'a', 'a'), (2, 'b', 'q') AS w(id, x, y) ORDER BY id;

SELECT id, array_join(array(x, e), '-'), array_compact(array(x, NULL, e)), flatten(array(array(x), array(e))) FROM VALUES (1, 'a', 'b'), (2, 'c', NULL) AS w(id, x, e) ORDER BY id;

SELECT id, sort_array(array(named_struct('v', x), named_struct('v', e))), array_sort(array(named_struct('v', e), named_struct('v', x))), array_max(array(named_struct('v', e), named_struct('v', x))), array_min(array(named_struct('v', e), named_struct('v', x))) FROM VALUES (1, 'a', 'b'), (2, 'd', 'c') AS w(id, x, e) ORDER BY id;

SELECT id, str_to_map(kv, ',', ':'), str_to_map(kv) FROM VALUES (1, 'a:1,b:2'), (2, 'kv:3') AS w(id, kv) ORDER BY id;

SELECT id, base64(CAST(repeat(i, 60) AS BINARY)) FROM VALUES (1, 'i'), (2, 'xy') AS w(id, i) ORDER BY id;
