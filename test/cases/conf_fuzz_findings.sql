-- Reduced findings of `differential.py --conf-fuzz` (seed 7, budget 20000) that were fixed.
-- Golden results come from Spark 3.5 (test/make_golden.py).

-- map_contains_key with a NULL key is NULL, also for an empty map (Spark's ArrayContains over the keys)
SELECT map_contains_key(map(), CAST(NULL AS STRING)), map_contains_key(map('a', 1), CAST(NULL AS STRING)), map_contains_key(map(), 'a');

SELECT map_contains_key(map(), x), map_contains_key(map('a', 1), x) FROM VALUES ('a'), (NULL) AS t(x);

SELECT map_contains_key(CAST(NULL AS MAP<STRING, INT>), 'a'), map_contains_key(map_filter(map('a', 1, 'b', NULL), (k, v) -> v IS NULL), 'b');

SELECT id, map_contains_key(map_filter(m, (k, v) -> v IS NULL), g) FROM VALUES (1, map('x', NULL), 'x'), (2, map('x', 1), NULL), (3, map(), NULL) AS t(id, m, g) ORDER BY id;
