-- map_contains_key where neither the map (map('', bi) checks its keys) nor the lookup (split_part can raise) is
-- evaluated twice: a NULL lookup is NULL also for an empty map (live Spark 3.5.10; differential fuzz seed 90002).

-- @setup
CREATE TABLE mck (id INT, b BOOLEAN, bi BIGINT, m MAP<STRING, BIGINT>, s STRING) USING parquet;

-- @setup
INSERT INTO mck VALUES (1, true, 5, map('a', 1L), 'x'), (2, false, 5, map('a', 1L), CAST(NULL AS STRING)), (3, true, 5, map('a', 1L), CAST(NULL AS STRING)), (4, false, 5, map('a', 1L), 'a'), (5, false, 5, CAST(NULL AS MAP<STRING, BIGINT>), 'a'), (6, NULL, NULL, map(), NULL);

SELECT id, map_contains_key(CASE WHEN b THEN map() WHEN b THEN map('', bi) ELSE m END, split_part(s, ',', 1)) FROM mck ORDER BY id;

SELECT id, map_contains_key(CASE WHEN b THEN map() WHEN b THEN map('', bi) ELSE m END, s) FROM mck ORDER BY id;

SELECT id, map_contains_key(CASE WHEN b THEN map() WHEN b THEN map('', bi) ELSE m END, upper(s)) FROM mck ORDER BY id;

SELECT id, map_contains_key(CASE WHEN b THEN map() ELSE map('', bi) END, split_part(s, ',', 1)) FROM mck ORDER BY id;

SELECT id, map_contains_key(CASE WHEN b THEN map() ELSE map('', bi) END, s) FROM mck ORDER BY id;

SELECT id, map_contains_key(CASE WHEN b THEN map() ELSE map('', bi) END, upper(s)) FROM mck ORDER BY id;

SELECT id, map_contains_key(m, split_part(s, ',', 1)) FROM mck ORDER BY id;

SELECT id, map_contains_key(m, s) FROM mck ORDER BY id;

SELECT id, map_contains_key(m, upper(s)) FROM mck ORDER BY id;

SELECT count(*) FROM mck WHERE NOT map_contains_key(CASE WHEN b THEN map() WHEN b THEN map('', bi) ELSE m END, split_part(s, ',', 1));

SELECT id FROM mck WHERE map_contains_key(CASE WHEN b THEN map() WHEN b THEN map('', bi) ELSE m END, split_part(s, ',', 1)) IS NULL ORDER BY id;

SELECT map_contains_key(CASE WHEN b THEN map() ELSE map('', bi) END, split_part('x', ',', 1)), map_contains_key(CASE WHEN b THEN map() ELSE map('', bi) END, split_part(CAST(NULL AS STRING), ',', 1)) FROM mck WHERE id = 1;

SELECT id, map_contains_key(CASE WHEN b THEN map() ELSE map(bi, 1) END, element_at(array(5, 6), id % 2 + 1)) FROM mck WHERE id < 5 ORDER BY id;
