-- count of a map that is never NULL under spark.sql.mapKeyDedupPolicy=LAST_WIN: NullPropagation makes count(map(..)),
-- count(map_filter(map(..), f)), count(map_from_arrays(array(..), array(..))) and count(map_from_entries(array(..)))
-- count(1), so the NULL key raises nothing (seed 9168 conf-fuzz #1). The dialect selects the entries a LAST_WIN map
-- keeps (list_select by the map_dedup_* positions), which had no nullability rows. Live 3.5.10 goldens.
-- @config spark.sql.mapKeyDedupPolicy=LAST_WIN
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cmlw_u (id INT, k INT, vc VARCHAR(5), s STRING) USING parquet;

-- @setup
INSERT INTO cmlw_u VALUES (1, 1, 'ab', 'x'), (2, 1, NULL, NULL), (3, 2, 'z', 'y'), (4, NULL, NULL, 'a'), (5, 3, '12', NULL), (6, 4, 'é', 'b'), (7, NULL, 'x', 'c'), (8, 5, NULL, NULL);

SELECT k, count(map_filter(map((vc || 0), 1), (k, v) -> v IS NULL)) AS a0 FROM cmlw_u GROUP BY k ORDER BY k;

SELECT k, count(map_filter(map((vc || 0), 1), (x, v) -> v IS NULL)) AS a0 FROM cmlw_u GROUP BY k ORDER BY k;

SELECT k, count(map_filter(map(vc, 1), (x, v) -> v IS NULL)) AS a0 FROM cmlw_u GROUP BY k ORDER BY k;

SELECT count(map_filter(map((vc || 0), 1), (k, v) -> v IS NULL)) AS a0 FROM cmlw_u;

SELECT count(map_filter(map(s, 1), (x, v) -> v IS NULL)) FROM cmlw_u;

SELECT count(map(vc, 1)), count(map(vc || 0, 1)) FROM cmlw_u;

SELECT k, count(map(s, 1)) FROM cmlw_u GROUP BY k ORDER BY k;

SELECT count(map_from_arrays(array(vc), array(1))) FROM cmlw_u;

SELECT count(map_from_entries(array(struct(vc, 1)))) FROM cmlw_u;

SELECT count(map_concat(map(vc, 1), map('a', 2))) FROM cmlw_u;

SELECT count(transform_values(map(vc, 1), (x, v) -> v + 1)) FROM cmlw_u;

SELECT count(map_filter(map(vc, 1), (x, v) -> v IS NULL)) FILTER (WHERE id > 2) FROM cmlw_u;

SELECT id, map(s, id) FROM cmlw_u WHERE s IS NOT NULL ORDER BY id;

SELECT id, map(vc, id) FROM cmlw_u ORDER BY id;
