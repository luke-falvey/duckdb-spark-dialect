-- A map with a NULL key (CreateMap / MapFromArrays / MapFromEntries): foldable only when every child is (CreateMap
-- overrides foldable, the other two are Binary / Unary expressions), so ConstantFolding raises NULL_MAP_KEY while
-- optimizing, over no rows too: map(NULL, 1), map_keys / coalesce of it, map_from_arrays(array(NULL), array(1)). A map
-- with a column child raises for a row only: map(NULL || id, bi) or map(CAST(NULL AS STRING), bi) over no rows is
-- empty. NullPropagation runs before ConstantFolding: IsNull of a CreateMap (not nullable), count of it and a filter's
-- `AND map(...) IS NOT NULL` fold first and raise nothing. ArrayBasedMapBuilder.put checks the NULL key before the
-- dedup policy (Spark expert, live 3.5.10; conf-fuzz 9162-2)
-- The same under spark.sql.mapKeyDedupPolicy=LAST_WIN (the dialect checked the keys of a map with a column value
-- while planning there)
-- @config spark.sql.mapKeyDedupPolicy=LAST_WIN
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE mnk_lw (id INT, bi BIGINT, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO mnk_lw VALUES (1, 10, true), (2, 20, false);

SELECT id, map(NULL || id, bi) FROM mnk_lw WHERE false;

SELECT id, map(NULL || id, bi) FROM mnk_lw WHERE id < 0;

SELECT id, map(CAST(NULL AS STRING), bi) FROM mnk_lw WHERE id < 0;

SELECT id, map(CAST(NULL AS STRING), bi) FROM mnk_lw;

SELECT id, map(NULL || id, bi) FROM mnk_lw;

SELECT map(NULL, 1) FROM mnk_lw WHERE id < 0;

SELECT map(CAST(NULL AS STRING), 1) FROM mnk_lw WHERE id < 0;

SELECT id FROM mnk_lw WHERE map(CAST(NULL AS STRING), bi) IS NOT NULL AND id < 0;

SELECT id FROM mnk_lw WHERE id < 0 AND map(CAST(NULL AS STRING), bi) IS NOT NULL;

SELECT count(map(CAST(NULL AS STRING), bi)) FROM mnk_lw WHERE id < 0;

SELECT map_from_arrays(array(CAST(NULL AS STRING)), array(bi)) FROM mnk_lw WHERE id < 0;

SELECT map_from_arrays(array(CAST(NULL AS STRING)), array(1)) FROM mnk_lw WHERE id < 0;

SELECT map_from_entries(array(named_struct('k', CAST(NULL AS STRING), 'v', bi))) FROM mnk_lw WHERE id < 0;

SELECT map_from_entries(array(named_struct('k', CAST(NULL AS STRING), 'v', 1))) FROM mnk_lw WHERE id < 0;

SELECT str_to_map(CAST(NULL AS STRING) || id) FROM mnk_lw WHERE id < 0;

SELECT map(id, bi, CAST(NULL AS STRING), bi) FROM mnk_lw WHERE id < 0;

SELECT map(CAST(NULL AS INT), bi) FROM mnk_lw WHERE id < 0;

SELECT id, map((NULL || id), (CASE WHEN b THEN 7 WHEN b THEN id END | bi)) FROM mnk_lw WHERE id < 0;

SELECT map(NULL, 1) FROM mnk_lw;

SELECT map(NULL, 1);

SELECT map(NULL, 1) FROM mnk_lw WHERE id < 0;

SELECT map(NULL, bi) FROM mnk_lw WHERE id < 0;

SELECT map(1, 2, NULL, 3) FROM mnk_lw WHERE id < 0;

SELECT map_from_arrays(array(NULL), array(1)) FROM mnk_lw WHERE id < 0;

SELECT map_from_entries(array(named_struct('k', NULL, 'v', 1))) FROM mnk_lw WHERE id < 0;

SELECT map(NULL, 1) IS NULL FROM mnk_lw WHERE id < 0;

SELECT count(map(NULL, 1)) FROM mnk_lw WHERE id < 0;

SELECT id FROM mnk_lw WHERE id < 0 AND map(NULL, 1) IS NOT NULL;

SELECT map(CAST(NULL AS STRING), 1) IS NULL FROM mnk_lw WHERE id < 0;

SELECT count(map(CAST(NULL AS STRING), 1)) FROM mnk_lw WHERE id < 0;

SELECT id FROM mnk_lw WHERE id < 0 AND map(CAST(NULL AS STRING), 1) IS NOT NULL;

SELECT size(map(CAST(NULL AS STRING), 1)) FROM mnk_lw WHERE id < 0;

SELECT size(map(NULL, 1)) FROM mnk_lw WHERE id < 0;

SELECT map_keys(map(NULL, 1)) FROM mnk_lw WHERE id < 0;

SELECT CASE WHEN id > 0 THEN map(NULL, 1) END FROM mnk_lw WHERE id < 0;

SELECT coalesce(map(NULL, 1), map(1, 1)) FROM mnk_lw WHERE id < 0;

SELECT map(NULL, 1) FROM mnk_lw GROUP BY id HAVING id < 0;

SELECT map_from_arrays(array(NULL), array(1)) IS NULL FROM mnk_lw WHERE id < 0;

SELECT map_from_arrays(array(NULL, NULL), array(1)) FROM mnk_lw WHERE id < 0;

SELECT typeof(map(NULL, 1)) FROM mnk_lw WHERE id < 0;

SELECT map(NULL, 1) FROM mnk_lw;

SELECT map(NULL, bi) FROM mnk_lw;

SELECT map_from_arrays(array(NULL), array(bi)) FROM mnk_lw;

-- a LAST_WIN map over a correlated column is deterministic (its dedup kernels are VOLATILE for DuckDB only)
SELECT a.id, t.m FROM mnk_lw a, LATERAL (SELECT map(CAST(a.id AS STRING), b.bi) m FROM mnk_lw b WHERE b.id = 1) t ORDER BY a.id;

SELECT a.id, t.m FROM mnk_lw a, LATERAL (SELECT map(array(a.id, a.id), b.bi) m FROM mnk_lw b WHERE b.id = 1) t ORDER BY a.id;
