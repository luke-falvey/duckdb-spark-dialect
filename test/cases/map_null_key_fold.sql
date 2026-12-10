-- A map with a NULL key (CreateMap / MapFromArrays / MapFromEntries): foldable only when every child is (CreateMap
-- overrides foldable, the other two are Binary / Unary expressions), so ConstantFolding raises NULL_MAP_KEY while
-- optimizing, over no rows too: map(NULL, 1), map_keys / coalesce of it, map_from_arrays(array(NULL), array(1)). A map
-- with a column child raises for a row only: map(NULL || id, bi) or map(CAST(NULL AS STRING), bi) over no rows is
-- empty. NullPropagation runs before ConstantFolding: IsNull of a CreateMap (not nullable), count of it and a filter's
-- `AND map(...) IS NOT NULL` fold first and raise nothing. ArrayBasedMapBuilder.put checks the NULL key before the
-- dedup policy (Spark expert, live 3.5.10; conf-fuzz 9162-2)
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE mnk_u (id INT, bi BIGINT, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO mnk_u VALUES (1, 10, true), (2, 20, false);

SELECT id, map(NULL || id, bi) FROM mnk_u WHERE false;

SELECT id, map(NULL || id, bi) FROM mnk_u WHERE id < 0;

SELECT id, map(CAST(NULL AS STRING), bi) FROM mnk_u WHERE id < 0;

SELECT id, map(CAST(NULL AS STRING), bi) FROM mnk_u;

SELECT id, map(NULL || id, bi) FROM mnk_u;

SELECT map(NULL, 1) FROM mnk_u WHERE id < 0;

SELECT map(CAST(NULL AS STRING), 1) FROM mnk_u WHERE id < 0;

SELECT id FROM mnk_u WHERE map(CAST(NULL AS STRING), bi) IS NOT NULL AND id < 0;

SELECT id FROM mnk_u WHERE id < 0 AND map(CAST(NULL AS STRING), bi) IS NOT NULL;

SELECT count(map(CAST(NULL AS STRING), bi)) FROM mnk_u WHERE id < 0;

SELECT map_from_arrays(array(CAST(NULL AS STRING)), array(bi)) FROM mnk_u WHERE id < 0;

SELECT map_from_arrays(array(CAST(NULL AS STRING)), array(1)) FROM mnk_u WHERE id < 0;

SELECT map_from_entries(array(named_struct('k', CAST(NULL AS STRING), 'v', bi))) FROM mnk_u WHERE id < 0;

SELECT map_from_entries(array(named_struct('k', CAST(NULL AS STRING), 'v', 1))) FROM mnk_u WHERE id < 0;

SELECT str_to_map(CAST(NULL AS STRING) || id) FROM mnk_u WHERE id < 0;

SELECT map(id, bi, CAST(NULL AS STRING), bi) FROM mnk_u WHERE id < 0;

SELECT map(CAST(NULL AS INT), bi) FROM mnk_u WHERE id < 0;

SELECT id, map((NULL || id), (CASE WHEN b THEN 7 WHEN b THEN id END | bi)) FROM mnk_u WHERE id < 0;

SELECT map(NULL, 1) FROM mnk_u;

SELECT map(NULL, 1);

SELECT map(NULL, 1) FROM mnk_u WHERE id < 0;

SELECT map(NULL, bi) FROM mnk_u WHERE id < 0;

SELECT map(1, 2, NULL, 3) FROM mnk_u WHERE id < 0;

SELECT map_from_arrays(array(NULL), array(1)) FROM mnk_u WHERE id < 0;

SELECT map_from_entries(array(named_struct('k', NULL, 'v', 1))) FROM mnk_u WHERE id < 0;

SELECT map(NULL, 1) IS NULL FROM mnk_u WHERE id < 0;

SELECT count(map(NULL, 1)) FROM mnk_u WHERE id < 0;

SELECT id FROM mnk_u WHERE id < 0 AND map(NULL, 1) IS NOT NULL;

SELECT map(CAST(NULL AS STRING), 1) IS NULL FROM mnk_u WHERE id < 0;

SELECT count(map(CAST(NULL AS STRING), 1)) FROM mnk_u WHERE id < 0;

SELECT id FROM mnk_u WHERE id < 0 AND map(CAST(NULL AS STRING), 1) IS NOT NULL;

SELECT size(map(CAST(NULL AS STRING), 1)) FROM mnk_u WHERE id < 0;

SELECT size(map(NULL, 1)) FROM mnk_u WHERE id < 0;

SELECT map_keys(map(NULL, 1)) FROM mnk_u WHERE id < 0;

SELECT CASE WHEN id > 0 THEN map(NULL, 1) END FROM mnk_u WHERE id < 0;

SELECT coalesce(map(NULL, 1), map(1, 1)) FROM mnk_u WHERE id < 0;

SELECT map(NULL, 1) FROM mnk_u GROUP BY id HAVING id < 0;

SELECT map_from_arrays(array(NULL), array(1)) IS NULL FROM mnk_u WHERE id < 0;

SELECT map_from_arrays(array(NULL, NULL), array(1)) FROM mnk_u WHERE id < 0;

SELECT typeof(map(NULL, 1)) FROM mnk_u WHERE id < 0;

SELECT map(NULL, 1) FROM mnk_u;

SELECT map(NULL, bi) FROM mnk_u;

SELECT map_from_arrays(array(NULL), array(bi)) FROM mnk_u;

-- an And / Or inside a foldable subtree short-circuits as Spark's eval (DuckDB evaluates every operand)
SELECT NOT (true OR map_keys(map(NULL, 1)) = array(1)) FROM mnk_u;

SELECT NOT (true OR map_keys(map(NULL, 1)) = array(1)) FROM mnk_u WHERE id < 0;

-- a user's raise_error is never folded: a condition over it keeps the CASE conditional; a sibling still folds
SELECT CASE WHEN raise_error('boom') IS NULL THEN map(NULL, 1) END FROM mnk_u WHERE id < 0;

SELECT array(raise_error('boom'), map_keys(map(NULL, 1))[0]) FROM mnk_u WHERE id < 0;

SELECT if(assert_true(1 = 1) IS NULL, map(NULL, 1), map(NULL, 2)) FROM mnk_u WHERE id < 0;

-- a sort key and a grouping key over no rows
SELECT id FROM mnk_u WHERE id < 0 ORDER BY map_keys(map(NULL, 1));

SELECT count(*) FROM mnk_u WHERE id < 0 GROUP BY map_keys(map(NULL, 1));

SELECT size(map_keys(map(NULL, 1))) > 0 AND id > 0 FROM mnk_u WHERE id < 0;

SELECT coalesce(map_keys(map(NULL, 1)), array(id)) FROM mnk_u WHERE id < 0;

SELECT abs(id) + size(map_keys(map(NULL, 1))) FROM mnk_u WHERE id < 0;
