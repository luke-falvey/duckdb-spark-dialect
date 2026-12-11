-- SimplifyExtractValueOps: map(k1, v1, ...)[key] over a map that is not foldable becomes CaseKeyWhen(key, k1, v1, ...):
-- the first equal key wins and the map is never built, so a NULL or repeated key raises nothing. A foldable map is
-- built by ConstantFolding first (NULL_MAP_KEY / DUPLICATED_MAP_KEY), as is a key or value that folds and fails, and
-- so is every map over a VALUES view (ConvertToLocalRelation). element_at, map_from_arrays and map_from_entries are not
-- rewritten. Live 3.5.10, parquet tables; conf-fuzz seed 9168.

-- @setup
CREATE TABLE mcl (id INT, ti TINYINT, i INT, dt DATE, s STRING) USING parquet;

-- @setup
INSERT INTO mcl VALUES (1, 1, 5, DATE'2024-01-02', 'a'), (2, 2, 9, NULL, NULL);

SELECT id, map(CAST(to_timestamp(NULL) AS STRING), day(dt))['b'] AS c0 FROM mcl ORDER BY id;

SELECT a.id, map(CAST(to_timestamp(NULL) AS STRING), day(a.dt))['b'] AS c0 FROM mcl a WHERE a.i > (SELECT avg(i) - 10 FROM mcl) ORDER BY a.id;

SELECT id, map(CAST(NULL AS STRING), id)['b'] FROM mcl ORDER BY id;

SELECT id, map(CAST(NULL AS STRING), id, 'b', 2)['b'] FROM mcl ORDER BY id;

SELECT id, map('a', id, 'a', 2)['a'] FROM mcl ORDER BY id;

SELECT id, map('a', 2, 'a', id)['a'] FROM mcl ORDER BY id;

SELECT id, map('a', id, 'a', 2)['z'] FROM mcl ORDER BY id;

SELECT id, map(CAST(NULL AS STRING), 1)['b'] FROM mcl ORDER BY id;

SELECT id, map('a', 1, 'a', 2)['a'] FROM mcl ORDER BY id;

SELECT id, map(s, 1)['b'] FROM mcl ORDER BY id;

SELECT id, map('a', 1, s, 2)['a'] FROM mcl ORDER BY id;

SELECT id, map(s, 1)[s] FROM mcl ORDER BY id;

SELECT id, map(1, id, 2, 3)[CAST('2' AS STRING)] FROM mcl ORDER BY id;

SELECT id, map('a', regexp_extract('a', '', 3), 'b', s)['b'] FROM mcl ORDER BY id;

SELECT id, element_at(map(CAST(NULL AS STRING), id), 'b') FROM mcl ORDER BY id;

SELECT id, element_at(map('a', 1), 'b') FROM mcl ORDER BY id;

SELECT id, element_at(map(s, 1), 'b') FROM mcl ORDER BY id;

SELECT id, map_from_arrays(array(s), array(1))['b'] FROM mcl ORDER BY id;

SELECT id, map_from_entries(array(struct(s, 1)))['b'] FROM mcl ORDER BY id;

SELECT id, map(CAST(NULL AS STRING), id)['b'] IS NULL FROM mcl WHERE id > 0 ORDER BY id;

SELECT map(CAST(NULL AS STRING), y)['b'] FROM VALUES (1), (2) AS v(y);

SELECT map('a', y, 'a', 2)['a'] FROM VALUES (1), (2) AS v(y);

SELECT * FROM (SELECT map(CAST(NULL AS STRING), y)['b'] AS c FROM VALUES (1), (2) AS v(y)) d;

WITH v AS (SELECT * FROM VALUES (1), (2) AS v(y)) SELECT map('a', y, 'a', 2)['a'] FROM v;

SELECT y FROM VALUES (1), (2) AS v(y) WHERE map(CAST(NULL AS STRING), y)['b'] IS NULL;

SELECT max(map(CAST(NULL AS STRING), y)['b']) FROM VALUES (1), (2) AS v(y);

SELECT y FROM VALUES (1), (2) AS v(y) ORDER BY map(CAST(NULL AS STRING), y)['b'], y;

SELECT map(CAST(NULL AS STRING), y)['b'] AS c FROM VALUES (1), (2) AS v(y) ORDER BY c;

SELECT id, transform(array(1), x -> map(CAST(NULL AS STRING), x + id)['b']) FROM mcl ORDER BY id;

SELECT id, transform(array(1), x -> map('a', x, 'a', id)['a']) FROM mcl ORDER BY id;

SELECT transform(array(1), x -> map(CAST(NULL AS STRING), x + y)['b']) FROM VALUES (1), (2) AS v(y);

SELECT id, size(map(s, 1)) FROM mcl ORDER BY id;

SELECT id, size(map(s, 1, 'x', 2)), cardinality(map(s, id)) FROM mcl ORDER BY id;

SELECT id, size(map('x', 1, 'x', id)) FROM mcl ORDER BY id;

SELECT id, size(map(CAST(NULL AS STRING), day(dt))) FROM mcl ORDER BY id;

SELECT size(map(x, 1)) FROM VALUES (CAST(NULL AS STRING)), ('a') AS v(x);

SELECT id, map(1, id)['a'] FROM mcl ORDER BY id;

SELECT id, map(1, id)['1'], map('1', id)[1], map(CAST(1 AS BIGINT), id)[1], map(1.5, id)['1.5'] FROM mcl ORDER BY id;

SELECT id, size(nvl(map(s, 1), map('x', 2))), cardinality(coalesce(map(s, id), map('x', 2))) FROM mcl ORDER BY id;

SELECT id, size(coalesce(map(CAST(NULL AS STRING), day(dt)), map('x', 2))) FROM mcl ORDER BY id;

SELECT id, size(nvl(map(CAST(NULL AS STRING), 1), map('x', 2))) FROM mcl ORDER BY id;

SELECT id, size(map(CAST(NULL AS STRING), 1)) FROM mcl ORDER BY id;

SELECT id, size(map('a', 1, 'a', 2)) FROM mcl ORDER BY id;

SELECT id, size(nvl(map('a', 1, 'a', 2), map('x', 2))) FROM mcl ORDER BY id;

-- @setup
CREATE TABLE mcm (id INT, m MAP<INT, INT>) USING parquet;

-- @setup
INSERT INTO mcm VALUES (1, map(1, 10, 2, 20)), (2, NULL);

SELECT id, m[CAST('a' AS INT)] FROM mcm ORDER BY id;

SELECT id, m[1], m[3], m['2'] FROM mcm ORDER BY id;

SELECT count(*) FROM mcm WHERE m[CAST('a' AS INT)] IS NULL AND false;
