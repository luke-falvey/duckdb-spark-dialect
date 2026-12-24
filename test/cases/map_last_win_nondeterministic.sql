-- spark.sql.mapKeyDedupPolicy=LAST_WIN over keys / values / entries that are not deterministic: each is evaluated
-- once, so the kept keys are the keys built (the dialect's position kernels read copies of the keys, other rand()
-- draws: "map key list does not align" / "keys must be unique"). Aggregates of the maps, so that the goldens are
-- deterministic. Live 3.5.10 goldens.
-- @config spark.sql.mapKeyDedupPolicy=LAST_WIN
-- @matrix spark.sql.ansi.enabled=false,true

SELECT max(size(m)) <= 2, min(size(m)) >= 1 FROM (SELECT map(rand() > 0.5, 1, rand() > 0.5, 2, rand() > 0.5, 3) m FROM range(2000));

SELECT count(*) FROM (SELECT map(rand() > 0.5, 1, rand() > 0.5, 2, rand() > 0.5, 3) m FROM range(2000)) WHERE size(m) > 0;

SELECT min(size(m)), max(size(m)) FROM (SELECT map_from_arrays(array(rand() > 0.5, rand() > 0.5, rand() > 0.5), array(1, 2, 3)) m FROM range(2000));

SELECT min(size(m)), max(size(m)) FROM (SELECT map_from_entries(array(struct(rand() > 0.5, 1), struct(rand() > 0.5, 2), struct(rand() > 0.5, 3))) m FROM range(2000));

SELECT count(*) FROM (SELECT map(CAST(rand() * 3 AS INT), 1, CAST(rand() * 3 AS INT), 2) m FROM range(2000)) WHERE m[0] IS NULL AND m[1] IS NULL AND m[2] IS NULL;

SELECT map(1, rand() > 2, 1, rand() > 2);

SELECT map_from_arrays(array(1, 1), array(rand() > 2, rand() > 2));

SELECT size(map(CASE WHEN id < 2 THEN 1 ELSE 2 END, rand() > 2)) FROM range(3) ORDER BY 1;

SELECT map(CASE WHEN rand() < 2 THEN CAST(NULL AS INT) END, 1) FROM range(3);

-- a lookup in a map written in place is CaseKeyWhen over the keys as written (the first equal one), the map not built
SELECT map(CASE WHEN rand() < 2 THEN CAST(NULL AS INT) END, 1, 1, 2)[1] FROM range(2);

SELECT map(1, rand() > 2, 1, rand() < 2)[1] FROM range(2);

SELECT element_at(map(1, rand() > 2, 1, rand() < 2), 1) FROM range(2);
