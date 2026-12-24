-- Spark evaluates a filter's conjuncts in order (FilterExec; the inferred isnotnull tests first, each before the first
-- predicate that reads its column): a conjunct that cannot raise, written after one that can, runs only where that one
-- holds, so it never drops a row before the raising conjunct sees it. `10 / coalesce(x, 0) > 1 AND greatest(x, 0) > 0`
-- raises for the row whose x is NULL (greatest carries no NullIntolerant flag, so no isnotnull(x) is inferred).
-- Over tables; live 3.5.10 goldens. (Not with a later conjunct Spark pushes to Parquet, `id > 1`: row-group statistics
-- may skip the row first, depending on the files.)
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE fco_t (id INT, x INT, s STRING, a ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO fco_t VALUES (1, NULL, NULL, NULL), (2, 5, 'a', array(1)), (3, 2, 'b', array(2, 3));

SELECT id FROM fco_t WHERE 10 / coalesce(x, 0) > 1 AND greatest(x, 0) > 0 ORDER BY id;

SELECT id FROM fco_t WHERE 10 / coalesce(length(s), 0) > 1 AND trim(s) <> 'zz' ORDER BY id;

SELECT id FROM fco_t WHERE 10 / coalesce(x, 0) > 1 AND size(a) > 0 ORDER BY id;

-- written first, the conjunct that cannot raise drops the row before the division
SELECT id FROM fco_t WHERE greatest(x, 0) > 0 AND 10 / coalesce(x, 0) > 1 ORDER BY id;

SELECT id FROM fco_t WHERE id > 1 AND 10 / coalesce(x, 0) > 1 ORDER BY id;

-- an inferred isnotnull(x) drops it first (x > 0 is NullIntolerant)
SELECT id FROM fco_t WHERE 10 / coalesce(x, 0) > 1 AND x > 0 ORDER BY id;
