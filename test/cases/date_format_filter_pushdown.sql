-- A filter over a column computed by date_format / from_unixtime (the session time zone, one value per query) is
-- pushed below the projection as Spark pushes it (PushPredicateThroughNonJoin: the projection is deterministic), so a
-- fallible column beside it is evaluated only for the rows that pass (fuzz seed 9172: 0 % bi under ANSI). Live 3.5.10
-- goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE dfp_t (id INT, g STRING, bi BIGINT, ts TIMESTAMP) USING parquet;

-- @setup
INSERT INTO dfp_t VALUES (1, 'x', 0, TIMESTAMP '2020-01-01 00:00:00'), (2, '02', 3, TIMESTAMP '2024-02-29 12:34:56'), (7, NULL, 2, TIMESTAMP '2024-06-30 23:00:00'), (8, 'z', 5, NULL);

WITH c AS (SELECT id, g, 0 % bi AS x, date_format(TIMESTAMP '1970-01-01 00:00:00', 0) || id AS y FROM dfp_t) SELECT id, x FROM c WHERE contains(g, y) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, g, 0 % bi AS x, date_format(ts, 'yyyy') AS y FROM dfp_t) SELECT id, x FROM c WHERE contains(g, y) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, 0 % bi AS x, date_format(ts, 'yyyy') AS y FROM dfp_t) SELECT id, x, y FROM c WHERE y = '2024' ORDER BY id;

WITH c AS (SELECT id, 0 % bi AS x, from_unixtime(id) AS y FROM dfp_t) SELECT id, x FROM c WHERE y LIKE '1970-01-01 00:00:0%' AND id > 6 ORDER BY id;

WITH c AS (SELECT id, 0 % bi AS x, date_format(ts, 'yyyy-MM-dd HH:mm z') AS y FROM dfp_t) SELECT id, x, y FROM c WHERE id > 6 AND y IS NOT NULL ORDER BY id;

SELECT id, x FROM (SELECT id, 10 div bi AS x, date_format(ts, 'MM') AS m FROM dfp_t) WHERE m = '02' ORDER BY id;

SELECT id FROM dfp_t WHERE date_format(ts, 'yyyy') = '2024' AND 1 % (id - 1) >= 0 ORDER BY id;

-- date_format / from_unixtime are calls, null-intolerant, foldable over literals (the session zone is one value per
-- query): ConstantFolding folds their format over no rows too (an error raises while optimizing), NullPropagation
-- makes a NULL literal value NULL first, and per row a NULL value is NULL before the format is evaluated
SELECT date_format(ts, regexp_extract('0', '', 3)) FROM dfp_t WHERE false;

SELECT from_unixtime(id, regexp_extract('0', '', 3)) FROM dfp_t WHERE false;

SELECT date_format(CAST(NULL AS DATE), regexp_extract('0', '', 3)) FROM dfp_t WHERE false;

SELECT from_unixtime(CAST(NULL AS BIGINT), regexp_extract('0', '', 3)) FROM dfp_t WHERE false;

SELECT id, date_format(ts, CASE WHEN id > 100 THEN regexp_extract('0', '', 3) ELSE 'y' END) FROM dfp_t ORDER BY id;

SELECT id, date_format(ts, 'yyyy-MM-dd HH:mm z'), current_timezone(), date_format(CAST(NULL AS TIMESTAMP), g) FROM dfp_t ORDER BY id;

-- an And whose left operand reads date_format is guarded as any other (the session zone is no nondeterminism): its
-- right operand is evaluated only where the left does not decide (CI seed 9174: the NULL-key map of a row whose
-- left operand is false is never built)
SELECT some(startswith('0', date_format(ts, 'y')) AND map_contains_key(map(g, bi), 'x')) FROM dfp_t GROUP BY GROUPING SETS (id, ()) ORDER BY 1;

SELECT some(startswith('0', date_format(ts, 'y')) AND map_contains_key(map(g, bi), 'x')) FROM dfp_t;

SELECT id, startswith('0', date_format(ts, 'y')) AND map_contains_key(map(g, bi), 'x') FROM dfp_t ORDER BY id;
