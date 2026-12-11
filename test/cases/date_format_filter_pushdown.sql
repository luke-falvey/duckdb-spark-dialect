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
