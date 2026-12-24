-- (1) count(x) OVER (...) of an x Spark declares not nullable is count(1) over a table: ExtractWindowExpressions moves
-- x into a Project below as a non-nullable attribute, NullPropagation makes the count count(1) and the column is
-- pruned (count(map(s, 1)) / count(hash(slice(ai, 2, -1))) OVER (...) count; seed 9169 #1); over local data, or a
-- CTE of it, the Project is evaluated and raises. (2) an aggregate's FILTER (WHERE false / NULL) never evaluates its
-- argument (seed 9169 #3). (3) StringInstr / StringLocate are not nullable for arguments that are not: IS [NOT] NULL of them
-- folds (seed 9170). Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cwf_t (id INT, g STRING, ai ARRAY<INT>, s STRING, f FLOAT, dt DATE) USING parquet;

-- @setup
INSERT INTO cwf_t VALUES (1, 'a', array(1, 2), 'x', 1.5, DATE'2020-01-01'), (2, 'a', NULL, NULL, 3.4028235E38, DATE'2020-01-02'), (3, 'b', array(3), 'y', NULL, NULL);

SELECT id, count(map(s, 1)) OVER (PARTITION BY g ORDER BY id) FROM cwf_t ORDER BY id;

SELECT id, count(map(s, 1)) OVER () FROM cwf_t ORDER BY id;

SELECT id, count(hash(slice(ai, 2, -1))) OVER (PARTITION BY g) FROM cwf_t ORDER BY id;

SELECT id, count(array(slice(ai, 2, -1))) OVER (PARTITION BY g) FROM cwf_t ORDER BY id;

SELECT id, count(slice(ai, 2, -1)) OVER (PARTITION BY g) FROM cwf_t ORDER BY id;

SELECT id, count(cardinality(slice(ai, 2, -1))) OVER (PARTITION BY g ORDER BY dt, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM cwf_t ORDER BY id;

WITH c AS (SELECT * FROM cwf_t) SELECT id, count(map(s, 1)) OVER () FROM c ORDER BY id;

WITH c AS (SELECT * FROM VALUES (1, 'a'), (2, NULL) AS v(id, s)) SELECT id, count(map(s, 1)) OVER () FROM c ORDER BY id;

SELECT id, count(map(s, 1)) OVER () FROM VALUES (1, 'a'), (2, NULL) AS v(id, s) ORDER BY id;

SELECT min(CAST(f AS SMALLINT) div 0) FILTER (WHERE CAST(NULL AS BOOLEAN)) FROM cwf_t;

SELECT min(CAST(f AS SMALLINT)) FILTER (WHERE false) FROM cwf_t;

SELECT min(CAST(f AS SMALLINT) div 0) FILTER (WHERE false), count(*) FROM cwf_t;

SELECT g, min(CAST(f AS SMALLINT) div 0) FILTER (WHERE 1 = 2) FROM cwf_t GROUP BY g ORDER BY g;

SELECT count(1 div 0) FILTER (WHERE false) FROM cwf_t;

SELECT id FROM cwf_t WHERE (instr('abc', CAST(map(g, 3L) AS STRING)) IS NOT NULL) OR id > 6 ORDER BY id;

SELECT id, instr('abc', CAST(map(s, 3L) AS STRING)) IS NULL, locate('a', CAST(map(s, 3L) AS STRING)) IS NULL FROM cwf_t ORDER BY id;

SELECT id, locate('a', CAST(map(s, 3L) AS STRING), 2) IS NULL FROM cwf_t ORDER BY id;

SELECT id, instr(s, 'x') IS NULL, locate('x', s) IS NULL FROM cwf_t ORDER BY id;
