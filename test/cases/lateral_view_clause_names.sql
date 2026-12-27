-- LATERAL VIEW's table name is not optional: a clause word after the generator is that name.

-- @setup
CREATE TABLE lv_c(a INT, r ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO lv_c VALUES (1, array(1,2));

SELECT a, e FROM lv_c LATERAL VIEW explode(r) distribute e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) distribute AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) cluster e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) cluster AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) sort e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) sort AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) order e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) order AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) group e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) group AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) having e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) having AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) where e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) where AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) limit e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) limit AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) window e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) window AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) union e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) union AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) lateral e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) lateral AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) join AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) on e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) on AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) using e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) using AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) cross e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) cross AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) left e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) left AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) inner e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) inner AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) natural e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) natural AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) pivot e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) pivot AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) tablesample e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) tablesample AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) as e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) as AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) outer e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) outer AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) full e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) full AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) from e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) from AS e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) select e;

SELECT a, e FROM lv_c LATERAL VIEW explode(r) select AS e;
