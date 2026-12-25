-- @matrix spark.sql.ansi.enabled=false,true
-- A conditional whose branches have equal canonicalized forms (k + 1 and 1 + k) never evaluates its condition; an ANSI
-- item out of range of a folded call raises in a branch, unlike the array constructor's; concat with a NULL argument

-- @setup
CREATE TABLE b4 (id INT, k INT, f DOUBLE, b BOOLEAN, s STRING, st STRUCT<k: INT, sa: ARRAY<STRUCT<k: INT>>>, sa ARRAY<STRUCT<k: INT, n: STRUCT<z: INT>>>) USING parquet;

-- @setup
INSERT INTO b4 VALUES (1, 1, 1.5D, true, 'a', named_struct('k', 7, 'sa', array(named_struct('k', 8))), array(named_struct('k', 1, 'n', named_struct('z', 2)))), (2, NULL, NULL, NULL, NULL, NULL, NULL), (3, 5, 2.5D, false, 'c', NULL, array(named_struct('k', 3, 'n', NULL), NULL));

-- @setup
CREATE TABLE b5 (id INT, v INT) USING parquet;

-- @setup
INSERT INTO b5 VALUES (1, 10), (3, 30);

-- @setup
CREATE TABLE bt (id INT, k INT, si INT, b BOOLEAN, s STRING, ai ARRAY<INT>, st STRUCT<a: INT>, sa ARRAY<STRUCT<k: INT, n: STRUCT<z: INT>>>) USING parquet;

-- @setup
INSERT INTO bt VALUES (1, 1, 2, true, 'a', array(1, 2), named_struct('a', 2147483647), array(named_struct('k', 1, 'n', named_struct('z', 2)))), (2, NULL, 0, false, NULL, NULL, NULL, NULL), (3, 5, 1, NULL, 'c', array(3), named_struct('a', 1), array());

-- @setup
CREATE TABLE b3 (id INT, k INT, ai ARRAY<INT>, f DOUBLE, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO b3 VALUES (1, 1, array(1, 2), 1.5D, true), (2, NULL, NULL, NULL, NULL), (3, 5, array(3), 2.5D, false);

SELECT id, if(1 / (id - 1) > 0, b AND k > 1, 1 < k AND b) FROM b4;

SELECT id, if(1 / (id - 1) > 0, f * 2 + id, id + 2 * f) FROM b4;

SELECT id, CASE WHEN 1 / (id - 1) > 0 THEN upper(concat(s, CAST(k + 1 AS STRING))) ELSE upper(concat(s, CAST(1 + k AS STRING))) END FROM b4;

SELECT id, if(1 / (id - 1) > 0, k - id, id - k) FROM b4;

SELECT id, if(1 / (id - 1) > 0, k * id + 1, k * 1 + id) FROM b4;

SELECT id, if(1 / (id - 1) > 0, k <=> 1, 1 <=> k) FROM b4;

SELECT id, if(1 / (id - 1) > 0, least(k, id, 3), least(3, least(id, k))) FROM b4;

SELECT id, if(1 / (id - 1) > 0, concat(s, 'a'), concat('a', s)) FROM b4;

SELECT id, if(1 / (id - 1) > 0, CAST(k AS DECIMAL(5,2)) + 1BD, 1BD + CAST(k AS DECIMAL(5,2))) FROM b4;

SELECT id, if(1 / (id - 1) > 0, CAST(k AS DECIMAL(5,2)) * 2BD, 2BD * CAST(k AS DECIMAL(5,2))) FROM b4;

SELECT id, if(1 / (id - 1) > 0, k IN (1, 2), k IN (2, 1)) FROM b4;

SELECT id, if(1 / (id - 1) > 0, NOT (k > 1), k <= 1) FROM b4;

SELECT id, if(1 / (id - 1) > 0, k ^ 1, 1 ^ k), if(1 / (id - 1) > 0, k | 1 | id, id | 1 | k) FROM b4;

SELECT id, if(id > 1 AND 1 / (id - 1) > 0, f + 0.1D + 0.7D, 0.7D + 0.1D + f) FROM b4;

SELECT id, CASE WHEN id > 1 AND 1 / (id - 1) > 0 THEN f + 0.1D + 0.7D ELSE 0.7D + 0.1D + f END FROM b4;

SELECT id, if(id = 1, reverse(array(1, 2))[5], 0) FROM b4;

SELECT id, if(id = 1, sort_array(array(1, 2))[5], 0) FROM b4;

SELECT id, if(id = 1, array_repeat(1, 2)[5], 0) FROM b4;

SELECT id, if(id = 1, map_keys(map(1, 2))[5], 0) FROM b4;

SELECT id, if(id = 1, concat(array(1), array(2))[5], 0) FROM b4;

SELECT id, if(id = 1, array_distinct(array(1, 1))[5], 0) FROM b4;

SELECT id, if(id = 1, slice(array(1, 2), 1, 1)[5], 0) FROM b4;

SELECT id, if(id = 1, CAST(array(1, 2) AS ARRAY<BIGINT>)[5], 0) FROM b4;

SELECT id, if(id = 1, flatten(array(array(1)))[5], 0) FROM b4;

SELECT id, if(id = 1, coalesce(array(1, 2), array(3))[5], 0) FROM b4;

SELECT id, nvl(split('a,b', ',')[5], 'n') FROM b4;

SELECT id, split('a,b', ',')[5] FROM b4 WHERE id > 5;

SELECT concat(array(raise_error(s)), CAST(NULL AS ARRAY<STRING>)) FROM b4;

SELECT concat(raise_error(s), NULL) FROM b4;

SELECT concat(array(rand()), CAST(NULL AS ARRAY<DOUBLE>)) FROM b4;

SELECT concat(NULL, raise_error(s)) FROM b4;

SELECT concat(ai, NULL) FROM bt;

SELECT concat(NULL, ai) FROM bt;

SELECT concat(NULL, NULL), concat(ai, array()) FROM bt;

SELECT concat(ai, CAST(NULL AS ARRAY<INT>)) FROM bt;

SELECT transform(array(1), v -> v.k);

SELECT filter(ai, v -> v.k > 1) FROM bt;

SELECT transform(sa, v -> v.q) FROM bt;

SELECT transform(ai, v -> v.k.z) FROM bt;

SELECT concat(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM bt;

SELECT concat(array_insert(ai, id, 0), CAST(NULL AS ARRAY<INT>)) FROM bt;

SELECT some(b AND x) FROM (SELECT b, id + st.a > 1 AS x FROM bt);

SELECT some(b AND x AND k > 1) FROM (SELECT b, k, id + st.a > 1 AS x FROM bt);

SELECT id, if(b, k + 1, 1 + k) FROM bt;

SELECT id, if(1 / (id - 1) > 0, k + 1, 1 + k) FROM bt;

SELECT id, if(id = 1, split('a,b', ',')[5], 'n') FROM bt;

SELECT id, CASE WHEN id > 1 THEN if(true, array(id), ai)[5] ELSE 0 END FROM bt;

SELECT id, if(id > 1, if(NULL, ai, array(id))[5], 0) FROM bt;

SELECT id, if(id > 1, nvl2(1, array(id), ai)[5], 0) FROM bt;

SELECT IDENTIFIER('b' || 't.id') FROM bt;

SELECT lag(NULL, 1, 0) OVER (ORDER BY id) FROM bt;

SELECT lag(NULL, 1, NULL) OVER (ORDER BY id), lead(NULL) OVER (ORDER BY id) FROM bt;

SELECT concat(array(1), NULL);

SELECT concat(NULL, array(1 div 0));

SELECT concat(array(1 div 0), NULL);

SELECT concat(array(), NULL), concat(NULL, NULL);

SELECT array(1) || NULL;

SELECT concat(ai, CAST(NULL AS ARRAY<INT>), NULL) FROM b3;

SELECT id, if(1 / (id - 1) > 0, k + 1, 1 + k) FROM b3;

SELECT id, CASE WHEN 1 / (id - 1) > 0 THEN k + 1 ELSE 1 + k END FROM b3;

SELECT id, if(1 / (id - 1) > 0, k * 2 + 1, 1 + 2 * k) FROM b3;

SELECT id, if(1 / (id - 1) > 0, k + id + 1, 1 + id + k) FROM b3;

SELECT id, if(1 / (id - 1) > 0, k - 1, 1 - k) FROM b3;

SELECT id, if(1 / (id - 1) > 0, k > 1, 1 < k) FROM b3;

SELECT id, if(1 / (id - 1) > 0, k = 1, 1 = k) FROM b3;

SELECT id, if(1 / (id - 1) > 0, b AND k > 1, k > 1 AND b) FROM b3;

SELECT id, if(1 / (id - 1) > 0, f + 1, 1 + f) FROM b3;

SELECT id, if(1 / (id - 1) > 0, greatest(k, id), greatest(id, k)) FROM b3;

SELECT id, if(1 / (id - 1) > 0, k & 3, 3 & k) FROM b3;

SELECT id, if(id = 1, split('a,b', ',')[5], 'n') FROM b3;

SELECT id, if(id = 1, sequence(1, 2)[5], 0) FROM b3;

SELECT id, if(id = 1, split('a,b', ',')[1], 'n') FROM b3;

SELECT id, if(id = 1, array(1, 2)[5], 0) FROM b3;

SELECT id, if(id = 9, split('a,b', ',')[5], 'n') FROM b3;

SELECT concat(array_insert(ai, 0, 0), CAST(NULL AS ARRAY<INT>)) FROM b3;

SELECT concat(slice(ai, 0, 1), CAST(NULL AS ARRAY<INT>)) FROM b3;

SELECT concat(CAST(NULL AS ARRAY<INT>), array_insert(ai, 0, 0)) FROM b3;
