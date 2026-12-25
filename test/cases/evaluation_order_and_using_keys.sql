-- @matrix spark.sql.ansi.enabled=false,true
-- arguments Spark never evaluates (NULL left operands, decided conjunctions, IN lists, pushed branches), repeated USING
-- and NATURAL keys, struct columns of an enclosing query, arr.f beside table functions, TABLE(t) as an argument

-- @setup
CREATE TABLE ct (id INT, k INT, i INT, si SMALLINT, ti TINYINT, bi BIGINT, d DOUBLE, s STRING, g STRING, b BOOLEAN, dt DATE, tn TIMESTAMP_NTZ, ai ARRAY<INT>, ast ARRAY<STRING>, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO ct VALUES (1, 1, 1, 1, 1, 10, 1.5D, 'a', 'x', true, DATE'2020-01-01', TIMESTAMP_NTZ'2020-01-01 00:00:00', array(1, 2), array('a'), named_struct('a', 1, 'b', 'q')), (2, NULL, -2147483648, NULL, -128, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, array(), NULL), (3, 5, 0, 3, 3, NULL, 2.5D, 'c', '7', false, DATE'2021-05-05', TIMESTAMP_NTZ'2021-05-05 01:02:03', array(3), NULL, named_struct('a', 3, 'b', NULL));

-- @setup
CREATE TABLE cu (id INT, k INT, u STRING) USING parquet;

-- @setup
INSERT INTO cu VALUES (1, 1, 'u1'), (3, 5, 'u3');

-- @setup
CREATE TABLE cv (id INT, k INT, w STRING) USING parquet;

-- @setup
INSERT INTO cv VALUES (1, 2, 'w1'), (3, 5, 'w3');

SELECT id, right(CAST(CAST(equal_null(id, 1) AS STRING) AS INT), 0) FROM ct;

SELECT id, right(CAST(CAST(id <=> 1 AS STRING) AS INT), -1) FROM ct;

SELECT endswith(CAST(NULL AS STRING), regexp_extract(s, 'a', 3)) FROM ct;

SELECT endswith(nullif(s, s), regexp_extract('a', 'a', 3 + id)) FROM ct;

SELECT array_remove(nullif(ast, ast), regexp_extract(s, 'a', 3)) FROM ct;

SELECT startswith(nullif(s, s), regexp_extract(s, 'a', 3)), contains(nullif(s, s), regexp_extract(s, 'a', 3)) FROM ct;

SELECT ~array()[2] FROM ct;

SELECT concat(array(NULL)[3], s) FROM ct;

SELECT array_union(CASE WHEN -i > 0 THEN ai ELSE ai END, array(1)) FROM ct;

SELECT array_union(ai, if(-i > 0, ai, ai)), array_except(CASE WHEN -i > 0 THEN ai ELSE ai END, ai) FROM ct;

SELECT count(map(NULL, id)) FROM ct;

SELECT count(map(CAST(NULL AS INT), id)), count(map(k, id)) FROM ct;

SELECT count(CASE WHEN b THEN map(CAST(array(NULL)[3] AS INT), id) ELSE map(id, id) END) FROM ct;

SELECT count(if(b, map(k, id), map(id, id))) FROM ct;

SELECT sequence(NULL, NULL);

SELECT sequence(NULL, 1), sequence(1, NULL);

SELECT id, CAST(s AS TINYINT) IN (1000, NULL) FROM ct;

SELECT id, CAST(s AS TINYINT) IN (1000, 5000) FROM ct;

SELECT id, CAST(s AS TINYINT) = 1000 FROM ct;

SELECT id, CASE i / (id - 1) WHEN NULL THEN 1 ELSE 2 END FROM ct;

SELECT id, CASE i / (id - 1) WHEN nullif(k, k) THEN 1 ELSE 2 END FROM ct;

SELECT id, power(nullif(d, d), mod(id, 0)) || tn FROM ct;

SELECT id, power(nullif(d, d), mod(id, 0)) FROM ct;

SELECT id, string(CAST(CAST(equal_null(id, 1) AS STRING) AS INT)) IS NULL FROM ct;

SELECT id FROM ct WHERE isnull(string(-i + 0 * CAST(equal_null(id, 1) AS INT)));

SELECT id, 'x' <=> nullif('x', if(ast[0] = 'a', 'x', 'y')) FROM ct;

SELECT id, 'z' <=> if(ast[0] = 'a', NULL, 'lit') FROM ct;

SELECT id, u, w FROM ct JOIN cu USING (id) JOIN cv USING (id);

SELECT * FROM cu JOIN cv USING (id) JOIN ct USING (k);

SELECT cu.k, cv.k, ct.k, ct.id FROM cu JOIN cv USING (id) JOIN ct USING (k);

SELECT k FROM cu JOIN cv USING (id) JOIN ct USING (k);

SELECT ct.id FROM cu JOIN cv ON cu.id = cv.id JOIN ct USING (id);

SELECT * FROM cu JOIN cv ON cu.id = cv.id JOIN ct USING (id);

SELECT * FROM cu LEFT JOIN cv ON cu.k = cv.k LEFT JOIN ct USING (k);

SELECT * FROM cu CROSS JOIN cv FULL JOIN ct USING (id, k);

SELECT * FROM cu JOIN cv ON cu.id = cv.id NATURAL JOIN ct;

SELECT upper(TABLE(ct));

SELECT size(TABLE(ct)) FROM ct;

SELECT id, x FROM ct, LATERAL explode(array(st)) AS t(x);

SELECT id, sa.a FROM (SELECT id, array(st) AS sa FROM ct), range(1);

SELECT id, sa.a, e FROM (SELECT id, array(st) AS sa, ai FROM ct) LATERAL VIEW explode(ai) t AS e;

SELECT id, sa.a FROM (SELECT id, array(st) AS sa FROM ct), LATERAL explode(sa) AS t(z);

SELECT id, (SELECT st.a) FROM ct;

SELECT id, (SELECT ct.st.a + 1) FROM ct;

SELECT id, (SELECT st.a + max(k) FROM cu) FROM ct;

SELECT id FROM ct WHERE id > 0 AND (false AND CAST('a' AS INT) = 1);

SELECT id FROM ct WHERE id > 0 AND (false AND map(CAST(NULL AS INT), 1)[1] = 1);

SELECT id FROM ct WHERE id > 5 OR (true OR CAST('a' AS INT) = 1);

SELECT id FROM ct WHERE id > 0 AND false AND CAST('a' AS INT) = 1;

SELECT id, contains(CASE WHEN slice(array(1, 2, 3), id - 1, 2)[0] = 1 THEN 'false' END, 'a,b0') FROM ct WHERE contains(CASE WHEN slice(array(1, 2, 3), id - 1, 2)[0] = 1 THEN 'false' END, 'a,b0');

SELECT ct.id, size(map(ct.k, 2)), if(NULL, ct.st.a, ct.bi) FROM ct JOIN cu ON ct.id = cu.id;

SELECT id, x FROM (SELECT id, (SELECT max(k) FROM cu WHERE id > 100) AS n, ai FROM ct), LATERAL (SELECT array_insert(array_insert(ai, 1, n), 2, n) AS x);

SELECT coalesce((SELECT max(k) FROM cu WHERE id > 100), 1), array_insert(array_insert(ai, 0, 1), 1, 1) FROM ct WHERE id > 100;
