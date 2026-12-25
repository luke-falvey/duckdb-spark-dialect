-- @matrix spark.sql.ansi.enabled=false,true
-- array_insert, windows nested in window definitions under GROUP BY, names of grouped conjunctions and VOID arguments,
-- argument counts, INSERT BY NAME of nested structs

-- @setup
CREATE TABLE d4 USING parquet AS SELECT * FROM VALUES (1, 'a', named_struct('a', 1, 'b', 'x')), (2, '2', named_struct('a', 2, 'b', 'y')) AS t(id, s, st);

-- @setup
CREATE TABLE d5 USING parquet AS SELECT * FROM VALUES (1, 'a', true, array(1)), (2, '2', false, array(2,3)) AS t(id, s, b, arr);

SELECT upper('a', 'b');

SELECT id, k, sum(k) OVER (ORDER BY rank() OVER (ORDER BY id)) AS w FROM (SELECT id, 1 AS k FROM d4) t GROUP BY id, k;

SELECT id > 0 AND (false AND id > 1) FROM d4;

SELECT id > 5 OR (true OR id > 1) FROM d4;

SELECT id > 0 AND (false AND nope > 1) FROM d4;

SELECT id > 0 AND (false AND CAST('a' AS INT) = 1) FROM d4;

SELECT format_number(array()[2], 2) FROM d4;

SELECT - array()[2] FROM d4;

SELECT ~array(NULL)[0] FROM d4;

SELECT array()[2] + 1 FROM d4;

SELECT 1 FROM d4 WHERE TABLE(d4) = 1;

SELECT TABLE(d4) FROM d4;

SELECT id, TABLE(d4) FROM d4;

SELECT id, abs(1, TABLE(d4)) FROM d4;

SELECT * FROM explode(TABLE(d4));

SELECT array_insert(array(1,2,3), 1, 0), array_insert(array(1,2,3), 5, 0), array_insert(array(1,2,3), 3, 0), array_insert(array(1,2,3), 4, 0), array_insert(array(1,2,3), -1, 0), array_insert(array(1,2,3), -3, 0), array_insert(array(1,2,3), -4, 0), array_insert(array(1,2,3), -6, 0);

SELECT id, array_insert(array(id, NULL), id - 3, NULL), array_insert(array(s), id, 'q'), array_insert(array(), id, st) FROM d4;

SELECT array_insert(array(1), 0, id) FROM d4;

SELECT array_insert(array(1), id - 1, 2) FROM d4;

SELECT array_insert(array(1), 2147483647, 2) FROM d4;

SELECT array_insert(array(1), CAST(NULL AS INT), id), array_insert(CAST(NULL AS ARRAY<INT>), 0, id) FROM d4;

SELECT array_insert(array_insert(array_insert(array_insert(array(id), 1, 5), 1, 6), 2, id), -1, 9) FROM d4;

SELECT array_insert(array(1L), 1, 2), array_insert(array(1), 1, 2.5BD), array_insert(array('a'), 1, 'b') FROM d4;

SELECT nullif(d.*) FROM (SELECT id, 1 AS k FROM d4) d;

SELECT map(*) FROM (SELECT id FROM d4);

SELECT struct(id AS z, *) FROM (SELECT id FROM d4);

SELECT named_struct('a', *) FROM (SELECT id FROM d4);

SELECT array_remove(nullif(array(id), array(id)), raise_error('x')) FROM d4;

SELECT array_remove(array_remove(array_remove(array(id, 2), 1), 3), 2) FROM d4;

SELECT id FROM d4 WHERE id IN (1000000000000, NULL);

SELECT id, id IN (1000000000000, NULL), id IN (1000000000000, 1, NULL), id IN (1000000000000, 3) FROM d4;

SELECT id, id NOT IN (1000000000000, NULL) FROM d4;

SELECT to_json(st.*) FROM d4;

SELECT (SELECT st.a) + id, (SELECT d4.st.b) FROM d4;

SELECT id, (SELECT max(st.a) FROM (SELECT 1 AS q)) FROM d4;

SELECT id, (SELECT id + max(q) FROM (SELECT 1 AS q)) FROM d4;

SELECT upper(array()[2]), length(array(NULL)[0]), sqrt(array()[2]) FROM d5;

SELECT abs(array()[2]) FROM d5;

SELECT b AND (id > 0 AND id < 5) FROM d5;

SELECT b AND (id > 0 AND (id < 5 AND id < 4)) AND id < 9 FROM d5;

SELECT (b AND id > 0) AND (id < 5 AND id < 4) FROM d5;

SELECT b OR (id > 0 OR id BETWEEN 1 AND 2) OR s = 'a' FROM d5;

SELECT (b OR id > 1) AND (id < 5 OR id < 4) AND (b AND id = 1) FROM d5;

SELECT id > 0 AND id < 1 AND id < 2 AND id < 3 AND (id < 4 AND id < 5) FROM d5;

SELECT id > 0 AND (id = 1 OR id = 2 OR id = 3 OR (id = 4 OR id = 5)) FROM d5;

SELECT CASE WHEN b AND (id > 1 AND id > 2) THEN 1 END AND b FROM d5;

SELECT if(b AND (id > 1 AND id > 2), 1, 2) FROM d5;

SELECT NOT (b AND (id > 1 AND id > 2)) FROM d5;

SELECT count(map(NULL, id)) FROM d5 GROUP BY s;

SELECT count(map(NULL, id)) FROM d5 WHERE id > 5;

SELECT map(NULL, id) FROM d5 WHERE id > 5;

SELECT count(map(1, 2, NULL, id)) FROM d5;

SELECT map(1);

SELECT explode(arr), hash(*) FROM d5;

SELECT id, sum(id) OVER (ORDER BY row_number() OVER (ORDER BY id DESC)) AS w FROM d5 GROUP BY id ORDER BY id;

SELECT s, max(id), sum(max(id)) OVER (ORDER BY rank() OVER (ORDER BY max(id))) FROM d5 GROUP BY s ORDER BY s;

SELECT s, sum(1) OVER (ORDER BY rank() OVER (ORDER BY s)) FROM d5 GROUP BY 1 ORDER BY 1;

SELECT upper(s) AS u, sum(1) OVER (ORDER BY rank() OVER (ORDER BY upper(s))) AS w FROM d5 GROUP BY upper(s) ORDER BY u;

SELECT d5.s, sum(1) OVER (ORDER BY rank() OVER (ORDER BY d5.s)) AS w FROM d5 GROUP BY d5.s;

-- @setup
CREATE TABLE c2 (id INT, k INT, s STRING, m MAP<INT, INT>) USING parquet;

-- @setup
INSERT INTO c2 VALUES (1, 1, 'a', map(1, 2)), (2, NULL, 'b', NULL), (3, 5, 'c', map(3, 4));

SELECT (id AS n, k) FROM c2;

SELECT sequence(NULL, NULL, NULL);

SELECT sequence(NULL, 1, NULL);

CREATE TABLE c2t (n STRUCT<a: INT, b: STRING>, z INT) USING parquet;

INSERT INTO c2t BY NAME SELECT 1 AS z, named_struct('b', 'x', 'a', 7) AS n;

SELECT * FROM c2t;

DROP TABLE c2t;
