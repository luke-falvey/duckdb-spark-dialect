-- @matrix spark.sql.ansi.enabled=false,true
-- FROM a JOIN b USING (k): b.k is checked against the join's output columns named b inside a lambda's body too, the
-- user's or the one array_insert over a nested set function binds its other arguments in (tables fuzz seed 409180)

-- @setup
CREATE TABLE ukl (id INT, k INT, b BOOLEAN, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO ukl VALUES (1, 1, true, array(1, 2)), (2, 2, false, NULL), (3, 3, NULL, array(3, NULL));

SELECT array_insert(array_union(b.ai, CAST(NULL AS ARRAY<INT>)), 2, CAST(b.k AS INT)) FROM ukl t JOIN ukl b USING (k);

SELECT array_insert(array_union(b.ai, array(b.id)), 2, b.k) FROM ukl t JOIN ukl b USING (k);

SELECT array_insert(array_union(c.ai, array(c.id)), 2, c.k) FROM ukl t JOIN ukl c USING (k);

SELECT b.k FROM ukl t JOIN ukl b USING (k);

SELECT transform(b.ai, x -> b.k) FROM ukl t JOIN ukl b USING (k);

SELECT transform(array(1), x -> transform(array(2), y -> x + y + b.k)) FROM ukl t JOIN ukl b USING (k);

SELECT count(*) FROM ukl t JOIN ukl b USING (k) WHERE exists(b.ai, x -> b.k IS NOT NULL);

SELECT transform(array(named_struct('k', 1)), b -> b.k) FROM ukl t JOIN ukl b USING (k);

SELECT transform(array(named_struct('k', 1)), b -> transform(array(1), y -> b.k + y)) FROM ukl t JOIN ukl b USING (k);

SELECT b.k, transform(array(1), y -> y + b.k) AS c FROM (SELECT 1 k, named_struct('k', 7) b) a JOIN (SELECT 1 k, 's' s) b USING (k);

SELECT array_insert(array_union(array(1), array(id)), 1, b.k) AS c FROM (SELECT 1 k, 3 id, named_struct('k', 7) b) a JOIN (SELECT 1 k, 's' s) b USING (k);

SELECT transform(array(1), x -> j.id) FROM (ukl t JOIN ukl b) j;

SELECT transform(array(1), x -> id) FROM (ukl t JOIN ukl b) j;

SELECT array_insert(array_union(array(1), array(2)), 1, j.id) FROM (ukl t JOIN ukl b) j;

SELECT count(transform(array(1), id -> id)) FROM (ukl t JOIN ukl b) j;

SELECT transform(array(1), x -> x + a) FROM (SELECT 1 AS a, 2 AS A);

SELECT transform(array(1), a -> a) FROM (SELECT 1 AS a, 2 AS A);

-- @set spark.sql.caseSensitive=true
SELECT transform(array(1), x -> x + a), transform(array(1), x -> x + A), transform(array(5), a -> a) FROM (SELECT 1 AS a, 2 AS A);

-- @set spark.sql.caseSensitive=true
SELECT transform(array(1), x -> x + a), transform(array(1), x -> x + A) FROM (SELECT 1 AS a) t1 JOIN (SELECT 2 AS A) t2;

-- @setup
DROP TABLE ukl;
