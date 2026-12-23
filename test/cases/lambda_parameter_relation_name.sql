-- @matrix spark.sql.ansi.enabled=false,true
-- A lambda parameter named as a relation of the FROM clause wins over it: b.k is the parameter's field (DuckDB reads
-- the relation's column), and over a column (id -> id.k)

-- @setup
CREATE TABLE lpr (id INT, k INT, st STRUCT<k: INT, n: STRUCT<z: INT>>, sa ARRAY<STRUCT<k: INT, n: STRUCT<z: INT>>>) USING parquet;

-- @setup
INSERT INTO lpr VALUES (1, 10, named_struct('k', 5, 'n', named_struct('z', 6)), array(named_struct('k', 7, 'n', named_struct('z', 8)), NULL)), (2, 20, NULL, array(named_struct('k', 9, 'n', NULL)));

SELECT id, transform(sa, b -> b.k) FROM lpr b;

SELECT id, transform(sa, lpr -> lpr.k + 1) FROM lpr;

SELECT id, transform(sa, B -> b.K) FROM lpr b;

SELECT id, transform(sa, b -> b.n.z) AS z, transform(sa, b -> struct(b.k)) FROM lpr b;

SELECT id, transform(sa, x -> x.k + b.k), transform(sa, b -> b), transform(sa, id -> id.k) FROM lpr b;

SELECT id, transform(array(1), y -> transform(sa, b -> b.k + y)), transform(sa, b -> transform(array(1), y -> b.k + y)) FROM lpr b;

SELECT id, aggregate(sa, 0, (acc, b) -> acc + coalesce(b.k, 0)), array_sort(transform(sa, b -> b.k), (b, t) -> b - t) FROM lpr b;

SELECT id, map_filter(map('a', st), (a, b) -> b.k > 4) IS NULL AS e, zip_with(sa, sa, (b, t) -> b.k + t.k) AS z FROM lpr b;

SELECT id FROM lpr b WHERE exists(sa, b -> b.k = 7);

SELECT id, size(filter(sa, b -> b.k > 7)) FROM lpr b ORDER BY size(filter(sa, b -> b.k > 7)), id;

SELECT size(filter(sa, b -> b.k > 7)), count(*) FROM lpr b GROUP BY size(filter(sa, b -> b.k > 7)) HAVING sum(size(filter(sa, b -> b.k > 7))) >= 0;

SELECT t.id, b.id FROM lpr t JOIN lpr b ON exists(t.sa, b -> b.k = 7) AND t.id = b.id;

SELECT id, (SELECT max(size(filter(c.sa, b -> b.k > 7))) FROM lpr c WHERE c.id = b.id) AS m FROM lpr b;

SELECT id, transform(sa, b -> b.nope) FROM lpr b;

-- @setup
DROP TABLE lpr;
