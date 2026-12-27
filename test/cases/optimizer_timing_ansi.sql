-- What Spark's optimizer decides before a row is read, under ANSI: constant subtrees that raise while planning, folded
-- comparisons and conditionals whose operands are never evaluated (ReorderAssociativeOperator, SimplifyConditionals,
-- PushFoldableIntoBranches, SimplifyBinaryComparison, OptimizeRand, NullPropagation). Live 3.5.10 goldens.
-- @config spark.sql.ansi.enabled=true

-- @setup
CREATE TABLE tt(id INT, vc STRING, g STRING, ai ARRAY<INT>, d DATE) USING parquet;

-- @setup
INSERT INTO tt VALUES (1, 'a', 'x', array(1), DATE'2020-01-01'), (7, '5', NULL, array(2, 3), NULL), (8, NULL, 'y', NULL, DATE'2021-01-01');

-- @setup
CREATE TABLE tk(id INT, k INT, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO tk VALUES (NULL, 3, array(1)), (6, 4, array(1, 2, 3, 4, 5));

SELECT isnull(string(id + 2147483647)) FROM range(3);

SELECT id FROM (SELECT id, format_string('%d', CAST(vc AS INT)) y FROM tt) WHERE y IS NULL;

WITH c AS (SELECT id, format_string('%d', CAST(vc AS INT)) y FROM tt) SELECT id FROM c WHERE y IS NULL;

SELECT coalesce(upper(array(NULL)[5]), g) FROM tt;

SELECT (CASE WHEN id > 0 THEN array(NULL) END)[5] IS NULL FROM tt;

SELECT k FROM tk WHERE abs(id) = 6 AND (element_at(ai, 5) > 0 OR k = 3);

SELECT a.k FROM tk a CROSS JOIN tt b GROUP BY a.k, b.id, a.ai HAVING (a.k * 2 = b.id * 5 AND element_at(a.ai, 5) > 0) OR (a.k * 2 = b.id * 5 AND a.k = 7);

SELECT id FROM tt WHERE (decode(vc, 'x', CAST('q' AS INT), 0) > 0 AND NULL) OR id > 6;

SELECT id FROM tt WHERE (vc < 1.5 AND NULL) OR (split_part('a,b', ',', 0) = 'x' AND id > 0) OR id > 6;

SELECT id FROM tt WHERE id > 100 AND concat(vc, split_part('a,b', ',', 0)) <=> concat(vc, split_part('a,b', ',', 0));

SELECT filter(array(1, 2), x -> CAST(vc AS INT) > x AND NULL) FROM tt;

SELECT count_if(CAST(vc AS INT) > 0 AND NULL) FROM tt;

SELECT size(transform(array(1), x -> x div 0)) = size(transform(array(1), x -> x div 0)) FROM tt;

SELECT transform(array(id), x -> x div 0) = transform(array(id), x -> x div 0) FROM tt;

SELECT id FROM tt WHERE CAST(300 AS TINYINT) IS NULL;

SELECT id FROM tt WHERE make_date(2020, 13, 1) IS NOT NULL;

SELECT (array()[-1] = 'x') AS e FROM tt;

SELECT if(CAST(vc AS INT) > 0, 1, 2) div 0 FROM tt WHERE id = 8;

SELECT if(CAST(vc AS INT) > 0, '1', '2') * 0 FROM tt;

SELECT hex(if(CAST(vc AS INT) > 0, 'a', 'a')) FROM tt;

SELECT id FROM tt WHERE bit_length(if(CAST(vc AS INT) > 0, 'a', 'b')) = 8;

SELECT concat(if(CAST(vc AS INT) > 0, 'a', 'b'), CAST(NULL AS STRING)) FROM tt;

SELECT concat(CAST(NULL AS STRING), CAST(CAST(vc AS INT) AS STRING)) FROM tt;

SELECT concat(CAST(CAST(vc AS INT) AS STRING), CAST(NULL AS STRING)) FROM tt;

SELECT count(x) FROM VALUES (coalesce(NULL, array(1)[4])), (2) t(x);

SELECT count(x[7] > 0) FROM VALUES (if(1 = 1, array(1), array(3))) t(x);

SELECT if(EXISTS(SELECT 1 FROM tt WHERE id > 50), -0.0D, 0.0D) FROM tt;

SELECT if(exists(array(1), x -> x > 5), -0.0D, 0.0D) FROM tt;

SELECT if(id > 0 AND input_file_name() = '', -0.0D, 0.0D) FROM range(2);

SELECT if(c, rand(1) > 2, false) FROM VALUES (true) t(c);

SELECT id FROM tt WHERE if(id > 2, rand(1) > 2, false);

SELECT CAST(id AS INT) * 2147483647 * 3 <=> CAST(id AS INT) * 2147483647 * 3 FROM range(2);

SELECT if(rand() > 2, id div 0, id div 0) <=> id div 0 FROM tt;

SELECT id FROM tt WHERE id > 10 AND if(true, map(CAST(NULL AS STRING), 1)['a'] = 1, false);

SELECT transform(ai, x -> map(CAST(NULL AS STRING), 1)['a']) FROM tt WHERE id > 100;

SELECT map(CAST(NULL AS STRING), 1)[CAST(NULL AS STRING)] FROM tt;

SELECT map(1, 2, 1, 3, NULL, 4)[1];

SELECT sqrt(map(CAST(NULL AS STRING), 1)['a']) FROM tt WHERE id > 100;

SELECT id FROM tt WHERE NULL AND (vc = split_part('a,b', ',', 0)) OR id > 6;

SELECT id FROM tt WHERE false AND id > 0 AND split_part('a,b', ',', 0) = 'a';

SELECT id FROM tt WHERE id > 0 AND false AND split_part('a,b', ',', 0) = 'a';

SELECT id FROM tt WHERE id > 0 AND (false AND split_part('a,b', ',', 0) = 'a');

SELECT right(vc, CAST(vc AS INT)) FROM tt WHERE id = 8;

SELECT CAST(if(CAST(vc AS INT) > 0, 1.5D, 2.5D) AS INT) IS NULL FROM tt;

SELECT decode(id, 1, -1.0D, 1.0D) * 0.0D FROM tt;

SELECT array_distinct(if(CAST(vc AS INT) > 0, array(1), array(1))) FROM tt;

SELECT id * 2147483647 * 3 FROM tt WHERE id > 100;

SELECT id + 2147483647 + -100 FROM tt;

SELECT id + 2147483647 + 1 FROM tt WHERE id > 100;

SELECT 2147483647 + id + 1 - 5 FROM tt WHERE id > 100;

SELECT (id - 7) * 2147483647 * 3 FROM tt WHERE id = 7;

SELECT 1 + id + 2147483647 FROM tt WHERE id > 100;

SELECT id FROM tt WHERE to_number('x', '999') IS NOT NULL;

SELECT id FROM tt WHERE map_from_arrays(array(1, 1), array(1, 2)) IS NOT NULL;

SELECT id FROM tt WHERE map_concat(map(1, 1), map(1, 2)) IS NOT NULL;

SELECT id FROM tt WHERE make_timestamp(2020, 13, 1, 0, 0, 0) IS NOT NULL;

SELECT id FROM tt WHERE unix_timestamp('x') IS NOT NULL;

SELECT id FROM tt WHERE to_timestamp('x') IS NOT NULL;

SELECT id FROM tt WHERE to_date('x') IS NOT NULL;

SELECT id FROM tt WHERE to_date('x', 'yyyy') IS NOT NULL;

SELECT id FROM tt WHERE make_interval(2147483647, 2147483647) IS NOT NULL;

SELECT id FROM tt WHERE CAST(vc AS INT) IS NOT NULL AND id = 7;

SELECT id FROM tt WHERE rand() < 2;

SELECT id FROM tt WHERE if(rand() >= 0, id, id div 0) = 1;

SELECT id FROM tt WHERE CAST(id * 1000 AS TINYINT) IS NOT NULL;

SELECT count(CAST(id * 1000 AS TINYINT)) FROM VALUES (1), (2) t(id);

SELECT CAST(300 AS TINYINT) IS NULL FROM tt;

SELECT decode(id, 1, 0.0D, -0.0D) FROM tt;

SELECT decode(id, 1, 'a', 'a') = 'a' FROM tt;

SELECT decode(CAST(vc AS INT), 1, 'a', 'a') = 'a' FROM tt;

SELECT CASE WHEN CAST(vc AS INT) > 1 THEN 'a' ELSE 'a' END = 'a' FROM tt;

SELECT decode(CAST(vc AS INT), 1, 'a') FROM tt WHERE id = 100;

SELECT count(decode(id, 1, id div 0, 5) * 0) FROM tt;

-- @setup
CREATE TABLE tv(id INT, vc STRING, g STRING) USING parquet;

-- @setup
INSERT INTO tv VALUES (1, 'a', 'x'), (7, '5', NULL);

SELECT id FROM tv WHERE id > 100 AND split_part('a,b', ',', 0) = 'a';

SELECT id FROM tv WHERE false AND split_part('a,b', ',', 0) = 'a';

SELECT id FROM tv WHERE false AND id > 0 AND split_part('a,b', ',', 0) = 'a';

SELECT id FROM tv WHERE false AND id > 0 AND 1 / 0 > 1;

SELECT id FROM tv WHERE id > 0 AND false AND 1 / 0 > 1;

SELECT id FROM tv WHERE NULL AND id > 0 AND 1 / 0 > 1;

SELECT id FROM tv WHERE (NULL AND 1 / 0 > 1) OR id > 6;

SELECT id FROM tv WHERE (NULL AND vc = split_part('a,b', ',', 0)) OR id > 6;

SELECT id FROM tv WHERE (NULL AND vc = string(1 / 0)) OR id > 6;

SELECT id FROM tv WHERE id > 100 AND concat(vc, string(1 / 0)) <=> concat(vc, string(1 / 0));

SELECT id FROM tv WHERE id > 100 AND split_part(vc, ',', 1 div 0) <=> split_part(vc, ',', 1 div 0);

SELECT id FROM tv WHERE id > 100 AND split_part(vc, ',', 0) <=> split_part(vc, ',', 0);

SELECT id FROM tv WHERE false AND id > 0 AND CAST('x' AS INT) = 1;

SELECT false AND id > 0 AND 1 / 0 > 1 FROM tv;

SELECT id > 0 AND false AND split_part('a,b', ',', 0) = 'a' FROM tv;

SELECT (CASE WHEN id > 0 THEN array(NULL) END)[5] FROM tv;

SELECT (CASE WHEN id > 0 THEN array(1) END)[5] IS NULL FROM tv;

SELECT (CASE WHEN id > 0 THEN array(CAST(NULL AS INT)) END)[5] IS NULL FROM tv;

SELECT element_at(CASE WHEN id > 0 THEN array(NULL) END, 5) IS NULL FROM tv;

SELECT isnull(CAST(if(CAST(vc AS INT) > 0, 1.5D, 2.5D) AS INT)) FROM tv;

SELECT isnull(CAST(if(CAST(vc AS INT) > 0, 1.5D, 2.5D) AS FLOAT)) FROM tv;

SELECT isnull(CAST(if(CAST(vc AS INT) > 0, 1, 2) AS SMALLINT)) FROM tv;

SELECT isnull(CAST(CAST(id AS DOUBLE) AS INT)) FROM tv;

SELECT isnull(CAST(if(CAST(vc AS INT) > 0, 1.5D, id) AS INT)) FROM tv;

SELECT CAST(if(CAST(vc AS INT) > 0, 1.5D, 1.5D) AS INT) FROM tv;

SELECT CAST(if(CAST(vc AS INT) > 0, 1.5D, 1.7D) AS INT) FROM tv;

SELECT if(rand() > 2, id, 5) FROM tv WHERE id = 7;

SELECT id div 0 <=> if(rand() > 2, 1, id div 0) FROM tv;

SELECT id FROM tv WHERE rand() >= 0 OR id div 0 = 1;

SELECT id FROM tv WHERE rand() < 0 AND id div 0 = 1;

SELECT split_part(vc, ',', 1 div 0) FROM tv;

SELECT split_part(vc, ',', 1.5D / 0) FROM tv;

SELECT split_part(vc, ',', 3000000000) FROM tv;

SELECT split_part(vc, ',', bigint('x')) FROM tv;

SELECT split_part(vc, ',', 1e10D) FROM tv;

SELECT map(1, 2, 1, 3, NULL, 4) FROM tv;

SELECT map(1, 2, NULL, 4, 1, 3)[1] FROM tv;

SELECT decode(id, 1, 'x', NULL) FROM tv;

SELECT CASE WHEN id <=> 1 THEN 'x' END FROM tv;

SELECT if(rand() >= 1, id div 0, id) FROM tv;

SELECT id FROM tv WHERE rand() > 1 OR id = 7;
