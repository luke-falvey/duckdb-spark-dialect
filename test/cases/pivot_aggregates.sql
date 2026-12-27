-- PIVOT as Spark plans it: values that are equal once cast, any aggregate, expressions of several aggregates. Spark's
-- PivotFirst (every aggregate a number or BOOLEAN) gives NULL for a value without rows, a count too, and puts a repeated
-- value in its last column when that is within the number of different values; other types aggregate each column

-- @setup
CREATE VIEW pva AS SELECT * FROM VALUES (1, 2, 'x', 1.5D), (5, 3, 'y', 2.5D), (7, 2, 'x', NULL), (NULL, 3, 'x', 0.5D) AS t(a, b, g, d);

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (min(a) - max(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (sum(a) + 1 FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (count(*) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (count(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (count(DISTINCT a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (count_if(a > 1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (bool_or(a > 1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (every(a > 1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (first(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (first(a, true) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (last(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (any_value(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (collect_list(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (collect_set(b) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (array_agg(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (sort_array(collect_list(a)) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (concat_ws(',', collect_list(a)) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (size(collect_list(a)) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b, d FROM pva) PIVOT (max_by(a, d) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (approx_count_distinct(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (percentile(a, 0.5) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (median(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (mode(b) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (stddev(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b, d FROM pva) PIVOT (avg(d) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b, d FROM pva) PIVOT (sum(d) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (sum(DISTINCT a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (bit_or(a) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(CAST(a AS STRING)) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(struct(a)) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(named_struct('a', a)).a FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (sum(a) FILTER (WHERE a > 1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (count(1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b, d FROM pva) PIVOT (corr(a, d) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (sum(a * b) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (round(avg(a), 1) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (approx_percentile(a, 0.5) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(DATE '2024-01-01') FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (sum(CAST(a AS DECIMAL(10, 2))) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (string(max(a)) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (coalesce(max(a), 0) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) > 2 FOR b IN (2, 3, 4));

SELECT * FROM pva PIVOT (count(*) FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (count(*) AS n, max(a) AS m FOR b IN (2, 3 AS three));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (count(*) AS n, collect_list(a) AS l FOR b IN (2, 3, 4));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (max(a), collect_list(a) FOR b IN (2, 2 AS c, 3));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (max(a) FOR (b, g) IN ((2, 'x'), ('3', 'x') AS q, (3, 'z')));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (collect_list(a) FOR (b, g) IN ((2, 'x'), (2, 'x') AS q));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN ('2', '02'));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN ('2', '02', 3));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN (3, '2', '02'));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN ('2', 3, '02', 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN (2, 2 AS c, 3, 3 AS d, 3 AS e));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (count(*) FOR b IN (2, 2 AS c, 3, 4));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (collect_list(a) FOR b IN (2, 2 AS c, 3));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (max(string(a)) FOR b IN (2 AS w, 2 AS w));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) FOR b IN (null, null AS x, 3));

SELECT * FROM (SELECT a, b = 2 AS b FROM pva) PIVOT (max(a) FOR b IN ('true', 't', 'no', 'false'));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (a FOR b IN (2, 3));

SELECT * FROM (SELECT a, b FROM pva) PIVOT (max(a) + b FOR b IN (2, 3));

SELECT * FROM (SELECT a, b FROM pva WHERE false) PIVOT (max(a) FOR b IN (2, 3));

SELECT * FROM (SELECT a, b FROM pva WHERE false) PIVOT (collect_list(a) FOR b IN (2, 3));

SELECT * FROM (SELECT a, b, g FROM pva WHERE false) PIVOT (max(a) FOR b IN (2, 3));

SELECT p.g, p.`2` FROM (SELECT a, b, g FROM pva) PIVOT (max(a) FOR b IN (2, 3)) AS p WHERE p.`3` IS NOT NULL ORDER BY 1;

SELECT x, y, z FROM (SELECT a, b, g FROM pva) PIVOT (max(a) FOR b IN (2, 3)) AS p(x, y, z);

SELECT g, `2_m` + `3_m` FROM (SELECT a, b, g FROM pva) PIVOT (sum(a) AS m, count(*) AS n FOR b IN (2, 3));

SELECT * FROM pva t PIVOT (max(t.a) FOR t.b IN (2, 3));

SELECT * FROM (SELECT struct(a, b) AS s, g FROM pva) PIVOT (max(s.a) FOR g IN ('x', 'y'));

SELECT * FROM (SELECT struct(a, b) AS s, g FROM pva) PIVOT (max(g) FOR s IN (struct(1, 2), struct(5, 3) AS five));

SELECT * FROM (SELECT a, b, g FROM pva) PIVOT (max(a) FOR b IN (2)) p JOIN (SELECT a, b, g FROM pva) PIVOT (count(*) FOR b IN (2, 3)) q ON p.g = q.g;
SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN (('2', 'x'), (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((2, 'x') AS q, (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN (('2', 'x') AS q, (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((2L, 'x'), (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((2L, 'x') AS q, (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((2, 5) AS q, (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((2, 5), (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((null, 'x') AS q, (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((null, 'x'), (3,'x')));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR b IN ('2' AS q, 3));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR b IN (2L AS q, 3));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR b IN (null AS q, 3));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR b IN (DATE'2020-01-01' AS q, 3));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR b IN (2.0 AS q, 3));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR g IN ('x' AS q, 3));

SELECT * FROM VALUES (1,2,'x'),(5,3,'x') t(a,b,g) PIVOT (max(a) FOR (b, g) IN ((2.0, 'x'), (3,'x')));

