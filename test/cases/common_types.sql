-- Common types of set operations, VALUES, IN (subquery), JOIN USING keys, CASE / coalesce, and boolean contexts
-- (plan workstream C: the open causes of types-open-c4 / c5 / c11 / c14)

-- UNION / INTERSECT / EXCEPT: Spark widens each column (WidenSetOperationTypes); without a common type the query is
-- INCOMPATIBLE_COLUMN_TYPE at analysis
SELECT v FROM (SELECT true AS v UNION ALL SELECT X'4142' AS v);

SELECT v FROM (SELECT 1 AS v UNION ALL SELECT DATE'2024-01-01' AS v);

SELECT v FROM (SELECT array(1) AS v UNION SELECT 1 AS v);

SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2.5D UNION ALL SELECT true);

SELECT v FROM (SELECT 1 AS v INTERSECT SELECT true AS v);

SELECT v FROM (SELECT DATE'2024-01-01' AS v EXCEPT SELECT 1 AS v);

SELECT v, w FROM (SELECT 1 AS v, 'a' AS w UNION ALL SELECT 2, true);

-- a string with a number or a date is a string (string promotion), rendered as Spark renders the value
SELECT typeof(v), v FROM (SELECT 1 AS v UNION ALL SELECT 'abc' AS v) ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT 1.0E10D AS v) ORDER BY v;

SELECT typeof(v), v FROM (SELECT x AS v FROM VALUES ('x') t(x) UNION SELECT DATE'2024-01-01') ORDER BY v;

SELECT typeof(v), v FROM (SELECT CAST(2.5 AS DECIMAL(5,2)) AS v UNION ALL SELECT x FROM VALUES ('1') t(x)) ORDER BY v;

-- types equal up to struct field names: the first input's names
SELECT typeof(v) FROM (SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('x', 2) AS v) LIMIT 1;

SELECT typeof(v), v FROM (SELECT CAST(1 AS TINYINT) AS v UNION ALL SELECT CAST(2 AS BIGINT) AS v) ORDER BY v;

-- VALUES: no string promotion (INVALID_INLINE_TABLE)
SELECT * FROM VALUES (1), ('a') AS t(x);

SELECT * FROM VALUES ('2024-01-01'), (DATE'2024-01-02') AS t(x);

SELECT * FROM VALUES (1), (true) AS t(x);

SELECT typeof(x), x FROM VALUES (1), (2.5D), (NULL) AS t(x) ORDER BY x;

-- IN (subquery): a string and a number compare as strings (findWiderTypeForTwo)
SELECT CAST(1 AS INT) IN (SELECT x FROM VALUES ('abc') AS t(x));

SELECT 1.5D IN (SELECT x FROM VALUES ('1.5') AS t(x)), 1 IN (SELECT x FROM VALUES ('1.0') AS t(x));

SELECT 'abc' IN (SELECT x FROM VALUES (1) AS t(x)), '1' IN (SELECT x FROM VALUES (1) AS t(x));

SELECT DATE'2024-02-29' IN (SELECT x FROM VALUES ('2024-02-29') AS t(x));

SELECT true IN (SELECT x FROM VALUES (1) AS t(x));

-- JOIN USING / NATURAL JOIN keys compare like Spark's = (a string key that does not convert is NULL)
SELECT typeof(k), k FROM VALUES (CAST(1 AS INT)) AS l(k) JOIN VALUES ('2024-01-01') AS r(k) USING (k);

SELECT typeof(k), k FROM VALUES (1), (2) AS l(k) JOIN VALUES ('1'), ('x') AS r(k) USING (k);

SELECT * FROM VALUES ('2.50') AS l(k) NATURAL JOIN VALUES (CAST(2.5 AS DECIMAL(5,2))) AS r(k);

SELECT * FROM VALUES (true) AS l(k) NATURAL JOIN VALUES (1) AS r(k);

SELECT k FROM VALUES (CAST(1 AS INT)) AS l(k) JOIN VALUES (DATE'2024-01-01') AS r(k) USING (k);

SELECT k FROM VALUES (X'31') AS l(k) LEFT JOIN VALUES (1) AS r(k) USING (k);

-- CASE / coalesce / nvl2 / IN lists: findWiderCommonType (the types with a string first)
SELECT typeof(CASE WHEN true THEN 1 WHEN false THEN DATE'2024-01-01' ELSE '1' END);

SELECT typeof(coalesce(CAST(1 AS DECIMAL(5,2)), TIMESTAMP'2024-01-01 00:00:00', '1'));

SELECT typeof(CASE WHEN true THEN true ELSE 'abc' END);

SELECT typeof(CASE WHEN true THEN '1' WHEN false THEN 1 ELSE true END);

SELECT typeof(CASE WHEN true THEN named_struct('a', 1) ELSE named_struct('x', 1) END);

SELECT typeof(nvl2(1, 1, 'abc')), nvl2(1, 1, 'abc'), typeof(nvl2(NULL, 1.5F, CAST(2 AS DECIMAL(5,2))));

SELECT true IN ('abc', 'abc');

SELECT named_struct('a', 1) IN (named_struct('x', 1), named_struct('a', 2));

SELECT greatest('abc', 1);

SELECT least(true, 1);

-- boolean contexts: WHERE / JOIN ON / FILTER / filter() reject a value that is not a boolean; HAVING casts it
SELECT 1 AS r FROM VALUES (1) AS t(x) WHERE CAST(1 AS TINYINT);

SELECT 1 AS r FROM VALUES (1) AS t(x) WHERE x + 0.5D;

SELECT a.x FROM VALUES (1) AS a(x) JOIN VALUES (1) AS b(y) ON 1.5D;

SELECT a.x FROM VALUES (1) AS a(x) JOIN VALUES (1) AS b(y) ON 'abc';

SELECT a.x FROM VALUES (1) AS a(x) LEFT JOIN VALUES (1) AS b(y) ON NULL;

SELECT count(*) FILTER (WHERE 'abc') FROM VALUES (1) AS t(x);

SELECT filter(array(1, 2), x -> CAST(1 AS TINYINT));

SELECT filter(array(1, 2, 3), x -> x > 1), filter(array(1, 2), x -> NULL);

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING 'abc';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING 'true';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING DATE'2024-02-29';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING TIMESTAMP'2024-02-29 10:30:00';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING CAST(2 AS SMALLINT);

-- sequence: the start and the stop have one type
SELECT sequence('1', 5);

-- FLOAT with DECIMAL is DOUBLE
SELECT typeof(v), v FROM (SELECT CAST(1.5 AS FLOAT) AS v UNION ALL SELECT CAST(2.5 AS DECIMAL(5,2)) AS v) ORDER BY v;

SELECT typeof(x), x FROM VALUES (CAST(1.5 AS FLOAT)), (CAST(2.5 AS DECIMAL(5,2))) AS t(x) ORDER BY x;

SELECT CAST(2.5 AS FLOAT) IN (SELECT x FROM VALUES (CAST(2.5 AS DECIMAL(5,2))) AS t(x));

-- join conditions that are not single comparisons (an equality with a boolean column, a non-equi comparison, an OR)
-- in every join type: DuckDB keeps them as conditions of the join, which the strict checks must leave alone

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) INNER JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND b.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) INNER JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) INNER JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k < b.k ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) INNER JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k OR a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) LEFT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND b.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) LEFT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) LEFT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k < b.k ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) LEFT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k OR a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) RIGHT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND b.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) RIGHT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) RIGHT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k < b.k ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) RIGHT JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k OR a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) FULL JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND b.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) FULL JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k AND a.b ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) FULL JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k < b.k ORDER BY 1, 2;

SELECT a.k, b.k FROM VALUES (1, true), (2, false), (NULL, true) AS a(k, b) FULL JOIN VALUES (1, true), (3, true), (2, NULL) AS b(k, b) ON a.k = b.k OR a.b ORDER BY 1, 2;
