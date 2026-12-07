-- @strict_error_class
-- Spark's type coercion outside function arguments (TypeCoercion / DecimalPrecision at v3.5.10, one rule set in
-- src/spark_type_coercion.cpp): set operations of structs that differ only in field names, decimal widening, boolean
-- operators, HAVING's cast, MAP orderability, nanvl, the binary array functions and IN (subquery)

-- UNION matches structs by position and keeps the first input's names (DataType.equalsStructurally)
SELECT v FROM (SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('x', 2) AS v) ORDER BY v.a;

SELECT v FROM (SELECT named_struct('a', 1, 'b', 'x') AS v UNION SELECT named_struct('x', 1, 'y', 'x') AS v);

SELECT v FROM (SELECT named_struct('a', 1, 'b', 'x') AS v UNION ALL SELECT named_struct('b', 2, 'a', 'y') AS v) ORDER BY v.a;

SELECT v FROM (SELECT array(named_struct('a', 1)) AS v UNION ALL SELECT array(named_struct('x', 2)) AS v) ORDER BY v[0].a;

SELECT v FROM (SELECT map('k', named_struct('a', 1)) AS v UNION ALL SELECT map('k', named_struct('x', 2)) AS v);

SELECT v FROM (SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('x', 2) UNION ALL SELECT named_struct('y', 3)) ORDER BY v.a;

SELECT c, v FROM (SELECT 1 AS c, named_struct('a', 1) AS v UNION ALL SELECT 2, named_struct('x', 2)) ORDER BY c;

-- names and field types differ: no common type (INCOMPATIBLE_COLUMN_TYPE)
SELECT v FROM (SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('x', 1.5D) AS v);

-- names equal case-insensitively: the field types widen
SELECT v FROM (SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('A', 2L) AS v) ORDER BY v.a;

-- INTERSECT / EXCEPT require equal names (findWiderTypeForTwo)
SELECT named_struct('a', 1) AS v INTERSECT SELECT named_struct('x', 1);

SELECT named_struct('a', 1) AS v EXCEPT SELECT named_struct('x', 1);

SELECT named_struct('a', 1) AS v INTERSECT SELECT named_struct('A', 1);

-- IN compares structs by position
SELECT named_struct('a', 1) IN (named_struct('x', 1)), named_struct('a', 1) IN (named_struct('x', 2));

-- DecimalPrecision.widerDecimalType keeps the fraction digits beyond precision 38
SELECT typeof(v), v FROM (SELECT CAST(1.5 AS DECIMAL(38,18)) AS v UNION ALL SELECT CAST(1 AS DECIMAL(38,0)) AS v) ORDER BY v;

SELECT typeof(v), v FROM (SELECT CAST(1 AS DECIMAL(30,0)) AS v UNION ALL SELECT CAST(1.25 AS DECIMAL(20,10)) AS v) ORDER BY v;

SELECT typeof(coalesce(CAST(1 AS DECIMAL(38,0)), CAST(1.5 AS DECIMAL(38,18)))), coalesce(CAST(1 AS DECIMAL(38,0)), CAST(1.5 AS DECIMAL(38,18)));

SELECT typeof(v) FROM VALUES (CAST(1 AS DECIMAL(38,0))), (CAST(1.5 AS DECIMAL(38,18))) AS t(v) LIMIT 1;

-- AND / OR / NOT: no implicit cast of a non-boolean (only an untyped NULL)
SELECT CAST(1 AS TINYINT) AND true;

SELECT 1 OR false;

SELECT 'true' AND true;

SELECT NOT 1;

SELECT NOT 'abc';

SELECT NOT X'41';

SELECT NULL AND true, NULL OR false, NOT NULL;

SELECT (1 = 1) AND (2 > 1), NOT (1 = 2);

-- HAVING casts a non-predicate condition to BOOLEAN with an explicit cast (AstBuilder.withHavingClause)
SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING X'4142';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING array(1, 2);

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING named_struct('a', true);

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING 1;

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING 'true';

-- MAP is not orderable: ORDER BY, GROUP BY, DISTINCT, UNION, INTERSECT, EXCEPT, IN (also nested); UNION ALL is
SELECT m FROM VALUES (map('a', 1)) AS t(m) ORDER BY m;

SELECT m, count(*) FROM VALUES (map('a', 1)) AS t(m) GROUP BY m;

SELECT DISTINCT m FROM VALUES (map('a', 1)) AS t(m);

SELECT m FROM (SELECT map('a', 1) AS m UNION SELECT map('a', 2) AS m);

SELECT size(m) FROM (SELECT map('a', 1) AS m UNION ALL SELECT map('a', 2) AS m) ORDER BY 1;

SELECT map('a', 1) AS m INTERSECT SELECT map('a', 1);

SELECT map('a', 1) AS m EXCEPT SELECT map('b', 1);

SELECT map('a', 1) IN (map('a', 1));

SELECT a FROM VALUES (array(map('a', 1))) AS t(a) ORDER BY a;

SELECT s, count(*) FROM VALUES (named_struct('m', map('a', 1))) AS t(s) GROUP BY s;

SELECT DISTINCT a FROM VALUES (array(map('a', 1))) AS t(a);

SELECT x, row_number() OVER (ORDER BY m) FROM VALUES (1, map('a', 1)) AS t(x, m);

-- the lowest operator is checked first: the DISTINCT of a UNION before its ORDER BY
SELECT m FROM (SELECT map('a', 1) AS m UNION SELECT map('a', 2) AS m) ORDER BY m;

SELECT m FROM (SELECT map('a', 1) AS m UNION ALL SELECT map('a', 2) AS m) ORDER BY m;

-- nanvl: TypeCollection(DoubleType, FloatType); numbers and strings convert, a float pair stays FLOAT
SELECT typeof(nanvl(CAST(1.5 AS FLOAT), CAST(2.5 AS FLOAT))), nanvl(CAST(1.5 AS FLOAT), CAST(2.5 AS FLOAT));

SELECT typeof(nanvl(CAST('NaN' AS FLOAT), NULL)), nanvl(CAST('NaN' AS FLOAT), NULL);

SELECT typeof(nanvl(CAST(1 AS TINYINT), 2Y)), nanvl(CAST(1 AS TINYINT), 2Y);

SELECT typeof(nanvl(1.5BD, 2)), nanvl(1.5BD, 2);

SELECT typeof(nanvl('NaN', 1D)), nanvl('NaN', 1D), nanvl('abc', 1D);

SELECT typeof(nanvl(CAST('NaN' AS FLOAT), 1D)), nanvl(CAST('NaN' AS FLOAT), 1D);

SELECT nanvl(true, 1D);

SELECT nanvl(1D, DATE'2024-01-01');

SELECT nanvl(X'41', 1D);

SELECT nanvl(1D, array(1D));

-- array_union / array_intersect / array_except / arrays_overlap: TypeCoercion.findTightestCommonType of the elements
SELECT typeof(array_union(array(CAST(1 AS TINYINT)), array(CAST(1.5 AS DECIMAL(5,2))))), array_union(array(CAST(1 AS TINYINT)), array(CAST(1.5 AS DECIMAL(5,2))));

SELECT typeof(array_except(array(CAST(1 AS TINYINT)), array(CAST(1.5 AS FLOAT)))), array_except(array(CAST(1 AS TINYINT)), array(CAST(1.5 AS FLOAT)));

SELECT typeof(array_intersect(array(1, 2), array(2L))), array_intersect(array(1, 2), array(2L));

SELECT typeof(arrays_overlap(array(DATE'2024-01-01'), array(TIMESTAMP'2024-01-01 00:00:00'))), arrays_overlap(array(DATE'2024-01-01'), array(TIMESTAMP'2024-01-01 00:00:00'));

SELECT array_union(array(CAST(1 AS SMALLINT)), array(CAST(1.5 AS DECIMAL(5,2))));

SELECT array_intersect(array(CAST(1.5 AS FLOAT)), array(CAST(1.5 AS DECIMAL(5,2))));

SELECT array_except(array(1), array('1'));

SELECT arrays_overlap(array(1), array(CAST(1 AS DECIMAL(10,2))));

SELECT typeof(array_union(array(array(1)), array(array(2L)))), array_union(array(array(1)), array(array(2L)));

-- IN (subquery): InConversion's findWiderTypeForTwo; a string has no common type with a boolean or binary data
SELECT 'abc' IN (SELECT x FROM VALUES (true) AS t(x));

SELECT 'abc' IN (SELECT x FROM VALUES (X'41') AS t(x));

SELECT 1 IN (SELECT x FROM VALUES (true) AS t(x));

SELECT '1' IN (SELECT x FROM VALUES (1) AS t(x)), 'abc' IN (SELECT x FROM VALUES (1) AS t(x)), 1 IN (SELECT x FROM VALUES ('1.0') AS t(x));

SELECT CAST(1 AS DECIMAL(5,2)) IN (SELECT x FROM VALUES (1) AS t(x));

-- a value with more integer digits than the common decimal holds: Spark's non-ANSI cast is NULL
SELECT CAST(1e20 AS DECIMAL(38,0)) = CAST(1.5 AS DECIMAL(38,18));

SELECT CAST(1e20 AS DECIMAL(38,0)) BETWEEN CAST(1.5 AS DECIMAL(38,18)) AND 2;

SELECT greatest(CAST(1e20 AS DECIMAL(38,0)), CAST(1.5 AS DECIMAL(38,18)));

SELECT v FROM (SELECT CAST(1e20 AS DECIMAL(38,0)) AS v UNION ALL SELECT CAST(1.5 AS DECIMAL(38,18))) ORDER BY v;

SELECT a.k FROM VALUES (CAST(1e20 AS DECIMAL(38,0))) AS a(k) JOIN VALUES (CAST(1.5 AS DECIMAL(38,18))) AS b(k) ON a.k = b.k;

SELECT CAST(1e20 AS DECIMAL(38,0)) IN (CAST(1.5 AS DECIMAL(38,18)), CAST(2 AS DECIMAL(38,0)));

SELECT coalesce(CAST(1e20 AS DECIMAL(38,0)), CAST(1.5 AS DECIMAL(38,18)));

-- struct inputs with TIMESTAMP_NTZ / interval fields, and chains of set operations
SELECT v FROM (SELECT named_struct('a', TIMESTAMP_NTZ'2024-01-01 00:00:00') AS v UNION ALL SELECT named_struct('b', TIMESTAMP_NTZ'2024-01-02 00:00:00')) ORDER BY v.a;

SELECT v FROM (SELECT named_struct('a', INTERVAL '1' DAY) AS v UNION ALL SELECT named_struct('b', INTERVAL '2' DAY)) ORDER BY v.a;

SELECT v FROM (SELECT named_struct('a', 1) AS v UNION SELECT named_struct('b', 2) UNION SELECT named_struct('c', 1)) ORDER BY v.a;

SELECT v FROM ((SELECT named_struct('a', 1) AS v UNION ALL SELECT named_struct('b', 2)) EXCEPT SELECT named_struct('a', 2)) ORDER BY v.a;

-- correlated IN (subquery)
SELECT y FROM VALUES (1) AS t(y) WHERE 'abc' IN (SELECT true WHERE y = 1);
