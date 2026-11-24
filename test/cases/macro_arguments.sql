-- Functions defined as macros that used a parameter several times (plan 0d / item 2): the nested argument was copied
-- into the expansion at each use, so planning took k^depth. locate(sub, s, pos) and exists / forall now evaluate
-- each argument once (spark_extras.cpp kernels); results pinned against Spark, incl. NULL and character positions.
-- @exact

-- ===== locate(sub, s, pos) / position(sub, s, pos) =====
SELECT locate('b', 'abcb', 3), locate('b', 'abcb', 1), locate('b', 'abcb', 5), locate('z', 'abc', 1), locate('bc', 'abcbc', 3);

SELECT locate('a', 'abc', 0), locate('a', 'abc', -1), locate('', 'abc', 4), locate('', 'abc', 9), locate('', 'abc', 0), locate('', '', 1);

SELECT locate(NULL, 'abc', NULL), locate('a', NULL, NULL), locate(NULL, 'abc', 1), locate('a', NULL, 1), locate('a', 'abc', NULL);

SELECT locate('é', 'aéé', 3), locate('é', 'ééé', 2), locate('ab', 'éab', 1), locate('b', '日本b', 3), locate('本', '日本b', 3);

SELECT locate(1, '21', 1), locate(true, 'xtrue', 1), locate('a', 'bab', 2.7), locate('a', 'bab', '2'), locate('b', 'abcb', 3L);

SELECT position('b', 'abcb', 3), position('a', 'bab', 2.7), position('a', 'abc', NULL), position(NULL, 'abc', NULL);

SELECT s, p, locate('b', s, p), position('b', s, p) FROM VALUES ('abcb', 1), ('abcb', 3), ('abcb', NULL), (NULL, 2), ('b', 0) AS t(s, p);

SELECT position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', position('a', 'abca', 1)))))))))))))))))))))))));

SELECT locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', locate('a', 'abca', 1)))))))))))))))))))))))));

-- ===== exists / forall =====
SELECT exists(array(1, 2), x -> x > 1), exists(array(1, 2), x -> x > 5), exists(array(1, NULL), x -> x > 5), exists(array(1, NULL), x -> x > 0);

SELECT exists(CAST(NULL AS ARRAY<INT>), x -> x > 1), exists(array(), x -> x > 1), exists(array(NULL), x -> x > 1);

-- @set spark.sql.legacy.followThreeValuedLogicInArrayExists=false
SELECT exists(array(1, NULL), x -> x > 5), exists(array(1, NULL), x -> x > 0), exists(CAST(NULL AS ARRAY<INT>), x -> x > 1);

SELECT forall(array(1, 2), x -> x > 0), forall(array(1, NULL), x -> x > 0), forall(array(1, NULL), x -> x > 5), forall(array(), x -> x > 0), forall(CAST(NULL AS ARRAY<INT>), x -> x > 0);

SELECT a, exists(a, x -> x > 1), forall(a, x -> x > 1) FROM VALUES (array(1, 2)), (array(2, 3)), (array(NULL, 2)), (array(NULL, 1)), (CAST(NULL AS ARRAY<INT>)) AS t(a);

SELECT exists(array(1), x -> x);

SELECT exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(exists(array(true), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x);

SELECT forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(forall(array(true), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x)), x -> x);

-- ===== levenshtein(a, b, threshold), nanvl, contains / startswith / endswith (plan item D: one use per parameter) =====
SELECT levenshtein('kitten', 'sitting', 2), levenshtein('kitten', 'sitting', 3), levenshtein('kitten', 'sitting', 4), levenshtein('', '', 0), levenshtein('abc', '', -1);

SELECT levenshtein(NULL, 'a', 1), levenshtein('a', NULL, 1), levenshtein('a', 'b', NULL), levenshtein('日本語', '日本', 1), levenshtein('kitten', 'sitting', '3');

SELECT a, b, t, levenshtein(a, b, t) FROM VALUES ('kitten', 'sitting', 2), ('kitten', 'sitting', 5), (NULL, 'x', 1), ('ab', 'ba', 1) AS v(a, b, t);

-- @xfail levenshtein-null-threshold Spark's interpreted eval reads a NULL threshold as 0 (-1 here, the golden: a local relation is evaluated without codegen); codegen and the NullIntolerant folding give NULL, like the dialect
SELECT a, b, t, levenshtein(a, b, t) FROM VALUES ('ab', 'ba', NULL), ('ab', 'ba', 1) AS v(a, b, t);

SELECT levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(levenshtein(string(1), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1)), 'b', 1);

SELECT nanvl(CAST('NaN' AS DOUBLE), 1), nanvl(2, 1), nanvl(NULL, 1), nanvl(CAST('NaN' AS DOUBLE), NULL), nanvl(CAST(NULL AS DOUBLE), CAST('NaN' AS DOUBLE));

SELECT nanvl(CAST('NaN' AS FLOAT), 1.5BD), nanvl(1.25BD, 2), nanvl('NaN', 3), nanvl(CAST('Infinity' AS DOUBLE), 0), typeof(nanvl(1, 2));

-- @set spark.sql.ansi.enabled=true
SELECT nanvl(2D, 1 / 0), nanvl(x, 1 / 0), nanvl(CAST('NaN' AS DOUBLE), x) FROM VALUES (1D), (NULL) AS t(x);

SELECT x, y, nanvl(x, y) FROM VALUES (CAST('NaN' AS DOUBLE), 1D), (2D, CAST('NaN' AS DOUBLE)), (NULL, 3D), (CAST('NaN' AS DOUBLE), NULL) AS t(x, y);

SELECT nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(nanvl(1.5, 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1), 1);

SELECT contains('Spark SQL', 'SQL'), contains('abc', ''), contains(NULL, 'a'), contains('abc', NULL), contains(123, 2), contains(x'616263', x'62');

SELECT startswith('Spark SQL', 'Spark'), startswith('abc', ''), startswith(NULL, 'a'), startswith('abc', NULL), startswith(123, 12), startswith(x'616263', x'61');

SELECT endswith('Spark SQL', 'SQL'), endswith('abc', ''), endswith(NULL, 'a'), endswith('abc', NULL), endswith(123, 23), endswith(x'616263', x'63');

SELECT s, p, contains(s, p), startswith(s, p), endswith(s, p) FROM VALUES ('abcab', 'ab'), ('abc', NULL), (NULL, 'a'), ('é日', '日') AS t(s, p);

SELECT contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains(contains('true', 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't');

SELECT startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith(startswith('true', 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't'), 't');

SELECT endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith(endswith('true', 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e'), 'e');
