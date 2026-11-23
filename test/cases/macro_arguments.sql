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
