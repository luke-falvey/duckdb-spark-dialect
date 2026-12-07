-- @config spark.sql.ansi.enabled=true
-- ANSI mode (plan phase 3): AnsiTypeCoercion in set operations and IN subqueries, ANSI casts of the implicit
-- conversions it adds, and the run-time errors of casts. Rulings: live pyspark 3.5.10 (Spark expert, see the PR).

-- ===== set operations: findWiderTypeForString, then an ANSI cast =====

SELECT typeof(v), v FROM (SELECT '1' AS v UNION ALL SELECT 2) ORDER BY v;

SELECT typeof(v), v FROM (SELECT 2 AS v UNION ALL SELECT '1') ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT CAST(1 AS INT)) ORDER BY v;

SELECT typeof(v), v FROM (SELECT CAST(1 AS INT) AS v UNION ALL SELECT 'abc') ORDER BY v;

SELECT typeof(v), v FROM (SELECT ' 2 ' AS v UNION ALL SELECT 1.5D) ORDER BY v;

SELECT typeof(v), v FROM (SELECT '2.5' AS v UNION ALL SELECT CAST(1 AS DECIMAL(5,2))) ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT CAST(1 AS DECIMAL(5,2))) ORDER BY v;

SELECT typeof(v), v FROM (SELECT '2024-01-02' AS v UNION ALL SELECT DATE'2024-01-01') ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT DATE'2024-01-01') ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'true' AS v UNION ALL SELECT false) ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT true) ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT X'41') ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT TIMESTAMP_NTZ'2024-01-01 00:00:00') ORDER BY v;

SELECT typeof(v), v FROM (SELECT 'abc' AS v UNION ALL SELECT INTERVAL '5' MONTH) ORDER BY v;

SELECT typeof(v), v FROM (SELECT DATE'2024-01-01' AS v UNION ALL SELECT TIMESTAMP'2024-01-01 00:00:00' UNION ALL SELECT '1') ORDER BY v;

SELECT typeof(v), v FROM (SELECT CAST(1 AS BIGINT) AS v UNION ALL SELECT '1' UNION ALL SELECT 1.5D) ORDER BY v;

SELECT v FROM VALUES ('7'), ('8') AS t(v) UNION SELECT 7 ORDER BY 1;

SELECT v FROM VALUES ('7'), ('x') AS t(v) UNION SELECT 7 ORDER BY 1;

SELECT v FROM VALUES ('7'), ('8') AS t(v) INTERSECT SELECT 8;

SELECT v FROM VALUES ('7'), ('x') AS t(v) EXCEPT SELECT 8;

SELECT typeof(v), v FROM (SELECT array('1', '2') AS v UNION ALL SELECT array(3)) ORDER BY v;

SELECT typeof(v), v FROM (SELECT array('a') AS v UNION ALL SELECT array(3)) ORDER BY v;

-- the row with the malformed string is not read
SELECT v FROM (SELECT if(id = 0, 'abc', '1') AS v FROM range(2) UNION ALL SELECT 2) WHERE v > 5;

SELECT v FROM (SELECT if(id = 0, 'abc', '1') AS v FROM range(2) UNION ALL SELECT 2) WHERE v = 1;

-- ===== x IN (subquery): InConversion with findWiderTypeForTwo =====

SELECT CAST(1 AS TINYINT) IN (SELECT x FROM VALUES ('1') AS t(x));

SELECT 1 IN (SELECT x FROM VALUES ('abc') AS t(x));

SELECT CAST(1 AS DECIMAL(10,0)) IN (SELECT x FROM VALUES ('1.0') AS t(x));

SELECT CAST(1 AS DECIMAL(10,0)) IN (SELECT x FROM VALUES ('abc') AS t(x));

SELECT true IN (SELECT x FROM VALUES ('abc') AS t(x));

SELECT X'4142' IN (SELECT x FROM VALUES ('abc'), ('AB') AS t(x));

SELECT a FROM VALUES (1), (2) AS t(a) WHERE a IN (SELECT x FROM VALUES ('2'), (' 1 ') AS s(x)) ORDER BY a;

-- ===== arithmetic with an interval: the string is a DOUBLE =====

SELECT INTERVAL '5' MONTH * '2';

SELECT INTERVAL '5' MONTH * '2.5';

SELECT INTERVAL '5' MONTH * 'a';

SELECT INTERVAL 2 SECOND / 'a';

SELECT 'a' * INTERVAL '5' HOUR;

SELECT v * INTERVAL '1' DAY FROM VALUES ('3'), ('x') AS t(v);

-- ===== try_sum / try_avg: the implicit cast of the argument is not covered by try_ =====

SELECT try_sum(v), try_avg(v) FROM VALUES ('1'), (' 2 ') AS t(v);

SELECT try_sum(v) FROM VALUES ('abc'), ('') AS t(v);

SELECT try_avg(v) FROM VALUES ('1'), ('abc') AS t(v);

-- ===== TIMESTAMP to a narrower integer: the seconds since the epoch must fit =====

SELECT CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS INT), CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS BIGINT);

SELECT CAST(TIMESTAMP'1970-01-01 00:00:00.9' AS TINYINT);

SELECT CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS TINYINT);

SELECT CAST(TIMESTAMP'2024-02-29 10:30:00.123456' AS SMALLINT);

SELECT CAST(TIMESTAMP'0001-01-01 00:00:00' AS INT);

SELECT CAST(v AS SMALLINT) FROM VALUES (TIMESTAMP'1970-01-01 00:00:10'), (TIMESTAMP'2024-01-01 00:00:00') AS t(v);

SELECT try_cast(TIMESTAMP'2024-02-29 10:30:00.123456' AS TINYINT);

-- ===== nested values with strings: an ANSI cast leaf by leaf =====

SELECT typeof(array(array(1, 2), array('3', '4'))), array(array(1, 2), array('3', '4'));

SELECT array(array(1, 2), array('a', 'b'));

SELECT coalesce(array('a', 'b'), array(1, 2));

SELECT array(1, 2) IN (array('a', 'b'), array(1, 2));

SELECT typeof(CASE WHEN true THEN map('a', 1) ELSE map(1, 'a') END);

-- ===== to_date / to_timestamp without a pattern: a cast (CAST_INVALID_INPUT) =====

SELECT to_date('abc');

SELECT to_date('2024-13-01');

SELECT to_date('');

SELECT to_timestamp('abc');

SELECT to_timestamp('2024-01-01 25:00:00');

SELECT to_timestamp_ltz('abc');

SELECT to_timestamp_ntz('abc');

SELECT to_date('abc', 'yyyy-MM-dd');

SELECT to_date(true);

SELECT to_date(1);

SELECT to_timestamp(true);

SELECT to_timestamp_ltz(X'41');

SELECT to_timestamp(1);

-- ===== not errors under ANSI in 3.5.10 =====

SELECT map(1, 'a')[2], element_at(map(1, 'a'), 2), try_element_at(map(1, 'a'), 2);

SELECT pmod(-2147483648, -1), pmod(CAST(-128 AS TINYINT), CAST(-1 AS TINYINT)), pmod(-9223372036854775808L, -1L);

SELECT avg(v) FROM VALUES (9223372036854775807L), (1L) AS t(v);

SELECT avg(v) FROM VALUES (CAST(9999999999999999999999999999999999 AS DECIMAL(38,0))), (CAST(1 AS DECIMAL(38,0))) AS t(v);

-- ===== run-time errors under ANSI =====

SELECT pmod(1, 0);

SELECT pmod(1.5, 0);

SELECT pmod(1.5D, 0D);

SELECT avg(v) FROM VALUES (CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0))), (CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0))) AS t(v);

SELECT avg(v) FROM VALUES (CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0))), (CAST(1 AS DECIMAL(38,0))) AS t(v);

-- ===== an integral type with FLOAT is a DOUBLE (set operations, greatest / least) =====

SELECT typeof(v), v FROM (SELECT CAST(1 AS INT) AS v UNION ALL SELECT CAST(1.5 AS FLOAT)) ORDER BY v;

SELECT typeof(greatest(CAST(1 AS TINYINT), CAST(1.5 AS FLOAT))), least(10, CAST(1.5 AS FLOAT), 3);

-- inline tables and array_append keep FLOAT (the TypeCoercion object in both modes)
SELECT typeof(v) FROM VALUES (CAST(1.5 AS FLOAT)), (5) AS t(v) LIMIT 1;

SELECT typeof(array_append(array(CAST(1 AS TINYINT)), CAST(1.5 AS FLOAT)));

-- ===== concat of arrays (ConcatCoercion): an array of strings takes the element type with an ANSI cast =====

SELECT concat(array('1', '2'), array(3));

SELECT concat(array('abc'), array(true));

-- ===== spark_strict analysis errors =====

SELECT * FROM VALUES (CAST(1 AS INT)) AS l(k) NATURAL JOIN VALUES (true) AS r(k);

SELECT k FROM VALUES (true) AS l(k) JOIN VALUES (1.0D) AS r(k) USING (k);

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING DATE'2024-02-29';

SELECT x FROM VALUES (1) AS t(x) GROUP BY x HAVING TIMESTAMP'2024-02-29 10:30:00';

-- ===== no column of the set operation is read: Spark prunes the cast (an expected failure: DuckDB keeps column 0) =====

SELECT count(*) FROM (SELECT 'abc' AS v UNION ALL SELECT 1);
