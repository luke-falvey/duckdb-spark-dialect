-- Parser alternative order (plan item 0d): forms where an ordered choice in the grammar (src/spark_grammar.cpp)
-- tries one alternative before another that shares its prefix. Each block pins which reading wins, against
-- Spark 3.5: IN (query) before IN (list), LIKE ANY/SOME/ALL before LIKE, the IS forms, EXISTS (query) before
-- exists(array, lambda), SUBSTRING ... FROM ... FOR before substring(...), POSITION(a IN b) before
-- position(a, b[, pos]), keyword functions, DIV/RLIKE/REGEXP as operators and type words as aliases.
-- Parse-time blow-ups of the same forms are checked by test/fuzz/parse_budget.py.

-- ===== IN (query) / IN (list) =====
SELECT 2 IN (SELECT 1 UNION ALL SELECT 2), 3 NOT IN (SELECT 1 UNION ALL SELECT 2);

SELECT 2 IN (1, 2, 3), 2 NOT IN (1, 3), 2 IN (1), NULL IN (1, 2), 1 IN (1, NULL), 3 IN (1, NULL);

SELECT 1 IN ((SELECT 1));

SELECT 1 IN ((SELECT 1), 2), 3 IN ((SELECT 1), 2);

SELECT 3 IN ((SELECT 1) + 2), 3 IN ((SELECT 1) + 2, 5);

SELECT 2 IN ((SELECT 1) UNION ALL (SELECT 2));

SELECT 2 IN (VALUES 1, 2), 2 IN (VALUES 1 + 1, 3), 2 NOT IN (VALUES 1, 3);

SELECT (VALUES 1), EXISTS (VALUES 1);

VALUES 1, 2;

VALUES (1, 2), (3, 4);

VALUES (1), 2, 1 + 2;

SELECT * FROM VALUES 1, 2;

SELECT * FROM VALUES 1, 2 AS t(a) ORDER BY a DESC;

SELECT * FROM (VALUES 1, 2);

SELECT x FROM VALUES (1), (2) AS t(x) WHERE x IN (VALUES 2);

-- @xfail parser-values-row-prefix a row that starts with a parenthesized expression is read as a parenthesized row (VALUES (1) + 1)
SELECT * FROM VALUES (1) + 1, 2;

SELECT 2 IN (WITH t AS (SELECT 2 AS x) SELECT x FROM t);

SELECT 1 NOT IN (SELECT 2), 1 IN (SELECT 2 WHERE false);

SELECT 1 NOT IN (SELECT CAST(NULL AS INT));

SELECT (1) IN (1), (1 + 1) IN (2, 3), true IN (1 IN (1));

SELECT a FROM VALUES (1), (2), (3) AS t(a) WHERE a IN (SELECT b FROM VALUES (2), (3) AS u(b)) ORDER BY a;

SELECT a IN (b, b + 1) FROM VALUES (1, 1), (2, 0), (NULL, 1) AS t(a, b);

SELECT 1 IN (1) IN (true);

-- ===== LIKE ANY / SOME / ALL before LIKE =====
SELECT 'abc' LIKE ANY ('a%', 'x%'), 'abc' LIKE SOME ('x%'), 'abc' LIKE ALL ('a%', '%c'), 'abc' LIKE ALL ('a%', 'x%');

SELECT 'abc' NOT LIKE ANY ('a%', 'x%'), 'abc' NOT LIKE ALL ('a%', 'x%'), 'abc' NOT LIKE SOME ('a%');

SELECT 'abc' ILIKE ANY ('A%', 'X%'), 'abc' NOT ILIKE ALL ('X%', 'Y%');

SELECT 'abc' LIKE ANY ('a%', NULL), 'abc' LIKE ALL ('a%', NULL), NULL LIKE ANY ('a%');

SELECT s LIKE ANY (p, 'z%') FROM VALUES ('abc', 'a%'), ('zz', 'q%'), ('q', NULL) AS t(s, p);

SELECT 'abc' LIKE ANY ();

SELECT 'abc' LIKE 'a%', 'abc' NOT LIKE 'a%', 'a%' LIKE 'a!%' ESCAPE '!', 'ABC' ILIKE 'a%';

SELECT 'a' || 'bc' LIKE 'ab%', 'abc' LIKE 'a' || '%';

SELECT 'any' LIKE any FROM VALUES ('a%') AS t(any);

SELECT 'x' LIKE some, some, 'x' NOT LIKE some FROM VALUES ('x') AS t(some);

SELECT any, some, any(any > 0), some(some > 0) FROM VALUES (1, 2) AS t(any, some) WHERE any < some GROUP BY any, some;

SELECT t.any, 1 AS some FROM VALUES (1) AS t(any);

-- ===== IS forms =====
SELECT NULL IS NULL, 1 IS NULL, 1 IS NOT NULL, NULL IS NOT NULL;

SELECT true IS TRUE, false IS TRUE, NULL IS TRUE, false IS NOT TRUE, true IS NOT TRUE, NULL IS NOT TRUE;

SELECT false IS FALSE, NULL IS FALSE, NULL IS NOT FALSE, true IS NOT FALSE;

SELECT NULL IS UNKNOWN, true IS UNKNOWN, true IS NOT UNKNOWN, NULL IS NOT UNKNOWN;

SELECT 1 IS DISTINCT FROM NULL, NULL IS DISTINCT FROM NULL, NULL IS NOT DISTINCT FROM NULL, 1 IS NOT DISTINCT FROM 2;

SELECT 1 + 1 IS DISTINCT FROM 2, 1 IS DISTINCT FROM 1 + 1, 'a' || 'b' IS NOT DISTINCT FROM 'ab';

SELECT NOT NULL IS NULL, NOT true IS TRUE, NOT 1 IS DISTINCT FROM 1;

SELECT 1 = 1 IS TRUE, 1 = 2 IS NOT FALSE, 1 < 2 IS NOT NULL;

SELECT a IS NULL, a IS NOT NULL, a IS DISTINCT FROM 1, (a > 1) IS UNKNOWN FROM VALUES (1), (2), (NULL) AS t(a);

SELECT 1 IS NULL IS NULL;

-- ===== EXISTS (query) / exists(array, lambda) =====
SELECT EXISTS (SELECT 1), NOT EXISTS (SELECT 1 WHERE false), EXISTS (SELECT 1 WHERE false);

SELECT exists(array(1, 2, 3), x -> x > 2), exists(array(1, 2), x -> x > 5), exists(array(1, NULL), x -> x > 5);

SELECT exists(array(1, 2), x -> exists(array(x), y -> y = 2));

SELECT exists(array(1), x -> x = 1) AND EXISTS (SELECT 1);

SELECT EXISTS ((SELECT 1)), NOT EXISTS ((SELECT 1 WHERE false));

SELECT EXISTS ((SELECT 1) UNION ALL (SELECT 2)), EXISTS (WITH c AS (SELECT 1) SELECT * FROM c);

SELECT exists((SELECT array(1, 2)), x -> x > 1), EXISTS (SELECT 1) AND exists(array(1), x -> x = 1);

SELECT a FROM VALUES (1), (2) AS t(a) WHERE EXISTS (SELECT 1 FROM VALUES (2) AS u(b) WHERE b = a);

SELECT a, exists(a, x -> x IS NULL) FROM VALUES (array(1, NULL)), (array(2)), (CAST(NULL AS ARRAY<INT>)) AS t(a);

-- ===== SUBSTRING ... FROM ... FOR / substring(...) =====
SELECT substring('Spark SQL' FROM 5), substring('Spark SQL' FROM 5 FOR 1), substr('Spark SQL' FROM -3 FOR 2);

SELECT substring('Spark SQL', 5), substring('Spark SQL', 5, 1), substr('Spark SQL', -3, 2);

SELECT substring('abcdef' FROM 1 + 1 FOR 1 + 2), substring('abcdef' FROM 0 FOR 2), substring('abcdef' FROM 2 FOR -1);

SELECT substring(substring('abcdef' FROM 2) FROM 2 FOR 2), substring(substring('abcdef', 2) FROM 2);

SELECT substring(substring('abcdef' FROM 2), 2, 2), substr(substr('abcdef', 2, 4) FROM 2 FOR 1);

SELECT substring(s FROM n), substring(s FROM n FOR n) FROM VALUES ('abc', 2), ('xyz', NULL) AS t(s, n);

SELECT substring('abc' || 'def' FROM 3 FOR 2);

-- ===== POSITION(a IN b) / position(a, b[, pos]) =====
SELECT position('b' IN 'abc'), position('b', 'abc'), position('b', 'abcb', 3), position('z' IN 'abc');

SELECT position('b' IN ('abc'));

SELECT position(('b') IN 'abc'), position(('b') IN ('abc')), position('b' IN (('abc')));

SELECT position('b' IN 'a' || 'bc'), position('a' || 'b' IN 'xab');

SELECT position(CAST(1 = 1 AS STRING) IN 'xtrue');

SELECT position(1 IN '21'), position(1, '21');

SELECT position('c' IN substring('abc' FROM 2)), position('c', substring('abc', 2));

SELECT position('b', 'abc') + position('c' IN 'abc'), position('b' IN 'abc') IN (2);

SELECT position(CAST(position('b', 'abc') AS STRING) IN '12'), position('2', CAST(position('b' IN 'abc') AS STRING));

SELECT position(position(position('a', 'a') || '', '1') || '', '1'), position(position('a' IN 'a') || '' IN position('1' IN '1') || '');

SELECT position(s IN t), position(s, t, 2) FROM VALUES ('b', 'abcb'), (NULL, 'x'), ('x', NULL) AS t(s, t);

SELECT position('b' IN 'abc', 1);

SELECT position('b');

-- the comma form's first argument is a full expression: the IN form reads only a value expression there (plan item 1)
SELECT position(1 = 1 AND true OR false, 'xtrue'), position(true AND NOT false, 'true'), position(1 = 1 IS TRUE, 'true');

SELECT position('a' LIKE 'a%', 'true'), position(1 BETWEEN 0 AND 2, 'true'), position('a' IN ('a') OR false, 'true');

SELECT position(1 IN (1, 2), 'true'), position(NOT true, 'false'), position('a' IN (SELECT 'abc'));

-- position(NOT x, ...) takes Spark's booleanExpression NOT x: NOT ((SELECT 1) = 2), not (NOT (SELECT 1)) = 2
SELECT position(NOT (SELECT 1) = 2, 'xtrue'), position(NOT (SELECT 1) = 1, 'xfalse'), position(NOT EXISTS (SELECT 1), 'xfalse');

SELECT position(NOT true AND false OR true, 'xtrue'), position(NOT 1 IN (2, 3), 'xtrue'), position('b', 'abcb', 3);

SELECT position('a', 'bca',);

SELECT position();

SELECT position('a');

SELECT position(x -> x, 'abc');

SELECT position(CAST('a' = 'b' AS STRING) IN 'false'), POSITION ( 'a' IN 'bca' ) AS p, Position('a','bca') AS q;

-- 25 levels of position(position(...), ...) parse in linear time (they took 2^depth: parse_budget.py)
SELECT position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position('a', 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc'), 'abc');

SELECT position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position(position('a' || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12') || '' IN 'a1') || '', '12');

-- ===== keyword functions (SpKeywordFunction / SpCastFunction) =====
SELECT any(x), some(x), every(x) FROM VALUES (true), (false) AS t(x);

SELECT char(65), left('abc', 2), right('abc', 2), int('12'), string(3), double('1.5');

-- ===== DIV / RLIKE / REGEXP stay operators =====
SELECT 7 DIV 2, -7 DIV 2, 7 div 2 div 2, 2 * 7 DIV 2, 1 + 7 DIV 2, 1 DIV 0;

SELECT 'abc' RLIKE '^a', 'abc' REGEXP 'c$', 'abc' NOT RLIKE 'x', 'abc' NOT REGEXP 'b';

SELECT 'abc' RLIKE 'b' AND 'abc' REGEXP 'c', NOT 'abc' RLIKE 'z';

SELECT 1 AS div, 2 AS rlike, 3 AS regexp;

-- ===== type words and DIV / RLIKE / REGEXP as bare aliases (plan item 7) =====
SELECT 1 long;

SELECT 1 short;

SELECT 1 byte;

SELECT 1 void;

SELECT 1 timestamp_ntz;

SELECT 1 timestamp_ltz;

SELECT 1 string;

SELECT 1 AS long, 2 AS short, 3 AS byte, 4 AS void, 5 AS timestamp_ntz, 6 AS timestamp_ltz;

SELECT long, short FROM VALUES (1, 2) AS t(long, short);

SELECT 1 short, 2 byte, 3 void, 4 timestamp_ntz, 5 timestamp_ltz, 6 long;

SELECT a long, a + 1 short FROM VALUES (1) AS t(a) WHERE a > 0;

SELECT 1 long, 2 div ORDER BY long;

SELECT a div, a rlike, a regexp FROM VALUES (1) AS t(a);

SELECT a div 2, 'ab' rlike 'b', 'ab' regexp 'c', a div -2 FROM VALUES (7) AS t(a);

SELECT a div FROM VALUES (7) AS t(a) WHERE a div 2 = 3;

SELECT CAST(1 AS long), CAST(1 AS short), CAST(1 AS byte), long.a FROM VALUES (1) AS long(a);

SELECT 1 string, 2 int, 3 integer, 4 bigint, 5 date, 6 timestamp, 7 boolean, 8 decimal, 9 map, 10 struct, 11 interval;

-- @xfail parser-reserved-bare-label DuckDB only takes an unreserved keyword as a bare label: BINARY is a DuckDB type-name keyword
SELECT 1 binary;

-- @xfail parser-reserved-bare-label DuckDB only takes an unreserved keyword as a bare label: ARRAY is reserved in DuckDB
SELECT 1 array;

-- ===== hooks on DuckDB's rules (plan item 10): the rules keep DuckDB's recipe, the dialect post-processes =====
SELECT explode(map(1, 'a', 2, 'b')) AS (k, v);

SELECT posexplode(array(10, 20)) AS (p, c), 1 AS one;

SELECT a, grouping(a), grouping_id(a), typeof(grouping(a)), typeof(grouping_id(a)) FROM VALUES (1), (2) AS t(a) GROUP BY CUBE(a) ORDER BY a;

SELECT CASE WHEN true THEN 1 ELSE 'a' END, CASE 2 WHEN 1 THEN 'x' WHEN 2 THEN 3 END, CAST('x' AS INT), CAST('12' AS INT), TRY_CAST('1' AS INT);

SELECT x FROM VALUES (1), (NULL), (2) AS t(x) ORDER BY x;

SELECT x FROM VALUES (1), (NULL), (2) AS t(x) ORDER BY x DESC;

SELECT coalesce(NULL, 1), substring('abc' FROM 2), trim('  a '), extract(YEAR FROM DATE '2024-05-01'), overlay('abcdef' PLACING 'XY' FROM 2);

SELECT x, sum(x) OVER (ORDER BY x), rank() OVER (PARTITION BY x % 2 ORDER BY x DESC) FROM VALUES (1), (2), (3) AS t(x) ORDER BY x;

WITH c AS (SELECT 1 AS a UNION ALL SELECT 2) SELECT t.a FROM c AS t ORDER BY t.a DESC;

-- ===== shared predicate prefixes ('NOT'?, 'IS' 'NOT'?, 'IN' '(', LIKE) matched once (plan item 13) =====
SELECT 3 NOT IN ((SELECT 1), 2), 1 NOT IN ((SELECT 1) UNION ALL (SELECT 2)), 2 NOT IN (SELECT 1);

SELECT 5 NOT BETWEEN 1 AND 3 AND true, 'ab' NOT RLIKE 'b', 'ab' NOT REGEXP '^a', 'a%' NOT LIKE 'a!%' ESCAPE '!';

SELECT 'abc' NOT ILIKE ANY ('A%'), NOT 1 IS NULL, NOT NULL IS NOT DISTINCT FROM NULL;

SELECT 'abc' NOT LIKE ALL ();

SELECT 1 NOT 2;

SELECT 1 IS NOT 2;

SELECT 1 NOT IS NULL;

-- position / locate cast non-string arguments to STRING (both forms)
SELECT position(1 IN 213), position(1, 213), locate(1, 213), locate(1, 213, 2), position(true IN 'xtrue'), position(date'2024-01-01' IN 'a2024-01-01'), position(1.5 IN '01.5'), position(X'02' IN X'0102');

SELECT position(NULL IN 'a'), position('a' IN NULL), position(CAST(NULL AS INT) IN 1), position(position('b' IN 'abc') IN '123');

-- timestampadd / timestampdiff take no call modifiers
SELECT timestampadd(DISTINCT day, 1, timestamp'2024-01-01');

SELECT timestampdiff(day, timestamp'2024-01-01', timestamp'2024-01-03') FILTER (WHERE true);

-- long AND / OR chains build one conjunction
SELECT (1 = 1 OR 1 = 2) AND (2 = 2 OR 3 = 4) OR NOT (1 = 1 AND 2 = 3), 1 = 2 OR 2 = 3 OR 3 = 3 OR NULL, true AND true AND NULL AND false;
