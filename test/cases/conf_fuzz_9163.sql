-- Conf-fuzz seed 9163 (live Spark 3.5.10): datediff / date_diff are end - start in Java int arithmetic, so a
-- difference outside INT wraps (ANSI mode too) instead of raising; and a NOT IN item that Spark's ConstantFolding
-- makes NULL (date_format(NULL, ..), whose session zone is foldable in Spark) makes the predicate false before the
-- value is evaluated (ReplaceNullWithFalseInPredicate), under ANSI too where the value would raise. A projection
-- evaluates the NOT IN per row.

-- @setup
CREATE TABLE f63 (s STRING, f DOUBLE, n INT) USING parquet;

-- @setup
INSERT INTO f63 VALUES ('a', 1.0, -2147483636), (NULL, CAST('NaN' AS DOUBLE), 0), ('', 2.0, NULL), ('b', 3.0, 2147483000);

SELECT datediff(DATE '2024-02-29', date_from_unix_date(-2147483636));

SELECT datediff(date_from_unix_date(-2147483636), DATE '2024-02-29');

SELECT date_diff(DATE '2024-02-29', date_from_unix_date(-2147483636)), date_diff(date_from_unix_date(-2147483636), DATE '2024-02-29');

SELECT datediff(date_from_unix_date(2147483000), date_from_unix_date(-2147483000));

SELECT n, datediff(DATE '2024-02-29', date_from_unix_date(n)), date_diff(date_from_unix_date(n), DATE '2024-02-29') FROM f63 ORDER BY n;

SELECT n FROM f63 WHERE datediff(DATE '2024-02-29', date_from_unix_date(n)) < 0 ORDER BY n;

SELECT datediff(DATE '2024-02-29', DATE '2000-01-01'), datediff('2009-07-30', '2009-07-31'), datediff(NULL, DATE '2000-01-01');

SELECT months_between(DATE '2024-02-29', DATE '2000-01-01'), date_sub(DATE '2024-02-29', 5), date_add(DATE '2024-02-29', 5);

SELECT s FROM f63 WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', date_format(NULL, 'y'));

SELECT s FROM f63 WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', '', s || s, date_format(NULL, 0));

SELECT s FROM f63 WHERE s NOT IN ('', date_format(NULL, 'y'));

SELECT s FROM f63 WHERE s = 'a' OR if(isnan(f), NULL, array(NULL))[2] NOT IN ('', date_format(NULL, 'y')) ORDER BY s;

SELECT s FROM f63 WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', date_format(TIMESTAMP '2024-01-01 00:00:00', 'y'));

SELECT s, s NOT IN ('x', date_format(NULL, 'y')) FROM f63 ORDER BY s;

SELECT s, if(isnan(f), NULL, array(NULL))[2] NOT IN ('', date_format(NULL, 'y')) FROM f63 ORDER BY s;

SELECT s FROM f63 WHERE s NOT IN ('x', date_format(NULL, 'y'), CAST(CAST('a' AS INT) AS STRING));

SELECT s FROM f63 WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', CAST(CAST('a' AS INT) AS STRING), date_format(NULL, 'y'));

SELECT s FROM f63 WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', date_format(NULL, 'y'), CAST(CAST('a' AS INT) AS STRING));

SELECT s FROM f63 WHERE s NOT IN ('', CAST(NULL AS STRING), CAST(CAST('a' AS INT) AS STRING));

SELECT n FROM f63 WHERE datediff(date_from_unix_date(n), DATE '1970-01-01') > 100000 ORDER BY n;

SELECT s FROM f63 WHERE s NOT IN (regexp_extract('0', '', 3), NULL);

SELECT s, if(s NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 0) FROM f63 ORDER BY s;

SELECT s, CASE WHEN s NOT IN (regexp_extract('0', '', 3), NULL) THEN 1 ELSE 2 END FROM f63 ORDER BY s;

SELECT s FROM f63 WHERE if(s NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), true, s = 'a') ORDER BY s;

SELECT CASE WHEN 'x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL) THEN 1 ELSE 0 END;

SELECT if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 0) FROM f63;

SELECT abs(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 2)) FROM f63;

SELECT concat(s, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 'a', 'b')) FROM f63 ORDER BY 1;

SELECT s, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), s, 'z') FROM f63 ORDER BY s;

SELECT s, if(f > 0, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 0), 2) FROM f63 ORDER BY s;

SELECT s, coalesce(s, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 'a', 'b')) FROM f63 ORDER BY s;

SELECT s, right(s, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 2)) FROM f63 ORDER BY s;

SELECT right('abc', if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 1, 2));

SELECT sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) FROM f63;

SELECT sqrt(if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9) - n) AS x FROM f63;

SELECT if(n > 0, if('x' NOT IN (CAST(CAST('a' AS INT) AS STRING), NULL), 4, 9), 0) AS x FROM f63 ORDER BY n
