-- The error phase of Spark's checks (analysis versus run time) and constructs Spark rejects that the lenient dialect
-- accepts (LENIENT in `spark`, an error in `spark_strict`)

-- element_at with index 0 fails when the query runs, also for a constant index
SELECT element_at(array(1, 2, 3), 0);

SELECT try_element_at(array(1, 2, 3), 0);

SELECT element_at(array(1, 2, 3), x) FROM VALUES (2), (0) AS t(x);

SELECT element_at(CAST(NULL AS ARRAY<INT>), 0), element_at(array(1, 2), CAST(NULL AS INT)), element_at(array(1, 2), 5), element_at(array(1, 2), -1);

-- an invalid DATE / TIMESTAMP literal is an error when the query is analyzed
SELECT DATE'2024-02-30';

SELECT DATE'2024-13-01' FROM VALUES (1) AS t(x) WHERE x > 5;

SELECT TIMESTAMP'2024-01-01 25:00:00';

SELECT DATE'2024-1', DATE'2024', TIMESTAMP'2024-01-01T10:00', TIMESTAMP'2024-01-01 10:00:00 UTC';

-- CHAR / VARCHAR in a schema string
SELECT from_json('{"a":"abcd"}', 'a VARCHAR(3)');

SELECT from_json('{"a":"abcd"}', 'a CHAR(3)');

SELECT from_csv('abcd,1', 'a VARCHAR(3), b INT');

SELECT from_json('{"a":"abcd"}', 'a STRING'), from_csv('abcd,1', 'a STRING, b INT');

-- column types a file data source cannot store
CREATE TABLE ps_iv (c INTERVAL) USING parquet;

CREATE TABLE ps_v (a INT, c VOID) USING parquet;

CREATE TABLE ps_ai (c ARRAY<INTERVAL>) USING parquet;

CREATE TABLE ps_ok (a INTERVAL DAY, b INTERVAL YEAR TO MONTH, c ARRAY<INT>) USING parquet;

CREATE TABLE ps_jv (c VOID) USING json;

CREATE TABLE ps_cv (c VOID) USING csv;

CREATE TABLE ps_oi (c INTERVAL) USING orc;

-- a generator over a window function
SELECT explode(array(rank() OVER (ORDER BY x))) FROM VALUES (1) AS t(x);

SELECT posexplode(array(x, sum(x) OVER ())) FROM VALUES (1), (2) AS t(x);

SELECT explode(r) FROM (SELECT array(rank() OVER (ORDER BY x)) AS r FROM VALUES (1), (2) AS t(x)) ORDER BY 1;

-- run-time errors: a split_part part number 0, a regexp_extract group the pattern does not have
SELECT split_part('11.12.13', '.', 0);

SELECT split_part('11.12.13', '.', 2), split_part(NULL, '.', 0), split_part('11.12.13', '.', -1), split_part('11.12.13', '.', 5);

SELECT split_part(s, '.', i) FROM VALUES ('a.b', 1), ('a.b', 0) AS t(s, i);

SELECT regexp_extract('100-200', '1', 1);

SELECT regexp_extract('100-200', '(\\d+)-(\\d+)', 3);

SELECT regexp_extract_all('100-200', '(\\d+)', 2);

SELECT regexp_extract('100-200', '(\\d+)-(\\d+)', 2), regexp_extract('100-200', '(\\d+)'), regexp_extract(NULL, '1', 1), regexp_extract_all('100-200', '(\\d+)', 1);

SELECT regexp_extract(s, '(a)', 1) FROM VALUES ('ab'), (NULL) AS t(s);

SELECT elt(3, 'a', 'b'), elt(0, 'a', 'b');

-- the group index is checked only where the pattern matches
SELECT regexp_extract('100-200', 'a', 1), regexp_extract_all('100-200, 300-400', 'x', 3), regexp_extract(s, '1', 1) FROM VALUES ('abc') AS t(s);

SELECT elt(true, 'a', 'b');
