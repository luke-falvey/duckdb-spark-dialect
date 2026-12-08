-- Spark parser rules the DuckDB grammar does not have (plan phase 3, error-class-parser-rules): double-quoted names,
-- interval and typed literals, TABLESAMPLE, window and grouping syntax, commands Spark rejects for a datasource
-- table. Rulings: Spark expert, checked against live pyspark 3.5.10 (see the PR).

-- @setup
CREATE TABLE ps_t (a INT, b STRING) USING parquet;

-- @setup
INSERT INTO ps_t VALUES (1, 'x'), (2, 'y'), (3, 'z');

-- ===== a double-quoted text is a string (spark.sql.ansi.doubleQuotedIdentifiers is off): not a name =====

SELECT 1 FROM "ps_t";

SELECT 1 AS "x";

WITH "c" AS (SELECT 1) SELECT * FROM c;

SELECT "upper"('a');

SELECT x FROM VALUES (1) AS v("x");

SELECT "abc", concat("a", "b"), "a" = 'a';

SELECT * FROM VALUES ("a") AS v(x);

CREATE TABLE ps_o (a INT) USING parquet OPTIONS ("compression" "snappy") COMMENT "c";

-- ===== INTERVAL literals: one from-to unit, alone =====

SELECT interval 1 year '2-1' year to month;

SELECT interval '2-1' year to month 1 day;

SELECT interval 1 year 2 month, interval '2-1' year to month;

-- ===== typed literals of other types =====

SELECT GEO '(10,-6)';

SELECT INT '1';

SELECT GEOMETRY 'x';

SELECT date '2024-01-01', X'AB', timestamp_ntz '2024-01-01 00:00:00';

-- ===== TABLESAMPLE =====

SELECT count(*) FROM ps_t TABLESAMPLE (BUCKET 1 OUT OF 2 ON a);

SELECT count(*) FROM ps_t TABLESAMPLE (BUCKET 1 OUT OF 2 ON rand());

SELECT count(*) FROM ps_t TABLESAMPLE (100M);

SELECT count(*) FROM ps_t TABLESAMPLE (-1 PERCENT);

SELECT count(*) FROM ps_t TABLESAMPLE (101 PERCENT);

SELECT count(*) FROM ps_t TABLESAMPLE (BUCKET 3 OUT OF 2);

SELECT count(*) FROM ps_t TABLESAMPLE (100 PERCENT);

-- ===== window and grouping syntax =====

SELECT rank() OVER (PARTITION BY a, ORDER BY a) FROM ps_t;

SELECT a FROM ps_t GROUP BY WITH ROLLUP;

SELECT a, count(*) FROM ps_t GROUP BY ROLLUP(a, ());

SELECT a, count(*) FROM ps_t GROUP BY CUBE((a), ());

SELECT a, count(*) FROM ps_t GROUP BY GROUPING SETS ((a), ()) ORDER BY a;

SELECT a, count(a) OVER (ORDER BY a RANGE BETWEEN CURRENT ROW AND current_date PRECEDING) FROM ps_t;

SELECT a, count(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM ps_t ORDER BY a;

SELECT a, count(a) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ps_t ORDER BY a;

-- ===== other syntax =====

SELECT [1, 2];

SELECT array(1, 2)[0], map('k', 1)['k'];

SELECT * FROM ps-t;

SELECT position();

SELECT position(x -> x, 'abc');

SELECT position('b', 'abc'), position('b' IN 'abc');

SELECT E'it''s', 'x';

SHOW TABLE EXTENDED;

SELECT TRANSFORM(a AS c) USING 'cat' FROM ps_t;

SELECT TRANSFORM(a c) USING 'cat' FROM ps_t;

SELECT * FROM IDENTIFIER('ps_t').a;

SELECT map('a', 1).IDENTIFIER('a');

VALUES(IDENTIFIER(1)());

-- ===== commands Spark rejects for a datasource table, once the table resolves =====

INSERT INTO ps_t REPLACE WHERE a = 1 SELECT 1, 'r';

INSERT INTO ps_missing REPLACE WHERE a = 1 SELECT 1, 'r';

REPLACE TABLE ps_r (a INT) USING parquet;

ALTER TABLE ps_t REPLACE COLUMNS (a INT, b STRING);

ALTER TABLE ps_missing REPLACE COLUMNS (a INT);

ALTER TABLE ps_t SET SERDE 'org.example.SerDe';

LOAD DATA LOCAL INPATH '/nonexistent/x.csv' INTO TABLE ps_t;

CREATE INDEX i1 ON TABLE ps_t (a);

DROP INDEX IF EXISTS i1 ON ps_t;

CREATE INDEX i1 ON TABLE ps_missing (a);

SELECT a FROM ps_t VERSION AS OF 1;

SELECT a FROM ps_missing TIMESTAMP AS OF '2024-01-01';

SELECT count(*) FROM ps_t;

-- ===== valid Spark the strict checks must keep accepting =====

-- @setup
CREATE TABLE ps_w (preceding INT, following INT) USING parquet;

-- @setup
INSERT INTO ps_w VALUES (1, 2);

SELECT following, preceding FROM ps_w;

SELECT a, count(a) OVER (ORDER BY a ROWS BETWEEN CAST(1 AS INT) PRECEDING AND CURRENT ROW) FROM ps_t ORDER BY a;

SELECT a, count(a) OVER (ORDER BY a RANGE BETWEEN 0.5 PRECEDING AND CURRENT ROW) FROM ps_t ORDER BY a;

SELECT a, count(a) OVER (ORDER BY a RANGE BETWEEN 1L PRECEDING AND CURRENT ROW) FROM ps_t ORDER BY a;

SHOW TABLES IN default 'ps_*';

SELECT extract(DAY FROM d2-d1) FROM VALUES (DATE'2024-01-03', DATE'2024-01-01') AS v(d2, d1);

SELECT count(*) FROM ps_t TABLESAMPLE (BUCKET 1 OUT OF;

SELECT count(*) FROM ps_t TABLESAMPLE (BUCKET 1 OUT OF 1);

SELECT count(*) FROM ps_t TABLESAMPLE (

SELECT `IDENTIFIER`('abs')(a) FROM ps_t;

SELECT IDENTIFIER('abs')(a) FROM ps_t ORDER BY 1;
