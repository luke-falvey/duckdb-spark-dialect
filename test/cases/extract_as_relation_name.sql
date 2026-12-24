-- `extract` is an ordinary name outside an expression: a table, a CTE, a view or an alias with a column list is not the
-- function form extract(field, source) (which only an expression reads as date_part). A qualified main.extract(...) is
-- no builtin; `extract`(f, x) backquoted is the same function form. (PEG review of the extract(field, source) change)

-- @setup
CREATE TABLE extract(a INT, b INT) USING parquet;

-- @setup
INSERT INTO extract(a, b) VALUES (1, 2);

SELECT * FROM extract;

SELECT extract.a, extract.b FROM extract;

WITH extract(a, b) AS (SELECT 1, 2) SELECT * FROM extract;

SELECT extract.a FROM VALUES (1, 2) AS extract(a, b);

SELECT * FROM range(3) extract(a);

-- @setup
CREATE TEMPORARY VIEW extract(a, b) AS SELECT 1, 2;

SELECT * FROM extract;

SELECT main.extract(NULL, DATE '2019-08-12');

SELECT `extract`(NULL, DATE '2019-08-12');

SELECT `extract`('year', DATE '2019-08-12');

SELECT extract(NULL);

SELECT extract('year', DATE '2019-08-12', 1);

-- @set spark.sql.stableDerivedColumnAlias.enabled=true
SELECT extract(NULL, DATE '2019-08-12'), EXTRACT(Year FROM DATE '2019-08-12'), Extract('Month', DATE '2019-08-12'),
       eXtract(concat('ye', 'ar'), DATE '2019-08-12');

SELECT EXTRACT(NULL, DATE '2019-08-12'), Extract('Month', DATE '2019-08-12');

-- @set spark.sql.stableDerivedColumnAlias.enabled=true
SELECT extract('year', CASE WHEN a IS DISTINCT FROM b THEN d1 ELSE d2 END),
       extract(year FROM CASE WHEN a IS DISTINCT FROM b THEN d1 ELSE d2 END)
FROM VALUES (1, 2, DATE '2019-08-12', DATE '2020-01-01') AS t(a, b, d1, d2);

-- the FROM form takes an identifier as the field: a number, a qualified name or a string is PARSE_SYNTAX_ERROR at FROM
SELECT extract(1 FROM DATE '2019-08-12');

SELECT extract(a.b FROM DATE '2019-08-12');

SELECT extract('year' FROM DATE '2019-08-12');
