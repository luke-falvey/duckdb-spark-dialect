-- true: a backquoted name with a character other than a letter, a digit or _ in the select list is a Java regex
-- full-matched against the column names (an item, a qualified t.`re`, a function argument); in WHERE it is a name;
-- under an operator or with an alias it is INVALID_USAGE_OF_STAR_OR_REGEX. Read when the statement is parsed (a view
-- keeps it). The cases with @set come last: RESET returns a setting to its default, not to the matrix value.
-- @setup
CREATE TABLE rxc (a INT, ab INT, abc INT, B INT) USING parquet;

-- @setup
INSERT INTO rxc VALUES (1, 2, 3, 4);

-- @setup
CREATE TABLE rxd (a INT, x INT) USING parquet;

-- @setup
INSERT INTO rxd VALUES (1, 9);

SELECT `(a)?+.+` FROM rxc;

SELECT `(ab|a)?+.+` FROM rxc;

SELECT `(a|ab)?+.+` FROM rxc;

SELECT `a.*` FROM rxc;

SELECT `[a-b]+` FROM rxc;

SELECT `(a|b)`, abc FROM rxc;

SELECT concat(`(a|ab)`) FROM rxc;

SELECT sum(`(abc)`) FROM rxc;

SELECT `(a|B)` + 1 FROM rxc;

SELECT `(a)` AS z FROM rxc;

SELECT a FROM rxc WHERE `(a)` = 1;

SELECT a FROM rxc ORDER BY `(a)`;

SELECT concat(`(a|ab)`) FROM rxc UNION ALL SELECT concat(`(a|x)`) FROM rxd;

WITH w AS (SELECT `(a|ab)` FROM rxc) SELECT concat(`(a.*)`) FROM w;

SELECT `(ab.*|x)` FROM rxc JOIN rxd ON rxc.a = rxd.a;

SELECT `ab` FROM rxc;

-- @set spark.sql.caseSensitive=true
SELECT `(b|a)` FROM rxc;

-- @set spark.sql.caseSensitive=true
SELECT `(B|ab)?+.+` FROM rxc;

-- @set spark.sql.parser.quotedRegexColumnNames=true
SELECT t.`(b)` FROM rxc t;

-- @set spark.sql.parser.quotedRegexColumnNames=true
SELECT concat(t1.`(a|ab)`), concat(t2.`(a|ab)`) FROM rxc t1 JOIN rxd t2 ON t1.a = t2.a;

-- @set spark.sql.parser.quotedRegexColumnNames=true
CREATE OR REPLACE TEMPORARY VIEW rxv AS SELECT `(a|b)` FROM rxc;

SELECT * FROM rxv;
