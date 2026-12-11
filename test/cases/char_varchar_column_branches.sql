-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- A CHAR(n) / VARCHAR(n) table column next to another string in a conditional (CASE, IF, elt, coalesce's CASE): when
-- the condition is constant the dialect kept one branch typed as the other's CHAR / VARCHAR type and DuckDB failed to
-- bind it (INTERNAL "inequal types (VARCHAR != spark_varchar_5)"; the fuzz tables as parquet tables, seeds 9164 / 9165).
-- Spark reads such a column as a string.

-- @setup
CREATE TABLE cvb (id INT, ch CHAR(5), vc VARCHAR(5), s STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO cvb VALUES (1, 'ab', 'xy', 'long string', true), (2, NULL, NULL, 'q', false), (3, 'abcde', '', NULL, NULL);

SELECT id, CASE WHEN true THEN s ELSE ch END FROM cvb ORDER BY id;

SELECT id, CASE WHEN false THEN s ELSE ch END FROM cvb ORDER BY id;

SELECT id, if(true, s, ch), if(false, s, vc) FROM cvb ORDER BY id;

SELECT id, if(b, s, ch), if(b, vc, s) FROM cvb ORDER BY id;

SELECT id, elt(1, vc), elt(1, ch), elt(2, 'a,b', vc), elt(1, vc, s) FROM cvb ORDER BY id;

SELECT id, CASE WHEN true THEN ch ELSE vc END, CASE WHEN true THEN vc ELSE ch END FROM cvb ORDER BY id;

SELECT id, length(CASE WHEN true THEN ch ELSE s END), length(if(true, vc, s)) FROM cvb ORDER BY id;

SELECT id, repeat(elt(2, 'a,b', vc), 2) FROM cvb ORDER BY id;
