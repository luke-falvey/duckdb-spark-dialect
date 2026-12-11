-- A fallible CTE column Spark inlines (CollapseProject / filter pushdown) into a null-intolerant call is evaluated
-- only where the call's earlier children are not NULL (nullSafeEval, left to right): contains(format_number(x, -1), y)
-- never evaluates y, format_number of a negative scale being NULL (conf-fuzz seed 109178). A condition that can raise
-- is evaluated by the use itself: where it raises for a row the use reaches, the query raises. Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE lnc (id INT, ti TINYINT, g STRING, s STRING, bi BIGINT) USING parquet;

-- @setup
INSERT INTO lnc VALUES (1, 0, 'a', '12', 5), (7, 1, NULL, 'x', 6), (8, NULL, 'b', NULL, NULL);

WITH c AS (SELECT id, g, bi x, g / mod(ti + 1, 0) y FROM lnc) SELECT id FROM c WHERE contains(format_number(x, -1), y) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, g, bi x, g / mod(ti + 1, 0) y FROM lnc) SELECT id FROM c WHERE contains(format_number(x, -1), y) ORDER BY id;

WITH c AS (SELECT id, g, bi x, g / mod(ti + 1, 0) y FROM lnc) SELECT id, contains(format_number(x, -1), y) FROM c ORDER BY id;

WITH c AS (SELECT id, g, bi x, g / mod(ti + 1, 0) y FROM lnc) SELECT id FROM c WHERE contains(CAST(NULLIF(x, x) AS STRING), y) OR id > 6 ORDER BY id;

WITH c AS (SELECT id, g, bi x, g / mod(ti + 1, 0) y FROM lnc) SELECT id FROM c WHERE contains(CAST(x AS STRING), y) OR id > 100 ORDER BY id;

-- (not row 7, whose malformed s raises CAST_INVALID_INPUT: which row Spark reads first would decide the error)
WITH c AS (SELECT id, s, g / mod(ti + 1, 0) y FROM lnc) SELECT id, contains(CAST(CAST(s AS INT) AS STRING), y) FROM c WHERE id <> 7 ORDER BY id;

WITH c AS (SELECT id, s, g / mod(ti + 1, 0) y FROM lnc) SELECT id, contains(CAST(CAST(s AS INT) AS STRING), y) FROM c WHERE id = 8 ORDER BY id;

WITH c AS (SELECT id, s, g / mod(ti + 1, 0) y FROM lnc WHERE s IS NULL) SELECT id, contains(CAST(CAST(s AS INT) AS STRING), y) FROM c ORDER BY id;

-- inlined where it is no conditional branch, the column's foldable parts are folded and a failure raises while
-- optimizing, over no rows too (the column is not deferred then)
WITH c AS (SELECT s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT contains(format_number(x, -1), y) FROM c;

WITH c AS (SELECT s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT contains(format_number(x, -1), y) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT if(id > 100, y, 'z') FROM c WHERE false;

-- (in a CASE or COALESCE, its first condition or argument too, the column is a conditional branch: no fold raises)
WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT CASE WHEN contains(format_number(x, -1), y) THEN 1 END FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT coalesce(contains(format_number(x, -1), y), true) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT if(contains(format_number(x, -1), y), 1, 2) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT CASE WHEN contains(format_number(x, -1), y) THEN 1 END FROM c;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT nvl(contains(format_number(x, -1), y), true) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT coalesce(contains(format_number(x, -1), y), true) FROM c;

-- (the dialect's own CASEs are no conditional: isnan's, flatten's, element_at's, regexp_extract's, count_if's raise
-- the fold; right's too; nvl2 is Spark's If)
WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT isnan(length(contains(format_number(x, -1), y))) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT flatten(array(array(contains(format_number(x, -1), y)))) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT element_at(array(1, 2), length(contains(format_number(x, -1), y))) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT id FROM c WHERE element_at(array(1, 2), length(contains(format_number(x, -1), y))) > 0;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT regexp_extract(contains(format_number(x, -1), y), 'a', 0) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT count_if(contains(format_number(x, -1), y)) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT right(contains(format_number(x, -1), y), 2) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT array_contains(array(1), length(contains(format_number(x, -1), y))) FROM c WHERE false;

WITH c AS (SELECT id, s || CAST('a' AS INT) AS y, bi x FROM lnc) SELECT nvl2(contains(format_number(x, -1), y), 1, 2) FROM c WHERE false;
