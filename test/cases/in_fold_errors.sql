-- ConstantFolding raises an IN list item that fails when folded: In is no conditional, so the dialect's ordered
-- evaluation (a CASE WHEN v IS NULL THEN NULL WHEN v = item THEN true ... ELSE v IN (..)) is not one either: its
-- children are folded as In's, over no rows too and whatever the value (a VOID value that is always NULL). Except an
-- In of a NULL literal value, which NullPropagation makes NULL first. Live Spark 3.5.10.

-- @setup
CREATE TABLE ifo (id INT, i INT, f DOUBLE, s STRING) USING parquet;

-- @setup
INSERT INTO ifo VALUES (1, 1, 1.0, 'a'), (2, NULL, CAST('NaN' AS DOUBLE), '2');

SELECT id FROM ifo WHERE CAST(if(isnan(f), NULL, array(NULL))[2] AS INT) NOT IN (CAST(s AS INT), NULL, CAST('a' AS INT));

SELECT id FROM ifo WHERE CAST(NULL AS INT) NOT IN (CAST(s AS INT), CAST('a' AS INT)) ORDER BY id;

SELECT id FROM ifo WHERE i NOT IN (CAST(s AS INT), NULL, CAST('a' AS INT));

SELECT id FROM ifo WHERE CAST(if(isnan(f), NULL, array(NULL))[2] AS INT) IN (CAST(s AS INT), CAST('a' AS INT));

SELECT id, CAST(if(isnan(f), NULL, array(NULL))[2] AS INT) NOT IN (CAST(s AS INT), CAST('a' AS INT)) FROM ifo;

SELECT id, i NOT IN (CAST(s AS INT), CAST('a' AS INT)) FROM ifo WHERE false;

SELECT id, i NOT IN (s, CAST('a' AS INT)) FROM ifo WHERE false;

SELECT id, i IN (CAST('a' AS INT), 2) FROM ifo WHERE false;

SELECT id, i IN (CAST(s AS INT), 2) FROM ifo ORDER BY id;

SELECT id, i NOT IN (1, 2) FROM ifo ORDER BY id
