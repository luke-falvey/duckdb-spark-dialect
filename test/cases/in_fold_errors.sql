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

SELECT id, i NOT IN (1, 2) FROM ifo ORDER BY id;

SELECT count_if(s = regexp_extract('0', '', 3)) FROM ifo WHERE false;

SELECT count_if(s = regexp_extract('0', '', 3)) AS c FROM ifo WHERE false;

SELECT regexp_substr(s, regexp_extract('0', '', 3)) FROM ifo WHERE false;

SELECT regexp_substr(s, regexp_extract('0', '', 3)) AS r FROM ifo WHERE false;

SELECT split_part(CAST(NULL AS STRING), regexp_extract('0', '', 3), i) FROM ifo WHERE false;

SELECT nvl(s, regexp_extract('0', '', 3)) FROM ifo WHERE false;

SELECT i NOT IN (length(regexp_extract('0', '', 3)), 2) FROM ifo WHERE false;

SELECT upper(decode(i, 1, regexp_extract('0', '', 3), 'z')) FROM ifo WHERE false;

SELECT date_format(CAST(NULL AS DATE), regexp_extract('0', '', 3)) FROM ifo WHERE false;

SELECT from_unixtime(CAST(NULL AS BIGINT), regexp_extract('0', '', 3)) FROM ifo WHERE false

-- In below a conditional the user wrote whose condition is constant: ConstantFolding folded its items as conditional
-- branches (and keeps what failed), so the In that SimplifyConditionals leaves does not raise

SELECT id, NOT if(true, i IN (i, CAST('a' AS INT)), false) FROM ifo WHERE false;

SELECT id, NOT if(true, i IN (i, CAST('a' AS INT)), false) AS x FROM ifo WHERE false;

SELECT id, if(true, i NOT IN (CAST(s AS INT), CAST('a' AS INT)), false) AS x FROM ifo WHERE false;

SELECT id FROM ifo WHERE CASE WHEN 1 = 1 THEN i IN (CAST('a' AS INT), 2) END;

SELECT id, NOT decode(1, 1, i IN (i, CAST('a' AS INT)), false) FROM ifo WHERE false;

SELECT id, NOT if(i > 0, i IN (i, CAST('a' AS INT)), false) FROM ifo WHERE false;
