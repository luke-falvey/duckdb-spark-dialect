-- ConstantFolding raises an argument of array_contains, array_position, split_part, get_json_object, element_at or
-- try_element_at that fails when folded: none of them is a conditional in Spark, so the CASEs the dialect binds for
-- them are not either, and their children are folded over no rows too. Except where NullPropagation makes the call
-- NULL first (a NULL literal input of a null-intolerant call), and under a conditional the user wrote (If, CaseWhen,
-- Coalesce, Nvl2), whose children are folded as conditional branches. Live Spark 3.5.10.

-- @setup
CREATE TABLE cfe (id INT, i INT, s STRING, ai ARRAY<INT>, m MAP<STRING, INT>) USING parquet;

-- @setup
INSERT INTO cfe VALUES (1, 1, 'a,b', array(1, 2), map('a', 1)), (2, NULL, NULL, NULL, NULL);

SELECT array_contains(ai, length(regexp_extract('0', '', 3))) FROM cfe WHERE false;

SELECT array_contains(ai, length(regexp_extract('0', '', 3))) AS x FROM cfe WHERE false;

SELECT upper(CAST(array_contains(ai, length(regexp_extract('0', '', 3))) AS STRING)) FROM cfe WHERE false;

SELECT id FROM cfe WHERE array_contains(ai, length(regexp_extract('0', '', 3)));

SELECT id FROM cfe WHERE i > 5 AND array_contains(ai, length(regexp_extract('0', '', 3)));

SELECT array_position(ai, length(regexp_extract('0', '', 3))) FROM cfe WHERE false;

SELECT id FROM cfe WHERE array_position(ai, length(regexp_extract('0', '', 3))) > 0 AND i > 5;

SELECT split_part(s, regexp_extract('0', '', 3), 1) FROM cfe WHERE false;

SELECT get_json_object(s, regexp_extract('0', '', 3)) FROM cfe WHERE false;

SELECT element_at(m, regexp_extract('0', '', 3)) FROM cfe WHERE false;

SELECT try_element_at(m, regexp_extract('0', '', 3)) FROM cfe WHERE false;

SELECT element_at(m, regexp_extract('0', '', 3)) FROM cfe WHERE i > 5;

SELECT array_contains(ai, CAST('a' AS INT)) FROM cfe WHERE false;

SELECT array_contains(CAST(NULL AS ARRAY<INT>), length(regexp_extract('0', '', 3))) FROM cfe WHERE false;

SELECT array_position(CAST(NULL AS ARRAY<INT>), length(regexp_extract('0', '', 3))) FROM cfe WHERE false;

SELECT split_part(CAST(NULL AS STRING), regexp_extract('0', '', 3), 1) FROM cfe WHERE false;

SELECT element_at(CAST(NULL AS MAP<STRING, INT>), regexp_extract('0', '', 3)) FROM cfe WHERE false;

SELECT if(i > 0, array_contains(ai, length(regexp_extract('0', '', 3))), false) FROM cfe WHERE false;

SELECT nvl2(s, array_contains(ai, length(regexp_extract('0', '', 3))), false) FROM cfe WHERE false;

SELECT coalesce(s, get_json_object(s, regexp_extract('0', '', 3))) FROM cfe WHERE false;

SELECT CASE WHEN i > 0 THEN split_part(s, regexp_extract('0', '', 3), 1) END FROM cfe WHERE false;

SELECT CASE WHEN i > 0 THEN element_at(m, regexp_extract('0', '', 3)) END AS v FROM cfe WHERE false;

SELECT id, array_contains(ai, i), array_position(ai, 2), split_part(s, ',', 2), element_at(m, 'a'), try_element_at(ai, 5) FROM cfe ORDER BY id;

SELECT id, get_json_object('{"a": 1}', '$.a'), split_part(s, ',', -1) FROM cfe ORDER BY id;

-- a call under a conditional the user wrote whose condition is constant: ConstantFolding folded its children as
-- conditional branches (and keeps what failed), so the call that SimplifyConditionals leaves does not raise

SELECT NOT if(true, array_contains(ai, length(regexp_extract('0', '', 3))), false) FROM cfe WHERE false;

SELECT NOT if(true, array_contains(ai, length(regexp_extract('0', '', 3))), false) AS x FROM cfe WHERE false;

SELECT id FROM cfe WHERE if(true, array_contains(ai, length(regexp_extract('0', '', 3))), false) AND i > 5;

SELECT CASE WHEN true THEN split_part(s, regexp_extract('0', '', 3), 1) END || 'a' FROM cfe WHERE false;

SELECT if(false, 0, array_position(ai, length(regexp_extract('0', '', 3)))) + 1 FROM cfe WHERE false;

SELECT CASE WHEN 1 = 0 THEN 'q' ELSE get_json_object(s, regexp_extract('0', '', 3)) END || 'a' FROM cfe WHERE false;

SELECT upper(if(true, get_json_object(s, regexp_extract('0', '', 3)), 'q')) FROM cfe WHERE false;

SELECT NOT nullif(array_contains(ai, length(regexp_extract('0', '', 3))), NULL) FROM cfe WHERE false;

SELECT sum(if(true, array_position(ai, length(regexp_extract('0', '', 3))), 0)) FROM cfe WHERE false;

SELECT if(true, element_at(m, regexp_extract('0', '', 3)), 0) = 1 FROM cfe WHERE false;

SELECT if(true, array_contains(ai, length(regexp_extract('0', '', 3))), false) AS x FROM cfe WHERE false;

SELECT NOT decode(1, 1, array_contains(ai, length(regexp_extract('0', '', 3))), false) FROM cfe WHERE false;

SELECT NOT decode(NULL, NULL, array_contains(ai, length(regexp_extract('0', '', 3))), false) AS x FROM cfe WHERE false;

SELECT NOT decode(2, 1, false, array_contains(ai, length(regexp_extract('0', '', 3)))) FROM cfe WHERE false;

SELECT decode(2, 1, 'q', split_part(s, regexp_extract('0', '', 3), 1)) || 'a' FROM cfe WHERE false;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW cfe_v AS SELECT id, array_contains(ai, length(regexp_extract('0', '', 3))) AS x FROM cfe;

SELECT x FROM cfe_v WHERE false;

SELECT id FROM cfe_v WHERE id > 5;

SELECT right(split_part(s, regexp_extract('0', '', 3), 1), 2) FROM cfe WHERE false;

SELECT right(get_json_object(s, regexp_extract('0', '', 3)), i) AS r FROM cfe WHERE false;

SELECT right(split_part(s, regexp_extract('0', '', 3), 1), 2) || 'a' FROM cfe WHERE false;

SELECT regr_avgx(array_position(ai, length(regexp_extract('0', '', 3))), i) FROM cfe WHERE false;

SELECT regr_avgy(i, array_position(ai, length(regexp_extract('0', '', 3)))) FROM cfe WHERE false;

SELECT regr_sxx(CAST(array_position(ai, length(regexp_extract('0', '', 3))) AS DOUBLE), 1.0D) FROM cfe WHERE false;

SELECT regr_syy(CAST(array_position(ai, length(regexp_extract('0', '', 3))) AS DOUBLE), 1.0D) FROM cfe WHERE false;

SELECT regr_avgx(array_position(ai, length(regexp_extract('0', '', 3))), i) OVER () FROM cfe WHERE false;

SELECT regr_slope(CAST(array_position(ai, length(regexp_extract('0', '', 3))) AS DOUBLE), 1.0D) FROM cfe WHERE false;

-- array_position under a conditional over rows: the value is evaluated where a row reaches the call (DuckDB's
-- list_position would prune a call whose statistics never match without evaluating it)

SELECT id, if(i > 0, array_position(ai, length(regexp_extract('0', '', 3))), 0) FROM cfe ORDER BY id;

SELECT id, CASE WHEN i > 0 THEN array_position(ai, length(regexp_extract('0', '', 3))) END FROM cfe ORDER BY id;

SELECT id, nvl2(s, array_position(ai, length(regexp_extract('0', '', 3))), 0) FROM cfe ORDER BY id;

SELECT id, if(i > 5, array_position(ai, length(regexp_extract('0', '', 3))), 0) FROM cfe ORDER BY id;

SELECT id, array_position(ai, 2), array_position(ai, 7), array_position(ai, length('ab')) FROM cfe ORDER BY id;
