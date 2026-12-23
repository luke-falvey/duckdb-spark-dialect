-- Operands Spark never evaluates (nightly seed 9180 and tables conf-fuzz 109183). Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE cop (id INT, g STRING, k INT, b BOOLEAN, big INT, s STRING, ai ARRAY<INT>, ast ARRAY<STRING>) USING parquet;

-- @setup
INSERT INTO cop SELECT * FROM VALUES (1, 'x', 1, true, 5, 'a', array(1, 2), array('p')), (2, 'y', NULL, false, 2147483647, 'b', NULL, NULL), (3, 'x', 2, true, 0, 'c', array(3), array('q', NULL)), (4, NULL, 1, false, 2147483647, NULL, array(), array()) AS v(id, g, k, b, big, s, ai, ast);

-- And / Or skip an IN's items where the left side decides (conf-fuzz 209180, ANSI)
SELECT g, some(b AND 1 IN (id + big)) FROM cop GROUP BY g ORDER BY g;

SELECT g, some((b AND (-1 NOT IN ((id + big))))) AS a0, count_if(b) AS a1 FROM cop GROUP BY g ORDER BY g;

SELECT id, b AND 1 IN (id + big, 3) FROM cop ORDER BY id;

SELECT id, b AND k IN (id + big) FROM cop ORDER BY id;

SELECT id, NOT b OR 1 IN (id + big) FROM cop ORDER BY id;

SELECT max(b AND 1 IN (id + big)) FILTER (WHERE id < 9) FROM cop;

-- (the left side does not decide, or the sum is a repeated subexpression: raised under ANSI)
SELECT id, b OR 1 IN (id + big) FROM cop ORDER BY id;

SELECT id, 1 IN (id + big) AND b FROM cop ORDER BY id;

SELECT id, b AND 1 IN (id + big), b AND 2 IN (id + big) FROM cop ORDER BY id;

SELECT id, b AND 1 IN (id + big, id + big) FROM cop ORDER BY id;

-- equal values of a CASE once BooleanSimplification has run: no condition is evaluated (tables conf-fuzz 109180)
SELECT id FROM cop WHERE CASE WHEN id > 3 THEN (b AND b) WHEN CAST(regexp_extract(s, '', 1) AS BOOLEAN) THEN b WHEN startswith(g, NULL) THEN NULL ELSE b END ORDER BY id;

SELECT id, CASE WHEN regexp_extract(s, '', 1) = 'x' THEN (b OR b) ELSE b END FROM cop ORDER BY id;

SELECT id, if(regexp_extract(s, '', 1) = 'x', b AND (b OR k > 1), b) FROM cop ORDER BY id;

SELECT id, if(regexp_extract(s, '', 1) = 'x', b OR (k > 1 AND b), b) FROM cop ORDER BY id;

SELECT id, if(regexp_extract(s, '', 1) = 'x', b AND k > 1 AND b, b AND k > 1) FROM cop ORDER BY id;

SELECT id, if(regexp_extract(s, '', 1) = 'x', b AND k > 1, b) FROM cop ORDER BY id;

SELECT id, if(regexp_extract(s, '', 1) = 'x', b OR (b OR k > 1), b) FROM cop ORDER BY id;

SELECT id, CASE WHEN regexp_extract(s, '', 1) = 'x' THEN (b AND b) END FROM cop ORDER BY id;

SELECT id, b AND b, b OR b, b AND (b OR k > 1), b OR (b AND k > 1) FROM cop ORDER BY id;

-- coalesce whose first argument is the array constructor, in a branch: its out-of-range item is NULL
SELECT id, CASE WHEN b THEN 's' ELSE coalesce(array('q'), ast)[5] END FROM cop ORDER BY id;

SELECT id, CASE WHEN b THEN 's' ELSE coalesce(NULL, array(g), ast)[5] END FROM cop ORDER BY id;

SELECT id, CASE WHEN b THEN 1 ELSE ifnull(array(1), ai)[-1] END FROM cop ORDER BY id;

SELECT id, CASE WHEN b THEN 1 ELSE coalesce(array(7), ai)[0] END FROM cop ORDER BY id;

-- (raised under ANSI: array() is cast to the other type, another function's array, not the first argument, no branch)
SELECT id, CASE WHEN b THEN 's' ELSE nvl(array(), ast)[5] END FROM cop ORDER BY id;

SELECT id, CASE WHEN b THEN 1 ELSE nvl(array(), ai)[5] END FROM cop ORDER BY id;

SELECT id, CASE WHEN b THEN 's' ELSE coalesce(split('a,b', ','), ast)[5] END FROM cop ORDER BY id;

SELECT id, CASE WHEN b THEN 's' ELSE coalesce(ast, array('q'))[5] END FROM cop ORDER BY id;

SELECT coalesce(array('q'), ast)[5] FROM cop;

-- (array() is ARRAY<STRING>, no cast: conf-fuzz 209180)
-- @setup
SET spark.sql.legacy.createEmptyCollectionUsingStringType = true;

SELECT g, avg(CASE WHEN b THEN k ELSE nvl(array(), ast)[5] END) FROM cop GROUP BY g ORDER BY g;

SELECT g, k, avg(CASE WHEN b THEN k ELSE locate(nvl(array(), ast)[5], sha2('', '256')) END) AS a0, grouping_id() AS gid FROM cop GROUP BY ROLLUP(g, k) ORDER BY g, k, gid;

SELECT id, CASE WHEN b THEN 1 ELSE nvl(array(), ai)[5] END FROM cop ORDER BY id;

-- @setup
RESET spark.sql.legacy.createEmptyCollectionUsingStringType;

-- what folds to NULL <=> a value Spark declares not nullable, in a branch: false, the value never evaluated
SELECT id FROM cop WHERE CASE k WHEN CASE WHEN forall(ai, x -> x IS NULL) THEN id WHEN forall(ai, x -> x = 0) THEN 1 ELSE (id & k) END THEN b ELSE equal_null(array_remove(ai, NULL)[3], element_at(array(1, 2, 3), 0)) END ORDER BY id;

SELECT id, CASE WHEN k = id THEN b ELSE CAST(NULL AS INT) <=> element_at(array(1, 2, 3), 0) END FROM cop ORDER BY id;

SELECT id, CASE WHEN k = id THEN b ELSE array_remove(ai, NULL)[3] <=> element_at(array(1, 2, 3), 9) END FROM cop ORDER BY id;

SELECT id, if(b, b, NOT (CAST(NULL AS INT) <=> element_at(array(1, 2, 3), 0))) FROM cop ORDER BY id;

SELECT id, CASE WHEN k = id THEN b ELSE k <=> element_at(array(1, 2, 3), 0) END FROM cop ORDER BY id;

SELECT CAST(NULL AS INT) <=> element_at(array(1, 2, 3), 0) FROM cop;

SELECT id FROM cop WHERE array_remove(ai, NULL)[3] <=> element_at(array(1, 2, 3), 0);
