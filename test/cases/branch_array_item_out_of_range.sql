-- An item of the array constructor at a literal ordinal out of range in a conditional's branch: ConstantFolding only
-- tags its failing fold, and SimplifyExtractValueOps then makes it a NULL literal, so once SimplifyConditionals has
-- replaced if(CAST(NULL AS BOOLEAN), g, array(NULL)[3]) by that branch it is NULL (IS NULL true, || NULL). Outside a
-- conditional ConstantFolding raises it first, and NullPropagation reads it as not nullable under ANSI (4b conf-fuzz
-- seed 9177). Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE bai (id INT, k INT, g STRING, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO bai SELECT * FROM VALUES (1, 1, 'x', true), (2, NULL, NULL, false), (3, 2, 'y', NULL), (4, 3, 'z', true) AS v(id, k, g, b);

SELECT id FROM bai WHERE if(CAST(NULL AS BOOLEAN), g, array(NULL)[3]) IS NULL ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), g, array(NULL)[3]) || ascii(g) FROM bai ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), g, array(NULL)[3]) FROM bai ORDER BY id;

SELECT id, if(b, g, array(NULL)[3]) FROM bai ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), g, array(1)[3]) FROM bai ORDER BY id;

SELECT id, coalesce(g, array(NULL)[3]) FROM bai ORDER BY id;

SELECT id FROM bai WHERE if(b, g, array(NULL)[3]) IS NULL ORDER BY id;

SELECT id FROM bai WHERE CAST(array(NULL)[3] AS STRING) IS NULL ORDER BY id;

SELECT id FROM bai WHERE array(1)[3] IS NULL ORDER BY id;

SELECT id, if(b, 'q', array(1, k)[5]) IS NULL FROM bai ORDER BY id;

SELECT id, if(true, 'a', array(1)[3]) FROM bai ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), g, array(NULL)[0]) IS NULL FROM bai ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), g, array('x')[0]) IS NULL FROM bai ORDER BY id;

SELECT id, CASE WHEN id > 100 THEN array(1)[3] END IS NULL FROM bai ORDER BY id;

SELECT id, coalesce(array(1)[3], 7) FROM bai ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), k, array(1, 2)[-1]) + 1 FROM bai ORDER BY id;

SELECT id, if(CAST(NULL AS BOOLEAN), g, element_at(array('a'), 3)) IS NULL FROM bai ORDER BY id;
