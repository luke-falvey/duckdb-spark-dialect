-- @matrix spark.sql.ansi.enabled=false,true
-- @matrix spark.sql.charAsVarchar=false,true
-- size / a map lookup of a struct's field above an outer join whose ON holds a conjunct that is no comparison: which
-- struct fields the join reads was asked of the comparisons only, an INTERNAL error (conf-fuzz seed 209181)

-- @setup
CREATE TABLE ojb (id INT, k INT, b BOOLEAN, ch STRING, st STRUCT<a: INT, c: STRING>) USING parquet;

-- @setup
INSERT INTO ojb VALUES (1, 1, true, 'a', named_struct('a', 5, 'c', 'x')), (2, 2, false, 'b', NULL), (3, 3, NULL, 'c', named_struct('a', NULL, 'c', 'y'));

SELECT size(map(a.id, b.st.a)) FROM ojb a JOIN ojb b ON a.k = b.k AND a.b;

SELECT size(map(a.id, b.st.a)) FROM ojb a LEFT JOIN ojb b ON a.k = b.k AND a.b;

SELECT a.id, b.id, size(map(coalesce(a.ch, 'n'), b.st.a)) FROM ojb a FULL JOIN ojb b ON a.k = b.k AND a.b;

SELECT size(map('k', b.st.a)) FROM ojb a FULL JOIN ojb b ON a.k = b.k AND a.b;

SELECT size(map('k', b.st.a)), b.st.c FROM ojb a FULL JOIN ojb b ON a.k = b.k AND (a.b OR b.st.a IS NULL);

SELECT size(map('k', b.st.a)) FROM ojb a FULL JOIN ojb b ON a.k = b.k AND b.st.a IS NOT NULL;

SELECT size(map('k', b.st.a)) FROM ojb a RIGHT JOIN ojb b ON a.k = b.k AND b.b AND a.st.a IS NOT NULL;

SELECT map('k', b.st.a)['k'] FROM ojb a FULL JOIN ojb b ON a.k = b.k AND a.b;

-- @setup
DROP TABLE ojb;
