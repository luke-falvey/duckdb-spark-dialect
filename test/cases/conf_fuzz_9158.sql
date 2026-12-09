-- Default conf-fuzz findings (seed 9158, D6b): expressions Spark 3.5 never evaluates. PushFoldableIntoBranches and
-- SimplifyConditionals: a call over an If / CaseWhen whose values are all foldable is the If of the call's values, and an
-- If whose values are all equal is that value, so right(s, -1) (If(IsNull(s), NULL, '')) read as a double is NULL
-- and a Divide over it is NULL by NullPropagation; a CASE whose values are all bin is bin under base64 too. A
-- parquet table, not a VALUES list: Spark evaluates a plan over a LocalRelation early (ConvertToLocalRelation).

-- @setup
CREATE TABLE s58_t (id INT, ch STRING, vc STRING, s STRING, k INT) USING parquet;

-- @setup
INSERT INTO s58_t VALUES (1, 'ab', 'x', 'q', 1), (2, NULL, 'y', NULL, 2), (3, '12', NULL, 'r', 3);

SELECT id, (CASE WHEN ch IS NULL THEN NULL ELSE '' END) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id;

SELECT id, if(ch IS NULL, NULL, '') / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id
SELECT id, right(((ch || vc) || 'abc'), -1) / regexp_extract((ch || 100), '([a-z]+)', 5) AS c0 FROM s58_t ORDER BY id;

SELECT id, right(ch, -1) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id;

SELECT id, right(ch, 0) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id;

SELECT id, CAST(right(ch, -1) AS DOUBLE) FROM s58_t ORDER BY id;

SELECT id, right(ch, -1) + regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id;

SELECT id, left(ch, -1) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id;

SELECT id, '' / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58_t ORDER BY id;

-- @setup
CREATE TABLE s58b_t (id INT, b BOOLEAN, vc STRING, s2 STRING, ai ARRAY<INT>, bin BINARY, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO s58b_t VALUES (1, true, 'x', 'p', array(1), X'61', named_struct('a', 1, 'b', 'q')), (2, false, '0', NULL, array(2), X'62', named_struct('a', 2, 'b', 'zz')), (3, NULL, NULL, 'r', NULL, NULL, NULL);

SELECT id, base64(CASE WHEN id > 1 THEN bin WHEN endswith(vc, regexp_extract(st.b, '', 5)) THEN bin ELSE bin END) FROM s58b_t ORDER BY id;

SELECT id, base64(CASE WHEN arrays_overlap(ai, CASE vc WHEN 0 THEN ai ELSE NULL END) THEN bin WHEN endswith(vc, regexp_extract(st.b, '', 5)) THEN bin ELSE bin END) FROM s58b_t ORDER BY id;

SELECT id, base64(CASE WHEN id > 1 THEN bin WHEN endswith(CASE WHEN b THEN 0 WHEN b THEN s2 WHEN b THEN 0 ELSE vc END, regexp_extract(st.b, '', 5)) THEN bin ELSE bin END) FROM s58b_t ORDER BY id;

SELECT id, base64(CASE WHEN id > 1 THEN bin WHEN endswith(vc, regexp_extract(st.b, '', 5)) THEN bin ELSE CASE 0 WHEN st.b THEN bin ELSE bin END END) FROM s58b_t ORDER BY id;

-- @setup
CREATE TABLE s58c_t (id INT, b BOOLEAN, vc STRING, s2 STRING, ai ARRAY<INT>, bin BINARY, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO s58c_t VALUES (1, true, 'x', 'p', array(1), X'61', named_struct('a', 1, 'b', 'q')), (2, false, '0', NULL, array(2), X'62', named_struct('a', 2, 'b', 'zz')), (3, NULL, NULL, 'r', NULL, NULL, NULL);

SELECT id, base64(CASE WHEN arrays_overlap(ai, CASE vc WHEN 0 THEN ai ELSE NULL END) THEN bin WHEN endswith(CASE WHEN b THEN 0 WHEN b THEN s2 WHEN b THEN 0 ELSE vc END, regexp_extract(st.b, '', 5)) THEN bin ELSE CASE 0 WHEN st.b THEN bin ELSE bin END END) FROM s58c_t ORDER BY id;

SELECT id, CASE WHEN id > 1 THEN bin WHEN endswith(vc, regexp_extract(st.b, '', 5)) THEN bin ELSE bin END FROM s58c_t ORDER BY id;

SELECT id, CASE WHEN id > 1 THEN bin WHEN endswith(vc, regexp_extract(st.b, '', 5)) THEN bin ELSE CASE 0 WHEN st.b THEN bin ELSE bin END END FROM s58c_t ORDER BY id;

SELECT id, CASE WHEN id > 1 THEN bin WHEN endswith(vc, regexp_extract(st.b, '', 5)) THEN bin ELSE if(id > 0, bin, bin) END FROM s58c_t ORDER BY id;

-- @setup
CREATE TABLE s58d_t (id INT, s STRING) USING parquet;

-- @setup
INSERT INTO s58d_t VALUES (1, repeat('a', 57)), (2, repeat('b', 114)), (3, repeat('c', 200)), (4, ''), (5, NULL), (6, repeat('d', 56));

SELECT id, base64(s), length(base64(s)) FROM s58d_t ORDER BY id;
