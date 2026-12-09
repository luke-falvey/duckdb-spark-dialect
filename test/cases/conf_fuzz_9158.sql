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

-- PushFoldableIntoBranches pushes only into Spark's supportedUnaryExpression / SupportedBinaryExpr (Substring, Lpad,
-- Repeat, ElementAt, Concat, InitCap, Reverse are not pushed into, so the regexp_extract below still raises), and the
-- pushed values are compared as SimplifyConditionals compares them: Literal equality (-0.0 is 0.0), an If keeping its
-- true value and a CaseWhen its else value (review of seed 9158, live 3.5.10).

-- @setup
CREATE TABLE s58e_t (id INT, ch STRING, d DOUBLE, dt DATE) USING parquet;

-- @setup
INSERT INTO s58e_t VALUES (1, 'ab', 1.5, DATE'2020-01-01'), (2, NULL, -2.0, NULL), (3, 'cd', 0.0, DATE'2021-03-04');

SELECT id, substr(if(ch IS NULL, 'a', 'b'), 5) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, lpad(if(ch IS NULL, 'a', 'b'), 0, 'x') / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, repeat(if(ch IS NULL, 'a', 'b'), 0) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, element_at(array(if(ch IS NULL, 1, 2)), 5) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, substr(nvl2(ch, 'a', 'b'), 5) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, substr(nullif(if(ch IS NULL, 'a', 'b'), 'c'), 5) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, CAST(initcap(if(ch IS NULL, 'a', 'b')) AS INT) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, CAST(reverse(if(ch IS NULL, 'a', 'b')) AS INT) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, CAST(upper(if(ch IS NULL, 'a', 'b')) AS INT) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, CAST(lower(if(ch IS NULL, 'a', 'b')) AS INT) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, CASE WHEN id > 1 THEN CAST(-1 AS DOUBLE) ELSE CAST(1 AS DOUBLE) END * 0.0D FROM s58e_t ORDER BY id;

SELECT id, CASE WHEN id > 1 THEN CAST(1 AS DOUBLE) ELSE CAST(-1 AS DOUBLE) END * 0.0D FROM s58e_t ORDER BY id;

SELECT id, CASE WHEN id = 1 THEN CAST(-1 AS DOUBLE) WHEN id = 2 THEN 1D ELSE 2D END * 0.0D FROM s58e_t ORDER BY id;

SELECT id, if(id > 1, CAST(-1 AS DOUBLE), CAST(1 AS DOUBLE)) * 0.0D FROM s58e_t ORDER BY id;

SELECT id, if(id > 1, CAST(1 AS DOUBLE), CAST(-1 AS DOUBLE)) * 0.0D FROM s58e_t ORDER BY id;

SELECT id, CAST(sqrt(if(ch IS NULL, 4D, 9D)) AS INT) FROM s58e_t ORDER BY id;

SELECT id, year(if(ch IS NULL, DATE'2020-01-01', DATE'2020-06-01')) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, (round(if(ch IS NULL, 1.4D, 1.3D), 0) + CAST(NULL AS DOUBLE)) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, try_divide(if(ch IS NULL, 1, 2), 0) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, (if(ch IS NULL, 1, 2) div 0) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, (if(ch IS NULL, 1, 2) % 0) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, (pmod(if(ch IS NULL, 1, 2), 0)) / regexp_extract((ch || 100), '([a-z]+)', 5) FROM s58e_t ORDER BY id;

SELECT id, right('abcdef', CAST(id AS INT) - 2), right('abcdef', -id), right(ch, id) FROM s58e_t ORDER BY id;

-- Review of the push's whitelist: a DuckDB call a dialect macro applies (unix_date's d - DATE'1970-01-01',
-- date_from_unix_date's DATE'1970-01-01' + n, date_trunc's upper of the unit) is not a Spark expression Spark pushes
-- into, so the raising condition stays; lcase / ucase (Lower / Upper) and a struct field (GetStructField) are.

-- @setup
CREATE TABLE s58f_t (s STRING, ai ARRAY<INT>, x INT, d DATE, ts TIMESTAMP) USING parquet;

-- @setup
INSERT INTO s58f_t VALUES ('a', array(1), 1, DATE'2020-01-01', TIMESTAMP'2020-01-01 10:00:00');

SELECT unix_date(if(regexp_extract(s, '(a)', 5) = '', DATE'2020-01-01', DATE'2020-01-02')) * 0 FROM s58f_t;

SELECT unix_date(if(regexp_extract(s, '(a)', 5) = '', DATE'2020-01-01', DATE'2020-01-02')) > 0 FROM s58f_t;

SELECT year(date_from_unix_date(if(regexp_extract(s, '(a)', 5) = '', 0, 1))) FROM s58f_t;

SELECT date_trunc(if(regexp_extract(s, '(a)', 5) = '', 'year', 'YEAR'), ts) FROM s58f_t;

SELECT lcase(if(regexp_extract(s, '(a)', 5) = '', 'a', 'A')) FROM s58f_t;

SELECT ucase(if(regexp_extract(s, '(a)', 5) = '', 'a', 'A')) FROM s58f_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', named_struct('a', 1, 'b', 1), named_struct('a', 1, 'b', 2)).a FROM s58f_t;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) * 0 FROM s58f_t;
