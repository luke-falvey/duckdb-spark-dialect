-- Spark grammar forms the dialects rewrite at token level (src/spark_tokenizer.cpp, RewriteGrammarForms /
-- RewriteRowConstructors), with the neighbouring forms each rewrite must leave alone (duckdb-peg-parser-expert
-- review findings of phase 5).

-- @setup
CREATE TEMPORARY VIEW w AS SELECT * FROM VALUES (1, named_struct('f', 5)) AS w(a, u);

-- @setup
CREATE TEMPORARY VIEW u AS SELECT * FROM VALUES (1, 3) AS u(a, b);

-- @setup
CREATE TEMPORARY VIEW nt1 AS SELECT * FROM VALUES (1, 'a'), (2, 'b') AS nt1(k, v);

-- @setup
CREATE TEMPORARY VIEW nt2 AS SELECT * FROM VALUES (1, 'x'), (3, 'y') AS nt2(k, w);

-- ===== JOIN without a condition / CROSS JOIN ... ON =====
SELECT * FROM nt1 JOIN nt2 ORDER BY 1, 3;

SELECT * FROM nt1 cross join nt2 on (nt1.k = nt2.k);

SELECT count(*) FROM nt1 natural full outer join nt2;

SELECT * FROM nt1 NATURAL JOIN nt2 JOIN nt1 AS t2 ORDER BY 3;

SELECT * FROM nt1 JOIN VALUES (1, true), (3, true) AS b(k, f) ON nt1.k = b.k;

SELECT * FROM nt1 JOIN LATERAL (SELECT nt1.k + 1 AS z) ORDER BY 1;

SELECT * FROM nt1 LEFT JOIN LATERAL (SELECT count(*) AS cnt FROM nt2 WHERE nt1.k = nt2.k) ORDER BY 1;

-- ===== row constructor with field names =====
SELECT (1 AS a, 'x' AS b) AS s;

SELECT (1 AS a, 'x') AS s;

SELECT (1 AS x, k, v) FROM nt1 ORDER BY k;

SELECT ((1 AS a, 2 AS b) AS s, 3 AS t) AS r;

SELECT * FROM VALUES ('one', 1 AS one), ('two', 2) AS data(a, b);

SELECT aggregate(array(1, 2, 3), (0 AS sum, 0 AS n), (acc, x) -> (acc.sum + x, acc.n + 1), acc -> acc.sum / acc.n) AS v;

SELECT * FROM VALUES (1, 10), (2, 20) AS t(a, b) PIVOT (sum(b) FOR a IN (1 AS one, 2 AS two));

SELECT * FROM VALUES (1, 2) AS t(a, b) UNPIVOT (v FOR k IN (a AS x, b AS y)) ORDER BY k;

-- ===== VALUES rows without parentheses =====
SELECT * FROM VALUES 1, -2 AS v(c);

SELECT * FROM VALUES 1 IN (1, 2) AS v(c);

SELECT * FROM VALUES 'a' LIKE 'a', 'b' LIKE 'c' AS v(c);

SELECT * FROM VALUES 1 IS NULL AS v(c);

-- ===== qualified stars, IDENTIFIER, extract =====
-- (alias.struct_col.* is left to DuckDB, which rejects a star with two qualifiers: Spark expands the struct)
SELECT u.* FROM w JOIN u ON w.a = u.a;

SELECT * FROM IDENTIFIER('n' || 't' || '1') ORDER BY k;

SELECT extract('year', DATE'2020-03-04'), extract('doy', DATE'2020-03-04');

-- ===== generators as relations, relation aliases of column names only =====
SELECT * FROM explode(array(1, 2)), explode(array(3, 4)) ORDER BY 1, 2;

SELECT * FROM explode(array(1, 2)) AS t, LATERAL explode(array(3 * t.col, 4 * t.col)) ORDER BY 1, 2;

SELECT * FROM nt1, LATERAL posexplode(array(k, k + 10)) t(pos, c) ORDER BY 1, 3;

SELECT * FROM nt1 LEFT JOIN LATERAL explode(array(k)) t(c) ON nt1.k = c ORDER BY 1;

SELECT t.* FROM nt1, LATERAL stack(2, 'Key', k, 'Value', k) t ORDER BY 1, 2;

SELECT k, explode(array(k, k)) FROM nt1 ORDER BY 1;

SELECT posexplode(array(10, 20)) AS (pos, val);

SELECT my_col FROM (VALUES (1), (2), (1) AS (my_col)) GROUP BY 1 ORDER BY 1;

SELECT * FROM VALUES (1, 2) AS t(x, all);

SELECT 1 IS DISTINCT FROM 2, explode(array(1, 2)) FROM VALUES (1) t(x);

SELECT * FROM VALUES (array(1, 2)) AS t(a), LATERAL explode(a) e(v);

SELECT * FROM VALUES (1, 'a') AS t(Key, Value);

-- ===== special datetime literal values =====
SELECT DATE 'epoch', TIMESTAMP 'epoch', date 'tomorrow' - date 'yesterday' AS two_days, DATE 'today' = current_date AS today;

-- ===== postfix NULL treatment without OVER =====
SELECT first(a) IGNORE NULLS AS f, last(a) IGNORE NULLS AS l, first(a) RESPECT NULLS AS r FROM VALUES (NULL), (1), (2) t(a);

SELECT nth_value(a, 2) IGNORE NULLS OVER (ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n FROM VALUES (NULL, 1), (1, 2), (2, 3) t(a, o) ORDER BY 1;

SELECT TIMESTAMP 'tomorrow' > TIMESTAMP 'today' AS a, TIMESTAMP 'today' > TIMESTAMP 'yesterday' AS b, unix_timestamp(TIMESTAMP 'epoch') AS epoch, TIMESTAMP_LTZ 'epoch' = timestamp_seconds(0) AS ltz;

SELECT DATE 'today' = current_date() AS a FROM (SELECT DATE '2000-01-01' AS current_date);

SELECT DATE 'today +01:00' = current_date() AS a, DATE 'yesterday Europe/Paris' < current_date() AS b;

SELECT DATE 'today garbage';

SELECT TIMESTAMP 'now UTC';

-- ===== self-joins without an alias, FROM as an implicit alias, digit-led identifiers =====
SELECT * FROM nt1 LEFT SEMI JOIN nt1 ORDER BY 1;

SELECT * FROM nt1 LEFT ANTI JOIN nt1;

SELECT count(*) FROM from nt1;

SELECT 2012_s FROM VALUES (7) AS t(`2012_s`);

SELECT 5 AS 2012_s, 2012_s + 1 AS b;

-- @setup
CREATE TEMPORARY VIEW dropme AS SELECT 1 AS a;

-- @setup
DROP TABLE dropme;

SELECT count(*) FROM (SHOW TABLES LIKE 'dropme');

-- ===== struct stars, percentile_cont over a window, UNPIVOT of value sets with NULLs =====
-- @setup
CREATE TEMPORARY VIEW tx AS SELECT 1 AS id, named_struct('C', 'cc', 'D', 'dd') AS st, 'a' AS y;

SELECT struct(*) AS s FROM tx;

SELECT id, STRUCT(st.*, CAST(id AS STRING) AS e) AS nst FROM tx;

SELECT id, STRUCT(CAST(id AS STRING) AS aa, st.*) AS nst FROM tx;

SELECT struct(id + 1, st.*) AS s FROM tx;

SELECT w.u.* FROM w JOIN u ON w.a = u.a;

SELECT k, percentile_cont(0.25) WITHIN GROUP (ORDER BY k) OVER (PARTITION BY v) AS p FROM nt1 ORDER BY k;

SELECT k, percentile_cont(0.25) WITHIN GROUP (ORDER BY k DESC) OVER () AS p FROM nt1 ORDER BY k;

SELECT * FROM VALUES ('dotNET', 15000, NULL, 48000, 1) AS t(course, earnings2012, sales2012, earnings2013, sales2013) UNPIVOT ((earnings, sales) FOR year IN ((earnings2012, sales2012), (earnings2013, sales2013) AS y13)) ORDER BY year;

SELECT TIMESTAMP_NTZ 'epoch' AS e, typeof(TIMESTAMP_NTZ 'today') AS t, TIMESTAMP_NTZ 'tomorrow' > TIMESTAMP_NTZ 'today' AS a, typeof(TIMESTAMP_NTZ 'now') AS n;

-- ===== CREATE TABLE LIKE =====
-- @setup
CREATE TABLE like_src (a INT COMMENT 'ca', b CHAR(3), c VARCHAR(5), p INT) USING parquet PARTITIONED BY (p) COMMENT 'table comment' TBLPROPERTIES ('k1' = 'v1');

-- @setup
CREATE TABLE like_t2 LIKE like_src;

-- @setup
CREATE TABLE IF NOT EXISTS like_t2 LIKE like_src;

DESCRIBE like_t2;

SHOW TBLPROPERTIES like_t2;

-- @setup
INSERT INTO like_t2 VALUES (1, 'x', 'y', 2);

SELECT * FROM like_t2;

-- @setup
CREATE TABLE like_t3 LIKE like_src USING json TBLPROPERTIES ('k2' = 'v2');

SHOW TBLPROPERTIES like_t3;

CREATE TABLE like_t5 LIKE like_nosuch;

-- ===== CHAR comparisons (ApplyCharTypePadding), CHAR columns of views and ADD COLUMNS =====
-- @setup
CREATE TABLE cmp_t (c7 CHAR(7), c8 CHAR(8), v VARCHAR(6), s STRING) USING parquet;

-- @setup
INSERT INTO cmp_t VALUES ('N', 'N', 'N', 'N'), ('NetEas ', 'NetEas ', 'Spark', 'NetEas ');

SELECT c7 = c8, c8 = c7, c7 = s, c7 = 'N', c7 IN ('N', 'x'), c7 = v, upper(c7) = upper(c8), c7 < c8, c8 < c7, c7 <=> c8, c7 IN (c8) FROM cmp_t ORDER BY s;

SELECT x FROM (SELECT c7 AS x FROM cmp_t UNION ALL SELECT c8 FROM cmp_t) ORDER BY length(x), x;

SELECT coalesce(c7, c8) AS a, CASE WHEN true THEN c7 ELSE c8 END AS b, typeof(coalesce(c7, s)) AS t FROM cmp_t ORDER BY s;

SELECT * FROM (SELECT c7 AS a, c8 FROM cmp_t) WHERE a = c8 ORDER BY a;

-- @setup
CREATE VIEW cmp_v AS SELECT c7, v, upper(c7) AS u FROM cmp_t;

DESCRIBE cmp_v;

-- @setup
ALTER TABLE cmp_t ADD COLUMNS (d CHAR(5), e VARCHAR(3));

DESCRIBE cmp_t;

-- ===== aggregate / reduce: the merge struct takes the zero's field names by position =====
SELECT aggregate(array(1, 2, 3), (0 AS sum, 0 AS n), (acc, x) -> (acc.sum + x, acc.n + 1), acc -> acc.sum / acc.n) AS v;

SELECT reduce(array(1, 2), (0 AS a, 'x' AS b), (acc, x) -> (acc.a + x, concat(acc.b, 'y'))) AS v;

-- ===== from_json schema fields with NOT NULL / COMMENT =====
SELECT from_json('{"a": 1}', 'STRUCT<a INT NOT NULL COMMENT \'c\', b: STRING>') AS j;

SELECT from_json('{"a": 1, "b": "q"}', 'a INT NOT NULL, b STRING COMMENT "x y"') AS j;

-- ===== multi-insert =====
-- @setup
CREATE TABLE mi_src (a INT) USING parquet;

-- @setup
INSERT INTO mi_src VALUES (1), (2), (3);

-- @setup
CREATE TABLE mi_a (a INT) USING parquet;

-- @setup
CREATE TABLE mi_b (a INT) USING parquet;

FROM mi_src INSERT INTO mi_a SELECT a WHERE a = 1 INSERT INTO mi_b SELECT a WHERE a > 1;

SELECT (SELECT collect_list(a) FROM mi_a) AS a, (SELECT sort_array(collect_list(a)) FROM mi_b) AS b;

-- ===== NATURAL JOIN of relations without a common column: no condition =====
SELECT * FROM VALUES (1) AS a(x) NATURAL JOIN VALUES (2), (3) AS b(y) ORDER BY y;

SELECT * FROM VALUES (1) AS a(x) NATURAL LEFT JOIN (SELECT 2 AS y WHERE false) b;

SELECT * FROM (SELECT 1 AS x WHERE false) a NATURAL RIGHT JOIN VALUES (2) AS b(y);

SELECT * FROM VALUES (1, 2) AS a(x, z) NATURAL JOIN VALUES (1, 3) AS b(X, y);
