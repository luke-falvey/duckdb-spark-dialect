-- Error classes of statements other than a plain query, and of from_json / from_csv / to_json arguments (plan phase 3,
-- error-class-statements / error-class-schema-argument). Rulings: Spark expert, checked against live pyspark 3.5.10
-- (see the PR).

-- ===== store assignment overflow: raised as is where Spark's optimizer evaluates the cast on the driver (a constant,
-- a VALUES list), wrapped in TASK_WRITE_FAILED where a write task does (a column, an array element, a map value) =====

-- @setup
CREATE TABLE p3c_n (e ARRAY<INT>, s STRUCT<x: INT, y: TINYINT>, m MAP<INT, SMALLINT>) USING parquet;

-- @setup
CREATE TABLE p3c_i (i INT, a ARRAY<STRUCT<x: TINYINT>>) USING parquet;

-- @setup
CREATE TABLE p3c_src (l BIGINT) USING parquet;

-- @setup
INSERT INTO p3c_src VALUES (3000000000);

INSERT INTO p3c_n SELECT array(3000000000L), named_struct('x', 1, 'y', 1Y), map(1, 1S);

INSERT INTO p3c_n SELECT array(1), named_struct('x', 1, 'y', 300), map(1, 1S);

INSERT INTO p3c_n SELECT array(1), named_struct('x', 1, 'y', 1Y), map(1, 100000);

INSERT INTO p3c_n VALUES (array(3000000000L), named_struct('x', 1, 'y', 1Y), map(1, 1S));

INSERT INTO p3c_i SELECT 3000000000L, NULL;

INSERT INTO p3c_i SELECT l, NULL FROM p3c_src;

INSERT INTO p3c_i SELECT l, NULL FROM VALUES (3000000000L) AS v(l);

INSERT INTO p3c_i SELECT 1, array(named_struct('x', 300));

SELECT count(*) FROM p3c_n;

SELECT count(*) FROM p3c_i;

-- ===== a relation no catalog has, in the query of CREATE VIEW, CREATE TABLE AS and INSERT, and in DESCRIBE / SHOW =====

CREATE TEMPORARY VIEW p3c_v AS SELECT * FROM p3c_missing;

CREATE VIEW p3c_v2 AS SELECT 1 AS a FROM p3c_missing;

CREATE TABLE p3c_ctas USING parquet AS SELECT * FROM p3c_missing;

INSERT INTO p3c_i SELECT i, NULL FROM p3c_missing;

INSERT INTO p3c_i SELECT n, NULL FROM VALUES (1, interval '1' day), (2, 'bad') AS v(n, x);

DESC p3c_missing;

DESCRIBE EXTENDED p3c_missing;

SHOW COLUMNS IN p3c_missing;

-- ===== CREATE TABLE / VIEW AS SELECT * of two columns of one name =====

-- @setup
CREATE TABLE p3c_t (a INT, b INT) USING parquet;

-- @setup
CREATE TABLE p3c_u (A INT, c INT) USING parquet;

CREATE TABLE p3c_dup USING parquet AS SELECT * FROM p3c_t, p3c_u;

CREATE TEMPORARY VIEW p3c_dupv AS SELECT * FROM p3c_t, p3c_u;

CREATE TEMPORARY VIEW p3c_dupv2 AS SELECT *, b FROM p3c_t;

CREATE TEMPORARY VIEW p3c_okv AS SELECT * FROM p3c_t JOIN p3c_u USING (a);

SELECT * FROM p3c_okv;

-- ===== SHOW TABLE EXTENDED ... PARTITION: the pattern is a table name; the spec's keys are partition columns =====

-- @setup
CREATE TABLE p3c_part (v INT, c STRING, d INT) USING parquet PARTITIONED BY (c, d);

-- @setup
INSERT INTO p3c_part PARTITION (c = 'Us', d = 1) VALUES (1);

SHOW TABLE EXTENDED LIKE 'p3c_p*' PARTITION (c = 'Us', d = 1);

SHOW TABLE EXTENDED LIKE 'p3c_part' PARTITION (a = 'Us', d = 1);

SHOW TABLE EXTENDED LIKE 'p3c_part' PARTITION (a = 'Us');

SHOW TABLE EXTENDED LIKE 'p3c_part' PARTITION (c = 'Us');

-- ===== names of more than two parts in the session catalog =====

COMMENT ON TABLE a.b.c IS 'x';

COMMENT ON TABLE IDENTIFIER('a.b.c.d') IS 'x';

-- ===== the IDENTIFIER clause =====

SELECT IDENTIFIER('  ') FROM VALUES (1) AS T(c1);

SELECT IDENTIFIER(CAST(NULL AS INT)) FROM VALUES (1) AS T(c1);

SELECT IDENTIFIER(CAST(NULL AS STRING)) FROM VALUES (1) AS T(c1);

SELECT IDENTIFIER(c1) FROM VALUES ('c1') AS T(c1);

SELECT IDENTIFIER('a.b.c')() FROM VALUES (1) AS T(c1);

SELECT * FROM default.IDENTIFIER('p3c_t');

-- ===== from_json / from_csv schema text: DataType.fromDDL reports parseDataType's error =====

SELECT from_json('{"a":1}', 'a');

SELECT from_json('{"a":1}', 'nosuchtype(3)');

SELECT from_json('{"a":1}', 'a nosuchtype');

SELECT from_json('{"a":1}', '1');

SELECT from_json('[1]', 'ARRAY<nosuchtype>');

SELECT from_csv('1', 'x');

SELECT from_csv('1', '2024-01-01');

SELECT from_csv();

SELECT from_json('{"a":1}');

-- ===== to_json options: a map() of strings =====

SELECT to_json(named_struct('a', 1), named_struct('mode', 'PERMISSIVE'));

SELECT to_json(named_struct('a', 1), map('pretty', 1));

SELECT to_json(named_struct('a', 1), map('ignoreNullFields', 'false'));

-- ===== `identifier` as a plain name (an alias with columns, a CTE): not the IDENTIFIER clause =====

SELECT * FROM p3c_t AS identifier(x, y);

WITH identifier(z) AS (SELECT 1) SELECT * FROM identifier;

SELECT extract(YEAR FROM IDENTIFIER('d')) FROM VALUES (DATE'2024-01-02') AS T(d);

-- ===== ORDER BY a name two select-list aliases have: resolved in the FROM clause =====

-- @setup
CREATE TABLE p3c_o (a INT, bc INT, x INT) USING parquet;

-- @setup
INSERT INTO p3c_o VALUES (1, 3, 9), (2, 1, 8), (3, 2, 7);

SELECT a AS x, bc AS x FROM p3c_o ORDER BY x;

SELECT a AS x, bc AS x FROM p3c_t ORDER BY x;

SELECT a AS y, bc AS y FROM p3c_o ORDER BY y;

SELECT o.a AS x, o.bc AS x FROM p3c_o o JOIN p3c_t t ON o.a = t.a ORDER BY x;
