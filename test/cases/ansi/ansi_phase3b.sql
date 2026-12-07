-- @config spark.sql.ansi.enabled=true
-- ANSI mode (plan phase 3, second part): an explicit ANSI CAST evaluates a nondeterministic input once, inline-table
-- cells that fail to evaluate, and the run-time errors of group C. Rulings: live pyspark 3.5.10 (Spark expert, see the PR).

-- ===== an ANSI CAST reads a volatile input once: a row is NULL or converts, never an error naming another draw =====
-- (Spark rejects a nondeterministic expression inside an aggregate's arguments: the cast is in a subquery)

SELECT sum(coalesce(x, 1)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '1') AS BIGINT) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '1') AS INT) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '1') AS SMALLINT) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1.5)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '1.5') AS DECIMAL(5,1)) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '1') AS DOUBLE) AS x FROM range(1000)) t;

SELECT count(coalesce(x, DATE'2020-01-01')) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '2020-01-01') AS DATE) AS x FROM range(1000)) t;

SELECT count(coalesce(x, TIMESTAMP'2020-01-01 10:00:00')) FROM (SELECT CAST(IF(rand() < 0.5, NULL, '2020-01-01 10:00:00') AS TIMESTAMP) AS x FROM range(1000)) t;

SELECT count_if(coalesce(x, true)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, 'true') AS BOOLEAN) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, 1.0D) AS BIGINT) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, 1L) AS INT) AS x FROM range(1000)) t;

SELECT sum(coalesce(x, 1.5)) FROM (SELECT CAST(IF(rand() < 0.5, NULL, 1.5BD) AS DECIMAL(3,1)) AS x FROM range(1000)) t;

SELECT sum(size(coalesce(x, array(1, 2)))) FROM (SELECT CAST(IF(rand() < 0.5, NULL, array('1', '2')) AS ARRAY<INT>) AS x FROM range(1000)) t;

SELECT min(x BETWEEN 0 AND 9) FROM (SELECT CAST(CAST(rand() * 10 AS BIGINT) AS INT) AS x FROM range(1000)) t;

SELECT CAST(IF(rand() < 2, 'x', '1') AS BIGINT);

-- ===== inline tables: a cell that fails to evaluate is an analysis error =====

SELECT * FROM (VALUES (1, 1), (3, CAST('nan' AS INT))) t(a, b);

SELECT * FROM VALUES (1), (1 / 0);

SELECT * FROM VALUES (2147483647 + 1) t(a);

SELECT * FROM VALUES (element_at(array(1), 5)) t(a);

SELECT * FROM VALUES (url_decode('abc%')) t(a);

-- @setup
CREATE TABLE p3b_inline (a INT) USING parquet;

INSERT INTO p3b_inline VALUES (1), (CAST('x' AS INT));

SELECT count(*) FROM p3b_inline;

SELECT 1 / 0;

-- ===== NaN and infinities stored into a DECIMAL column are NULL; a finite overflow is an error =====

-- @setup
CREATE TABLE p3b_dec (k INT, v DECIMAL(38,10)) USING parquet;

INSERT INTO p3b_dec VALUES (1, double('NaN')), (2, double('Infinity')), (3, double('-Infinity'));

INSERT INTO p3b_dec SELECT 4, float('NaN');

INSERT INTO p3b_dec SELECT id + 5, IF(id = 0, double('NaN'), 2.5D) FROM range(2);

INSERT INTO p3b_dec VALUES (9, 1e30D);

SELECT k, v FROM p3b_dec ORDER BY k;

SELECT CAST(double('NaN') AS DECIMAL(10,2)), CAST(double('-Infinity') AS DECIMAL(10,2)), CAST(float('NaN') AS DECIMAL(5,1));

SELECT CAST(1e30D AS DECIMAL(10,2));

-- ===== a decimal sum shared between an IN subquery's HAVING and the query above it (EXPORT_STATE): no false overflow =====

-- @setup

CREATE TABLE p3a_li USING parquet AS SELECT CAST(id % 400000 AS BIGINT) AS k, CAST(id % 5 + 1 AS DECIMAL(15,2)) AS v FROM range(2000000);

-- @setup

CREATE TABLE p3a_ord USING parquet AS SELECT CAST(id AS BIGINT) AS k FROM range(400000);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3a_ord o, p3a_li l WHERE o.k IN (SELECT k FROM p3a_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

