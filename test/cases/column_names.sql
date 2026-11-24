-- Result column names: a plain column reference keeps the spelling written in the query (Spark), not the
-- catalog's; `*` and USING keys keep the defined names; CTAS and views persist the written names.

-- @setup
CREATE TABLE cn_t (a INT, Bc INT, st STRUCT<Xy: INT>) USING parquet;

-- @setup
INSERT INTO cn_t VALUES (1, 2, named_struct('Xy', 3)), (2, 3, NULL);

-- @setup
CREATE TABLE cn_u (a INT, d INT) USING parquet;

-- @setup
INSERT INTO cn_u VALUES (1, 5), (3, 6);

SELECT A, bc FROM cn_t ORDER BY a;

SELECT cn_t.A, `bC`, st.XY FROM cn_t ORDER BY a;

SELECT A, a FROM cn_t ORDER BY a;

SELECT A FROM cn_t GROUP BY a ORDER BY a;

SELECT A, count(*) FROM cn_t GROUP BY 1 ORDER BY 1;

SELECT DISTINCT A FROM cn_t ORDER BY A;

SELECT A FROM (SELECT a FROM cn_t) ORDER BY A;

WITH c AS (SELECT A, BC FROM cn_t) SELECT * FROM c ORDER BY A;

SELECT A FROM cn_t UNION ALL SELECT a FROM cn_u ORDER BY 1;

SELECT * FROM cn_t ORDER BY a;

SELECT cn_t.* FROM cn_t ORDER BY a;

SELECT A, D FROM cn_t JOIN cn_u USING (a);

SELECT * FROM cn_t JOIN cn_u USING (A);

SELECT (A), A AS Q, a AS q FROM cn_t ORDER BY a;

SELECT A FROM cn_t WHERE a IN (SELECT A FROM cn_u) ORDER BY a;

SELECT A, sum(BC) FROM cn_t GROUP BY A HAVING a > 0 ORDER BY A;

SELECT A, max(Bc) OVER (ORDER BY a) AS m FROM cn_t ORDER BY a;

SELECT x FROM VALUES (1) AS v(X);

-- @setup
CREATE TABLE cn_ctas USING parquet AS SELECT A, BC FROM cn_t;

SELECT * FROM cn_ctas ORDER BY A;

-- @setup
CREATE VIEW cn_view AS SELECT A, Bc AS BC FROM cn_t;

SELECT * FROM cn_view ORDER BY A;
