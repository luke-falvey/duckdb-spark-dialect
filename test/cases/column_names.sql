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

-- ===== outer references inside expression and LATERAL subqueries still resolve =====
-- @setup
CREATE TABLE cn_w (x INT) USING parquet;

-- @setup
INSERT INTO cn_w VALUES (5);

SELECT a FROM cn_t WHERE a IN (SELECT A FROM cn_u UNION SELECT d FROM cn_u) ORDER BY a;

SELECT a, (SELECT bc) AS s FROM cn_t ORDER BY a;

SELECT a, l.bc FROM cn_t, LATERAL (SELECT bc) l ORDER BY a;

SELECT a FROM cn_t WHERE bc = (SELECT max(d) - 4 FROM cn_u WHERE cn_u.a = cn_t.a) ORDER BY a;

WITH q AS (SELECT A FROM cn_t) SELECT * FROM q WHERE A IN (SELECT a FROM cn_t WHERE bc IN (SELECT x - 3 FROM cn_w)) ORDER BY A;

SELECT a, (SELECT max(x) FROM cn_w WHERE x > cn_t.bc) AS m FROM cn_t ORDER BY a;

-- ===== a reference to another item's alias (lateral column alias) =====
SELECT a + 1 AS total, total FROM cn_t ORDER BY a;

SELECT a AS X, x FROM cn_t ORDER BY a;

SELECT a AS b, B FROM cn_t ORDER BY a;

-- ===== HAVING with a subquery: DuckDB refuses select-list aliases in it, the names stay the catalog's =====
-- @xfail names-having-subquery a select block whose HAVING holds a subquery keeps the catalog's column names: DuckDB's binder refuses select-list aliases in a correlated subquery of HAVING
SELECT bc FROM cn_t GROUP BY bc HAVING max(a) IN (SELECT a FROM cn_u) ORDER BY bc;

-- ===== a column that exists nowhere is UNRESOLVED_COLUMN (not an alias referenced before it is defined) =====
SELECT nosuch FROM cn_t;

SELECT A, nosuch FROM cn_t;

-- ===== GROUPING SETS / ROLLUP / CUBE: a grouping column is named as GROUP BY writes it =====
SELECT A FROM cn_t GROUP BY GROUPING SETS ((a)) ORDER BY 1;

SELECT A FROM cn_t GROUP BY GROUPING SETS ((A)) ORDER BY 1;

SELECT A, count(*) FROM cn_t GROUP BY GROUPING SETS ((a), ()) ORDER BY 1;

SELECT A FROM cn_t GROUP BY ROLLUP (a) ORDER BY 1;

SELECT A FROM cn_t GROUP BY CUBE (a) ORDER BY 1;

SELECT A, BC FROM cn_t GROUP BY a, bc WITH ROLLUP ORDER BY 1, 2;

SELECT cn_t.A FROM cn_t GROUP BY GROUPING SETS ((a)) ORDER BY 1;

-- ===== CREATE TABLE AS / CREATE VIEW: two output columns of the same name are COLUMN_ALREADY_EXISTS =====
CREATE TABLE cn_dup1 USING parquet AS SELECT cn_t.a, u.A FROM cn_t, cn_t AS u;

CREATE TABLE cn_dup2 USING parquet AS SELECT a, bc AS A FROM cn_t;

CREATE VIEW cn_dup3 AS SELECT a, A FROM cn_t;

CREATE TABLE cn_dup4 USING parquet AS SELECT a, bc AS a FROM cn_t UNION ALL SELECT a, bc FROM cn_t;

CREATE TABLE cn_dup5 USING parquet AS SELECT * FROM cn_t, cn_u;

CREATE TABLE cn_nodup1 USING parquet AS SELECT a FROM cn_t UNION ALL SELECT bc FROM cn_t;

CREATE VIEW cn_nodup2 (x, y) AS SELECT a, A FROM cn_t;

SELECT * FROM cn_nodup2 ORDER BY x;

-- ===== ORDER BY a name two select-list columns have and two FROM tables have is UNRESOLVED_COLUMN =====
SELECT cn_t.a, u.a FROM cn_t, cn_t AS u ORDER BY a;

SELECT cn_t.a, u.A FROM cn_t JOIN cn_t AS u ON cn_t.bc = u.bc ORDER BY a;

SELECT cn_t.a AS p, u.a AS q FROM cn_t, cn_t AS u ORDER BY a;

SELECT cn_t.a, u.a FROM cn_t, cn_t AS u ORDER BY a + 1;

SELECT cn_t.a, u.a, count(*) FROM cn_t, cn_t AS u GROUP BY cn_t.a, u.a ORDER BY a;

SELECT cn_t.a, u.a AS q FROM cn_t, cn_t AS u ORDER BY a, q;

SELECT cn_t.a, u.a FROM cn_t, cn_t AS u ORDER BY cn_t.a, u.a;

SELECT a, bc AS a FROM cn_t ORDER BY a;

SELECT a AS x, bc AS x FROM cn_t ORDER BY x;

SELECT a AS x, bc AS x FROM cn_t ORDER BY 1;

SELECT cn_t.a, u.a FROM cn_t JOIN cn_t AS u USING (a) ORDER BY a;

SELECT cn_t.a, u.a FROM cn_t NATURAL JOIN cn_t AS u ORDER BY a;

-- max / min / sort_array / array_max / array_min keep their written names (spark_strict checks their argument in the plan)
SELECT max(a), min(a), max(DISTINCT a) FROM cn_t;

SELECT array_max(array(a, 5)), array_min(array(a, 5)), sort_array(array(a, 5)), sort_array(array(a, 5), false) FROM cn_t ORDER BY 1;

SELECT max(Bc) AS m, min(bc) FROM cn_t GROUP BY a ORDER BY a;

-- sum / avg / try_sum / try_avg, plain and as window functions, are named after the call
SELECT sum(a), try_sum(a), avg(a), try_avg(a), sum(DISTINCT a), sum(a) AS s FROM cn_t;

SELECT sum(a) OVER (), try_sum(a) OVER (PARTITION BY d), try_avg(a) OVER (ORDER BY a), avg(a) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM cn_u JOIN cn_t USING (a);

-- ===== HAVING a name that is not a grouping column: UNRESOLVED_COLUMN =====
SELECT a FROM cn_t GROUP BY a HAVING nosuch > 0;

SELECT a FROM cn_t GROUP BY a HAVING bc > 0 AND a > 1;

SELECT a AS x FROM cn_t GROUP BY x HAVING a > 1 ORDER BY 1;

SELECT a AS x, bc AS y FROM cn_t GROUP BY x, y HAVING a > 1 AND bc > 0 ORDER BY 1, 2;

-- Aggregate result names: Spark's spelling (qualifier dropped, `mean` kept, string literals unquoted, FILTER spelled out)
SELECT try_sum(a) FILTER (WHERE a > 1), try_avg(a) FILTER (WHERE a > 1), try_sum(CAST(a AS TINYINT)) FROM cn_t;

SELECT mean(a), sum(cn_t.a), sum('1'), avg(cn_t.a), try_avg(cn_t.a), count(cn_t.a), min(cn_t.a), max(cn_t.a) FROM cn_t;

SELECT avg('1'), try_avg('1'), count('1'), min('1'), max('1'), mean('1'), try_sum('1'), count(*) FROM cn_t;

SELECT sum(a) FILTER (WHERE a > 1), count(cn_t.a) FILTER (WHERE cn_t.a > 1 AND bc < 5), max(a + 1), sum(DISTINCT cn_t.a) FROM cn_t;

SELECT mean(cn_t.a) OVER (), sum(a) OVER (ORDER BY a) FROM cn_t;

-- ${var} literals nested in an expression: Spark substitutes in the SQL text, so the column name shows the value

SET cn.v=a;

SELECT concat('${cn.v}', 'b');

SELECT '${cn.v}' || 'b';

SELECT upper('${cn.v}'), length('${cn.v}') + 1;

-- median / mode / corr / skewness / kurtosis / percentile / approx_percentile / regr_* / covar_*: Spark's names
SELECT median(b), mode(b), corr(b, a), skewness(b), kurtosis(b), percentile(b, 0.5), approx_percentile(b, 0.5), regr_count(b, a), covar_pop(b, a), covar_samp(b, a) FROM VALUES (1, 2) t(a, b) GROUP BY a;

SELECT percentile(b, 0.5, 1), percentile(b, array(0.5, 0.2)), approx_percentile(b, 0.5, 100), percentile_approx(b, 0.5), percentile(b, 1L), median(b + 1), corr(CAST(b AS DOUBLE), a) FROM VALUES (1, 2) t(a, b) GROUP BY a;

SELECT sum(0.5), max(1.25), sum(1L) FROM VALUES (1, 2) t(a, b);

select
    percentile(a, 0.25D),
    percentile(a, 1L),
    percentile(a, 1Y),
    percentile(a, 1BD),
    mode(date '2024-01-02'),
    percentile(a, cast(0.25 as double))
from values (1) as t(a);

select
    cast(t.i as interval hour),
    try_cast(t.J as int),
    cast(i as string) as written_name
from values (1, '2') as t(i, j);

select x, cast(x as int) from values ('2'), ('10') as t(x) order by x;

select cast(x as int) from values ('2'), ('10') as t(x) order by x;

select cast(x as int), count(*) from values ('01'), ('1') as t(x) group by x order by 1;
