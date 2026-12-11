-- Owner decision D11: the lenient dialect rejects, with Spark's error class, the statement shapes whose lenient result
-- would mislead (docs/behaviour-notes.md, docs/plans/spark-parity/lenient_gaps.md); the shapes next to them stay
-- lenient. Also the review regressions of the change (a one-sided IN-subquery conjunct of an outer join's ON
-- condition, ORDER BY over duplicate aliases of a CTE, caseSensitive duplicate names).

-- @setup
CREATE TEMPORARY VIEW d11_t AS SELECT * FROM VALUES (1, 'a', DATE'2024-01-01', 1.5D), (2, 'b', DATE'2024-02-01', 2.5D) AS t(a, s, d, x);

-- @setup
CREATE TEMPORARY VIEW d11_r AS SELECT * FROM VALUES (1, CAST(NULL AS INT)) AS r(n, x);

-- rejected: a boolean where a number is required
SELECT lpad(s, true, '?') FROM d11_t;

-- rejected: an array where text is required
SELECT startswith(array(1, 2), 'a');

-- rejected: a number where only a date is accepted
SELECT date_add(1, d) FROM d11_t;

-- rejected: values without a common type
SELECT greatest('abc', a) FROM d11_t;

SELECT coalesce(true, a) FROM d11_t;

-- rejected: conditions that are not booleans
SELECT a FROM d11_t WHERE a;

SELECT collect_set(s) FILTER (WHERE a) OVER () FROM d11_t;

SELECT CASE WHEN x THEN 1 ELSE 0 END FROM d11_t;

SELECT a FROM d11_t WHERE a > 0 AND 1;

SELECT t.a FROM d11_t t JOIN d11_t u ON t.a;

-- rejected: a per-row bucket count, a fractional LIMIT
SELECT a, ntile(a) OVER (ORDER BY a) FROM d11_t;

SELECT a FROM d11_t ORDER BY a LIMIT 1.5D;

-- rejected: ORDER BY a name two tables give the select list
SELECT t.a, u.a FROM d11_t t, d11_t u ORDER BY a;

-- stays lenient: an integral LIMIT that is not an INT, a numeric / string mix
SELECT a FROM d11_t ORDER BY a LIMIT 1L;

SELECT date_add(d, '1') FROM d11_t ORDER BY a;

-- review regression: an outer join's one-sided IN-subquery conjunct keeps its rows
SELECT * FROM VALUES (1) AS a(n) LEFT JOIN d11_r ON a.n = d11_r.n AND NOT (d11_r.x IN (SELECT a FROM d11_t WHERE false));

-- review regression: ORDER BY over duplicate aliases of a CTE's columns
WITH c AS (SELECT 1 x, 2 y) SELECT y AS x, x AS x FROM c ORDER BY x;

-- review regression: duplicate names in CTAS follow spark.sql.caseSensitive
-- @set spark.sql.caseSensitive=true
CREATE TABLE d11_cs USING parquet AS SELECT 1 a, 2 A;

CREATE TABLE d11_ci USING parquet AS SELECT 1 a, 2 A;
