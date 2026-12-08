-- Error classes of analysis errors DuckDB raises without one (plan phase 3, error-class-open). Rulings: Spark expert,
-- checked against live pyspark 3.5.10 (see the PR). Each case is a variant of a corpus case the rule generalizes.

-- @setup
CREATE OR REPLACE TEMPORARY VIEW eco_t AS SELECT * FROM VALUES (1, 2, 3), (1, 5, 6) AS t(a, b, c);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW eco_u AS SELECT * FROM VALUES (1, 2), (3, 4) AS u(a, d);

-- ===== a column neither grouped nor aggregated: MISSING_AGGREGATION in the select list, UNRESOLVED_COLUMN when only
-- ORDER BY / HAVING read it (RemoveTempResolvedColumn), UNSUPPORTED_IN_EXISTS_SUBQUERY when an IN / EXISTS subquery
-- of the unresolved HAVING comes first =====

SELECT count(*) FROM eco_t GROUP BY a ORDER BY b + 1;

SELECT count(*) FROM eco_t ORDER BY b;

SELECT b, count(*) FROM eco_t GROUP BY a ORDER BY b;

SELECT a, sum(b) FROM eco_t GROUP BY a HAVING b > 1;

SELECT a, sum(b) FROM eco_t GROUP BY a HAVING a IN (SELECT 1) AND b > 1;

SELECT a, sum(b) FROM eco_t GROUP BY a HAVING b IN (SELECT 1);

SELECT a, sum(b) FROM eco_t GROUP BY a HAVING a = (SELECT 1) AND zz > 1;

SELECT a FROM eco_t GROUP BY a ORDER BY max(b);

-- ===== windows =====

SELECT sum(a) OVER (PARTITION BY b RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM eco_t;

SELECT sum(a) OVER (ORDER BY a, b RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM eco_t;

SELECT sum(a) OVER (ORDER BY a, b RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM eco_t;

SELECT a, count(*) FROM eco_t GROUP BY rank() OVER (ORDER BY a);

SELECT max(rank() OVER (ORDER BY a)) FROM eco_t;

SELECT abs(a) OVER () FROM eco_t;

SELECT nosuchfunction(a) OVER () FROM eco_t;

SELECT a, count(*) OVER w FROM eco_t WINDOW v AS (ORDER BY a);

SELECT a, count(*) OVER w FROM eco_t WINDOW w AS (ORDER BY a), v AS (ORDER BY b), w AS (ORDER BY c);

SELECT a, count(*) OVER w, sum(b) OVER v FROM eco_t WINDOW w AS (ORDER BY a), v AS (PARTITION BY b) ORDER BY a, b;

SELECT a, count(*) OVER W FROM eco_t WINDOW w AS (ORDER BY a);

SELECT a, first(b) IGNORE NULLS OVER w AS f FROM eco_t WINDOW w AS (ORDER BY a, b) ORDER BY a, b;

SELECT row_number() OVER w FROM eco_t WINDOW IDENTIFIER('w') AS (ORDER BY a);

SELECT over FROM (SELECT 1 AS over);

-- ===== nested aggregates, lateral aliases, stars =====

SELECT sum(max(a)) FROM eco_t;

SELECT a AS x, x + 1 AS y FROM eco_t GROUP BY a, y + 1;

SELECT a AS x, x + 1 AS y FROM eco_t GROUP BY 1, 2;

SELECT eco_t.zz.* FROM eco_t;

SELECT t.zz FROM eco_t t;

-- ===== joins =====

SELECT * FROM eco_t NATURAL LEFT JOIN LATERAL (SELECT a + b AS a);

SELECT * FROM eco_t LEFT JOIN LATERAL (SELECT a + b AS a) s USING (a);

SELECT * FROM eco_t JOIN LATERAL (SELECT eco_u.d AS x) s ON true;

SELECT * FROM eco_t JOIN LATERAL (SELECT eco_t.a AS x) JOIN (SELECT 1 AS a) USING (a) ORDER BY b;

-- ===== subqueries =====

SELECT (SELECT a, d FROM eco_u LIMIT 1) FROM eco_t;

SELECT * FROM eco_t WHERE a IN (SELECT a, d FROM eco_u);

SELECT a, (SELECT sum(eco_t.a) FROM eco_u) FROM eco_t;

SELECT * FROM eco_t WHERE EXISTS (SELECT max(eco_t.b) FROM eco_u);

SELECT a FROM eco_t GROUP BY a HAVING EXISTS (SELECT 1 FROM eco_u WHERE eco_u.d > b);

-- ===== PIVOT values =====

SELECT * FROM eco_t PIVOT (sum(c) FOR a IN (b, 2));

SELECT * FROM eco_t PIVOT (sum(c) FOR a IN (nosuchcolumn, 2));

SELECT * FROM eco_t PIVOT (sum(c) + 1 FOR a IN (1, 2));

-- ===== table-valued functions and generators: the number of arguments =====

SELECT * FROM range();

SELECT * FROM range(1, 2, 3, 4);

SELECT json_tuple('{"a": 1}');

SELECT elt(1);

-- ===== aggregate FILTER: checked before the aggregate's own inputs =====

SELECT collect_set(m) FILTER (WHERE 'x') FROM VALUES (map(1, 2)) AS v(m);

SELECT count(*) FILTER (WHERE rand() > 0.5) FROM eco_t;

SELECT sum(a) FILTER (WHERE b > 2) FROM eco_t;

-- ===== INSERT into a relation that does not exist =====

INSERT INTO eco_nosuchtable SELECT zz FROM eco_t;

WITH eco_cte AS (SELECT 1 AS x) INSERT INTO eco_cte SELECT * FROM eco_cte;

-- ===== binary literals with an odd number of digits =====

SELECT X'1', X'abc', hex(X'F');

SELECT -X'1';
