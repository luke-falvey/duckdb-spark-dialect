-- Analysis rules of Spark 3.5 for correlated subqueries, FROM-clause generators and table functions, ordered window
-- functions and IDENTIFIER field names (and their accepted neighbours). Both dialects raise them unless a case notes
-- otherwise.

-- @setup
CREATE TABLE ag_a (x INT, arr ARRAY<INT>, m MAP<STRING, INT>) USING parquet;

-- @setup
INSERT INTO ag_a SELECT 1, array(1, 2), map('k', 1);

-- @setup
CREATE TABLE ag_b (p INT, q INT) USING parquet;

-- @setup
INSERT INTO ag_b VALUES (1, 10), (2, 20);

-- @setup
CREATE TABLE ag_c (z INT, w INT) USING parquet;

-- @setup
INSERT INTO ag_c VALUES (1, 5);

-- lag, lead and nth_value need an ordered window (ResolveWindowOrder)
SELECT lag(x) OVER (PARTITION BY x) FROM ag_a;

SELECT lead(x, 1) OVER () FROM ag_a;

SELECT nth_value(x, 1) OVER () FROM ag_a;

SELECT nth_value(x, 1) OVER (PARTITION BY x) FROM ag_a;

SELECT lag(x) OVER (ORDER BY x), nth_value(x, 1) OVER (ORDER BY x), first_value(x) OVER () FROM ag_a;

-- below an Aggregate of an IN / EXISTS subquery a correlated predicate must be an equality
SELECT * FROM ag_a WHERE x IN (SELECT max(p) FROM ag_b WHERE ag_b.q > ag_a.x);

SELECT * FROM ag_a WHERE x NOT IN (SELECT max(p) FROM ag_b WHERE ag_b.q > ag_a.x);

SELECT * FROM ag_a WHERE EXISTS (SELECT max(p) FROM ag_b WHERE ag_b.q > ag_a.x);

SELECT * FROM ag_a WHERE x IN (SELECT max(p) FROM ag_b WHERE ag_b.q = ag_a.x AND ag_b.p < ag_a.x);

SELECT * FROM ag_a WHERE x IN (SELECT p FROM ag_b WHERE ag_b.q > ag_a.x GROUP BY p);

SELECT * FROM ag_a WHERE EXISTS (SELECT 1 FROM ag_b WHERE ag_b.q > ag_a.x HAVING count(*) > 0);

SELECT * FROM ag_a WHERE EXISTS (SELECT count(*) FROM ag_b WHERE NOT (ag_b.q = ag_a.x));

SELECT * FROM ag_a WHERE EXISTS (SELECT count(*) FROM (SELECT * FROM ag_b WHERE ag_b.q > ag_a.x));

SELECT x FROM ag_a WHERE x IN (SELECT max(p) FROM ag_b WHERE ag_b.q = ag_a.x);

SELECT x FROM ag_a WHERE x IN (SELECT p FROM ag_b WHERE ag_b.q = ag_a.x GROUP BY p);

SELECT x FROM ag_a WHERE x IN (SELECT max(p) FROM ag_b WHERE ag_b.p <=> ag_a.x);

SELECT x FROM ag_a WHERE EXISTS (SELECT 1 FROM (SELECT count(*) AS n FROM ag_b) WHERE n > ag_a.x);

SELECT x FROM ag_a WHERE x IN (SELECT max(p) FROM ag_b WHERE ag_b.q > 0 AND ag_b.p = ag_a.x);

SELECT x FROM ag_a WHERE x IN (SELECT DISTINCT p FROM ag_b WHERE ag_b.q > ag_a.x);

SELECT x FROM ag_a WHERE EXISTS (SELECT 1 FROM ag_b WHERE ag_b.p = ag_a.x GROUP BY ag_b.p HAVING max(q) > ag_a.x);

SELECT x FROM ag_a WHERE x IN (SELECT p FROM ag_b WHERE ag_b.q = ag_a.x OR ag_b.p > ag_a.x);

SELECT x, mp FROM ag_a, LATERAL (SELECT max(p) AS mp FROM ag_b WHERE ag_b.q > ag_a.x);

SELECT x, (SELECT max(p) FROM ag_b WHERE ag_b.q <> ag_a.x) AS s FROM ag_a;

-- a correlated scalar subquery in a join condition
SELECT * FROM ag_b LEFT JOIN ag_c ON ag_c.z = (SELECT max(x) FROM ag_a WHERE ag_a.x = ag_b.p);

SELECT * FROM ag_b JOIN ag_c ON ag_c.z = (SELECT max(x) FROM ag_a WHERE ag_a.x = ag_b.p);

SELECT * FROM ag_b JOIN ag_c ON ag_c.z = (SELECT max(x) FROM ag_a) ORDER BY p;

SELECT * FROM ag_b FULL JOIN ag_c ON ag_c.z = (SELECT max(x) FROM ag_a) ORDER BY p;

SELECT * FROM ag_b LEFT JOIN ag_c ON ag_b.p IN (SELECT x FROM ag_a) ORDER BY p;

-- an outer reference in a join condition inside a subquery
SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b JOIN ag_c ON ag_c.z = ag_a.x);

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b LEFT JOIN ag_c ON ag_c.z = ag_a.x);

SELECT * FROM ag_a WHERE EXISTS (SELECT * FROM ag_b JOIN ag_c ON ag_c.z = ag_a.x);

SELECT * FROM ag_a WHERE EXISTS (SELECT * FROM ag_b LEFT JOIN ag_c ON ag_c.z = ag_a.x);

SELECT (SELECT max(q) FROM ag_b JOIN ag_c ON ag_c.z = ag_a.x) FROM ag_a;

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b JOIN ag_c ON ag_c.z = ag_b.p AND ag_a.x > 0);

SELECT x, p, z FROM ag_a, LATERAL (SELECT * FROM ag_b JOIN ag_c ON ag_c.z = ag_b.p);

SELECT x, p, z FROM ag_a, LATERAL (SELECT * FROM ag_b CROSS JOIN ag_c WHERE ag_c.z = ag_a.x) ORDER BY p;

SELECT x FROM ag_a WHERE EXISTS (SELECT * FROM ag_b JOIN ag_c ON ag_c.z = ag_b.p WHERE ag_b.q > ag_a.x);

-- FROM-clause generators and table functions: without LATERAL they do not see the relations before them, with it
-- they do (and, inside a subquery, nothing further out)
SELECT * FROM ag_b, explode(array(ag_b.p));

SELECT * FROM ag_b JOIN explode(array(ag_b.p)) ON true;

SELECT * FROM ag_b, range(ag_b.p);

SELECT p, col FROM ag_b, LATERAL explode(array(ag_b.p)) ORDER BY p;

SELECT p, col FROM ag_b, explode(array(1, 2)) ORDER BY p, col;

SELECT p, id FROM ag_b, range(2) ORDER BY p, id;

SELECT v, w FROM explode(array(1, 2)) t(v), LATERAL explode(array(t.v)) u(w) ORDER BY v;

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b, LATERAL explode(array(ag_a.x)));

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b, LATERAL (SELECT explode(array(ag_a.x)) AS r));

SELECT x, p, col FROM ag_a, LATERAL (SELECT * FROM ag_b, explode(array(ag_a.x))) ORDER BY p;

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b, explode(array(ag_b.p)));

SELECT x, p, col FROM ag_a, LATERAL (SELECT * FROM ag_b, LATERAL explode(array(ag_b.p))) ORDER BY p;

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b, (SELECT ag_b.p AS r));

SELECT x, p, r FROM ag_a, LATERAL (SELECT * FROM ag_b, (SELECT ag_a.x AS r)) ORDER BY p;

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b, range(ag_b.p));

SELECT * FROM ag_a WHERE EXISTS (SELECT * FROM ag_b, explode(array(ag_b.p)));

SELECT a, id FROM VALUES (1) AS t(a), range(2) ORDER BY id;

SELECT * FROM range(1), range(2) ORDER BY 2;

-- LATERAL VIEW reading a query further out (an outer reference in a Generate)
SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b LATERAL VIEW explode(array(ag_a.x)) t AS e);

SELECT * FROM ag_a, LATERAL (SELECT * FROM ag_b LATERAL VIEW OUTER explode(array(ag_a.x)) t AS e);

SELECT * FROM ag_a WHERE EXISTS (SELECT * FROM ag_b LATERAL VIEW explode(array(ag_a.x)) t AS e);

SELECT x, p, e FROM ag_a, LATERAL (SELECT * FROM ag_b LATERAL VIEW explode(array(ag_b.p)) t AS e) ORDER BY p;

-- IDENTIFIER('m').k of a map column extracts the key: named m[k]
SELECT IDENTIFIER('m').k, m.k FROM ag_a;

SELECT IDENTIFIER('ag_a.m').k FROM ag_a;

SELECT m['k'], IDENTIFIER('m')['k'], element_at(m, 'k') FROM ag_a;

-- an aggregate or window function in an inline table
SELECT * FROM VALUES (max(1)) AS t(c);

SELECT * FROM VALUES (count(*)) AS t(c);

SELECT * FROM VALUES (sum(1) OVER ()) AS t(c);

-- a subquery in an inline table: not foldable (Spark 3.5.10 itself raises INTERNAL_ERROR: spark-defect-values-subquery)
SELECT * FROM VALUES ((SELECT 1)) AS t(c);

SELECT * FROM VALUES (1 + (SELECT 1)) AS t(c);

SELECT * FROM VALUES (EXISTS (SELECT 1)) AS t(c);

SELECT * FROM VALUES (1 IN (SELECT 1)) AS t(c);

-- a correlated EXISTS / IN in a join condition runs with standard join semantics (Spark 3.5.10 fails internally:
-- spark-defect-join-condition-correlated-subquery)
SELECT * FROM ag_b LEFT JOIN ag_c ON EXISTS (SELECT 1 FROM ag_a WHERE ag_a.x = ag_c.z) ORDER BY p;

SELECT * FROM ag_b LEFT SEMI JOIN ag_c ON EXISTS (SELECT 1 FROM ag_a WHERE ag_a.x = ag_c.z) ORDER BY p;

SELECT * FROM ag_b RIGHT JOIN ag_c ON EXISTS (SELECT 1 FROM ag_a WHERE ag_a.x = ag_b.p) ORDER BY p;

SELECT * FROM ag_b FULL JOIN ag_c ON EXISTS (SELECT 1 FROM ag_a WHERE ag_a.x = ag_c.z) ORDER BY p;

SELECT * FROM ag_b LEFT JOIN ag_c ON ag_c.z IN (SELECT x FROM ag_a WHERE ag_a.x = ag_b.p) ORDER BY p;

-- CLUSTER BY in a window specification partitions only: a ranking or offset function over it is not ordered
SELECT lag(p) OVER (CLUSTER BY q) FROM ag_b;

SELECT row_number() OVER (CLUSTER BY q) FROM ag_b;

SELECT p, sum(q) OVER (CLUSTER BY p % 1) FROM ag_b ORDER BY p;

SELECT p, count(*) OVER (CLUSTER BY q ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM ag_b ORDER BY p;

SELECT p, max(q) OVER w FROM ag_b WINDOW w AS (CLUSTER BY p % 1) ORDER BY p;

-- correlated predicates below an Aggregate: a conjunct that reads no column of the subquery is free; an equality
-- must compare a bare column of the subquery (or a widening cast of one) with an expression without one
SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE ag_b.q > 0);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE z = ag_b.p AND ag_b.q > 5);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE ag_b.p IN (1, 2) AND z = ag_b.p);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE z = ag_b.p AND (ag_b.q > 0 OR ag_b.q < 0));

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE NOT (z <> ag_b.p));

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE cast(z AS bigint) = ag_b.p);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE z + 1 = ag_b.p + 1);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE z = w + ag_b.p);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE abs(z) = ag_b.p);

SELECT * FROM ag_b WHERE p IN (SELECT max(z) FROM ag_c WHERE cast(z AS string) = ag_b.p);

-- window function arity (FunctionRegistry): row_number / cume_dist take no argument, nth_value two; ntile() is
-- ntile(1) and lag() / lead() take NULL; rank / dense_rank / percent_rank ignore theirs
SELECT row_number(p) OVER (ORDER BY p) FROM ag_b;

SELECT cume_dist(p) OVER (ORDER BY p) FROM ag_b;

SELECT nth_value(p, 1, true) OVER (ORDER BY p) FROM ag_b;

SELECT nth_value(p) OVER (ORDER BY p) FROM ag_b;

SELECT p, ntile() OVER (ORDER BY p) FROM ag_b ORDER BY p;

SELECT p, lag() OVER (ORDER BY p), lead() OVER (ORDER BY p) FROM ag_b ORDER BY p;

SELECT p, rank(p) OVER (ORDER BY p), dense_rank(q) OVER (ORDER BY p), percent_rank(p) OVER (ORDER BY p) FROM ag_b ORDER BY p;

SELECT p, nth_value(p, 1) IGNORE NULLS OVER (ORDER BY p), first_value(p, true) OVER (ORDER BY p) FROM ag_b ORDER BY p;

-- WITHIN GROUP is percentile_cont / percentile_disc's only in Spark 3.5 (the lenient dialect keeps DuckDB's mode)
SELECT mode() WITHIN GROUP (ORDER BY p) FROM ag_b;

-- a generator over a column of the relation before it needs LATERAL (also unqualified)
SELECT * FROM ag_a, explode(ag_a.arr);

SELECT * FROM ag_a, explode(arr);

SELECT x, col FROM ag_a, LATERAL explode(ag_a.arr) ORDER BY col;
