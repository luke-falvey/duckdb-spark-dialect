-- Column and alias references in another case than their definition: resolved (false) or unresolved (true); the
-- WHERE / GROUP BY / ORDER BY / HAVING clauses, table-qualified names, lambda parameters, nested queries, and names
-- in the same case as the negative control. Struct fields are not emulated.

SELECT a FROM VALUES (1) AS t(a);

SELECT T.a FROM VALUES (1) AS t(a);

SELECT t.A FROM VALUES (1) AS t(a);

SELECT a FROM VALUES (1), (2) AS t(a) WHERE A > 1;

SELECT a, count(*) FROM VALUES (1), (1) AS t(a) GROUP BY A;

SELECT a AS b FROM VALUES (2), (1) AS t(a) ORDER BY B;

SELECT a AS b FROM VALUES (2), (1) AS t(a) ORDER BY b;

SELECT a, sum(a) AS s FROM VALUES (1), (2) AS t(a) GROUP BY a HAVING S > 1;

SELECT transform(array(1, 2), X -> X + 1) FROM VALUES (1) AS t(x);

SELECT * FROM (SELECT a AS Big FROM VALUES (1) AS t(a)) WHERE big = 1;

SELECT * FROM (SELECT a AS Big FROM VALUES (1) AS t(a)) WHERE Big = 1;

SELECT x FROM VALUES (1) AS t(x) WHERE x IN (SELECT y FROM VALUES (1) AS u(Y));

SELECT s.A FROM VALUES (named_struct('a', 1)) AS t(s);

SELECT s.a, t.s.a FROM VALUES (named_struct('a', 1)) AS t(s);

SELECT Big FROM (SELECT 1 AS Big) AS Sub WHERE Sub.Big = 1;

SELECT sub.Big FROM (SELECT 1 AS Big) AS Sub;

SELECT a, A FROM VALUES (1, 2) AS t(a, A);

-- Columns that differ only in case, referenced in the WHERE / ORDER BY clauses, qualified, or only one of them:
-- each is its own column (true) or the reference is AMBIGUOUS_REFERENCE (false).

SELECT A FROM VALUES (1, 2) AS t(a, A);

SELECT t.A, t.a FROM VALUES (1, 2) AS t(a, A);

SELECT a FROM VALUES (1, 2), (3, 0) AS t(a, A) WHERE A > 1;

SELECT A + 1 AS n FROM VALUES (1, 2), (3, 0) AS t(a, A) ORDER BY A;

-- Columns that differ only in case from two relations of a join, or in the select list of a subquery or CTE: the
-- reference resolves to the one spelled the same (true) or is AMBIGUOUS_REFERENCE (false); * keeps both names.

SELECT a FROM VALUES (1) AS t(a) JOIN VALUES (2) AS u(A) ON true;

SELECT A, a FROM VALUES (1) AS t(a) JOIN VALUES (2) AS u(A) ON true;

SELECT * FROM VALUES (1) AS t(a) JOIN VALUES (2) AS u(A) ON true;

SELECT a FROM VALUES (1) AS t(a) JOIN VALUES (2) AS u(A) ON true WHERE A = 2 ORDER BY a;

SELECT X FROM (SELECT 1 AS x, 2 AS X);

SELECT s.x, s.X FROM (SELECT 1 AS x, 2 AS X) s;

SELECT * FROM (SELECT 1 AS x, 2 AS X);

WITH c AS (SELECT 1 AS x, 2 AS X) SELECT X FROM c;
