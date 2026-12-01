-- A select item that refers to the alias of another item (true) or an unresolved column (false); chains, a column of
-- the same name, lambda parameters, aggregates and a negative control

SELECT x * 2 AS a, a + 1 AS b FROM VALUES (1), (2) AS t(x);

SELECT x AS a, x + 1 AS b FROM VALUES (1) AS t(x);

SELECT x * 2 AS x, x + 1 AS b FROM VALUES (1) AS t(x);

SELECT 2 AS a, a * 10 AS b, b + 1 AS c;

SELECT 1 AS a, transform(array(1, 2), a -> a + 1) AS l;

SELECT 'p' AS a, concat(a, 'q') AS b, upper(b) AS c;

SELECT sum(x) AS s, s * 2 AS d FROM VALUES (1), (2) AS t(x);

-- @setup
CREATE OR REPLACE TEMPORARY VIEW w_lca AS SELECT 1 AS a, a + 1 AS b;

-- @set spark.sql.lateralColumnAlias.enableImplicitResolution=false
SELECT * FROM w_lca;
