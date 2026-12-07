-- A NULL literal IN an empty subquery: NULL (true, legacy) or false; NOT IN, a column operand, a subquery that is not
-- empty, in WHERE, and a negative control

SELECT CAST(NULL AS INT) NOT IN (SELECT x FROM VALUES (1) t(x) WHERE false);

SELECT NULL IN (SELECT x FROM VALUES (1) t(x) WHERE x > 5) AS r;

SELECT CAST(NULL AS INT) IN (SELECT x FROM VALUES (1) t(x));

SELECT y IN (SELECT x FROM VALUES (1) t(x) WHERE false) FROM VALUES (CAST(NULL AS INT)), (2) u(y);

SELECT count(*) FROM VALUES (1), (2) u(y) WHERE CAST(NULL AS INT) NOT IN (SELECT x FROM VALUES (1) t(x) WHERE false);

SELECT 1 IN (SELECT x FROM VALUES (1) t(x) WHERE false), 1 IN (SELECT x FROM VALUES (1) t(x));

-- an IN subquery in a join's ON condition: true (legacy) evaluates it as Spark's InSubqueryExec does (NULL for a NULL
-- operand and an empty subquery) when the conjunct stays in the join (the preserved side of an outer join, or both
-- sides); a conjunct of the nullable side only or of one side of an inner join is pushed below the join (false)
-- @setup
CREATE TABLE nie_t (c INT) USING parquet;

-- @setup
INSERT INTO nie_t VALUES (1), (NULL);

-- @setup
CREATE TABLE nie_u (d INT) USING parquet;

-- @setup
INSERT INTO nie_u VALUES (2);

-- @setup
CREATE TABLE nie_e (e INT) USING parquet;

SELECT * FROM nie_t LEFT JOIN nie_u ON (nie_t.c IN (SELECT e FROM nie_e)) IS NULL ORDER BY c;

SELECT * FROM nie_t LEFT JOIN nie_u ON (c NOT IN (SELECT e FROM nie_e)) IS NULL ORDER BY c;

SELECT * FROM nie_u RIGHT JOIN nie_t ON (nie_t.c IN (SELECT e FROM nie_e)) IS NULL ORDER BY c;

SELECT * FROM nie_u LEFT JOIN nie_t ON (nie_t.c IN (SELECT e FROM nie_e)) IS NULL ORDER BY c;

SELECT * FROM nie_t JOIN nie_u ON (nie_t.c IN (SELECT e FROM nie_e)) IS NULL ORDER BY c;

SELECT * FROM nie_t FULL JOIN nie_u ON (nie_t.c IN (SELECT e FROM nie_e)) IS NULL ORDER BY c, d;

SELECT * FROM nie_t WHERE (c IN (SELECT e FROM nie_e)) IS NULL;
