-- TABLE(t) as an argument: of a table-valued function in FROM, also after a comma, and of a function in an expression

-- @setup
CREATE TABLE d8 (id INT, s STRING) USING parquet;

SELECT * FROM range(TABLE(d8));

SELECT * FROM range(TABLE d8);

SELECT * FROM range(1, TABLE(d8));

SELECT * FROM explode(TABLE(d8));

SELECT * FROM foo(TABLE(d8));

SELECT * FROM foo(TABLE(SELECT * FROM d8));

SELECT * FROM range(3), LATERAL explode(TABLE(d8));

SELECT upper(TABLE(d8)) FROM d8;

SELECT * FROM range(TABLE(nosuch));

SELECT * FROM d8 a, d8 b, range(1, 2), range(TABLE(d8));

SELECT * FROM d8 WHERE id IN (1, abs(TABLE(d8)));

SELECT * FROM d8 ORDER BY id, abs(TABLE(d8));

SELECT * FROM explode(TABLE d8);

SELECT 1, abs(TABLE(d8));
