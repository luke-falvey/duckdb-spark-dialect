-- decode(expr, key, result, ..., [default]): EqualNullSafe with Spark's coercion (a string column next to a number is a
-- number), and a missing default is a NULL of type STRING (Decode.createExpr)

-- @setup
CREATE TABLE dk(i INT, s STRING, x DOUBLE, dt DATE) USING parquet;

-- @setup
INSERT INTO dk VALUES (1, '1', 1.0D, DATE'2024-01-01'), (2, 'x', double('NaN'), NULL), (NULL, NULL, NULL, DATE'2024-02-01');

SELECT decode(s, 1, 'one', 2, 'two', 'other') FROM dk;

SELECT decode(s, 1.0, 'one', 'other') FROM dk;

SELECT decode(i, '1', 'one', 'x', 'ex', 'other') FROM dk;

SELECT decode(i, NULL, 'null', 1, 'one') FROM dk;

SELECT decode(x, 'NaN', 'nan', 1, 'one', 'other') FROM dk;

SELECT decode(dt, '2024-01-01', 1, 0) FROM dk;

SELECT decode(i, 1, 1, 2, 2L), typeof(decode(i, 1, 1, 2, 2L)), typeof(decode(i, 1, 1, 2L)) FROM dk;

SELECT decode(i, 1, dt), typeof(decode(i, 1, dt)) FROM dk;

SELECT decode(array(1), array(1), 'a', 'b');

SELECT decode(s, i, 'eq', 'ne') FROM dk;

SELECT decode('x', 1.5, 1.5);

SELECT decode(array(1), 1, 'a', 'b');

SELECT decode(map(1, 1), map(1, 1), 'a', 'b');

SELECT decode(i, 1, array(1)) FROM dk;

SELECT count(*) FROM dk WHERE decode(s, 1, true, false);

-- @set spark.sql.ansi.enabled=true
SELECT decode(s, 1, 'one', 'other') FROM dk;

-- @set spark.sql.ansi.enabled=true
SELECT decode(i, '1', 'one', 'other') FROM dk;

-- @set spark.sql.ansi.enabled=true
SELECT decode(i, 1, 1, 2, 2) FROM dk;

SELECT regexp_instr('abc', 'b', true);

SELECT regexp_instr('abc', 'b', '1'), regexp_instr('abc', 'b', 1.5);
