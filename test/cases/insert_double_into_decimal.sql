-- A DOUBLE or FLOAT stored into a DECIMAL column is converted as CAST converts it (Decimal(d) of its shortest text, a
-- FLOAT widened to DOUBLE first; live Spark 3.5.10), not from its binary expansion.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE idd (id INT, d DECIMAL(38, 18), e DECIMAL(20, 4), a ARRAY<DECIMAL(30, 15)>, s STRUCT<x: DECIMAL(25, 12)>) USING parquet;

-- @setup
CREATE TABLE idd_src (id INT, x DOUBLE, f FLOAT) USING parquet;

-- @setup
INSERT INTO idd_src VALUES (1, 3245874D, CAST(0.1 AS FLOAT)), (2, -93853D, CAST(-2.7 AS FLOAT)), (3, 0.1D, CAST(1e10 AS FLOAT)), (4, 1.00005D, NULL), (5, 128.92D, CAST(16777217 AS FLOAT)), (6, CAST('NaN' AS DOUBLE), CAST(3.4 AS FLOAT)), (7, 123456789012.34565D, CAST(1e-7 AS FLOAT));

-- @setup
INSERT INTO idd SELECT id, x, x, array(x, 1.1D), named_struct('x', x) FROM idd_src;

-- @setup
INSERT INTO idd SELECT id + 10, f, f, array(f), named_struct('x', f) FROM idd_src;

-- @setup
INSERT INTO idd VALUES (21, 3245874D, 1.00005D, array(128.92D), named_struct('x', 0.1D));

SELECT * FROM idd WHERE id < 10 ORDER BY id;

SELECT * FROM idd WHERE id BETWEEN 11 AND 20 ORDER BY id;

SELECT * FROM idd WHERE id = 21;

INSERT INTO idd (id, d) VALUES (30, 1e30D);

SELECT CAST(x AS DECIMAL(38, 18)), CAST(f AS DECIMAL(38, 18)), CAST(x AS DECIMAL(20, 4)) FROM idd_src ORDER BY id;
