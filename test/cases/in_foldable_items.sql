-- An IN whose value is not foldable: ConstantFolding folds each foldable item (In is no conditional) and raises while
-- optimizing if one fails, so an item that folds is a constant when the IN runs and the value is evaluated first. Over
-- a VOID value that raises (an out-of-range element of array(NULL)) Spark raises INVALID_ARRAY_INDEX under ANSI for a
-- row whatever the foldable items are (conf-fuzz 9163: an ordered evaluation over that always-NULL value let DuckDB's
-- statistics drop it). Below a conditional the user wrote a failing item is kept for a row. Live 3.5.10 goldens.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE ifi (s STRING, f DOUBLE, i INT) USING parquet;

-- @setup
INSERT INTO ifi VALUES ('a', 1.0, 1), (NULL, CAST('NaN' AS DOUBLE), NULL), ('', 2.0, 3);

SELECT s FROM ifi WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', CAST(1 div 1 AS STRING));

SELECT s FROM ifi WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', CAST(CAST('7' AS INT) AS STRING));

SELECT s FROM ifi WHERE if(isnan(f), NULL, array(NULL))[2] IN ('', CAST(1 div 1 AS STRING));

SELECT s FROM ifi WHERE if(isnan(f), NULL, array(NULL))[2] NOT IN ('', '2024');

SELECT s FROM ifi WHERE s IN ('a', CAST(1 div 1 AS STRING)) ORDER BY s;

SELECT s, s NOT IN ('x', CAST(2 div 1 AS STRING)) FROM ifi ORDER BY s;

SELECT i FROM ifi WHERE i IN (CAST(s AS INT), CAST('3' AS INT)) ORDER BY i;

SELECT i IN (1, CAST('a' AS INT)) FROM ifi WHERE false;

SELECT NOT if(true, i IN (i, CAST('a' AS INT)), false) FROM ifi WHERE false;

SELECT 1 IN (1, CAST('a' AS INT));
