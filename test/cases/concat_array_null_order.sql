-- @matrix spark.sql.ansi.enabled=false,true
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- An array concat with a NULL argument (live 3.5.10): Spark's array Concat evaluates its children lazily and stops at
-- the first NULL, also when ConstantFolding evaluates a foldable Concat. A failing foldable argument before the first
-- NULL raises, over no rows too (ConstantFolding folds it as a child of a Concat that is not foldable); one after it
-- never does. A higher-order function is never foldable to Spark: before the first NULL it is evaluated row by row.

-- @setup
CREATE TABLE can_empty (i INT) USING parquet;

-- @setup
CREATE TABLE can_one USING parquet AS SELECT 1 AS i;

SELECT concat(transform(array(1), x -> x div 0), CAST(NULL AS ARRAY<INT>)) AS r;

SELECT concat(CAST(NULL AS ARRAY<INT>), transform(array(1), x -> x div 0)) AS r;

SELECT concat(transform(array(1), x -> x div 0), CAST(NULL AS ARRAY<INT>)) AS r FROM can_empty;

SELECT concat(transform(array(1), x -> x div 0), CAST(NULL AS ARRAY<INT>)) AS r FROM can_one;

SELECT concat(CAST(NULL AS ARRAY<INT>), transform(array(1), x -> x div 0)) AS r FROM can_one;

SELECT concat(transform(array(i), x -> x div 0), CAST(NULL AS ARRAY<INT>)) AS r FROM can_one;

SELECT concat(CAST(NULL AS ARRAY<INT>), transform(array(i), x -> x div 0)) AS r FROM can_one;

SELECT concat(array(1 div 0), CAST(NULL AS ARRAY<INT>)) AS r;

SELECT concat(CAST(NULL AS ARRAY<INT>), array(1 div 0)) AS r;

SELECT concat(array(1 div 0), CAST(NULL AS ARRAY<INT>)) AS r FROM can_empty;

SELECT concat(array(i), array(1 div 0), CAST(NULL AS ARRAY<INT>)) AS r FROM can_empty;

SELECT concat(array(i), CAST(NULL AS ARRAY<INT>), array(1 div 0)) AS r FROM can_empty;

SELECT size(concat(filter(array(1), x -> 1 div 0 = x), CAST(NULL AS ARRAY<INT>))) AS r;

SELECT concat(transform(array(1), x -> x + 1), CAST(NULL AS ARRAY<INT>)) AS a, concat(array(1), transform(array(i), x -> x * 2)) AS b FROM can_one;
