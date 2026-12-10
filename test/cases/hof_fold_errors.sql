-- ConstantFolding folds the foldable parts of a higher-order function's lambda body too (the parts that read no lambda
-- variable), over no rows and over a NULL array as well: transform(ai, x -> x + <failing>) raises (live Spark 3.5.10).
-- A conditional inside the lambda (if, CASE, coalesce) keeps what fails as a branch, and so does a conditional around
-- the call; zip_with's NULL guard (NullIfAnyNull) is no conditional.

-- @setup
CREATE TABLE hfe (id INT, i INT, ai ARRAY<INT>, m MAP<STRING, INT>) USING parquet;

-- @setup
INSERT INTO hfe VALUES (1, 1, array(1, 2), map('a', 1)), (2, NULL, NULL, NULL);

SELECT transform(ai, x -> x + length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT filter(ai, x -> x > length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT exists(ai, x -> x = length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT forall(ai, x -> x = length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT aggregate(ai, 0, (acc, x) -> acc + length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT zip_with(ai, ai, (a, b) -> a + length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT map_filter(m, (k, v) -> v > length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT transform_values(m, (k, v) -> v + length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT array_sort(ai, (a, b) -> a - b + length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT transform(CAST(NULL AS ARRAY<INT>), x -> length(regexp_extract('0', '', 3))) FROM hfe WHERE false;

SELECT transform(ai, x -> transform(array(x), y -> y + length(regexp_extract('0', '', 3)))) FROM hfe WHERE false;

SELECT transform(ai, x -> CAST('a' AS INT)) FROM hfe WHERE false;

SELECT id FROM hfe WHERE size(transform(ai, x -> length(regexp_extract('0', '', 3)))) > 0;

SELECT transform(ai, x -> if(x > 0, length(regexp_extract('0', '', 3)), 0)) FROM hfe WHERE false;

SELECT transform(ai, x -> coalesce(x, length(regexp_extract('0', '', 3)))) FROM hfe WHERE false;

SELECT transform(ai, x -> CASE WHEN x > 0 THEN 1 ELSE length(regexp_extract('0', '', 3)) END) FROM hfe WHERE false;

SELECT if(i > 0, transform(ai, x -> length(regexp_extract('0', '', 3))), NULL) FROM hfe WHERE false;

SELECT if(i > 0, zip_with(ai, ai, (a, b) -> a + length(regexp_extract('0', '', 3))), NULL) FROM hfe WHERE false;

SELECT transform(ai, x -> x + length(regexp_extract(CAST(x AS STRING), '', 3))) FROM hfe WHERE false;

SELECT id, transform(ai, x -> x + 1), aggregate(ai, 0, (acc, x) -> acc + x), zip_with(ai, ai, (a, b) -> a * b), filter(ai, x -> x > i) FROM hfe ORDER BY id;
