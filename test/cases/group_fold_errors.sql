-- A GROUP BY expression that is foldable and fails when folded: PullOutGroupingExpressions puts it in a Project below
-- the Aggregate, and ColumnPruning drops it where nothing above reads it (count(*), coalesce(0, <it>)), so Spark
-- never evaluates it: one group, as a constant makes it. Read by the select list (or under grouping sets) it raises.
-- Live 3.5.10.

-- @setup
CREATE TABLE gfe (id INT, i INT, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO gfe VALUES (1, 1, array(1, 2)), (2, NULL, NULL);

SELECT count(*) FROM gfe GROUP BY element_at(array(1, 2), length(regexp_extract('0', '', 3)));

SELECT max(i), count(*) FROM gfe GROUP BY element_at(array(1, 2), length(regexp_extract('0', '', 3)));

SELECT coalesce(0, element_at(array(1, 2), length(regexp_extract('0', '', 3)))) FROM gfe GROUP BY element_at(array(1, 2), length(regexp_extract('0', '', 3)));

SELECT i, count(*) FROM gfe GROUP BY i, element_at(array(1, 2), length(regexp_extract('0', '', 3))) ORDER BY i;

SELECT count(*) FROM gfe GROUP BY element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2));

SELECT coalesce(0, element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2))) FROM gfe GROUP BY element_at(array(1, 2), if(CAST('a' AS INT) > 0, 1, 2));

SELECT count(*) FROM gfe GROUP BY element_at(array(1, 2), length(regexp_extract('0', '', 3))) HAVING count(*) > 0;

SELECT count(*) FROM gfe WHERE false GROUP BY element_at(array(1, 2), length(regexp_extract('0', '', 3)));

SELECT element_at(array(1, 2), length(regexp_extract('0', '', 3))) FROM gfe GROUP BY element_at(array(1, 2), length(regexp_extract('0', '', 3)));

SELECT count(*) FROM gfe GROUP BY element_at(ai, length(regexp_extract('0', '', 3)));

SELECT count(*), max(i) FROM gfe GROUP BY 1 + 1;

SELECT count(*) FROM gfe GROUP BY GROUPING SETS ((length(regexp_extract('0', '', 3))));
