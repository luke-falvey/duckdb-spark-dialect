-- ApplyCharTypePadding inside a lambda body (live Spark 3.5.10, sign-off seed 109206): a captured CHAR(n) column compared
-- with a literal or with another CHAR column pads there as anywhere else, also in the functions the dialect writes as a
-- lambda over their argument (array_distinct(CASE ch WHEN 'ABC' THEN ai END)). A lambda parameter is no column.

-- @setup
CREATE TABLE cl (id INT, ch CHAR(5), c7 CHAR(7), s STRING, ai ARRAY<INT>, m MAP<STRING, INT>, ast ARRAY<STRING>) USING parquet;

-- @setup
INSERT INTO cl VALUES (1, 'ABC', 'ABC', 'ABC', array(1, 1), map('a', 1), array('ABC', 'x')), (2, 'x', 'y', 'x  ', array(2, NULL), map('b', 2), array('x    ')), (3, NULL, 'x', NULL, NULL, NULL, NULL);

SELECT id, array_distinct(CASE 'ABC' WHEN ch THEN ai END), array_distinct(if(ch = 'ABC', ai, NULL)), array_distinct(if(ch IN ('ABC', 'q'), ai, NULL)) FROM cl ORDER BY id;

SELECT id, array_union(if(ch = 'ABC', ai, NULL), array(3)), array_except(if(ch = 'ABC', ai, NULL), array(3)), arrays_overlap(if(ch = 'ABC', ai, NULL), ai) FROM cl ORDER BY id;

SELECT id, transform(ai, x -> ch = 'ABC'), transform(ai, (x, i) -> i + if(ch = 'ABC', 10, 0)), transform(ai, x -> ch = 'ABC      '), transform(ai, x -> ch = c7), transform(ai, x -> ch = s) FROM cl ORDER BY id;

SELECT id, transform(ai, x -> ch IN ('ABC', NULL)), transform(ai, x -> ch NOT IN ('ABC')), transform(ai, x -> ch <=> 'ABC'), transform(ai, x -> nullif(ch, 'ABC')) FROM cl ORDER BY id;

SELECT id, transform(ai, x -> transform(ai, y -> ch = 'ABC')), transform(ai, x -> transform(ai, (y, i) -> if('ABC' = ch, x + i, y))) FROM cl ORDER BY id;

SELECT id, filter(ast, x -> x = ch), filter(ast, x -> x = 'ABC'), transform(array(ch), x -> x = 'ABC') FROM cl ORDER BY id;

SELECT id, aggregate(ai, 0, (a, x) -> a + if(ch = 'ABC', x, 0)), aggregate(ai, 0, (a, x) -> a + if(ch = 'ABC', x, 0), a -> if(ch = 'ABC', a, -1)) FROM cl ORDER BY id;

SELECT id, zip_with(ai, ai, (x, y) -> ch = 'ABC'), map_filter(m, (k, w) -> ch = 'ABC'), transform_values(m, (k, w) -> if(ch = 'ABC', w, 0)), exists(ai, x -> ch = 'ABC') FROM cl ORDER BY id;

-- ===== aggregate over a NULL array is NULL, whatever the finish lambda gives for a NULL accumulator =====
SELECT id, aggregate(ai, 0, (a, x) -> a + x, a -> -1), reduce(ai, 0, (a, x) -> a + x, a -> isnull(a)), aggregate(ai, CAST(NULL AS INT), (a, x) -> a + x, a -> isnull(a)) FROM cl ORDER BY id;

-- ===== a CHAR column among the items of an IN that holds an item that can fail is compared as it is (sign-off seed 409207) =====
SELECT id, 'ABC' IN (repeat(s, 5), ch), 'ABC' NOT IN (repeat(s, 5), ch), ch IN (repeat(s, 5), ch), ch IN (repeat(s, 5), 'ABC') FROM cl ORDER BY id;

SELECT id, transform(ai, x -> 'ABC' IN (repeat(s, 5), ch)), 'ABC' IN (ch, 'x') FROM cl ORDER BY id;
