-- CombineConcats through a WHERE that moves below a join into a subquery, and into a window function's inputs

-- @setup
CREATE TABLE ccw (id INT, s STRING, ai ARRAY<INT>) USING parquet;

-- @setup
INSERT INTO ccw VALUES (1, 'a', array(1, 2)), (2, 'b', array(3)), (3, NULL, array(4)), (4, 'd', NULL);

-- @setup
CREATE TEMPORARY VIEW ccl AS SELECT * FROM VALUES (1, 'a', array(1, 2)), (2, 'b', array(3)) t(id, s, ai);

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT a.id, a.s || a.x FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT a.id FROM ccw b JOIN (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a ON a.id = b.id WHERE a.s || a.x LIKE '%][%' AND b.id < 5;

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a, ccw b WHERE a.id = b.id AND a.s || a.x LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a JOIN ccw b ON a.id = b.id AND a.s || a.x LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a JOIN ccw b ON a.id = b.id WHERE b.s || a.x LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a LEFT JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT a.id FROM ccw b LEFT JOIN (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT a.id FROM ccw b RIGHT JOIN (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT b.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a FULL JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT b.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a FULL JOIN ccw b ON a.id = b.id WHERE coalesce(a.s || a.x, ' ][') LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a LEFT SEMI JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a LEFT ANTI JOIN ccw b ON a.id = b.id + 1 WHERE a.s || a.x LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a JOIN ccw b ON a.id = b.id JOIN ccw c ON c.id = a.id WHERE a.s || a.x LIKE '%][%' AND c.id > 0;

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccl) a JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%';

SELECT a.id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a JOIN ccw b ON a.id = b.id WHERE a.s || a.x LIKE '%][%' OR b.id = 2;

SELECT id FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) a WHERE a.s || a.x LIKE '%][%' AND id IN (SELECT id FROM ccw);

SELECT max(s || x) OVER () FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, max(s || x) OVER (PARTITION BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT x, max(s || x) OVER (PARTITION BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT max(s || x) OVER (PARTITION BY id), min(s || x) OVER (PARTITION BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT max(s || x) OVER (PARTITION BY id), max(x) OVER (PARTITION BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, s || x, max(id) OVER () FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, s || x, max(s || x) OVER (PARTITION BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, s || x || max(id) OVER () FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, count(*) OVER (PARTITION BY (s || x) LIKE '%][%') FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, rank() OVER (ORDER BY s || x), lag(s || x) OVER (ORDER BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, lag('p' || x) OVER (ORDER BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw);

SELECT id, lag('p' || x) OVER (ORDER BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccl);

SELECT id, s || x, max(id) OVER () FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccl);

SELECT * FROM (SELECT id, max(s || x) OVER (PARTITION BY id) m FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw)) WHERE m LIKE '%][%';

SELECT id, max(s || x) OVER (PARTITION BY id) FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) WHERE id < 3;

-- @ordered
SELECT id, max(s || x) OVER (PARTITION BY id) m FROM (SELECT id, s, CAST(ai || array(1) AS STRING) x FROM ccw) ORDER BY m, id;

SELECT id, s || CAST(ai || array(1) AS STRING), max(s || CAST(ai || array(1) AS STRING)) OVER (PARTITION BY id) FROM ccw;

SELECT id, max('p' || x) OVER (PARTITION BY id), 'q' || y FROM (SELECT id, CAST(ai || array(1) AS STRING) x, CAST(ai || array(2) AS STRING) y FROM ccw);
