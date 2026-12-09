-- max_by / min_by ties through the aggregate's other storage paths (engine review of the tie fix): values and keys
-- longer than 12 bytes (copied to the arena), nested values (kept as sort keys), more rows than one chunk, and window
-- frames longer than the segment tree's fanout (16). Spark keeps the later of tied rows in each.

SELECT max_by(repeat('x', 20) || id, 1), min_by(repeat('y', 20) || id, 1), count(*) FROM range(0, 5000);

SELECT id % 3 AS g, max_by(repeat('v', 15) || id, 'k'), min_by(repeat('w', 15) || id, 'k') FROM range(0, 5000)
GROUP BY id % 3;

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', repeat('k', 30)), ('b', repeat('k', 30)), ('c', repeat('j', 30)),
  ('d', repeat('j', 30)) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y), max_by(z, y), min_by(z, y)
FROM VALUES (array(1), 2, named_struct('p', 'a')), (array(2), 2, named_struct('p', 'b')), (array(3), 1, named_struct('p', 'c')),
  (array(4), 1, named_struct('p', 'd')) AS tab(x, y, z);

SELECT max_by(array(id, id), id % 2), min_by(named_struct('i', id), id % 2) FROM range(0, 3000);

SELECT max(m1), min(m1), max(m2), min(m2), count(DISTINCT m3) FROM (
  SELECT max_by(repeat('r', 14) || id, id DIV 40) OVER (ORDER BY id ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) AS m1,
         min_by(id, id DIV 40) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS m2,
         max_by(id, 0) OVER (ORDER BY id ROWS BETWEEN 20 PRECEDING AND 20 FOLLOWING) AS m3
  FROM range(0, 300));

SELECT id, max_by(repeat('s', 13) || id, 0) OVER (ORDER BY id ROWS BETWEEN 30 PRECEDING AND CURRENT ROW),
       min_by(id, 7) OVER (ORDER BY id ROWS BETWEEN 17 PRECEDING AND 17 FOLLOWING)
FROM range(0, 60) WHERE id % 13 = 0;
