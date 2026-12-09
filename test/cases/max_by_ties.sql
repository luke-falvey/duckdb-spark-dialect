-- max_by / min_by on ties: Spark's MaxMinBy keeps the old buffer only when its ordering is strictly better
-- (MaxBy: old > new, MinBy: old < new), so a later row with an equal ordering replaces it; partial buffers merge the
-- same way, the right one winning a tie. A NULL ordering skips the row, a NULL value with the extreme ordering is
-- returned. Rows in one partition (a VALUES table, ungrouped or grouped) give the last tied row. (args sweep seed
-- 9157: max_by over ('a', 10), ('b', 127Y), ('c', 127Y) is 'c')

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', 10), ('b', 127Y), ('c', 127Y) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', 1), ('b', 1), ('c', 1) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', 5), ('b', 9), ('c', 9), ('d', 0), ('e', 0) AS tab(x, y);

SELECT g, max_by(x, y), min_by(x, y) FROM VALUES (1, 'a', 2), (1, 'b', 2), (2, 'c', NULL), (2, 'd', 3), (2, 'e', 3),
  (3, 'f', NULL), (3, 'g', NULL), (4, NULL, 7), (4, 'h', 6), (5, 'i', 4), (5, NULL, 4) AS tab(g, x, y) GROUP BY g;

-- a NULL ordering skips the row; a NULL value at the extreme is returned
SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', NULL), ('b', 3), (NULL, 3), ('c', NULL) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', CAST(NULL AS INT)), ('b', NULL) AS tab(x, y);

SELECT max_by(x, y) FROM VALUES ('a', 1) AS tab(x, y) WHERE false;

-- ties of other ordering types
SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', 'p'), ('b', 'q'), ('c', 'q'), ('d', 'p') AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', 1.50BD), ('b', 1.5BD), ('c', 0.25BD), ('d', 0.250BD) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', DATE '2024-01-01'), ('b', DATE '2024-01-01'), ('c', DATE '2023-01-01'),
  ('d', DATE '2023-01-01') AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', TIMESTAMP '2024-01-01 00:00:00'), ('b', TIMESTAMP '2024-01-01 00:00:00')
  AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', CAST('NaN' AS DOUBLE)), ('b', CAST('NaN' AS DOUBLE)), ('c', 0.0D),
  ('d', -0.0D), ('e', -1.0D), ('f', -1.0D) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', array(1, 2)), ('b', array(1, 2)), ('c', array(0)), ('d', array(0))
  AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES ('a', named_struct('p', 1)), ('b', named_struct('p', 1)), ('c', named_struct('p', 0)),
  ('d', named_struct('p', 0)) AS tab(x, y);

SELECT max_by(x, y), min_by(x, y) FROM VALUES (1, 2), (2, 2), (3, 1), (4, 1) AS tab(x, y);

-- FILTER and a window frame in row order
SELECT max_by(x, y) FILTER (WHERE x <> 'c'), min_by(x, y) FILTER (WHERE x <> 'e')
FROM VALUES ('a', 5), ('b', 9), ('c', 9), ('d', 0), ('e', 0) AS tab(x, y);

SELECT id, max_by(x, y) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
       min_by(x, y) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
       max_by(x, y) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
FROM VALUES (1, 'a', 5), (2, 'b', 9), (3, 'c', 9), (4, 'd', 0), (5, 'e', 9), (6, 'f', 0) AS tab(id, x, y);

SELECT g, max_by(x, y) OVER (PARTITION BY g), min_by(x, y) OVER (PARTITION BY g)
FROM VALUES (1, 'a', 1), (1, 'b', 1), (2, 'c', 2), (2, 'd', 2) AS tab(g, x, y);
