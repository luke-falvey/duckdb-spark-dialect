-- PIVOT values: cast to the pivot column's type before they are compared; the output columns named as written

SELECT * FROM (SELECT 1 AS a, true) PIVOT (max(a) FOR true IN ('x', 'y'));

SELECT * FROM (SELECT 1 AS a, 'y' AS `true`) PIVOT (max(a) FOR true IN ('x', 'y'));

SELECT * FROM (SELECT 1 AS a, true) PIVOT (max(a) FOR `true` IN ('x', 'y'));

SELECT * FROM (SELECT 1 AS a, true AS b) PIVOT (max(a) FOR b IN ('y', 'n'));

SELECT * FROM (SELECT 1 AS a, '2' AS b) PIVOT (max(a) FOR b IN (2, 3));

SELECT * FROM (SELECT 1 AS a, '02' AS b) PIVOT (max(a) FOR b IN (2, 3));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (null, 2));

SELECT * FROM (SELECT 1 AS a, TIMESTAMP '2024-01-01 00:00:00' AS b) PIVOT (max(a) FOR b IN ('2024-01-01', DATE '2024-01-02'));

SELECT * FROM (SELECT 1 AS a, 1Y AS b, 'q' c) PIVOT (max(a) FOR (b, c) IN ((1, 'q'), (2, 'r')));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (true));

SELECT * FROM (SELECT 1 AS a, true AS b) PIVOT (max(a) FOR b IN (1, 0));

SELECT * FROM (SELECT 1 AS a, NULL AS b) PIVOT (max(a) FOR b IN (1, 0));

SELECT * FROM (SELECT 1 AS a, 'q ' AS b) PIVOT (max(a) FOR b IN ('q', 'q '));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (2L));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (2L, 3));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (2.5));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN ('2'));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN ('02', '3'));

SELECT * FROM (SELECT 1 AS a, 2Y AS b) PIVOT (max(a) FOR b IN (258));

SELECT * FROM (SELECT 1 AS a, DATE '2024-01-01' AS b) PIVOT (max(a) FOR b IN ('2024-1-01', '2025-1-01'));

SELECT * FROM (SELECT 1 AS a, DATE '2024-01-01' AS b) PIVOT (max(a) FOR b IN (TIMESTAMP '2024-01-01 10:00:00'));

SELECT * FROM (SELECT 1 AS a, DATE '2024-01-01' AS b) PIVOT (max(a) FOR b IN (1));

SELECT * FROM (SELECT 1 AS a, true AS b) PIVOT (max(a) FOR b IN (0, 1));

SELECT * FROM (SELECT 1 AS a, true AS b) PIVOT (max(a) FOR b IN (5));

SELECT * FROM (SELECT 1 AS a, true AS b) PIVOT (max(a) FOR b IN ('yes'));

SELECT * FROM (SELECT 1 AS a, true AS b) PIVOT (max(a) FOR b IN (DATE '2024-01-01'));

SELECT * FROM (SELECT 1 AS a, '2024-01-01' AS b) PIVOT (max(a) FOR b IN (DATE '2024-01-01', true));

SELECT * FROM (SELECT 1 AS a, 'true' AS b) PIVOT (max(a) FOR b IN (true, 1.50));

SELECT * FROM (SELECT 1 AS a, '1.50' AS b) PIVOT (max(a) FOR b IN (true, 1.50));

SELECT * FROM (SELECT 1 AS a, '1.5' AS b) PIVOT (max(a) FOR b IN (1.50, 1.5D));

SELECT * FROM (SELECT 1 AS a, 0.1F AS b) PIVOT (max(a) FOR b IN (0.1));

SELECT * FROM (SELECT 1 AS a, 0.1F AS b) PIVOT (max(a) FOR b IN (0.1D));

SELECT * FROM (SELECT 1 AS a, 0.1D AS b) PIVOT (max(a) FOR b IN (0.1F));

SELECT * FROM (SELECT 1 AS a, array(1) AS b) PIVOT (max(a) FOR b IN (array(1L)));

SELECT * FROM (SELECT 1 AS a, 'A' AS b) PIVOT (max(a) FOR b IN (X'41'));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (DATE '2024-01-01'));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (array(1)));

SELECT * FROM (SELECT 1 AS a, CAST(NULL AS INT) AS b) PIVOT (max(a) FOR b IN ('x', 3));

SELECT * FROM (SELECT 1 AS a, 1.50 AS b) PIVOT (max(a) FOR b IN (1.50, 2.10));

SELECT * FROM (SELECT 1 AS a, 2 AS b) PIVOT (max(a) FOR b IN (2.0, 3));

SELECT * FROM (SELECT 1 AS a, 'x' AS b) PIVOT (max(a) FOR b IN ('x', DATE '2024-01-01'));

SELECT * FROM (SELECT 1 AS a, 'x' AS b) PIVOT (max(a) s, min(a) t FOR b IN ('x', 1.50));

SELECT * FROM (SELECT 1 AS a, 'x' AS b) PIVOT (max(a) FOR b IN (null, true));

SELECT * FROM (SELECT 1 AS a, 2 AS b UNION ALL SELECT 5, 3) PIVOT (max(a) x, sum(a) y FOR b IN ('02', 3.7, 7));
