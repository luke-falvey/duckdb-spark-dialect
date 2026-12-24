-- Qualified references to a USING / NATURAL join column (a.k, b.k) and to the merged column (k), in the select list,
-- in expressions, WHERE, ORDER BY and outer joins (Spark 3.5 keeps both sides' columns reachable by qualifier).
CREATE TEMPORARY VIEW jt AS SELECT * FROM VALUES (1, 10), (2, 20), (3, NULL) AS jt(id, k);

CREATE TEMPORARY VIEW ju AS SELECT * FROM VALUES (7, 10), (8, 30), (9, NULL) AS ju(id, k);

SELECT a.id, (a.id & b.k) FROM jt a JOIN ju b USING (k) ORDER BY a.id;

SELECT a.id, b.k, a.k, k FROM jt a JOIN ju b USING (k) ORDER BY a.id;

SELECT a.id, b.id, b.k FROM jt a LEFT JOIN ju b USING (k) ORDER BY a.id;

SELECT a.id, b.id, a.k, b.k, k FROM jt a FULL JOIN ju b USING (k) ORDER BY a.id, b.id;

SELECT a.id, b.id, a.k, b.k, k FROM jt a RIGHT JOIN ju b USING (k) ORDER BY b.id;

SELECT a.id FROM jt a JOIN ju b USING (k) WHERE b.k > 5 ORDER BY b.k;

SELECT a.id, b.k + 1 FROM jt a NATURAL JOIN ju b ORDER BY a.id;

SELECT a.id, b.k * 2 FROM jt a JOIN ju b USING (k) ORDER BY 1;

SELECT * FROM jt a JOIN ju b USING (k);

SELECT b.* FROM jt a JOIN ju b USING (k);

SELECT a.*, b.k FROM jt a JOIN ju b USING (k);

SELECT jt.k, ju.k FROM jt JOIN ju USING (k);

SELECT a.id, b.k FROM jt a JOIN ju b USING (id) ORDER BY a.id;

SELECT k FROM jt a JOIN ju b USING (id);

SELECT b.* FROM jt a LEFT JOIN ju b USING (k) ORDER BY a.id;

SELECT a.* FROM jt a LEFT JOIN ju b USING (k) ORDER BY a.id;

SELECT b.* FROM jt a RIGHT JOIN ju b USING (k) ORDER BY b.id;

SELECT a.* FROM jt a RIGHT JOIN ju b USING (k) ORDER BY b.id;

SELECT a.*, b.* FROM jt a FULL JOIN ju b USING (k) ORDER BY a.id, b.id;

SELECT b.* FROM jt a NATURAL JOIN ju b;

SELECT b.* FROM jt a JOIN ju b USING (id, k);

CREATE TEMPORARY VIEW jw AS SELECT * FROM VALUES (10, 'x', 1) AS jw(k, s, id);

SELECT c.* FROM jt a JOIN jw c USING (id) ORDER BY 1;

SELECT c.*, a.* FROM jt a JOIN jw c USING (k) ORDER BY 1;

CREATE TEMPORARY VIEW jx AS SELECT * FROM VALUES (1, 10, 'xa', 100), (2, 20, 'xb', 200) AS jx(id, k, a, b);

CREATE TEMPORARY VIEW jy AS SELECT * FROM VALUES (7, 10, 'ya', 700), (8, 30, 'yb', 800) AS jy(id, k, a, b);

SELECT a.id, b.k FROM jx a JOIN jy b USING (k);

SELECT a.id, a.k FROM jx a JOIN jy b USING (k);

SELECT b.id FROM jx a JOIN jy b USING (k) WHERE b.k > 0;

SELECT a.id, b.k FROM jx a LEFT JOIN jy b USING (k) ORDER BY a.id;

SELECT b.id, b.k FROM jx a RIGHT JOIN jy b USING (k) ORDER BY b.id;

SELECT b.id, a.k FROM jx a RIGHT JOIN jy b USING (k) ORDER BY b.id;

SELECT a.k, b.k FROM jx a FULL JOIN jy b USING (k);

SELECT a.id, b.k FROM jx a JOIN ju b USING (k);

SELECT a.id, b.k FROM jt a JOIN jy b USING (k);

SELECT a.id, b.k FROM jx a JOIN jy b USING (id);

SELECT p.id, q.k FROM jx p JOIN jy q USING (k);
