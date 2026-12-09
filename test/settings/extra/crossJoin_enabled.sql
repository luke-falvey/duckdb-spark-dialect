-- false: an inner join that is a cartesian product after Spark's join reordering, or an outer join whose ON condition
-- does not reference both sides, raises _LEGACY_ERROR_TEMP_1211 when the query runs; CROSS JOIN, a condition on both
-- sides, a constant false condition, an empty side, semi joins and subqueries do not
-- @setup
CREATE TABLE cj1 (x INT) USING parquet;

-- @setup
CREATE TABLE cj2 (y INT) USING parquet;

-- @setup
CREATE TABLE cj3 (z INT) USING parquet;

-- @setup
INSERT INTO cj1 VALUES (1);

-- @setup
INSERT INTO cj2 VALUES (1);

-- @setup
INSERT INTO cj3 VALUES (1);

SELECT * FROM cj1, cj2;

SELECT * FROM cj1 JOIN cj2;

SELECT * FROM cj1, cj2 WHERE x = y;

SELECT * FROM cj1 CROSS JOIN cj2;

SELECT * FROM cj1 JOIN cj2 ON cj1.x = 1 AND cj2.y = 1;

SELECT * FROM cj1, cj2, cj3 WHERE x = z AND y = z;

SELECT * FROM cj1, cj2, cj3 WHERE y = z;

SELECT * FROM cj1, cj2, cj3 WHERE x + y = z;

SELECT * FROM cj1 CROSS JOIN cj2 JOIN cj3 ON x = z;

SELECT * FROM cj1, cj2 CROSS JOIN cj3 WHERE y = z;

SELECT * FROM cj1 JOIN cj2 CROSS JOIN cj3 WHERE y = z;

SELECT * FROM cj1 LEFT JOIN cj2 ON x = 1;

SELECT * FROM cj1 LEFT JOIN cj2 ON x = y;

SELECT * FROM cj1 FULL JOIN cj2 ON x = y;

SELECT * FROM cj1 JOIN cj2 ON false;

SELECT * FROM cj1 JOIN (SELECT * FROM cj2 LIMIT 0) ON true;

SELECT * FROM cj1 LEFT SEMI JOIN cj2;

SELECT * FROM cj1 WHERE x IN (SELECT y FROM cj2);

SELECT x, (SELECT max(y) FROM cj2) FROM cj1;

SELECT * FROM cj1 NATURAL JOIN cj2;

SELECT * FROM (SELECT * FROM VALUES (1) a(x)) JOIN (SELECT * FROM VALUES (2) b(y));

-- a USING join is joined on its keys (one or several, inner or outer), a LATERAL subquery on the columns it reads; a
-- relation after them that no conjunct reaches is still a cartesian product (conf-fuzz seed 9123)
SELECT * FROM VALUES (1, 'a') a(k, s) JOIN VALUES (1, 'b') b(k, t) USING (k);

SELECT * FROM VALUES (1, 'a') a(k, s) JOIN VALUES (1, 'a') b(k, s) USING (k, s);

SELECT * FROM VALUES (1, 'a') a(k, s) LEFT JOIN VALUES (2, 'b') b(k, t) USING (k);

SELECT * FROM VALUES (1, 'a') a(k, s) JOIN VALUES (1, 'b') b(k, t) USING (k) JOIN VALUES (1) c(x) ON c.x = a.k;

SELECT * FROM VALUES (1, 'a') a(k, s) JOIN VALUES (1, 'b') b(k, t) USING (k), VALUES (3) c(x);

SELECT * FROM VALUES (1) a(x), LATERAL (SELECT a.x + 1 AS z) l;

SELECT * FROM VALUES (1) a(x) CROSS JOIN VALUES (2) b(y);
