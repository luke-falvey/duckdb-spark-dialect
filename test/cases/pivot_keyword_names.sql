-- Keywords as the names of a PIVOT's aggregates, values and columns.

-- @setup
CREATE TABLE pv_k(k INT, transform INT) USING parquet;

-- @setup
INSERT INTO pv_k VALUES (1, 10), (2, 20);

SELECT * FROM pv_k PIVOT(sum(transform) AS some FOR k IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(sum(transform) AS some, max(transform) AS x FOR k IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(sum(transform) AS for FOR k IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(sum(transform) AS s, max(transform) AS for FOR k IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(sum(transform) AS any, max(transform) AS every FOR k IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(sum(transform) for FOR k IN (1 AS a, 3 AS c));

SELECT * FROM (SELECT k AS for, transform FROM pv_k) PIVOT(sum(transform) FOR for IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(sum(transform) FOR k IN (1 AS for, 3 AS in));

SELECT * FROM pv_k PIVOT(sum(transform) FOR k IN (1 for, 3 some));

SELECT * FROM (SELECT CAST(k AS DECIMAL(10,2)) k, transform FROM pv_k) PIVOT(sum(transform) AS some, max(transform) AS for FOR k IN (1 AS a, 3 AS c));

SELECT * FROM VALUES (1, 10), (2, 20) t(k, transform) PIVOT(sum(transform) AS s FOR k IN (1 AS a, 3 AS c));

SELECT * FROM (SELECT CAST(k AS INT) k, transform FROM VALUES (1, 10), (2, 20) t(k, transform)) PIVOT(sum(transform) AS s FOR k IN (1 AS a, 3 AS c));

SELECT * FROM pv_k PIVOT(max(k) AS in, sum(k) AS pivot FOR transform IN (10 AS end, 20 AS case));

SELECT * FROM (SELECT 1 AS some, 2 AS for, 3 AS v) PIVOT(sum(v) AS any FOR (some, for) IN ((1, 2) AS every));
