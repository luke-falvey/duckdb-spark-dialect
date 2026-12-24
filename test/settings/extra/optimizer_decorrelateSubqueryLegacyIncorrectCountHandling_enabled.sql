-- true: a correlated scalar subquery with a non-empty GROUP BY whose aggregate is not NULL over no rows gives that
-- value (count 0) for an outer row without a match; false gives NULL. Ungrouped subqueries, NULL-on-empty aggregates
-- and a HAVING false over no rows are the same under both values. Read when each query is optimized (a view follows
-- the session value).
-- @setup
CREATE TABLE dcl (a INT) USING parquet;

-- @setup
CREATE TABLE dcr (c INT) USING parquet;

-- @setup
INSERT INTO dcl VALUES (1), (2);

-- @setup
INSERT INTO dcr VALUES (1), (1);

-- @setup
CREATE TEMPORARY VIEW dcv AS SELECT a, (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c GROUP BY c) AS n FROM dcl;

SELECT a, (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c) FROM dcl ORDER BY a;

SELECT a, (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c GROUP BY c) FROM dcl ORDER BY a;

SELECT a, (SELECT count(*) + 1 FROM dcr WHERE dcl.a = dcr.c GROUP BY c) FROM dcl ORDER BY a;

SELECT a, (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c GROUP BY c HAVING count(*) >= 1) FROM dcl ORDER BY a;

SELECT a, (SELECT sum(c) FROM dcr WHERE dcl.a = dcr.c GROUP BY c) FROM dcl ORDER BY a;

SELECT a FROM dcl WHERE (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c GROUP BY c) = 0 ORDER BY a;

SELECT a, (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c GROUP BY 'k') FROM dcl ORDER BY a;

SELECT a, (SELECT count(*) FROM dcr WHERE dcl.a = dcr.c GROUP BY c HAVING count(*) <= 1) FROM dcl ORDER BY a;

SELECT * FROM dcv ORDER BY a;
