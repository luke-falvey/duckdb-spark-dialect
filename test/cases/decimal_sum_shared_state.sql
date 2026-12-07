-- A decimal sum whose state DuckDB shares between an IN subquery's HAVING and the query above it (EXPORT_STATE, the
-- TPC-H Q18 shape): its merge read the sum width from the exported state type, so that with several threads the
-- sum was sometimes NULL (0 rows here) or, under ANSI, a false ARITHMETIC_OVERFLOW. Repeated: the failure depended on
-- a pointer value.

-- @setup

CREATE TABLE p3s_li USING parquet AS SELECT CAST(id % 400000 AS BIGINT) AS k, CAST(id % 5 + 1 AS DECIMAL(15,2)) AS v FROM range(2000000);

-- @setup

CREATE TABLE p3s_ord USING parquet AS SELECT CAST(id AS BIGINT) AS k FROM range(400000);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

SELECT count(*), sum(s) FROM (SELECT o.k, sum(l.v) AS s FROM p3s_ord o, p3s_li l WHERE o.k IN (SELECT k FROM p3s_li GROUP BY k HAVING sum(v) > 10) AND o.k = l.k GROUP BY o.k);

