-- @exact
-- sqlfluff:max_line_length:160
-- noqa: disable=LT08
-- SimplifyCasts' nested-cast rule (SPARK-37922) across projections: Spark's CollapseProject first merges a projection
-- into the one below it (a set operation's widening Project over its input, a subquery's or a CTE's select list), so an
-- outer Cast(f AS DOUBLE) over an inner Cast(int AS FLOAT) becomes Cast(Cast(int AS FLOAT) AS DOUBLE) and then
-- Cast(int AS DOUBLE): the FLOAT rounding is dropped (differential seed 9165: CAST(... AS FLOAT) EXCEPT a DOUBLE). A
-- projection that CollapseProject keeps apart (a non-cheap inner expression referenced twice, an Aggregate, a Sort, a
-- Join or a DISTINCT between) keeps it; a LIMIT between does not (live: exact). Parquet tables: over VALUES
-- ConvertToLocalRelation evaluates the inner projection first.

-- @setup
CREATE TABLE scc (i INT, bi BIGINT, db DOUBLE, k INT) USING parquet;

-- @setup
INSERT INTO scc VALUES (2147483647, 9007199254740991, 0D, 3), (-2147483645, -9007199254740991, 1D, -4);

-- @setup
CREATE TABLE scd (d DECIMAL(10,2), x DOUBLE) USING parquet;

-- @setup
INSERT INTO scd VALUES (1.25BD, 0D);

-- ===== a set operation's widening =====
SELECT CAST(i AS FLOAT) FROM scc UNION ALL SELECT 0D;

SELECT CAST(bi AS FLOAT) FROM scc UNION ALL SELECT 0D;

SELECT CAST(i AS FLOAT) FROM scc EXCEPT SELECT 0D;

SELECT CAST(~k + i AS FLOAT) FROM scc EXCEPT SELECT 0 / d FROM scd;

SELECT CAST(i AS FLOAT) FROM scc INTERSECT SELECT CAST(i AS DOUBLE) FROM scc;

SELECT 0D UNION ALL SELECT CAST(i AS FLOAT) FROM scc;

SELECT CAST(i AS FLOAT) AS f FROM scc UNION SELECT x FROM scd;

SELECT CAST(i AS FLOAT), i FROM scc UNION ALL SELECT 0D, 0;

SELECT CAST(i AS FLOAT) FROM scc UNION ALL SELECT 1L;

SELECT CAST(i AS FLOAT) FROM scc UNION ALL SELECT 1.5BD;

-- ===== a subquery or a CTE =====
SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc);

SELECT f + db FROM (SELECT CAST(i AS FLOAT) AS f, db FROM scc);

WITH c AS (SELECT CAST(bi AS FLOAT) AS f FROM scc) SELECT f + 0D FROM c;

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc) WHERE f > 0;

SELECT coalesce(f, 0D) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc);

SELECT f IN (2147483647D) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM (SELECT i FROM scc));

SELECT CAST(g AS DOUBLE) FROM (SELECT f AS g FROM (SELECT CAST(i AS FLOAT) AS f FROM scc));

-- ===== within one expression (the existing rule) =====
SELECT coalesce(CAST(i AS FLOAT), 0D), CAST(i AS FLOAT) IN (2147483647D) FROM scc;

-- ===== CollapseProject keeps the projections apart: the rounding is kept =====
SELECT CAST(f AS DOUBLE), f + 1D FROM (SELECT CAST(i AS FLOAT) AS f FROM scc);

SELECT f + db, f FROM (SELECT CAST(i AS FLOAT) AS f, db FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc LIMIT 5);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc GROUP BY 1);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f, rand() AS r FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i + rand() * 0 AS FLOAT) AS f FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc ORDER BY 1);

SELECT CAST(f AS DOUBLE) FROM (SELECT DISTINCT CAST(i AS FLOAT) AS f FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc) JOIN scd ON true;

SELECT CAST(i AS FLOAT) FROM scc UNION ALL SELECT CAST(i AS FLOAT) FROM scc UNION ALL SELECT 0D;

SELECT sum(CAST(f AS DOUBLE)) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc) UNION ALL SELECT 0D;

-- ===== more shapes =====
WITH c AS (SELECT CAST(i AS FLOAT) AS f FROM scc) SELECT CAST(f AS DOUBLE) FROM c UNION ALL SELECT f FROM c;

SELECT try_cast(f AS DOUBLE) FROM (SELECT try_cast(bi AS FLOAT) AS f FROM scc);

SELECT CAST(f AS DOUBLE), i FROM (SELECT CAST(i AS FLOAT) AS f, i FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc WHERE k > 0);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(2147483647 AS FLOAT) AS f FROM scc);

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(CAST(i AS SMALLINT) AS FLOAT) AS f FROM scc WHERE abs(i) < 30000);

-- ===== over VALUES (ConvertToLocalRelation first): the rounding is kept =====
SELECT CAST(i AS FLOAT) FROM VALUES (2147483647) AS v(i) EXCEPT SELECT 0D;

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM VALUES (2147483647) AS v(i));

SELECT CAST(~k + i AS FLOAT) FROM VALUES (2147483647, -1) AS v(i, k) EXCEPT SELECT 0D;

WITH c AS (SELECT CAST(i AS FLOAT) AS f, i FROM scc) SELECT CAST(a.f AS DOUBLE), CAST(b.f AS DOUBLE) + 0D FROM c a JOIN c b USING (i);

WITH c AS (SELECT CAST(bi AS FLOAT) AS f FROM scc) SELECT CAST(f AS DOUBLE) FROM c UNION ALL SELECT CAST(f AS DOUBLE) + f FROM c;

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc) WHERE rand() >= 0;

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f, k FROM scc) WHERE k > 0 AND f > 0;

SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(i AS FLOAT) AS f FROM scc LIMIT 5) WHERE f > 0;

SELECT CAST(f AS DOUBLE) FROM (SELECT * FROM (SELECT CAST(i AS FLOAT) AS f FROM scc) WHERE f > 0 LIMIT 5);
