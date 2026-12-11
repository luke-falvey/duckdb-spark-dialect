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

-- ===== a conditional that SimplifyConditionals / NullPropagation reduces to its BIGINT / INT -> FLOAT branch, under a
-- cast to DOUBLE: SimplifyCasts runs in the same fixed-point batch, so it collapses too (local tables fuzz seed 9171) =====
-- @setup
CREATE TABLE scf (bi BIGINT, i INT, f FLOAT, b BOOLEAN) USING parquet;

-- @setup
INSERT INTO scf VALUES (123456789012, 2147483583, 1.5, true), (-123456789012, -2147483583, 2.5, false);

SELECT sqrt(abs(if(false, f, bi))) AS a, sqrt(abs(if(CAST(NULL AS BOOLEAN), f, bi))) AS b, sqrt(abs(nvl(NULL, CAST(bi AS FLOAT)))) AS c FROM scf ORDER BY bi;

SELECT if(CAST(NULL AS BOOLEAN), f, bi) + 0D AS a, if(false, f, bi) + 0D AS b, nvl(NULL, CAST(bi AS FLOAT)) + 0D AS c, CAST(if(false, f, bi) AS DOUBLE) AS d FROM scf ORDER BY bi;

SELECT CASE WHEN true THEN CAST(i AS FLOAT) ELSE f END + 0D AS a, coalesce(CAST(i AS FLOAT), f) + 0D AS b, if(true, i, f) + 0D AS c FROM scf ORDER BY i;

SELECT if(b, f, bi) + 0D AS kept, CASE WHEN b THEN CAST(bi AS FLOAT) END + 0D AS kept_too FROM scf ORDER BY bi;

SELECT if(false, f, bi) + 0D AS v FROM VALUES (123456789012L, 1.5F) AS t(bi, f);

-- PushFoldableIntoBranches pushes the Cast into an If / CaseWhen with at most one unfoldable value, then SimplifyCasts
-- collapses that branch; two unfoldable values (or a coalesce) keep the FLOAT rounding
SELECT bi, CASE WHEN b THEN CAST(bi AS FLOAT) END + 0D AS a, if(b, CAST(bi AS FLOAT), NULL) + 0D AS b2, CASE WHEN b THEN CAST(bi AS FLOAT) ELSE 2.5F END + 0D AS c, CASE WHEN b THEN CAST(bi AS FLOAT) ELSE CAST(bi AS FLOAT) END + 0D AS d FROM scf ORDER BY bi;

SELECT bi, CASE WHEN b THEN CAST(bi AS FLOAT) ELSE f END + 0D AS a, coalesce(CAST(bi AS FLOAT), f) + 0D AS b2, CASE WHEN b THEN CAST(bi AS FLOAT) WHEN NOT b THEN CAST(bi AS FLOAT) END + 0D AS c FROM scf ORDER BY bi;

-- ... also once CollapseProject has merged the conditional's projection into the cast's (a subquery, a CTE); not where
-- the conditional is read twice (CollapseProject keeps a non-cheap expression apart)
SELECT x + 0D AS v FROM (SELECT bi, if(b, CAST(bi AS FLOAT), NULL) AS x FROM scf) ORDER BY bi;

WITH c AS (SELECT bi, CASE WHEN b THEN CAST(bi AS FLOAT) END AS x FROM scf) SELECT x + 0D AS v FROM c ORDER BY bi;

SELECT x + 0D AS v, x FROM (SELECT bi, if(b, CAST(bi AS FLOAT), NULL) AS x FROM scf) ORDER BY bi;

SELECT x + 0D AS v FROM (SELECT bi, if(b, f, bi) AS x FROM scf) ORDER BY bi;
