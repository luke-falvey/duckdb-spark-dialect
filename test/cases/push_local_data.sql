-- PushFoldableIntoBranches runs after ConstantFolding, so a whole foldable expression is evaluated first (and fails),
-- and after ConvertToLocalRelation, so a Project / Filter / Limit over VALUES (and grouping keys over VALUES) is
-- evaluated as written: the condition raises in Spark there (engine review of round 29, live 3.5.10).

-- @setup
CREATE TABLE pld_t (x INT, s STRING) USING parquet;

-- @setup
INSERT INTO pld_t VALUES (1, 'a');

-- @setup
CREATE TABLE pld_i (v BIGINT) USING parquet;

SELECT if(1/0 > 0, 1, 2) * 0 FROM pld_t;

SELECT if(regexp_extract('a', '(a)', 5) = '', 1, 2) div 1 * 0 FROM pld_t;

SELECT x, if(regexp_extract('a', '(a)', 5) = '', 4, 6) % 2 FROM pld_t;

SELECT if(regexp_extract('a', '(a)', 5) = '', 1, 2) div 1 * 0;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM VALUES ('a') t(s);

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM VALUES ('a') t(s) WHERE (if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0) = 0;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM VALUES ('a') t(s) LIMIT 1;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM VALUES ('a') t(s) GROUP BY 1;

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM (SELECT * FROM VALUES ('a') t(s));

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM (SELECT 'a' AS s);

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM pld_t;

INSERT INTO pld_i SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 FROM VALUES ('a') t(s);

SELECT count(*) FROM pld_i;

-- A CTE referenced once over VALUES is inlined (a Project over VALUES); a Window's keys and arguments over VALUES are
-- a Project there too; an Aggregate over VALUES has only its grouping keys projected there, its aggregates and what is
-- above it are pushed (review, live 3.5.10).

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM (WITH c AS (SELECT * FROM VALUES ('a') t(s)) SELECT * FROM c);

WITH c AS (SELECT * FROM VALUES ('a') t(s)) SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM c;

SELECT sum(x) OVER (PARTITION BY if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0) AS v FROM VALUES ('a', 1) t(s, x);

SELECT sum(if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0) AS v FROM VALUES ('a') t(s);

SELECT if(regexp_extract(max(s), '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM VALUES ('a') t(s);

SELECT max(s) AS m FROM VALUES ('a') t(s) HAVING if(regexp_extract(max(s), '(a)', 5) = '', 1, 2) div 1 * 0 = 0;

SELECT if(regexp_extract(m, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM (SELECT max(s) AS m FROM VALUES ('a') t(s));

SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM VALUES ('a') t(s) GROUP BY if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0;

WITH c AS (SELECT * FROM VALUES ('a') t(s)) SELECT if(a.s IS NULL, 1, 2) * 0 + if(regexp_extract(b.s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM c a, c b;

WITH c AS (SELECT * FROM VALUES ('a') t(s)) SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM c UNION ALL SELECT if(regexp_extract(s, '(a)', 5) = '', 1, 2) div 1 * 0 AS v FROM c;
