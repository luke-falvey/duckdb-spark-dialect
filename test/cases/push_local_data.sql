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
