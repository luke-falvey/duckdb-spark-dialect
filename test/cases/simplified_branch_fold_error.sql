-- A conditional that is not foldable has its children folded as conditional branches (ConstantFolding: a failing
-- one is kept and tagged, never folded again) before SimplifyConditionals replaces it by a branch: that branch's
-- failing part raises for a row only, so over no rows the query is empty (CI seed 9173: CASE WHEN equal_null(0, NULL)
-- THEN tn ELSE '' END ... WHERE CAST(NULL AS BOOLEAN)). A foldable conditional, or the failing expression alone,
-- still raises while optimizing. Live 3.5.10 goldens, over a table.
-- @matrix spark.sql.ansi.enabled=false,true

-- @setup
CREATE TABLE sbf_t (id INT, i INT, tn TIMESTAMP_NTZ) USING parquet;

-- @setup
INSERT INTO sbf_t VALUES (1, 1, TIMESTAMP_NTZ '2020-01-01 10:20:30'), (2, NULL, NULL);

SELECT CASE WHEN equal_null(0, NULL) THEN tn ELSE '' END FROM sbf_t WHERE CAST(NULL AS BOOLEAN);

SELECT count(CASE WHEN equal_null(0, array_position(CAST(NULL AS ARRAY<INT>), i)) THEN date_trunc('HOUR', tn) ELSE to_timestamp('') END) FROM sbf_t WHERE CAST(NULL AS BOOLEAN);

SELECT CASE WHEN false THEN tn ELSE '' END FROM sbf_t WHERE false;

SELECT CASE WHEN equal_null(0, NULL) THEN tn ELSE '' END FROM sbf_t WHERE id > 100;

SELECT CASE WHEN equal_null(0, NULL) THEN tn ELSE '' END FROM sbf_t;

SELECT if(equal_null(0, NULL), tn, CAST('' AS TIMESTAMP)) FROM sbf_t WHERE false;

SELECT CASE WHEN true THEN CAST('' AS INT) ELSE id END FROM sbf_t WHERE false;

SELECT CASE WHEN id > 0 THEN 1 div 0 ELSE 1 div 0 END FROM sbf_t WHERE false;

SELECT CASE WHEN false THEN tn ELSE CAST('' AS TIMESTAMP) + INTERVAL 1 DAY END FROM sbf_t WHERE false;

SELECT CASE WHEN true THEN CAST('' AS INT) ELSE 1 END FROM sbf_t WHERE false;

SELECT CAST('' AS TIMESTAMP) FROM sbf_t WHERE false;

SELECT 1 div 0 FROM sbf_t WHERE CAST(NULL AS BOOLEAN);
