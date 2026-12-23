-- size(map(...)) after SimplifyConditionals: a CASE / If whose conditions fold, one whose branches all equal its ELSE,
-- and a Coalesce from a leading literal (NULL literals dropped) are their branch when ConstantFolding sees
-- Size(CreateMap), as the size's argument and as the map's operands; a NULL key type's map (map(NULL, i)) counts too,
-- and try_cast's nullability marker is no expression of its own. Live 3.5.10, parquet tables; tables seeds 9176,
-- 9177, 9178, 9179.

-- @setup
CREATE TABLE smc_t (id INT, k INT, ti TINYINT, i INT, g STRING, s STRING, ch CHAR(5), vc VARCHAR(5), m MAP<STRING, INT>, ai ARRAY<INT>, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO smc_t VALUES (1, 1, 1, 1, 'x', 'p', 'c1', 'v1', map('a', 1), array(1, 2), named_struct('a', 1, 'b', 'p')), (2, NULL, 2, NULL, NULL, NULL, NULL, NULL, NULL, array(3), named_struct('a', NULL, 'b', NULL)), (3, 3, NULL, 3, 'y', 'q', 'c3', '7', map('b', 2), NULL, NULL);

-- @setup
CREATE TABLE smc_u (ti TINYINT, st STRUCT<a: INT, b: STRING>) USING parquet;

-- @setup
INSERT INTO smc_u VALUES (1, named_struct('a', 1, 'b', 'p')), (NULL, NULL), (2, named_struct('a', NULL, 'b', 'q'));

SELECT size(CASE 0 WHEN 1 THEN NULL ELSE map(NULL, a.i) END) FROM smc_t a ORDER BY 1;

SELECT size(if(true, map(NULL, i), NULL)) FROM smc_t ORDER BY 1;

SELECT size(coalesce(map(NULL, i), m)) FROM smc_t ORDER BY 1;

SELECT size(nvl(map(NULL, i), m)) FROM smc_t ORDER BY 1;

SELECT id, size(map(g, if(false, k, i))) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, CASE WHEN false THEN k ELSE i END)) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, coalesce(1, k))) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, coalesce(k, 1))) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, CASE WHEN true THEN i ELSE k END)) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, if(CAST(NULL AS BOOLEAN), k, i))) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, CASE WHEN id > 0 THEN i ELSE i END)) FROM smc_t ORDER BY 1, 2;

SELECT avg(size(map(ch, try_cast(CASE vc WHEN ch THEN vc ELSE vc END AS BIGINT)))) FROM smc_t;

SELECT ti FROM smc_u GROUP BY ti HAVING bit_xor(size(map(try_element_at(array(), 2), st.a))) IS NULL ORDER BY 1;

SELECT id, size(map(NULL, a.st.a)), x FROM smc_t a LATERAL VIEW explode(ai) e AS x ORDER BY 1, 3;

SELECT g, sum(size(map(NULL, st.a))) FROM smc_t GROUP BY g ORDER BY 1;

SELECT size(map(NULL, i)) FROM smc_t ORDER BY 1;

SELECT size(CASE WHEN id > 0 THEN map(NULL, i) ELSE NULL END) FROM smc_t ORDER BY 1;

SELECT id, size(map(g, CASE WHEN id > 0 THEN i ELSE k END)) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, coalesce(CAST(NULL AS INT), k))) FROM smc_t ORDER BY 1, 2;

SELECT id, size(map(g, if(false, s, upper(s)))) FROM smc_t ORDER BY 1, 2;

SELECT size(if(false, NULL, map(NULL, i))) FROM VALUES (1) AS v(i);

SELECT sum(size(map(ch, try_cast(vc AS BIGINT)))) FROM smc_t;

SELECT sum(size(map(ch, CASE vc WHEN ch THEN vc ELSE vc END))) FROM smc_t;

SELECT sum(size(map(s, CASE vc WHEN s THEN vc ELSE vc END))) FROM smc_t;
