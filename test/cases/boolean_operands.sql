-- @matrix spark.sql.ansi.enabled=false,true
-- AND / OR / NOT of an operand that is no boolean: the operator's own type check (BINARY_OP_DIFF_TYPES /
-- UNEXPECTED_INPUT_TYPE) comes before the checks of the condition it is in (WHERE, HAVING, an aggregate's FILTER).
-- DuckDB's filter holds a top-level AND's operands apart. Spark results recorded with pyspark 3.5.10.

-- @setup
CREATE OR REPLACE TEMPORARY VIEW bo_t AS SELECT * FROM VALUES (1, 2, true, 'true'), (3, 4, false, 'x') AS t(a, b, f, s);

SELECT count(*) FROM bo_t WHERE rand() > 0.5 AND 1;

SELECT count(*) FROM bo_t WHERE a > 0 AND b;

SELECT count(*) FROM bo_t WHERE a AND b;

SELECT count(*) FROM bo_t WHERE f AND a > 0 AND 2;

SELECT count(*) FROM bo_t WHERE 1;

SELECT count(*) FROM bo_t WHERE f OR a;

SELECT count(*) FROM bo_t WHERE NOT a;

SELECT count(*) FROM bo_t WHERE f AND s;

SELECT a FROM bo_t GROUP BY a HAVING a > 0 AND 1;

SELECT a FROM bo_t GROUP BY a HAVING a;

SELECT count(*) FILTER (WHERE rand() > 0.5 AND 1) FROM bo_t;

SELECT count(*) FILTER (WHERE a > 0 AND b) FROM bo_t;

SELECT count(*) FILTER (WHERE f AND a > 0) FROM bo_t;

SELECT a, b FROM bo_t WHERE f AND a > 0 ORDER BY a;

-- @setup
CREATE OR REPLACE TEMPORARY VIEW bo_u AS SELECT * FROM VALUES (1, 'x'), (3, 'y') AS u(a, v);

SELECT count(*) FROM bo_t JOIN bo_u ON bo_t.s AND bo_t.a = bo_u.a;

SELECT count(*) FROM bo_t JOIN bo_u ON bo_t.s AND bo_t.b AND bo_t.a = bo_u.a;

SELECT count(*) FROM bo_t LEFT JOIN bo_u ON bo_t.s AND bo_t.a = bo_u.a;

SELECT count(*) FROM bo_t JOIN bo_u ON bo_t.a = bo_u.a AND bo_t.b;
