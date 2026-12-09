-- Argument rules of the args sweep's area G (strict_lenient findings on seed 187007404: spark_strict accepted what
-- Spark rejects). Rulings: Spark expert, checked against live pyspark 3.5.10. Strict only (not on the owner's D11
-- list). map_from_entries is Phase 7's (test/cases/fuzz_sweep_findings.sql).

-- @setup
CREATE OR REPLACE TEMPORARY VIEW asg_tab AS SELECT * FROM VALUES (10), (5), (NULL) AS tab(col);

-- ===== ceil / ceiling / floor(x, scale): the scale is an INT as written, foldable and not NULL
-- (CeilFloorExpressionBuilderBase, before RoundCeil's implicit cast; _LEGACY_ERROR_TEMP_1100) =====

SELECT ceil(0.0, -128Y);

SELECT ceiling(3.1411, 127Y);

SELECT ceiling(3.1411, -9223372036854775808L);

SELECT floor(3.1411, 9223372036854775807L);

SELECT floor(3.1411, 3S);

SELECT ceil(3.1411, '2');

SELECT ceil(3.1411, NULL);

SELECT ceil(3.1411, 1 + 1);

SELECT floor(3.1411, CAST(2 AS INT));

SELECT ceil(3.1411, -1);

-- ===== first / last / any_value(col, ignoreNulls): the literal TRUE or FALSE (FirstLast.validateIgnoreNullExpr;
-- _LEGACY_ERROR_TEMP_1210, the message names the class) =====

SELECT last(col, NULL) FROM asg_tab;

SELECT last_value(col, NULL) FROM asg_tab;

SELECT first(col, 1) FROM asg_tab;

SELECT first_value(col, 1 = 1) FROM asg_tab;

SELECT any_value(col, NULL) FROM asg_tab;

SELECT first(col, true), last(col, false), any_value(col, true) FROM asg_tab;

-- ===== flatten: no ARRAY<VOID> (Flatten does not cast its input) =====

SELECT flatten(array());

SELECT flatten(array(NULL));

SELECT flatten(array(array()));

SELECT flatten(array(array(1, 2), array(3)));

-- ===== from_csv / from_json with a schema that is empty after trim =====

SELECT from_csv('1, 0.8', '');

SELECT from_csv('  a  ', '\t\n');

SELECT from_json('{}', ' ');

SELECT from_csv('1', 'a INT');

-- ===== x IS [NOT] UNKNOWN: IsUnknown's BOOLEAN input check holds for an operand the parser resolves (a literal or an
-- operator tree of literals); a column, call, CAST or NULL is IS [NOT] NULL of any type (differential fuzz, Spark
-- expert) =====

SELECT 5S IS UNKNOWN;

SELECT 'abc' IS NOT UNKNOWN;

SELECT (5S + 1S) IS UNKNOWN;

SELECT DATE '2020-01-01' IS UNKNOWN;

SELECT true IS UNKNOWN, NULL IS UNKNOWN, (1 = 1) IS NOT UNKNOWN;

SELECT CAST(5 AS SMALLINT) IS UNKNOWN, abs(5S) IS NOT UNKNOWN;

SELECT c IS UNKNOWN, c IS NOT UNKNOWN FROM VALUES (5S), (NULL) AS t(c);

-- the check holds while no operator of the tree is coerced (+ - * % of one type, & | ^ of one integral type, / of
-- doubles or decimals, div of bigints or decimals, || of strings or binaries, unary - + ~); an implicit cast or a
-- rewrite under the operand loses it (differential seed 9026, Spark expert, live 3.5.10)

SELECT ~0 IS UNKNOWN;

SELECT +1 IS UNKNOWN;

SELECT -(-(1)) IS UNKNOWN;

SELECT 5 % 2 IS UNKNOWN;

SELECT 5 & 3 IS UNKNOWN;

SELECT 5 | 3 IS UNKNOWN;

SELECT 5 ^ 3 IS UNKNOWN;

SELECT ~0 + 1 IS UNKNOWN;

SELECT 1L + 1L IS UNKNOWN;

SELECT 1D / 2D IS UNKNOWN;

SELECT 5L div 2L IS UNKNOWN;

SELECT 5.0 div 2.0 IS UNKNOWN;

SELECT 1.5 % 1.25 IS UNKNOWN;

SELECT 'a' || 'b' || 'c' IS UNKNOWN;

SELECT X'01' || X'02' IS UNKNOWN;

SELECT -INTERVAL 1 DAY IS UNKNOWN;

SELECT INTERVAL 1 DAY + INTERVAL 2 DAY IS UNKNOWN;

SELECT ((1 + 1) + (2 * 3)) - ~4 IS UNKNOWN;

SELECT 1 + 1L IS UNKNOWN, 1S + 1 IS NOT UNKNOWN, 1 / 2 IS UNKNOWN, 1F / 2F IS UNKNOWN, 5 div 2 IS UNKNOWN;

SELECT 1 || 2 IS UNKNOWN, 'a' || 1 IS UNKNOWN, 1 & 1L IS UNKNOWN, 5 % 2.0 IS UNKNOWN, (1 + 1L) + 1 IS UNKNOWN;

SELECT DATE '2024-01-01' + 1 IS UNKNOWN, INTERVAL 1 DAY + INTERVAL 1 HOUR IS UNKNOWN, '1' + 1 IS UNKNOWN;

-- ===== LIKE / ILIKE with an escape character of more than one byte (both dialects: Spark takes one character, DuckDB's
-- like_escape one byte) =====

SELECT '%SystemDrive%/Users/John' like '/%SystemDrive/%//Users%' ESCAPE 'é';

SELECT 'a_b' LIKE 'aé_b' ESCAPE 'é', 'axb' LIKE 'aé_b' ESCAPE 'é', 'a%b' ILIKE 'Aé%B' ESCAPE 'é', 'aéb' LIKE 'aééb' ESCAPE 'é';

SELECT 'ab' LIKE 'aéx' ESCAPE 'é';

-- ===== window(ts, duration): a string, INT or LONG literal (TimeWindow.parseExpression; _LEGACY_ERROR_TEMP_1207) =====

-- @setup
CREATE OR REPLACE TEMPORARY VIEW asg_w AS SELECT * FROM VALUES ('A1', TIMESTAMP '2021-01-01 00:00:00'), ('A1', TIMESTAMP '2021-01-01 00:06:00') AS tab(a, b);

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, NULL);

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, '5 minutes', NULL);

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, INTERVAL '5' MINUTE);

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, CAST('5 minutes' AS STRING));

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, '5 minutes') ORDER BY 2;

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, 300000000S);

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, 1.5D);

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, '10 minutes', '5 minutes') ORDER BY 2;

SELECT '%SystemDrive%/Users/John' ilike '/%SYSTEMDrive/%//Users%' ESCAPE '😀';

-- ===== residuals: an INT / LONG window duration is microseconds; ESCAPE '' is INVALID_ESC (both dialects:
-- coordinator ruling, as Spark) =====

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, 300000000) ORDER BY 2;

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, 300000000L) ORDER BY 2;

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, 600000000, 300000000) ORDER BY 2, 3;

SELECT 'a' LIKE 'a' ESCAPE '';

SELECT 'a%' ILIKE 'A%' ESCAPE '';

-- ===== sweep seeds 1123 / 58008 (phase and class): a window duration string Spark cannot parse is CANNOT_PARSE_INTERVAL
-- when the query is analyzed; ESCAPE takes only a string literal (PARSE_SYNTAX_ERROR otherwise) =====

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, 'abc');

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, '1e3');

SELECT a, window.start, count(*) AS cnt FROM asg_w GROUP BY a, window(b, '1 hour 30 minutes') ORDER BY 2;

SELECT 'a' LIKE 'a' ESCAPE x FROM VALUES ('/') AS t(x);

SELECT 'a' ILIKE 'a' ESCAPE repeat('ab', 2);
