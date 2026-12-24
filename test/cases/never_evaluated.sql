-- Erroring sub-expressions Spark 3.5 never evaluates (differential fuzzer, seeds 9001-9004): NullPropagation, higher-order
-- functions that ConstantFolding does not fold, fold errors deferred inside conditionals, SimplifyConditionals' equal
-- branches. A parquet table, not a VALUES list: Spark evaluates a plan over a LocalRelation early (ConvertToLocalRelation).

-- @setup
CREATE TABLE ne_t (id INT, k INT, g STRING, vc STRING, ai ARRAY<INT>, bin BINARY) USING parquet;

-- @setup
INSERT INTO ne_t VALUES (1, 1, 'x', '12', array(1, 2), X'FF'), (2, NULL, 'y', NULL, array(3), NULL),
  (3, 3, NULL, 'a,b', NULL, X'61');

-- ===== NullPropagation: a NullIntolerant expression with a NULL literal child is NULL, whatever the child's position =====
SELECT id, element_at(ai, 0) + NULL, NULL + element_at(ai, 0), element_at(ai, 0) = NULL, NOT (element_at(ai, 0) = NULL),
  element_at(ai, 0) * CAST(NULL AS INT) FROM ne_t ORDER BY id;

SELECT var_samp(unix_seconds(NULL) % split_part(vc, 0, 0)) FROM ne_t;

SELECT k, var_samp(unix_seconds(timestamp_seconds(NULL + k)) % ascii(nvl(g, split_part(vc, ', ', 0)))) FROM ne_t GROUP BY k ORDER BY k;

-- a NULL that is not a literal is evaluated: % evaluates its right side first
SELECT k % element_at(ai, 0) FROM ne_t WHERE id = 2;

-- ===== a higher-order function is never folded =====
SELECT element_at(transform(array(NULL, 1), x -> x * 2), 0) FROM ne_t WHERE false;

SELECT element_at(transform(array(NULL, 1), x -> x * 2), 0) FROM ne_t a JOIN ne_t b ON a.k = b.k AND NULL;

SELECT element_at(array(1), 0) FROM ne_t WHERE false;

-- ===== a conditional's children are folded without raising; a row that reaches the failing one raises =====
SELECT CASE WHEN regexp_extract('a', '([a-z]+)', -1) = g THEN 1 END FROM ne_t WHERE false;

SELECT CASE WHEN regexp_extract('a', '([a-z]+)', -1) = g THEN 1 END FROM ne_t;

SELECT coalesce(g, element_at(array(1), 0)), if(id > 5, element_at(array(1), 0), id) FROM ne_t WHERE false;

-- ===== SimplifyConditionals: every branch value equal to the ELSE value =====
SELECT id, CASE k WHEN element_at(ai, 0) THEN g ELSE g END, if(element_at(ai, 0) > 0, vc, vc) FROM ne_t ORDER BY id;

SELECT a.id, string(CASE regexp_extract('a', '([a-z]+)', -1) WHEN (a.g || ' x ') THEN a.k + 1 ELSE a.k + 1 END)
FROM ne_t a WHERE a.k IN (SELECT k FROM ne_t) ORDER BY a.id;

SELECT id, CASE WHEN id > 0 THEN rand(7) ELSE rand(7) END < 2 FROM ne_t ORDER BY id;

SELECT id, CASE k WHEN element_at(ai, 0) THEN g END FROM ne_t ORDER BY id;

-- ===== per row, as Spark's generated code: a later child only where the earlier ones allow it =====
-- a comparison's right side where its left side is not NULL (nullif is If(EqualTo(l, r), NULL, l))
SELECT id, k = element_at(ai, 0), nullif(k, element_at(ai, 0)) FROM ne_t WHERE k IS NULL ORDER BY id;

-- concatenation: an argument where every argument before it is not NULL
SELECT id, k || regexp_extract(g, '', 2), concat(vc, k, element_at(ai, 0)) FROM ne_t WHERE k IS NULL ORDER BY id;

SELECT id FROM ne_t WHERE CAST(vc || regexp_extract(g, '', 2) AS BOOLEAN) OR id > 1 ORDER BY id;

-- IN: the list where the value is not NULL, an item until one equals the value
SELECT id, g IN (g, split_part(vc, ',', 0)), k IN (k, element_at(ai, 0)) FROM ne_t ORDER BY id;

SELECT id, k IN (element_at(ai, 0), k) FROM ne_t WHERE id = 1;

SELECT id, k || element_at(ai, 0) FROM ne_t WHERE id = 1;

-- any call that is NULL for a NULL argument: its children left to right up to the first NULL
WITH c AS (SELECT id, k, g FROM ne_t) SELECT id FROM c WHERE contains(g, CAST(map(g, 2) AS STRING) || id) OR id > 2 ORDER BY id;

-- a CASE key's WHEN value where the key is not NULL, also over a LATERAL VIEW (two relations in one projection)
SELECT id, x, CASE g WHEN regexp_extract(vc, '', 2) THEN 1 ELSE 0 END FROM ne_t LATERAL VIEW OUTER explode(ai) e AS x
WHERE g IS NULL ORDER BY id;

-- long concatenations and IN lists
SELECT id, concat(g, element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1),
  element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1),
  element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1), element_at(ai, 1),
  element_at(ai, 1), element_at(ai, 1), element_at(ai, 1)) FROM ne_t WHERE ai IS NOT NULL ORDER BY id;

SELECT id, k IN (element_at(ai, 1), element_at(ai, 1) + 1, element_at(ai, 1) + 2, element_at(ai, 1) + 3,
  element_at(ai, 1) + 4, element_at(ai, 1) + 5, element_at(ai, 1) + 6, element_at(ai, 1) + 7, element_at(ai, 1) + 8,
  element_at(ai, 1) + 9, element_at(ai, 1) + 10, element_at(ai, 1) + 11, element_at(ai, 1) + 12, element_at(ai, 1) + 13,
  element_at(ai, 1) + 14, element_at(ai, 1) + 15, element_at(ai, 1) + 16, element_at(ai, 1) + 17,
  element_at(ai, 1) + 18, element_at(ai, 0)) FROM ne_t WHERE id = 1;

-- a comparison of two relations' group keys in HAVING
SELECT a.id, b.id FROM ne_t a, ne_t b GROUP BY a.id, b.id HAVING a.id = b.id + 1 ORDER BY a.id;

-- ===== children in Spark's own order =====
-- locate / position evaluate the substring before the string
SELECT id, locate(vc, regexp_extract(g, '', 5)), position(vc, regexp_extract(g, '', 5)) FROM ne_t WHERE vc IS NULL;

-- trim(trimStr, str) evaluates the string first (distinct subexpressions: Spark's subexpression elimination evaluates
-- a repeated one eagerly, on every row)
SELECT id, trim(regexp_extract(g, '', 5), vc), ltrim(regexp_extract(g, '', 6), vc), rtrim(regexp_extract(g, '', 7), vc),
  trim(BOTH regexp_extract(g, '', 8) FROM vc) FROM ne_t WHERE vc IS NULL;

-- ===== SimplifyConditionals drops the branches whose condition folds to false, then the equal branches =====
SELECT id, CASE WHEN contains(regexp_extract('a', '([a-z]+)', -1), g) THEN X'00' WHEN isnan(1e10D) THEN bin
  WHEN false THEN bin ELSE X'00' END FROM ne_t ORDER BY id;

SELECT id, CASE WHEN true THEN 1 WHEN element_at(ai, 0) > 0 THEN 2 END, CASE WHEN 1 = 2 THEN element_at(ai, 0) ELSE id END
FROM ne_t ORDER BY id;

-- ===== Spark's subexpression elimination: a repeated sub-expression is evaluated for every row of a projection =====
SELECT id, concat(vc, regexp_extract(g, '', 5), regexp_extract(g, '', 5)) FROM ne_t WHERE vc IS NULL;

SELECT id, vc || regexp_extract(g, '', 5), vc || upper(regexp_extract(g, '', 5)) FROM ne_t WHERE vc IS NULL;

SELECT id, concat(vc, regexp_extract(g, '', 5)), coalesce(upper(regexp_extract(g, '', 5)), g) FROM ne_t WHERE vc IS NULL;

SELECT id, g IN (g, upper(regexp_extract(g, '', 5))), concat(vc, regexp_extract(g, '', 5)) FROM ne_t WHERE vc IS NULL;

-- not repeated where Spark counts: a later branch of a conditional, the second argument of COALESCE
SELECT id, concat(vc, regexp_extract(g, '', 5)), if(id > 5, upper(regexp_extract(g, '', 5)), 'a') FROM ne_t WHERE vc IS NULL;

SELECT id, concat(vc, regexp_extract(g, '', 5)), coalesce(g, upper(regexp_extract(g, '', 5))) FROM ne_t WHERE vc IS NULL;

SELECT id, concat(vc, regexp_extract(g, '', 5)), concat(vc, regexp_extract(g, '', 5)) FROM ne_t WHERE vc IS NULL;

-- ===== SimplifyConditionals: a CASE whose values are all NULL is NULL (seed 9018) =====
SELECT percentile(array_min(CASE WHEN element_at(array(NULL, 1), 0) = k THEN CAST(NULL AS ARRAY<INT>)
  WHEN CAST(NULL AS BOOLEAN) THEN array(NULL, 1) END), 0.5) FROM ne_t;

SELECT id, CASE WHEN element_at(ai, 0) > 0 THEN CAST(NULL AS STRING) END FROM ne_t ORDER BY id;

-- ===== ReplaceNullWithFalseInPredicate / BooleanSimplification in a CASE condition (seed 9021) =====
SELECT id, CASE WHEN element_at(ai, 0) BETWEEN k AND array_position(ai, NULL) THEN 0 WHEN g IS NULL THEN 1 ELSE 2 END
FROM ne_t ORDER BY id;

-- ===== IsNull of a non-nullable expression (hash, xxhash64) is false (seed 9021) =====
SELECT id FROM ne_t WHERE xxhash64(regexp_extract(g, '', 5)) IS NULL OR hash(regexp_extract(g, '', 6)) IS NULL OR id > 0
ORDER BY id;

-- ===== COALESCE truncated after a constant: a CTE column only it read is never computed (seed 9019) =====
WITH c AS (SELECT id, k, split_part(vc, ', ', 0) AS y FROM ne_t) SELECT id FROM c WHERE coalesce('2024-02-29', y) = 'x' OR id > 1
ORDER BY id;

-- ===== AND evaluates its right side where its left side is not false, also when both halves share a subexpression =====
SELECT id, k > 2 AND element_at(ai, 0) > 0, length(g) > 5 AND length(g) < element_at(ai, 0) FROM ne_t WHERE id = 1;

-- ===== SimplifyConditionals: equal branches with a condition that raises (error() in a macro is deterministic) =====
SELECT id FROM ne_t WHERE CASE array_min(array_insert(array(1, 2, 3), 0, k)) WHEN 5S THEN id > 1 ELSE id > 1 END
ORDER BY id;

SELECT id, if(map_contains_key(map(vc, k), g), k, k) FROM ne_t ORDER BY id;

-- ===== a CTE column no reference reads is never computed, nor folded =====
WITH c AS (SELECT id, regexp_extract('abc', 'a(b', 1) AS y FROM ne_t) SELECT id FROM c ORDER BY id;

WITH c AS (SELECT id, regexp_extract('abc', 'a(b', 1) AS y FROM ne_t), d AS (SELECT id, y FROM c) SELECT id FROM d
ORDER BY id;

-- ===== PushPredicateThroughNonJoin: a filter that can raise crosses a deterministic projection (seed 9011) =====
WITH c AS (SELECT id, g, try_cast(map(vc, k) AS STRING) AS y FROM ne_t)
SELECT id, y FROM c WHERE length(g || 'abc') > 20 OR id <> 2 ORDER BY id;

SELECT id, y FROM (SELECT id, g, map(vc, k) AS y FROM ne_t) WHERE length(g) > 20 OR id <> 2 ORDER BY id;

-- the filter reads the fallible column: it raises for the row the filter would drop (size(map(...)) would not: Spark
-- folds it to the number of entries)
SELECT id FROM (SELECT id, g, map(vc, k) AS y FROM ne_t) WHERE length(g) > 20 OR element_at(y, 'a') > 5 ORDER BY id;

-- ===== IsNull / IsNotNull of a non-nullable value: a constructor, a cast of one to STRING (seed 9011) =====
SELECT id, isnull(CAST(map(vc, 2) AS STRING)), isnotnull(CAST(array(element_at(ai, 0)) AS STRING)), isnull(map(vc, k))
FROM ne_t ORDER BY id;

-- a TRY cast of a map to STRING is nullable: the map is built, and raises for the NULL key
SELECT id, isnull(try_cast(map(vc, 2) AS STRING)) FROM ne_t ORDER BY id;

-- ===== IsNull of EqualNullSafe / of format_string with a literal format is false (conf fuzz seed 9123) =====
SELECT id FROM ne_t WHERE isnull(equal_null(CAST(id * 1000000 AS TINYINT), k)) OR id > 2 ORDER BY id;

SELECT id FROM ne_t WHERE format_string('%s', ai[-1], k) IS NULL OR id > 2 ORDER BY id;

-- ===== SimplifyExtractValueOps: array(...)[<INT literal>] out of range is NULL, also under ANSI (conf fuzz seed 9123) =====
SELECT id, array(id, k)[5], array(id, k)[-1], array(id, k)[1], lag(array(0, id)[5]) OVER (ORDER BY id) FROM ne_t ORDER BY id;

-- a constant array is folded first (raises under ANSI), and so is an array column
SELECT array(0, 1)[5] FROM ne_t;

SELECT id, ai[5] FROM ne_t ORDER BY id;

-- under ANSI an out-of-range literal index of the array constructor is declared not nullable (seed 9123 [23])
SELECT id, isnotnull(array(id, k)[3]), isnull(array(id, k)[-1]) FROM ne_t ORDER BY id;

-- ===== Pmod's r + n wraps (Java int / long arithmetic), no ANSI overflow (conf fuzz seed 9129) =====
SELECT id, pmod(-5, -2147483648), pmod(k - 7, -2147483648), pmod(CAST(id AS BIGINT) - 9, -9223372036854775808L), pmod(5, -3)
FROM ne_t ORDER BY id;

-- ===== an out-of-range constant item in a conditional is NULL: ConstantFolding keeps the branch, SimplifyExtractValueOps
-- makes it NULL (conf fuzz seed 9129); outside one it is folded and raises under ANSI =====
SELECT id, nvl(vc, array()[-1]), nvl(vc, array(NULL)[1]), CASE WHEN k > 5 THEN vc NOT IN ('%', array(NULL)[1]) END,
  if(k > 5, upper(array(NULL)[1]), 'x') FROM ne_t ORDER BY id;

SELECT k, count_if(startswith(array(NULL)[1], g)) FROM ne_t GROUP BY k ORDER BY k;


-- ===== IsNull of regexp_extract over non-nullable arguments is false before ConstantFolding would raise (conf fuzz seed
-- 9125, ANSI off; the dialect's macro guards its arguments with a CASE) =====
SELECT k, bool_and(isnull(regexp_extract('a', '([a-z]+)', 5))) FROM ne_t GROUP BY k ORDER BY k;

SELECT id FROM ne_t WHERE regexp_extract('0', '', 5) IS NULL;

-- a bare one is folded and raises
SELECT regexp_extract('a', '([a-z]+)', 5) FROM ne_t;

-- the folded item is a NULL to everything but a user's IS [NOT] NULL: an ANSI cast of it is NULL (conf fuzz seed 9129)
SELECT id FROM ne_t WHERE CAST(array(k, id)[-1] AS BOOLEAN) ORDER BY id;

SELECT id, CAST(array(k, id)[3] AS STRING), CAST(array(k, id)[3] AS DOUBLE), CAST(array(k, id)[3] AS DECIMAL(5, 1)),
  array(k, id)[3] + 1, isnotnull(array(k, id)[3]) FROM ne_t ORDER BY id;

-- ===== Elt is not foldable when a choice is not: its ANSI index error is per row (conf fuzz seeds 9125 / 9128) =====
SELECT elt(5, g, '0') FROM ne_t WHERE k IN (SELECT k FROM ne_t WHERE k IS NULL);

SELECT elt(5, g, '0') FROM ne_t WHERE false;

-- ===== a binary arithmetic's right side is not evaluated where its left side is NULL, and an ANSI cast error's input
-- read twice is one subexpression to Spark's CSE (conf fuzz seed 9128) =====
SELECT id, map(g, 1)['zz'] * CAST(g AS INT), map(g, 1)['zz'] * conv(if(k > 1, 'abc', vc), '10', '16') FROM ne_t ORDER BY id;

-- ===== an aggregate's FILTER gates its input: a number cast to BOOLEAN reads it once (seed 9128) =====
SELECT k, min(CASE WHEN CAST(CAST(vc AS INT) AS BOOLEAN) THEN id END) FILTER (WHERE arrays_overlap(ai, CAST(NULL AS ARRAY<INT>)))
FROM ne_t GROUP BY k ORDER BY k;

-- ===== COALESCE (and nanvl) evaluate a later argument only where the earlier ones are NULL (NaN); DuckDB's CSE must not
-- hoist a repeated subexpression out of it (seeds 9128 / 9129) =====
SELECT id, nanvl(CAST(k AS DOUBLE), CAST(vc AS INT)), coalesce(id, CAST(g AS INT) + CAST(g AS INT)),
  coalesce(k, CAST(vc AS INT) || 'x'), coalesce(id, CAST(g AS INT) * 2), coalesce(k, CAST(g AS INT) * 2) FROM ne_t ORDER BY id;

-- ===== ReplaceNullWithFalseInPredicate: NOT IN with a NULL in its list is false in a filter, never evaluated (seed 9129) =====
SELECT id FROM ne_t WHERE CAST(vc AS INT) NOT IN (NULL, 1);

SELECT id FROM ne_t WHERE CAST(g AS INT) NOT IN (NULL, 1) OR id > 2;

SELECT id, 1 NOT IN (NULL, 2) FROM ne_t ORDER BY id;

-- ===== COALESCE's first argument is a conditional branch too: a constant item out of range of a folded CASE is NULL,
-- of the array constructor not (seed 9129) =====
SELECT id, coalesce(CASE WHEN true THEN array('a', 'b') END[2], g) FROM ne_t ORDER BY id;

SELECT id FROM ne_t WHERE endswith(g, coalesce(CASE WHEN true THEN array('a', 'b') WHEN CAST(NULL AS BOOLEAN) THEN array() END[2], vc)) OR id > 2;

SELECT coalesce(array('a', 'b')[2], g) FROM ne_t;

-- only a predicate is rewritten: a NOT IN that is a value (a join comparison's operand) or a CASE the user wrote keeps
-- its NULL (engine review of seed 9129's fix)
SELECT count(*) FROM ne_t a JOIN ne_t b ON (a.id NOT IN (NULL, 1)) <=> (b.k > 1);

SELECT count(*) FROM ne_t WHERE NOT (CASE WHEN id > 2 THEN false ELSE id IN (NULL, 1) END);

SELECT count(*) FROM ne_t WHERE NOT if(id > 2, false, id IN (NULL, 1));

SELECT count(*) FROM ne_t a LEFT ANTI JOIN ne_t b ON a.id = b.id AND NOT if(a.id > 2, false, b.id IN (NULL, 1));

SELECT count(*) FROM ne_t a JOIN ne_t b ON a.id = b.id AND CAST(b.vc AS INT) NOT IN (NULL, 1);

-- ===== UnwrapCastInBinaryComparison: CAST(int AS DECIMAL) = a literal no INT equals is falseIfNotNull, false in a
-- predicate (ReplaceNullWithFalseInPredicate): never evaluated (conf fuzz seed 9132) =====
SELECT id FROM ne_t WHERE -2147483648 - id = 3.14159;

SELECT id FROM ne_t WHERE -2147483648 - k = 3.14159 OR id > 2;

SELECT a.id FROM ne_t a JOIN ne_t b ON a.id = b.id AND -2147483648 - b.k = 2.5;

-- a literal an INT equals, a range comparison, a NOT or a projection evaluates it
SELECT id FROM ne_t WHERE -2147483648 - id = 3;

SELECT id FROM ne_t WHERE -2147483648 - id > 3.5;

SELECT id FROM ne_t WHERE NOT (-2147483648 - id = 3.14159);

SELECT (-2147483648 - id) = 3.14159 FROM ne_t;

-- a decimal literal is compared exactly, not as a double (engine review)
SELECT id FROM ne_t WHERE -2147483648 - id = 1.0000000000000000001;

SELECT id FROM ne_t WHERE id = 1.000 OR id = 3.0000000000000000000;

-- ===== ReplaceNullWithFalseInPredicate rewrites If / CaseWhen conditions in every operator: a NOT IN with a NULL item
-- there is false, its branch dropped (default conf differential seed 9131) =====
SELECT id, if(g NOT IN (regexp_extract('0', '', 3), vc, '0', NULL), 1.5, k) FROM ne_t ORDER BY id;

SELECT id, CASE WHEN g NOT IN (regexp_extract('0', '', 3), NULL) THEN 1 WHEN id > 2 THEN 2 ELSE 3 END FROM ne_t ORDER BY id;

SELECT id, if(-2147483648 - id = 3.14159, 1, 2) FROM ne_t ORDER BY id;

-- a value, no NULL item, or under a NOT: evaluated
SELECT g NOT IN (regexp_extract('0', '', 3), NULL) FROM ne_t;

SELECT if(g NOT IN (regexp_extract('0', '', 3), vc), 1.5, k) FROM ne_t;

SELECT if(NOT (g NOT IN (regexp_extract('0', '', 3), NULL)), 1, 2) FROM ne_t;

-- count_if(p) is Count(NullIf(p, false)) in Spark: its If evaluates p = false, so p is evaluated (engine review)
SELECT count_if(g NOT IN (regexp_extract('0', '', 3), vc, '0', NULL)) FROM ne_t;

SELECT sum(if(g NOT IN (regexp_extract('0', '', 3), vc, '0', NULL), 1, 0)) FROM ne_t;

SELECT k, count_if(id > 1), count_if(NULL) FROM ne_t GROUP BY k ORDER BY k;

-- ===== an item of array() / array(NULL) (ARRAY<VOID>) at a literal index out of range is not nullable under ANSI:
-- IS [NOT] NULL of it folds without evaluating it (conf fuzz seed 9132) =====
SELECT id FROM ne_t WHERE array(NULL)[2] IS NULL;

SELECT id FROM ne_t WHERE array()[2] IS NULL;

SELECT id, isnull(array(NULL)[2]), array(NULL)[2] IS NOT NULL, array(NULL)[0] IS NULL FROM ne_t ORDER BY id;

-- a COALESCE whose first argument is nullable folds all its arguments as conditional branches: the item becomes NULL;
-- one cut after a first argument that is not nullable is folded whole and raises (seed 9132)
SELECT id, coalesce(translate(array(NULL)[5], g, g), g), coalesce(vc, array(NULL)[5]), coalesce(array(1)[5] + k, 0)
FROM ne_t ORDER BY id;

SELECT coalesce(array(1)[5] + 1, 0) FROM ne_t;

-- the IS NOT NULL twin and a negative index (seed 9132)
SELECT count(*) FROM ne_t WHERE array()[-1] IS NOT NULL;

-- coalesce(array(...), x) is the array constructor (not nullable), and its INT literal item out of range is NULL
-- (SimplifyExtractValueOps), whatever ANSI says (seed 9129)
SELECT id, coalesce(array(CAST(k AS BIGINT), id), ai)[5] FROM ne_t ORDER BY id;

-- Greatest / Least are not nullable when an argument is not: isnotnull of it folds (seed 9128)
SELECT id, isnotnull(greatest(element_at(ai, 0), 0)), isnull(least(element_at(ai, 0), 1)) FROM ne_t ORDER BY id;

SELECT greatest(element_at(ai, 0), 0) FROM ne_t;

-- equal CASE branches over a constant operand: the comparison with the item is never evaluated (seed 9132)
SELECT id, CASE date_format(make_date('2024', 2, 5), 'EEE MMM d yyyy') WHEN array(g)[5] THEN bin ELSE bin END
FROM ne_t ORDER BY id;

-- Concat is nullable when a child is, ConcatWs when its separator is, Coalesce not when an argument is not: the
-- COALESCE is cut after such a first argument and its item folded as a conditional branch (engine review, live 3.5.10)
SELECT id, coalesce(concat_ws(',', g, array('a')[5]), g), coalesce(concat(coalesce(g, 'x'), array('a')[5]), g),
  coalesce(nvl(g, 'x') || array('a')[5], g), coalesce(concat(g, array('a')[5]), 'z') FROM ne_t ORDER BY id;

SELECT id FROM ne_t WHERE array(NULL)[2] IS UNKNOWN;

-- an inner COALESCE cut after its not-nullable item leaves no column: the whole first argument is folded and raises
-- (engine review, live 3.5.10)
SELECT coalesce(coalesce(array('a')[5], g), 'z') FROM ne_t;

SELECT nvl(nvl(array('a')[5], g), g) FROM ne_t;

SELECT coalesce(upper(coalesce(array('a')[5], g)), 'z') FROM ne_t;

-- only an item of the literal array() / array(NULL, ...) is not nullable: other VOID arrays are not CreateArray, their
-- out-of-range item is nullable and IsNull of it is evaluated (round 16; live 3.5.10)
SELECT array_repeat(NULL, 3)[5] IS NULL FROM ne_t;

SELECT flatten(array(array(NULL)))[5] IS NULL FROM ne_t;

SELECT (CASE WHEN true THEN array(NULL) END)[5] IS NULL FROM ne_t;

SELECT id, array(NULL, NULL)[5] IS NOT NULL, array(NULL)[0] IS NULL, array(NULL)[0], array()[-1] IS NULL FROM ne_t ORDER BY id;

-- ===== round 17 (default conf differential seeds 9139 / 9140) =====
-- ReplaceNullWithFalseInPredicate + SimplifyConditionals: nullif(false, x) is If(false = x, NULL, false), never true, so
-- false in a predicate (also a CASE / if condition anywhere) and x, deterministic, is never evaluated
SELECT id FROM ne_t WHERE nullif(false, arrays_overlap(slice(ai, 1, -1), ai));

SELECT id FROM ne_t WHERE id > 2 OR nullif(false, arrays_overlap(slice(ai, 1, -1), ai));

SELECT id, if(nullif(false, arrays_overlap(slice(ai, 1, -1), ai)), 'a', 'b') FROM ne_t ORDER BY id;

SELECT id FROM ne_t WHERE CASE WHEN id = 1 THEN nullif(false, arrays_overlap(slice(ai, 1, -1), ai)) ELSE id = 2 END;

-- a value, under NOT, or nullif(true, x): evaluated
SELECT id FROM ne_t WHERE NOT nullif(false, arrays_overlap(slice(ai, 1, -1), ai));

SELECT id FROM ne_t WHERE nullif(true, arrays_overlap(slice(ai, 1, -1), ai));

-- ElementAt over a literal array with a constant index 0 (beyond its ends under ANSI) is not nullable: IS [NOT] NULL of
-- it, through a NullIntolerant shift and a cast of VOID, folds without evaluating it
SELECT id, shiftleft(element_at(array(), 0), 2) IS NOT NULL, element_at(array(NULL), 0) IS NOT NULL,
  element_at(array(k, 2), 0) IS NOT NULL, element_at(array(1, 2), 5) IS NULL, element_at(array(), 1) IS NULL FROM ne_t ORDER BY id;

SELECT element_at(ai, 0) IS NOT NULL FROM ne_t;

-- an Or evaluates its right side only where its left side is not true; a filter's condition that can raise is
-- evaluated whole, so its conjunction is guarded per row (seed 9140)
SELECT id FROM ne_t WHERE vc IS NULL OR map_contains_key(map(vc, 1), 'x');

SELECT id FROM ne_t WHERE map_contains_key(map(vc, 1), 'x') OR vc IS NULL;

-- a projection column NullPropagation folds to NULL is that NULL where it is read (CollapseProject), so the map of a
-- NULL key is never built (seed 9123)
WITH c AS (SELECT id, g, lpad(vc, 5, NULL) AS y FROM ne_t) SELECT id FROM c WHERE map_contains_key(map(g, 1), y) OR id > 2;

-- the array() literal tag (round 16 follow-ups, parser review): parenthesised, quoted and typed-NULL forms; a nested
-- item is not CreateArray's; arrays_zip() is no CreateArray
SELECT (array(NULL))[5] IS NULL, `array`(NULL)[5] IS NULL, array(CAST(NULL AS INT))[5] IS NULL FROM ne_t;

SELECT array(array(NULL))[0][5] IS NULL FROM ne_t;

SELECT arrays_zip()[5] IS NULL FROM ne_t;

SELECT array(NULL)[0], array()[1] FROM ne_t;

-- a CASE / map lookup the dialect builds is not a user's: map_contains_key evaluates its key on an empty map
SELECT id FROM ne_t WHERE map_contains_key(map_filter(map(coalesce(g, 'z'), 1), (k, v) -> false), if(id = 1, CAST(raise_error('boom') AS STRING), 'a'));

-- an equal-branch CASE over the session time zone (date_format) is folded (seed 9132)
SELECT id, CASE date_format(make_date('2024', 2, 5), 'EEE MMM d yyyy') WHEN array(g)[5] THEN bin ELSE bin END FROM ne_t ORDER BY id;

-- an out-of-range INT literal item of the array constructor is NULL without ANSI too (seed 9131)
SELECT id, map_contains_key(map(g, 0), array(vc, g)[2]) FROM ne_t ORDER BY id;

-- a foldable CASE is folded whole: the dialect's ascii (a CASE) of an item raises under ANSI (seed 9131)
SELECT ascii(array('a', 'b')[-1]) FROM ne_t;

-- (a AND b) OR (a AND c) keeps a outside the guarded Or; a nested guarded And is still short-circuited
SELECT count(*) FROM ne_t a JOIN ne_t b ON true WHERE (a.k = b.k AND a.id > 0) OR (a.k = b.k AND 1 / b.k > 0);

SELECT count(*) FROM ne_t WHERE (id < 0 AND element_at(ai, 5) > 0) OR 1 / id > 0;

-- ===== CollapseProject / InlineCTE: a derived table or CTE column Spark inlines into a lazy position of its one use is
-- evaluated only where that position is reached (Spark expert, live 3.5.10): CASE / IF branches, coalesce after its
-- first argument, the right side of AND / OR, concat after a NULL, elt's unselected arguments, the right side of a
-- NULL-intolerant operator after a NULL. x raises NULL_MAP_KEY on the NULL g row; e raises under ANSI only

-- (x read twice in one select list is evaluated for every row)
SELECT id, CASE WHEN id > 5 THEN x END, if(g IS NULL, 'n', x) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, coalesce(CAST(id AS STRING), x) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, if(g IS NULL, 'n', x) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, id > 5 AND x = 'a' FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, id > 0 OR x = 'a' FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, nullif(g, g) || x FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, id > 5 AND x = 'a', id > 0 OR x = 'a' FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, nullif(id, id) + length(x) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, elt(1, g, x) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN e END FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) SELECT id, CASE WHEN id > 5 THEN x END FROM c ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) SELECT id, CASE WHEN id > 5 THEN x END FROM c UNION ALL SELECT id, CASE WHEN id < 0 THEN x END FROM c;

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT id, x FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d0 WHERE id > 0) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d WHERE id > 0 ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT * FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d0 LIMIT 10) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT id, CAST(map(g, 1) AS STRING) AS x FROM ne_t UNION ALL SELECT id, CAST(map(g, 1) AS STRING) FROM ne_t) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END, row_number() OVER (ORDER BY id) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

-- seed 9137: x read only through y || x where y is NULL on every row (default conf; elt(-1, ...) raises under ANSI)

WITH c AS (SELECT id, map_filter(map(g, 3L), (k, v) -> v > 0)['a'] AS x, nullif(g, g) AS y FROM ne_t) SELECT id, try_cast((y || x) AS BOOLEAN) FROM c ORDER BY id;

-- F3: the array constructor is inlined into its constant-index item, declared not nullable under ANSI

SELECT a[5] IS NULL FROM (SELECT array(NULL) AS a FROM ne_t);

SELECT a[5] IS NULL, a[1] IS NULL FROM (SELECT array(id) AS a FROM ne_t);

-- the same fallible node in two columns read through concat: subexpression elimination evaluates it for every row
-- (EquivalentExpressions counts concat's inputs); under CASE branches it does not
SELECT id, y || x, y || x2 FROM (SELECT id, g, nullif(g, g) AS y, CAST(map(g, 1) AS STRING) AS x, CAST(map(g, 1) AS STRING) || 'q' AS x2 FROM ne_t) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END, CASE WHEN id > 5 THEN x2 END FROM (SELECT id, g, nullif(g, g) AS y, CAST(map(g, 1) AS STRING) AS x, CAST(map(g, 1) AS STRING) || 'q' AS x2 FROM ne_t) d ORDER BY id;

-- the item's null test folds where the user wrote it; the null guards of a function written over the item (array_append,
-- array_repeat, array_remove, nvl2) see the NULL it is, as written inline
SELECT id, array_append(b[5], 1), array_repeat('x', a[5]), array_remove(array(1, 2), a[5]), nvl2(a[5], 'y', 'n') FROM (SELECT id, array(array(id), array(2)) AS b, array(id, 2) AS a FROM ne_t) d ORDER BY id;

SELECT count(*) FROM (SELECT id, array(id, 2) AS a FROM ne_t) d WHERE a[5] IS NULL;

-- where Spark evaluates the column for every row that reaches it: a strict use, two uses, an aggregate, DISTINCT,
-- ORDER BY or a generator in between, a nondeterministic CTE read twice

SELECT id, x FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, x, CASE WHEN id > 5 THEN x END FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d ORDER BY id;

SELECT id, nullif(g, g) || x, nullif(g, g) || x FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d ORDER BY id;

SELECT id, length(x) + nullif(id, id) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END, CASE WHEN id > 5 THEN x || 'z' END FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d ORDER BY id;

SELECT max(CASE WHEN id > 5 THEN x END) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d;

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT DISTINCT id, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d ORDER BY id;

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT id, CAST(map(g, 1) AS STRING) AS x FROM ne_t ORDER BY id) d;

SELECT id, CASE WHEN id > 5 THEN x END, c FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x, element_at(ai, 5) AS e FROM ne_t) d LATERAL VIEW explode(array(1)) AS c ORDER BY id;

WITH c AS (SELECT id, CAST(map(g, 1) AS STRING) AS x, rand() AS r FROM ne_t) SELECT a.id, CASE WHEN a.id > 5 THEN a.x END FROM c a JOIN c b ON a.id = b.id ORDER BY a.id;

SELECT id, CASE WHEN id > 5 THEN e END FROM (SELECT id, element_at(ai, 5) AS e FROM ne_t GROUP BY id, ai) d ORDER BY id;

-- every other read of the column is where Spark evaluates it: the result, a positional reader (UNION), ORDER BY,
-- GROUP BY in another reference of the CTE, a correlated subquery over it, DISTINCT / ORDER BY / a join inside the
-- CTE's query, a long chain of CTEs
SELECT id, CASE WHEN id > 5 THEN x END, x FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d;

SELECT CASE WHEN id > 5 THEN x END, x FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d UNION SELECT 'p', 'q';

SELECT id, CASE WHEN id > 5 THEN x END FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d ORDER BY x;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT CASE WHEN id > 5 THEN x END FROM c UNION ALL SELECT x FROM c GROUP BY x;

SELECT id, CASE WHEN id > 5 THEN x END, (SELECT count(*) FROM ne_t t2 WHERE t2.g = d.x) FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d;

SELECT id, CASE WHEN id > 5 THEN x END FROM (WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT DISTINCT id, x FROM c) d;

SELECT id, CASE WHEN id > 5 THEN x END FROM (WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id, x FROM c ORDER BY x LIMIT 10) d;

SELECT id, CASE WHEN id > 5 THEN x END FROM (WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT c.id, c.x FROM c JOIN ne_t t ON c.x = t.g OR c.id = t.id) d;

WITH c0 AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t), c1 AS (SELECT id, x FROM c0), c2 AS (SELECT id, x FROM c1), c3 AS (SELECT id, x FROM c2), c4 AS (SELECT id, x FROM c3), c5 AS (SELECT id, x FROM c4), c6 AS (SELECT id, x FROM c5), c7 AS (SELECT id, x FROM c6), c8 AS (SELECT id, x FROM c7), c9 AS (SELECT id, x FROM c8), c10 AS (SELECT id, x FROM c9), c11 AS (SELECT id, x FROM c10), c12 AS (SELECT id, x FROM c11), c13 AS (SELECT id, x FROM c12), c14 AS (SELECT id, x FROM c13), c15 AS (SELECT id, x FROM c14), c16 AS (SELECT id, x FROM c15), c17 AS (SELECT id, x FROM c16), c18 AS (SELECT id, x FROM c17), c19 AS (SELECT id, x FROM c18), c20 AS (SELECT id, x FROM c19), c21 AS (SELECT id, x FROM c20), c22 AS (SELECT id, x FROM c21), c23 AS (SELECT id, x FROM c22), c24 AS (SELECT id, x FROM c23), c25 AS (SELECT id, x FROM c24), c26 AS (SELECT id, x FROM c25), c27 AS (SELECT id, x FROM c26), c28 AS (SELECT id, x FROM c27), c29 AS (SELECT id, x FROM c28), c30 AS (SELECT id, x FROM c29), c31 AS (SELECT id, x FROM c30), c32 AS (SELECT id, x FROM c31), c33 AS (SELECT id, x FROM c32), c34 AS (SELECT id, x FROM c33), c35 AS (SELECT id, x FROM c34), c36 AS (SELECT id, x FROM c35), c37 AS (SELECT id, x FROM c36), c38 AS (SELECT id, x FROM c37), c39 AS (SELECT id, x FROM c38), c40 AS (SELECT id, x FROM c39), c41 AS (SELECT id, x FROM c40), c42 AS (SELECT id, x FROM c41), c43 AS (SELECT id, x FROM c42), c44 AS (SELECT id, x FROM c43), c45 AS (SELECT id, x FROM c44), c46 AS (SELECT id, x FROM c45), c47 AS (SELECT id, x FROM c46), c48 AS (SELECT id, x FROM c47), c49 AS (SELECT id, x FROM c48), c50 AS (SELECT id, x FROM c49), c51 AS (SELECT id, x FROM c50), c52 AS (SELECT id, x FROM c51), c53 AS (SELECT id, x FROM c52), c54 AS (SELECT id, x FROM c53), c55 AS (SELECT id, x FROM c54), c56 AS (SELECT id, x FROM c55), c57 AS (SELECT id, x FROM c56), c58 AS (SELECT id, x FROM c57), c59 AS (SELECT id, x FROM c58), c60 AS (SELECT id, x FROM c59), c61 AS (SELECT id, x FROM c60), c62 AS (SELECT id, x FROM c61), c63 AS (SELECT id, x FROM c62), c64 AS (SELECT id, x FROM c63), c65 AS (SELECT id, x FROM c64), c66 AS (SELECT id, x FROM c65), c67 AS (SELECT id, x FROM c66), c68 AS (SELECT id, x FROM c67), c69 AS (SELECT id, x FROM c68), c70 AS (SELECT id, x FROM c69) SELECT id, CASE WHEN id > 5 THEN x END FROM c0 UNION ALL SELECT id, x FROM c70 WHERE x <> 'zz';

-- two references of one CTE in a UNION ALL read one column through two branches: Spark inlines the CTE into each, the
-- second evaluates it for every row (the dialect keeps it eager)
WITH p AS (SELECT id, CAST(map(coalesce(g, 'z'), 1) AS STRING) AS x FROM ne_t) SELECT a, CASE WHEN a > 5 THEN b END FROM (SELECT id AS a, x AS b FROM p UNION ALL SELECT 10 AS a, x AS b FROM p) u ORDER BY a, 2;

WITH p AS (SELECT id, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT a, CASE WHEN a > 5 THEN b END FROM (SELECT id AS a, x AS b FROM p UNION ALL SELECT 10 AS a, x AS b FROM p) u ORDER BY a, 2;

-- a join of two references of one CTE in a UNION ALL branch: the column and the condition come from different rows
WITH c AS (SELECT id, CAST(map(coalesce(g, 'z'), 1) AS STRING) AS x FROM ne_t) SELECT j, CASE WHEN j > 5 THEN x END FROM (SELECT r2.id AS j, r1.x AS x FROM c r1 JOIN c r2 ON r1.id + 1 = r2.id UNION ALL SELECT id AS j, 'k' AS x FROM c) u ORDER BY j, 2;

WITH c AS (SELECT id, CAST(map(coalesce(g, 'z'), 1) AS STRING) AS x FROM ne_t) SELECT j, CASE WHEN j > 1 THEN x END FROM (SELECT r2.id AS j, r1.x AS x FROM c r1 LEFT JOIN c r2 ON r1.id + 1 = r2.id UNION ALL SELECT id AS j, 'k' AS x FROM c) u ORDER BY j, 2;

WITH c AS (SELECT id, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT j, CASE WHEN j > 5 THEN x END FROM (SELECT r2.id AS j, r1.x AS x FROM c r1 JOIN c r2 ON r1.id + 1 = r2.id UNION ALL SELECT id AS j, 'k' AS x FROM c WHERE id > 100) u ORDER BY j, 2;

-- the same join forced to a sort-merge join (a MERGE hint on the join's select): no codegen deferral, the column is
-- evaluated for every joined row in Spark too (live 3.5.10)
WITH c AS (SELECT id, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT j, CASE WHEN j > 5 THEN x END FROM (SELECT /*+ MERGE(r1) */ r2.id AS j, r1.x AS x FROM c r1 JOIN c r2 ON r1.id + 1 = r2.id UNION ALL SELECT id AS j, 'k' AS x FROM c WHERE id > 100) u ORDER BY j, 2;

-- INSERT ... PARTITION (static) stores the column it reads by position
-- @setup
CREATE TABLE ne_pt (id INT, x STRING, y STRING, p STRING) USING parquet PARTITIONED BY (p);

-- @setup
INSERT INTO ne_pt PARTITION (p = 'v') SELECT id, x, CASE WHEN id > 5 THEN x END FROM (SELECT id, CAST(map(coalesce(g, 'z'), 1) AS STRING) AS x FROM ne_t) d;

SELECT id, x, y FROM ne_pt ORDER BY id;

-- a projection or filter over VALUES data is evaluated as written (ConvertToLocalRelation, before any folding): its NULL
-- column is not propagated, its Or not factored (engine review, live 3.5.10)
SELECT x.id, map_contains_key(map(x.g, 1), x.y) FROM (SELECT id, g, lpad(vc, 5, NULL) AS y FROM VALUES (1, CAST(NULL AS STRING), 'a') AS v(id, g, vc)) x;

SELECT id FROM VALUES (1, 7, array(1)) AS v(id, k, ai) WHERE (element_at(ai, 5) > 1 AND k = 7) OR (id > 100 AND k = 7);

-- Spark's foldable: a higher-order function is not, the session time zone is
SELECT CASE WHEN size(transform(array(1), x -> x)) = 1 THEN array('a', 'b')[5] ELSE 'a' END FROM ne_t;

SELECT CASE WHEN current_timezone() = 'x' THEN 'a' ELSE array('a', 'b')[5] END FROM ne_t;

-- a cross join with a one-row relation is not VALUES data, nor is a LIMIT with an OFFSET: Spark keeps the Join / Offset,
-- so the NULL column is propagated (and the IN probe folds to NULL); a view of VALUES data is VALUES data (re-review,
-- live 3.5.10)
SELECT x.id, map_contains_key(map(x.g, 1), x.y) FROM (SELECT v.id, v.g, lpad(v.vc, 5, NULL) AS y FROM VALUES (1, CAST(NULL AS STRING), 'a') AS v(id, g, vc), (SELECT 1 AS one) o) x;

SELECT x.id, map_contains_key(map(x.g, 1), x.y) FROM (SELECT id, g, lpad(vc, 5, NULL) AS y FROM (SELECT * FROM VALUES (1, CAST(NULL AS STRING), 'a') AS v(id, g, vc) LIMIT 1 OFFSET 0)) x;

SELECT x.id, map_contains_key(map(x.g, 1), x.y) FROM (SELECT id, g, lpad(vc, 5, NULL) AS y FROM (SELECT * FROM VALUES (1, CAST(NULL AS STRING), 'a') AS v(id, g, vc) LIMIT 1)) x;

CREATE OR REPLACE TEMPORARY VIEW ne_nv AS SELECT * FROM VALUES (1, CAST(NULL AS STRING), 'a') AS v(id, g, vc);

SELECT x.id, map_contains_key(map(x.g, 1), x.y) FROM (SELECT id, g, lpad(vc, 5, NULL) AS y FROM ne_nv) x;

CREATE OR REPLACE TEMPORARY VIEW ne_inn AS SELECT * FROM VALUES (1), (2) AS s(k);

SELECT x IN (SELECT k FROM ne_inn) FROM (SELECT CAST(NULL AS INT) AS x FROM VALUES (1) AS v(a), (SELECT 1 AS one) o);

SELECT x IN (SELECT k FROM ne_inn) FROM (SELECT CAST(NULL AS INT) AS x FROM VALUES (1) AS v(a));

SELECT x.id, map_contains_key(map(x.g, 1), x.y) FROM (SELECT v.id, v.g, lpad(v.vc, 5, NULL) AS y FROM VALUES (1, CAST(NULL AS STRING), 'a') AS v(id, g, vc), (SELECT true AS one) o) x;

SELECT x IN (SELECT k FROM ne_inn) FROM (SELECT CAST(NULL AS INT) AS x FROM VALUES (1) AS v(a), (SELECT true AS one) o);

-- ===== SparkNullable (round 18): one model of Spark's nullability (src/spark_nullability_rows.inc), per rule family; a
-- non-nullable first argument cuts the coalesce (NullPropagation), so the foldable fallback (raising under ANSI) is never evaluated (live 3.5.10) =====

SELECT coalesce(upper(coalesce(g, 'x')), CAST(CAST('bad' AS INT) AS STRING)) FROM ne_t;

SELECT coalesce(lpad(trim(coalesce(g, 'x')), 4, '-'), CAST(CAST('bad' AS INT) AS STRING)) FROM ne_t;

SELECT coalesce(substr(coalesce(vc, 'abc'), 2), CAST(CAST('bad' AS INT) AS STRING)) FROM ne_t;

SELECT coalesce(coalesce(k, 0) * 2 + 1, CAST('bad' AS INT)) FROM ne_t;

SELECT coalesce(CAST(coalesce(k, 0) AS BIGINT), CAST(CAST('bad' AS INT) AS BIGINT)) FROM ne_t;

SELECT coalesce(try_cast(coalesce(k, 0) AS BIGINT), CAST(CAST('bad' AS INT) AS BIGINT)) FROM ne_t;

SELECT coalesce(CAST(coalesce(vc, 'x') AS INT), CAST('bad' AS INT)) FROM ne_t;

SELECT coalesce(try_add(coalesce(k, 0), 1), CAST('bad' AS INT)) FROM ne_t;

SELECT coalesce(split_part(coalesce(g, 'x'), ',', 1), CAST(CAST('bad' AS INT) AS STRING)) FROM ne_t;

SELECT coalesce(nvl2(coalesce(g, 'x'), 'a', vc), CAST(CAST('bad' AS INT) AS STRING)) FROM ne_t;

SELECT coalesce(coalesce(k, 0) = 1, CAST(CAST('bad' AS INT) AS BOOLEAN)) FROM ne_t;

SELECT coalesce(coalesce(k, 0) <=> id, CAST(CAST('bad' AS INT) AS BOOLEAN)) FROM ne_t;

SELECT coalesce(id IN (1, 2), CAST(CAST('bad' AS INT) AS BOOLEAN)) FROM ne_t;

SELECT isnull(split_part('a,b', ',', 0)) FROM ne_t;

SELECT (element_at(array(1, 2), 0) + 1) IS NOT NULL FROM ne_t;

-- SparkNullable review cases (live 3.5.10): a user's raise_error is a nullable value (RaiseError.nullable); a CASE whose
-- always-true branch follows another keeps no ELSE (nullable); DATE <-> TIMESTAMP_NTZ coercion is force-nullable; a TRY
-- cast that is not an up-cast, and try_add over DOUBLE, are nullable: each is evaluated, as in Spark
SELECT isnull(CASE WHEN id > 5 THEN 1 ELSE raise_error('boom') END) FROM ne_t;

SELECT count(if(id > 5, 1, raise_error('boom'))) FROM ne_t;

SELECT coalesce(CASE WHEN CAST(coalesce(g, 'x') || 'x' AS INT) > 0 THEN 1 WHEN true THEN 2 END, 0) FROM ne_t;

SELECT isnull((date_add(DATE'2020-01-01', coalesce(id, 0)) = TIMESTAMP_NTZ'2020-01-02 00:00:00') AND (coalesce(id, 0) + 2147483647 > 0)) FROM ne_t;

SELECT isnull(try_cast(array(coalesce(g, 'x')) AS ARRAY<INT>) = array(coalesce(id, 0) + 2147483647)) FROM ne_t;

SELECT isnull(try_cast(CAST(coalesce(k, 0) AS DECIMAL(10,2)) AS DECIMAL(12,1)) = CAST(coalesce(id, 0) + 2147483647 AS DECIMAL(12,1))) FROM ne_t;

SELECT isnull(try_cast(CAST(coalesce(k, 0) AS DOUBLE) AS FLOAT) = CAST(coalesce(id, 0) + 2147483647 AS FLOAT)) FROM ne_t;

SELECT isnull(try_add(CAST(coalesce(k, 0) AS DOUBLE), 1.0D) = CAST(coalesce(id, 0) + 2147483647 AS DOUBLE)) FROM ne_t;

SELECT isnull(try_cast(CAST(coalesce(k, 0) AS DECIMAL(10,2)) AS DECIMAL(13,2)) = CAST(coalesce(id, 0) + 2147483647 AS DECIMAL(13,2))) FROM ne_t;

-- nvl2 is If(IsNotNull(a), b, c): a user's null test, so the out-of-range item of an array constructor is not nullable
-- there under ANSI (computeNullabilityFromArray) and nvl2 takes b (P7, live 3.5.10)
SELECT id, nvl2(array(id, 2)[5], 'y', 'n') FROM ne_t;

-- SparkNullable re-review (live 3.5.10): DATE -> TIMESTAMP_NTZ coercion in COALESCE / nvl is force-nullable (evaluated,
-- raises under ANSI); plain casts of a non-nullable value keep it (Cast.nullable, both modes: folded)
SELECT isnull(coalesce(element_at(array(current_date()), coalesce(id, 0) + 5), CAST(NULL AS TIMESTAMP_NTZ))) FROM ne_t;

SELECT isnull(nvl(element_at(array(current_date()), coalesce(id, 0) + 5), CAST(NULL AS TIMESTAMP_NTZ))) FROM ne_t;

SELECT isnull(CAST(element_at(array(1.5D), coalesce(id, 0) + 5) AS FLOAT)) FROM ne_t;

SELECT count(CAST(element_at(array(1.5D), coalesce(id, 0) + 5) AS FLOAT)) FROM ne_t;

SELECT isnull(CAST(element_at(array(array(1)), coalesce(id, 0) + 5) AS ARRAY<BIGINT>)) FROM ne_t;

-- a plain cast of a literal that comes out NULL (non-ANSI: bound as a TRY_CAST) is nullable; ANSI raises (re-review N1,
-- live 3.5.10)
SELECT coalesce(CAST(1e40D AS DECIMAL(10,0)), 7);

SELECT CAST(1e40D AS DECIMAL(10,0)) IS NULL;

-- BooleanSimplification's common conjunct of an Or is a conjunct of the filter of its own (it stays pushable): where it
-- is false the Or, whose element_at raises under ANSI, is never evaluated; a constant that folds without error
-- (100 + 0) makes nothing guarded (round 20, live 3.5.10)
SELECT id FROM ne_t WHERE (id > 100 + 0 AND element_at(ai, 5) > 0) OR (id > 100 + 0 AND k = 7);

-- the factored common conjunct is not pushed to the scan (abs(id) = 6, id % 7 = 6, a join of columns): the Or that can
-- raise is still evaluated only where it holds, though DuckDB's FilterCombiner emits it first (round 20 review, live
-- 3.5.10)
SELECT id FROM ne_t WHERE (abs(id) = 6 AND element_at(ai, 5) > 0) OR (abs(id) = 6 AND k = 3);

SELECT id FROM ne_t WHERE (id % 7 = 6 AND element_at(ai, 5) > 0) OR (id % 7 = 6 AND k = 3);

SELECT a.id FROM ne_t a, ne_t b WHERE (a.k * 2 = b.id * 5 AND element_at(a.ai, 5) > 0) OR (a.k * 2 = b.id * 5 AND b.k = 7);

-- a factored common conjunct that is a join key (a.k * 2 = b.id * 5) does not guard an Or over one side
-- (PushPredicateThroughJoin moves the Or below the join, where it is evaluated for every row of that side; round 20
-- review, live 3.5.10)
SELECT a.id FROM ne_t a, ne_t b WHERE (a.k * 2 = b.id * 5 AND element_at(a.ai, 5) > 0) OR (a.k * 2 = b.id * 5 AND a.k = 7);

-- the user's null test of an inlined constructor item below the root (an nvl2, a CASE condition, an OR in WHERE):
-- under ANSI the item is not nullable, so NullPropagation folds the test and the item is never evaluated (live 3.5.10)
SELECT id, CASE WHEN a[5] IS NULL THEN 'n' ELSE 'y' END, nvl2(a[5], 1, 0) + 1 FROM (SELECT id, array(id, 2) AS a FROM ne_t) d ORDER BY id;

SELECT count(*) FROM (SELECT id, array(id, 2) AS a FROM ne_t) d WHERE a[5] IS NOT NULL OR id < 0;

-- seed 9143: IsNull of a non-nullable regexp_extract over literals folds before ConstantFolding raises the bad group;
-- a distinct EXCEPT / INTERSECT whose left column is the NULL literal and right column is not nullable never evaluates
-- its right side (ReplaceExceptWithAntiJoin, `NULL <=> r` is IsNull(r), false; PruneFilters, PropagateEmptyRelation);
-- EXCEPT ALL and a nullable right side do (live 3.5.10)
SELECT id FROM ne_t WHERE isnull(regexp_extract(0, '', -1));

SELECT id FROM ne_t WHERE isnull(regexp_extract('a,b', '([a-z]+)', -1));

SELECT NULL MINUS SELECT timestamp_millis(xxhash64(0 || g || 7)) FROM ne_t;

SELECT CAST(NULL AS TIMESTAMP) FROM ne_t MINUS SELECT timestamp_millis(xxhash64(0 || g || 7)) FROM ne_t;

SELECT NULL INTERSECT SELECT timestamp_millis(xxhash64(0 || g || 7)) FROM ne_t;

SELECT NULL EXCEPT ALL SELECT timestamp_millis(xxhash64(0 || g || 7)) FROM ne_t;

SELECT NULL MINUS SELECT timestamp_millis(xxhash64(0 || g || 7) + k) FROM ne_t;

-- the item of a derived array(...) under the user's null test across a window, a LIMIT, a non-deterministic filter,
-- a filter over a non-deterministic projection, a plain filter and an ORDER BY (engine review of the F3 fold)
SELECT id, a[5] IS NULL, row_number() OVER (ORDER BY id) FROM (SELECT id, array(id, 2) AS a FROM ne_t) d ORDER BY id;

SELECT a[5] IS NULL FROM (SELECT array(id, 2) AS a FROM ne_t LIMIT 3) d;

SELECT count(*) FROM (SELECT id, array(id, 2) AS a FROM ne_t) d WHERE rand() > -1 AND a[5] IS NULL;

SELECT a[5] IS NULL FROM (SELECT id, array(id, 2) AS a FROM ne_t) d WHERE rand() > -1;

SELECT a[5] IS NULL FROM (SELECT id, rand() AS r, array(id, 2) AS a FROM ne_t) d WHERE id > 0;

SELECT a[5] IS NULL FROM (SELECT id, array(id, 2) AS a FROM ne_t) d WHERE id > 0;

SELECT a[5] IS NULL FROM (SELECT id, array(id, 2) AS a FROM ne_t ORDER BY id) d;

SELECT id, CASE WHEN id > 50 THEN a[5] END FROM (SELECT id, array(id, 2) AS a FROM ne_t) d WHERE rand() > -1 ORDER BY id;

SELECT id, CASE WHEN id > 50 THEN a[5] END FROM (SELECT id, rand() AS r, array(id, 2) AS a FROM ne_t) d WHERE id > 0 ORDER BY id;

-- a lookup in a constant map with a NULL key: Spark's ConstantFolding builds the map at planning (NULL_MAP_KEY, over no rows too)
SELECT id, map_contains_key(map(NULL, 1), CASE WHEN false THEN CAST(id AS STRING) END) FROM range(3);

SELECT id, map_contains_key(map(NULL, 1), CASE WHEN false THEN CAST(id AS STRING) END) IS NULL FROM range(3);

SELECT id, element_at(map(NULL, 1), CASE WHEN false THEN CAST(id AS STRING) END) FROM range(3);

SELECT id, try_element_at(map(NULL, 1), CAST(id AS STRING)) FROM range(0);

SELECT id, map(CAST(NULL AS STRING), 1)[CASE WHEN false THEN CAST(id AS STRING) END] FROM range(3);

SELECT id, map_contains_key(map(NULL, 1), 'a') FROM range(0);

SELECT id FROM range(0) WHERE map_contains_key(map_from_arrays(array(CAST(NULL AS STRING)), array(1)), CAST(id AS STRING));

-- under a non-foldable conditional the failure is deferred, and the lookup folds away first
SELECT id, if(map_contains_key(map(NULL, 1), CASE WHEN false THEN CAST(id AS STRING) END), 1, 2) FROM range(3);

SELECT id, coalesce(map_contains_key(map(NULL, 1), CASE WHEN false THEN CAST(id AS STRING) END), false) FROM range(3);

-- a NULL literal lookup: NullPropagation first
SELECT id, map_contains_key(map(NULL, 1), NULL) FROM range(3);

SELECT id, map_contains_key(map(NULL, 1), CAST(NULL AS STRING)) FROM range(3);

-- the failure deferred under a conditional that stays: per row, as Spark
SELECT id, if(id > 0, map_contains_key(map(NULL, 1), CAST(id AS STRING)), false) FROM range(3);

SELECT id, if(id > 5, map_contains_key(map(NULL, 1), CAST(id AS STRING)), false) FROM range(3);

SELECT id, coalesce(CASE WHEN id > 0 THEN true END, map_contains_key(map(NULL, 1), CAST(id AS STRING))) FROM range(3);

SELECT id, map_contains_key(map('a', 1), CAST(id AS STRING)), map('a', 1)['a'], element_at(map(1, 'x'), 1) FROM range(2);

SELECT id, map_contains_key(map(NULL, id), 'a') FROM range(0);

SELECT id, map_contains_key(map(NULL, id), 'a') FROM range(2);

-- NULL_MAP_KEY at planning follows ConstantFolding: pruned columns, LIMIT 0 and a decided And / Or are not folded; aggregates, joins and sorts are
SELECT id FROM (SELECT id, map_contains_key(map(NULL, 1), 'a') AS x FROM range(3));

SELECT count(*) FROM (SELECT id, element_at(map(NULL, 1), CAST(id AS STRING)) AS x FROM range(3));

SELECT id, map_contains_key(map(NULL, 1), CAST(id AS STRING)) FROM range(3) LIMIT 0;

SELECT id, false AND map_contains_key(map(NULL, 1), 'a') FROM range(3);

SELECT id, true OR map_contains_key(map(NULL, 1), 'a') FROM range(3);

SELECT id, map_contains_key(map(NULL, 1), 'a') OR true FROM range(3);

SELECT id, id < 0 AND map_contains_key(map(NULL, 1), 'a') FROM range(3);

SELECT id, CASE WHEN false THEN map_contains_key(map(CAST(NULL AS STRING), 1), 'a') END FROM range(3);

SELECT id, coalesce(true, element_at(map(CAST(NULL AS STRING), 1), 'a') > 0) FROM range(3);

SELECT id, true IN (true, map_contains_key(map(CAST(NULL AS STRING), 1), 'a')) FROM range(3);

SELECT id, max(map_contains_key(map(NULL, 1), CAST(id AS STRING))) FROM range(0) GROUP BY id;

SELECT max(map_contains_key(map(NULL, 1), CAST(id AS STRING))) FROM range(0);

SELECT a.id FROM range(0) a JOIN range(0) b ON a.id = b.id AND map_contains_key(map(NULL, 1), CAST(b.id AS STRING));

SELECT id FROM range(3) ORDER BY map_contains_key(map(NULL, 1), CAST(id AS STRING));

SELECT id FROM range(0) WHERE false AND map_contains_key(map(NULL, 1), CAST(id AS STRING));

SELECT 1 FROM (SELECT map_contains_key(map(NULL, 1), 'a') FROM range(3));

SELECT id, if(true, map_contains_key(map(NULL, 1), 'a'), false) FROM range(0);

SELECT id, coalesce(NULL, map_contains_key(map(NULL, 1), CAST(id AS STRING))) FROM range(0);

-- an And / Or inside a foldable operand short-circuits; an aggregate's or a window's column nothing reads is pruned first
SELECT id, id > 0 AND (true OR map_contains_key(map(NULL, 1), 'a')) FROM range(3);

SELECT id FROM range(3) WHERE id > 0 AND (true OR map_contains_key(map(NULL, 1), 'a'));

SELECT id, id > 0 OR (false AND map_contains_key(map(NULL, 1), 'a')) FROM range(3);

SELECT id FROM range(3) WHERE (false AND map_contains_key(map(NULL, 1), 'a')) OR id > 0;

SELECT id FROM range(3) WHERE id > 0 AND NOT (true OR map_contains_key(map(NULL, 1), 'a'));

SELECT count(*) FROM (SELECT id, max(map_contains_key(map(NULL, 1), CAST(id AS STRING))) m FROM range(3) GROUP BY id);

SELECT id FROM (SELECT id, sum(id) s, max(map_contains_key(map(NULL, 1), CAST(id AS STRING))) m FROM range(3) GROUP BY id) WHERE s >= 0;

SELECT id, max(map_contains_key(map(NULL, 1), CAST(id AS STRING))) OVER () w FROM range(0);

-- ===== A CTE / derived column used lazily in an outer WHERE (conf-fuzz 9154-4) =====
-- PushPredicateThroughNonJoin moves a Filter below a deterministic Project with the aliases replaced (Optimizer.scala
-- 1744, replaceAlias), so x is inlined into the condition: evaluated only where the condition reaches it. FilterExec
-- evaluates the conjuncts in order and stops at the first that is not true (the dialect does not narrow x by the earlier
-- conjuncts: it evaluates x on more rows, never on fewer). Not pushed (x evaluated for every row):
-- across a LIMIT or a window, over a non-deterministic projection, or where x is also selected (live 3.5.10)
WITH c AS (SELECT id, pmod(1, id - id) AS x, CASE WHEN id > 5 THEN g END AS y FROM ne_t) SELECT id FROM c WHERE CAST(y || x AS BOOLEAN) OR id > 2 ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id FROM c WHERE (g || x) IS NOT NULL OR id > 2 ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id FROM c WHERE g IS NOT NULL AND x IS NOT NULL ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id FROM c WHERE x IS NOT NULL AND g IS NOT NULL ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id FROM c WHERE CASE WHEN g IS NULL THEN false ELSE x = '{x=1}' END ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id FROM c WHERE rand() > -1 AND (g || x) IS NOT NULL ORDER BY id;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id, x FROM c WHERE (g || x) IS NOT NULL OR id > 2 ORDER BY id;

WITH c AS (SELECT id, g, rand() AS r, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id FROM c WHERE (g || x) IS NOT NULL ORDER BY id;

WITH c AS (SELECT id, g, rand() AS r, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT id, r > -1 FROM c WHERE (g || x) IS NOT NULL ORDER BY id;

SELECT id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t LIMIT 10) d WHERE (g || x) IS NOT NULL ORDER BY id;

SELECT id, rn FROM (SELECT id, g, x, row_number() OVER (ORDER BY id) AS rn FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) c) d WHERE (g || x) IS NOT NULL ORDER BY id;

SELECT id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t ORDER BY id) d WHERE (g || x) IS NOT NULL ORDER BY id;

SELECT id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t UNION ALL SELECT 9, 'z', 'q') u WHERE (g || x) IS NOT NULL ORDER BY id;

SELECT id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t WHERE id > 0) d WHERE (g || x) IS NOT NULL ORDER BY id;

SELECT k, count(*) FROM (SELECT id, k, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d GROUP BY k HAVING max(g || x) IS NOT NULL ORDER BY k;

SELECT a.id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) a JOIN ne_t b ON a.id = b.id WHERE (a.g || a.x) IS NOT NULL ORDER BY a.id;

SELECT a.id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) a LEFT JOIN ne_t b ON a.id = b.id WHERE (a.g || a.x) IS NOT NULL ORDER BY a.id;

SELECT a.id FROM (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) a JOIN ne_t b ON a.id = b.id WHERE (a.g || a.x) IS NOT NULL OR b.k > 100 ORDER BY a.id;

SELECT b.id FROM ne_t b LEFT JOIN (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) a ON a.id = b.id WHERE (a.g || a.x) IS NOT NULL ORDER BY b.id;

SELECT b.id FROM ne_t b LEFT JOIN (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) a ON a.id = b.id WHERE coalesce(a.g || a.x, 'n') <> 'q' ORDER BY b.id;

SELECT k, count(*) FROM (SELECT id, k, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) d WHERE (g || x) IS NOT NULL GROUP BY k ORDER BY k;

-- a join of two references of one CTE, one of them through a LIMIT: the guard reads its own row only (engine review)
WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT a.id, b.id FROM (SELECT * FROM c LIMIT 10) a JOIN c b ON a.id < b.id WHERE a.id > 0 AND (b.g || b.x) IS NOT NULL ORDER BY 1, 2;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT a.id, b.id FROM (SELECT * FROM c LIMIT 10) a JOIN c b ON a.id < b.id WHERE (b.g || b.x) IS NOT NULL OR a.id > 1 ORDER BY 1, 2;

-- an outer join's null-supplying side is taken only for a conjunct over that side alone that rejects NULL: a conjunct
-- over the preserved side does not make the join inner (engine review)
WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT a.id, b.id FROM c a LEFT JOIN c b ON a.id = b.id + 100 WHERE a.id > 0 AND (b.id IS NULL OR b.x = '{x=1}') ORDER BY 1, 2;

WITH c AS (SELECT id, g, CAST(map(g, 1) AS STRING) AS x FROM ne_t) SELECT a.id, b.id FROM c a LEFT JOIN c b ON a.id = b.id WHERE a.id > 0 AND (b.g || b.x) IS NOT NULL ORDER BY 1, 2;
