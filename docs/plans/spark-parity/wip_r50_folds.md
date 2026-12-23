# WIP notes, round 50 FOLDS (delete before merging)

Spark answers below are live 3.5.10, JDK 17, the fuzz tables `t` / `u` as parquet (test/fuzz/tables_fixture.py), ANSI on
unless said. No dialect result has been measured yet: the extension was not built.

## Slice (off the list for now)
P7's attempt (af96f18c) had no `spark_array_error` row in src/spark_nullability_rows.inc, and a function without a row
is nullable, so its rule was never reached. 372ad4a5 adds the row (untested). Still to check: the raise at planning over
no rows (`SELECT slice(array(0, 2), 2, -1) FROM u WHERE false` raises in Spark, both modes).

## Seed 9180 #6 (And skips its right side)
Rows in Spark: `some(b AND 1 IN (id + st.a))`, also with `=`, a two-item IN, `max`, `count_if`, FILTER, OVER, a plain
projection and WHERE. Raises: `b OR 1 IN (id + st.a)`, `some(1 IN (id + st.a) AND b)`.
Where to look: NullGuardExpression / GuardConjunction.

## Seed 9180 #7
Ran under `spark.sql.legacy.createEmptyCollectionUsingStringType=true`. With the default setting Spark raises too:
array() is then ARRAY<VOID> and is cast to ast's type. Under a non-foldable CASE, an out-of-range literal subscript:
- NULL: `coalesce(array('q'), ast)[5]`, `coalesce(array(g), ast)[5]`, `coalesce(NULL, array(..), ast)[5]`, `array()[5]`,
  and `nvl(array(), ast)[5]` with the setting on
- raises: the same through a cast (`nvl(array(), ai)[5]`), `if(true, array(1), ai)[5]`, `nvl2(1, array(), ast)[5]`,
  `coalesce(ast, array())[5]`, `split('a,b', ',')[5]`, `sequence(1, 3)[5]`, `element_at(nvl(array(1), ai), 5)`
- outside a conditional it always raises
Where to look: NullOutOfRangeBranchItems and NullConditionalConstantItems take any constant list for a CreateArray.

## Seed 9180 #4
Spark drops the CASE when every branch is the same value, so the regexp_extract condition is never evaluated: rows for
`CASE WHEN id > 3 THEN (b AND b) WHEN regexp_extract(st.b, '', 1) = 'x' THEN b WHEN startswith(vc, NULL) THEN NULL ELSE b
END` (b AND b is b, the NULL condition's branch goes first), also with `b OR b`, `b AND true`, `WHEN false THEN k > 1`,
and `if(c, k + 1, 1 + k)`. Without an ELSE it raises. Both modes, in a filter and in a projection.

## Not started
`element_at(array(1, 2, 3), 0)` in an unused CASE branch (P7's pre-run 109183): see the coordinator's message.
