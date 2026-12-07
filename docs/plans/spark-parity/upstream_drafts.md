# Upstream DuckDB issue drafts (phase 6, engine limits)

Drafts for the residual entries that an extension cannot fix on DuckDB v2.0.1 (plan section 6). They are not
filed: this session's GitHub scope is this repository only (plan A4).

## U9 `duckdb-zero-length-identifier`: a column or alias with the empty name

Spark accepts the empty identifier: ``SELECT IDENTIFIER('``') FROM VALUES (1) AS T(``)`` names a column ``
(Spark expert, `spark_corpus__identifier-clause.sql` case 7). DuckDB rejects it at two levels:

- The tokenizer rejects any empty quoted identifier: `src/parser/peg/tokenizer/parser_tokenizer.cpp:22`,
  `IsEmptyQuotedIdentifier`, "zero-length delimited identifier". A dialect tokenizer that let it through would only
  reach the next level.
- The binder treats an empty alias as "no alias". A column whose name is empty is renamed, even from a client:
  a pandas frame with the column `''` scans as `C0`.

> **Draft: allow the empty identifier as a column name and alias.** Spark, Hive and Arrow allow a column (and a
> struct field) named `""`. DuckDB v2.0.1 rejects `""` / ``` `` ``` in the tokenizer, and the binder renames an
> empty column name (a pandas column `''` becomes `C0`), so such data cannot round-trip. Proposal: accept a quoted
> zero-length identifier where an alias or column name is expected, and keep an explicit empty name instead of
> treating it as "no alias" (an optional flag on the alias, so `SELECT 1` keeps its generated name).

## U10 `map-float-signed-zero-keys`: a MAP with both 0.0 and -0.0 as keys

Spark builds a map's atomic keys with `java.util.HashMap` (`Double.equals`), so `map(0.0D, 'a', -0.0D, 'b')` has
two keys. DuckDB's `MapVector::CheckMapValidity` (`src/common/vector/map_vector.cpp`, "Map keys must be unique")
compares keys with SQL equality (0.0 = -0.0). It runs on construction and again on every cast or verify, so an
extension cannot return such a map.

> **Draft: a map whose key uniqueness uses bitwise floating-point equality.** Either a MAP key option that compares
> floating-point keys bitwise (as Java's `Double.equals` and Arrow do), or a way for a function to return a map
> without the re-check (a flag on the MAP vector). Lookups would keep SQL equality and the first match.

## U11 `corpus-window-frames`: RANGE bounds behind the current row, NULL RANGE bounds

Spark (expert, 3.5.10 source): a RANGE bound is `Add(key, offset)` with the session's evaluation mode, so without
ANSI `id + 4` past INT64's maximum wraps to a very small bound and the frame (`SlidingWindowFunctionFrame`) is empty;
an offset that casts to NULL (`'NaN'` over a DECIMAL key) is a NULL bound that `RangeBoundOrdering` sorts like a key
(NULLS FIRST: below every key, so the frame is empty). DuckDB raises `Invalid RANGE FOLLOWING value` /
`Invalid RANGE PRECEDING value` for a bound behind the current row (`window_boundaries_state.cpp`,
`FindTypedRangeBound`) and reads a NULL bound as the current row's peer group.

> **Draft: RANGE frames whose bound is behind the current row are empty; a NULL bound sorts with the key's NULL
> order.** The SQL standard leaves both to the implementation; Spark and others produce empty frames. An option
> (or a per-expression flag an extension can set) to treat a bound behind the current row as an empty frame, and a
> NULL bound by the ORDER BY's NULLS FIRST / LAST position, would let dialects match.

## U12 duplicate column names of a derived table

Spark keeps duplicate output names through a subquery alias (`SELECT * FROM (SELECT * FROM c JOIN c d ON ...) s` is
`a, b, a, b`; a reference to `s.a` is `AMBIGUOUS_REFERENCE`). DuckDB's `BindContext::AliasColumnNames` renames them
(`a_1`, `b_1`) when it binds the subquery, and the renamed names reach the result
(`in-multiple-columns.sql` case 8).

> **Draft: keep duplicate column names of a subquery, ambiguous only when referenced.** A binding could keep the
> written names and report an ambiguity on a reference instead of renaming (optionally, for dialect compatibility).

## U13 `duckdb-lateral-alias-before-outer-reference`: an outer reference shadowed by a lateral column alias

Spark resolves a name in a LATERAL subquery as a column of its own FROM, then as an outer reference, and only then as
a lateral column alias of its own select list (Spark 3.5.10 corpus `join-lateral.sql` case 39:
`SELECT * FROM t1, LATERAL (SELECT * FROM (SELECT c1 + 1 AS c1), LATERAL (SELECT c1))`, where the innermost `c1`
in `SELECT c1 + 1 AS c1` is `t1.c1`). DuckDB v2.0.1 binds an unresolved name by trying the lateral alias first
(`src/planner/binder/expression/bind_columnref_expression.cpp`, `TryResolveAliasReference` before
`BindInEnclosingScope`; `select_binder.cpp` raises "cannot be referenced before it is defined"), and has no setting
for the order (DuckDB engine expert). A dialect cannot qualify the name at parse time: only the binder knows which
outer relation, possibly a view, has the column.

> **Draft: resolve outer references before lateral column aliases (an option).** Either a setting that tries
> `BindInEnclosingScope` before `TryResolveAliasReference` for an unqualified name (Spark's and the SQL standard's
> order: a lateral alias is a DuckDB extension), or a binder hook an extension can use to choose the order.

## Fixed in the dialect, no upstream change needed

- `duckdb-empty-struct-type` (`STRUCT<>`): DuckDB has an empty STRUCT type at run time (`SELECT {}`;
  `BindStructType` takes zero fields), and a table can store it. Only Spark's syntax failed to parse, because the
  tokenizer reads `<>` as a single token. After `STRUCT`, where a type ends (before `)`, `,`, `>`, `NOT`,
  `COMMENT` or the end), the dialect tokenizer now splits `<>` into `<` `>`, so the struct type rule matches an
  empty field list. A column named `struct` compared with something keeps the operator.
