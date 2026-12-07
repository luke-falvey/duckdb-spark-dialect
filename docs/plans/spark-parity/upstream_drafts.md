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

## Fixed in the dialect, no upstream change needed

- `duckdb-empty-struct-type` (`STRUCT<>`): DuckDB has an empty STRUCT type at run time (`SELECT {}`;
  `BindStructType` takes zero fields), and a table can store it. Only Spark's syntax failed to parse, because the
  tokenizer reads `<>` as a single token. After `STRUCT`, where a type ends (before `)`, `,`, `>`, `NOT`,
  `COMMENT` or the end), the dialect tokenizer now splits `<>` into `<` `>`, so the struct type rule matches an
  empty field list. A column named `struct` compared with something keeps the operator.
