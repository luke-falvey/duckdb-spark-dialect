# Upstream DuckDB issue drafts (phases 4 and 6: settings and engine limits)

Drafts for the residual entries that an extension cannot fix on DuckDB v2.0.1 (plan section 6). They are not
filed: this session's GitHub scope is this repository only (plan A4).

**Phase 8 audit (2026-12-08, [signoff.md](signoff.md)).** The DuckDB engine expert checked every draft again from
v2.0.1 source, and the PEG parser expert checked the parser ones. Neither was shown the earlier ruling. Each draft
below carries the audit's status. Several were wrong about what an extension can do:

| draft | status after the audit |
|---|---|
| U1 | **reframe**: `ParserExtension::parser_override` already reads the session before tokenizing. Phase 4b has since emulated `${var}` outside literals and double-quoted qualifiers in the dialect, closing both cases. What is left: `${x}` where a placeholder cannot stand (inside a name, in place of a keyword or number), the cost of the second parse, and the one-pass lexing of a multi-statement string |
| U2 | accurate; fileable (two additions below) |
| U4 | **corrected**: release builds accept a mixed empty / named STRUCT; the request is to make it a guaranteed invariant |
| U9 | **corrected and narrowed**: the binder does not rename an empty name; the result name is reachable from the extension |
| U10 | unchanged (no xfail case left; `test/fuzz/known_differences.toml`) |
| U11 | **corrected and narrowed**: the listed cases fail earlier, in `BindRangeExpression` |
| U12 | **corrected**, low priority: the top-level result keeps duplicates; the extension can restore the names |
| U13 | **corrected**: Spark raises AMBIGUOUS_REFERENCE_TO_FIELDS on a reference to a duplicated field |
| U14 | accurate; two of its cases are fixable in the dialect |
| U15 | accurate; fileable |
| U16 | accurate; execution blockers added; fileable |
| U17 | **rewritten**: Spark's order was stated backwards; the request is one function's behaviour |
| U18 | **retargeted** to duckdb-python |
| U19 | **withdrawn**: DuckDB already binds FROM before expressions |
| U20 | **withdrawn**: fixable in the dialect's grammar |
| U21 | **reduced**: `:name` is dialect work; the experts disagree on the error side |

## U1 `settings-ansi_doubleQuotedIdentifiers`, `corpus-settings` (`${var}` outside literals): a tokenizer that can read the session

**Status after phase 4b (PR #51):** both cases this draft cited are closed in the dialect. Each uses a placeholder
token, substitutes it in `ReparseWithLexSettings`, and parses again. The draft now covers only the cases a
placeholder cannot fill, plus parsing once instead of twice.

Spark applies `spark.sql.variable.substitute` (`${var}`, `SET hivevar:x`) to the whole statement text before parsing,
and `spark.sql.ansi.doubleQuotedIdentifiers` in its lexer. A DuckDB dialect's tokenizer is created from
`CreateTokenizerInput` (`src/include/duckdb/parser/peg/dialect_extension.hpp`), which holds only the
`PEGKeywordHelper`: no `ClientContext`, so no setting or variable can be read while tokenizing. A multi-statement
string is also tokenized once, so a `SET` earlier in the same string cannot change how a later statement is lexed.
The dialect works around part of it by parsing a statement a second time with lexer flags from the grammar's
transformer (`ReparseWithLexSettings`), which needs the first parse to succeed: `${t}` in a table name, or
`"t"."a"` where Spark's grammar only takes an identifier, fails the first parse (`settings__ansi_doubleQuotedIdentifiers.sql`
case 7, `spark_corpus__identifier-clause.sql`).

**Audit correction (PEG parser expert).** A pre-parse hook with the session exists in v2.0.1:
`ParserExtension::parser_override` (`src/include/duckdb/parser/parser_extension.hpp`) runs in `Parser::ParseQuery`
(`src/parser/parser.cpp`) before the tokenizer, and its `ParserOptions::context` is the `ClientContext`. It is gated
by the global-default setting `allow_parser_override_extension`: `DEFAULT` skips overrides, and `fallback` falls back
to the normal parse. Using it therefore opts every parser override in. `GetCompiledGrammar`
(`dialect_extension.cpp`) also compiles a dialect's grammar once, so `GrammarChangesInput.context` sees only the
first caller. `settings__ansi_doubleQuotedIdentifiers.sql` case 7 is fixable in the dialect's tokenizer without any
hook (signoff.md). What remains is ergonomics:

- a dialect-scoped pre-parse hook that needs no global opt-in;
- per-statement tokenizing of a multi-statement string.

> **Draft: give the dialect tokenizer (or a pre-parse hook) the ClientContext, and tokenize per statement.** Add an
> optional `ClientContext *` (or a settings accessor) to `CreateTokenizerInput`, or a `pre_parse(ClientContext &,
> string &query)` hook on `DialectExtension` that may rewrite the text of each statement before it is tokenized, and
> split a multi-statement string into statements before tokenizing each one. Dialects with session-dependent
> lexing (Spark's variable substitution and quoting rules, MySQL's `ANSI_QUOTES` / `NO_BACKSLASH_ESCAPES`) need it.

## U2 `settings-caseSensitive`: case-sensitive identifier resolution

Spark's `spark.sql.caseSensitive=true` resolves `a` and `A` as different columns, and `t(a, A)` has two columns.
DuckDB's names are `Identifier`s that compare and hash case-insensitively (`src/include/duckdb/common/identifier.hpp`:
"identifiers compare case-insensitively (using StringUtil::CIEquals)"; `identifier_map_t`), and a binding's
`name_map` (`src/include/duckdb/planner/table_binding.hpp`) is such a map, so the second column of `t(a, A)` is
renamed `A_1` and a reference cannot pick one of the two (`settings__caseSensitive.sql` case 18, under both values).
The renaming happens in `BindContext::AliasColumnNames` / `AddColumnNameToBinding` (`src/planner/bind_context.cpp`).
`"A_1"` itself still resolves.

Audit note (engine expert): the two listed cases could be emulated in 16 to 30 hours. The extension would rename
case-variant derived names before binding and restore them in the result names, and would have to manage leaks
through `*`, CTAS and `to_json`. Catalog columns that differ only in case stay impossible without this draft.

> **Draft: an opt-in case-sensitive mode for column resolution.** A client setting (or a binder flag a dialect can
> set) under which binding names compare case-sensitively: a projection may have `a` and `A`, and a reference
> resolves exactly, falling back to an ambiguity error only when two names match. Spark, Snowflake (quoted names)
> and PostgreSQL (quoted names) need it; the default stays case-insensitive.

## U15 `conf-rejected` `spark.sql.legacy.allowNegativeScaleOfDecimal`: DECIMAL with a negative scale

Under `spark.sql.legacy.allowNegativeScaleOfDecimal=true` Spark keeps a decimal literal's negative scale:
`1E10BD` is `decimal(1,-10)`, `1E10BD * 1E10BD` is `decimal(3,-20)`, `1E37BD * 1E2BD` is `1E+39` of
`decimal(3,-39)` (39 digits), and `CAST(1E10BD AS STRING)` is `1E+10` (Spark expert, live 3.5.10). DuckDB's DECIMAL
has an unsigned scale no larger than its width, at most 38 digits (`src/include/duckdb/common/types/decimal.hpp`,
`Decimal::IsValidWidthScale`; `LogicalType::DECIMAL(uint8_t width, uint8_t scale)`), so neither the types nor the
values past 10^38 exist. Keeping the value at scale 0 and only printing the type differently would give wrong result
types and NULLs where Spark has values: the setting stays rejected.

Engine expert ruling (v2.0.1 source and the 2.0.1 Python package): not emulable in the extension. `DecimalTypeInfo`
holds an unsigned width and scale (`logical_type_info.hpp`), `TryGetPhysicalType` (`types.cpp`) has nothing past
INT128 (38 digits: `select 1e39::decimal(38,0)` is a Conversion Error); an alias does not change `typeof`
(`create type d as decimal(1,0)` still shows `DECIMAL(1,0)`), and a STRUCT or VARCHAR-backed carrier shows its own
type in `typeof` / DESCRIBE, reaches Python as a dict or str and needs its own casts, comparisons and aggregates.

> **Draft: DECIMAL with a negative scale (value = unscaled * 10^-scale).** A signed scale in the DECIMAL type
> (`DECIMAL(1,-10)`), with the arithmetic result-type rules extended to negative scales and the cast to VARCHAR
> printing scientific notation. Spark (legacy), Oracle (`NUMBER(p,-s)`) and Java's BigDecimal have it.

## U16 `duckdb-zero-column-result`: a SELECT whose star expands to no column

Under `spark.sql.parser.quotedRegexColumnNames=true`, `` SELECT `(e|f)` FROM t `` selects the columns whose names
match the regex; when none does, Spark returns a result with an empty schema and one empty row per input row (Spark
expert, live 3.5.10; `spark_corpus__query_regex_column.sql` cases 19 and 20). The dialect expands the regex with
`COLUMNS(...)`. DuckDB raises "Star expression ... resulted in an empty set of columns" when a star or `COLUMNS`
expands to nothing (`src/planner/binder/expression/bind_star_expression.cpp`, `Binder::ExpandStarExpression`), and a
SELECT list cannot be empty.

Engine expert ruling (v2.0.1): every route to zero columns is closed. The parser rejects `SELECT FROM t`
(`transform_select.cpp`, "SELECT clause without selection list"); the binder rejects an empty select list after star
expansion (`bind_select_node.cpp`, "SELECT list is empty after resolving * expressions!"); a table function must
return a column (`bind_table_function.cpp`, InternalException); a zero-column Arrow / pandas input is rejected
(`arrow.cpp`); the C API documents that a chunk collection has at least one column.

Audit additions (engine expert): emptying the root projection after binding does not help either.

- `ExpressionExecutor::Execute` asserts a non-empty expression list.
- The row count travels only through child vectors (`DataChunk::SetChildCardinality`), and with no column
  `DataChunk::DeriveSize` returns 0.
- `LogicalDummyScan::ResolveTypes` adds an INTEGER column.

`DataChunk` itself already supports column-less chunks; no operator produces one at the root.

> **Draft: allow a star / COLUMNS expansion to produce zero columns (and a zero-column result).** An option, or a
> flag on the star expression, under which an empty expansion contributes no column instead of an error, and a query
> whose select list ends up empty returns rows without columns (PostgreSQL accepts `SELECT FROM t`; Arrow and
> pandas have zero-column tables).

## U9 `duckdb-zero-length-identifier`: a column or alias with the empty name

Spark accepts the empty identifier: ``SELECT IDENTIFIER('``') FROM VALUES (1) AS T(``)`` names a column ``
(Spark expert, `spark_corpus__identifier-clause.sql` case 7). DuckDB rejects it at two levels:

- The tokenizer rejects any empty quoted identifier: `src/parser/peg/tokenizer/parser_tokenizer.cpp:22`,
  `IsEmptyQuotedIdentifier`, "zero-length delimited identifier". A dialect tokenizer that let it through would only
  reach the next level.
- An empty alias means "no alias" (`Binder::GetExpressionName` and `BaseExpression::GetName` test `alias.empty()`),
  and `Binder::BindCTE` rejects an empty column alias ("column alias cannot be empty").

Audit correction (engine and PEG parser experts): the binder does **not** rename an empty name. The renaming a
client sees comes from table functions and Arrow scans:

- `bind_table_function.cpp`: an empty return name becomes `C<i>`, so a pandas column `''` scans as `C0`;
- `arrow.cpp`: an empty name becomes `v<i>`.

A subquery's column alias list keeps `""` (`AliasColumnNames`), and a `ColumnRefExpression("")` is named `""`. The
planner extension's post-bind hook can set any result name after binding, `""` included. So the result names of all
44 cases are reachable from the extension (signoff.md: FIXABLE). What stays upstream is storage and references: a
stored column, or a struct field, named `""`.

> **Draft: allow the empty identifier as a column name and alias.** Spark, Hive and Arrow allow a column (and a
> struct field) named `""`. DuckDB v2.0.1 rejects `""` / ``` `` ``` in the tokenizer
> (`ParserTokenizerBehavior::PushToken`, `IsEmptyQuotedIdentifier`). Table-function and Arrow scans also rename an
> empty column name (a pandas column `''` becomes `C0`), so such data cannot round-trip. Proposal: accept a quoted
> zero-length identifier where an alias or column name is expected, and keep an explicit empty name instead of
> treating it as "no alias" (an optional flag on the alias, so `SELECT 1` keeps its generated name).


The same reading of an empty alias decides generated column names (phase 7, the former `names-empty-alias`, 42 cases):
Spark names `SELECT ''` (and any expression whose text is empty) by the empty string; DuckDB takes an empty alias for
no alias (`ParsedExpression::GetAlias().empty()`), so the column keeps DuckDB's own name. The draft's explicit empty
name would cover both.
## U10 `map-float-signed-zero-keys`: a MAP with both 0.0 and -0.0 as keys

Spark builds a map's atomic keys with `java.util.HashMap` (`Double.equals`), so `map(0.0D, 'a', -0.0D, 'b')` has
two keys. DuckDB's `MapVector::CheckMapValidity` (`src/common/vector/map_vector.cpp`, "Map keys must be unique")
compares keys with SQL equality (0.0 = -0.0). It runs on construction and again on every cast or verify, so an
extension cannot return such a map.

> **Draft: a map whose key uniqueness uses bitwise floating-point equality.** Either a MAP key option that compares
> floating-point keys bitwise (as Java's `Double.equals` and Arrow do), or a way for a function to return a map
> without the re-check (a flag on the MAP vector). Lookups would keep SQL equality and the first match.

## U11 `range-frame-bounds`: RANGE bounds behind the current row, NULL RANGE bounds

Spark (expert, 3.5.10 source): a RANGE bound is `Add(key, offset)` with the session's evaluation mode, so without
ANSI `id + 4` past INT64's maximum wraps to a very small bound and the frame (`SlidingWindowFunctionFrame`) is empty;
an offset that casts to NULL (`'NaN'` over a DECIMAL key) is a NULL bound that `RangeBoundOrdering` sorts like a key
(NULLS FIRST: below every key, so the frame is empty). DuckDB raises `Invalid RANGE FOLLOWING value` /
`Invalid RANGE PRECEDING value` for a bound behind the current row (`window_boundaries_state.cpp`,
`FindTypedRangeBound`) and reads a NULL bound as the current row's peer group.

Audit corrections:

- **Spark expert.** The key of the corpus case is `INT` (`f_numeric int`), not DECIMAL. Spark casts the bound to the
  key type (`WindowFrameCoercion`), so `'NaN'` becomes NULL. Only a NULL *end* bound under NULLS FIRST gives an empty
  frame; a NULL start bound frames from the partition start.
- **Engine expert.** Cases 14 and 15 fail before `FindTypedRangeBound` is reached. `BindRangeExpression`
  (`bind_window_expression.cpp`) binds the bound as the catalog `+` / `-`, which raises "Overflow in addition of
  INT64", and the binder rejects a NULL-typed offset ("Window RANGE expressions cannot be NULL").
- **Engine expert.** The three listed cases can be emulated in the extension, with a CASE around the window and an
  empty-frame predicate (12 to 20 hours; signoff.md). A wrapped bound that lands on rows far behind cannot.
- The claim that other engines also produce empty frames is unverified.

> **Draft: RANGE frames whose bound is behind the current row are empty, and the bound computation saturates or
> wraps instead of raising.** The SQL standard leaves both to the implementation; Spark produces empty frames. An option
> (or a per-expression flag an extension can set) to treat a bound behind the current row as an empty frame, and a
> NULL bound by the ORDER BY's NULLS FIRST / LAST position, would let dialects match.

## U12 duplicate column names of a derived table

Spark keeps duplicate output names through a subquery alias (`SELECT * FROM (SELECT * FROM c JOIN c d ON ...) s` is
`a, b, a, b`; a reference to `s.a` is `AMBIGUOUS_REFERENCE`). DuckDB's `BindContext::AliasColumnNames` renames them
(`a_1`, `b_1`) when it binds the subquery, and the renamed names reach the result
(`in-multiple-columns.sql` case 8).

> **Draft: keep duplicate column names of a subquery, ambiguous only when referenced.** A binding could keep the
> written names and report an ambiguity on a reference instead of renaming (optionally, for dialect compatibility).

The same renaming decides generated column names (phase 7, the former `names-duplicate-columns`, 15 cases): a derived
table or CTE whose select list yields two columns of one name (`SELECT * FROM (SELECT 1 AS x, 2 AS x) t`) is
`x, x` in Spark and `x, x_1` here (`BindContext::AddSubquery`).

Audit correction (engine expert): a top-level result keeps duplicate names. `SELECT 1 AS x, 2 AS x` is `x, x` all the
way to the Python client. `QueryResult::DeduplicateColumns` renames CTE names and alias lists
(`bind_cte_node.cpp`), and PIVOT, COPY and Arrow output, not query results.

The planner extension's post-bind hook can rewrite result names. So the extension can restore Spark's names by
tracing each result column to its source and undoing only the `_<n>` suffix (signoff.md: FIXABLE, names only).
References to a duplicated name (`s.x`, which is AMBIGUOUS_REFERENCE in Spark) still need this draft. Low priority.

## U4 `struct-empty-field-name`: a struct field with the empty name

Spark's `named_struct('', 1, 'b', 2)` is a struct with the fields `` and `b`. DuckDB treats a STRUCT whose field
names are *all* empty as an unnamed ROW (`LogicalType::STRUCT`, `StructType::AllUnnamed`).

Audit correction (engine expert, checked on the 2.0.1 release package through Arrow input): a release build accepts
a STRUCT that mixes an empty field and a named one, and `to_json`, equality and GROUP BY work on it. These fail:

- `LogicalType::Verify` asserts the invariant, but in DEBUG builds only;
- `struct_extract(s, '')` rejects an empty key;
- the cast to VARCHAR rejects the type;
- Arrow output renames the field.

An extension could build such a type, but it would rely on behaviour DuckDB does not guarantee.

> **Draft: guarantee that a named STRUCT may carry a field named `""`.** Keep "all fields unnamed" as the marker of
> an unnamed struct. Make a mixed struct a supported invariant (`LogicalType::Verify`, `struct_extract`, casts,
> Arrow output), not one that only release builds tolerate. Arrow, Parquet and Spark allow it.

## U13 `duckdb-struct-duplicate-field-names`: a struct with two fields of the same name

Spark's `CreateNamedStruct` keeps duplicate names: `named_struct('a', 1, 'a', 2)` is `{"a":1,"a":2}` in `to_json`.
Audit correction: a reference to `a` raises AMBIGUOUS_REFERENCE_TO_FIELDS; it does not take the first field.

DuckDB expects STRUCT field names to be unique, case-insensitively:

- `LogicalType::Verify` asserts it, in DEBUG builds only (a release build accepts duplicates from Arrow input);
- the function binder rejects duplicate named arguments of `struct_pack` (`function_binder.cpp`);
- the cast to another struct or to VARCHAR rejects them (`struct_cast.cpp`);
- name lookup returns the first field.

The Python client also turns a struct into a dict, which drops a duplicated field.

> **Draft: allow duplicate STRUCT field names as a guaranteed invariant.** For dialects (Spark, Arrow data with
> duplicate child names), a STRUCT type could keep duplicate names. A name lookup that matches two fields would be
> an ambiguity error, and positional access would reach every field.

## U14 `timestamp-extreme-instants`: TIMESTAMP values at the INT64 limits

Spark saturates a TIMESTAMP at INT64 microseconds (`timestamp_micros(9223372036854775807)` is a value).
DuckDB reserves INT64_MAX and -INT64_MAX for `infinity` and `-infinity` (`timestamp_base_t::infinity` /
`ninfinity`, `src/include/duckdb/common/types/timestamp_base.hpp`), so the extreme instant prints as `infinity`.
Built-in kernels branch on `Timestamp::IsFinite` (`epoch_us(infinity)` is NULL), and the Python client returns
`datetime(9999, 12, 31, 23, 59, 59, 999999)` for it.

Audit note (engine expert): the two cases at INT64_MAX under `America/Los_Angeles` (`types__c1_casts.sql` 1027 and
1028) do not need this draft. Their wall clock is finite, and a dialect kernel that saturates in int64 and applies
the offset itself would give Spark's value (signoff.md). The dialect's session wall clock (TIMESTAMP shown in the session zone) also overflows
when a zone west of UTC moves INT64_MIN further down.

> **Draft: an option to treat the TIMESTAMP infinity sentinels as ordinary values.** This would be for dialects
> whose timestamps are plain INT64 microseconds. The wall-clock overflow is the dialect's and stays local.
## U17 `duckdb-lateral-alias-before-outer-reference`: an outer reference shadowed by a lateral column alias

Spark resolves a name in a LATERAL subquery as a column of its own FROM, then as an outer reference, and only then as
a lateral column alias of its own select list (Spark 3.5.10 corpus `join-lateral.sql` case 39:
`SELECT * FROM t1, LATERAL (SELECT * FROM (SELECT c1 + 1 AS c1), LATERAL (SELECT c1))`, where the innermost `c1`
in `SELECT c1 + 1 AS c1` is `t1.c1`). DuckDB v2.0.1 binds an unresolved name by trying the lateral alias first
(`src/planner/binder/expression/bind_columnref_expression.cpp`, `TryResolveAliasReference` before
`BindInEnclosingScope`; `select_binder.cpp` raises "cannot be referenced before it is defined"), and has no setting
for the order (DuckDB engine expert). A dialect cannot qualify the name at parse time: only the binder knows which
outer relation, possibly a view, has the column.

**Audit correction (Spark expert and engine expert, live 3.5.10).** The order stated above is backwards:

- Spark resolves a lateral column alias *before* an outer reference (`Analyzer.scala:1672-1677`, "Lateral column
  alias has higher priority than outer reference"). `LATERAL (SELECT 5 AS c1, c1 + 1 AS x)` gives 6.
- What decides case 39 is that a select item's own alias, or a later one, is not visible to it
  (`ColumnResolutionHelper.scala:312-324`). So `c1` in `c1 + 1 AS c1` falls back to the outer `t1.c1`.
- DuckDB's `SelectBinder::TryResolveAliasReference` *throws* for an alias at or after the current item
  (`alias_index >= bound_column_count`), instead of returning false and letting `BindInEnclosingScope` try.
- The dialect can work around it by renaming the alias and binding again from its `OnPlanningError` hook (4 to 6
  hours; signoff.md).

> **Draft (narrowed): `TryResolveAliasReference` returns false for a self or forward alias reference.** An alias
> that is not yet defined would then fall through to `BindInEnclosingScope` (an outer reference), and the binder
> would raise only when nothing else resolves the name.

## U18 `strict-double-quoted-relation`: client-generated statements go through the dialect

With `spark.sql.ansi.doubleQuotedIdentifiers` off, Spark's lexer reads `"t"` as a string, so `SELECT 1 FROM "t"` is
PARSE_SYNTAX_ERROR (Spark expert, live 3.5.10). spark_strict cannot raise it after FROM / JOIN / INTO / TABLE:
DuckDB's own clients build SQL text with double-quoted names (the Python relation API's `"unnamed_relation_..."`,
Arrow scans' `"arrow_object_..."`, `"__duckdb_source_..."`) and parse it with the connection's current dialect, so
the dialect cannot tell a user's `FROM "t"` from a replacement scan the client generated.

**Audit correction (PEG parser expert, from DuckDB's query log on stock 2.0.1).** The generated names cited above
are already exempt by prefix. The real problem is the pure-Python relation layer of duckdb-python 2.0.1
(`duckdb/_relation.py`, `quote()`), which double-quotes the names the *user* chose:

| call | generated SQL |
|---|---|
| `con.table("t")` | `SELECT * FROM "t"` |
| `set_alias("zz")` | `... AS "zz"` |
| a join | `JOIN "t" AS "t"` |
| `from_df(df)` | `... AS "df_<hash>"` |
| `insert_into`, `create`, `update` | the table name, quoted |

No hook can tell these from typed SQL. Checked on the built extension in the audit: in `spark_strict`, `set_alias`,
`join` and `from_df` fail with PARSE_SYNTAX_ERROR today (signoff.md, new finding). The fix belongs to duckdb-python,
not DuckDB: its `_bind` already accepts a pre-parsed statement.

> **Draft (duckdb-python): parse client-generated SQL with the default dialect, or pass it pre-parsed.** The Python client (and other clients
> that build SQL text) could parse what they generate with DuckDB's default grammar, or pass a flag the dialect's
> tokenizer can read, so that a dialect's quoting rules apply to user SQL only.

## U19 `strict-routine-before-relation`: check function names in the analyzer's order

Spark's `LookupFunctions` checks the function names of a query block before its relations resolve, but not inside
its subqueries, which it analyzes only once the enclosing relations resolve; so an unknown function in a subquery of
a query over a missing table is TABLE_OR_VIEW_NOT_FOUND (Spark expert, live 3.5.10). DuckDB has no hook between
binding a query node's FROM clause and its expressions, so spark_strict checks Spark function names while the
statement is parsed, before any relation is looked up.

> ~~Draft: a binder callback per query node.~~ **Withdrawn (phase 8 audit, engine expert).** The premise is wrong.
> `Binder::BindNode(SelectNode &)` already binds `from_table` before any expression, and an expression subquery
> binds with its expression, after the outer FROM. spark_strict can defer the check of a name found inside an
> expression subquery to a marker function whose bind raises UNRESOLVED_ROUTINE (8 to 12 hours; signoff.md).

## U20 `table-argument`: a table passed to a function as its rows

Spark 3.5 parses `TABLE(t)` as a function argument and passes the table's rows as a struct of its columns
(`range(TABLE(t))` is UNEXPECTED_INPUT_TYPE, `explode(collection => TABLE(v))` DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE:
Spark expert, live 3.5.10). DuckDB's grammar has no table argument for a function.

> ~~Draft: `TABLE(t)` / `TABLE(query)` as a table-function argument.~~ **Withdrawn (phase 8 audit, PEG parser
> expert).** It is not an upstream blocker for these cases. The dialect can add Spark's `TABLE id | TABLE(id) |
> TABLE(query)` alternatives to `TableFunctionArguments` and raise Spark's errors from the pre-bind pass (3 to 4
> hours; signoff.md). `TABLE` is a reserved word, so the new alternative shadows nothing.

## U21 `strict-unbound-parameters`: a statement executed without its parameters

`SELECT ?` and `SELECT :p` run without arguments are UNBOUND_SQL_PARAMETER in Spark's analyzer (Spark expert, live
3.5.10). DuckDB's client API binds prepared-statement parameters and reports the missing values at execution,
without a hook a dialect could classify the error in; `:name` is not DuckDB parameter syntax.

Audit (both experts):

- `:name` is dialect work. The tokenizer can rewrite `:p` at the start of an expression to DuckDB's `$p` (1 to 2
  hours). A DuckDB `SET VARIABLE p` would then satisfy it, through `AllowsUserVariableFallback`.
- The missing-values error comes from `PreparedStatement::VerifyParameters` (`MissingValuesException`,
  `prepared_statement.hpp`). `ClientContext::SubmitStatementInternal` calls it before binding, so neither the
  pre-bind pass nor `OnPlanningError` sees the error.
- The experts disagree on whether the extension can still reclassify it. The engine expert reads
  `ClientContextState::QueryEnd(ClientContext &, optional_ptr<ErrorData>)` as receiving a mutable pointer to the
  result's error; that holds in v2.0.1's source but is not a documented contract. The PEG parser expert finds no
  hook. A prototype decides it (signoff.md).
- **Resolved in the dialect (phase 3).** The prototype worked: in spark_strict, `QueryEnd` replaces the
  missing-values error with UNBOUND_SQL_PARAMETER for `execute()`, the CLI and prepared statements run without values.
  The Python relation API (`con.sql('SELECT ?')`) checks the values while it binds the relation, before any query
  starts, and still shows DuckDB's message. No upstream change is needed for these cases.

> **Draft (reduced): a documented contract under which a ClientContextState may rewrite a statement's error**, or an
> error class for a prepared statement executed with missing parameters.

## U22 `relation-api-generated-sql`: the relation API parses its generated SQL with the dialect (U7 family)

DuckDB's Python relation API builds SQL text for chained relations (`set_alias`, `select`, `join`, `from_df`):
`WITH "__duckdb_s0" AS NOT MATERIALIZED (...) SELECT * FROM "__duckdb_s0" AS "x"`, `"__duckdb_source_..." AS
"df_<hash>"`. It parses that text with the connection's current dialect. With
`spark.sql.ansi.doubleQuotedIdentifiers` off, spark_strict reads `"x"` as a string (PARSE_SYNTAX_ERROR, live
3.5.10), so every chained relation failed under spark_strict. The dialect now recognises a statement that names a
relation DuckDB generates (exactly `"__duckdb_s<n>"`, `"__duckdb_in<n>"` or `"__duckdb_source_..."`) and reads its
double-quoted texts as identifiers (D9 option (a); `test/relation_api_check.py` covers set_alias + select, join of
aliased relations and from_df). The trade-off: user SQL that names one of those relations loses the string reading.
U18 is the general form (every client-generated statement); this draft is the relation API's case. The generated
SQL also goes through spark_strict's other Spark syntax rules, so `describe()` (`::` casts in its stubs),
`to_table()` (CREATE TABLE AS without USING) and `to_csv()` / `to_parquet()` (COPY) still fail under spark_strict
(expected failures in relation_api_check.py).

> **Draft: parse relation-API SQL with the default dialect, or build parsed nodes directly.** The relation API
> could parse the SQL it generates with DuckDB's default grammar (or skip text and construct the parsed
> statement), so a dialect's quoting rules apply to user SQL only and the dialect can drop the name match.

## U23 GROUP BY ALL in Spark compatibility mode leaves a stale group (nightly fuzz, night 1)

In `DialectCompatibilityMode::SPARK`, a dialect that does not reserve `ALL` hands DuckDB `GROUP BY ALL` as the lone
column reference `all`. `Binder::BindSelectNode` (`src/planner/binder/query_node/bind_select_node.cpp`) turns that into
`AggregateHandling::FORCE_AGGREGATES` when no binding is named `all`, and clears `group_expressions` and
`grouping_sets`. By then the group loop above it has already filled `bind_state.group_map` (and `unbound_groups`) with
the column `all`. Any later reference to `all` in the node (a select item, HAVING, ORDER BY, a correlated subquery) then
matches group 0 of the emptied list in `BaseSelectBinder::TryBindGroup`, and `BindGroup` raises the INTERNAL error
"Attempted to access index 0 within vector of size 0". DuckDB engine expert: one such run also invalidated the
database.

The dialect now makes the same decision before binding: it checks syntactically and in the catalog whether the
node's FROM clause has a column `all`. A FROM clause it cannot decide, such as a PIVOT whose columns depend on its
data, is still left to DuckDB.

> **Draft: run the Spark-mode GROUP BY ALL detection before the group loop** (the FROM clause is already bound at that
> point), or clear `group_map`, `group_alias_map` and `unbound_groups` together with the groups.

## U24 GROUPING SETS / ROLLUP / CUBE aggregate the finest groups, then combine their states (differential fuzz)

DuckDB plans a query with grouping sets as one hash aggregate over the union of the groups. It exports the
aggregate states (`EXPORT_STATE`) and computes each coarser set by combining the finer groups' states. Spark's
`Expand` instead duplicates every input row once per grouping set, so each set is aggregated straight from the rows.

For an exact aggregate the two agree. A DOUBLE sum does not: `avg(bi)` over BIGINT extremes sums the values as DOUBLE
in row order in Spark, where `9223372036854775807 + -9223372036854775808` cancels first. DuckDB's grand total adds the
per-group partial sums in hash order, so once a partial passes 2^53 it rounds differently, even with `threads=1`.
Seed 187007404 gives 11223344456.818182 in Spark and 11223344501.0 in the dialect. The dialect keeps Spark's
sequential rounding for a plain GROUP BY and lists this as a fuzz known difference.

> **Draft: an option to aggregate each grouping set from the input rows (Spark's Expand plan)** for aggregates whose
> combine is not exact, or a per-aggregate flag ("combine is not associative") that makes the planner do so.

## U25 `binary-string-invalid-utf8`: a string value that is not valid UTF-8

Spark's `UTF8String` is a byte array: `CAST(X'FF' AS STRING)` keeps the byte, `hex` of it is `FF`, two strings of
different malformed bytes compare unequal, and `EXCEPT` / `GROUP BY` / `DISTINCT` keep them apart. DuckDB's `VARCHAR`
must be valid UTF-8 (`Utf8Proc::Verify` on every string a cast or function produces), so the dialect's cast replaces
each malformed byte with U+FFFD, and different malformed inputs become equal strings (differential fuzz, seed
187007404: an `EXCEPT` over `CAST(binary AS STRING)`).

The dialect reads the original bytes where a function of the bytes takes the cast directly (`hex`, `length`,
`octet_length`, `bit_length`, `CAST(... AS BINARY)`). Everything else sees the replacement characters.

> **Draft: an opt-in VARCHAR flavour (or a type alias) that is a byte string with UTF-8 semantics where the bytes are
> valid**, skipping verification for values produced by an extension's cast, so that comparisons and hashing work on
> the bytes.

## U26 List memory is not under `memory_limit` (sequence / generate_series / range)

A list's child vector grows through `StandardVectorBuffer::ReserveInternal` (`src/common/vector/flat_vector.cpp`), which
allocates from `Allocator::DefaultAllocator()` rather than through the buffer manager; `generate_series` / `range`
(`extension/core_functions/scalar/list/range.cpp`) fill it via `list_writer.WriteList(length)`. With
`SET memory_limit='300MB'`, `len(range(0, 1e7))` peaks at 0.9 GB and a series of 1e8 timestamps at 7.0 GB
(engine review, phase 6). The only cap is `DConstants::MAX_VECTOR_SIZE` (128 GB) and the "Lists larger than 2^32
elements" check, so a large series is killed by the operating system instead of failing with an out-of-memory
error. Spark's array size limit is 2147483632 elements, far above what fits in memory at about 90 bytes each.
`TimestampRangeInfo::ListLength` also counts a timestamp series with one `Interval::Add` per element before it
allocates.

> **Draft: account list child allocations against `memory_limit`** (allocate through the buffer manager, or check a
> reservation against it when a list is reserved), so an oversized list raises DuckDB's out-of-memory error; and
> compute a timestamp series' length arithmetically when the step has no months.

## U27 An exported aggregate state is re-bound by name in schema `main` only

`BindExportedAggregate` (`src/function/scalar/system/aggregate_export.cpp:239`) looks the aggregate up as
`system.main.<name>`, and the state type records only the bare name (`EncodeStateParameters`: `function_name`). The
grouping sets optimizer (ROLLUP / CUBE cascade), partial aggregate pushdown and aggregate reuse all go through it for
an aggregate with a `get_state_type` callback. The dialect's `spark_sum` / `spark_avg` family therefore has to be
registered in `main` as well as in the `spark` schema (`RegisterInMain`, `src/spark_aggregates.cpp`), where the
default dialect can see it. Dropping the state export instead costs about 28% on a three-column ROLLUP (20M rows,
round 44 measurement).

> **Draft: record the aggregate's schema in the state type** (as `FunctionSerializer` already writes `schema_name`)
> and look it up there in `BindExportedAggregate`, falling back to `main` for states written before the change.

## Spark-side note (not a DuckDB draft): SimplifyCasts drops a lossy INT / LONG -> FLOAT rounding

Found by the differential fuzzer (2c seed 9004). Spark 3.5.10's `SimplifyCasts` (optimizer/expressions.scala:1067-1081,
from SPARK-37922) rewrites `Cast(Cast(e, t1), t2)` to `Cast(e, t2)` when both steps are up-casts by `Cast.canUpCast`.
`UpCastRule` ranks Int < Long < Float < Double, so `CAST(CAST(i AS FLOAT) AS DOUBLE)` (or an implicit DOUBLE coercion
around `CAST(hash(s) AS FLOAT)`) keeps the exact integer: 1470728161 instead of the FLOAT 1470728192. It is
plan-dependent: `ConvertToLocalRelation` and `ConstantFolding` run first, so a projection over an inline VALUES table or
a literal keeps the FLOAT rounding. The dialect keeps the rounding everywhere and lists the rest as fuzz known
differences (`test/fuzz/known_differences.toml`, the two SimplifyCasts entries). A Spark JIRA would ask for
`isWiderCast` to exclude the lossy integral -> FLOAT / LONG -> DOUBLE steps; none was found (issues.apache.org was not
reachable from this session).

## Spark-side note (not a DuckDB draft): TRY_CAST(DATE AS TIMESTAMP) is NULL but declared non-nullable

Found by the differential fuzzer (D6b, seed 9021). In Spark 3.5.10, `Cast.nullable` is false for DATE -> TIMESTAMP and
DATE -> TIMESTAMP_NTZ, because `Cast.canNullSafeCast` treats those casts as safe. But a day whose midnight's
microseconds pass a LONG (beyond about 106751991 days from the epoch, for example `date_from_unix_date(-1097262572)`)
makes `DateTimeUtils.daysToMicros` overflow (`Math.multiplyExact`):
- `CAST` raises an unclassified `java.lang.ArithmeticException: long overflow`, with or without ANSI. The dialect now
  raises it too (`test/cases/date_timestamp_overflow.sql`).
- `TRY_CAST` returns NULL, yet the optimizer still trusts the non-nullable declaration:
  - `count(try_cast(d AS TIMESTAMP))` counts the row (it becomes `count(1)`);
  - a constant `try_cast(...) IS NULL` folds to false;
  - over a column, `IS NULL` is true.

The dialect returns and tests the NULL consistently. The fuzzer entry is in `test/fuzz/known_differences.toml`. A Spark
JIRA would ask for `Cast.nullable` (or `canNullSafeCast`) to return true for DATE -> TIMESTAMP in try mode, or for the
cast to saturate. This was not filed.

## Fixed in the dialect, no upstream change needed

- `duckdb-empty-struct-type` (`STRUCT<>`): DuckDB has an empty STRUCT type at run time (`SELECT {}`;
  `BindStructType` takes zero fields), and a table can store it. Only Spark's syntax failed to parse, because the
  tokenizer reads `<>` as a single token. After `STRUCT`, where a type ends (before `)`, `,`, `>`, `NOT`,
  `COMMENT` or the end), the dialect tokenizer now splits `<>` into `<` `>`, so the struct type rule matches an
  empty field list. A column named `struct` compared with something keeps the operator.
