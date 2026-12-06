# Playbook: extending DuckDB's PEG parser to another SQL dialect

Synthesis of [source-architecture.md](./source-architecture.md) (what the code does), [history-and-opinions.md](./history-and-opinions.md)
(who decided what and why) and the lessons of this repository's Spark dialect (`src/spark_*.cpp`). Every rule below is
tagged with where its weight comes from:

- **[D]** Daniël ten Wolde's own PRs, commits or the parser README conventions his work follows (highest weight).
- **[M]** DuckDB core maintainers (Mark Raasveldt, Hannes Mühleisen, Laurens Kuiper, Tishj, Pedro Holanda, Max Gabrielsson,
  Carlo Piovesan, Jelte Fennema-Nio).
- **[C]** Other contributors, community extensions, and this repository's experience.
- **[S]** Verified in source (`duckdb/duckdb` `main` @ `94a1663a4d`, and `v2.0.0` where stated). Source facts beat opinions.

Where a maintainer later corrected one of Daniël's choices and he accepted it (e.g. packrat rule pruning, #26024), the
current state of `main` is the position to follow.

---

## 1. Choose the least powerful mechanism that works

| Need | Mechanism | Why |
|---|---|---|
| Syntax that is plainly good DuckDB SQL (a missing Postgres form, a bug) | **Upstream PR** to `src/parser/peg/grammar/*.gram` + `make parser-grammar` | Generated transforms, FIRST sets, labels, tests in the full sqllogictest suite. [D] keeps the generated/hand-written split strict. |
| New syntax layered on DuckDB SQL (pipe syntax, SQL/PGQ, a `SWITCH`-style sugar) | **`GrammarExtension`** returning `vector<GrammarChange>` | Composable, opt-in via `SET active_grammar_extensions`, compiled with FIRST sets and validation. [M] Tishj: opt-in *because* ordered choice makes extensions conflict. `duckpgq` uses this. [C] |
| A different dialect: other tokenizer rules, keyword policy, string/identifier matchers, `dialect_compatibility_mode` | **`DialectExtension`** selected with `SET current_dialect` | Only mechanism that can swap tokenizer, keyword helper, matcher factory and replace built-in terminals. [S] |
| A language that is not SQL-shaped (PRQL-like) | `ParserExtension::parser_override` | Bypasses PEG entirely; you own the whole parser. [D] #21761: overrides try in turn and store the error instead of throwing. |

Facts that drive the choice [S]:

- With `current_dialect` set, **all grammar extensions are ignored** for the session (`src/main/parser_context.cpp`
  `CompiledGrammar::Get`). A dialect cannot be combined with `pipe_query_syntax` or `duckpgq`.
- `DialectExtension::GetCompiledGrammar` (`src/parser/peg/dialect_extension.cpp`) skips `ValidateParsedGrammarRoots`,
  `ComputeFirstSets` and `InitializeListChains` (all done by `CompiledGrammar::Create`). A dialect grammar therefore has
  **no FIRST/SECOND-set pruning and no list chains**: correct but measurably slower, and a dangling rule reference only
  fails when reached. Neither step is virtual, so a dialect cannot add them back. This is an upstream gap worth an issue
  or PR (in the style of [D]'s perf series) rather than a local hack.
- A dialect's grammar is compiled **once per `DialectExtension` object and cached forever**. Anything that must vary at
  runtime (strict vs lenient, ANSI on/off) is either a separate registered dialect (this repo: `spark` and
  `spark_strict`) or a runtime check in transforms/functions — never a branch inside `ApplyGrammarChanges` that reads
  a setting. `GrammarChangesInput::context` is the *first* caller's context.
- There is no built-in `duckdb` dialect object: `duckdb_dialects()` is empty by default, and `RESET current_dialect`
  returns to the base grammar (the README sentence "the built-in dialect is `duckdb`" is inaccurate).

---

## 2. Splice into DuckDB's grammar; never fork it

**[C]+[S]** The maintainable pattern (this repo, `src/spark_grammar.cpp`):

1. Keep DuckDB's rule under a new name, then point the original name at a wrapper:
   `AddRule("DuckFunctionExpression <- <original body>", <original transform>)` then
   `ReplaceRule("FunctionExpression <- SparkFunctionHook", ...)` (or `PrependChoice` when you only add a form).
2. Prefer `PrependChoice` / `AddChoice` on **dispatching choice rules** (`Statement`, `SelectAtom`, `SelectStatementType`,
   `InnerTableRef`, `JoinOrPivot`, `SingleExpression`, `SpecialFunctionExpression`, `TypeVariations`) over `ReplaceRule`.
   These forward any *named* alternative to its own transform.
3. Never extend `LiteralExpression`, `LikeVariations`, `PrefixOperator`, `ColId`, `ColLabel` or `ConstantLiteral`
   with new alternatives: their finalizers switch on the alternative's name and throw on unknown ones. Hook
   `SingleExpression` / `TypeVariations` instead, or replace the transform.
4. Replace the expression ladder only when operator **precedence** genuinely differs (Spark: `||` at additive level,
   `^` is XOR, `div`, `<=>`). Then replace `Expression` with your own ladder, keep every level a single named rule
   (`x (op x)*`, no left recursion), and reuse DuckDB atoms beneath it.

`ReplaceRule` traps [S]: it **drops the rule's transform** unless you pass one, and resets collapsible,
suppress-suggestions and expression-depth flags. `SetTransformProcess` also resets `collapsible`. Symptom:
`No transform process found for rule 'X'` at transform time.

Rule-name and grammar-text traps [S]:

- Rule names are `[A-Za-z0-9]+` only — **no underscores** (`Spark_Cast <- …` fails with "expected a rule definition").
- A newline ends a rule unless the line *ends* with `/` or a bracket is open; a line *starting* with `/` breaks parsing.
- A literal matches exactly **one token**: `'GROUP BY'` never matches; write `'GROUP' 'BY'`.
- `List(D)` (trailing comma allowed) and `Parens(D)` are the only macros; one parameter each.
- Every alternative added to a dispatching choice must be a **named rule with a transform** returning the parent's type,
  otherwise `No transform process registered for rule ''`.

---

## 3. Ordered choice is the whole game

**[D]** (README, #29022): specific alternatives first — `YEAR TO MONTH` before `YEAR`. A PEG cannot be ambiguous, only
wrongly ordered.

- **Prepend keyword-led alternatives** to `SingleExpression`/`Statement` so they win before the identifier/function
  alternatives. A new word literal that is not in a keyword list tokenizes as an `IDENTIFIER`; only order makes your rule
  win (the dialect demo *prepends* `DialectDemoExpression`; without the dialect, `SELECT DIALECT_DEMO` is a *Binder*
  error, i.e. a column reference).
- **Don't create alternatives that share a long prefix** and fail late. [D] #29022: "a lot of alternatives start with an
  identifier or a keyword that is also an identifier … enters the alternative … and fails one token later. This is where
  most of the remaining wasted work in the matcher was." Factor the shared prefix into one rule and branch after it.
- Exponential cases still exist when several alternatives re-parse the same nested rule at the same position
  (#26669, open). Packrat covers only the rules that are actually re-entered (`Expression`, `TableRef`,
  `SelectParens`, …). If your rules nest, make them reach those memoized rules, or memoize your own (§7).
- Unknown operator tokens already parse as generic infix/prefix operators. A separator-like operator (`|>`) can be
  swallowed by the expression ladder unless the following word is reserved — this is why the pipe demo reserves
  `EXTEND`/`AGGREGATE`.

---

## 4. Restrict with keyword categories, not lookahead

**[D]** README: "Negative lookahead is parsed but currently ignored by the matcher … Restrict which keywords a rule
accepts through the keyword lists and identifier matchers instead." [S] `!A B` *consumes* `A` (`peg_parser.cpp` FIXME).
`&A` is rejected. Regex atoms throw when compiled — use terminal rule overrides.

- Keyword categories are rebuilt at runtime from the grammar's `ReservedKeyword`, `UnreservedKeyword`,
  `ColumnNameKeyword`, `TypeFuncKeyword`, `TypeNameKeyword` and `BareLabelKeyword` rules [S]. To reserve a word:
  remove it from `UnreservedKeyword` **and** `BareLabelKeyword`, add it to `ReservedKeyword`.
- **[D]** Bare labels follow Postgres' `bare_label_keyword`: a word that can trail an expression or type (interval units,
  `FILTER`, `OVER`, `VARYING`, `EXCLUDE`) must *not* be a bare label, so `SELECT d + 1 day` is an error instead of an
  alias. Apply the same test to every new dialect keyword.
- A dialect can supply its own `PEGKeywordHelper` (`CreateKeywordHelper`). Generate the keyword list from the reference
  engine when one exists (this repo: `src/include/spark_keywords.hpp` from Spark's `sql_keywords()`) [C].
- Dialect-blind helpers [S]: `Parser::Tokenize`, `Parser::IsKeyword`, `duckdb_keywords()`, `KeywordHelper::RequiresQuotes`
  (AST `ToString()` quoting) and `FormatSQL` always use the static DuckDB keyword helper. Don't rely on them for
  dialect keywords; test `ToString()` round-trips separately.

---

## 5. Tokenizer: hooks first, full replacement only with offset preservation

Hooks on `Tokenizer` [S]: `BackslashEscapesStringLiterals()`, `IsQuotedIdentifierDelimiter(char)` (default `"` and
`` ` ``; open == close byte), `PushOperatorToken(...)`, `HandleLastToken(...)`, and virtual `TokenizeInput` (full
replacement). Not hookable: comments (`--`, nested `/* */`), `E''/N''/X''/B''` prefixes, dollar quoting, number
syntax.

| Dialect feature | Route |
|---|---|
| Backtick identifiers | Built in since #26519 [M] |
| `\` escapes in all strings | `BackslashEscapesStringLiterals()` only changes where the string *ends*; decode in a replacement `StringLiteral` terminal (dialect `CreateMatcherFactory`) |
| Double-quoted **strings** (Spark, MySQL) | Replace `TokenizeInput`, or pre-scan and mask (below) |
| `[bracket]` identifiers (T-SQL) | Impossible via the hook (`[` is an operator byte); replace `TokenizeInput` **and** every identifier terminal (`IdentifierMatcher::IsQuoteDelimiter` hard-codes `"`/`` ` ``) |
| `#` / `//` comments (MySQL) | Replace `TokenizeInput` (`#` is an operator used by `#1` positional refs) |
| Numeric suffixes `10L`, `1.5BD`, hex `0x1F` | Grammar `NumberLiteral 'L'` is whitespace-insensitive (`10 L` matches too); use a terminal matcher that checks adjacency `token.offset + token.length == next.offset`, or a token rewrite |
| Operator splitting (`>>=`) | `PushOperatorToken` with multiple `behavior.PushToken(...)` |

**[C]** This repo's proven full-replacement strategy (`src/spark_tokenizer.cpp`): pre-scan dialect lexemes
(raw/hex/double-quoted strings, backslash escapes, adjacent-literal concatenation, nested comments), **mask each with a
same-length DuckDB-valid lexeme** so the base tokenizer keeps byte offsets, run the base tokenizer, then substitute
canonical token text. Error positions, autocomplete and `statement->query` slicing keep working. Token rewrites
(`SORT BY`, `LEFT SEMI`, `10L`) are acceptable for local sugar but are the most fragile code in the extension: bounds-check
every lookahead and fuzz truncated input (commits `e4e1c74`, `96140c2`, `c44569b`).

Other tokenizer facts [S]: `ParseIterator` tokenizes a multi-statement string **once**, so a tokenizer selected by
`SET current_dialect` mid-string does not apply to the rest of that string. Unterminated string/identifier/comment
errors come from `ParserTokenizerBehavior`; autocomplete/highlight behaviours tolerate them.

---

## 6. Transforms: small, typed, iterative, and produce ordinary DuckDB AST

- Runtime-added rules get **no generated code** [S]: write `arena_ptr<TransformProcess>` factories with
  `transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, Fn)` and return
  `transformer.MakeResult<T>(...)` where `T` is the type the parent rule expects (`unique_ptr<ParsedExpression>`,
  `unique_ptr<SelectStatement>`, `unique_ptr<TableRef>`, `unique_ptr<SQLStatement>`, `LogicalType`, …; table in
  source-architecture §3.8). New result types need `DUCKDB_REGISTER_TRANSFORM_RESULT_TYPE`.
- Unpack raw parse results: `ListParseResult` (sequence), `ChoiceParseResult` (`GetResult()`), `OptionalParseResult`
  (`HasResult()`), `RepeatParseResult`, `IdentifierParseResult`, `StringLiteralParseResult`, `NumberParseResult`,
  `KeywordParseResult`, `OperatorParseResult`. `ExtractParseResultsFromList` / `ExtractResultFromParens` unwrap the
  `List`/`Parens` macros. On `v2.0.0` and `v2.0.1` pass only rule-bearing nodes to `Transform`/`PushChild`; `main` unwraps wrappers.
- **Depth.** Built-in matching and transforms use explicit heap stacks ([D] #25204: "we ran out of stack space earlier
  than we used to … we therefore need an implementation where we can manage the stack ourselves"). Your recursive
  hand-written transforms do not. Prefer pushing children as transform steps (source-architecture §5.4.3); if you
  recurse, count depth and enforce `max_expression_depth`. This repo needed a 1 000-level guard after fuzzing found
  stack overflows (`48794e4`, `45cd08f`) [C].
- **[D]** Keep the parser/transformer syntactic. #21709: "I couldn't figure out a way to keep this strictly to the
  transformer without making it much more complex unfortunately" — an exception he flagged, not a pattern. Translate
  syntax into plain DuckDB `ParsedExpression`/`TableRef` trees as early as possible and put dialect *semantics* in
  functions, macros, casts and binder settings (`dialect_compatibility_mode`). [C] This repo routes semantics through a
  dialect-owned `spark` schema that is the dialect's default schema but not on DuckDB's search path, so plain DuckDB SQL
  never resolves Spark functions.
- Grammar-extension transforms can read the query text on `main` ([M] #28377) — use it to preserve literal spelling
  rather than re-printing.

---

## 7. Performance: measure, then target

**[D]** style: every parser change is justified with numbers from `benchmark/micro/parser.cpp` (#25617), comparing
branches built from the same worktree, interleaved, median of rounds ([M] #26037 methodology). Report trade-offs
honestly — #25204 accepted ~3x matcher slowdown for bounded stack ("not great, not terrible") and then clawed it back.

- **Packrat is targeted, not blanket.** [D] #23646 introduced it for high-impact rules (pathological case 108 s → 0.01 s).
  [M] #26024 cut 22 → 6 memoized rules because rules reachable one way at a token never hit; Daniël accepted. Memoize a
  rule only when *more than one alternative can re-enter it at the same token*. A dialect can memoize its own rules
  with a `MatcherFactory` subclass calling `AddPackratMemoizedRule` before `CreateRootMatcher`.
- Slow patterns [S]: alternatives re-parsing the same leading rule, `Expression`-led alternatives before cheap
  keyword-led ones, repetition over nullable rules, early catch-alls, opaque custom matchers in hot paths (no FIRST set
  unless they provide one), and using a dialect where a grammar extension suffices (§1).
- Parse arenas count against `memory_limit` on `main` ([M] #29032). Syntax-error hints re-parse several times, so error
  paths are slower than success paths.
- Benchmark your dialect against the base grammar on the same queries (TPC-H/TPC-DS text, deep nesting, long
  `UNION`/CTE chains, many parentheses) to see the FIRST-set loss from §1.

---

## 8. Errors and tooling

- [M] Error quality is a first-class concern (#20953, #27387, #24878 always quote identifiers). On `main`,
  `MatcherFactory::LabelRule` attaches labels so expected-token lists read well; extension rules have none by default
  and long expected lists (> 8) collapse to nothing.
- Don't leak rewritten internals (`spark.add(...)`) into user-facing errors where you can avoid it; at least track it [C].
- Autocomplete, `check_peg_parser`, `sql_tokenize` and the shell's completeness check use the session grammar, so a
  dialect gets them for free — and must not break them. `format_sql` and `duckdb_keywords()` stay DuckDB-only [S].
- `SELECT * FROM check_peg_parser('…')` (autocomplete extension) is a fast recognise-only check for grammar work.

---

## 9. Testing: the whole suite, isolation, a reference engine, and fuzzing

- **[D]+[M]** Run *everything*, not a subset. The PEG migration ran the full sqllogictest suite in strict PEG mode in CI
  (#21590), fixed what broke (#21709), then **deleted** the skip lists and test configs instead of keeping exceptions
  (`6bf61c5be7`, `e49f865f4b`). Aim for zero opt-outs.
- **Isolation invariant**: loading the extension and leaving the dialect must not change DuckDB results. Run DuckDB's own
  `test/sql` with the extension loaded and `current_dialect` unset (this repo's `scripts/check_duckdb_leaks.py`) [C].
- **sqllogictest shape** for a dialect: `require <ext>` or `LOAD`, assert `duckdb_dialects()` lists it,
  `SET current_dialect = '<name>'`, positive and `statement error` cases, then `RESET current_dialect` and assert the
  dialect syntax is gone (mirror `test/extension/test_loadable_dialect_extension.test`). Match error text by prefix or
  `<REGEX>` — `main` adds hint lines.
- **Differential tests** against the real engine where possible (this repo: golden files from Spark 3.5) for rows, types,
  column names and error phase [C].
- **Fuzz** the tokenizer and transforms: mutation fuzzing of valid SQL, truncated statements, unterminated quotes, deep
  nesting, ASan/UBSan builds, with resource limits on the harness itself [C]. Upstream fixes duckdb-fuzzer reports against the parser promptly (e.g. #21987, #22808, and #23646 closed a fuzzer issue) [M]/[D].

---

## 10. Version discipline

This repository pins DuckDB `v2.0.1` (`DUCKDB_VERSION` in `.github/workflows/ci.yml`). API differences that bite
(source-architecture §12): `PEGRuleId`/`GetRule(PEGRuleId)` and list chains arrive in `v2.0.1`; `ParseResult::offset`
became `GetOffset()`; wrapper-node unwrapping, `duckdb_grammar_changes()`, `default_grammar_extensions`, `LabelRule`
hints and arena memory accounting are `main` only. `v2.0.1` is **not** an ancestor of `main`. Always read code at the
tag the extension builds against: `git -C /tmp/duckdb-peg show v2.0.1:<path>`.

---

## 11. Dialect cheat-sheet (starting points, verify per dialect)

| Dialect | Tokenizer | Grammar | Semantics / other |
|---|---|---|---|
| Spark / Hive (done here) | `"..."` strings, `\` escapes, `r'..'`, `X'..'`, typed number suffixes, backticks | own expression ladder; `LATERAL VIEW`, `SORT/CLUSTER/DISTRIBUTE BY`, `LEFT SEMI/ANTI`, `ARRAY<>`/`MAP<>`/`STRUCT<>` types, `INSERT OVERWRITE` | `DialectCompatibilityMode::SPARK`, functions in a dialect schema, `spark_strict` as a separate dialect |
| MySQL / MariaDB | `#` comments, `"..."` strings (unless `ANSI_QUOTES`), `\` escapes, `0x..`/`b'..'` | `LIMIT off, n`, `:=`, `ON DUPLICATE KEY UPDATE`, `REPLACE INTO`, `DIV`/`MOD`/`XOR`, `STRAIGHT_JOIN` | case-insensitive collation defaults, integer division rules |
| T-SQL | `[ident]` (needs full tokenizer + identifier terminals), `N'..'`, `@var`, `GO` batch separator | `TOP n [PERCENT]`, `CROSS/OUTER APPLY` (map to `LATERAL`), `SELECT … INTO`, `IIF` | `+` string concatenation needs type-aware rewrite in the binder/function layer |
| BigQuery | backticked dotted paths `` `proj.ds.t` `` as one identifier, `r''`, `b''`, triple-quoted strings | `SELECT AS STRUCT/VALUE`, `EXCEPT/REPLACE` (exists), `QUALIFY` (exists), `UNNEST … WITH OFFSET`, pipe syntax (use the grammar demo, not a dialect) | `SAFE.` function prefix, `SAFE_CAST` |
| Snowflake | `$1` positional column refs, `$$` strings (exist) | `col:path.to[0]` semi-structured access, `LATERAL FLATTEN`, `QUALIFY`/`::` (exist), `CONNECT BY` | `VARIANT` semantics |
| PostgreSQL | DuckDB's grammar descends from it; few changes | mostly already accepted | binder/function semantics |
| Oracle | `q'[..]'` strings | `(+)` outer joins, `CONNECT BY`, `ROWNUM`, `DUAL` | `''` is NULL — semantic, not syntactic |

Rule of thumb [D]-weighted: if most of a dialect is grammar *additions*, ship a `GrammarExtension`; reach for
`DialectExtension` only when the lexer, keyword set or precedence must change, and then change as little of the base
grammar as possible.
