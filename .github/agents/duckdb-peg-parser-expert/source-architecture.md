# DuckDB PEG parser — source-verified architecture & extension-author reference

**Checkout:** `duckdb/duckdb` `main` @ `94a1663a4d` (2026-11-23).
**Tags compared:** `v2.0.0` (`d54cbbe3df`, 2026-10-20, an ancestor of `main`) and `v2.0.1` (`8d78114e90`, 2026-11-19, on the
`v2.0` maintenance branch, **not** an ancestor of `main` — it carries a partial backport). Everything below describes
`main` unless a section says otherwise; §12 lists the version differences that matter for extension authors.
This repository builds against **`v2.0.1`** (`DUCKDB_VERSION` in `.github/workflows/ci.yml`): check §12 before applying a
`main` citation to it.

All paths are relative to the repository root. `file:line` citations refer to `main`. Short excerpts are quoted
verbatim; longer code is abridged with `…`.

---

## 0. Ten facts to know before writing a dialect

1. PEG is the **only** SQL parser (no `libpg_query` in `v2.0.0` or `main`): *tokenizer → PEG matcher → parse-result
   tree → transformer → `SQLStatement`*.
2. The `.gram`/`.list` sources are inlined into a byte array at build time, **re-parsed at runtime** into a mutable
   `ParsedGrammar`, edited by extensions, and compiled into an immutable shared `CompiledGrammar` (matchers + keyword
   helper + tokenizer).
3. Two mechanisms: **`GrammarExtension`** (named `GrammarChange` lists, stacked via `SET active_grammar_extensions`) and
   **`DialectExtension`** (`SET current_dialect`; can also swap tokenizer, keyword helper, matcher factory). **With a
   dialect selected, grammar extensions are ignored** (`src/main/parser_context.cpp:44-51`).
4. Runtime rules get no generated code: transforms are hand-written against raw `ParseResult` nodes and must return the
   C++ type the dispatching parent rule expects.
5. `!x` is parsed and dropped; regexes are parsed but throw if compiled.
6. Rule names are `[A-Za-z0-9]` only; a newline ends a rule unless the line ends in `/` or a bracket is open.
7. Keyword categories are derived from the grammar's `ReservedKeyword`/`UnreservedKeyword`/`ColumnNameKeyword`/
   `TypeFuncKeyword`/`TypeNameKeyword`/`BareLabelKeyword` rules — edit those to change reserved-ness.
8. Dialect grammars are compiled once per object, cached forever, and **without FIRST sets, list chains or reference
   validation** (§5.6.1).
9. Packrat covers 9 built-in rules; parse arenas count against `memory_limit` (`main`); `max_expression_depth` is
   enforced through per-rule depth weights.
10. Hard-coded assumptions leak into dialects: `"`/`` ` `` quoting in `IdentifierMatcher`, the `TopLevelStatement`
    shape, and the static `DuckDBKeywordHelper` used by tokenize/keyword-list/quoting/formatting helpers (§9).

---

## 1. Source map

| Area | Files (`src/include/duckdb/parser/peg/` abbreviated `inc/`) |
|---|---|
| Grammar | `src/parser/peg/grammar/statements/*.gram` (42 files), `grammar/keywords/*.list` (6); generated `inc/inlined_grammar.{gram,hpp}`, `src/parser/peg/keyword_map.cpp` |
| Grammar text → AST | `src/parser/peg/peg_parser.cpp`, `inc/peg_parser.hpp` (`PEGExpression`, `PEGRule`, `PEGParser`) |
| Mutable grammar | `src/parser/peg/parsed_grammar.cpp`, `inc/parsed_grammar.hpp` (`ParsedGrammar`, `CompiledGrammarRule`, `ExpressionDepthKind`) |
| Compile & cache | `src/parser/peg/compiled_grammar.cpp`, `inc/compiled_grammar.hpp` (`CompiledGrammar`, `ParserCache`), `src/main/parser_context.cpp` |
| Matchers | `src/parser/peg/{matcher,matcher_stack,matcher_process,matcher_first_set,matcher_factory,parser_packrat,operator_matcher}.cpp`, `inc/matcher*.hpp`, `inc/matcher/*.hpp` |
| Keywords | `src/parser/peg/keyword_helper/*.cpp`, `inc/{keyword_helper,keyword_categories,literal_info,grammar_literal_table}.hpp` |
| Tokenizer | `src/parser/peg/tokenizer/*.cpp`, `inc/tokenizer/*.hpp`, `src/include/duckdb/parser/token_iterator.hpp`, `inc/matcher_token.hpp` |
| Transformer | `src/parser/peg/transformer/*.cpp` (generated `transform_generated_trampoline.cpp`, `peg_transformer*.cpp`, `transform_frame_plan.cpp`, hand-written `transform_*.cpp`), `inc/transformer/{peg_transformer,parse_result,transform_result}.hpp`, `inc/peg_rule_id.hpp` |
| Errors | `src/parser/peg/syntax_error.cpp` (`main` only) |
| Extension API | `src/include/duckdb/parser/{grammar_extension,grammar_change,parser_extension}.hpp`, `src/parser/peg/grammar_change.cpp`, `inc/dialect_extension.hpp`, `src/parser/peg/dialect_extension.cpp`, `passthrough_dialect.{hpp,cpp}` |
| Registry, settings, SQL functions | `src/main/extension_callback_manager.cpp`, `src/main/settings/custom_settings.cpp`, `src/common/settings.json`, `src/function/table/system/{duckdb_dialects,duckdb_grammar_extensions}.cpp` |
| Entry points | `src/parser/parser.cpp`, `src/main/parse_iterator.cpp`, `src/main/client_context.cpp:1475` |
| Tooling | `src/parser/peg/autocomplete_core.cpp`, `sql_formatter.cpp`, `extension/autocomplete/` |
| Generators | `scripts/parser/*`, `Makefile:921-937` |
| Tests | `test/extension/loadable_{grammar,dialect}_extension_demo.cpp`, `test/extension/test_{loadable_*,add_grammar_extension}.test`, `test/api/test_{grammar_extension,dialect_extension,passthrough_dialect}.cpp`, `test/sql/peg_parser/**`, `test/sql/parser/peg_memory_limit.test`, `test/sql/table_function/duckdb_dialects.test` |

The built-in grammar has ~1236 rules (`PEGRuleId` constants before `BUILTIN_COUNT`).

---

## 2. End-to-end pipeline

### 2.1 Which grammar is used

`ClientContext::GetParserOptions()` (`src/main/client_context.cpp:1475`) fills `ParserOptions`
(`src/include/duckdb/parser/parser_options.hpp`): `identifier_case_mode` (from `preserve_identifier_case`),
`integer_division`, `regex_match_operator_semantics`, `max_expression_depth` (default 1000), `extensions` (the callback
manager), `parser_override_setting`, `context`, and `compiled_grammar = CompiledGrammar::Get(*this)`.

`CompiledGrammar::Get(ClientContext&)` (`src/main/parser_context.cpp:37`) picks, in priority order:

```cpp
if (client_config.connected_grammar) { return client_config.connected_grammar; }   // while CONNECT-ed
if (client_config.current_dialect) {                                                // SET current_dialect
    auto dialect_extension = callback_manager.GetDialectExtension(*client_config.current_dialect);
    …
    return dialect_extension->GetCompiledGrammar(context);
}
// otherwise: session active_grammar_extensions, else DBConfig default_grammar_extensions, else base grammar
```

For the grammar-extension branch it compares a per-session snapshot (`CachedSessionGrammar {grammar, registry_version,
selection}`) against `ExtensionCallbackManager::GrammarRegistryVersion()` and the current selection pointer, and
recomposes when either changed (e.g. a `LOAD` between two statements). `ComposeSessionGrammar` returns
`ParserCache::GetMatcher()` (base grammar) for an empty selection, else `ParserCache::GetMatcher(context, names)`.

`ParserOptions::Builtin()` (`src/parser/parser.cpp:29`) uses `CompiledGrammar::DefaultGrammar()` (a function-local
static compiled once per process).

### 2.2 `Parser::ParseQuery` → `ParseTopLevelStatement` → `TransformTopLevelStatement`

`Parser::ParseQuery` (`src/parser/parser.cpp:252`):

1. `NormalizeSQLString`: invalid UTF‑8 → `ParserException::SyntaxError("Invalid UTF-8 in query (…)")`; Unicode spaces
   (U+00A0, U+2000–200B, U+202F, U+205F, U+2060, U+3000, U+FEFF) become ASCII spaces of equal byte length.
2. **Parser override** (`ParserExtension::parser_override`): skipped under the default
   `allow_parser_override_extension = DEFAULT`; `FALLBACK` falls through to PEG on failure, `STRICT` rethrows extension
   errors. A successful override **bypasses PEG entirely**.
3. Tokenize once with `GetGrammar().GetTokenizer()` + `ParserTokenizerBehavior`, then loop `ParseTopLevelStatement`;
   slice each `statement->query` from the original text (leading comments belong to the following statement; the last
   statement runs to the end) and copy it into `CreateStatement::info->sql`.

`ParseIterator` (`src/main/parse_iterator.cpp:117-160`) does the same lazily with fresh `ParserOptions` per statement,
which is why `SET active_grammar_extensions = …; <new syntax>` works inside one string
(`test_loadable_grammar_extension.test`); it tokenizes the input **once** ("Tokenization is grammar-free", line 158;
see §9.17).

`Parser::ParseTopLevelStatement` (`parser.cpp:360`):

```cpp
try {
    stmt = PEGTransformerFactory::TransformTopLevelStatement(token_iterator, options, compiled_grammar, failure_index);
} catch (ParserException &) {
    // the statement matched but could not be transformed - an extension may still claim it
    token_iterator.SetPosition(statement_start);
    auto ext_stmt = TryParseExtensionStatement(token_iterator, query);
    if (!ext_stmt) { throw; }
    return ext_stmt;
}
if (!failure_index.IsValid()) { return stmt; }
auto ext_stmt = TryParseExtensionStatement(token_iterator, query);
if (ext_stmt) { return ext_stmt; }
throw PEGSyntaxError::Create(token_iterator, statement_start, failure_index.GetIndex(), compiled_grammar, options);
```

`TryParseExtensionStatement` (`parser.cpp:317`) offers the remaining tokens (`vector<SimpleToken>`) to each
`ParserExtension::parse_function`, which claims `consumed_tokens > 0` (→ `ExtensionStatement`), passes (0) or errors
(< 0). This legacy hook is orthogonal to grammar/dialect extensions.

`PEGTransformerFactory::TransformTopLevelStatement` (`peg_transformer_factory.cpp:52`) allocates the parse-result,
process and packrat arenas from `BufferAllocator::Get(*options.context)` (memory-limit aware; default allocator without
a context), runs `grammar.TopLevelStatementMatcher().MatchParseResult(state)` in `BUILD_PARSE_RESULT` mode, records
`failure_index = state.GetMaxTokenIndex()` on failure, frees process/packrat arenas, and then **hard-codes the
`TopLevelStatement` shape**:

```cpp
// TopLevelStatement <- Statement? (';'+ / EndOfInput)
auto &tls = match_result.GetParseResult()->Cast<ListParseResult>();
auto &stmt_opt = tls.Child<OptionalParseResult>(0);
…
auto &term_inner = tls.Child<ListParseResult>(1).Child<ChoiceParseResult>(0).GetResult();
if (term_inner.type != ParseResultType::END_OF_INPUT) { …Cast<RepeatParseResult>()… }
```

`Statement` is transformed by a fresh `PEGTransformer` over its own arena (`ExtractAndTransformStatement`: copies
`named_parameter_map`, wraps PIVOT enum extraction into a `MultiStatement`, sets `stmt_location`).
`OutOfMemoryException` is rethrown as `While parsing SQL: …`.

### 2.3 Tokenizer (summary; details §6)

`Tokenizer::TokenizeInput` (`base_tokenizer.cpp:294`) produces `MatcherToken {type, text, offset, length, token_class,
unterminated, preceded_by_newline, preceded_by_block_comment, literal info}`. Comments are dropped, `;` becomes a
`TERMINATOR` token, an `END_OF_INPUT` (or `END_OF_INPUT_AUTOCOMPLETE`) sentinel is appended, and each token's
`LiteralInfo {literal_id, category_flags}` from the grammar's `GrammarLiteralTable` is cached with the table's
`CacheId()` (re-looked-up lazily against another grammar). Words are `KEYWORD` iff they carry a keyword category,
else `IDENTIFIER`.

### 2.4 Matching

`common.gram`: `Program <- TopLevelStatement*` and `TopLevelStatement <- Statement? (';'+ / EndOfInput)`.
`CompiledGrammar` keeps `ProgramMatcher()` (autocomplete, `check_peg_parser`) and `TopLevelStatementMatcher()` (parser,
`Parser::IsQueryComplete`, error hints); both rules must exist (`ValidateParsedGrammarRoots`, `compiled_grammar.cpp:39`).
Statement boundaries are decided by the grammar, not the tokenizer — so `DemoBlockStatement <- 'BEGIN_DEMO_BLOCK'
(Statement ';')* 'END_DEMO_BLOCK'` (grammar demo) can contain semicolons.

**Matcher graph** (`MatcherFactory`, §5.6.3):

| `PEGExpression::Type` | Matcher |
|---|---|
| `LITERAL` | `KeywordMatcher` (one token, case-insensitive, shared per text) |
| `REFERENCE` | the referenced rule's `ListMatcher` (pre-registered empty so recursion resolves) or a macro parameter |
| `SEQUENCE` | `ListMatcher`; a rule's own matcher is a `ListMatcher` holding the sequence elements (or its single non-sequence element) |
| `CHOICE` | `ChoiceMatcher`, or `LiteralChoiceMatcher` (O(1) dispatch by literal id) when all alternatives are keyword literals (`matcher_factory.cpp:330`) |
| `OPTIONAL` / `REPEAT` / `OPTIONAL_REPEAT` | `OptionalMatcher` / `RepeatMatcher` / `OptionalMatcher(RepeatMatcher)` |
| `FUNCTION_CALL` | macro body expanded with the one argument (fresh matcher per call site) |
| `REGEX` | throws `InternalException("REGEX operator not supported in PEG grammar")` (`matcher_factory.cpp:104`) |

Terminal-overridden rules (§3.7) are pre-inserted and their bodies never built; only rules reachable from `Program`
are constructed (`CreateRootMatcher`, line 222, work-queue based).

**Execution** (`matcher_stack.cpp`) is non-recursive: structural matchers become frames on an arena-backed explicit
stack (`ListMatchFrame`, `ChoiceMatchFrame`, `OptionalMatchFrame`, `RepeatMatchFrame`), atomic matchers run inline
(`MatchAtomic`), custom matchers run as `OpaqueMatchFrame` driving their `MatchProcess`
(`Resume(optional<MatcherResult>) → MatchStep::Child | MatchStep::Complete`). Backtracking copies `MatchState`
(token position + shared `MatchContext`). `UpdateMaxTokenIndex()` records the furthest token reached (= error
position). `MatchContext` holds suggestions, the `ParseResultAllocator`, the process arena, `MatchMode`
(`BUILD_PARSE_RESULT`, or `RECOGNIZE_ONLY` for autocomplete/hints/`check_peg_parser`, where no nodes are allocated),
the identifier case mode and an optional packrat cache.

**Pruning.** `ComputeFirstSets` (`matcher_first_set.cpp:228`) computes per matcher a FIRST/ONE/SECOND token set and
`nullable` as a least fixed point; `MatcherFirstSet::MightMatch` (`matcher.hpp:351`) skips children that cannot start
with the current (and next) token, and returns true when sets were not computed. Token classes
(`WORD, IDENTIFIER, STRING, NUMBER, OPERATOR, GENERIC_OPERATOR`) come from `ComputeMatcherTokenClass`
(`base_tokenizer.cpp:9`). `MatcherAllocator::InitializeListChains` (`matcher.cpp:135`) groups chains of collapsible
"operand tail*" lists (the precedence ladder) so one frame walks the ladder when no operator follows.

**Packrat** applies only to matchers flagged memoized: `Expression`, `TableRef`, `ParensTableRef`, `Identifier`,
`ColId`, `CatalogQualification`, `SchemaQualification`, `ReservedSchemaQualification`, `SelectParens`
(`matcher_factory.cpp:229-242`), keyed by (matcher id, token index) (`parser_packrat.cpp`).

**Collapsing.** A collapsible rule (generated list, `peg_transformer_factory.cpp:119-145`: the precedence levels,
`SelectSetOpChain`, `IntersectChain`, `TableRef`) whose match produced exactly one child result carrying a rule returns
that child with `collapsed = true` instead of a new node (`FindCollapsibleResult`, `matcher_stack.cpp:421`); the
transformer then runs the child's rule. `SELECT 1` therefore skips ~17 ladder transforms.

### 2.5 Parse-result tree (`inc/transformer/parse_result.hpp`)

Arena-allocated, non-owning nodes: `ListParseResult` (rules — named — and parenthesised groups — unnamed;
`GetChildren()`, `GetChild(i)`, `Child<T>(i)`), `ChoiceParseResult` (`GetResult()`; `Name()` copied from the chosen
alternative), `OptionalParseResult` (`HasResult()`, `GetResult()`), `RepeatParseResult`, `KeywordParseResult`
(`.keyword`), `IdentifierParseResult` (`.identifier`, unquoted/case-folded), `StringLiteralParseResult` (`.result`,
`.string_type`, `ToExpression()`), `NumberParseResult` (`.number`), `OperatorParseResult` (`.operator_token`),
`TokenParseResult` (`.text`), `EndOfInputParseResult`. Common: `rule`, `Name()`, `collapsed`, `GetOffset()`,
`GetLength()`, `GetLocation()`, `ToString()` (tree dump — invaluable when writing transforms). Shapes:

* `R <- A B C` → `List("R")[A, B, C]` — **literals included** as `KeywordParseResult` children.
* `R <- A` → `List("R")[A]`; `R <- A / B` → `List("R")[Choice→A|B]`; `(X / Y)` in a sequence → unnamed `List[Choice]`.
* `X*` → `Optional` (empty or wrapping `Repeat`); `X+` → `Repeat`.
* `List(D)` → `List[D, Optional(Repeat(List[',', D])), Optional(',')]` — use
  `PEGTransformerFactory::ExtractParseResultsFromList`; `Parens(D)` → `List['(', D, ')']` — use `ExtractResultFromParens`.

### 2.6 Transformer

**Model.** `PEGTransformer::Transform<T>(ParseResult&)` runs a `TransformStack` (`peg_transformer.cpp:208`): frames hold
a `TransformProcess` created by the rule's `transform_process` factory
(`std::function<arena_ptr<TransformProcess>(PEGTransformer&, ParseResult&)>`, via `CompiledGrammarRule::StartTransform`).
`Resume(child_result)` returns `TransformStep::Child(TransformInput)` (push a child frame) or
`TransformStep::Complete(arena_ptr<TransformResultValue>)`. Built-in transforms are thus iterative; a hand-written
transform that calls `transformer.Transform<T>(child)` inside `Resume` starts a nested stack (C++ recursion) — fine for
shallow constructs. Process kinds (`peg_transformer.hpp:403-490`):

* `FinalizeTransformProcess(transformer, parse_result, transform_finalize_function_t)` — one-shot callback; the usual
  extension choice.
* `GeneratedTransformProcess(transformer, TransformInput, const TransformFrameOps&)` — two-phase trampoline:
  `Initialize` calls `ReserveChildSlots(n)` / `PushChild({rule, node}, slot)` (pushed last-first so they run in grammar
  order); `Finalize` uses `TakeResult<T>(slot)` and returns `MakeResult<T>(…)` (or `nullptr` after pushing more
  children).
* Your own `TransformProcess` subclass.

**Generated trampolines.** `GeneratedTransformFrameOps()` maps rule name → `TransformFrameOps {name, initialize,
finalize, plan}`. Most rules use data-driven shared trampolines (`transform_frame_plan.cpp`):
`InitializePlannedTrampoline` (sequence; `TransformFramePlan` lists child indices, `TransformChildKind`
REQUIRED/OPTIONAL/LIST/OPTIONAL_LIST/REPEAT/OPTIONAL_REPEAT, paren paths and `PEGRuleId`s),
`InitializePlannedChoiceTrampoline` and `FinalizePassthroughTrampoline`. The choice dispatch matters most:

```cpp
// transform_frame_plan.cpp:129
auto child_rule = choice_result.GetRule();
auto has_transform_process = child_rule && child_rule->transform_process;
…
if (!has_transform_process) {
    … if (!dispatch.throw_without_process) { return; }
    throw InternalException("No transform process registered for rule '%s'", choice_result.Name());
}
process.PushChild({*child_rule, choice_result}, 0);
```

Choice rules like `SelectAtom`, `SingleExpression`, `InnerTableRef`, `TypeVariations`, `JoinClause`,
`SpecialFunctionExpression`, `TableFunction`, `Parameter` (plan `FRAME_PLAN_1`: `throw_without_process = true` +
passthrough finalize) forward **whatever alternative matched** to that alternative's own transform and return its
result unchanged — an added alternative must be a *named rule with a transform* returning the same C++ type (§3.8).

The `PEGTransformerFactory` constructor (`peg_transformer_factory.cpp:115-182`), run by `RegisterDefaultTransforms`
from `ParsedGrammar::CreateDefault()` (`parsed_grammar.cpp:41`), attaches every generated process with its collapsible
flag and sets expression-depth kinds — default transforms are **already on the `ParsedGrammar` your changes edit**.

**`TransformInput::Unwrap` (`main` only, `peg_transformer.cpp:30`)** descends through choices, present optionals and
unnamed single-child groups to the first rule-bearing node; otherwise
`NotImplementedException("Cannot transform %s parse node: no grammar rule is associated with it")`. `v2.0.0` throws
`InternalException("No registered data exists for rule …")` for rule-less nodes.

**Result values** (`transform_result.hpp`): `TypedTransformResult<T>` identified by a registered name + FNV‑1a hash (no
RTTI). Every `T` used with `MakeResult/TakeResult/Transform` needs `DUCKDB_REGISTER_TRANSFORM_RESULT_TYPE("stable.name",
T)` in `namespace duckdb` (141 built-in registrations in `peg_transformer.hpp`). `string` ↔ `Identifier` (and vectors)
bridge automatically. After each frame `SetResultLocation` stamps `ParsedExpression`/`TableRef` results with the node's
location.

**Expression depth.** `ParsedGrammar::SetExpressionDepth(rule, ExpressionDepthKind)`: `NESTING` adds 1 while the frame
is live, `CHAIN` adds the number of repeated elements (operator links). Built-in: NESTING for `SingleExpression`,
`Type`, `NestedType`, `SubqueryReference`, `CustomPrefixExpression`; CHAIN for `NotExpression`,
`IsExpressionContinuation`, `IsDistinctFromExpression`, `ComparisonExpression`, `BetweenInLikeExpression`,
`InfixOtherOperatorExpression`, `ArrowChainBody`, `BitwiseExpression`, `TildeExpression`, `AdditiveExpression`,
`MultiplicativeExpression`, `ExponentiationExpression`, `CollateExpression`, `AtTimeZoneExpression`, `PrefixExpression`,
`IndirectionList`. `EnterExpression` (`peg_transformer.cpp:303`) throws `Max expression depth limit of %lld exceeded…`
("the transformer does not recurse, but binding the resulting expressions does - reject them early"); some bodies also
call `transformer.StackCheck(n)`.

### 2.7 Where errors come from

| Stage | Error | Source |
|---|---|---|
| Normalisation | `Invalid UTF-8 in query (…)` | `parser.cpp` |
| Tokenizer | `unterminated /* comment…`, `zero-length delimited identifier`, `unterminated string literal`, `unterminated quoted identifier` | `ParserTokenizerBehavior` |
| Escape strings | `Null character not permitted…`, `Invalid UTF-8 in escape string literal…` | `StringLiteralParseResult::DecodeEscapeString` |
| Matching | `syntax error at or near "X"` / `syntax error at end of input` + optional hint line | `PEGSyntaxError::Create` (`syntax_error.cpp:496`) |
| Transform | `ParserException`s from transform code; `No transform process found for rule '%s'` (`StartTransform`); `Unexpected transformer result type for slot…` | transformer |
| Memory | `Out of Memory Error: While parsing SQL: …` | `TransformTopLevelStatement` |

**Hints** (`main` only; `FindHint`, `syntax_error.cpp:448`) re-run the grammar in `RECOGNIZE_ONLY` mode on edited token
copies, most-confident first: (1) keyword misspelling within edit distance 1–2, verified by re-parsing ("Did you
mean …"), also one token earlier when a word was swallowed as an alias; (2) repeated token (`WHERE WHERE`, `,,`,
`COUNT COUNT(*)`) → `Unexpected "X"`; (3) missing token (`,`, `)`, `]`, then unique keywords) → `Missing "X"`; (4) stray
token → `Unexpected "X"`; (5) `DescribeExpected` → `Expected X` / `Expected one of: …` from the autocomplete walk
(`ComputeExpectedTokens`), with labelled rules summarised as `an expression` / `a type` (`LabelRule`,
`matcher_factory.cpp:249-273`) and omitted if > 8 items. Skipped above 5000 tokens. Extension rules are unlabelled.
`v2.0.0`/`v2.0.1` only produced the bare `syntax error at or near "X"`.

---

## 3. The grammar language (exactly as `PEGParser::ParseRules` implements it)

Implementation: `src/parser/peg/peg_parser.cpp` (`ParseRules` at line 176, recursive-descent `PEGExpressionParser` at
the top of the file). The Python mirror `scripts/parser/inline_grammar.py:parse_peg_grammar` is used only at build
time for validation (unused/undefined-rule checks).

### 3.1 Lexical structure

* `Name <- Definition` or `Name(Param) <- Definition`; names and references are `[A-Za-z0-9]+` (`CharacterIsAlphaNumeric`
  — **no `_`**; `My_Rule <- …` fails with "expected a rule definition (<-)"); a leading `%` is allowed (`%whitespace`).
* A newline ends the rule when no bracket is open, the last token was not `/`, and the rule has tokens: put `/` **at the
  end** of continued lines (a line *starting* with `/` breaks parsing). A newline right after `<-` is fine.
* `#` outside a literal comments to end of line. Duplicate rule names throw; names are case-insensitive.

### 3.2 Operators

| Syntax | Meaning | `PEGExpression::Type` |
|---|---|---|
| `A B` | sequence (single-element sequences collapse) | `SEQUENCE` |
| `A / B` | ordered choice, first success wins | `CHOICE` |
| `A?` / `A*` / `A+` | optional / zero-or-more / one-or-more (one postfix per primary) | `OPTIONAL` / `OPTIONAL_REPEAT` / `REPEAT` |
| `( … )` | grouping; always a `SEQUENCE` node (a lone choice is wrapped) → unnamed `ListParseResult` | `SEQUENCE` |
| `Name(arg)` | macro call, exactly one argument, no space before `(` | `FUNCTION_CALL` |
| `!A` | **parsed and discarded** (`// FIXME: NOT ignored when parsing`, `peg_parser.cpp:129`): `!A B` behaves like `A B` and *consumes* `A` | — |
| `'…'` | literal | `LITERAL` |
| `[...]`, `<...>` | regex | `REGEX` (throws when compiled) |

Precedence: postfix > sequence > `/`.

### 3.3 Literals

Single-quoted; a backslash only stops the next character from closing the literal and **stays in the text**; a
trailing `i` is rejected (`peg_parser.cpp:289`). Matching is case-insensitive against **exactly one token**
(`KeywordMatcher` compares literal ids from the `GrammarLiteralTable`, or `CIEquals` for unregistered literals):
`'GROUP BY'` never matches; `'|>'`, `'->>'`, `'::'` match only because the tokenizer emits them as one token (§6).
Every grammar literal gets a literal id (max 65535). A word literal outside the keyword-category rules is **not a
keyword** — it tokenizes as `IDENTIFIER` and identifier positions also accept it, so only ordered choice makes it win
(hence the dialect demo *prepends* `DialectDemoExpression` to `SingleExpression`).

### 3.4 Macros

`common.gram` defines `List(D) <- D (',' D)* ','?` (trailing comma allowed) and `Parens(D) <- '(' D ')'`. One parameter
maximum ("multiple parameters" / "Only functions with a single parameter are supported"); expanded per call site.

### 3.5 Ignored / unsupported

`!x` dropped; `&x` → "Unrecognized rule contents"; regex atoms only in terminal-overridden or unreachable rules
(built-in: `NumberLiteral`, `StringLiteral`, `PlainIdentifier`, `QuotedIdentifier`, `DottedName`, `%whitespace`);
`'kw'i` rejected; left recursion not detected (write `x (op x)*`); no semantic actions.

### 3.6 Implicit rules

`EndOfInput` needs no definition (skipped by `CheckReference`; `IMPLICIT_RULES` in `inline_grammar.py`); it is the
`EndOfInputMatcher` and matches the `END_OF_INPUT` sentinel. `%whitespace` is cpp-peglib legacy and unreachable.

### 3.7 Terminal rule overrides (native matchers)

`ParsedGrammar::BuildTerminalRuleOverrides` (`compiled_grammar.cpp:71-130`, generated from `matcher_rule_overrides`):

* `IdentifierMatcher` (non-reserved names): `Identifier`, `IndexName`, `SequenceName` (VARIABLE), `BareColLabel`
  (BARE_LABEL), `CatalogName`, `SchemaName`, `TableName` (also accepts `'path'` strings), `ColumnName`, `FunctionName`,
  `TableFunctionName`, `TypeName`, `PragmaName`, `SettingName`.
* `ReservedIdentifierMatcher` (any word incl. reserved): `ReservedIdentifier`, `ReservedIndexName`, `ReservedKeyword`,
  `CopyOptionName`, and the `Reserved{Schema,Table,Column,Function,TableFunction,Type}Name` variants.
* `NumberLiteralMatcher` (`NumberLiteral`), `StringLiteralMatcher` (`StringLiteral`: `'…'`, `E/N/X/B'…'`,
  `$tag$…$tag$`, newline-separated continuation), `DottedNameMatcher` (`DottedName`, `main`/`v2.0.1`),
  `OperatorMatcher(GENERIC_PRECEDENCE)` (`OperatorLiteral`: any operator token except
  `= < > ~ -> <= >= != == <> ~~ ~* !~ ~~* ~~~ !~~ !~* !~~*`), `OperatorMatcher(ALL_OPERATORS)` (`AnyOperatorLiteral`),
  `EndOfInputMatcher` (`EndOfInput`).

`IdentifierMatcher` accepts non-keywords and keywords whose categories intersect
`GetIdentifierMask(suggestion_state)`, provided the text looks like an identifier (quoted with the **hard-coded**
`"`/`` ` `` — `IsQuoteDelimiter`, `identifier_matcher.hpp:19` — or starting with a letter/`_`/high byte); it unquotes
or case-folds per `identifier_case_mode`. Note the split personality of `ReservedKeyword`: as a *matcher* it accepts
any word; its *grammar body* populates the reserved category (§4).

### 3.8 Important hook points and the C++ type an added alternative must return

Types from `scripts/parser/grammar_types.yml` (same in `v2.0.0` for these rules). "choice→fwd" = planned choice
dispatch that forwards any matched alternative to its own transform (safe to extend with a named rule).

| Rule | Definition (abridged) | Result type | Extending |
|---|---|---|---|
| `Statement` | 36 statement alternatives | `unique_ptr<SQLStatement>` | `InitializeStatementTrampoline`: forwards (throws if the alternative has no rule), then copies `named_param_map`/`has_anonymous_parameters` |
| `SelectAtom` | `SelectParens / SelectStatementType` | `unique_ptr<SelectStatement>` | choice→fwd (pipe demo) |
| `SelectStatementType` | `OptionalParensSimpleSelect / ValuesClause / DescribeStatement / TableStatement / PivotStatement / UnpivotStatement` | `unique_ptr<SelectStatement>` | choice→fwd |
| `SelectStatement` / `SelectStatementInternal` | `SelectStatementInternal` / `WithClause? SelectSetOpChain ResultModifiers?` | `unique_ptr<SQLStatement>` / `unique_ptr<SelectStatement>` | sequence |
| `SimpleSelect` | `SelectFrom WhereClause? GroupByClause? HavingClause? WindowClause? QualifyClause? SelectSampleClause?` | `unique_ptr<SelectStatement>` | sequence |
| `TargetList` | `List(AliasedExpression)` | `vector<unique_ptr<ParsedExpression>>` | |
| `FromClause` | `'FROM' List(TableRef)` | `unique_ptr<TableRef>` | |
| `TableRef` | `InnerTableRef JoinOrPivot*` | `unique_ptr<TableRef>` | manual init, collapsible, packrat |
| `InnerTableRef` | `ValuesRef / TableFunction / TableSubquery / BaseTableRef / ParensTableRef` | `unique_ptr<TableRef>` | choice→fwd (new table sources) |
| `JoinOrPivot`, `JoinClause` | joins, PIVOT/UNPIVOT, MATCH_RECOGNIZE | `unique_ptr<TableRef>` | choice→fwd |
| `WhereClause` / `GroupByClause` / `OrderByClause` | | `unique_ptr<ParsedExpression>` / `GroupByNode` / `vector<OrderByNode>` | |
| `LimitClause`, `OffsetClause` | `'LIMIT' LimitValue`, `'OFFSET' OffsetValue` | `LimitPercentResult` (`inc/ast/limit_percent_result.hpp`) | |
| `Expression` | `LogicalOrExpression` | `unique_ptr<ParsedExpression>` | forward, collapsible, packrat |
| `SingleExpression` | 21 atoms (§3.9) | `unique_ptr<ParsedExpression>` | choice→fwd; NESTING depth (dialect demo) |
| `SpecialFunctionExpression` | `CoalesceExpression / … / OverlayExpression` | `unique_ptr<ParsedExpression>` | choice→fwd |
| `FunctionExpression` | `FunctionIdentifier FunctionExpressionArguments WithinGroupClause? FilterClause? ExportClause? OverClause?` | `unique_ptr<ParsedExpression>` | sequence |
| `LiteralExpression` | `StringLiteral / NumberLiteral / ConstantLiteral` | `unique_ptr<ParsedExpression>` | **manual finalize switching on `Name()`; throws `Unexpected literal expression process child` — hook `SingleExpression` instead** |
| `Type` | `TypeVariations ArrayBounds*` | `LogicalType` (unbound) | sequence; NESTING |
| `TypeVariations` | `TimeType / IntervalType / … / NumericType / SetofType / SimpleType` | `unique_ptr<ParsedExpression>` (`TypeExpression`) | choice→fwd (new types) |
| `ColId` / `ColLabel` / `Identifier` | §3.10 | `Identifier` / `string` / `string` | custom finalizers |
| keyword rules (`UnreservedKeyword`, …) | from `.list` files | `string` | `IdentifierOrKeyword` trampoline; category source (§4) |
| `QualifiedName`, `BaseTableName` | | `QualifiedName`, `unique_ptr<BaseTableRef>` | |
| `NumberLiteral`, `StringLiteral` | terminals | `unique_ptr<ParsedExpression>`, `string` | |
| `ComparisonOperator` | `'='`, `'!='`, … | `ExpressionType` | choice→fwd |
| `CreateStatementVariation` | CREATE sub-forms | `unique_ptr<CreateStatement>` | choice→fwd |

Choice rules whose finalize is not the passthrough (`LikeVariations`, `PrefixOperator`, `ConstantLiteral`, `ColId`,
`ColLabel`) read the chosen alternative by name; extending them requires replacing the transform as well.

### 3.9 Expression precedence ladder (verbatim from `expression.gram`, lowest → highest)

```
# LEVEL 1 (Lowest)
Expression <- LogicalOrExpression
ColumnDefaultExpr <- ColDefOrExpr
LogicalOrExpression <- LogicalAndExpression LogicalOrExpressionTail*
LogicalOrExpressionTail <- 'OR' LogicalAndExpression
ColDefOrExpr <- ColDefAndExpr ColDefOrExpressionTail*
ColDefOrExpressionTail <- 'OR' ColDefAndExpr
# LEVEL 2
LogicalAndExpression <- LogicalNotExpression LogicalAndExpressionTail*
LogicalAndExpressionTail <- 'AND' LogicalNotExpression
ColDefAndExpr <- IsDistinctFromExpression ColDefAndExpressionTail*
ColDefAndExpressionTail <- 'AND' IsDistinctFromExpression
# LEVEL 3
LogicalNotExpression <- NotExpression? IsExpression
NotExpression <- NotKeyword+
NotKeyword <- 'NOT'
# LEVEL 4
IsExpression <- IsDistinctFromExpression IsExpressionContinuation?
IsExpressionContinuation <- IsTest IsExpressionTail*
IsExpressionTail <- IsTestTail / IsDistinctTail / IsComparisonTail / IsOtherOperatorTail / IsCastTail
IsTest <- IsLiteral / NotNull / IsNull
IsLiteral <- 'IS' 'NOT'? IsLiteralValue
IsLiteralValue <- TrueLiteral / FalseLiteral / NullLiteral / UnknownLiteral
NotNull <- NotNullKeyword / NotNullOperator          # 'NOT' 'NULL' / 'NOTNULL'
IsNull <- IsNullOperator                              # 'ISNULL'
# LEVEL 5 (IS DISTINCT FROM retains the comparison binding)
IsDistinctFromExpression <- ComparisonExpression IsDistinctFromTail*
IsDistinctFromTail <- IsDistinctFromOp ComparisonExpression
IsDistinctFromOp <- 'IS' 'NOT'? 'DISTINCT' 'FROM'
# LEVEL 6
ComparisonExpression <- BetweenInLikeExpression ComparisonExpressionTail*
ComparisonExpressionTail <- ComparisonOperator ComparisonOperand
ComparisonOperand <- NotComparisonOperand / BetweenInLikeExpression
NotComparisonOperand <- NotExpression IsExpression
ComparisonOperator <- OperatorEqual / OperatorNotEqual / OperatorLessThan / OperatorGreaterThan /
                      OperatorLessThanEquals / OperatorGreaterThanEquals
#   '=' / '=='   '!=' / '<>'   '<'   '>'   '<='   '>='
# LEVEL 7
BetweenInLikeExpression <- OtherOperatorExpression InPredicate* BetweenLikeOp?
InPredicate <- 'NOT'? InClause CastOperator*
BetweenLikeOp <- 'NOT'? BetweenLikeOpExpression
BetweenLikeOpExpression <- BetweenClause / LikeClause
LikeClause <- LikeVariations OtherOperatorExpression EscapeClause?
LikeVariations <- SimilarToToken / RegexInsensitiveMatchToken / RegexMatchToken / ILikeToken / LikeToken /
                  GlobToken / NotILikeOp / NotLikeOp / NotRegexInsensitiveMatchOp / NotSimilarToOp
#   LIKE|~~  ILIKE|~~*  GLOB|~~~  SIMILAR TO  ~  ~*  !~~*  !~~  !~*  !~
InClause <- 'IN' InExpression
InExpression <- InExpressionList / InSelectStatement / InContainsExpression
BetweenClause <- 'BETWEEN' Asymmetric? OtherOperatorExpression 'AND' OtherOperatorExpression
# LEVEL 8
OtherOperatorExpression <- InfixOtherOperatorExpression
InfixOtherOperatorExpression <- BitwiseExpression OtherOperatorTail*
OtherOperatorTail <- AnyAllSubqueryTail / OtherOperatorExpressionTail / SingleArrowTail
AnyAllSubqueryTail <- AnyAllParsedOperator SubqueryReference
OtherOperatorExpressionTail <- OtherOperator BitwiseExpression
SingleArrowTail <- '->' SingleArrowBody                 # lambda arrow / JSON extract
SingleArrowBody <- ArrowChainBody / ArrowFullBody
ArrowChainBody <- BitwiseExpression ArrowChainTail+
ArrowChainTail <- DoubleArrowTail / SingleArrowTail
DoubleArrowTail <- '->>' BitwiseExpression
ArrowFullBody <- LogicalOrExpression
OtherOperator <- AnyAllParsedOperator / NamedOtherOperator
NamedOtherOperator <- QualifiedOperator / OperatorLiteral      # any generic operator token, e.g. ||, @>, |>
QualifiedOperator <- 'OPERATOR' Parens(QualifiedOperatorContents)
# LEVEL 9
BitwiseExpression <- TildeExpression BitwiseExpressionTail*
BitwiseExpressionTail <- BitOperator TildeExpression
BitOperator <- '&' / '|' / '<<' / '>>'
# LEVEL 9.5
TildeExpression <- TildePrefixOperator* AdditiveExpression     # '~'
# LEVEL 10
AdditiveExpression <- MultiplicativeExpression AdditiveExpressionTail*
AdditiveExpressionTail <- Term MultiplicativeExpression
Term <- '+' / '-'
# LEVEL 11
MultiplicativeExpression <- ExponentiationExpression MultiplicativeExpressionTail*
MultiplicativeExpressionTail <- Factor ExponentiationExpression
Factor <- '*' / '/' / '//' / '%'
# LEVEL 12
ExponentiationExpression <- CollateExpression ExponentiationExpressionTail*
ExponentiationExpressionTail <- ExponentOperator CollateExpression
ExponentOperator <- '^' / '**'
# LEVEL 13
CollateExpression <- AtTimeZoneExpression CollateExpressionTail*
CollateExpressionTail <- CollateOperator AtTimeZoneExpression      # 'COLLATE'
# LEVEL 14
AtTimeZoneExpression <- UnaryExpression AtTimeZoneExpressionTail*
AtTimeZoneExpressionTail <- AtTimeZoneOperator UnaryExpression      # 'AT' 'TIME' 'ZONE'
# LEVEL 15
UnaryExpression <- PrefixExpression / CustomPrefixExpression
PrefixExpression <- PrefixOperator* BaseExpression
CustomPrefixExpression <- OperatorLiteral TildeExpression
PrefixOperator <- QualifiedOperator / MinusPrefixOperator / PlusPrefixOperator
# LEVEL 16 (Highest)
BaseExpression <- SingleExpression IndirectionList?
IndirectionList <- Indirection+
Indirection <- CastOperator / DotOperator / SliceExpression / PostfixOperator
CastOperator <- '::' Type
DotOperator <- DotMethodOperator / DotColumnOperator      # '.' method(...) / '.' ColLabel
SliceExpression <- '[' SliceBound ']'
PostfixOperator <- '!'

SingleExpression <- ParensExpression / LiteralExpression / Parameter / SubqueryExpression /
    SpecialFunctionExpression / ParenthesisExpression / IntervalLiteral / TypeLiteral / CaseExpression /
    StarExpression / CastExpression / GroupingExpression / MapExpression / MeasureSemanticsExpression /
    FunctionExpression / ColumnReference / ListComprehensionExpression / ListExpression / StructExpression /
    PositionalExpression / DefaultExpression
```

Notes: (1) any non-special operator token already parses as a generic binary operator at level 8 (`OperatorLiteral`,
becomes a function named after the operator) and as a prefix at level 15 (`CustomPrefixExpression`); to give an
operator another precedence, add a literal alternative at that level ahead of the generic path. (2)
`ColDefOrExpr`/`ColDefAndExpr` are the column-DEFAULT variants without `IS` tests. (3) The levels are collapsible,
list-chained and `Expression` is packrat-memoized — `ReplaceRule` on a level loses all three unless restored.

### 3.10 Other skeletons worth knowing

* `TableRef <- InnerTableRef JoinOrPivot*`; `BaseTableRef <- TableAliasColon? BaseTableName TableAlias? AtClause? SampleClause?`;
  `TableAlias <- TableAliasAs / TableAliasWithoutAs` with `TableAliasWithoutAs <- Identifier ColumnAliases?`.
* `AliasedExpression <- ColIdExpression / ExpressionAsCollabel / ExpressionOptIdentifier`,
  `ExpressionOptIdentifier <- Expression BareColLabel?` (bare aliases restricted by `BareLabelKeyword`).
* `Type` family: `common.gram` (`SimpleNumericType <- IntType / IntegerType / …`, `CharacterType`, `IntervalType`,
  `TimeType`, `MapType`, `RowType`, `UnionType`, `ArrayBounds <- ArrayKeywordWithBounds / SquareBracketsArray / ArrayKeyword`).
  `TransformType` wraps the `TypeVariations` expression into `LogicalType::UNBOUND(...)` and applies array bounds
  (`transform_common.cpp:53`).
* Identifier family (`create_table.gram:79-93`): `ColId <- UnreservedKeyword / ColumnNameKeyword / Identifier`,
  `TypeFuncName <- UnreservedKeyword / TypeFuncKeyword / Identifier`, `TypeFuncKeyword <- TypeNameKeyword / FuncNameKeyword`,
  `TypeName <- UnreservedKeyword / TypeNameKeyword / Identifier`, `ColLabel <- ReservedKeyword / … / Identifier`,
  `BareColLabel <- BareLabelKeyword / Identifier`.

---

## 4. Keyword system

### 4.1 Sources

`src/parser/peg/grammar/keywords/*.list` → rules (name = UpperCamel of the file name, `inline_grammar.py:filename_to_upper_camel`):

| File | Rule | Entries | Category flag (`default_keyword_maps.cpp`) |
|---|---|---|---|
| `reserved_keyword.list` | `ReservedKeyword` | 76 | `KEYWORD_RESERVED` (bit 1) |
| `unreserved_keyword.list` | `UnreservedKeyword` | 345 | `KEYWORD_UNRESERVED` (bit 0) |
| `column_name_keyword.list` | `ColumnNameKeyword` | 54 | `KEYWORD_COL_NAME` (bit 3) |
| `func_name_keyword.list` | `FuncNameKeyword` | 29 | `KEYWORD_TYPE_FUNC` (bit 2) via `TypeFuncKeyword` |
| `type_name_keyword.list` | `TypeNameKeyword` | 31 | `KEYWORD_TYPE_FUNC` and `KEYWORD_TYPE_NAME` (bit 4) |
| `bare_label_keyword.list` | `BareLabelKeyword` | 358 | `KEYWORD_BARE_LABEL` (bit 5), orthogonal |

Build-time checks (`inline_grammar.py:331-365`): a word may not be both reserved and unreserved; every bare-label
keyword must also be unreserved or column-name. (The README's "exactly one category list" is only enforced for the
reserved/unreserved pair; e.g. `ASOF` is in both `func_name` and `type_name` lists.) `inline_grammar.py` also generates
`keyword_map.cpp` (`DuckDBKeywordHelper::InitializeKeywordMaps`), the static keyword set.

### 4.2 Runtime: from grammar to maps

`ParsedGrammarKeywordHelper(const ParsedGrammar&)` (`parsed_grammar_keyword_helper.cpp:49`) walks the **current**
(already modified) grammar rules `ReservedKeyword`, `UnreservedKeyword`, `ColumnNameKeyword`, `TypeFuncKeyword`,
`TypeNameKeyword` (required) and `BareLabelKeyword` (optional), collecting literals through references and choices:

```cpp
if (expression.type == PEGExpression::Type::LITERAL) { keyword_map.insert(StringUtil::Lower(...)); }
else if (expression.type == PEGExpression::Type::REFERENCE) { PopulateKeywordMap(...); }
else if (expression.type == PEGExpression::Type::CHOICE) { for (auto &child : …) ExpressionToKeyword(...); }
else { throw InvalidInputException("Keyword grammar rule '%s' contains unsupported token '%s' in rule '%s'", …); }
```

Recursion and parameterized references are rejected; the bare-label/unreserved-or-colname invariant is re-checked at
runtime ("Bare label keyword '%s' is not an unreserved or column-name keyword"). The maps become a
`case_insensitive_map_t<LiteralInfo>` (`DefaultKeywordMaps::ToLiteralMap`) merged into the `GrammarLiteralTable` with
all grammar literals. `LiteralInfo::IsKeyword()` ⇔ category flags ≠ 0.

### 4.3 How categories gate identifiers

`DefaultKeywordMaps::GetIdentifierMask` (`default_keyword_maps.cpp:36`): BARE_LABEL → `KEYWORD_BARE_LABEL`; TYPE_NAME →
`UNRESERVED | TYPE_NAME`; scalar/table function names → `UNRESERVED | TYPE_FUNC`; everything else →
`UNRESERVED | COL_NAME`. `IdentifierMatcher` accepts non-keywords plus keywords intersecting the mask;
`ReservedIdentifierMatcher` accepts any word. Hence:

* **Reserve a word:** remove it from `UnreservedKeyword` *and* `BareLabelKeyword`, add to `ReservedKeyword`. A word in
  both reserved and unreserved rules keeps the UNRESERVED flag and is still an identifier. Pipe demo:

  ```cpp
  auto is_aggregate = [](const PEGExpression &expr) {
      return expr.type == PEGExpression::Type::LITERAL && StringUtil::CIEquals(expr.text.GetString(), "AGGREGATE");
  };
  changes.push_back(GrammarChange::RemoveChoice("UnreservedKeyword", is_aggregate));
  changes.push_back(GrammarChange::RemoveChoice("BareLabelKeyword", is_aggregate));
  changes.push_back(GrammarChange::AddChoice("ReservedKeyword", "'AGGREGATE'"));
  ```
* **Un-reserve a word:** move it from `ReservedKeyword` to `UnreservedKeyword`; grammar literals still match it (literal
  matching ignores categories). The binder's SPARK mode expects this for `ALL` ("when ALL is not reserved, ORDER BY ALL
  is parsed as a column reference", `bind_select_node.cpp:191`).
* **New keyword:** `AddChoice("UnreservedKeyword", "'ANSWER'")`. Without a category a new word tokenizes as an
  identifier and ordered choice decides.
* **Bare labels** (`SELECT 1 name`): only `BareLabelKeyword` keywords; words that can trail an expression (`DAY`,
  `FILTER`, `OVER`, `VARYING`, `EXCLUDE`) are excluded on purpose.

### 4.4 Overriding the keyword helper (dialects only)

`DialectExtension::CreateKeywordHelper(CreateKeywordHelperInput&)` may return any `PEGKeywordHelper`
(`inc/keyword_helper.hpp`): implement `GetLiteralTable()`, `GetIdentifierMask(SuggestionState)` and `KeywordList()`;
`LookupKeyword`, `IsKeyword`, `IsGrammarWord` (`main`) are provided. `keyword_categories_t` is an 8-bit mask
(`CreateCategory(0..7)`), bits 6–7 are free for dialect categories (test "Grammar literal tables preserve
dialect-defined flags"). Build the table from the same grammar so grammar literals get ids:
`GrammarLiteralTable(input.grammar, maps.ToLiteralMap())` with a `DefaultKeywordMaps maps` you fill
(`LiteralTestKeywordHelper`, `test/api/test_grammar_extension.cpp:436`, is a complete 25-line example). Reasons to
override instead of editing keyword rules: a different identifier-mask policy (e.g. accept reserved words as column
names), extra categories for custom matchers, a curated `KeywordList()`.

---

## 5. Public extension API

### 5.1 `GrammarExtension` (`src/include/duckdb/parser/grammar_extension.hpp`)

```cpp
class GrammarExtension {
public:
    explicit GrammarExtension(string name_p, string description_p);
    DUCKDB_API static void Register(DatabaseInstance &db, shared_ptr<GrammarExtension> extension);
    const string &Name() const;
    const string &Description() const;
    virtual vector<GrammarChange> GetChanges() const = 0;
};
```

`GetChanges()` is called every time a grammar containing the extension is compiled (cache miss, `SET
default_grammar_extensions` validation) **and** by `duckdb_grammar_changes()`; it must be pure, cheap and thread-safe.
It receives no context and no view of the grammar, so it cannot read built-in transform functions (see §5.4.4).

### 5.2 `GrammarChange` (`grammar_change.hpp`, `grammar_change.cpp`, `parsed_grammar.cpp`)

| Factory (`DUCKDB_API static`) | Semantics when applied to the `ParsedGrammar` |
|---|---|
| `AddRule(rule_definition, transform_process = nullptr, suppress_suggestions = false)` | parse exactly one rule and add it; exists → `Grammar rule '%s' already exists` |
| `ReplaceRule(rule_definition, transform_process = nullptr)` | replace the whole rule (`parsed_grammar.cpp:211`): transform = the argument (**null if omitted**); collapsible, suppress_suggestions, expression depth **reset**; missing → `does not exist` |
| `AddChoice(rule, choice, find_cursor = nullptr)` | parse `"Choice <- " + choice`; wrap a non-choice body in a `CHOICE`; insert **after** the first alternative matching the cursor, else at the end |
| `PrependChoice(rule, choice, find_cursor = nullptr)` | same, **before** the cursor alternative, else at the front |
| `RemoveChoice(rule, find_cursor)` | erase the first matching alternative (a lone survivor replaces the `CHOICE`); cursor required; body must be a choice |
| `ReplaceChoice(rule, choice, find_cursor)` | replace the first matching alternative; cursor required |
| `SetTransformProcess(rule, process, collapsible = false, suppress_suggestions = false)` | set the transform and **overwrite** both flags |
| `AddTerminalRuleOverride(rule, matcher_factory)` | `std::function<unique_ptr<Matcher>(const PEGKeywordHelper&)>` run after the built-in overrides; overriding an existing terminal (e.g. `Identifier`) → `Terminal rule override for '%s' already exists` |

Cursor not found → `Could not find a choice cursor in grammar rule '%s'`. Accessors: `Type()`, `RuleName()`,
`Definition()`, and on `main` `Collapsible()`, `SuppressSuggestions()`, `HasCode()`, `TypeName()`. `Apply(ParsedGrammar&)`
is public, so a dialect can apply changes itself.

**`find_cursor`** is `std::function<bool(const PEGExpression&)>`, called on each *top-level alternative* of the rule's
`CHOICE` in order. Alternatives are `PEGExpression`s: `type` (`LITERAL`, `REFERENCE`, `SEQUENCE`, `CHOICE`,
`OPTIONAL`, `REPEAT`, `OPTIONAL_REPEAT`, `FUNCTION_CALL`, `REGEX`), `text` (`string_t`: literal text without quotes,
rule name, or macro name) and `children`. Typical cursors:

```cpp
[](const PEGExpression &e) { return e.type == PEGExpression::Type::REFERENCE && e.text.GetString() == "SelectParens"; }
[](const PEGExpression &e) { return e.type == PEGExpression::Type::LITERAL && StringUtil::CIEquals(e.text.GetString(), "AGGREGATE"); }
```

`ParsedGrammar` itself also offers `SetExpressionDepth(rule, ExpressionDepthKind)` — **not** exposed through
`GrammarChange`, so only dialects (which get the `ParsedGrammar&`) can mark new rules as expression-nesting.

`suppress_suggestions` (on `AddRule`/`SetTransformProcess`): suggestions produced inside the rule are dropped — use it
for catch-all rules (e.g. a bare expression accepted as a statement) so they do not pollute autocomplete.

### 5.3 Compiling a grammar-extension grammar (`CompiledGrammar::Create`, `compiled_grammar.cpp:142`)

`ParsedGrammar::CreateDefault()` (inlined grammar + default transforms) → `change.Apply(grammar)` for each extension
in selection order → `ValidateParsedGrammarRoots` (`Program`, `TopLevelStatement`) → `CheckReference` for every rule
(missing reference → `Grammar rule '%s' references missing rule '%s'`) → `ParsedGrammarKeywordHelper(grammar)` →
`Tokenizer(*keyword_helper)` → `CompiledGrammarRule` per rule → `BuildTerminalRuleOverrides` (built-ins, then
extension callbacks) → `MatcherFactory::CreateRootMatcher("Program")` → `ComputeFirstSets` →
`InitializeListChains`. Order matters: `['a','b']` and `['b','a']` are different grammars (test "Connections share the
grammar compiled for the same active grammar extensions"). The `CompiledGrammar` constructor assigns `PEGRuleId`s:
built-in names keep their generated constant; runtime rules get IDs ≥ `BUILTIN_COUNT`, sorted case-insensitively by
name (stable for the same rule set, meaningful only within that grammar).

### 5.4 Writing transforms for added rules

#### 5.4.1 Signatures

```cpp
using grammar_transform_process_function_t = std::function<arena_ptr<TransformProcess>(PEGTransformer &, ParseResult &)>;
using transform_finalize_function_t =
    std::function<arena_ptr<TransformResultValue>(PEGTransformer &transformer, ParseResult &parse_result)>;
```

Toolkit on `PEGTransformer`: `Transform<T>(ParseResult&)` (runs the node's rule transform; unwraps choice/optional
wrappers on `main`), `Transform<T>(ListParseResult&, idx)`, `TransformOptional<T>(list, idx, target)`,
`MakeResult<T>(…)`, `MakeProcess<P>(…)`, `GetRule(const string&)`, `GetRule(PEGRuleId)` (`main`/`v2.0.1`), `Make<T>`
(arena object), `options` (`ParserOptions`), `token_iterator` (with `Source()` = normalised query text on `main`,
useful to keep an exact substring incl. comments), parameter bookkeeping (`SetParam/GetParam`, `ParamCount`),
`window_clauses`, `pivot_entries`, `stored_cte_map`. Static helpers on `PEGTransformerFactory`:
`ExtractParseResultsFromList`, `ExtractResultFromParens`, `StringToQualifiedName`, `GeneratedTransformFrameOps()`.

#### 5.4.2 Complete working example: pipe syntax (`test/extension/loadable_grammar_extension_demo.cpp`)

```cpp
changes.push_back(GrammarChange::AddChoice("ReservedKeyword", "'EXTEND'"));
// … AGGREGATE moved from UnreservedKeyword/BareLabelKeyword to ReservedKeyword (§4.3) …
changes.push_back(GrammarChange::AddRule("PipeSelectAtom <- PipeSource PipeStage+", StartPipeSelectAtomTransform));
changes.push_back(GrammarChange::AddRule("PipeSource <- FromClause / SelectStatementType / SelectParens"));
changes.push_back(GrammarChange::AddRule("PipeStage <- '|>' PipeOperator"));
changes.push_back(GrammarChange::AddRule("PipeOperator <- PipeAggregate / PipeAggregateGroupOnly / PipeWhere / "
                                         "PipeSelect / PipeExtend / PipeDistinct / PipeOrderBy / PipeLimit"));
changes.push_back(GrammarChange::AddRule("PipeWhere <- WhereClause"));
changes.push_back(GrammarChange::AddRule("PipeLimit <- LimitClause OffsetClause?"));
// … PipeSelect, PipeExtend, PipeDistinct, PipeOrderBy, PipeAggregate(GroupOnly) …
changes.push_back(GrammarChange::PrependChoice("SelectAtom", "PipeSelectAtom"));
```

Only `PipeSelectAtom` has a transform — it is the only added rule a built-in transform dispatches to (`SelectAtom` →
`unique_ptr<SelectStatement>`); helper rules are navigated by hand:

```cpp
static ParseResult &GetChoice(ParseResult &parse_result) {                 // body is a choice
    return parse_result.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
}
static void ApplyWhere(PEGTransformer &transformer, ParseResult &parse_result, SelectNode &select_node) {
    auto &where_clause = parse_result.Cast<ListParseResult>().GetChild(0);       // PipeWhere <- WhereClause
    auto expression = transformer.Transform<unique_ptr<ParsedExpression>>(where_clause);   // built-in transform
    … AND it into select_node.where_clause …
}
static arena_ptr<TransformResultValue> FinalizePipeSelectAtom(PEGTransformer &transformer, ParseResult &parse_result) {
    auto &pipe = parse_result.Cast<ListParseResult>();                      // [PipeSource, Repeat(PipeStage)]
    auto statement = TransformPipeSource(transformer, pipe.GetChild(0));
    for (auto &stage : pipe.Child<RepeatParseResult>(1).GetChildren()) {   // stage = ['|>', PipeOperator]
        ApplyPipeStage(transformer, stage.get(), *statement);              // GetChoice(...) + Name() dispatch
    }
    return transformer.MakeResult<unique_ptr<SelectStatement>>(std::move(statement));
}
static arena_ptr<TransformProcess> StartPipeSelectAtomTransform(PEGTransformer &transformer, ParseResult &parse_result) {
    return transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, FinalizePipeSelectAtom);
}
```

Built-in sub-rules are delegated with `transformer.Transform<T>`: `TargetList` →
`vector<unique_ptr<ParsedExpression>>`, `GroupByClause` → `GroupByNode`, `OrderByClause` → `vector<OrderByNode>`,
`LimitClause`/`OffsetClause` → `LimitPercentResult`, `FromClause` → `unique_ptr<TableRef>`. The dialect demo is the
minimal form: `AddRule("DialectDemoExpression <- 'DIALECT_DEMO'", TransformDialectDemoProcess)` +
`PrependChoice("SingleExpression", "DialectDemoExpression")`, where the finalize returns
`transformer.MakeResult<unique_ptr<ParsedExpression>>(ConstantExpression::String("Hello from the dialect extension demo"))`.

#### 5.4.3 Iterative (stack-friendly) transforms

For deeply nesting constructs, schedule children through the stack instead of calling `Transform<T>` recursively:
either a `TransformProcess` whose `Resume` first returns `TransformStep::Child({transformer.GetRule("Child"),
list.GetChild(0)})` and completes on the second call (`GrammarExtensionTestTransformProcess`,
`test/api/test_grammar_extension.cpp:820`), or your own `TransformFrameOps` driving a `GeneratedTransformProcess`
(grammar demo):

```cpp
static void InitializeWrappedChildAtom(PEGTransformer &transformer, GeneratedTransformProcess &process) {
    auto &list = process.parse_result.Cast<ListParseResult>();
    process.ReserveChildSlots(1);
    process.PushChild({list.GetChild(1)}, 0);   // rule-less wrapper node: unwrapped by the stack (main only)
}
static arena_ptr<TransformResultValue> FinalizeWrappedChildAtom(PEGTransformer &transformer, GeneratedTransformProcess &process) {
    … target = process.TakeResult<LimitPercentResult>(0); …
}
static const TransformFrameOps WRAPPED_CHILD_ATOM_OPS = {"WrappedChildAtom", &InitializeWrappedChildAtom, &FinalizeWrappedChildAtom};
// factory: transformer.MakeProcess<GeneratedTransformProcess>(transformer, TransformInput(parse_result), WRAPPED_CHILD_ATOM_OPS)
```

#### 5.4.4 Reusing / wrapping built-in transforms

* A **dialect** can read the existing transform before replacing a rule, as `PassthroughDialect` does:
  `grammar.ReplaceRule("Statement <- DisconnectStatement / PassthroughStatement", statement_rule->transform_process);`
* A **grammar extension** cannot see the grammar, but `PEGTransformerFactory::GeneratedTransformFrameOps()` (public
  static, returns `case_insensitive_map_t<const TransformFrameOps*>`) gives the generated ops by rule name; you can
  build `GeneratedTransformProcess(transformer, TransformInput{pr}, *ops)` yourself. This is only valid if the
  rule's shape is unchanged — planned trampolines address children by fixed indices and `PEGRuleId`s.
* Prefer `AddChoice`/`PrependChoice` over `ReplaceRule` on built-in rules: choice edits keep the built-in transform,
  collapsible flag, depth kind and packrat flag.

### 5.5 Custom matchers & `AddTerminalRuleOverride`

The rule must still exist in the grammar (references are validated against grammar rules), so add a placeholder body
and then override it — `PassthroughDialect` (`passthrough_dialect.cpp:33`):

```cpp
grammar.AddRule("PassthroughToken <- Identifier");                // body is a placeholder
grammar.AddTerminalRuleOverride("PassthroughToken", [](const PEGKeywordHelper &) -> unique_ptr<Matcher> {
    return make_uniq<PassthroughTokenMatcher>();
});
grammar.AddRule("PassthroughStatement <- PassthroughToken+", StartPassthroughTransform);
```

An atomic matcher (`passthrough_dialect.hpp`):

```cpp
class PassthroughTokenMatcher : public AtomicMatcher {
public:
    static constexpr MatcherType TYPE = MatcherType::CUSTOM;
    PassthroughTokenMatcher() : AtomicMatcher(TYPE) {}
    MatcherResult MatchAtomic(MatchState &state) const override {
        auto current = state.token_iterator.Current();
        if (!current || current->type == TokenType::TERMINATOR || current->type == TokenType::END_OF_INPUT ||
            current->type == TokenType::END_OF_INPUT_AUTOCOMPLETE) {
            return MatcherResult::Failure();
        }
        auto text = current->text; auto offset = current->offset; auto length = current->length;
        state.token_iterator.Advance();
        state.UpdateMaxTokenIndex();                                          // keeps error positions right
        return state.AllocateParseResult<TokenParseResult>(std::move(text), offset, length);
    }
    SuggestionType AddSuggestionInternal(MatchState &state) const override { return SuggestionType::MANDATORY; }
    string ToString() const override { return "PassthroughToken"; }
};
```

Contract: be `const`/stateless (one matcher instance is shared by all connections); advance the iterator only on
success; call `UpdateMaxTokenIndex()`; allocate results only via `state.AllocateParseResult<T>` (returns a result-less
success in `RECOGNIZE_ONLY` mode and stamps the rule onto the node, so the overridden rule's transform runs on it);
implement `AddSuggestionInternal` (autocomplete walk; add `MatcherSuggestion`s or return `MANDATORY`/`OPTIONAL`);
optionally override `InitializeFirstSet(MatcherFirstSet&, const GrammarLiteralTable&)` — the default (`SetAny()`) never
prunes, which is always safe. A non-atomic matcher derives from `Matcher`, returns a `MatchProcess` from
`StartMatch(MatchState&)` via `state.Make<P>(…)` and drives children with `MatchStep::Child({child_matcher,
child_state})` / `MatchStep::Complete(result)` (example `GrammarExtensionTestMatcher`, `test_grammar_extension.cpp:881`).
The terminal factory receives the grammar's final `PEGKeywordHelper`, so it can inspect keyword categories.

### 5.6 `DialectExtension` (`src/include/duckdb/parser/peg/dialect_extension.hpp`, `src/parser/peg/dialect_extension.cpp`)

```cpp
struct CreateTokenizerInput      { const PEGKeywordHelper &keyword_helper; };
struct CreateMatcherFactoryInput { MatcherAllocator &allocator; const ParsedGrammar &parsed_grammar;
                                   const compiled_rules_map_t &rules; const PEGKeywordHelper &keyword_helper;
                                   terminal_rule_overrides_t terminal_rules; };   // mutable map, by value
struct CreateKeywordHelperInput  { const ParsedGrammar &grammar; };
struct GrammarChangesInput       { ParsedGrammar &parsed_grammar; const ClientContext &context; };

class DialectExtension {
public:
    explicit DialectExtension(string name_p, optional<DialectCompatibilityMode> compatibility_mode = std::nullopt);
    static void Register(DBConfig &config, shared_ptr<DialectExtension> extension);
    shared_ptr<CompiledGrammar> GetCompiledGrammar(const ClientContext &context);   // non-virtual, cached
    const string &Name() const;
    const optional<DialectCompatibilityMode> &GetCompatibilityMode() const;
    virtual void ApplyGrammarChanges(GrammarChangesInput &input);                        // default: no-op
    virtual unique_ptr<MatcherFactory> CreateMatcherFactory(CreateMatcherFactoryInput &input);  // default MatcherFactory
    virtual unique_ptr<Tokenizer> CreateTokenizer(CreateTokenizerInput &input);         // default Tokenizer
    virtual unique_ptr<PEGKeywordHelper> CreateKeywordHelper(CreateKeywordHelperInput &input); // ParsedGrammarKeywordHelper
};
```

These four virtuals are the **only** hooks: there is no transformer hook (transforms are attached per rule), no
settings hook (register settings the normal way from your extension load function), no binder hook beyond
`compatibility_mode`. `DialectCompatibilityMode` has `NONE` and `SPARK`; selecting a dialect with a mode sets
`dialect_compatibility_mode` locally, and leaving/switching the dialect clears it only if the dialect set it
(`ClearDialectCompatibilityMode`, `custom_settings.cpp:1836`; test "Leaving a dialect resets the compatibility mode it
set"). `SPARK` is consulted by the binder for `ORDER BY ALL`/`GROUP BY ALL` when `ALL` was parsed as a column.

#### 5.6.1 `GetCompiledGrammar` flow (`dialect_extension.cpp:17-63`)

1. Return `cache` if set (under `lock`).
2. `ParsedGrammar::CreateDefault()` → `ApplyGrammarChanges({parsed_grammar, context})`.
3. `CreateKeywordHelper({parsed_grammar})` → `CreateTokenizer({*keyword_helper})`.
4. Build `CompiledGrammarRule`s, `BuildTerminalRuleOverrides(*keyword_helper)` (built-ins + your
   `AddTerminalRuleOverride` callbacks), `CreateMatcherFactory({allocator, parsed_grammar, rules, *keyword_helper,
   terminal_rules})`, then `CreateRootMatcher("Program")`, `GetMatcher("TopLevelStatement")`.
5. Construct `CompiledGrammar`; store in `cache` if still empty (two racing first calls may both compile; first wins).

Differences from `CompiledGrammar::Create` that matter: **no `ValidateParsedGrammarRoots`/`CheckReference`** (a missing
reference surfaces as `InvalidConfigurationException("Recipe references rule %s, which doesn't exist in the grammar")`
from `MatcherFactory` only when reachable), **no `ComputeFirstSets`** (every `MightMatch` returns true → no pruning) and
**no `InitializeListChains`** (no ladder grouping, since chains require computed FIRST sets). Correctness is unaffected,
but expect noticeably slower matching than the base grammar (§8). Neither function is virtual, so a dialect cannot
add them back (the passthrough dialect is unaffected in practice — its grammar is tiny).

#### 5.6.2 Overriding built-in terminals in a dialect

Because `CreateMatcherFactoryInput::terminal_rules` is a mutable map handed to you **after** the built-ins were
created, a dialect can *replace* built-in terminals (which a `GrammarChange::AddTerminalRuleOverride` cannot):

```cpp
unique_ptr<MatcherFactory> CreateMatcherFactory(CreateMatcherFactoryInput &input) override {
    input.terminal_rules["StringLiteral"] = make_uniq<MyStringLiteralMatcher>();   // replaces the default
    return DialectExtension::CreateMatcherFactory(input);
}
```

#### 5.6.3 Custom `MatcherFactory`

`MatcherFactory(MatcherAllocator&, const ParsedGrammar&, const compiled_rules_map_t&, const PEGKeywordHelper&,
terminal_rule_overrides_t)`; protected virtual hooks `CreateKeyword`, `CreateList`, `CreateChoice`, `CreateOptional`,
`CreateRepeat` (return derived matchers — the driver honours overrides on derived built-in matchers, tests "Matcher
driver preserves overrides on derived built-in matchers"); protected non-virtual helpers usable from a subclass
constructor *before* `CreateRootMatcher` runs: `AddKeywordOverride` (autocomplete score/extra char),
`AddPackratMemoizedRule`, `SuppressSuggestions`, `LabelRule` (error-message labels). `CreateRootMatcher` itself is not
virtual. Matchers returned by your `Create*` overrides are not marked structural unless you call `SetStructural()`
(documented as "set by MatcherFactory, never for derived matchers"), so they run as opaque processes without FIRST-set
pruning or literal dispatch.

### 5.7 Registration, selection, introspection

| What | How | Notes |
|---|---|---|
| Register a grammar extension | `GrammarExtension::Register(DatabaseInstance&, shared_ptr<…>)` | copy-on-write registry; bumps `GrammarRegistryVersion`; duplicate name → `InvalidInputException` (message has an unformatted `%s`; `// FIXME: we'll want to namespace the GrammarExtension with the extension that added it`, `extension_callback_manager.cpp:91`) |
| Register a dialect | `DialectExtension::Register(DBConfig&, shared_ptr<…>)` | works before DB creation (tests pass a `DBConfig`) or from load (`DBConfig::GetConfig(loader.GetDatabaseInstance())`); empty or duplicate (case-insensitive) name → error |
| Select a dialect | `SET current_dialect = 'name'` (local scope) | compiles eagerly (errors surface at SET); unknown → `Dialect "x" is not installed`; `RESET current_dialect` / `SET current_dialect = NULL` returns to the built-in grammar. There is **no registered `duckdb` dialect** (README says "the built-in dialect is `duckdb`"; `test/sql/table_function/duckdb_dialects.test` shows `duckdb_dialects()` is empty by default and the setting is `NULL`) |
| Activate grammar extensions | `SET active_grammar_extensions = ['a','b']` (local; `VARCHAR[]`, no NULL items, no duplicates, names must exist; composed eagerly so a broken grammar fails the SET) | `RESET`/`NULL` clears the session selection; an explicit empty list opts out of the database default |
| Database default (`main`) | `SET GLOBAL default_grammar_extensions = [...]` | only on a running DB; validated and compiled eagerly |
| Add/remove one (`main`, `v2.0.1`) | `CALL add_grammar_extension('x')`, `CALL remove_grammar_extension('x')` | act on the *effective* selection (session or default) and write the session setting |
| List dialects | `SELECT * FROM duckdb_dialects()` → `dialect_name` | |
| List grammar extensions | `duckdb_grammar_extensions()` → `name, description, active` | |
| List active changes (`main`) | `duckdb_grammar_changes()` → `extension, position, type, rule_name, definition, collapsible, suppress_suggestions, has_code` | intended for clients that parse on their own |
| Verify parse only | `SELECT * FROM check_peg_parser('…')` (autocomplete extension) | `RECOGNIZE_ONLY`; uses the session grammar (dialect-aware) |

### 5.8 Caching and recompilation

* **Base grammar:** `CompiledGrammar::DefaultGrammar()` — process-wide static; `ParserCache::GetMatcher()` keeps a
  per-database reference.
* **Grammar-extension grammars:** `ParserCache::GetMatcher(context, names)` (`parser_context.cpp:119`) — LRU of
  `MAX_CACHED_EXTENSION_MATCHERS = 16` entries keyed by the ordered list of registered (canonical-case) names; compiled
  under `extension_mutex`; compile happens before eviction so a failing grammar never evicts a good one; evicted
  grammars stay alive while sessions hold them. Per session, `ClientConfig::cached_grammar` holds a
  `CachedSessionGrammar` snapshot invalidated by a new selection or a registry-version bump.
* **Dialect grammars:** cached in the `DialectExtension` object forever ("Cache the compiled grammar, since it never
  needs to be invalidated"). The `ClientContext` passed to `ApplyGrammarChanges` is the context of whoever triggered
  the first compile — do not make the grammar depend on session settings.
* **Passthrough grammar:** `ParserCache::GetPassthroughMatcher` lazily creates a `PassthroughDialect` per database.

### 5.9 Thread-safety

`CompiledGrammar` is immutable after construction and shared via `shared_ptr` across connections; every parse uses its
own arenas, token vector and `MatchState`. Hence: matchers, tokenizers and keyword helpers must be logically `const`
(the tokenizer's byte table is built lazily under a `OnceFlag`); `GrammarExtension::GetChanges` may run concurrently
(e.g. `SET GLOBAL default_grammar_extensions` compiles outside the parser-cache lock, `duckdb_grammar_changes()` calls
it too); transform functions must keep per-statement state in the `PEGTransformer`/arenas, never in globals. The
callback registry is copy-on-write with an atomic pointer (`CopyRegistry`/`PublishRegistry`), so registration during
queries is safe.

### 5.10 Dialect × grammar extension × parser extension interaction

* `current_dialect` set ⇒ `active_grammar_extensions`/`default_grammar_extensions` are **not applied**; the dialect's
  grammar is used as is. To combine, a dialect can apply registered grammar extensions itself inside
  `ApplyGrammarChanges` (`ExtensionCallbackManager::Get(input.context).FindGrammarExtension(name)` →
  `for (auto &c : ext->GetChanges()) c.Apply(input.parsed_grammar);`) — but the result is cached forever.
* While `CONNECT`-ed (`client_config.connected_grammar`), neither applies; the attached database decides
  (`AttachedDatabase::GetConnectedGrammar`, default passthrough).
* `ParserExtension::parser_override` runs before PEG regardless of dialect (if allowed by
  `allow_parser_override_extension`); `ParserExtension::parse_function` runs after a PEG failure regardless of dialect.

### 5.11 Passthrough dialect

`PassthroughDialect` (`NAME = "passthrough"`, not registered in the dialect registry) is the grammar used while a client
is `CONNECT`-ed to a database that parses nothing locally:

```
Statement            <- DisconnectStatement / PassthroughStatement
PassthroughStatement <- PassthroughToken+
```

`DISCONNECT` stays interpreted; everything else becomes a `PassthroughStatement` whose `query` is the verbatim
statement text (statement boundaries are still DuckDB's tokenizer + `TopLevelStatement`, so `'a;b'` stays one
statement). It doubles as the canonical small example of `ReplaceRule` with a preserved transform, a terminal override,
and a custom `TransformProcess`.

---

## 6. Tokenizer customisation

### 6.1 What the base tokenizer does (`base_tokenizer.cpp:446`)

| Input | Behaviour | Hookable? |
|---|---|---|
| `'…'` with `''` doubling | `STRING_LITERAL` (whole token incl. quotes) | `BackslashEscapesStringLiterals()` makes `\` escape the next char in *all* strings (default only `E'…'`) |
| `E'…'`, `N'…'`, `X'…'`, `B'…'` (any case) | prefixed `STRING_LITERAL` | no |
| `$tag$…$tag$`, `$$…$$` | `STRING_LITERAL`; `$1` → `$` operator + number; `$name` → `$` operator | no |
| `"…"`, `` `…` `` with doubling | `IDENTIFIER` | `IsQuotedIdentifierDelimiter(char)` — open and close delimiter must be the **same** byte |
| `--…EOL`, nested `/* … */` | dropped (set `preceded_by_newline` / `preceded_by_block_comment`) | no |
| `;` | `OnStatementEnd` → `TERMINATOR ";"` | via a custom `TokenizerBehavior` only |
| words `[A-Za-z_\x80-\xff][A-Za-z0-9_$\x80-\xff]*` | `KEYWORD` if the literal table flags it as a keyword, else `IDENTIFIER` | via keyword helper / grammar |
| numbers: digits, `.`, `e/E[+-]`, `_` between digits; leading `.5` | `NUMBER_LITERAL` (malformed ones like `1.2.3` get token class 0 and match nothing) | no |
| `( ) { } [ ] , ? #` and `:` | single-byte operators; `::` and `:=` compound | no |
| runs of `+ - * / % ^ < > = ~ ! @ & |` | one `OPERATOR` token; split at `--` and `/*`; PostgreSQL rule: trailing `+`/`-` trimmed unless the run contains one of `` ~ ! @ # % ^ & | ` ? `` | `PushOperatorToken(behavior, start, end)` |
| end of input | `HandleLastToken` → `behavior.OnLastToken` | `HandleLastToken` |
| everything | — | `TokenizeInput(TokenizerBehavior&)` is virtual: full replacement |

### 6.2 Hooks (`inc/tokenizer/tokenizer.hpp`)

```cpp
class Tokenizer {
public:
    explicit Tokenizer(const PEGKeywordHelper &keyword_helper);
    virtual bool TokenizeInput(TokenizerBehavior &behavior) const;                 // full replacement possible
protected:
    virtual bool BackslashEscapesStringLiterals() const;                           // default false
    virtual bool IsQuotedIdentifierDelimiter(char character) const;                // default '"' or '`'
    virtual void PushOperatorToken(TokenizerBehavior &behavior, idx_t start, idx_t end) const;
    virtual void HandleLastToken(TokenizerBehavior &behavior, TokenizeState state, const string &sql, idx_t last_pos) const;
};
```

`test/api/test_dialect_extension.cpp:30` (`HookTokenizer`) exercises all three small hooks, e.g. splitting `>>=` into
`>` `>=` inside `PushOperatorToken` with two `behavior.PushToken(…, TokenType::OPERATOR)` calls. Return the tokenizer
from `DialectExtension::CreateTokenizer` as `make_uniq<MyTokenizer>(input.keyword_helper)`; it then serves parsing,
autocomplete, highlighting, `sql_tokenize` and the shell's completeness check.

### 6.3 Limitations

* **Comments:** `--` and `/* */` are fixed; `#` is an operator (used by `PositionalExpression <- '#' NumberLiteral`).
  MySQL `#`-comments or `//` comments require overriding `TokenizeInput` entirely.
* **Quoting:** the byte table is built once (`GetByteTables`, `OnceFlag`) and checks `IsQuotedIdentifierDelimiter`
  *before* single-byte operators, so returning true for `[` would open and close on `[`. Bracket identifiers
  (`[a b]`) are impossible via the hook. Even with a custom tokenizer, `IdentifierMatcher::IsQuoteDelimiter`
  (`"`/`` ` `` only) and `ParserTokenizerBehavior::IsEmptyQuotedIdentifier` are hard-coded; a new delimiter needs
  replacement identifier matchers via `CreateMatcherFactoryInput::terminal_rules` (§5.6.2) for *every* identifier
  terminal you care about.
* **Double-quoted strings** (`"abc"` as a string, Spark/MySQL style) cannot be expressed without replacing the
  tokenizer and the identifier/string matchers.
* **Backslash escapes:** `BackslashEscapesStringLiterals()` only changes where a string *ends*; `StringLiteralMatcher`
  strips quotes and un-doubles `''` but does **not** decode `\n`, `\'`, … (only `E'…'` strings are decoded by
  `StringLiteralParseResult`). Decode in a replacement `StringLiteral` matcher (e.g. produce a
  `StringLiteralParseResult` with `SpecialStringCharacter::ESCAPE_STRING`, whose constructor decodes) — sketch, verify.
* **Numeric suffixes / hex:** `10L`, `1.5D`, `10BD` tokenize as number + word; `0x1F` as `0` + `x1F`. Handle them in
  the grammar (`NumberLiteral 'L'`) or with a custom terminal matcher that checks adjacency
  (`token.offset + token.length == next.offset`) — the grammar itself is whitespace-insensitive, so `10 L` would match
  too.
* **Operators:** only characters in `+-*/%^<>=~!@&|` form multi-char operators; `||`, `|>`, `->>`, `@>` are single tokens
  automatically, but `?|` is `?` + `|` (single-byte `?`). Trailing `+`/`-` trimming may split operators like `*-`.
* **Parser vs other behaviours:** errors for unterminated strings/identifiers/comments are thrown by
  `ParserTokenizerBehavior`; other behaviours (autocomplete, highlight, completeness) tolerate them.

---

## 7. Generated-code pipeline (in-tree changes)

`make parser-grammar` (`Makefile:932-937`) installs PyYAML into the format venv and runs `scripts/parser/build_grammar.sh`:
(1) `inline_grammar.py --grammar-file` → `inlined_grammar.gram` (`common.gram`, one rule per keyword list, then the
other `.gram` files sorted; unused/undefined-rule and keyword checks); (2) `inline_grammar.py` → `inlined_grammar.hpp`
(`INLINED_PEG_GRAMMAR[]`) and `keyword_map.cpp`; (3) `generate_transformer_trampoline.py --write` (also `--report`,
`--grammar <file>`) → `transform_generated_trampoline.cpp`, the marker blocks in `peg_transformer.hpp`,
`peg_rule_id.{hpp,cpp}`, and the marker blocks in `compiled_grammar.cpp` (terminal overrides), `matcher_factory.cpp`
(packrat list, labels) and `peg_transformer_factory.cpp` (collapsible, depth); (4) `make format-parser-grammar`.

Config: `grammar_types.yml` (`{type, rules}` categories, `overrides`, `additional_transform_result_types`,
`excluded_rules`, `matcher_rule_overrides`, `packrat_memoized_rules`, `collapsible_rules`,
`expression_depth_{nesting,chain}_rules`, `rule_labels`) and `transformer_trampoline.yml` (`mode: excluded | forward |
manual | manual_finalize`). New in-tree rule: edit `.gram`, add its type (or exclude it), `make parser-grammar`,
implement the printed `TransformFoo(PEGTransformer&, typed children…)` in the matching `transform_*.cpp`, rerun.
`-DPEG_PARSER_SOURCE_FILE="…"` makes `CreateDefault` read the grammar from disk (`parsed_grammar.cpp:5-9`).

**Not available to extension authors:** typed bodies, frame plans or `PEGRuleId` constants for runtime rules
(`PEGRuleIdFromString` returns `INVALID`; runtime IDs are per grammar — look rules up by name); stable `PEGRuleId`
values (renumbered on every grammar change); the generated packrat/label/collapsible/depth lists (grammar extensions
can only set `collapsible` and `suppress_suggestions`; dialects can also `SetExpressionDepth` and, via a custom
`MatcherFactory`, `AddPackratMemoizedRule`/`LabelRule`); a stable C++ ABI (the static `PEGTransformerFactory::Transform*`
bodies are callable only when built against the identical DuckDB version, and many helpers lack `DUCKDB_API`, which
matters on Windows). Prefer `transformer.Transform<T>(node)` on built-in rule nodes.

---

## 8. Performance

* **Packrat** only for 9 rules (`v2.0.0`: 7, `v2.0.1`: 8), deliberately selective. Unmemoized extension rules that share
  long prefixes across alternatives can backtrack expensively — factor prefixes or reference memoized rules
  (`Expression`, `TableRef`, `SelectParens`).
* **FIRST/ONE/SECOND pruning**, `LiteralChoiceMatcher` O(1) dispatch and ladder **list chains** avoid most failed
  attempts; custom matchers without `InitializeFirstSet`, and all dialect grammars (§5.6.1), lose pruning.
* **Collapsing** removes ladder nodes from parse results and transform frames.
* **Arenas** (parse results, processes, packrat, transformer) start at `PARSER_ARENA_INITIAL_CAPACITY`
  (`matcher.hpp:534`); on `main` they come from `BufferAllocator` and count against `memory_limit`
  (`test/sql/parser/peg_memory_limit.test`: a 400 000-element list under 16 MB fails with `Out of Memory Error: While
  parsing SQL`, and memory returns to baseline).
* **Tokenizer**: one pass, 256-entry byte classes, 32-byte block skipping, literal lookups pre-filtered by
  first-byte/prefix/length bitmaps.
* **Errors are expensive**: hints re-parse several times (skipped > 5000 tokens).
* **Depth**: matcher and built-in transforms use explicit stacks; `deep_nesting.test` parses 10 000 nested parentheses
  with `max_expression_depth=1000000`.
* **Slow grammar patterns**: alternatives re-parsing the same leading rule, expensive `Expression`-led alternatives
  before cheap keyword-led ones, repetition over nullable rules, early catch-alls, opaque custom matchers in hot paths,
  and using a dialect where a grammar extension suffices.

---

## 9. Pitfalls and gotchas (from code and comments)

1. `!` lookahead is ignored (`peg_parser.cpp:129` FIXME) — `!A` *consumes* `A`.
2. Regex atoms throw when compiled (`matcher_factory.cpp:104`); use terminal overrides.
3. Rule names are `[A-Za-z0-9]+` — no underscores.
4. A newline ends a rule unless the line ends with `/` or a bracket is open.
5. A literal matches exactly one token; escapes keep the backslash; `'x'i` is rejected.
6. Alternatives added to dispatching choices must be named rules with a transform returning the parent's type;
   anonymous alternatives hit `No transform process registered for rule ''`.
7. `LiteralExpression`, `LikeVariations`, `PrefixOperator`, `ColId`, `ColLabel`, `ConstantLiteral` finalizers switch on
   alternative names — extend `SingleExpression`/`TypeVariations`/… or replace the transform.
8. `ReplaceRule` drops the transform unless passed, and resets collapsible/suppress/depth →
   `No transform process found for rule '%s'` at transform time.
9. `SetTransformProcess` resets `collapsible` (test "Overriding a transform opts its rule out of collapsing").
10. Grammar extensions cannot override built-in terminals (`Terminal rule override for '%s' already exists`); dialects
    can through `CreateMatcherFactoryInput::terminal_rules`.
11. A keyword in both reserved and unreserved rules is still an identifier; removing from `UnreservedKeyword` requires
    removing from `BareLabelKeyword`; keyword rules may contain only literals, references and choices.
12. Static, dialect-blind keyword users: `Parser::Tokenize`, `Parser::IsKeyword`, `Parser::KeywordList`
    (`duckdb_keywords()`), `KeywordHelper::RequiresQuotes`/`SQLIdentifier` (AST `ToString()` quoting), `FormatSQL` —
    all `DuckDBKeywordHelper::Instance()`.
13. Dialect compile skips FIRST sets, list chains and reference validation (§5.6.1) — slower, later errors.
14. A dialect grammar is cached forever per object; `GrammarChangesInput::context` is the first caller's.
15. `current_dialect` disables grammar extensions for the session.
16. `TopLevelStatement`'s shape is hard-coded in `TransformTopLevelStatement`.
17. `ParseIterator` tokenizes a multi-statement string once: a dialect *tokenizer* selected mid-string does not apply
    to the rest of that string (literal ids do refresh).
18. Transform result types must be registered (`DUCKDB_REGISTER_TRANSFORM_RESULT_TYPE`).
19. On `v2.0.0` and `v2.0.1`, pass only rule-bearing nodes to `Transform`/`PushChild`; `main` unwraps wrappers.
20. New word literals are identifiers to the tokenizer unless categorised; ordered choice decides
    (`SELECT DIALECT_DEMO` without the dialect is a *Binder* error).
21. Unknown operator tokens already parse as generic infix/prefix operators; a separator operator like `|>` can be
    swallowed unless the following word is reserved (why the pipe demo reserves `EXTEND`/`AGGREGATE`).
22. `GetChanges()` runs repeatedly and concurrently — keep it pure.
23. Grammar-extension names are global per database (FIXME about namespacing, `extension_callback_manager.cpp:91`;
    the duplicate-name message contains an unformatted `%s`).
24. README inaccuracies: there is no built-in `duckdb` dialect; only reserved/unreserved exclusivity is enforced among
    keyword lists.
25. Extension rules have no error labels; long expected-lists collapse to nothing (> 8 items).
26. Remaining in-tree TODOs (`transform_create_index.cpp:73`, `transform_alter.cpp:306`) do not affect extensions.

---

## 10. Recipe: building a dialect extension

### 10.1 Decide: grammar extension or dialect?

Use a **`GrammarExtension`** when you only add/alter syntax on top of DuckDB SQL and want it composable with other
extensions and fast (FIRST sets). Use a **`DialectExtension`** when you need a different tokenizer, keyword policy,
identifier/string matchers, `dialect_compatibility_mode`, `SetExpressionDepth`, or control over packrat/labels.

### 10.2 Code (grounded in `loadable_dialect_extension_demo.cpp`; extended parts marked *sketch*)

```cpp
#include "duckdb.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/peg/dialect_extension.hpp"
#include "duckdb/parser/peg/parsed_grammar.hpp"
#include "duckdb/parser/peg/tokenizer/tokenizer.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"

using namespace duckdb;

static arena_ptr<TransformResultValue> FinalizeHello(PEGTransformer &transformer, ParseResult &) {
    return transformer.MakeResult<unique_ptr<ParsedExpression>>(ConstantExpression::String("hello"));
}
static arena_ptr<TransformProcess> StartHello(PEGTransformer &transformer, ParseResult &parse_result) {
    return transformer.MakeProcess<FinalizeTransformProcess>(transformer, parse_result, FinalizeHello);
}

// sketch: Spark-like backslash-terminated strings (decoding still needs a StringLiteral matcher, §6.3)
class MyTokenizer final : public Tokenizer {
public:
    explicit MyTokenizer(const PEGKeywordHelper &helper) : Tokenizer(helper) {}
protected:
    bool BackslashEscapesStringLiterals() const override { return true; }
};

class MyDialect final : public DialectExtension {
public:
    MyDialect() : DialectExtension("my_dialect", DialectCompatibilityMode::SPARK) {}

    void ApplyGrammarChanges(GrammarChangesInput &input) override {
        auto &g = input.parsed_grammar;
        // 1. new expression atom (exactly the demo pattern)
        g.AddRule("HelloExpression <- 'HELLO_DIALECT'", StartHello);
        g.PrependChoice("SingleExpression", "HelloExpression");
        // 2. keyword policy: ALL becomes unreserved (binder SPARK mode handles ORDER/GROUP BY ALL)
        auto is_all = [](const PEGExpression &e) {
            return e.type == PEGExpression::Type::LITERAL && StringUtil::CIEquals(e.text.GetString(), "ALL");
        };
        g.RemoveChoice("ReservedKeyword", is_all);
        g.AddChoice("UnreservedKeyword", "'ALL'");
    }
    unique_ptr<Tokenizer> CreateTokenizer(CreateTokenizerInput &input) override {
        return make_uniq<MyTokenizer>(input.keyword_helper);
    }
};

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(my_dialect, loader) {
    auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
    DialectExtension::Register(config, make_shared_ptr<MyDialect>());
}
}
```

Steps:

1. **Pick hook rules** from §3.8 and confirm the result type in `scripts/parser/grammar_types.yml` for your exact
   DuckDB version. Add a *named* rule per alternative and attach a transform producing that type.
2. **Keywords:** for every new word decide its category (§4.3). Keep invariants (bare-label ⊆ unreserved ∪ colname).
3. **Transforms:** start with `FinalizeTransformProcess`; navigate with `Cast<ListParseResult>()`, `Child<…>(i)`,
   `ExtractParseResultsFromList`, `ExtractResultFromParens`; delegate built-in sub-rules with
   `transformer.Transform<T>(node)`; print `parse_result.ToString()` while developing. Register custom result types.
4. **Tokenizer / matchers** only if needed (§6, §5.6.2). Give custom atomic matchers an `InitializeFirstSet` where
   possible.
5. **Depth:** for recursive expression constructs call `g.SetExpressionDepth("MyRule", ExpressionDepthKind::NESTING)`.
6. **Register** in the load function (dialects: `DBConfig&`; grammar extensions: `DatabaseInstance&`).

### 10.3 Build wiring

*In-tree test extension* (`test/extension/CMakeLists.txt:45-52`):

```cmake
build_loadable_extension_directory(
  loadable_dialect_extension_demo "CPP" test/extension "default-version" "" ${PARAMETERS}
  loadable_dialect_extension_demo.cpp)
```

*Out-of-tree extension* (extension-template layout; `extension/extension_build_tools.cmake:806`): in your
`extension_config.cmake`

```cmake
duckdb_extension_load(my_dialect SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR} LOAD_TESTS)
# optionally: duckdb_extension_statically_link(my_dialect)
```

and in its `CMakeLists.txt` `build_static_extension(my_dialect " " ${SRC})` + `build_loadable_extension(my_dialect " "
${SRC})` (both take `NAME PARAMETERS` then sources: `extension_build_tools.cmake:497` and `:413`). Build
with the matching DuckDB submodule/tag (this repository: `v2.0.1`) — the C++ API used here differs between `v2.0.0`,
`v2.0.1` and `main` (§12). The
`autocomplete` extension (`extension/autocomplete/CMakeLists.txt`, `build_extension_library(autocomplete …)`) shows an
in-tree extension that consumes the PEG matcher read-only.

### 10.4 Tests

sqllogictest (pattern of `test/extension/test_loadable_dialect_extension.test`):

```
# name: test/sql/my_dialect.test
# group: [my_dialect]

require my_dialect

query I
SELECT count(*) FROM duckdb_dialects() WHERE dialect_name = 'my_dialect';
----
1

statement error
SELECT HELLO_DIALECT;
----
<REGEX>:Binder Error:.*HELLO_DIALECT.*

statement ok
SET current_dialect = 'my_dialect';

query T
SELECT HELLO_DIALECT;
----
hello

query T
SELECT current_setting('dialect_compatibility_mode');
----
SPARK

statement ok
RESET current_dialect;
```

(The in-tree demo instead uses `require skip_reload` + `LOAD '{BUILD_DIRECTORY}/test/extension/<name>.duckdb_extension'`.)
Also useful: `SELECT * FROM check_peg_parser('…')` (with `autocomplete` loaded) to test recognition without binding,
`sql_auto_complete('…')` for suggestions, error-message tests (`statement error` with `Parser Error: syntax error at or
near "…"`), multi-statement strings, `SET current_dialect` from several connections, and C++ unit tests modelled on
`test/api/test_dialect_extension.cpp` (`DBConfig config; DialectExtension::Register(config, make_uniq<MyDialect>());
DuckDB db(nullptr, &config);`).

---

## 11. Autocomplete & tooling reuse of the matcher

`GenerateAutoCompleteSuggestions(AutoCompleteCatalogProvider&, sql, AutoCompleteParameters&)`
(`autocomplete_core.cpp:196`) tokenizes with `AutoCompleteTokenizerBehavior` (terminator `END_OF_INPUT_AUTOCOMPLETE`,
`OnStatementEnd` clears tokens so only the last statement is completed), runs `ProgramMatcher()` in `RECOGNIZE_ONLY`
mode with a packrat cache, and collects `MatcherSuggestion`s emitted when matchers reach the autocomplete cursor
(keywords from `KeywordMatcher`, categories from identifier matchers, labels from labelled rules). The provider
(`autocomplete_catalog_provider.hpp`) supplies catalog names and `GetCompiledGrammar()` (the extension returns
`CompiledGrammar::Get(context)`, so dialects and grammar extensions are honoured). `extension/autocomplete` registers
`sql_auto_complete`, `check_peg_parser`, `sql_tokenize` and `format_sql` (`FormatSQL` uses the static DuckDB keyword
helper). `Parser::IsQueryComplete` (shell continuation) runs `TopLevelStatementMatcher()` of the session grammar on a
`CompletenessTokenizerBehavior` token stream.

---

## 12. `v2.0.0` → `v2.0.1` → `main` differences relevant to extension authors

Unchanged across all three: `grammar_extension.hpp`, `dialect_extension.{hpp,cpp}`, `passthrough_dialect.cpp`, the dialect
demo, the `GrammarChange` factory set, `FinalizeTransformProcess`, `GeneratedTransformProcess`,
`DUCKDB_REGISTER_TRANSFORM_RESULT_TYPE`, and the result types of the main hook rules.

| Feature | v2.0.0 | v2.0.1 | main |
|---|---|---|---|
| `PEGRuleId`, `GetRule(PEGRuleId)`, runtime rule IDs | — | ✓ | ✓ |
| Planned trampolines (`TransformFrameOps::plan`) | 3-field ops | ✓ | ✓ |
| `ParseResult` position API | public `optional_idx offset` | `GetOffset()` | `GetOffset()`/`GetLength()`/`GetLocation()` |
| `TransformInput::Unwrap` (wrapper nodes accepted) | — | — | ✓ |
| `TokenIterator::Source()` | — | ✓ | ✓ |
| List chains (`InitializeListChains`) | — | ✓ | ✓ |
| `add_grammar_extension` / `remove_grammar_extension` | — | ✓ | ✓ |
| `default_grammar_extensions`, registry-version recomposition | — | — | ✓ |
| `duckdb_grammar_changes()`, `GrammarChange::{Collapsible,SuppressSuggestions,HasCode,TypeName}` | — | — | ✓ |
| Syntax-error hints, `LabelRule` labels | — | — | ✓ |
| Parse arenas charged to `memory_limit` | — | — | ✓ |
| Packrat rules | 7 | 8 (+`ParensTableRef`) | 9 (+`SelectParens`) |
| `DottedName`, `ReservedTableFunctionName` terminals | — | ✓ | ✓ |
| Tokenizer internals (`PushWordToken`, `StandardByteClass`; public hooks unchanged) | — | — | ✓ |
| Statement slicing / extension fallback | previous-start slicing; fallback in a catch per statement | consumed-offset slicing | consumed-offset slicing; fallback on match failure **and** on transform `ParserException` |
| Grammar demo | pipe syntax | | + `wrapped_transform_nodes`, `block_statement_syntax` |

Porting `v2.0.0` → `main`: `.offset` → `GetOffset()`; wrapper nodes may now be passed to `Transform<T>`; keep looking
rules up by name; `TransformFrameOps` aggregates get a value-initialised fourth field (`plan = nullptr`); syntax-error
texts gained hint lines, so match `statement error` output by prefix or `<REGEX>`.
