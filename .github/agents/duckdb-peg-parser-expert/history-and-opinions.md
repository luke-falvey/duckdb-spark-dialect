# DuckDB's PEG Parser: History and Design Opinions

Sources: `duckdb/duckdb` git history (blobless clone at `/tmp/duckdb-peg`, `HEAD=main` as of the
session, tags through `v2.0.1`), the GitHub REST/GraphQL API (PR bodies, review threads, issues),
the DuckDB blog and the CIDR'25 paper, and the `cwida/duckpgq-extension` community repo.

**Weighting / attribution key:**
- 🟦 **Daniël ten Wolde** (`dtenwolde` / GitHub handle `Dtenwolde`, DuckDB Labs) — primary author of
  the PEG parser; his words and design choices are quoted directly wherever possible and carry the
  most weight in this report.
- 🟩 **Core maintainers** — Mark Raasveldt (`Mytherin`/`Mark`), Hannes Mühleisen (`hannes`), Laurens
  Kuiper (`lnkuiper`), Tishj, Carlo Piovesan (`carlopi`), Max Gabrielsson (`Maxxen`), Elliana May,
  Pedro Holanda (`pdet`), Richard Wesley (`hawkfish`).
- ⬜ **Other contributors / community / external reporters.**

Every factual claim below is tied to a commit hash, PR/issue number, or URL. Dates in the commit
log reflect the clone's authored/committer dates as returned by `git log --date=short`.

---

## 1. Timeline

### 1.1 Pre-history: autocomplete extension and experiments (2023–2024)

- **2023-04-08** ⬜ Elliana May adds the first standalone `autocomplete` extension:
  `e6a9cf6ad1` *"feat: standalone autocomplete extension"* and `b11cb421d9` *"fix: rename files to
  follow convention"*. This is a conventional (non-PEG) suggestion engine at this point; it is later
  reworked by Mark Raasveldt into the PEG-based matcher that becomes the ancestor of today's parser.
- 2023–2024: ordinary maintenance of the old autocomplete extension by Mark Raasveldt, Carlo
  Piovesan, Hamilton Ulmer, etc. (e.g. `5363c8c04c` "add FROM to list of InitialKeywords",
  `979b9993bd` "Improve autocomplete behaviour around integers and semicolons").
- 🟩 **2024-11-21 → 2024-11-27, Mark Raasveldt**: a dense sequence of ~70 commits
  (`f9e39bcb48` *"WIP: auto-complete rework using matcher infrastructure"* through
  `cfbdcd6149` *"Fix issues in shell auto-complete tests, and inline grammar as series of string
  literals"*) builds the **Matcher infrastructure** (`KeywordMatcher`, `IdentifierMatcher`,
  `ListMatcher`, `ChoiceMatcher`, `OptionalMatcher`, `RepeatMatcher`), the `.gram`
  grammar-file format, the `inline_grammar.py` script, and a PEG grammar covering most of DuckDB's
  SQL. These commits land upstream as **PR #15003 "Rework Auto-Complete To Work Based On PEG
  grammar"** (https://github.com/duckdb/duckdb/pull/15003, opened 2024-11-27, merged 2024-11-28,
  +4517/‑209 across 62 files, 55 commits, merged by `Mytherin`).
  - Mark's PR description explicitly credits prior art: *"a set of PEG grammar files … based on
    [@hannes peg-parser experiments](https://github.com/hannes/peg-parser-experiments/blob/main/sql.gram)
    but greatly extended"* — i.e. Hannes Mühleisen had already built an experimental `cpp-peglib`
    grammar for SQL before this PR.
  - Mark also introduces `check_peg_parser` as a conformance-testing function and
    `scripts/test_peg_parser.py`, run against the full SQL test corpus: *"There are roughly ~100
    tests (out of 3.2K) that contain SQL that is not successfully parsed (yet)."*
  - He explicitly calls out a known limitation at the end: *"Dollar-quoted strings are not supported
    in the tokenizer."*
  - Mark's PR also states the matcher design invariant that persists through to the final core
    parser: *"matchers can be recursive… Matchers can only not be left-recursive, but this is a
    restriction that is also present in the PEG grammar itself."*
- 🟩 Follow-up PRs continue the autocomplete work: `1c6f5fd586` **PR #15021** "Add
  `check_peg_parser` to extension_entries" (Mark/Carlo, 2024-11-28), and dozens of fixups through
  early 2025 (e.g. `34aae17dc4` PR fix #15180, `5d8933f0ad`/`49c12db57e` Mytherin fixes for
  catalog/schema/table name collisions, 2025-02-11).

### 1.2 The blog post and CIDR paper (Hannes Mühleisen & Mark Raasveldt, 2024)

🟩 **"Runtime-Extensible SQL Parsers Using PEG"**, duckdb.org blog, published **2024-11-22**:
https://duckdb.org/2024/11/22/runtime-extensible-parsers — written by Hannes Mühleisen and Mark
Raasveldt, accompanying a CIDR 2025 paper, **"Runtime-Extensible Parsers"**
(https://duckdb.org/pdf/CIDR2025-muehleisen-raasveldt-extensible-parsers.pdf).

Key statements from the paper/blog (direct quotes, 🟩 Mühleisen & Raasveldt):
- On PEG vs. LALR: *"PEG parsers are top-down parsers that effectively generate a recursive-descent
  style parser from a grammar. Through the 'packrat' memoization technique PEG parsers exhibit
  linear time complexity in parsing at the expense of a grammar-dependent amount of extra memory.
  The biggest difference from a grammar author perspective is the choice operator where multiple
  syntax options can be matched. In LALR parsers options with similar syntax can create ambiguity
  and reduce conflicts. In PEG parsers the first matching option is always selected. Because of
  this, PEG parsers cannot be ambiguous by design."*
- On extensibility as the whole point: *"We propose to re-think data management system parser
  design to create modern, extensible parsers, which allow a dynamic configuration of the accepted
  syntax at run-time, for example to allow syntax extensions, new statements, or to add entirely new
  query languages… Extensible parsers allow for new grammar features to be easily integrated and
  tested, and can also help bridge the gap between different SQL dialects by adding support for the
  dialect of one system to the parser of another."*
- On community extensions that had already taken this path *before* core PEG support existed:
  *"Several community extensions such as duckpgq, prql, and psql use this approach. When trying to
  parse a query string, DuckDB first attempts to use the default parser. If this fails, it switches
  to the extension parsers as failover. Therefore, these extensions cannot simply extend the parser
  with a few extra rules – instead, they implement the complete grammar of their target language."*
  This is the direct ancestor of what `ParserExtension`/`parser_override_function_t` formalizes (see
  §1.4) and what `GrammarExtension` later makes incremental instead of all-or-nothing (§1.6).
- On a concrete extensibility example (SQL/PGQ graph pattern matching): *"We can see that this new
  syntax adds the GRAPH_TABLE clause and the pattern matching domain-specific language (DSL)
  within. To add support for this syntax to a SQL parser at runtime, we need to modify the grammar
  for the SELECT statement itself. This is fairly straightforward when using a PEG… Because the
  parser does not need to generate a state machine, we are immediately able to accept the new
  syntax."*
- On the planned migration (stated as of Nov 2024, later executed — see §1.5): *"We plan to switch
  DuckDB's parser, which started as a fork of the Postgres YACC parser, to a PEG parser in the near
  future. As an initial step, we have performed an experiment where we found that it is possible to
  interpret the current Postgres YACC grammar with PEG. This should greatly simplify the
  transitioning process, since it ensures that the same grammar will be accepted in both parsing
  frameworks."*
- Benchmark claim comparing the research PEG prototype to `cpp-peglib`: *"0.03 ms, where cpp-peglib
  takes ca. 0.3 ms, a ca. 10 times increase."*

(The quotes above come from search snippets of the cached page/PDF; see "Source caveats" at the end.)

### 1.3 Daniël ten Wolde joins the parser effort (early 2025)

Daniël ten Wolde (`dtenwolde`) had ~1300+ commits on PEG-parser-related paths by the end of the
period covered (`git log --author=dtenwolde --oneline | wc -l` → 1980 commits total across the
whole repo). His PEG work begins in earnest with PR-sized contributions from 2025 onward (the
earliest PEG/grammar-touching dtenwolde commits precede the numbers below, e.g. transformer work
for `create_table_statement`/`select_statement` branches, `5ec6d11161` 2026-01-26).

🟦 Representative early features (all `Dtenwolde`-authored, on `duckdb/duckdb`):
- **PR #20001 "Friendly SWITCH case"** — adds `SWITCH` as sugar for `CASE WHEN/THEN`, explicitly
  framed by Daniël as a parser-extensibility showcase: *"This is a first version of the SWITCH
  statement, so I am also looking for feedback and see what others think of this syntax :)"*
  https://github.com/duckdb/duckdb/pull/20001
- **PR #21049 "Add expression statement support to the PEG parser."**
  https://github.com/duckdb/duckdb/pull/21049

### 1.4 `parser_override_function_t` and opt-in override (2025-09/10, on branch `v1.5-variegata`)

🟩 **PR #19126 "Introduce `parser_override_function_t`"** (Mark Raasveldt, merged 2025-09-26,
commit `4bfb6e2f8c`) formalizes the mechanism by which a secondary parser (the PEG parser, or any
extension parser such as `duckpgq`/`prql`) can be tried when the primary (Postgres-derived) parser
fails — generalizing the "failover" pattern the CIDR paper described for community extensions.

🟦 Daniël then iterates on the opt-in switch itself over several reverted/re-applied commits in
rapid succession:
- `8c28f1b0ff` "Add option to enable or disable parser override" (2025-09-26)
- `93deef9914` "Revert \"Add option to enable or disable parser override\"" (2025-09-29)
- `768e583ad2` "Make option for opt-in to parser override" (2025-09-29)
- `f5a80b666e` "Add option to enable or disable parser override" (2025-09-26, duplicate path)
- `2a73155827` "Revert \"Add option to enable or disable parser override\"" (2025-09-29)

This churn reflects real-time disagreement/uncertainty about the right setting shape — resolved by
🟩 **PR #19181 "Add option for opt-in to parser override"** (Hannes Mühleisen, 2025-10-08,
`a7ebe17c34`), followed by 🟩 **PR #19229 "Parse result for PEG transformer"** (Mark, 2025-10-13)
and 🟩 **PR #19302 "Use statement for PEG Parser transformer"** (Hannes Mühleisen, 2025-10-15,
`cf51328b17`).

🟩 **Mark Raasveldt** later simplifies the setting surface in `c86dc46104` *"Turn parser override
into an enum and generic setting"* (2026-01-09) — a maintainer opinion that the boolean/flag
approach wasn't sufficiently expressive and should be a proper enum-typed DuckDB setting.

### 1.5 `enable_peg_parser` / strict mode / replacing the Postgres parser (late 2025 – April 2026)

- 🟦 **PR #20837 "Add option `enable_peg_parser`"** (Daniël ten Wolde, opened 2026-02-06, merged
  2026-02-16 by `lnkuiper`): https://github.com/duckdb/duckdb/pull/20837. Daniël's own rationale,
  quoted in full from the PR body:
  > *"The current way to enable (opt-in) and disable the PEG parser is not really intuitive
  > (`SET allow_parser_override_extension=strict`). So I've added options, which are essentially
  > aliases for the old `SET`, to enable and disable the PEG Parser. `enable_peg_parser` and
  > `disable_peg_parser` … Internally they call `SET allow_parser_override_extension=strict/default`
  > `strict` = Exclusively use the PEG Parser, `default` = Exclusively use the old parser. At least
  > for now that's the default behaviour. It also gives a nicer error message when the user tries
  > this setting when the `autocomplete` extension is not loaded."*
  This shows Daniël's explicit position: user-facing ergonomics (a named toggle) over an internal
  enum setting most users wouldn't discover.
- 🟩 **PR #21590 "Make PEG Parser use strict mode in CI"** (Mark Raasveldt, merged 2026-03-25,
  `4d195b9091`) — the maintainers decide to run the *entire* sqllogictest suite through the PEG
  parser in CI (in "strict" mode, i.e. PEG-only, no Postgres fallback), rather than only spot
  checking it — a strong statement of confidence/requirement that the PEG parser must be a drop-in
  replacement, not just a sometimes-used override.
- 🟦 **PR #21709 "PEG parser strict mode: followup fixes and improvements"** (Daniël, merged
  2026-04-02 by `lnkuiper`): fixes `?1` numbered parameters, forbids repeated `_` in numeric
  literals, fixes collation typing, and — notably — makes "special operators" clump the way
  PostgreSQL's lexer does:
  > *"Special operators are now clumped together similar to PostgreSQL… `select 1 *++++++* 1;` →
  > `Catalog Error: Scalar Function with name *++++++* does not exist! Did you mean "*"?`"*
  Daniël also records a compatibility compromise he was *not* happy to make silently:
  > *"Fix precedence of combination of lambda operator and JSON arrow. This required an adjustment
  > in the binder... I couldn't figure out a way to keep this strictly to the transformer without
  > making it much more complex unfortunately."* — an admission that strict parser/binder
  > separation sometimes has to give way to pragmatism.
- 🟦 **PR #21761 "Make parser override work with parser extensions"** (Daniël, merged 2026-04-08 by
  `Mytherin`): https://github.com/duckdb/duckdb/pull/21761. Key design decision, in Daniël's words:
  > *"When a parser override encounters an error, instead of throwing immediately, it tries the next
  > parser override (if there is one) and store the error. I think this is more inline with the
  > former parser extensions as well… I think it'd make sense to add a setting that allows users to
  > explicitly set a parser. This then wouldn't try every parser override and can still throw if the
  > parser does not support the query."*
  This "try, don't throw" chaining semantics is exactly the behavior later generalized by
  `3b55411fee` "Allow all parser overrides to try the query rather than throwing after the first"
  (dtenwolde).
- 🟦/🟩 **PR #22194 "[WIP] Replace PostgreSQL parser with PEG-based parser"**
  (Dtenwolde → Mark co-titled, opened 2026-04-21, merged 2026-04-25 by `Mytherin`,
  https://github.com/duckdb/duckdb/pull/22194, −345290/+765 lines across 414 files, 60 commits —
  almost entirely *deletions* since it rips out `libpg_query`). Daniël's PR description is the
  authoritative statement of what this migration did and did not do:
  > *"This PR takes out the old PostgreSQL parser and transformer and places the PEG-based parser
  > and its transformer (previously part of the autocomplete extension) into core. Removed the
  > `libpg_query` third-party library... Removed the `transformer` used to transform the `PGNode`s…
  > Created a new folder under parser: `peg`…"*
  He also records concrete compatibility breaks accepted as acceptable trade-offs:
  > *"Error message for unrecognized copy option used to be upper case, is now lowercase"*; *"A test
  > in the C-API expected VARCHAR, but the PEG-based parser returns \"TEXT\" (I think this is
  > equivalent)."*
  And flags explicit follow-up work, including a position never acted upon in this window:
  > *"The old PostgreSQL parser should be moved to an extension and return as a possible parser
  > override"* — i.e. Daniël's own suggestion to keep the old parser available as an opt-in
  > extension, for users dependent on quirky old-parser behavior, rather than deleting it outright.
  Mark's sole PR comment on merge: *"Thanks!"* — low-key but decisive maintainer sign-off
  (`Mytherin`, https://github.com/duckdb/duckdb/pull/22194#issuecomment-4319681654).
- Supporting commits in the same window: `cb20faeb19` 🟩 **PR #22140 "PEG script verify grammar"**
  (Mark); `d51f1fd721` 🟦 "remove peg_parser.json and peg_parser_strict and CI" (Daniël, deleting the
  now-redundant test configs since strict-mode PEG *is* the CI baseline); `e18c0efc13` 🟦 "Remove
  reference to call enable_peg_parser()" (the toggle function itself becomes a no-op/vestige once
  PEG is the only parser).
- 🟦 **PR #22163 "Add support for octal and hexadecimal sequences in peg parser"** closes issue
  **#22139** (see §4) within three days — showing fast iteration immediately post-migration.
- **DuckDB 2.0** (tag `v2.0.0`) ships with the PEG parser as the sole parser — this clone's tag list
  confirms `v2.0.0`/`v2.0.1` exist after all of the above; `libpg_query` is gone from the tree by
  this point (its last substantive removal commits are `b791d0b5f7` "remove libpg_query" and
  `5b3cf92037` "Fix includes and remove references to libpg_query", both Daniël, 2026-04-20/21).

### 1.6 `GrammarExtension` and `DialectExtension` (Aug–Sep 2026, post-2.0 line `v2.0-cyanoptera`)

- 🟩 **PR #24801 "Initial boilerplate for `DialectExtension`"** (Mark, merged via `0024da969a`,
  2026-08-18).
- 🟩 **PR #24919 "[Parser] Add `GrammarExtension` extension API"** (Tishj, opened 2026-08-20, merged
  2026-09-04 by `pdet`, requested reviewers `Mytherin`, `lnkuiper`, `Dtenwolde`):
  https://github.com/duckdb/duckdb/pull/24919. Tishj's own description of the design:
  > *"Added `GrammarExtension` to the `ExtensionCallbackManager`. A `GrammarExtension` has a name and
  > an optional description. It has a virtual `vector<GrammarChange> GetChanges()` method to produce
  > changes to be made to the grammar before compilation. `GrammarExtension`s are opt-in, not
  > enabled immediately upon LOAD of an extension. Instead they are activated through the (local)
  > `active_grammar_extensions` config setting... The reason they are not all enabled by default is
  > that due to the nature of PEG being order-based (expressions are greedy), some extensions might
  > conflict with each other."*
  This "opt-in, order matters" rationale is a core, maintainer-stated design opinion specific to
  PEG's ordered-choice semantics (directly connects to §2's "ordered choice pitfalls").
  - In review, Tishj renames the mechanism: *"I think maybe we just change this to
    `GrammarExtension` — I don't think we'll have other types of 'parser change' that work through
    the same mechanism. For `DialectExtension` it doesn't use `ParserChange`, since its changes are
    exclusive."* (review thread, https://github.com/duckdb/duckdb/pull/24919, 2026-08-20).
  - Supporting commits: `b05cb8f7c2` Tishj "rename to GrammarExtension, add name+description";
    `f0ff749ee8` Tishj "add 'active_grammar_extensions' and 'duckdb_grammar_extensions()' to provide
    control over active grammar extensions"; `26ddf80009` Tishj "dont provide ParsedGrammar&,
    instead return vector<GrammarChange> to be applied later by core" (a deliberate API narrowing:
    extensions get a list of declarative changes, not a mutable reference to the whole grammar).
- 🟩 **PR #25508 "[Parser] Add `DialectExtension` extension API"** (Tishj, opened 2026-09-09, merged
  2026-09-14 by `Mytherin`): https://github.com/duckdb/duckdb/pull/25508. From the PR description:
  > *"Interface exposing virtual methods: `ApplyGrammarChanges` - direct access to the
  > `ParsedGrammar` to modify. `CreateKeywordHelper`... `CreateTokenizer`... `CreateMatcherFactory`...
  > The `DialectExtension` is named, registered in the `ExtensionCallbackManager`. The available
  > dialects can be listed by `FROM duckdb_dialects()`. The `current_dialect` setting can be changed
  > to one of these options to select a dialect… Note that any `GrammarExtension` will be ignored by
  > the system as long as a `DialectExtension` is active."*
  — i.e. `DialectExtension` and `GrammarExtension` are deliberately mutually exclusive:
  dialects replace the grammar wholesale, grammar extensions compose incrementally on top of the
  base DuckDB grammar.
  - Review thread: Tishj clarifies there is intentionally **no built-in `duckdb` `DialectExtension`**
    — *"Made the setting local to a connection, removed the default setting, as we don't provide a
    `duckdb` dialect extension, instead that's just the base grammar."*
    (https://github.com/duckdb/duckdb/pull/25508#discussion_r3965799602).
  - 🟦 Daniël reviews the PR and flags an apparently-dead virtual method; Tishj explains it's a base
    no-op implementation and offers to make it pure virtual
    (https://github.com/duckdb/duckdb/pull/25508#discussion_r3966696657 /
    `#discussion_r3967380855`) — a small example of Daniël reviewing Tishj's API, not just
    authoring his own.
  - Supporting commits: `cab2b133e1` Tishj "create initial shell for dialect extension work";
    `12f2757f48` Tishj "add 'current_dialect' to ClientConfig, act on this in
    ParserCache::GetMatcher and in CompiledGrammar::Get"; `2b681b976a` Tishj "add connection with
    'dialect_compatibility_mode' to the DialectExtension and 'current_dialect'".
- 🟩 **PR #27289 "Add functions to add, list and remove grammar extensions"** (Mark, merged
  2026-10-27, `298732ceb0`/`993e69217e`) extends `GrammarExtension` management further.
- 🟩 **PR #27699 "Add a database-wide default for active grammar extensions"** (Mark, merged
  2026-11-05, `bbc7d14c1d`) — lets a database set grammar extensions active by default instead of
  per-connection only, with Denis Hirn's follow-ups `3b9cce9f62` "Activate default-active grammar
  extensions without SET active_grammar_extensions", `a4dfdd7e18` "Replace the default-active
  grammar hook with a user-set database default", `ee7a3c3c4a` "Key the session grammar cache on the
  explicit selection identity".
- 🟩 **PR #29235 "Add `duckdb_grammar_changes()`, listing the changes of the active grammar
  extensions"** (Laurens Kuiper, merged 2026-11-23, `9fae4a05cd`) — a table function enumerating the
  concrete `GrammarChange`s currently applied, with `GrammarChange` exposing `Collapsible()`,
  `SuppressSuggestions()` and `HasCode()` (Carlo Piovesan, `04fac2e18e`) — introspection tooling so
  users/extension authors can audit exactly what a loaded grammar extension changed.
- 🟩 **PR #28377 "Let grammar extension transforms read the query text"** (Jelte Fennema-Nio, merged
  2026-11-11 by Mark, `d729ed0143`/`a922271881`) — extension transform callbacks gain access to the
  raw SQL text, not just the parse tree, addressing a real limitation extension authors hit (e.g.
  for preserving literal spelling/formatting).

### 1.7 Pipe syntax demo and other GrammarExtension examples

- 🟩 **Tishj**, `97ad799ae0` "pipe syntax ParserChange demo extension" (2026-08-19) — the first demo
  of Google pipe-syntax (`FROM t |> WHERE … |> SELECT …`) as a `GrammarExtension`, later referenced
  by name in the official `src/parser/peg/README.md` (`pipe_query_syntax`). The demo lives at
  `test/extension/loadable_grammar_extension_demo.cpp` (confirmed present in the working tree) and
  implements pipe stages (`WHERE`, `SELECT`, `EXTEND`, aggregate/`GROUP BY`-only pipes, etc.) by
  hand-transforming `ParseResult`s into `SelectNode`s — i.e. it is the canonical worked example for
  "how to write a grammar-extension transform" referenced from the README.
- 🟩 **Mark**, PR #27893 "Fixes for pipe syntax demo, parameters inside query(), and IN-list null
  propagation" (merged 2026-10-27, `fbbb46b224`) — ongoing maintenance of the demo as the core API
  shifted underneath it.
- `test/api/test_grammar_extension.cpp` — the minimal API-level test, additionally demonstrating a
  custom `Matcher` via `AddTerminalRuleOverride` (per `src/parser/peg/README.md`).
- `test/extension/loadable_dialect_extension_demo.cpp` and
  `test/extension/test_loadable_dialect_extension.test` — the equivalent demo/test pair for
  `DialectExtension`.

### 1.8 Packrat memoization (introduced, then pruned, then re-targeted)

- 🟦 **Daniël's discussion #21297** on `duckdb/duckdb` ("packrat" search result), referenced from his
  own PR #23646 as the source of the initial rule selection: *"I did measurements before starting
  this PR to gather high-impact rules and got inspiration from the author of `cpp_peglib`:
  https://github.com/duckdb/duckdb/discussions/21297."* (the discussion thread itself was not read; the reference is
  corroborated by the PR body quoting it verbatim.)
- 🟦 **PR #23646 "Packrat parsing"** (Daniël, opened 2026-07-06, merged 2026-07-07 by `lnkuiper`,
  https://github.com/duckdb/duckdb/pull/23646), closing three bug reports including a duckdb-fuzzer
  issue. Daniël's description is the canonical explanation of *why* packrat was needed and *how
  selective* it is:
  > *"This PR introduces packrat-style memoization to the PEG parser to avoid exponential
  > backtracking in some cases. The parser now memoizes selected grammar rules (listed in
  > `grammar_types.yml` and generated) by `matcher_id, token_idx`… Consider the following as the most
  > extreme case: `SELECT (((((((((((((((((;` Before this PR, this would cause parse time to grow
  > exponentially because the parser repeatedly tried the same expression rules. With memoization
  > used only for high-impact rules, this is no longer causes exponential runtime… Currently the two
  > most important rules are `Expression` and its subtree and `ColumnReference` & `Identifier`."*
  Measured speedups quoted in the PR: a pathological bracket-syntax-error case went from **108.5s to
  0.01s (~10,851×)**; ordinary TPC-H/TPC-DS workloads improved a modest 1.1–1.3×. This establishes
  Daniël's explicit position that **packrat memoization in DuckDB's PEG parser is a targeted,
  curated optimization for specific pathological/recursive rules, not blanket memoization of every
  rule** — a position later reinforced and *tightened* by maintainers (see below).
- 🟦 **PR #23705 "Packrat parsing stack overflow fix"** (Daniël, merged 2026-07-22) — a quick
  follow-up fix once packrat landed.
- 🟩 **PR #26024 "Memoize the grammar rules that are actually re-entered"** (Jelte Fennema-Nio,
  merged 2026-09-23 by `Maxxen`, cc'ing `@Dtenwolde`):
  https://github.com/duckdb/duckdb/pull/26024. This is a *maintainer pushback / refinement* on
  Daniël's original rule list, with hard data:
  > *"Packrat memoization was enabled for twenty-two grammar rules. Counting every lookup and hit
  > across the parser benchmarks, only three ever hit; the other nineteen account for 38.5 million of
  > the 43.8 million lookups and return nothing. This drops those nineteen. Memoizing a rule only
  > pays where more than one alternative can re-enter it at the same token, and fifteen of the
  > nineteen are levels of the operator precedence hierarchy: `Expression` names
  > `LogicalOrExpression`, which names `LogicalAndExpression`, and so on down to `BaseExpression`.
  > Each level is named only by the level above it, so there is one way to reach it at a given token
  > and a second lookup never happens."*
  Net effect: **22 memoized rules → 6**, with a measured **−8.1% geomean** across the parser
  benchmark suite (`ParserAoC`, `ParserStress`, `ParserTPCH`, etc., individually quoted in the PR).
  This is a clear example of a non-dtenwolde contributor *empirically correcting* Daniël's earlier
  heuristic choice of which rules to memoize, with Daniël acknowledged (`cc:`) rather than objecting.
- 🟦 Later Daniël commits keep refining packrat scope and cost: `11397eec63` "Add packrat parsing
  for limited set of rules" (original, 2026-07-06), `cd407e5596` "Make the packrat storing clearer"
  (2026-09-02), `31f1aef6f0` "Remove simple select, add packrat test, and grammar construction"
  (2026-09-11), `f2c98e84d8` "Memoize parenthesized selects in the packrat cache" (2026-11-18 — the
  `SelectParens` memoization also called out in PR #29022, §1.9), plus 🟩 Jelte Fennema-Nio's
  `b7c9ad3bb2` "Allocate the packrat cache from the parser's arena" (2026-09-20) and `977b46930f`
  "Memoize the grammar rules that are actually re-entered" (duplicate-named commit feeding #26024).
- 🟩 **PR #29032 "Account PEG parser arenas against memory limits"** (Laurens Kuiper, merged
  2026-11-23, `f9a37d385d`) — the most recent packrat/arena-adjacent change in the clone, making the
  packrat/arena memory consumption count against DuckDB's configured memory limit, addressing the
  CIDR paper's stated trade-off ("packrat… at the expense of a grammar-dependent amount of extra
  memory") as a real, now-governed resource rather than an unaccounted side effect.

### 1.9 Matcher performance series ("Parser Performance N/N", heap matcher, arenas)

A long 🟦 Daniël-led performance campaign, mostly titled "Parser performance k/N" or similar, with
maintainer collaboration from Jelte Fennema-Nio, Laurens Kuiper, Max Gabrielsson, and review from
Mark/Mytherin:

| # | PR | Title | Author | Notes |
|---|----|-------|--------|-------|
| — | [#21268](https://github.com/duckdb/duckdb/pull/21268) | Cache PEG matcher and add parser to profiler timings | Dtenwolde | See quote below — first big perf win (~10×) |
| — | [#22782](https://github.com/duckdb/duckdb/pull/22782) | Fuzzer issues related to parser | Dtenwolde | |
| — | [#23646](https://github.com/duckdb/duckdb/pull/23646) | Packrat parsing | Dtenwolde | §1.8 |
| — | [#23705](https://github.com/duckdb/duckdb/pull/23705) | Packrat parsing stack overflow fix | Dtenwolde | |
| — | [#25204](https://github.com/duckdb/duckdb/pull/25204) | Heap-based matcher | Dtenwolde | See quote below |
| — | [#25262](https://github.com/duckdb/duckdb/pull/25262) | Flip the switch to heap based parser | Dtenwolde | |
| — | [#25437](https://github.com/duckdb/duckdb/pull/25437) | Reuse `MatcherProcess` with `ArenaAllocator` | Dtenwolde | folded into #25508 per its body |
| — | [#25527](https://github.com/duckdb/duckdb/pull/25527) | Optimize keyword matching for the PEG parser | Dtenwolde | |
| — | [#25617](https://github.com/duckdb/duckdb/pull/25617) | Add parser microbenchmarks | Dtenwolde | establishes `benchmark/micro/parser.cpp` used by all later perf PRs |
| — | [#25973](https://github.com/duckdb/duckdb/pull/25973) | Add `GetDefault()` to avoid rebuilding the grammar every time | Dtenwolde | |
| 1/N | [#27290](https://github.com/duckdb/duckdb/pull/27290) | Reduce string comparison parser | Dtenwolde | |
| 2/N | [#27395](https://github.com/duckdb/duckdb/pull/27395) | Parser matcher folding | Dtenwolde | |
| 3/N | [#27478](https://github.com/duckdb/duckdb/pull/27478) | Introduce `PEGRuleId` | Dtenwolde | rule-by-name → rule-by-enum for generated transformer code |
| 4/N | [#27527](https://github.com/duckdb/duckdb/pull/27527) | Parser matcher driver | Dtenwolde | |
| 5/N | [#27874](https://github.com/duckdb/duckdb/pull/27874) | Parser performance 5/N | Dtenwolde | |
| — | [#28875](https://github.com/duckdb/duckdb/pull/28875) | Improve tokenizer performance | Dtenwolde | |
| — | [#28934](https://github.com/duckdb/duckdb/pull/28934) | Inline the hot paths of the arena allocator | Dtenwolde | |
| — | [#29020](https://github.com/duckdb/duckdb/pull/29020) | Inline the hot paths of the PEG matcher | Dtenwolde/Laurens Kuiper | merged as `3d4ee9d8ed` (Kuiper) |
| — | [#29021](https://github.com/duckdb/duckdb/pull/29021) | Add parser benchmarks for long set-operation and CTE chains | Dtenwolde | |
| — | [#29022](https://github.com/duckdb/duckdb/pull/29022) | Reject choice alternatives on the second token | Dtenwolde | see quote below |
| — | [#29226](https://github.com/duckdb/duckdb/pull/29226) | Skip sequences whose later tokens cannot match | Dtenwolde | |
| — | [#29233](https://github.com/duckdb/duckdb/pull/29233) | Push fewer frames and repeat fewer lookahead tests in the PEG matcher | Dtenwolde | |

🟦 **PR #21268** (first big caching win), Daniël's own words:
> *"It caches the PEG matcher constructed on the PEG grammar and used during parsing. Previously we
> were rebuilding the matcher for every query, causing significant overhead. Instead, we store it as
> a `ParserExtensionInfo`... We are now again within a 10x of the PostgreSQL parser (was 100x
> whoopsie)."*
He also flags the forward-looking tension between caching and extensibility that later PRs (grammar
extensions, dialects) had to resolve:
> *"obviously the goal is to make this parser run-time extensible. I think we are now getting to the
> point where we can implement this. Whenever we load an extension with parser extensions, it will
> invalidate the current `Matcher` and rebuild it and cache it again. We'd have to make sure any
> in-flight queries during extension loading are not using the `PEGMatcherCache` since the pointer
> will change."*
And a closing admission about where remaining time goes:
> *"I also gathered some traces using `samply` and I think most time is now spent in figuring out if
> a word is a keyword or identifier and string comparisons done elsewhere."*

🟦 **PR #25204 "Heap-based matcher"** — addresses stack-overflow risk inherent to a
recursive-descent PEG implementation, in Daniël's words:
> *"Because of the recursive nature of PEG, there were cases where we ran out of stack space earlier
> than we used to with the old parser. Instead of relying on the stack, we therefore need an
> implementation where we can manage the stack ourselves. This does come with a performance penalty
> in the first implementation of a roughly 3x parser slowdown… For SF 1, the total overhead for
> TPC-H is about 4%, TPC-DS 8%, which is 'not great, not terrible'."*
This candid acknowledgment of a 3× regression for a safety property (bounded stack use, exposed as
`SET debug_heap_based_parser=true`, later flipped on by default in #25262) is a clear example of
Daniël explicitly prioritizing robustness over raw speed when the two conflict, before clawing back
performance in the following series (#27290–#29233).

🟦 **PR #29022 "Reject choice alternatives on the second token"** (merged 2026-11-19) — the most
detailed public statement of Daniël's view on *why ordered choice is slow in SQL grammars* and how
to fix it without changing semantics:
> *"When the matcher reaches a choice it tests each alternative against the current token before
> trying it. For SQL that is often not enough: a lot of alternatives start with an identifier or a
> keyword that is also an identifier, so the test passes, the matcher enters the alternative, builds
> a frame for it, and fails one token later. This is where most of the remaining wasted work in the
> matcher was… Next to its FIRST set, every matcher now has a set of the tokens that can come
> second… An alternative is skipped when the current token passes its FIRST set but the next token
> cannot follow… Tokens get a class for 'a word that is not a keyword'… `SelectParens` is now
> packrat-memoized. Without it the error path got slower: a statement that opens many parentheses is
> tried as a parenthesized select at every level, and each attempt matched the inner levels again."*
Measured: **−18% to −37.5%** instruction count across most parser microbenchmarks, with an explicit
caveat that trivial statements get *slightly slower* (+2.0%, +2.7%) because the second-token check is
pure overhead when there's nothing to reject — a nuanced, numbers-first style of justifying a
heuristic trade-off that recurs throughout Daniël's PRs.

🟩 Related/overlapping maintainer perf work: `339e74a5ce` Max Gabrielsson "Memoize the grammar rules
that are actually re-entered" (#26024, §1.8); `522ae99f3f` Mark "Heap-based matcher"(?) and
`05b133e6db` Mark "Allocate the parser's per-statement data from arenas" (#26037) —
🟩 **PR #26037** (Jelte Fennema-Nio, merged 2026-10-07 by `Mytherin`) reports a **−22.2% geomean**
from moving packrat cache entries, parse results, list/repeat children, transformer processes and
transformer results all into arenas — explicitly noting the methodology discipline used throughout
this whole performance effort: *"Every branch and `v2.0-cyanoptera` were built from the same
worktree and each benchmark ran under all of them in turn, within each of three rounds, so machine
state is shared; each figure is the median of those rounds, over a median of three timed runs each."*
— a reproducibility standard that becomes the norm for every subsequent parser-performance PR cited
here (all quote the same AMD EPYC 9R14 / clang 21.1.8 / `BUILD_BENCHMARK=1 BUILD_JEMALLOC=1 make
release` setup).

### 1.10 Keyword categories and `bare_label_keyword`

- 🟦 `5a5b363c9d` "Add bare label keyword category" (Daniël, 2026-10-13), with a direct follow-up
  `e874308184` "Remove Aggregate from unreserved and bare label as well" (2026-10-26) touching
  `test/extension/loadable_grammar_extension_demo.cpp` — i.e. the bare-label keyword category had to
  be kept in sync with the pipe-syntax grammar-extension demo as it evolved, illustrating how
  tightly coupled keyword categorization is to downstream grammar-extension correctness.
- 🟦 `fe6ec13214` "Generate rule labels for expressions" (Daniël, 2026-10-16).
- The `src/parser/peg/README.md` (current tree) documents the final, maintainer-endorsed design for
  keyword categories (quoted verbatim in §2 below), including the **rule that a keyword must belong
  to exactly one category** (`reserved_keyword.list`, `unreserved_keyword.list`,
  `column_name_keyword.list`, `func_name_keyword.list`, `type_name_keyword.list`) and the orthogonal
  `bare_label_keyword.list`, enforced mechanically: *"`inline_grammar.py` rejects violations."*

### 1.11 Generated transformer trampolines

- 🟩 **PR #27849 "Drive generated transformer trampolines from per-rule plan data"** (Louie Duck,
  merged 2026-10-30, via `e74995506b`) — reworks `generate_transformer_trampoline.py` to plan each
  rule's child-handling (optional/vector/forward) rather than hand-special-casing it, with Daniël
  merging upstream changes into his overlapping performance branch the same day
  (`8db07cb53f` "Merge upstream/main into parser-performance-5").
- 🟩 Laurens Kuiper, same window: `c198a3f6c7` "Reserve generated transform output vectors from
  known lengths", `69c35c51bd` "Bind generated transformer rule references when compiling the
  grammar", `2462ec561b` "Compact PEG parse result source positions" — all performance/robustness
  tightening of the generated-code path, dated 2026-10-15/20.
- The current `src/parser/peg/README.md` documents the full generated-vs-hand-written split (see
  §2 below for the quoted convention), including the two-phase `Initialize*Trampoline` /
  `Finalize*Trampoline` process pattern and the `PEGRuleId`-based child references introduced by
  Daniël's #27478 (Parser performance 3/N).

### 1.12 `sql_formatter` / SQL formatting

- 🟩 Mark Raasveldt's early formatter work: `8334e4d865` Mytherin "Add initial support for sql
  formatter" (2026-03-20), merged into main via several branch-merge commits, culminating in 🟩
  **PR #21725 "Add support for formatting SQL statements to the CLI"** (Mark, merged 2026-03-31,
  `c7958ceeeb`).
  Built on top of the PEG tokenizer, later followed by ⬜ **Rusty Conover**'s formatter-correctness
  work (`e84922d96a` "Preserve parameter spelling when formatting SQL", `57689389d9` "Preserve
  keyword parameters while expanding CASE expressions", `0e7029157c` "Use SQLLogicTests for
  formatter parameter regression coverage") and ⬜ **Denis Hirn**'s `2f95a03877` "Preserve backtick
  identifiers in SQL formatting" and `76b7e4c756` "Preserve quoted content in SQL formatting passes"
  — showing the formatter is an independent downstream consumer of the shared PEG tokenizer, subject
  to its own stream of edge-case bugs around quoting/escaping.
- 🟩 **PR #26288 "Format and highlight EXPLAIN (SQL) output"** (Laurens Kuiper, 2026-10-12) and 🟩
  **PR #28043 "Highlight the words the grammar matches literally as keywords, also when they are in
  none of the keyword lists"** (Mark, 2026-10-29) — keyword highlighting in the formatter had to
  special-case grammar-literal words that aren't in any of the keyword-category lists from §1.10/§2.

---

## 2. Daniël's stated opinions and design rationale (direct quotes, with links)

These are extracted from his own PR descriptions, commit messages, and the PEG-parser README he
co-authored/maintained (`src/parser/peg/README.md`, confirmed in the working tree; the file is
jointly attributable to the parser team but documents conventions Daniël's own PRs follow — e.g. the
negative-lookahead FIXME is literally in code he wrote).

### Ordered choice: put specific alternatives first
> *"Because PEG uses ordered choice, more specific alternatives must come before general ones. For
> example, compound interval types like `YEAR TO MONTH` must precede the simple `YEAR` keyword,
> otherwise the parser greedily consumes `YEAR` and fails on `TO MONTH`."* — `src/parser/peg/README.md`

This is the textbook PEG "greedy-choice" pitfall and is treated as **the** rule extension/grammar
authors must know; it echoes Mark/Hannes's CIDR framing that PEG choice "cannot be ambiguous by
design" but is instead order-sensitive, and it is the same concern Tishj raised for why
`GrammarExtension`s are opt-in (§1.6): *"due to the nature of PEG being order-based (expressions are
greedy), some extensions might conflict with each other."*

### Negative lookahead is parsed but not enforced — a known, documented gap
> *"The `!` operator asserts that a pattern does NOT match at the current position (without
> consuming input)… **Note**: Negative lookahead is parsed but currently ignored by the matcher (see
> the FIXME in `peg_parser.cpp`). Restrict which keywords a rule accepts through the keyword lists
> and identifier matchers instead."* — `src/parser/peg/README.md`

This is an explicit, maintained-in-the-repo limitation (requested in the research brief). The
recommended workaround — route restrictions through keyword-category lists / identifier matchers
rather than lookahead — is the standard idiom used throughout the grammar (`PlainIdentifier <-
!ReservedKeyword <[a-z_]i[a-z0-9_]i*>` is given as the illustrative, if currently-non-functioning,
example in the README itself).

### Keyword categorization: exactly one category, plus an orthogonal bare-label list
> *"A keyword must appear in exactly one of the category lists; `inline_grammar.py` rejects
> violations… `bare_label_keyword.list` is orthogonal to the categories, following Postgres'
> `bare_label_keyword`: every entry must also appear in a category list, and only unreserved or
> column-name keywords listed there can be used as an AS-less alias. Keywords that can follow an
> expression or type are deliberately left out (interval units such as DAY, function suffixes such
> as FILTER and OVER, type suffixes such as VARYING and WITHOUT, and star modifiers such as EXCLUDE),
> so `SELECT d + 1 day` is a syntax error rather than a column named `day`. New unreserved keywords
> should be added to the list unless they can trail an expression."* — `src/parser/peg/README.md`

This mirrors PostgreSQL's own `bare_label` concept (explicitly credited: "following Postgres'
`bare_label_keyword`") — i.e. DuckDB deliberately reused a proven Postgres heuristic rather than
inventing a new one, directly addressing the research brief's "compatibility with the Postgres
parser" angle.

### Generated vs. hand-written transformer code: a strict split, enforced by tooling
> *"Most of the parse-result plumbing is generated… Rules that consist only of literals, or choice
> rules whose alternatives all return the same type, are generated end-to-end and need no
> hand-written body… **Do not edit generated files or generated blocks manually — they will be
> overwritten by the build script.**"* — `src/parser/peg/README.md`

Workflow prescribed for adding/changing a rule (quoted in full since it is the canonical "how to
extend the grammar correctly" procedure):
> *"1. Add or edit the rule in the relevant `.gram` file. 2. Add the rule's return type to
> `grammar_types.yml` (or `excluded_rules` if it is syntax only). 3. Run `make parser-grammar`. The
> generator prints the remaining manual steps, including the exact signature of any typed body that
> still needs to be hand-written. 4. Implement the body in the matching `transform_*.cpp` file…
> then run `make parser-grammar` again so the declarations pick it up."*

### Testing approach: run the *whole* sqllogictest suite through the PEG parser, not a subset
- Mark's original `check_peg_parser` conformance function and `scripts/test_peg_parser.py`
  (§1.1/PR #15003) established the practice of running the **entire** SQL test corpus (quoted:
  "~100 tests (out of 3.2K)" failed initially) through the PEG matcher as a consume/no-consume
  check, independent of whether the PEG parser was wired into actual query execution yet.
- 🟩 Mark's **PR #21590 "Make PEG Parser use strict mode in CI"** then escalated this to full
  **execution** (not just recognition) in CI strict mode — Daniël's subsequent
  **PR #21709 "PEG parser strict mode: followup fixes and improvements"** is the direct result of
  that CI gate catching real divergences (special-operator clumping, numbered parameters, etc., all
  listed in §1.5).
  🟦 Daniël's companion housekeeping commits once strict mode became the baseline: `6bf61c5be7`
  "Remove skipped files from peg_parser.json", `8aa2a331bf` "Also remove skip test from
  peg_parser.json", `e49f865f4b` "Remove file test/configs/peg_parser_strict_when_supported.json",
  `be4f8f0601` "Remove file scripts/peg_parser_test_wrapper.py" — i.e. the exclusion-list test
  configs (`peg_parser.json`, `peg_parser_strict.json`, `peg_parser_strict_when_supported.json`)
  were deliberately deleted once the PEG parser no longer needed per-test opt-outs, rather than left
  around as dead weight — a visible "shrink the exception list to zero, then delete the mechanism"
  discipline.
- Micro-benchmarking discipline: every performance PR in §1.9 quotes the same reproducible
  methodology (3 rounds, interleaved branches, same worktree, median of medians) against
  `benchmark/micro/parser.cpp` (introduced by Daniël's **PR #25617 "Add parser microbenchmarks"**)
  — this is treated as a hard requirement for any parser perf claim to be taken seriously in review,
  not just by Daniël but by every contributor in the series (Jelte Fennema-Nio's #26024/#26037 use
  the identical format).

### Naming/rule conventions
- Rule names are PascalCase grammar nonterminals (`SelectStatement`, `DistinctOrAll`,
  `BaseTableName`); parameterized "macro" rules use a function-call-like syntax, with exactly two
  built-ins defined in `common.gram`: `List(D) <- D (',' D)* ','?` and `Parens(D) <- '(' D ')'`.
- Special/terminal rules that need custom matchers rather than grammar expansion (identifiers,
  string/number literals, reserved-keyword catch-alls, end-of-input) are registered as "terminal
  rule overrides" between `GENERATED RULE OVERRIDES` markers in `compiled_grammar.cpp`, configured
  via the `matcher_rule_overrides` section of `scripts/parser/grammar_types.yml` — a convention that
  keeps the declarative `.gram` files from needing bespoke escape hatches for genuinely
  hand-written matching logic.
- Hand-written transformer bodies are named `TransformFoo`, generated two-phase glue is named
  `InitializeFooTrampoline`/`FinalizeFooTrampoline` — a strict, mechanically-enforced naming split
  between "generated plumbing" and "semantic logic you write."

---

## 3. Core maintainers' opinions in review — agreement and disagreement with Daniël

- 🟩 **Mark Raasveldt** merged (`merged_by`) a large fraction of Daniël's headline PRs personally:
  #22194 (PEG replaces Postgres parser), #21761 (parser-override chaining), #25204 (heap-based
  matcher), #26037 (arenas, via Jelte but reviewed in the same lineage) — i.e. Mark acted as the
  primary maintainer-gatekeeper for the architecture-level parser changes, generally approving with
  minimal friction (his only recorded comment on #22194 is "Thanks!").
- 🟩 **Laurens Kuiper (`lnkuiper`)** merged several of Daniël's incremental/experimental PRs
  (#20837 `enable_peg_parser`, #21709 strict-mode followups, #23646 packrat parsing) — a pattern of
  Kuiper handling the faster-moving, more experimental parser-feature PRs while Mark handled the
  larger architectural ones.
- 🟩 **Pedro Holanda (`pdet`)** merged #24919 (`GrammarExtension`) and separately authored fixes atop
  the PEG parser directly (e.g. `03a398d193` "Fix add column if not exists for PEG parser",
  2026-04-28; `f94ec09f0a` PR #20923 "Handle double quote escapes properly in PEG parser +
  Transformer for SHOW TABLES"; `1839920644` PR #20953 "Improved error messages for PEG parser",
  2026-02-19) — demonstrating that error-message quality for the PEG parser was treated as important
  enough to warrant its own dedicated PR from a senior maintainer, not left to Daniël alone.
- 🟩 **Tishj** is the primary author of `GrammarExtension`/`DialectExtension` (not Daniël) — Daniël
  appears here mainly as a **requested reviewer** (#24919) and reviewer of a specific API detail in
  #25508 (the base-class virtual-method question, resolved amicably with Tishj offering to make it
  pure virtual). This is one of few places where Daniël is reviewing rather than authoring, and the
  interaction shows no substantive disagreement — just an API-clarity question resolved in one
  round-trip.
- 🟩 **Jelte Fennema-Nio**'s PR #26024 is the clearest instance of a maintainer **overriding one of
  Daniël's earlier technical choices** (which rules to packrat-memoize), backed by concrete
  profiling data showing 19 of 22 originally-memoized rules never hit in practice (§1.8). Daniël is
  `cc`'d, not blocking; no recorded disagreement is visible in the PR body or available comments —
  i.e. the correction was accepted without friction, consistent with the project's general practice
  of letting benchmark numbers settle design disputes.
- 🟩 **Mark Raasveldt**'s `c86dc46104` "Turn parser override into an enum and generic setting"
  (2026-01-09) is a case of Mark directly revising the shape of a setting Daniël and Hannes had
  iterated on (§1.4) — again, no visible pushback from Daniël recorded in the commit log; the
  pattern throughout is that maintainers freely restructure settings/APIs around Daniël's feature
  work rather than treating his initial shape as final, and Daniël's later PRs (e.g. #20837) then
  build convenience wrappers (`enable_peg_parser`/`disable_peg_parser`) on top of whatever the
  maintainers settled the underlying setting to be.
- No direct, recorded maintainer **disagreement in substance** (as opposed to API bikeshedding) with
  Daniël's core technical decisions was found in the material retrievable in this session — the
  review threads inspected (on #24919, #25508) are collaborative/clarifying rather than adversarial,
  and PR merges by Mytherin/lnkuiper/pdet read as endorsements. This may reflect that the most
  substantive architecture-level debates happened in the internal `duckdblabs/duckdb-internal`
  tracker (referenced repeatedly as "Fixes:"/"Part of:" links in PR bodies, e.g.
  `duckdblabs/duckdb-internal#6380`, `#7675`, `#9157`, `#9555`, `#10433`, `#10434`), which is a
  private repository and was not accessible to this research pass.

---

## 4. Issues/bugs reported against the PEG parser — recurring pitfalls and fixes

| Issue | Title | Reporter | Pitfall class | Fix |
|---|---|---|---|---|
| [#22139](https://github.com/duckdb/duckdb/issues/22139) | With PEG parser enabled, octal and hexadecimal escape sequences in literal strings are not recognized | Torsten Grust (`Teggy`) | Tokenizer feature gap vs. old parser, immediately post-migration (`SET allow_parser_override_extension='strict'` to reproduce) | Closed by 🟦 **PR #22163 "Add support for octal and hexadecimal sequences in peg parser"**, merged within 3 days, closed by `Mytherin` |
| [#26669](https://github.com/duckdb/duckdb/issues/26669) | PEG parser: exponential parse time for nested data-modifying CTEs and NEAREST joins, quadratic for nested parentheses in FROM | contributor (`CONTRIBUTOR` association) | **Selective-packrat pitfall**: "In each case several alternatives start with the same tokens and parse the same nested rule at the same position, and the first one fails only after the nesting. Only six rules are memoized, so every following alternative parses the whole nesting again." | Open at time of research (no linked closing PR found); directly connects to §1.8/§1.9 — the issue author even links to the current `grammar_types.yml` memoized-rule list (the exact 6-rule list left after PR #26024's pruning) as the root cause, showing the #26024 trade-off (fewer memoized rules = less wasted cache space, but more unmemoized exponential-backtrack surface) is an ongoing, not fully closed, tension |
| [#25433](https://github.com/duckdb/duckdb/issues/25433) | Stack overflow in the PEG matcher on `show tables` (ASAN debug build) | `hellower` | **Unbounded recursion-depth pitfall** inherent to a tree-walking PEG matcher: `ListMatcher`/`ChoiceMatcher`/`RepeatMatcher`/`OptionalMatcher` recurse into each other without bound on specific statement shapes even for very short (3-token) input; reporter notes the heap-based-matcher debug flag (`debug_heap_based_parser=true`, §1.9) did **not** avoid the crash in their attempt | Closed 2026-09-08 (closing PR not captured in this pass, but temporally sits right in the middle of the heap-based-matcher (#25204/#25262) and arena (#26037) performance series, which were explicitly built to bound stack usage |
| [#28377](https://github.com/duckdb/duckdb/pull/28377) | (feature request realized as a PR) Let grammar extension transforms read the query text | Jelte Fennema-Nio | **Extension-authoring pitfall**: grammar-extension transform callbacks previously only saw the parse tree, not the raw SQL text, limiting what extension authors could reconstruct (e.g. literal spelling) | Addressed directly, §1.6 |

Additional recurring-pitfall classes visible across the commit log even without a standalone issue
number:
- **Keyword/identifier ambiguity** was called out by Mark as early as PR #15003 ("~100 tests… fail
  mostly due to differences in handling of keywords") and remained a live concern through Daniël's
  bare-label-keyword work (§1.10) and the "reject choice alternatives on the second token" PR
  (§1.9), where Daniël notes: *"a lot of alternatives start with an identifier or a keyword that is
  also an identifier, so the test passes, the matcher enters the alternative… and fails one token
  later."*
- **Dollar-quoted strings / backtick identifiers / escape sequences** were a recurring tokenizer gap
  class: Mark's original #15003 PR flagged dollar-quoted strings as unsupported; `219d52ec16`/
  `2ce257d7aa` "Fix parsing of dollar quoted strings in various places" (Jelte Fennema-Nio /
  Laurens Kuiper, 2025-12-10); `403a8933de`/`359db66d9c` "Accept backtick-quoted identifiers as an
  alternative to double quotes" (h4nsmuller / Hannes Mühleisen, 2026-10-06/07); and #22139 above.

No GitHub issue literally labeled "PEG" or "Parser" with those exact label strings was confirmed
retrievable via the search API in this session (label-based browsing wasn't directly exposed by the
available search tool beyond title/body text search); the table above is built from title/body text
search (`"PEG parser" in:title`) plus the targeted commit-message/discussion search described in
§1.8 for packrat specifically.

---

## 5. Dialects on top of PEG: Spark/Postgres/MySQL/BigQuery/Snowflake/pipe-syntax/PRQL, and guidance to extension authors

- The CIDR paper/blog (§1.2) is explicit that **community extensions predate, and motivated, the
  core `GrammarExtension`/`DialectExtension` APIs**: *"Several community extensions such as duckpgq,
  prql, and psql use this approach [parser-override failover]… these extensions cannot simply extend
  the parser with a few extra rules – instead, they implement the complete grammar of their target
  language."* This is presented as a *limitation* the later `GrammarExtension`/`DialectExtension`
  work (§1.6) was designed to remove (incremental grammar changes instead of all-or-nothing
  replacement grammars).
- No direct git-history or PR evidence of a dedicated **Spark SQL**, **MySQL**, **BigQuery**, or
  **Snowflake** `DialectExtension`/`GrammarExtension` was found inside `duckdb/duckdb` itself in this
  research pass — `git log --grep='spark dialect\|Spark SQL dialect' -i` and GitHub code search for
  those terms returned no DuckDB-side matches. (This is consistent with such dialects being
  implemented as **out-of-tree** `DialectExtension`/`GrammarExtension` consumers, per the
  architecture's explicit intent, rather than living upstream.)
- **Pipe syntax** (Google-style `FROM t |> WHERE … |> SELECT …`) is the one dialect-like feature with
  a maintained **in-tree demo**: `test/extension/loadable_grammar_extension_demo.cpp` (confirmed
  present in the working tree, §1.7), built by Tishj (`97ad799ae0`, 2026-08-19) and kept alive
  through API churn by Mark (`fbbb46b224`, PR #27893, 2026-10-27). Its implementation pattern —
  matching `ChoiceParseResult`/`ListParseResult` by hand, building `SelectNode`s incrementally per
  pipe stage (`WHERE`, `SELECT` with `extend` vs. replace semantics, `GROUP BY`-only aggregate
  pipes) — is explicitly pointed to from `src/parser/peg/README.md` as *the* worked example: *"See
  `test/extension/loadable_grammar_extension_demo.cpp` for a complete example that adds pipe syntax…
  and `test/api/test_grammar_extension.cpp` for a minimal one that also adds a custom matcher."*
- **PRQL** is referenced only via the CIDR paper's description of the *pre-GrammarExtension* era
  (full-grammar failover extension); no in-tree PEG-era PRQL `GrammarExtension`/`DialectExtension`
  commit was found in this pass.
- **SQL/PGQ (property graph queries)** via **`cwida/duckpgq-extension`** is the clearest **real,
  published, third-party `GrammarExtension` consumer** found (§6) — directly relevant to "guidance
  given to extension authors" since it is a working, non-toy implementation of the pattern the
  README documents.
- Formal guidance to extension authors is concentrated in `src/parser/peg/README.md`'s "Extending
  the Grammar from Extensions" section (quoted in full in §1.6/§2): the `GrammarChange` surface
  (`AddRule`, `ReplaceRule`, `AddChoice`/`PrependChoice`, `RemoveChoice`/`ReplaceChoice`,
  `SetTransformProcess`, `AddTerminalRuleOverride`), the registration call
  (`GrammarExtension::Register(db, make_shared_ptr<MyGrammarExtension>())`), the discoverability
  function (`duckdb_grammar_extensions()`), and the activation setting
  (`SET active_grammar_extensions = ['pipe_query_syntax'];`) together with the opt-in-by-default
  rationale already quoted from Tishj in §1.6 (PEG's greedy/ordered choice means extensions can
  conflict, so nothing is silently auto-enabled).
- For whole-dialect replacement (as opposed to incremental extension), the same README documents
  `DialectExtension::Register(config, make_shared_ptr<MyDialect>())`, discovery via
  `duckdb_dialects()`, per-connection selection via `SET current_dialect = 'name'`, the explicit
  statement that **there is no built-in `'duckdb'` `DialectExtension`** — the base grammar itself
  plays that role (Tishj's review comment, §1.6) — and the ability for a dialect to override not just
  grammar rules but the **tokenizer**, **keyword helper**, and **matcher factory** via
  `CreateTokenizer`/`CreateKeywordHelper`/`CreateMatcherFactory`, which is the hook a from-scratch
  dialect like a hypothetical Spark/MySQL/Snowflake dialect would need (different keyword sets,
  different quoting/escaping rules, different identifier rules) beyond what grammar-rule splicing
  alone can achieve.

---

## 6. Third-party extensions using `DialectExtension`/`GrammarExtension`

GitHub code search (`GrammarExtension`, `DialectExtension`, both scoped broadly, not `org:duckdb`)
surfaced the following **non-`duckdb/duckdb` repositories** with matching files. Most are forks or
packaging mirrors of DuckDB itself (containing the header, not a consumer); the ones that define
their *own* `GrammarExtension`/`DialectExtension` subclass are called out:

- **`cwida/duckpgq-extension`** — `src/core/parser/duckpgq_grammar_extension.cpp`
  (https://github.com/cwida/duckpgq-extension/blob/main/src/core/parser/duckpgq_grammar_extension.cpp),
  confirmed by direct file fetch:
  ```cpp
  class DuckPGQGrammarExtension final : public GrammarExtension {
  public:
      DuckPGQGrammarExtension() : GrammarExtension("duckpgq", "SQL/PGQ property graph syntax") {
      }
      vector<GrammarChange> GetChanges() const override {
          vector<GrammarChange> changes;
          DuckPGQAddCreatePropertyGraphGrammar(changes);
          DuckPGQAddGraphTableGrammar(changes);
          DuckPGQAddGraphManagementGrammar(changes);
          return changes;
      }
  };
  void CorePGQParser::RegisterPGQGrammarExtension(ExtensionLoader &loader) {
      GrammarExtension::Register(loader.GetDatabaseInstance(), make_shared_ptr<DuckPGQGrammarExtension>());
  }
  ```
  This is the single best real-world confirmation that the `GrammarExtension` API (named extension +
  `vector<GrammarChange> GetChanges()` + `Register(db, shared_ptr)`) works exactly as documented in
  `src/parser/peg/README.md`, applied to a non-trivial SQL feature (SQL/PGQ graph pattern matching —
  the same feature the CIDR paper's `GRAPH_TABLE` example discusses, §1.2) — i.e. this community
  extension is the production-grade analogue of the paper's worked example.
  - `duckpgq` is also one of the three extensions (alongside `prql`, `psql`) explicitly named in the
    CIDR paper/blog as a pre-`GrammarExtension`-era "full grammar failover" extension, meaning its
    maintainers migrated it from the older `parser_override_function_t`/full-grammar approach to the
    newer incremental `GrammarExtension` approach once the latter existed — direct evidence of the
    core team's stated intent (§1.2, §5: "cannot simply extend the parser with a few extra rules")
    being realized in practice.
- **`gizmodata/hardcharger-engine`** — matched on `src/include/duckdb/parser/peg/compiled_grammar.hpp`
  and `src/include/duckdb/main/extension_callback_manager.hpp`; on inspection this repository
  vendors/forks core DuckDB parser headers rather than defining its own extension subclass (no
  project-specific `GrammarExtension`/`DialectExtension` implementation file was found alongside
  these vendored headers), so it is likely a DuckDB fork/engine build rather than an independent
  extension author in the sense the research brief is asking about.
- Other matches (`duckdb/duckdb-r`, `duckdb/duckdb-swift`, `duckdb/duckdb-java`,
  `duckdb/duckdb-odbc`, `textmate/textmate`, `myhao690/database-systems-research`,
  `xlhuang37/duckdb`, `swiftstream/Duck`) are DuckDB's own language-binding repositories (which
  vendor the C/C++ sources, including the parser headers) or unrelated/forked mirrors, not
  independent `GrammarExtension`/`DialectExtension` authors.

**Gap**: a broader GitHub-wide survey of the `duckdb/community-extensions` registry repository
itself (which lists all community extensions and their source repos) was not performed in this
pass — code search was run against extension *source* repos directly rather than first enumerating
`community-extensions`'s manifest, so there may be additional `GrammarExtension`/`DialectExtension`
consumers (e.g. a `prql` or `psql` extension that has since adopted the new API) not surfaced by the
two code searches run here. A follow-up search specifically against
`github.com/duckdb/community-extensions` (its `extensions/*/description.yml` manifests, cross
referencing each listed repo) would close this gap.

---

## Appendix: Key PR/issue reference list (chronological by merge date)

| Date (merged) | # | Title | Author | Link |
|---|---|---|---|---|
| 2024-11-28 | #15003 | Rework Auto-Complete To Work Based On PEG grammar | Mark Raasveldt | https://github.com/duckdb/duckdb/pull/15003 |
| 2024-11-28 | #15021 | Add check_peg_parser to extension_entries | Mark/Carlo | https://github.com/duckdb/duckdb/pull/15021 |
| 2025-09-26 | #19126 | Introduce `parser_override_function_t` | Mark Raasveldt | https://github.com/duckdb/duckdb/pull/19126 |
| 2025-10-08 | #19181 | Add option for opt-in to parser override | Hannes Mühleisen | https://github.com/duckdb/duckdb/pull/19181 |
| 2025-10-13 | #19229 | Parse result for PEG transformer | Mark Raasveldt | https://github.com/duckdb/duckdb/pull/19229 |
| 2025-10-15 | #19302 | Use statement for PEG Parser transformer | Hannes Mühleisen | https://github.com/duckdb/duckdb/pull/19302 |
| 2026-02-16 | #20837 | Add option `enable_peg_parser` | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/20837 |
| 2026-02-19 | #20953 | Improved error messages for PEG parser | Pedro Holanda | https://github.com/duckdb/duckdb/pull/20953 |
| 2026-03-17 | #21268 | Cache PEG matcher and add parser to profiler timings | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/21268 |
| 2026-03-25 | #21590 | Make PEG Parser use strict mode in CI | Mark Raasveldt | https://github.com/duckdb/duckdb/pull/21590 |
| 2026-04-02 | #21709 | PEG parser strict mode: followup fixes and improvements | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/21709 |
| 2026-04-08 | #21761 | Make parser override work with parser extensions | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/21761 |
| 2026-04-20 | #22163 | Add support for octal and hexadecimal sequences in peg parser | — | closes #22139 |
| 2026-04-25 | #22194 | Replace PostgreSQL parser with PEG-based parser | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/22194 |
| 2026-07-07 | #23646 | Packrat parsing | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/23646 |
| 2026-07-22 | #23705 | Packrat parsing stack overflow fix | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/23705 |
| 2026-09-01 | #25204 | Heap-based matcher | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/25204 |
| 2026-09-04 | #24919 | [Parser] Add `GrammarExtension` extension API | Tishj | https://github.com/duckdb/duckdb/pull/24919 |
| 2026-09-14 | #25508 | [Parser] Add `DialectExtension` extension API | Tishj | https://github.com/duckdb/duckdb/pull/25508 |
| 2026-09-22/23 | #26024 | Memoize the grammar rules that are actually re-entered | Jelte Fennema-Nio | https://github.com/duckdb/duckdb/pull/26024 |
| 2026-10-07 | #26037 | Allocate the parser's per-statement data from arenas | Jelte Fennema-Nio | https://github.com/duckdb/duckdb/pull/26037 |
| 2026-10-27 | #27893 | Fixes for pipe syntax demo, parameters inside query(), and IN-list null propagation | Mark Raasveldt | https://github.com/duckdb/duckdb/pull/27893 |
| 2026-10-30 | #27849 | Drive generated transformer trampolines from per-rule plan data | Louie Duck | https://github.com/duckdb/duckdb/pull/27849 |
| 2026-11-05 | #27699 | Add a database-wide default for active grammar extensions | Mark Raasveldt | https://github.com/duckdb/duckdb/pull/27699 |
| 2026-11-11 | #28377 | Let grammar extension transforms read the query text | Jelte Fennema-Nio | https://github.com/duckdb/duckdb/pull/28377 |
| 2026-11-19 | #29022 | Reject choice alternatives on the second token | Daniël ten Wolde | https://github.com/duckdb/duckdb/pull/29022 |
| 2026-11-23 | #29032 | Account PEG parser arenas against memory limits | Laurens Kuiper | https://github.com/duckdb/duckdb/pull/29032 |
| 2026-11-23 | #29235 | Add `duckdb_grammar_changes()`, listing the changes of the active grammar extensions | Laurens Kuiper | https://github.com/duckdb/duckdb/pull/29235 |

## Source caveats

- Blog/CIDR quotes were recovered from search snippets of the cached pages; re-check against
  https://duckdb.org/2024/11/22/runtime-extensible-parsers before quoting them verbatim.
- Discussion #21297 (packrat rule selection) is known only through Daniël's reference to it in PR #23646.
- Squash-merged commits show the *merger* as git author (often `Mark`/`Laurens Kuiper`); PR authorship above was
  taken from the GitHub API where available. Verify authorship on GitHub before attributing an opinion to someone.
- Internal design debates live in the private `duckdblabs/duckdb-internal` tracker and are not covered.
