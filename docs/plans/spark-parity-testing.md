# Plan: test coverage for full parity with Spark 3.5 (settings and type coercion)

This plan is a self-contained handoff. Read it fully before starting. It assumes no memory of earlier
sessions. Read `README.md` and `test/fuzz/README.md` first; they describe the code layers and the
existing differential tests.

## Implementation status (kept up to date for the agents that continue this plan)

The plan below is unchanged. `[x]` = done and verified (CI green on the branch, zero FAIL / XPASS in both dialects under the
default, ANSI, time zone and decimal configurations); `[ ]` = not done or only partly done, with the reason.
Regenerate the tables: `python scripts/xfail_summary.py` (per xfail id: `docs/plans/spark-parity/known_differences.md`),
`python scripts/coverage_report.py` (COVERAGE.md). Spark JVM runs need `pip install pyspark==3.5.*` and Java 17.

**Workstream A: harness**
- [x] 5.1 column types compared (`duck_type_to_spark`), 5.2 error phase, 5.3 `-- @exact`
- [x] 5.4 settings per file / per case / `@matrix` / `--config`
- [x] 5.5 expected failures (`test/xfail.toml`, per configuration, XPASS and stale entries fail the run; `--no-xfail`, `--results`)
- [x] 5.6 other items (unit tests `test/test_harness.py`, names gating by SQL text, error class gated in `spark_strict` for types / settings files)

**Workstream B: settings**
- [x] B1 inventory of all 478 keys, `check_inventory.py`, `scripts/gen_inventory.py`
- [x] B2 `SET` / `RESET` / `SET TIME ZONE` (`test/cases/settings/set_command.sql`, `time_zone_command.sql`), `session_behaviour.sql`
- [x] B3 one case file per semantic setting (66 files, witnesses verified in Spark)
- [x] B4 `interactions.sql`, `interactions_time.sql`
- [x] B5 DuckDB settings do not leak (`scripts/check_duckdb_leaks.py`, `test/settings/duckdb_inventory.toml`)
- [x] Emulated: `session.timeZone` (partly: zone names and `window()` are xfails), `mapKeyDedupPolicy`, `legacy.sizeOfNull`,
  `jsonGenerator.ignoreNullFields`, `function.concatBinaryAsString`, `function.eltOutputAsString`, `chunkBase64String.enabled`,
  `decimalOperations.allowPrecisionLoss`, `legacy.statisticalAggregate`, `legacy.negativeIndexInArrayInsert`,
  `legacy.followThreeValuedLogicInArrayExists`; `ansi.enabled` runtime errors only
- [x] Parser settings (branch `work/parser-settings`), read when a statement is parsed (grammar hooks in
  `src/spark_grammar.cpp`), each with cases in `test/settings/extra/` recorded from Spark 3.5:
  `allowNamedFunctionArguments` (`mask`, `explode`, `explode_outer` take named arguments, Spark's errors for unknown,
  repeated and misplaced names), `legacy.allowParameterlessCount`, `legacy.allowStarWithSingleTableIdentifierInCount`,
  `legacy.allowZeroIndexInFormatString`, `legacy.setopsPrecedence.enabled` (the set-operation chain is rebuilt from the
  left), `ansi.relationPrecedence` (and Spark's default: a FROM list joins from the left, so a FULL / RIGHT join after a
  comma sees the earlier relations), `ansi.enforceReservedKeywords` (the parse result is checked for unquoted reserved
  words taken as identifiers; the 74 words were found by asking Spark; `sql_keywords()` reports them),
  `parser.escapedStringLiterals` and `ansi.doubleQuotedIdentifiers` (lexer switches: the tokenizer has no connection, so
  a statement they change is parsed again with a thread-local flag on). Their `conf-rejected` and `settings-*` xfails
  are gone, except: `ansi.doubleQuotedIdentifiers` only applies where the default parse succeeds, a double-quoted name
  where Spark's grammar takes only an identifier (qualifier, table / view name, column list, table alias) still fails to
  parse (`settings-ansi_doubleQuotedIdentifiers`, 4 cases).
- [ ] `parser.quotedRegexColumnNames` stays rejected (tier 3): Spark expands a backquoted regex in a select item (and
  in function arguments) by Java regex full matches, case-insensitive. Emulating it needs a Java-compatible matcher (the
  witness `(a)?+.+` uses a possessive quantifier, which RE2 and DuckDB's `COLUMNS()` lack), an empty expansion where
  `COLUMNS()` raises "No matching columns", a qualified regex star DuckDB has no syntax for, and the expansion inside
  function arguments (``count(`b|c`)`` is `count(b, c)`): well over the 150 lines of 9.2.
- [ ] `variable.substitute`: `${x}` outside a string literal (`SELECT ${x}`, identifiers) is a syntax error. Spark
  substitutes the statement text before parsing; the dialect's tokenizer has no connection to read the settings from and
  the statement fails to parse before any hook with a connection runs. Needs DuckDB to give the tokenizer (or a
  pre-parse hook) the ClientContext; with that, the reparse of the lexer settings would go away too.
- [x] `storeAssignmentPolicy` (ANSI / LEGACY / STRICT; STRICT's up-cast check now in both dialects) and
  `legacy.timeParserPolicy` are emulated (tier 1)
- [ ] `caseSensitive` (tier 1) is `partial`: under `true` the pre-bind pass binds the FROM clause on its own and
  raises UNRESOLVED_COLUMN / FIELD_NOT_FOUND for a column, select-list alias, relation name or struct field
  referenced in another case than its definition (`test/settings/extra/caseSensitive.sql`; `SET
  spark.sql.caseSensitive=TRUE` in `set_command.sql` passes now). Not emulated: columns or fields that differ only
  in case (DuckDB's binder resolves identifiers case-insensitively and renames such duplicates; one case pins it,
  `settings-caseSensitive`), table / view / CTE names, `USING` columns. Finishing it needs case-sensitive name
  resolution in DuckDB's binder
- [x] Tier 2, branch `work/semantic-settings`: a planner pre-bind pass (`src/spark_semantics.cpp`, DuckDB's
  `PlannerExtension::pre_bind_function`) rewrites the parsed statement with the session's settings right before
  DuckDB's binder decides: `groupByOrdinal`, `orderByOrdinal`, `groupByAliases`,
  `lateralColumnAlias.enableImplicitResolution` (both raise UNRESOLVED_COLUMN after binding the FROM clause on its
  own; a FROM clause that cannot be bound alone keeps DuckDB's reading), `legacy.ctePrecedencePolicy` (EXCEPTION:
  Spark's assertNoNameConflictsInCTE in `spark_strict`; LEGACY: Spark's substitution order, checked against Spark on
  CTE definitions, FROM and expression subqueries), `charAsVarchar`, `legacy.nullInEmptyListBehavior`,
  `legacy.allowAutoGeneratedAliasForView` (`spark_strict`); elsewhere: `legacy.createHiveTableByDefault`,
  `legacy.allowHashOnMapType` (`spark_strict`), `legacy.castComplexTypesToString.enabled`. Each has hand-written cases
  in `test/settings/extra/` recorded from Spark in every value. `interactions.sql` runs all 64 combinations (the harness
  compares `ORDER BY <integer literals>` unordered under `orderByOrdinal=false`, where Spark removes the sort)
- [ ] Still rejected (tier 3), with the reason in the inventory: `crossJoin.enabled` (Spark checks for cartesian
  products after its optimizer, and DuckDB's plan does not tell an explicit `CROSS JOIN` from `a, b` / `a JOIN b`
  or from the LATERAL VIEW rewrite: needs a marker from the grammar and a post-optimizer pass),
  `legacy.keepPartitionSpecAsStringLiteral` / `legacy.parseNullPartitionSpecAsStringLiteral` (the tokenizer drops a
  static `PARTITION (p = v)` of INSERT, so static partition inserts fail in every configuration, ids
  `settings-legacy_keepPartitionSpecAsStringLiteral` / `...parseNull...`: needs static partition inserts first, with
  the table's column order from the catalog), `timestampType` / `legacy.typeCoercion.datetimeToString.enabled`
  (owned with the TIMESTAMP_NTZ mapping); the parser settings (`parser.escapedStringLiterals`,
  `ansi.doubleQuotedIdentifiers`, ...) belong to the parser workstream
- [ ] `timestampType` / `legacy.typeCoercion.datetimeToString.enabled` stay rejected, so their rows of workstream D do not run
- [x] 9.5 generated column names (branch `work/names-corpus-fuzz-ci`): a select-list item without an alias gets Spark's
  generated name when the parser can spell it (`SetGeneratedColumnName` / `SparkNameText` in `src/spark_grammar.cpp`):
  operators and comparisons `(x + 1)`, `(- x)`, `~x`, `AND` / `OR` / `NOT`, `IS [NOT] NULL`, `BETWEEN`, `IN` lists,
  casts, literals (`-0.9`, `DATE '...'`, `TIMESTAMP '...'`), `a || b` as `concat(a, b)`, and functions called with plain
  arguments, with the default arguments Spark's name shows (`round(x, 0)`, `substr(s, 2, 2147483647)`,
  `split(s, p, -1)`, `mask(s, X, x, n, NULL)`, ...) and the upper-case math names (`SQRT(x)`, `CEIL(x)`). Only names
  that are not plain identifiers become aliases (an alias `a` would capture a column `a`). `generated_names.sql` has 30
  gating cases (CTAS / views over unaliased expressions, then a `SELECT` of those names), all pass; the share of
  statements with a result whose column names all match Spark's (report-only, `COVERAGE.md`) went from 9.5% (3,494 of
  36,604) to 42.4% (15,580 of 36,715) in the default `spark` run. Not named like Spark: `CASE`, `IF`, window functions, lambdas, `named_struct` / `struct`, `extract` /
  `date_part`, `substring` (the parser keeps `substr`), the `try_*` / `aes_*` functions with hidden defaults
- [x] Views capture settings (`view-captures-settings`, `legacy.useCurrentConfigsForView`): CREATE VIEW wraps the
  stored query in `spark_view_settings('<captured>')` / `spark_view_settings_end()`, so the Spark settings and ANSI
  mode of its creation are in force while DuckDB binds the view's query; the settings Spark reads at run time
  (`mapKeyDedupPolicy`, `jsonGenerator.ignoreNullFields`, `legacy.timeParserPolicy`,
  `legacy.castComplexTypesToString.enabled`, the session time zone) follow the session, like Spark's (checked
  against Spark). Not captured: the session time zone (DuckDB's `TimeZone`)
- [x] `mapKeyDedupPolicy`: NULL keys raise NULL_MAP_KEY, and Spark's row / position order of NULL_MAP_KEY and
  DUPLICATED_MAP_KEY; `from_json` maps keep the last value of a repeated key under either policy. Left:
  `size(map(1, 'a', 1, 'b'))` in a SELECT without FROM is 2 in Spark under both policies (an optimizer folding
  quirk: with a FROM clause or wrapped in `abs` it follows the policy), and `explode(map)`'s column names
  (`settings-mapKeyDedupPolicy`, names workstream)
- [x] `decimalOperations.allowPrecisionLoss=false`: the division result type follows Spark's DecimalPrecision rule
  (integer and fraction digits capped at 38, the excess split between them)
- [x] `SET spark.sql.session.timeZone` rejects a zone id in another case (`est`) in both dialects (`time_zone_command.sql` 37)

**Workstream C: type matrices** (`scripts/gen_type_cases.py`, `test/fuzz/args_sweep.py --types`)
- [x] C1-C5, C7-C14 generated, recorded from Spark, run in both dialects
- [x] C6 generated (21,995 statements, one example per function, up to 4 slots, 22 types; numbers compared with tolerance),
  `test/golden/signatures.json.gz`, `scripts/check_int_parameters.py` (report only: its output is noisy)
- [ ] Burn-down of the `types-open-c1` ... `types-open-c14` ids (see known_differences.md for counts). Done so far: float with decimal is
  DOUBLE, bool to timestamp, `-9223372036854775808`, `COALESCE` / `array` / `CASE` / nested common types, `IN` lists and `BETWEEN`
  through Spark's implicit casts, string parameters of string / regexp / date functions, INT parameters truncate fractions.
  Second pass (branch `claude/charming-gates-4xdtsm`): exact decimal division (HALF_UP to Spark's result scale, checked
  against Python's `Decimal` on 21,000 random operand pairs and against live Spark on 300), decimal to integral casts wrap
  like `Decimal.toLong`, `CAST(<integral> AS BINARY)` is the big-endian bytes, `median` / `percentile` are DOUBLE,
  `round` / `bround` of NULL and strings are DOUBLE, `skewness` / `kurtosis` NULL for zero variance, boolean equality with
  FLOAT / DOUBLE / DECIMAL, `IN` over structs compares by position when the field types agree and needs the same field
  names when a cast is needed, mixed kinds raise `DATA_DIFF_TYPES` (they crashed the process with SIGSEGV or raised
  INTERNAL errors before), `array_insert` past Spark's array size limit raises `COLLECTION_SIZE_LIMIT_EXCEEDED` (a huge
  position exhausted memory before: constant folding built the padding), `sequence` past that limit raises the same error
  before `generate_series` allocates (it asked for 32 GiB and starved later statements of CI's DuckDB worker), string arguments of the INT parameters of
  `regexp_extract` / `regexp_extract_all` / `regexp_instr` / `sha2`, DOUBLE parameters of the math functions (`sqrt`,
  `atan2`, `pow`, ...) and of `skewness` / `kurtosis` take numbers and strings only (booleans, dates, arrays, ... are
  Spark's `UNEXPECTED_INPUT_TYPE`; the math functions used to accept them). Against the expected failures this branch
  started from, no case fails and these pass now: default 468 (`spark`) / 1,232 (`spark_strict`), ANSI 270 / 648, time
  zone 123 / 259, `allowPrecisionLoss=false` 17 / 17; their entries left `test/xfail.toml`.
  `scripts/xfail_from_failures.py --write` replaced no entries before (it compared ids with file names); fixed.
  Third pass (same branch, after #6): `spark_strict` rejects what Spark's analyzer rejects for casts (Spark's
  `Cast.canCast`, and `canAnsiCast` for `TRY_CAST` and under ANSI, derived from and checked against the C1 matrix), for
  function argument types (`src/spark_arg_types.inc`, generated by `scripts/gen_arg_type_rules.py` from Spark's C6
  answers: only rejections where Spark names the parameter, and only for positions whose verdict does not depend on
  the other arguments), and for inline tables / `CASE` without a common type; DuckDB's unclassified type errors raised
  inside the extension's binds carry `DATATYPE_MISMATCH` (error classes are gated in `spark_strict`). Decimal arithmetic
  counts `CAST(1 AS INT)` as DECIMAL(10,0) and `1L` / `1S` / `1Y` as literals (the tokenizer marks typed literals
  with `typed_literal`); BIGINT with DECIMAL widens through DECIMAL(20,0); `nullif` uses Spark's equality. ANSI implicit
  casts for arithmetic and common types (below). Against the expected failures on `main` after #6, no case fails and
  these pass now: default 196 (`spark`) / 15,133 (`spark_strict`), ANSI 418 / 11,643, time zone 0 / 5,814,
  `allowPrecisionLoss=false` 48 / 799.
  Fifth pass (branch `work/common-types`), the open causes of the common-type ids (c4, c5, c11, c13, c14), all in the
  plan pass after binding (`SparkPostBind`: the input type of a cast DuckDB's binder added is the cast's child, found
  by the cast having the location of the value it converts) unless said otherwise:
  set operations widen each column like `WidenSetOperationTypes` (left to right, string promotion, struct field names,
  equal up to field names passes) and `spark_strict` raises `INCOMPATIBLE_COLUMN_TYPE` at analysis where there is no
  common type; a string with a number or a datetime combines to STRING in the Spark dialects outside ANSI mode (a
  combine-types rule, `spark_types.cpp`), so `UNION` of a string and a number and `IN (subquery)` of a string and a
  number are strings as in Spark, rendered with Spark's string of the value; `VALUES` rows of a string and a number /
  date are `INVALID_INLINE_TABLE` in both dialects (other pairs without a common type in `spark_strict`); JOIN `USING`
  / `NATURAL` keys compare like Spark's `=` (a string key that does not convert is NULL outside ANSI, a boolean with a
  number as the number) and keys Spark cannot compare are `BINARY_OP_DIFF_TYPES`; `CASE` / `coalesce` / `nvl2` / `IN`
  lists use `findWiderCommonType` (the types with a string first), no string promotion of a boolean, struct field
  names must agree, and `spark_strict` raises `DATATYPE_MISMATCH` without a common type; `greatest` / `least` and
  `array_union` / `array_intersect` / `array_except` / `arrays_overlap` without a common type (no string promotion)
  are errors in `spark_strict`; WHERE / aggregate `FILTER` conditions that are not booleans are errors in
  `spark_strict`, JOIN ... ON conditions (also `ON NULL`) and `filter(array, x -> ...)` predicates are checked by the
  binds of `spark.join_condition` / `spark.filter_predicate` (the grammar wraps them; the bind returns the condition
  itself, so hash joins are unchanged), and a HAVING condition is cast with Spark's cast (a string that is not a boolean
  and a date are NULL, a timestamp is true unless it is the epoch); FLOAT with DECIMAL combines to DOUBLE (a
  combine-types rule: set operations, `VALUES`, `IN (subquery)`). Pinned by `test/cases/common_types.sql`.
  `spark_strict` checks both `assert_true` arguments before evaluating the macro, including the message
  for a constant true predicate. These are bind rules only: they do not change DuckDB's execution of
  scalar subqueries in a CASE arm or provide Spark's lazy assertion-message semantics.
  Measured on DuckDB v2.0.1 against the base before the pass: passing cases (PASS, `spark` / `spark_strict`) default
  61,625 / 66,621 -> 63,017 / 70,255 (55 of them the new `common_types.sql`: 30 / 54; 3 / 3 from the base's goldens
  re-recorded with Spark 3.5.10), ANSI 27,913 / 31,180 -> 27,968 / 33,164, time zone 13,284 / 16,097 -> 13,312 /
  16,127, `allowPrecisionLoss=false` unchanged (2,823 / 2,816); FAIL=0, XPASS=0, stale=0 in all eight. No case that
  passed on the base fails or is expected to fail; in `spark` 113 cases of C5 / C6 that passed as both-engines-reject
  now return rows where Spark rejects the call (LENIENT): list functions with a string and a number (below).
  `types-open-c5` 3,528 -> 401 cases, `-c4` 385 -> 331, `-c11` 748 -> 386, `-c13` 40 -> 8, `-c14` 302 -> 82 (and `-c6`
  6,102 -> 1,850: its `VALUES` inputs of a string and a number).
  Open, with ids: `UNION` of structs that differ only in field names (Spark keeps the first input's names and compares
  by position; DuckDB's set binder makes a struct of all the fields, and DuckDB's STRUCT cast matches fields by name,
  so a positional common type fails in the binder: needs a positional struct cast in DuckDB or a set-binder hook);
  `spark_strict`'s class of `IN (subquery)` without a common type (DuckDB's binder raises an unclassified error before
  the plan pass; `ClientContextState::OnPlanningError` could re-raise it with Spark's class, but relations bound
  through the client API, which the harness and Python use, do not go through it); `nanvl` argument types and its
  FLOAT result; `element_at(map, key)` and the other array / map functions of C5 (`array_append`, `array_position`,
  `array_remove`, `array_contains`: the element type with the value); in the lenient dialect these list functions now
  also accept a string with a number (the string promotion rule reaches DuckDB's list functions; Spark rejects the
  call; `spark_strict` rejects it only where the argument rules of C6 do); the common type of two DECIMALs wider than
  38 digits in a set operation (Spark keeps the scale, `spark_types.cpp` keeps 6 fraction digits: decimal typing);
  aggregates over types Spark rejects; ANSI mode's common type of a string and a number in set operations
  (`ansi-implicit-cast`).
- [ ] Workstream C burn-down, arithmetic / decimals / casts / literals (branch `work/arith-decimal-literals`; ids
  `types-open-c1`, `-c2`, `-c3`, `-c7`, `-c8`, `-c9`, `-c10`, `-c15`, `datetime-literal-forms`, `runtime-arithmetic-error`).
  Fixed, each pinned in `test/cases/arithmetic_regressions.sql` (recorded from Spark 3.5.10): `pmod` has the type of `%`
  (the value cast into it, NULL when it does not fit); `shiftleft` / `shiftright` / `shiftrightunsigned` of TINYINT /
  SMALLINT are INT; `div` of decimals truncates the exact quotient and wraps it like `Decimal.toLong` (it went through
  DOUBLE); decimal products wider than 128 bits are computed exactly (256-bit) before the HALF_UP rounding (they were
  NULL); decimal division under `allowPrecisionLoss=false` uses Spark's no-loss rule (integral and fraction digits capped
  separately); an untyped NULL next to a decimal takes the decimal's type; a string or NULL minus a DATE is a date
  difference, a NULL next to a TIMESTAMP a TIMESTAMP; `round` / `bround` and `floor` / `ceil` with a scale have Spark's
  RoundBase types (the latter exact on decimals, numbers and strings implicitly cast to a decimal); TIMESTAMP to DECIMAL is
  exact and TIMESTAMP to BOOLEAN is Spark's; a 38-digit decimal to TIMESTAMP follows Scala's DECIMAL128 rounding; NaN and
  infinities cast to DECIMAL are NULL under ANSI (Spark 3.5); TIMESTAMP to DECIMAL out of range is
  NUMERIC_VALUE_OUT_OF_RANGE under ANSI; `conv` overflow is ARITHMETIC_OVERFLOW under ANSI; `timestamp_seconds` of a
  decimal below the microsecond raises like Spark; `to_json` writes NaN / infinities as strings and binaries as base64;
  `format_string('%s')` renders maps and structs like Spark's internal rows; a DOUBLE literal out of range and a decimal
  literal of more than 38 digits are errors; `date_add` / `date_sub` with a constant non-integer string is
  SECOND_FUNCTION_ARGUMENT_NOT_INTEGER (under ANSI, a malformed day string literal next to a date, timestamp or
  string literal raises CAST_INVALID_INPUT at runtime). This includes explicit-zone `TIMESTAMP` and `TIMESTAMP_NTZ`
  literals; a written cast to the same type is not a literal. This does not generalize to arbitrary expressions.
  `test/diagnostics/date_day_baseline.sql` records the remaining differences from Spark 3.5.9/3.5.10:
  without ANSI, Spark rejects `left('1', 1)` during analysis and propagates INVALID_INDEX_OF_ZERO while analyzing
  the foldable string cast of `element_at(array(1), 0)`, even for a NULL date. The dialect can fold the former and
  evaluates the latter at runtime or skips it. In either mode, a throwing scalar-subquery day can run with a
  volatile NULL date where Spark skips it. Conversely Spark can fold a malformed ANSI *literal* cast and raise
  with that same volatile NULL date where the dialect returns NULL. These diagnostics are not XFAIL retirements.
  A NULL map key is NULL_MAP_KEY (after
  any duplicate key of an earlier row); store assignment under LEGACY rejects what `CAST` rejects (both dialects),
  STRICT does not up-cast BIGINT to TIMESTAMP_NTZ; `INSERT OVERWRITE` binds the INSERT before the DELETE, so an analysis
  error leaves the table as it was (it emptied it). `spark_strict` now rejects the operand types Spark rejects for `/`,
  `%`, `div` (ANSI: a string next to an integer is allowed for `div`), unary `+` and `~`, `date + BIGINT`, `concat` of
  maps / structs / arrays mixed with strings, `concat_ws` of maps / structs / nested arrays, `sort_array` with a
  non-literal order and runs of digits and letters that Spark lexes as identifiers (`0x1F`, `1_000`, `1L2`, `1e`). The
  harness classifies a binder / parser error of a statement that a token rewrite split in several (INSERT OVERWRITE) as
  an analysis error. Against the expected failures this branch started from, no case regresses and these pass now:
  default 239 (`spark`) / 1,474 (`spark_strict`), ANSI 161 / 1,095, time zone 66 /
  204, `allowPrecisionLoss=false` 426 / 1,125 (expected-failure entries, cases x dialects x configurations, before -> after: `types-open-c3` 1,373 -> 3, `-c8` 754 -> 0, `-c9` 20 -> 0, `runtime-arithmetic-error` 8 -> 0, `-c2` 233 -> 20, `-c1` 189 -> 58, `-c10` 180 -> 38, `-c7` 368 -> 181, `-c15` 21 -> 5; what is left of c3 / c10 under ANSI is a string next to a DATE / TIMESTAMP, ANSI's implicit casts).
  Not done, and why: `CAST(<BIGINT min / max> AS TIMESTAMP)` (Spark saturates to Long.MIN / MAX microseconds, which DuckDB
  reserves for -infinity / infinity); `CAST('10:00:00' AS TIMESTAMP)` (Spark puts today's date: the recorded golden is
  date-dependent); `format_string('%s', <binary>)` (Java's object hash); the strict leniencies of `c7` with interval range
  columns, map columns and LEGACY decimal / string to interval range (interval session's types), and the lenient
  dialect's store assignments that Spark rejects (they insert rows, so the later SELECT differs: kept as `types-open-c7`
  for `spark` only); `INSERT OVERWRITE` of a query that reads the overwritten table or that fails while the rows are
  written (it runs as DELETE + INSERT); `range(<non-literal>)` (Spark requires a literal, the dialect evaluates the
  expression); `datetime-literal-forms`: its remaining cases are not literal forms but `IN (subquery)`, `JOIN USING` and
  `nvl2` of a string with a DATE / TIMESTAMP (DuckDB casts the string strictly: the common-type workstream's cause; the
  id is assigned by the classifier from the error text)
- [x] Fourth pass: a user project's findings (docs/plans/user-feedback-fixes.md). Fixed: an alias on the rewritten
  `coalesce` leaked into function arguments (read as a named argument: `substring` / `left` / user macros over
  `coalesce` failed to bind); window functions inside window definitions (the inner windows are computed in a derived
  table; with GROUP BY / HAVING or over a join with qualified references an `UNSUPPORTED_FEATURE` error); `sum` / `avg`
  / the statistics aggregates over strings (NULL for a non-number, ANSI keeps the error); PIVOT matches IN values by
  value (`pivot_key`); `to_date` / `to_timestamp*` ignore the format for a date or timestamp; `spark_strict` rejects
  `CHAR` / `VARCHAR` without a length, `DOUBLE PRECISION` and `FLOAT(n)`. New generators: C15 composition
  (`scripts/gen_composition_cases.py`: every documented example with an argument wrapped in each rewritten form), C16
  format arguments by input type, C17 type names (`scripts/gen_type_name_cases.py`), string aggregates in C12, and
  `user_feedback.sql`, `rewrite_positions.sql`, `value_matching.sql`, `nested_constructs.sql`. What they found and is
  fixed: `var_pop` / `stddev_pop` / `covar_pop` / `regr_*` are aggregates of the dialect (OVER, DISTINCT, FILTER),
  `from_unixtime` / `to_char` of a string that is not a number are NULL, `from_csv(NULL)` is NULL, `from_json` under
  `spark_strict`. Open, with ids: `macro-aggregate` (stddev, var_samp, kurtosis, median, try_sum, ... are macros: no
  OVER / DISTINCT / FILTER), `subquery-argument`, `foldable-arguments`, `types-to-char`, `try-aggregate-interval`
- [x] 9.3 remap evaluated and not kept (branch `work/interval-ntz`; numbers in docs/perf-log.md): DuckDB's calendar
  functions on `TIMESTAMPTZ` are 9-22x slower than on `TIMESTAMP` (year, date_trunc, + INTERVAL 1 MONTH, CAST AS DATE,
  GROUP BY day; 2.2-3.1x for strftime / CAST AS VARCHAR), the `05_date_bucketing` workload would go from 1.42x to about
  4.7x (UTC) / 6.1x (America/Los_Angeles), and about 160 TIMESTAMP sites in `src/` plus 15 macros would change. So
  TIMESTAMP stays the session wall clock and TIMESTAMP_NTZ the `spark_timestamp_ntz` alias; `timestampType=TIMESTAMP_NTZ`
  stays rejected (it is not made trivial: it would need the remap); one entry in `test/fuzz/known_differences.toml`.
- [x] 9.3 step 1 / 9.4 type names: the harness maps the `spark_timestamp_ntz` result alias to `timestamp_ntz` (the
  Python client reports it under DuckDB v2.0.1); TRY_CAST to TIMESTAMP_NTZ, `localtimestamp`, `convert_timezone` return
  it; `median` / `percentile` of intervals keep the family's range (fraction dropped like Spark), `extract` of
  MONTH / HOUR / MINUTE of a range is TINYINT. `types-ntz` 662 -> 4 cases (`ARRAY<TIMESTAMP_NTZ>`: the grammar maps a
  nested TIMESTAMP_NTZ type string to TIMESTAMP; under ANSI the common type of an NTZ and a string in CASE / coalesce),
  `types-interval` 83 -> 10 (a stored INTERVAL column loses its range, `interval-range-table-column`;
  `ARRAY<interval day>` type strings; `nullif` of two ranges)
- [x] Implicit conversions Spark's analyzer refuses between an interval range / TIMESTAMP_NTZ and another type (UNION, IN,
  comparisons, boolean contexts, arithmetic operands, function arguments) are bound to `SparkRejectedAliasCast` and raised
  as `[DATATYPE_MISMATCH]` when the statement is bound (post-bind; an INSERT after its store assignment), instead of
  DuckDB's run-time "Unimplemented type for cast"; TRY_CAST keeps its NULL. A range-family cast (`CAST(day AS INTERVAL
  YEAR)`) is rejected post-bind too; spark_strict rejects CAST to TIMESTAMP_NTZ from types other than string / date /
  timestamp. Also: interval ranges render as `INTERVAL '1-2' YEAR TO MONTH` in implicit string conversions, `hash` /
  `xxhash64` of intervals, literal seconds truncated to microseconds, `interval +/- NULL`, `TIMESTAMP - NULL`,
  `string +/- day-time interval`, `window()` / sliding windows under a session zone (UTC epoch buckets, `tz-window` 5 -> 0),
  `CAST(timestamp AS BOOLEAN / DECIMAL)`. Cases: `interval_ntz_typing.sql`, `interval_ntz_zones.sql` (UTC, Los Angeles,
  Kolkata). `interval-typing` 3,411 -> 1,208, `ntz-typing` 1,041 -> 349, `interval-values` 94 -> 50
- [ ] Left: `interval-typing` / `ntz-typing` are now mostly DuckDB's own binder errors without a Spark class (`Cannot
  compare values ... in IN/ANY/ALL`, `No function matches` for bit_and / explode / array functions over an interval or
  NTZ, `Cannot deduce template type`) and strict leniencies of the C1 / C7 matrices (CAST / INSERT of an interval or NTZ
  that Spark refuses); `ntz-values` 39 -> 37 (to_timestamp / to_timestamp_ltz of an NTZ with a format under a session
  zone, to_timestamp_ntz of a number, `CAST('Infinity' AS TIMESTAMP_NTZ)`, to_csv of an NTZ);
  `interval-values` (corpus: CalendarInterval rendering, the DT / 5 overflow, from_csv / from_json interval schemas);
  `tz-dst-gap-cast` 21 -> 8 (a `TIMESTAMP '...'` literal in a DST gap is a DuckDB typed literal, normalized only when the
  plan is optimized: `concat` / `||` / `format_string` / `to_json` fold the raw wall clock first; needs the literal bound
  through the dialect, a grammar change; `sum` / `avg` of TIMESTAMP under a session zone)
- [ ] Fifth pass, function and aggregate types (branch `work/function-types`; cases pinned in `test/cases/function_types.sql`,
  golden from Spark 3.5):
  - [x] `macro-aggregate`: `var_samp` / `variance` / `stddev(_samp)` / `std` / `skewness` / `kurtosis` / `covar_samp` /
    `corr` are aggregates of the dialect with Spark's CentralMomentAgg / Covariance / PearsonCorrelation update, merge
    and evaluate formulas (a row is merged as a one-row state, which reproduces Spark's single-row partitions bit for bit;
    `legacy.statisticalAggregate` read at bind time); `median` / `percentile` are an exact percentile aggregate (Spark's
    interpolation, array of percentages, frequency, year-month / day-time intervals truncated to INT months / LONG
    microseconds with the full-range result type). OVER, DISTINCT and FILTER work. `try_sum` / `try_avg` were aggregates
    already; they now take a TIMESTAMP (seconds, DOUBLE) like `sum` / `avg`.
  - [x] `types-to-number` (DECIMAL(p, s) from the format, NULL format DECIMAL(10,0)), `types-ceil-scale` (`ceil` / `floor`
    with an INT literal scale: Spark's RoundBase DECIMAL type and CEILING / FLOOR rounding), `types-to-char` (Spark's
    rule is by value: fraction digits that do not fit print '#'), `types-percentile-disc` (DOUBLE), `types-pivot` (count
    BIGINT), `types-lambda-index` (INT), `types-void` (`concat` of untyped NULLs is STRING), `try-aggregate-interval`
    (no case left).
  - [x] `types-open-c6` / `types-open-c12` by root cause: `spark_strict` reports DuckDB's type errors raised while a
    SELECT binds (macro bodies: list functions, bitwise operators, ...) as DATATYPE_MISMATCH (a ClientContextState
    rebinds the statement to raise the classified error; the Python relation API skips the rebind, so the harness takes
    the error from `execute()`: `test/engines.py` `bind_error_fallback`, README limitation); `named_struct` / `stack`
    argument errors carry Spark's classes; shift functions (INT unless BIGINT), `lpad` / `rpad` paddings of other types,
    `try_to_binary` / `try_aes_decrypt` with non-string formats, `array_remove` / `array_position` (Spark's
    findTightestCommonType; `ARRAY_FUNCTION_DIFF_TYPES` in `spark_strict`, part of `strict-array-function-types`).
  - [x] C12 strict `min` / `max`: Spark 3.5.9 rejects a map or an array/struct containing a map at analysis with
    `DATATYPE_MISMATCH.INVALID_ORDERING_TYPE`, even for typed NULLs. A VOID argument returns VOID NULL; an orderable
    typed NULL keeps its type. `types/extrema_orderability.sql` records both ANSI modes. This retires 20 strict
    cases in each of default, ANSI and Los Angeles.
  - [x] C12 strict `lag` / `lead` with an explicit scalar default: coerce the bound third argument to the value type;
    do not widen the result. A DATE NULL default for an INT value fails **analysis** with
    `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`; an untyped NULL is legal. A malformed string default for INT
    produces NULL in legacy mode and `CAST_INVALID_INPUT` at runtime under ANSI. The lenient and native
    binders are unchanged. A string default for an ANSI interval uses the target range (`'1'` for DAY means
    one day). Interval defaults must match the logical range even inside collections: MINUTE and
    CalendarInterval are not HOUR. A string's zone offset is ignored for TIMESTAMP_NTZ, applied for TIMESTAMP.
    `types/offset_window_default.sql` records 45 cases on Spark 3.5.10 in both modes. Eight strict `lag`
    cells retire per C12 configuration.
    Nested defaults are validated for known type mismatches but converted by the native binder, as before
    `8b918b63`. DuckDB LIST stores only its child type; MAP stores key and value types, not Spark's
    `containsNull` or `valueContainsNull`. The window binder cannot recover those flags from a bound column.
    In legacy Spark, a string-to-int element/value cast can introduce NULL. The non-nullable targets require
    `UNEXPECTED_INPUT_TYPE`, while the nullable controls (cases 35–36) return `[7, 8]` and `{3: 7}`.
    The dialect accepts both pairs.
    `test/diagnostics/offset_window_baseline.sql` retains the Spark 3.5.10 goldens for the explicitly
    out-of-parity inputs. Run `test/run_duckdb.py --dialect <dialect> test/diagnostics/offset_window_baseline.sql`
    separately from CI. Actual FAILs expected: **spark_strict** cases 1–2 (legacy nullability); **spark**
    cases 3–4 (ANSI day/hour defaults parsed as seconds) and case 5 (both settings, ordinary TIMESTAMP
    ignores the string's offset). These are not xfails. The `offset_default` parser checks also enforce
    the correct strict day/hour and ordinary timestamp values independently of the lenient differences.
    Frame-rejection checks and the missing-column class remain open differences.
  - [x] Ordered, unqualified `lag` and `lead` accept postfix `IGNORE NULLS` / `RESPECT NULLS` in both Spark
    dialects. Spark 3.5's `SqlBaseParser.g4` places the option after the call and before `OVER`; the dialect PEG
    uses the existing window's null-treatment flag, without moving tokens or changing native DuckDB syntax.
    `types/offset_window_null_treatment.sql` covers named windows, partitions, negative and zero offsets,
    defaults and a matching explicit lead frame. With an explicit postfix offset, `spark_strict` checks the
    bound offset before DuckDB widens it to BIGINT. A row-dependent INT raises `DATATYPE_MISMATCH.NON_FOLDABLE_INPUT`;
    an INT expression or bound INT parameter may be foldable. Spark 3.5.9 and 3.5.10 report
    `_LEGACY_ERROR_TEMP_1035` for a BIGINT literal (implicit coercion changes the required frame) and
    `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` for a boolean `lead` offset. A typed INT NULL passes analysis
    but fails at execution on nonempty input. The lenient binder retains its native behavior.
    Explicit frames still use the ordinary offset-window binder:
    it can accept mismatched frames Spark rejects. Explicit aliases agree; inferred labels retain DuckDB's
    spelling rather than Spark's synthetic offset frame. Postfix treatment on `first_value`, `last_value`,
    `nth_value` and other functions is outside this change, including Spark's no-op `RESPECT NULLS` on aggregates.
  - [x] C12 strict **plain `collect_set` input validation**: the existing macro rejects MAP anywhere in its bound
    argument at analysis (`DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE`), even for typed NULL or empty input.
    `collect_list`, lenient `collect_set`, native DISTINCT and projection naming are unchanged.
    `types/collect_set_input.sql` records Spark 3.5.9/3.5.10 in both ANSI settings. It also pins three **open** gaps:
    - CalendarInterval is legal in Spark. One month and thirty days make two set members, both as scalars and
      inside arrays. The dialect's sorted macro still rejects CalendarInterval; native DISTINCT counts one in
      each case. Input validation does not implement component-wise equality.
    - An external DISTINCT or FILTER is still rejected as a macro modifier. Spark checks a nondeterministic
      FILTER first (`_LEGACY_ERROR_TEMP_1024`), even for a MAP operand and even when `rand` has a constant seed.
    - OVER still fails rather than producing a window column. Spark's labels, outer references and explicit
      alias for ROWS-only and expression-ordered windows are recorded as controls, not implemented here.
  - [x] C12 strict `min_by` / `max_by`: Spark 3.5.9 and 3.5.10 validate only the ordering key. A MAP or
    CalendarInterval, including inside arrays or structs, fails analysis even for typed NULLs and filtered or
    window aggregates. A VOID key is legal and yields NULL of the payload type. Year-month and day-time keys
    are orderable. `types/by_orderability.sql` covers both ANSI modes; `values_exact.sql:328` no longer needs
    `strict-calendar-interval-gaps`. Lenient windows retain their native behavior; no tie-breaker is specified.
    For competing errors, Spark 3.5.10 checks a non-boolean aggregate FILTER before the key; with a boolean
    filter, it checks the key before rejecting a filtered or DISTINCT window. `types/by_error_precedence.sql`
    records both ANSI modes. Missing operands still fail resolution first (DuckDB's native missing-column
    diagnostic can lack Spark's `UNRESOLVED_COLUMN` class).
  - [x] Strict inline-table string phase gap: the remaining 36 C6 queries (repeated under ANSI) mixed strings with
    day-time or year-month intervals. The strict `VALUES` check now folds those interval types without string
    promotion instead of letting DuckDB convert a string at execution. If DuckDB rejects the column before the
    post-bind check (e.g. string first), the error is still at analysis but may not have Spark's error class.
  - [ ] Left, with reasons: `round` / `bround` DECIMAL result types (left to `work/round-perf`, which changes the same
    bind);
    `NOT` / arithmetic on non-numeric operands found by C6 (operator typing); `approx_percentile` values (Spark's
    Greenwald-Khanna summary with the accuracy argument; DuckDB's quantile_disc differs for small accuracies);
    `types-struct-field-names` (a parenthesized tuple is DuckDB's unnamed `row()`; naming it after the column / lambda
    variable without changing inferred projection labels is still open). `lambda_result_tuples.sql` records the
    schema and lookup contract, including decoded string keys versus dynamic keys. Replacing `row` with `struct_pack`
    changes even enclosing expressions' inferred labels. A `FunctionExpression` subclass rendering the original
    `row` preserved live labels but not stored views: after reopening the database, DuckDB deserialized an ordinary
    `struct_pack`, and the view's CTE could no longer resolve the saved `row` header. Keep the native tuple and `IN`
    rules until the binding and naming behavior can both survive that round trip.
    `subquery-argument` (DuckDB rejects subqueries
    in lambda bodies; would need hoisting uncorrelated subqueries out of the lambda); `foldable-arguments` (Spark folds
    some constant expressions that other functions' literal checks reject). For `named_struct`, source eligibility
    and the bound expression must both be foldable: the dialect recognizes literals, parameters with supplied
    values, COALESCE, CASE, IF, GREATEST/LEAST, CAST, array construction/subscript and named struct construction/field
    access. Other source forms and deeply nested names are conservatively rejected; there is no general Catalyst
    evaluator. Name resolution still uses DuckDB's binder. Unlike Spark's optimizer, a false filter can prevent
    a constant ANSI cast in a **value** from running; schema discovery never evaluates values.
    Strict `sort_array` checks its bound array for MAP or CalendarInterval, including inside arrays and structs.
    The check runs inside the builtin macro, after argument binding. It applies to positional and named arguments
    of `system.spark.sort_array`, not to user-schema macros, and does not change projection labels.
    The nonliteral direction check still runs during transformation so it also rejects invalid directions in unused
    CTEs. On a referenced call with two errors, this can report the direction before an unresolved column or a
    non-orderable array; Spark resolves the children and checks the array first. This change does not tighten
    literal direction coercion or untyped NULL result typing. `lag` defaults of another type are accepted;
    `median` / `percentile` with ORDER BY or a frame in a window are accepted (Spark:
    INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC).

**Workstream D: configurations**
- [x] ANSI (all of types including C6, plus operators, literals_types, functions_examples(_math), queries, ddl_dml), time zone
  `America/Los_Angeles` (C1, C2, C4, C10, C12, functions_examples(_math)), `allowPrecisionLoss=false` (C3, C8): recorded, run, xfail entries
- [x] `signatures.json.gz` recorded a second time under ANSI (`test/golden/ansi.enabled=true/signatures.json.gz`, from the C6
  golden recorded with `make_golden.py --config spark.sql.ansi.enabled=true`; `args_sweep.py --types --record --config
  spark.sql.ansi.enabled=true`); C6 runs in the ANSI configuration (`scripts/case_group.py`, group `types-args`)
- [ ] `caseSensitive`, `timestampType`, `datetimeToString` rows of workstream D (the settings are rejected)
- [ ] ANSI implicit casts (branch `work/ansi-phase`): emulated for arithmetic (a string next to an integer is a BIGINT,
  next to a fraction a DOUBLE, `CAST_INVALID_INPUT` when evaluated; two strings, or a string and an untyped NULL, are
  `BINARY_OP_WRONG_TYPE`; an integer with FLOAT is DOUBLE), for common types (`CASE`, `COALESCE`, `array`, `IN` lists),
  for comparisons (a boolean with a number, a binary or a datetime is `BINARY_OP_DIFF_TYPES`; a string is cast with ANSI
  semantics to BIGINT next to an integer, DOUBLE next to a fraction or a decimal, the other type otherwise: `'1.0' = 1`,
  `1 < 'abc'` fail) and for the numeric parameters of functions (`as_<type>`, `as_double_param`, `as_round_operand`, the
  operand of `abs` / `negative` / `positive` / `sign` / `ceil` / `floor`: `abs('a')` is `CAST_INVALID_INPUT`); cases in
  `test/cases/ansi/ansi_comparisons.sql`, `ansi_function_args.sql`. Open: set operations (`UNION` of a string and a
  number: DuckDB's set-operation binder decides the type, there is no bind hook for it; most of the remaining
  `ansi-implicit-cast` and `runtime-cast-error` entries of C4 / C5 / C14 are such unions), `IN (subquery)` (same cause
  as without ANSI), and the per-function differences of C6 under ANSI that also exist without ANSI (`types-open-c6`)
- [x] Run-time errors (`runtime-error-other`, branch `work/ansi-phase`): `elt` out of range under ANSI
  (`INVALID_ARRAY_INDEX`), `split_part(s, d, 0)` (`INVALID_INDEX_OF_ZERO`), `regexp_extract` / `regexp_extract_all` with
  a group the pattern lacks (`REGEX_GROUP_INDEX`). Left (documented in known_differences.md): `count(DISTINCT map)`
  (Spark fails when the query runs), `hll_sketch_agg` lgK range and `hll_union_agg` of different lgK (the dialect's
  sketches carry no lgK), case-sensitive zone ids (`convert_timezone('utc', ...)`, time zone session), `xpath` /
  `schema_of_json` of invalid input
- [x] Error phases and strict leniencies (branch `work/ansi-phase`, cases in `test/cases/phase_and_strict.sql`):
  `element_at` / `try_element_at` index 0 raises when the query runs (`phase-element-at-zero`); an invalid DATE /
  TIMESTAMP literal raises when the query is analyzed (`phase-typed-literal`: the literals are folded in the post-bind
  hook); `spark_strict` rejects CHAR / VARCHAR in `from_json` / `from_csv` schema strings
  (`strict-char-varchar-schema`), INTERVAL / VOID columns of `parquet` / `orc` / `csv` tables (`json`: INTERVAL)
  (`datasource-types`) and a generator over a window function (`lenient-generator-window`). Not changed:
  `lenient-in-subquery-aggregate` is a Spark 3.5 planner failure (IllegalStateException) that the lenient dialect does
  not reproduce on purpose. The entries filed as `phase-regex-literal` / `phase-like-escape` / `phase-array-repeat` were
  inline tables mixing a string literal with another type (Spark: `INCOMPATIBLE_TYPES_IN_INLINE_TABLE` at analysis;
  DuckDB casts the literal and fails when the query runs); `xfail_from_failures.py` now files them as
  `strict-inline-table-string` (common types: DuckDB's VALUES binder adapts the literal), map function analysis/runtime
  mismatches as `phase-map-key-type`, and `'abc' LIKE 'abc\'` as `lexer-backslash-quote` (Spark's lexer: an
  unterminated string; the dialect's leaves it to DuckDB's tokenizer)
- [x] The two remaining `phase-map-key-type` reproductions (C6 11508 and 11511) were `map_contains_key`.
  `spark_strict` now checks its arguments at bind time without string promotion. Neither lookup path changed:
  Spark accepts a numeric string subscript on an integer-keyed map but rejects it in `element_at`, ANSI on or off.
  This is a validation-only change. In legacy mode a decimal cast that could turn a source map key into NULL is
  rejected at analysis; the reverse conversion of the lookup is nullable. Under ANSI Spark can instead raise
  `NUMERIC_VALUE_OUT_OF_RANGE` converting the source before evaluating the lookup.
  The legacy check uses the source type's integral-digit requirement (3, 5, 10 or 20 for the four integer
  widths), even when the key is zero. Legacy struct fields cannot widen, but their names are compared with the
  session's Spark resolver, including within nested arrays and structs. After successful binding, native
  membership can still return false for equal keys whose field names differ in non-ASCII case (`ä`/`Ä`).

  Runtime limits reproduced on `8f6b1229` remain in `types/map_key_args.sql`: native membership can collide on
  widened FLOAT keys and does not implement Spark's bounded decimal conversion. The original NULL-key guard can
  evaluate a volatile lookup twice or evaluate a failing lookup on a NULL map. A correlated cast inside a scalar
  subquery belongs to the subquery plan: wrapping the outer call in `CASE` does not guard that cast. This change
  neither moves subquery projections nor changes scalar cardinality; the multi-row scalar control still errors.
- [x] Result of branch `work/ansi-phase` against its base (42b1080, groups base / types-casts / types-operators /
  types-common / types-rest): no case that passed fails; default `spark` PASS 30,647 -> 30,661 (30,728 with the 67
  new cases), `spark_strict` 34,356 -> 34,374 (34,451); ANSI `spark` 27,913 -> 28,328, `spark_strict` 31,180 ->
  31,562, plus C6 under ANSI (21,995 statements: 16,692 / 17,861 pass, the rest expected failures with the classifier's
  ids); time zone and `allowPrecisionLoss=false` unchanged. All eight configurations FAIL=0 XPASS=0 stale=0.

**Workstream E: Spark corpus and fuzzers**
- [x] 54 Spark inputs promoted to `test/cases/spark_corpus/` (`scripts/promote_spark_corpus.py`, NOTICE), goldens from live Spark
- [x] `gen.py` new column types and mixed kinds, `differential.py --conf-fuzz` / `--conf`, `compare.py` compares types and phase
  (report only: `REPORT_ONLY` kinds `type_mismatch`, `phase_mismatch`; promote them to failing once the xfail ids are burned down)
- [ ] `REPORT_ONLY` not promoted (checked on branch `work/ansi-phase`): the case files still have thousands of expected
  type differences (`types-open-c*`, `types-ntz`, `types-interval`, `interval-typing`, `ntz-typing`) and about 5,000
  `PHASE` outcomes in `spark` under the default configuration, so a fuzzer that fails on `type_mismatch` /
  `phase_mismatch` would fail on every seed that meets one of these known gaps. It needs the type ids burned down first, or per-signature known
  differences for these two kinds in `test/fuzz/known_differences.toml`
- [x] `corpus-open` burn-down (branch `work/names-corpus-fuzz-ci`): 352 cases in 21 files before, 283 in 17 files after.
  Fixed (34 cases, pinned also in `test/cases/corpus_fixes.sql`): a `VALUES` list as a query (`VALUES (1, 2) AS t(a, b)`,
  `CREATE VIEW v AS VALUES ...`: alias and `col1, col2` names; it broke all of `ansi/higher-order-functions.sql`),
  `transform`'s INT index and non-lambda argument, lambda parameters named `all` / `any` / `some` / ..., `right(NULL, n)`,
  `split_part` with an empty delimiter, `lpad` / `rpad` of a string with a binary, `to_binary(s, 'base64')` with spaces
  and malformed input, `timestamp_seconds` truncating microseconds, `date_format` `GGGG`, and `date_format(.., 'F')` (its golden had been recorded on Java 21, where the JDK maps `F` to the aligned week of the month; CI records on Java 17: re-recorded with Java 17). Re-classified with an honest
  id: 33 cases `corpus-describe` (DESCRIBE FORMATTED / DESC FUNCTION / SHOW CREATE TABLE / ALTER TABLE CHANGE COLUMN
  print Spark catalog metadata: class names, locations, creation times; not emulated). Left, by
  owner: decimal precision and `pmod` / `*` result types (`decimalPrecision.sql`, `decimalArithmeticOperations.sql`:
  arithmetic / decimals), strict-mode type rejections of operators, `IF` / `CASE` / `IN`, set operations and map
  functions (`division.sql`, `widenSetOperationTypes.sql`, `promoteStrings.sql`, `mapZipWith.sql`, ...: common types /
  function types), `'...' - DATE` / `TIMESTAMP` giving an interval (`ansi/date.sql`, `ansi/timestamp.sql`: interval),
  literal range errors in `spark_strict` (`literals.sql`: literals), CHAR(n) padding in comparisons and `CREATE TABLE
  ... LIKE` (`charvarchar.sql`, 12), and `(0 AS sum, 0 AS n)` struct literals in `aggregate` (`ansi/higher-order-functions.sql`, 2)
- [ ] `insert-nested-by-name` (3 cases) stays: Spark matches struct fields inside arrays / maps by name only when the INSERT
  has a column list, and DuckDB v2.0.1's `LogicalInsert` no longer records the column list (`column_index_map` is
  deprecated; the binder maps columns in a projection). It needs a parse-time marker the store-assignment hook can see
  (e.g. the tokenizer wrapping the query of `INSERT INTO t (cols)` in a projection that calls a marker function) and the
  tokenizer keeping `named_struct` names inside `array(...)` / `map(...)` there; a first version of the by-name
  reordering (CANNOT_FIND_DATA / EXTRA_STRUCT_FIELDS, case-insensitive, structs reached through structs positional)
  worked but had no reliable signal and was removed
- [x] `session-window-using-join`: `session_window` over `JOIN ... USING` keeps the joined tables when the query
  qualifies a column with them (`b.s`); otherwise the source stays one derived table, so an unqualified `USING` column
  (`k`) is not ambiguous (a query that does both still fails)
- [x] `spark_corpus.py run` has no skip list: every one of the 242 non-ANSI inputs runs (10,556 statements, Spark accepts
  8,002). Its findings (2,434 in 325 signatures) are a finding source, not a gate; the largest groups are DESCRIBE /
  SHOW output (704 `mismatch||row_count`, mostly `describe*.sql`, `show-*.sql`, `charvarchar.sql`), syntax the dialect
  does not parse (318: `DESC FUNCTION`, `IDENTIFIER(...)`, Hive DDL, `TRANSFORM`), run-time errors raised at bind
  (193 `phase_mismatch`, e.g. `element_at(array, 0)`), and the PostgreSQL-ported files (`postgreSQL/numeric.sql` 499
  findings: decimals beyond Spark's precision and the file's own tables)
- [x] `differential.py --conf-fuzz --budget 20000` ran to completion, `spark.sql.ansi.enabled` included (seed 7: 20,000
  queries, Spark accepted 85%; 221 failing findings in 127 signatures, 61 under ANSI; 1,166 report-only, 249 known).
  Fixed: the harness itself (timestamps under a non-UTC session zone were compared without converting to instants, and
  the fuzz views kept the zone of their creation in Spark: both fixed in `differential.py`), `map_contains_key` with a
  NULL key (19 findings, replayed; `test/cases/conf_fuzz_findings.sql`). The rest is filed by area with reduced queries
  and settings in [spark-parity/conf_fuzz_findings.md](spark-parity/conf_fuzz_findings.md): datetime / interval values
  under a session zone (82, not triaged one by one: some may still be view-captures-settings effects), strict-mode type
  rejections (33), ANSI errors Spark does not raise in pruned or folded branches (29), `to_char` / `format_number` of
  fractions (22), grouping / HAVING binding (20), other (16). Not "every finding fixed or known" yet (definition of
  done 6): they belong to the type, ANSI and interval work

**CI and documentation**
- [x] CI sharded by case group (`scripts/case_group.py`), ANSI configuration on push, unit job (tests, inventory, generated files up to date),
  nightly workflow with the other configurations, `--conf-fuzz`, signatures re-recording
- [x] `scripts/coverage_report.py` settings table and per-matrix tables, `COVERAGE.md`, README testing section and limitations
- [x] COVERAGE.md in CI: the test jobs write the ANSI reruns to `test/results/ansi` (they overwrote the default
  configuration's results before), and a `coverage` job merges every group's and dialect's results
  (`scripts/merge_results.py`: summary lines rebuilt from `cases*.json`, `functions.json` from the `spark` runs) and runs
  `scripts/coverage_report.py` (step summary and a `coverage-report` artifact; verified on the branch's Actions run:
  75,443 + 78,392 cases merged from 18 directories). The report also prints the share of statements whose generated
  column names match Spark's (plan 9.5).
- [x] TPC-H: the `bench-smoke` job runs `bench/tpch_bench.py --sf 0.1` on every push (the runner downloads the `tpch`
  extension) and the nightly job SF 1; on this branch's Actions run TPC-H SF 0.1 geomean spark 1.149x, spark_strict
  1.135x (TPC-DS subset 1.07x / 1.11x, workloads 1.16x), no TPC-H / TPC-DS threshold exceeded. The job prints the
  report also when a threshold fails (it had failed silently on `round`, which the merged work/round-perf fixed).

**Definition of done (section 10)**
1. [x] `check_inventory.py` passes
2. [x] every matrix generated, recorded and run in both dialects under the default configuration and each configuration that runs
3. [x] rows, column types and error phase compared in every case file
4. [ ] zero FAIL / XPASS holds, but the remaining XFAIL ids are not only `conf-rejected`, `types-ntz`, `types-interval`: open ids remain (`types-open-c*`, `corpus-open`, `ansi-implicit-cast`, `names-generated`, `phase-*`, ...)
5. [x] `SET` of a semantic setting is emulated or rejected, never silently ignored
6. [ ] `args_sweep.py --types` is recorded; `differential.py --conf-fuzz --budget 20000` ran to completion with `ansi.enabled`
   (seed 7), its findings are fixed or filed in `spark-parity/conf_fuzz_findings.md`, but not all are fixed or known
7. [x] README and COVERAGE.md describe the state
8. [x] benchmarks within `bench/baseline.json` (TPC-H runs in CI's bench-smoke job, SF 0.1 on every push)

## 1. Goal

Every observable behaviour of Spark SQL 3.5 that this extension claims to reproduce is checked against a
live Spark 3.5, for **every Spark SQL setting that can change a result** and for **every implicit and
explicit type conversion**. "Observable" means, for a statement: whether it is accepted, the rows, the
**column types**, and whether an error is raised at analysis time or at run time.

The work is test-first. Each workstream adds tests that are compared with Spark, records what fails
today, and then the failures are fixed or explicitly listed. Nothing is hidden: a difference is either
fixed, or tracked as an expected failure with an identifier, or listed in
`test/fuzz/known_differences.toml` with a reason.

### What exists today (measured in the repository)

- 1,721 differential cases in `test/cases/`, all passing in both dialects. Fuzzers in `test/fuzz/`.
- One setting is tested: `spark.sql.ansi.enabled` (one file, 112 cases, runtime errors only).
- The harness compares **rows only**. `make_golden.py` stores Spark's schema and `engines.py` returns
  DuckDB's column types, but `run_duckdb.py` never compares them. Integers, decimals and floats are all
  normalized to "number" and compared with 1e-9 tolerance, so `INT` vs `BIGINT` vs `DOUBLE` results are
  indistinguishable unless a case calls `typeof()` (58 lines in the case files do).
- When Spark raises an error, any DuckDB error is a PASS ("both error"), whatever its cause.
- `test/fuzz/spark_corpus.py` skips Spark's own `typeCoercion/`, `ansi/`, `nonansi/` and `timestampNTZ/`
  test inputs (the `SKIP` tuple).

### Gaps that reading the code predicts (not yet run: confirm them in phase 0)

The extension could not be built in the planning session, so these come from the source, not from a run.

1. `SET <spark key> = <value>` is accepted for every key and ignored for all but
   `spark.sql.ansi.enabled` and `spark.sql.session.timeZone` (`src/spark_tokenizer.cpp`, "SET / RESET").
   A user who sets `spark.sql.mapKeyDedupPolicy=LAST_WIN` silently gets default behaviour.
2. The value is not stored: `SET k=v` then `SET k` returns `<undefined>` where Spark returns `v`.
   `RESET <other key>` does nothing.
3. Keys are matched case-insensitively (`CIEquals`); Spark's keys are case-sensitive.
4. `TIMESTAMP_NTZ` and `TIMESTAMP_LTZ` both map to DuckDB `TIMESTAMP`, and `typeof` returns `timestamp`
   for both and `interval` for every interval type (`SparkTypeName` in `src/spark_functions.cpp`).
5. ANSI mode changes implicit typing in Spark (`'1' + 1` is `bigint`, not `double`; `coalesce('1', 2)` is
   `bigint`, not `string`). The README says this is not emulated.

## 2. Inputs prepared for this plan

These files were produced with Spark 3.5.9 and are committed with the plan.

| file | content |
|---|---|
| `test/spark35_sqlconf.json` | all 478 SQL configuration entries of Spark 3.5.9 (209 public, 269 internal): key, default, doc, version. Written by `scripts/gen_spark_confs.py` |
| `docs/plans/spark-parity/conf_witnesses.json` | 92 witnesses for 87 settings. A witness is a setting, a value and statements whose Spark result was recorded with the default and with the changed value. 68 settings have a witness whose result differs (`differs: true`) |
| `scripts/probe_conf_witnesses.py` | re-runs the witnesses in Spark and refreshes the recorded results; use it when adding witnesses |

Appendix A lists the witnesses. Appendix B explains how the 478 settings fall into classes.

## 3. Rules for the implementing session

1. Spark 3.5 is the only reference. Never write an expected value by hand and never edit a golden file.
   Expected results come from `test/make_golden.py` or from the fuzzers' live Spark session.
2. Never make a test pass by weakening it: no `@skip`, no removed case, no looser comparison, no
   generator change that avoids a failing input. A failure you cannot fix now gets `-- @xfail <id>`
   (section 5.5).
3. Run both dialects after every change: `python test/run_duckdb.py` and
   `python test/run_duckdb.py --dialect spark_strict`. The existing 1,721 cases must stay green.
4. The default dialect must not change: `python test/fuzz/isolation.py` stays green.
5. Performance must not regress: after any change to a bind function in `src/spark_functions.cpp` run
   the smoke benchmarks that CI runs (see `.github/workflows/ci.yml`) and compare with
   `bench/baseline.json`. A setting must be read at bind time, not per row.
6. Commit per step (one generator plus its cases, or one fix plus its regression case), in the style of
   the existing history (`fix: ...; golden cases from Spark`). Push to the working branch.
7. Section 9 holds the decisions that were open. They have defaults: follow them without asking. Stop and
   ask the user only when something not covered there would change user-visible behaviour of the
   default DuckDB dialect or remove an existing feature.

### Environment

- Python: the system `pip` cannot build the `pyspark` wheel on this image. Use a virtual environment:
  `python3 -m venv .venv && .venv/bin/pip install "pyspark==3.5.*" duckdb==2.0.0 pandas pytz`. Java 17+
  is needed.
- Build: see "Build" in `README.md` and the `build` job in `.github/workflows/ci.yml` (DuckDB v2.0.0,
  `-DOVERRIDE_GIT_DESCRIBE=v2.0.0`, target `spark_dialect_loadable_extension`). A first build takes
  about an hour on 4 cores; use `ccache`. Point the tests at the result with `SPARK_EXTENSION=<path>`
  or copy it to `build/spark_dialect.duckdb_extension`.
- Throughput: Spark answers about 10 to 25 small queries per second. Size every generator with that in
  mind (section 8 has the budgets).

## 4. Order of work

| phase | content | exit check |
|---|---|---|
| 0 | Build, run the existing suite, measure the baseline (5.1 to 5.3 switched on in report-only mode; the witnesses of Appendix A run in DuckDB) | `docs/plans/spark-parity/baseline.md` with the counts |
| 1 | Workstream A: harness (types, error phase, exact numbers, per-case settings, xfail) | existing cases pass or carry `@xfail`; unit tests of the harness pass |
| 2 | Workstream B, steps B1 to B3: settings inventory, `SET` / `RESET` command, one file per setting | every key classified; every semantic key has cases |
| 3 | Workstream C: type conversion matrices, non-ANSI | all matrices generated, golden recorded, failures triaged |
| 4 | Workstream D: the same matrices and the existing corpus under ANSI and under the other high-impact settings | as phase 3 for each configuration |
| 5 | Workstream E: Spark's own test inputs, fuzzers with random settings and random types | corpus files promoted; fuzz runs clean or known |
| 6 | Burn down the `@xfail` list; update `README.md`, `COVERAGE.md`, CI | section 10 |

Phases 2 and 3 are independent after phase 1. Fix bugs as they are found when the fix is local
(a kernel, a bind function, a cast). Leave larger features (a new emulated setting, ANSI implicit casts,
a distinct `TIMESTAMP_NTZ`) as `@xfail` until phase 6, then do them in the order of section 9.2.

## 5. Workstream A: harness

All changes are in `test/harness.py`, `test/engines.py`, `test/make_golden.py`, `test/run_duckdb.py`.
Add `test/test_harness.py` (plain `pytest`, no engines) for the new pure functions.

### 5.1 Compare column types

- Spark side: `df.schema.simpleString()` is already stored as `schema`. Store the list of column types
  as well (`[f.dataType.simpleString() for f in df.schema.fields]`), which avoids parsing names that
  contain `:` or `,`.
- DuckDB side: `rel.types` is already returned in `Result.extra["types"]`. Add
  `harness.duck_type_to_spark(type)` that maps a DuckDB type to Spark's `simpleString` form: `INTEGER` to
  `int`, `VARCHAR` to `string`, `BLOB` to `binary`, `DECIMAL(p,s)` to `decimal(p,s)`, `T[]` to
  `array<t>`, `MAP(K, V)` to `map<k,v>`, `STRUCT(a T, ...)` to `struct<a:t,...>`, `HUGEINT` to `bigint`
  only where the extension documents that (sums), and so on. Mirror `SparkTypeName` in
  `src/spark_functions.cpp`, but map from the Python type object (`dtype.id`, `dtype.children`), not from
  strings.
- A case fails when the types differ. The comparison is on by default for every file.
- Representation limits must be visible, not silently equal. Do not map DuckDB `TIMESTAMP` to "either
  timestamp or timestamp_ntz" and do not map `INTERVAL` to "any interval type". Let those cases fail and
  mark them `@xfail types-ntz` / `@xfail types-interval` until sections 9.3 and 9.4 are carried out.
- Spark `void` (untyped NULL), `char(n)` and `varchar(n)` (Spark reports `string` in query results) need
  explicit rules; write them down in the function's docstring.

### 5.2 Compare the error phase, not only "both error"

Today a parser error in DuckDB passes any case where Spark raises any error. In the type matrices many
cells are Spark errors, so this would hide missing features.

- Record on the Spark side: `phase` (already there) and the error class, the text in the leading
  `[...]` of the message (`[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES]`), when there is one.
- Record on the DuckDB side the exception type (`ParserException`, `BinderException`,
  `CatalogException`, `ConversionException`, `OutOfRangeException`, `InvalidInputException`, ...) and
  whether the error came from `con.sql()` (bind) or from `fetchall()` (execution).
- New rule: Spark analysis error must meet a DuckDB parse / bind / catalog error; Spark runtime error must
  meet a DuckDB execution error. A mismatch is a FAIL in `spark_strict` and is reported as `PHASE` in
  `spark` (counted, not failing, like `LENIENT`).
- Error class: the share of cases where the extension's message starts with the same error class as
  Spark's is printed in `COVERAGE.md`. It is gating only where section 9.6 says so.
- Spark folds constants, so an error can move from run time to analysis time between a literal and a
  column argument. That is why matrices use both forms (section 7.1); do not special-case it in the
  harness.

### 5.3 Exact numbers where exactness is the point

- Add a file-level directive `-- @exact`: floats compare bit for bit (`-0.0` differs from `0.0`, `NaN`
  equals `NaN`), and a `float` column is not equal to a `double` column (already covered by 5.1).
- Generated type-matrix files use `@exact`. Existing files keep the tolerance.
- In `@exact` files compare `DECIMAL` values including scale (`1.50` vs `1.5` differ in Spark's type, and
  5.1 already checks the type; keep value comparison numeric).

### 5.4 Settings per file, per case, and as a matrix

- Keep `-- @config key=value` (file level).
- Add a block directive `-- @set key=value` (repeatable): set before the case in both engines, restored
  after it. In Spark use `spark.conf.set` / `unset`; in DuckDB run `SET key = value` and afterwards
  `RESET key`. A case with `@set` also tests that the dialect's `RESET` works.
- Add a file directive `-- @matrix key=v1,v2[,v3]` (repeatable; the product of all `@matrix` lines). The
  file is recorded and compared once per combination. Golden files are keyed by the combination:
  `golden[config_tuple][index]`. `run_duckdb.py` reports each combination as its own line
  (`operators.sql[ansi=true]`).
- Add `--config key=value` to `make_golden.py` and `run_duckdb.py` to run any existing file under an extra
  setting without editing it (used by workstream D). Golden output goes to
  `test/golden/<config-slug>/<file>.pkl`.
- Static Spark settings cannot be changed in a session. `make_golden.py` must fail loudly if
  `spark.conf.set` raises, not skip.
- The golden staleness check (`expected["sql"] != case.sql`) must also cover the directives.

### 5.5 Expected failures

- Add `-- @xfail <id> <reason>`: the case runs; FAIL is reported as `XFAIL` and does not fail the run;
  PASS is reported as `XPASS` and **does** fail the run, so the marker is removed when the bug is fixed.
- `<id>` groups cases with one cause (`conf-mapKeyDedupPolicy`, `ansi-implicit-cast`, `types-ntz`).
  `scripts/coverage_report.py` prints a table of ids with counts into `COVERAGE.md`.
- For generated files the marker cannot live in the file. Add `test/xfail.toml`: entries of
  `file` glob, optional `config`, `sql` regular expression or case id list, `id`, `reason`. The runner
  applies it the same way. An entry that matches no failing case fails the run.
- `@skip` stays only for cases that cannot run at all; do not add new ones.

### 5.6 Other harness items

- Column names: add a comparison of Spark's output column names with DuckDB's, gating for aliases and
  plain column references and report-only for generated names (a share in `COVERAGE.md`). Section 9.5 says which names are gating.
- Time zones: `engines.py` forces `TZ=UTC` in both processes and `SET TimeZone = 'UTC'`. Keep that as the
  process default; a time-zone test changes only the session setting. PySpark returns timestamps as naive
  local datetimes; with the process in UTC the existing normalization holds. In time-zone files also
  select `CAST(ts AS STRING)` next to each timestamp so the rendering is compared.
- Golden size: goldens are pickles committed to the repository and re-recorded in CI. For generated
  matrices commit the goldens compressed (`.pkl.gz`), and shard the CI `golden` job (section 8).

## 6. Workstream B: settings

### B1. Inventory: classify all 478 keys

Create `test/settings/inventory.toml` with one entry per key of `test/spark35_sqlconf.json`:

```toml
[["spark.sql.mapKeyDedupPolicy"]]
class = "semantic"            # see the classes below
values = ["EXCEPTION", "LAST_WIN"]
status = "ignored"            # emulated | partial | ignored | rejected
cases = "test/cases/settings/mapKeyDedupPolicy.sql"
note = ""
```

Classes:

| class | meaning | test obligation |
|---|---|---|
| `semantic` | changes the rows, types, acceptance or errors of some SQL statement | a witness with `differs: true`, and a case file (B3) |
| `command` | changes only the output of a command (`SHOW`, `DESCRIBE`, `EXPLAIN`, error text) | a witness; cases only if the command is supported by the dialect |
| `storage` | only matters when reading or writing files or Hive tables | none, unless the dialect supports that source; note which |
| `execution` | planning, codegen, memory, shuffle, AQE, statistics, streaming, UI: no result change | none; the key must still be accepted by `SET` |
| `client` | affects only the Scala / Python API (`datetime.java8API`, `repl.*`, `pyspark.*`) | none |
| `static` | cannot be set in a session; `SET` raises in Spark | one case in B2 |
| `unobservable` | documented as semantic but no SQL witness could be built | the note says what was tried |

Method:

1. Start from Appendix B, which assigns whole prefixes to `execution`, `storage` and `client`, and from
   Appendix A for the `semantic` keys.
2. For every remaining key read its `doc` in the JSON. If the doc says results, parsing, analysis, types
   or errors change, write a witness in `conf_witnesses.json`, run `scripts/probe_conf_witnesses.py`, and
   classify by the outcome. The 19 witnesses with `differs: false` are a to-do list: improve the
   statements or classify the key as `unobservable` / `command` / `client`.
3. Do not trust the prefix alone for `spark.sql.optimizer.*`, `spark.sql.codegen.*`,
   `spark.sql.execution.*`: Spark's optimizer can remove an expression that would fail (the witness for
   `spark.sql.optimizer.excludedRules` shows `size(map(NULL, 1))` succeeding only with constant folding).
   Those stay `execution`, but record such cases in `known_differences.toml` if the dialect differs.
4. Add `test/settings/check_inventory.py` (run in CI): fails if a key of the JSON is missing from the
   inventory, if a `semantic` key has no differing witness, or if `cases` names a missing file.

### B2. The `SET` / `RESET` command itself

New file `test/cases/settings/set_command.sql`. Each line is a behaviour to cover; record Spark's result.

- `SET` with no arguments (compare only that it succeeds: `@nondeterministic`), `SET -v`.
- `SET key` for: a key set earlier in the session, a known key never set (Spark shows the default), an
  unknown key (`<undefined>`).
- `SET key=value`: output columns `key`, `value`; the value is stored and visible to a later `SET key`.
- Value forms: with and without spaces around `=`, quoted with backticks, a value with spaces, an empty
  value, a value containing `=` or `;`, trailing whitespace.
- Validation: a boolean key with `maybe`, an enum key with an unknown name (and enum names in lower
  case), an integer key with text. Spark raises `INVALID_CONF_VALUE` or an `IllegalArgumentException`.
- Key case: `SET SPARK.SQL.ANSI.ENABLED=true` must not switch ANSI on (Spark keys are case-sensitive).
- A static key (`spark.sql.warehouse.dir`) and a Spark core key (`spark.task.cpus`) raise
  `CANNOT_MODIFY_CONFIG`; the latter depends on `spark.sql.legacy.setCommandRejectsSparkCoreConfs`.
- `RESET key` for a set key, an unset key, an unknown key; `RESET` alone restores every key. After each,
  a witness query shows the default behaviour again.
- `SET TIME ZONE 'America/Los_Angeles'`, `SET TIME ZONE LOCAL`, `SET TIME ZONE INTERVAL 8 HOUR`,
  `SET TIME ZONE INTERVAL '15:40:32' HOUR TO SECOND`, an invalid zone, and their effect on
  `SET spark.sql.session.timeZone`.
- `spark.sql.variable.substitute`: `${key}` in a later statement, `${hivevar:x}`, `${system:...}`,
  nested and unknown references, and the same with the setting off.
- Session behaviour, as cases in one file run in order: a setting changed between two executions of the
  same statement; a temporary view created under one value and queried under another (Spark captures the
  settings of a view at creation, see `spark.sql.legacy.useCurrentConfigsForView`); a `CACHE TABLE`
  created before a change; the setting surviving `SET current_dialect = 'spark_strict'` and back.
- In `spark` (lenient) a key without a dot goes to DuckDB. Add cases that pin down which keys go where.

### B3. One case file per semantic setting

For every `semantic` key create `test/cases/settings/<short key>.sql` with
`-- @matrix <key>=<every legal value>` (add `-- @config` lines for settings it requires, such as
`spark.sql.ansi.enabled=true` for the three `spark.sql.ansi.*` sub-settings).

Content of each file, in this order:

1. The witness from `conf_witnesses.json`.
2. Every expression or statement the setting touches. Find them in Spark's source for branch-3.5: search
   for the accessor of the key in `SQLConf.scala` (for example `mapKeyDedupPolicy`), then for uses of
   that accessor. Each use is a function or rule to cover. For `mapKeyDedupPolicy` that is `map`,
   `map_from_arrays`, `map_from_entries`, `str_to_map`, `map_concat`, `transform_keys`, and maps built
   by `from_json`, `CAST`, and `map_zip_with`.
3. Each of those with literals and with columns (`FROM VALUES ... AS t(x)`), with NULLs, and nested
   inside another expression.
4. A negative control: a statement the setting must not change.

Sizes: expect 10 to 60 cases per setting, about 2,500 cases in total.

For a setting that section 9.2 puts in tier 3 (rejected), the file holds only the witness under the
non-default value, matched by the `conf-rejected` entry of `test/xfail.toml`, plus the same statements
under the default value. Write items 2 to 4 only for tiers 1 and 2.

Settings that need more than a short file:

| setting | extra coverage |
|---|---|
| `spark.sql.ansi.enabled` | workstream D |
| `spark.sql.session.timeZone` | values `UTC`, `America/Los_Angeles`, `Asia/Kolkata`, `Australia/Lord_Howe` (30-minute DST), `+05:30`, `-08:00`; every datetime function of `test/spark35_functions.txt`; DST gap and overlap instants; `CAST` between `STRING`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`; `date_trunc`, `from_utc_timestamp`, `to_utc_timestamp`, `unix_timestamp`, `date_format` with zone letters, `current_timezone()`, `window()` grouping |
| `spark.sql.timestampType` | `TIMESTAMP` literals, `CAST(... AS TIMESTAMP)`, DDL column types, `to_timestamp`, combined with two time zones |
| `spark.sql.storeAssignmentPolicy` | matrix C7 |
| `spark.sql.legacy.timeParserPolicy` | `EXCEPTION`, `CORRECTED`, `LEGACY` over every pattern letter, for `to_date`, `to_timestamp`, `unix_timestamp`, `to_unix_timestamp`, `date_format`, `from_unixtime`, `from_json` / `from_csv` with `dateFormat` / `timestampFormat` options |
| `spark.sql.decimalOperations.allowPrecisionLoss`, `spark.sql.legacy.literal.pickMinimumPrecision`, `spark.sql.legacy.allowNegativeScaleOfDecimal` | matrix C8 |
| `spark.sql.caseSensitive` | column, alias, struct field, map key, CTE, table and function names; `GROUP BY` / `ORDER BY` references; `USING` joins; duplicate columns that differ in case; struct `CAST` by name |
| `spark.sql.charAsVarchar`, `spark.sql.readSideCharPadding`, `spark.sql.legacy.charVarcharAsString`, `spark.sql.legacy.noCharPaddingInPredicate` | the product of the four, over `CREATE TABLE`, `INSERT`, comparison, `length`, `concat`, joins on `CHAR` columns, over-length values |
| `spark.sql.parser.escapedStringLiterals` | every escape of `literals_types.sql`, `LIKE`, `RLIKE`, `regexp_*`, `split`, raw strings |
| `spark.sql.legacy.interval.enabled`, `spark.sql.legacy.fromDayTimeString.enabled` | matrix C10 |

### B4. Interactions

One file `test/cases/settings/interactions.sql` with `@matrix` products for settings whose docs refer to
each other: ANSI with `legacy.sizeOfNull`, `storeAssignmentPolicy`, `legacy.timeParserPolicy`,
`legacy.typeCoercion.datetimeToString.enabled`, `mapKeyDedupPolicy`; `session.timeZone` with
`timestampType`; `groupByOrdinal` with `groupByAliases` and `orderByOrdinal`.

### B5. DuckDB settings must not leak into the Spark dialects

The lenient dialect passes `SET <key without dot>` to DuckDB. Some DuckDB settings change semantics:
`default_null_order`, `default_order`, `integer_division`, `ieee_floating_point_ops`,
`old_implicit_casting`, `default_collation`, `order_by_non_integer_literal`,
`scalar_subquery_error_on_multiple_rows`, `lambda_syntax`, `preserve_insertion_order`, `Calendar`,
`threads`.

- List DuckDB's settings from `duckdb_settings()` and classify them the same way in
  `test/settings/duckdb_inventory.toml`.
- For each semantic one, run `operators.sql`, `queries.sql` and `literals_types.sql` with the setting at a
  non-default value (`--duck-set key=value`, a new option of `run_duckdb.py` that touches DuckDB only).
  The Spark golden is unchanged, so every case must still pass. A failure means the dialect depends on a
  DuckDB default; fix it in the extension or pin the setting when a Spark dialect is selected.

## 7. Workstream C: type conversion matrices

### 7.1 Common design

Write one generator module, `scripts/gen_type_cases.py`, with one function per matrix. It writes
`test/cases/types/<matrix>.sql` (committed, like `functions_examples.sql`) and is deterministic. Every
generated file starts with `-- @exact`.

**Type universe.** One table `TYPES` in the generator. Each type has a Spark type string, a set of
literal values, and a column form.

| group | types |
|---|---|
| null | untyped `NULL` (`void`) |
| boolean | `BOOLEAN` |
| integral | `TINYINT`, `SMALLINT`, `INT`, `BIGINT` |
| fractional | `FLOAT`, `DOUBLE` |
| decimal | `DECIMAL(5,2)`, `DECIMAL(10,0)`, `DECIMAL(20,5)`, `DECIMAL(38,18)`, `DECIMAL(38,0)` |
| text | `STRING`, `CHAR(5)`, `VARCHAR(5)`, `BINARY` |
| datetime | `DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ` |
| interval | `INTERVAL YEAR TO MONTH`, `INTERVAL DAY TO SECOND`, and one single-field type of each (`INTERVAL MONTH`, `INTERVAL HOUR`) |
| nested | `ARRAY<INT>`, `ARRAY<STRING>`, `ARRAY<ARRAY<INT>>`, `MAP<STRING,INT>`, `MAP<INT,STRING>`, `STRUCT<a:INT,b:STRING>`, `STRUCT<a:BIGINT,b:STRING>`, `STRUCT<x:INT,y:STRING>` |

**Values per type.** Typical, zero / empty, minimum, maximum, NULL, and the special values of the type
(`NaN`, `Infinity`, `-0.0`; `0001-01-01`, `9999-12-31`, `1582-10-04`; a DST instant; multi-byte text).
`STRING` additionally carries the strings that parse as each other type and the near misses: `'12'`,
`' 12 '`, `'+12'`, `'1.5'`, `'1.'`, `'.5'`, `'1e3'`, `'0x1A'`, `'12abc'`, `''`, `'NaN'`, `'Infinity'`,
`'-inf'`, `'true'`, `'T'`, `'yes'`, `'1'`, `'2147483648'`, `'9223372036854775808'`,
`'2024-02-29'`, `'2024-2-9'`, `'2024'`, `'2024-02-30'`, `'2024-01-01 10:00:00'`,
`'2024-01-01T10:00:00Z'`, `'2024-01-01 10:00:00+05:30'`, `'10:00:00'`, `'1 day'`, `'INTERVAL 1 DAY'`.
Reuse `EDGES` in `test/fuzz/args_sweep.py` and `VALUES` in `test/fuzz/gen.py` where they fit.

**Two forms per cell.** Spark folds constants and has rules that apply only to literals (integer literals
take the decimal precision of their digits; a foldable string compared with a date). DuckDB folds too.
Every cell is generated as

- a literal form: `SELECT typeof(<expr over literals>), <expr over literals>`, and
- a column form: `SELECT typeof(<expr>), <expr> FROM VALUES (<v1>), (<v2>), ... AS t(a, b) ORDER BY ...`
  or over the typed tables below.

Create the shared tables once per file in `@setup` blocks: `tv_<type>` with one column `v` of that type
and the value set as rows, plus an `id` column for a total order.

**One cell per statement** when the cell can raise an error (one failing expression must not hide the
others). Cells that cannot fail (pure `typeof` of decimal arithmetic) are packed, about 40 per statement.

**Result type.** Covered twice: the harness compares the column type (5.1), and `typeof()` is selected,
which tests the dialect's own `typeof`.

### 7.2 The matrices

Sizes are estimates of generated statements, before the configurations of workstream D.

| id | matrix | what varies | Spark rule covered | size |
|---|---|---|---|---|
| C1 | explicit casts | `CAST(v AS T)`, `TRY_CAST(v AS T)`, and the function forms `int(v)`, `string(v)`, ... for every source type, target type and value | `Cast.canCast`, cast semantics | 6,000 |
| C2 | rendering as string | `CAST(v AS STRING)` for every type and value including nested and nested NULLs; the same through `concat`, `\|\|`, `concat_ws`, `format_string('%s')`, `to_json`, `array_join` | `Cast` to string, `castComplexTypesToString` | 600 |
| C3 | arithmetic | `+ - * / % div`, `pmod`, unary `-`, `+`, `& \| ^ ~`, `shiftleft`, for every left type and right type | `ImplicitTypeCasts`, `PromoteStrings`, `DecimalPrecision`, `Division`, `IntegralDivision`, `DateTimeOperations` | 7,000 |
| C4 | comparison | `= <=> != < <= > >=`, `BETWEEN`, `IN (list)`, `IN (subquery)`, for every pair of types, with values chosen so that the direction of the cast changes the answer | `findCommonTypeForBinaryComparison`, `BooleanEquality`, `InConversion` | 5,000 |
| C5 | common type | every pair of types in each context of 7.3 | `findWiderTypeForTwo`, `WidenSetOperationTypes`, `CaseWhenCoercion`, `IfCoercion`, `FunctionArgumentConversion` | 8,000 |
| C6 | function arguments | every documented function, each argument position, a value of every type | `ImplicitTypeCasts` over `ExpectsInputTypes` | 45,000 (see 7.4) |
| C7 | store assignment | `INSERT INTO t VALUES`, `INSERT ... SELECT`, `INSERT OVERWRITE`, by name (`INSERT INTO t (cols)`), CTAS, for every value type into every column type, under `storeAssignmentPolicy` ANSI, LEGACY, STRICT | `TableOutputResolver`, `canANSIStoreAssign`, char / varchar length checks | 4,500 |
| C8 | decimal precision | result type of `+ - * / % div`, `sum`, `avg`, `round`, `bround`, `floor`, `ceil` (one and two arguments), `abs`, `-`, comparison and `UNION`, over a grid of (p, s); values at the overflow boundary; operands mixed with each integral type, with integer literals of 1 to 19 digits, with `FLOAT` / `DOUBLE` | `DecimalPrecision`, `adjustPrecisionScale`, `DecimalType.forType` | 2,500 (packed) |
| C9 | literal typing | integer literals around every width boundary, decimal literals of 1 to 39 digits, exponents, suffixes `Y S L BD D F`, signs, `.5`, `5.`, hex, typed literals (`DATE`, `TIMESTAMP`, `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, `INTERVAL` in both syntaxes, `X''`), and invalid forms | `AstBuilder` literal rules | 500 |
| C10 | datetime and interval arithmetic | `date ± int`, `date ± interval`, `timestamp ± interval`, `date - date`, `timestamp - timestamp`, `date - timestamp`, `interval ± interval`, `interval * /` number, string on either side, `date_add` / `date_sub` / `add_months` with string and fractional arguments | `DateTimeOperations`, `StringLiteralCoercion`, ANSI interval types | 1,500 |
| C11 | boolean contexts | a value of every type as the condition of `WHERE`, `HAVING`, `JOIN ... ON`, `CASE WHEN`, `IF`, `AND`, `OR`, `NOT`, `filter(arr, x -> ...)`, `FILTER (WHERE ...)` | condition type checks | 400 |
| C12 | aggregates and windows | every aggregate function over a column of every type: result type and value for normal rows, an empty input, all NULLs and overflow; `lag` / `lead` default values of another type; `RANGE` frame bounds of every type against order keys of every type | aggregate `inputTypes`, `WindowFrameCoercion` | 3,000 |
| C13 | nested types | casts between nested types (element widening and narrowing, struct by position, field count mismatch, map key casts), and the C5 contexts with nested operands whose element types differ | `Cast` for complex types, nested `findWiderTypeForTwo` | 1,500 |
| C14 | equality and ordering by type | join keys of different types (`ON`, `USING`, `NATURAL`: result type and matches), `GROUP BY` / `DISTINCT` / set operations over `-0.0`, `0.0`, `NaN`, values equal after coercion; `ORDER BY` of every type with NULLs, `NaN`, multi-byte strings, binary, arrays, structs | join key coercion, `NormalizeFloatingNumbers`, ordering | 1,200 |

For the decimal grid of C8 use p in {1, 5, 9, 10, 18, 19, 20, 28, 37, 38} and, for each p, s in
{0, 1, 2, 6, p/2, p-1, p}.

### 7.3 Contexts of the common-type matrix (C5)

Run the full type × type matrix in the five contexts that have their own Spark rule: `CASE WHEN`,
`coalesce`, `UNION ALL`, `array(a, b)`, `IN (a, b)`.

Run a reduced set of about 60 pairs (one per pair of type groups, plus every pair involving `STRING`,
`DECIMAL` and untyped NULL) in the others: `IF`, `nvl`, `nvl2`, `ifnull`, `nullif`, `greatest`, `least`,
`nanvl`, `UNION`, `INTERSECT`, `EXCEPT`, rows of a `VALUES` list, `map` keys and values,
`map_from_arrays`, `array_contains`, `array_position`, `array_remove`, `array_append`, `array_prepend`,
`array_insert`, `array_union`, `array_intersect`, `array_except`, `arrays_overlap`, `concat` of arrays,
`map_concat`, `element_at` with a key of another type, `sequence`, `PIVOT ... IN` values, the default of
`lag` / `lead`, `struct` fields across `UNION`.

Set operations with three or more branches and `CASE` with three or more branches need a few cases each:
Spark widens pairwise from the left, which is not associative for `DECIMAL` and `STRING`.

### 7.4 Function arguments (C6)

Extend `test/fuzz/args_sweep.py` with a `--types` mode instead of writing a second tool. Today it replaces
a literal with edge values of the same kind. In `--types` mode it replaces each argument slot of each
documented example with one typical value of every type of 7.1, as a literal and as a column.

- The result per (function, slot, type) is: accepted or rejected by Spark, the result type, the value.
- Spark's results for this sweep are recorded once into `test/golden/signatures.json.gz` (committed) by
  `args_sweep.py --types --record`. CI compares both dialects against the file, which needs no Spark and
  takes minutes. The nightly workflow re-records and fails if Spark's answers changed.
- `spark_strict` must reject what Spark rejects; `spark` may accept (reported as lenient) what Spark rejects at
  analysis time. Rows where Spark raises a run-time error are a failure in both dialects (Phase 0, S#12).
- The table `INT_PARAMETERS` in `src/spark_grammar.cpp` is hand-collected. After the sweep, derive the
  complete list of `INT` parameters from `signatures.json.gz` (slots where Spark accepts `BIGINT` and
  returns the result of the wrapped value) and compare it with the table.

## 8. Workstreams D and E, and CI

### D. Everything again under the settings that change typing

| configuration | files |
|---|---|
| `spark.sql.ansi.enabled=true` | all of `test/cases/types/`, `operators.sql`, `literals_types.sql`, `functions_examples.sql`, `functions_examples_math.sql`, `queries.sql`, `ddl_dml.sql`; `signatures.json.gz` recorded a second time |
| `spark.sql.session.timeZone=America/Los_Angeles` | C1, C2, C4, C10, C12, and the datetime functions of `functions_examples.sql` (and `functions_examples_math.sql`) |
| `spark.sql.timestampType=TIMESTAMP_NTZ` | C1, C4, C5, C9, C10 |
| `spark.sql.decimalOperations.allowPrecisionLoss=false` | C3, C8 |
| `spark.sql.legacy.typeCoercion.datetimeToString.enabled=true` | C4 |
| `spark.sql.storeAssignmentPolicy` = `LEGACY`, `STRICT` | C7 (already a matrix inside the file) |
| `spark.sql.caseSensitive=true` | `queries.sql`, `ddl_dml.sql`, C13 |

Use `--config` (5.4); do not copy files. Run a configuration only while its setting is emulated: the
`timestampType` row applies only if the remap of section 9.3 is kept, and the
`legacy.typeCoercion.datetimeToString.enabled` row only if that setting is moved out of tier 3. ANSI is the large one: Spark's `AnsiTypeCoercion` replaces the
rules behind C3, C4, C5 and C6 (strings are no longer promoted to `DOUBLE`, string with integer gives
`BIGINT`, fewer implicit casts are legal, casts raise instead of returning NULL). Expect most
ANSI failures to share one `@xfail` id until ANSI implicit casts are implemented.

### E. Spark's own tests and the fuzzers

1. In `test/fuzz/spark_corpus.py` remove `typeCoercion/`, `ansi/`, `nonansi/` and `timestampNTZ/` from
   `SKIP`. Check the directory listing of branch-3.5 for the exact files; `typeCoercion/native/` holds
   `binaryComparison`, `booleanEquality`, `caseWhenCoercion`, `concat`, `dateTimeOperations`,
   `decimalPrecision`, `division`, `elt`, `ifCoercion`, `implicitTypeCasts`, `inConversion`,
   `mapZipWith`, `mapconcat`, `promoteStrings`, `stringCastAndExpressions`, `widenSetOperationTypes`,
   `windowFrameCoercion`, `arrayJoin`. Honour the `--SET` and `--CONFIG_DIM` comment lines of those
   files, which name the settings each file runs under.
2. Promote these inputs, plus `cast.sql`, `try_cast.sql`, `decimalArithmeticOperations.sql`,
   `literals.sql`, `interval.sql`, `datetime-*.sql`, `timezone.sql`, `charvarchar.sql`, `set.sql`, to
   gating case files under `test/cases/spark_corpus/` (Apache-2.0; keep the licence header and add a
   `NOTICE` line). Record goldens from live Spark, not from Spark's `.out` files. Failing statements get
   `test/xfail.toml` entries.
3. `test/fuzz/gen.py`: add columns of the missing types (`TIMESTAMP_NTZ`, both interval types,
   `DECIMAL(38,0)`, `CHAR`, `VARCHAR`, nested arrays) and let the expression generator deliberately mix
   kinds (today it generates an expression for one kind, so cross-type coercion is rarely produced).
4. `test/fuzz/differential.py`: add `--conf-fuzz`. Each batch draws a random assignment of the `semantic`
   settings whose `status` is `emulated` from `inventory.toml`, sets it in Spark and in both dialects,
   and records it in each finding so that `reduce.py` and replays reproduce it.
5. `test/fuzz/compare.py`: use the type and error-phase comparison of workstream A.

### CI

- `golden` job: shard by file group (existing files, `settings/`, `types/` in 4 shards, each extra
  configuration of workstream D). Budget: each shard under 30 minutes.
- Total budget for case files on every push: about 45,000 statements per configuration for the types
  directory is too much for every configuration. On push run `types/` under the default configuration and
  ANSI; run the other configurations of D in `nightly.yml`.
- Add jobs: `check_inventory.py`, the harness unit tests, the `signatures.json.gz` comparison.
- `scripts/coverage_report.py`: add to `COVERAGE.md` a settings table (key, class, status, cases, pass /
  xfail), a table per type matrix (cells, pass, xfail by id), and the report-only metrics (error class
  agreement, column names).

## 9. Decisions (defaults chosen)

These are decided. Follow them without asking. The user may override any of them; an override replaces
the text here. Ask only if a measurement contradicts the premise stated with a decision.

### 9.1 Settings the dialect does not emulate: reject, never ignore

- `SET <key> = <value>` for a `semantic` setting that is not emulated raises
  `[SPARK_DIALECT_UNSUPPORTED_CONF] spark_dialect does not emulate <key> = <value>` in both dialects when
  the value differs from Spark's default. Setting the default value succeeds and is stored.
- A setting emulated for some values only (`status = "partial"`) rejects the other values the same way.
- Settings of class `execution`, `storage`, `client` and `command` are accepted, stored and returned by
  `SET <key>`, with no other effect. Unknown keys are stored like Spark does.
- `static` keys and Spark core keys raise `CANNOT_MODIFY_CONFIG` like Spark.
- Every rejected setting is listed in the README and has one case in its settings file that expects the
  rejection, marked in `test/xfail.toml` with id `conf-rejected` (Spark accepts the statement, so the
  case differs from Spark by design). This is the only id allowed to remain for settings at the end.

Reason: a rejected `SET` is visible and cannot produce a wrong result; an ignored one can.

### 9.2 Which settings to implement

Implement tiers 1 and 2. Reject tier 3 (9.1).

| tier | settings | notes |
|---|---|---|
| 1 | `ansi.enabled` including ANSI implicit casts, `session.timeZone`, `storeAssignmentPolicy`, `mapKeyDedupPolicy`, `caseSensitive`, `legacy.timeParserPolicy` | set in real workloads; each is large; do them in this order |
| 2 | `legacy.sizeOfNull`, `groupByOrdinal`, `orderByOrdinal`, `groupByAliases`, `jsonGenerator.ignoreNullFields`, `function.concatBinaryAsString`, `function.eltOutputAsString`, `legacy.statisticalAggregate`, `legacy.negativeIndexInArrayInsert`, `legacy.nullInEmptyListBehavior`, `chunkBase64String.enabled`, `decimalOperations.allowPrecisionLoss`, `legacy.setopsPrecedence.enabled`, `crossJoin.enabled`, `parser.escapedStringLiterals`, `parser.quotedRegexColumnNames`, `ansi.doubleQuotedIdentifiers`, `ansi.enforceReservedKeywords`, `ansi.relationPrecedence`, `variable.substitute`, `lateralColumnAlias.enableImplicitResolution`, `legacy.castComplexTypesToString.enabled`, `legacy.followThreeValuedLogicInArrayExists`, `legacy.allowParameterlessCount`, `legacy.createHiveTableByDefault`, `legacy.ctePrecedencePolicy`, `charAsVarchar` | a switch read once at parse or bind time |
| 3 | every other `semantic` setting, including `timestampType` (see 9.3), `legacy.interval.enabled` (see 9.4), `legacy.allowNegativeScaleOfDecimal`, `legacy.exponentLiteralAsDecimal.enabled`, `sources.partitionOverwriteMode`, `defaultColumn.*`, the view and partition-spec legacy keys | rejected |

Rules for moving a setting between tiers without asking:

- A tier 2 setting whose implementation turns out to need more than about 150 lines, or a per-row check,
  moves to tier 3. Say so in the commit message and in `inventory.toml`.
- A tier 3 setting that turns out to be a one-line switch at bind time may be implemented.
- A tier 1 setting is never dropped. If one cannot be finished, it stays `partial` with its failing cases
  under one `@xfail` id and the unsupported values rejected.

### 9.3 `TIMESTAMP` and `TIMESTAMP_NTZ`: one type unless a measured remap is cheap

Spark `TIMESTAMP` is an instant and `TIMESTAMP_NTZ` a wall clock time; the dialect maps both to DuckDB
`TIMESTAMP`. Under UTC the values agree and only `typeof` and the schema differ; under another session
time zone the results differ.

1. First, with the single type: make `session.timeZone` correct for Spark `TIMESTAMP` (tier 1), and make
   `typeof` and the harness type mapping report `timestamp_ntz` wherever the kind is known from the
   expression (a `TIMESTAMP_NTZ` literal, `CAST(... AS TIMESTAMP_NTZ)`, `to_timestamp_ntz`,
   `make_timestamp_ntz`, `localtimestamp`). Cases that still differ carry `@xfail types-ntz`.
2. Then try the remap on a separate branch of work: Spark `TIMESTAMP` to DuckDB
   `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP_NTZ` to `TIMESTAMP`. Keep it only if all three hold: the
   existing suite and the new matrices pass in both dialects; no smoke benchmark exceeds its threshold in
   `bench/baseline.json`; and the TPC-H and TPC-DS geometric means move by less than 5%.
3. If the remap is kept, implement `timestampType` (it moves to tier 1) and remove the `types-ntz` id.
   If not, revert it, keep step 1, reject `timestampType=TIMESTAMP_NTZ` (9.1), and add one entry to
   `known_differences.toml`: `TIMESTAMP_NTZ` values behave like `TIMESTAMP` under a non-UTC session time
   zone. Record the measured numbers in `docs/perf-log.md` either way.

### 9.4 Interval types: one DuckDB type, Spark's name where it is known

Keep DuckDB's single `INTERVAL`. `typeof` and the harness type mapping report Spark's name
(`interval year to month`, `interval day`, `interval hour to second`, ...) where the kind and fields are
known from the expression: interval literals, `make_ym_interval`, `make_dt_interval`, casts to an
interval type, `date - date`, `timestamp - timestamp`, and arithmetic over these. Interval values read
from a table column keep the year-month or day-time distinction the extension already derives from the
value (`IsYearMonth` in `src/spark_extras.cpp`) but not the field range; those cases carry
`@xfail types-interval` and one entry in `known_differences.toml`. `legacy.interval.enabled=true` and
`legacy.fromDayTimeString.enabled=true` are rejected (9.1).

### 9.5 Column names: gate the names a user chose, measure the generated ones

- Gating in both dialects, for every case file: the number of columns, and the name of every column that
  is an explicit alias or a plain column reference.
- Report-only: names Spark generates from an expression (`(1 + 1)`, `CAST(a AS INT)`, `count(1)`).
  `COVERAGE.md` prints the share that match. Do not implement Spark's name generation in this work.
- Exception, gating: a generated name that a later statement in the same case file refers to (CTAS or a
  view over an unaliased expression, then `SELECT` of that column by name). Add 20 such cases to
  `test/cases/settings/` or `queries.sql`; fix what they show.

### 9.6 Errors: phase everywhere, error class in `spark_strict` for the type and settings cases

- The error phase (5.2) is gating in `spark_strict` for every file and reported in `spark`.
- The error class is gating in `spark_strict` for the files under `test/cases/types/` and
  `test/cases/settings/`, for these classes and their sub-classes: `DATATYPE_MISMATCH`,
  `CAST_INVALID_INPUT`, `CAST_OVERFLOW`, `CANNOT_CAST_DATATYPE`, `ARITHMETIC_OVERFLOW`,
  `DIVIDE_BY_ZERO`, `INTERVAL_DIVIDED_BY_ZERO`, `NUMERIC_VALUE_OUT_OF_RANGE`,
  `INVALID_ARRAY_INDEX`, `INVALID_ARRAY_INDEX_IN_ELEMENT_AT`, `DUPLICATED_MAP_KEY`, `NULL_MAP_KEY`,
  `INCOMPATIBLE_DATA_FOR_TABLE`, `INVALID_CONF_VALUE`, `CANNOT_MODIFY_CONFIG`, `WRONG_NUM_ARGS`,
  `UNRESOLVED_COLUMN`, `UNRESOLVED_ROUTINE`. The comparison is on the class up to the first `.` unless the
  extension already emits the sub-class.
- Everywhere else, and in `spark`, the class is report-only. Message text, SQLSTATE and query context are
  never compared.

## 10. Definition of done

1. `check_inventory.py` passes: all 478 keys are classified; every `semantic` key has a Spark-verified
   differing witness and a case file covering every legal value.
2. Every matrix of section 7.2 is generated, recorded from Spark, and run in both dialects under the
   default configuration and each configuration of workstream D.
3. The harness compares rows, column types and error phase for every case file, old and new.
4. Zero `FAIL` and zero `XPASS` in CI in both dialects. Every remaining `XFAIL` id is one of: `conf-rejected`,
   `types-ntz` or `types-interval` as section 9 allows them, or an entry of `known_differences.toml` with a reason and a reproducing
   example. The count per id is printed in `COVERAGE.md`.
5. `SET` of a `semantic` setting never silently has no effect (emulated, or rejected per section 9.1).
6. Fuzzers: `args_sweep.py --types` and `differential.py --conf-fuzz --budget 20000` end with every
   finding fixed or known. `isolation.py` and `replay.py` pass.
7. `README.md` ("Testing", "Limitations") and `COVERAGE.md` describe the new state; the README no longer
   claims more than the tests show.
8. Benchmarks: no smoke ratio above its threshold in `bench/baseline.json`.

## Appendix A: verified setting witnesses

From `docs/plans/spark-parity/conf_witnesses.json` (Spark 3.5.9). "Result" is Spark's result of the last
statement with the default value, then with the changed value.

Keys are shown without the `spark.sql.` prefix.

| setting = value | requires | last statement (see the JSON for setup statements) | Spark default | Spark changed |
|---|---|---|---|---|
| `allowNamedFunctionArguments` = `false` |  | `SELECT mask('AbCD123-@$#', lowerChar => 'q')` | [['XqXXnnn-@$#']] | error (analysis) |
| `ansi.doubleQuotedIdentifiers` = `true` | ansi.enabled=true | `SELECT "a" FROM VALUES (1) t(a)` | [['a']] | [[1]] |
| `ansi.enabled` = `true` |  | `SELECT CAST('a' AS INT), 2147483647 + 1` | [[None, -2147483648]] | error (runtime, CAST_INVALID_INPUT) |
| `ansi.enabled` = `true` |  | `SELECT '1' + 1, typeof('1' + 1), typeof('2' > 1), typeof(coalesce('1', 2))` | [[2.0, 'double', 'boolean', 'string']] | [[2, 'bigint', 'boolean', 'bigint']] |
| `ansi.enforceReservedKeywords` = `true` | ansi.enabled=true | `SELECT 1 AS order` | [[1]] | error (analysis) |
| `ansi.relationPrecedence` = `true` | ansi.enabled=true | `SELECT * FROM VALUES (1) a(x), VALUES (2) b(y) JOIN VALUES (3) c(z) ON a.x < c.z` | [[1, 2, 3]] | error (analysis, UNRESOLVED_COLUMN.WITH_SUGGESTION) |
| `caseSensitive` = `true` |  | `SELECT A FROM VALUES (1) t(a)` | [[1]] | error (analysis, UNRESOLVED_COLUMN.WITH_SUGGESTION) |
| `charAsVarchar` = `true` |  | (2 setup) `SELECT length(c), typeof(c) FROM w_c` | [[5, 'string']] | [[2, 'string']] |
| `chunkBase64String.enabled` = `false` |  | `SELECT base64(repeat('a', 100))` | [['YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWF… | [['YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWF… |
| `columnNameOfCorruptRecord` = `_bad` |  | `SELECT from_json('{bad', 'a INT, _bad STRING')` | [[[None, None]]] | [[[None, ('str', '{bad'])]] |
| `crossJoin.enabled` = `false` |  | `SELECT * FROM VALUES (1) a(x) JOIN VALUES (2) b(y)` | [[1, 2]] | error (runtime) |
| `decimalOperations.allowPrecisionLoss` = `false` |  | `SELECT typeof(CAST(1 AS DECIMAL(38,18)) * CAST(1 AS DECIMAL(38,18))), CAST(1 AS DECIMAL(38,18)) * CAST(1 AS DE…` | [['decimal(38,6)', 1, 'decimal(38,6)']] | [['decimal(38,36)', 1, 'decimal(38,18)']] |
| `defaultColumn.enabled` = `false` |  | (2 setup) `SELECT * FROM w_d2` | [[1, 7]] | error (analysis) |
| `defaultColumn.useNullsForMissingDefaultValues` = `false` |  | (2 setup) `SELECT * FROM w_d` | [[1, None]] | error (analysis, INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA) |
| `function.concatBinaryAsString` = `true` |  | `SELECT typeof(concat(X'01', X'02'))` | [['binary']] | [['string']] |
| `function.eltOutputAsString` = `true` |  | `SELECT typeof(elt(1, X'01'))` | [['binary']] | [['string']] |
| `groupByAliases` = `false` |  | `SELECT x AS k, count(*) FROM VALUES (1) t(x) GROUP BY k` | [[1, 1]] | error (analysis, UNRESOLVED_COLUMN.WITH_SUGGESTION) |
| `groupByOrdinal` = `false` |  | `SELECT x, count(*) FROM VALUES (1),(2) t(x) GROUP BY 1` | [[1, 1], [2, 1]] | error (analysis, MISSING_AGGREGATION) |
| `json.enablePartialResults` = `false` |  | `SELECT from_json('{"a":{"x":1,"y":"q"}, "b": 2}', 'a struct<x:int,y:int>, b int')` | [[[('struct', [1, None], 2])]] | [[[None, None]]] |
| `jsonGenerator.ignoreNullFields` = `false` |  | `SELECT to_json(named_struct('a', 1, 'b', CAST(NULL AS INT)))` | [['{"a":1}']] | [['{"a":1,"b":null}']] |
| `lateralColumnAlias.enableImplicitResolution` = `false` |  | `SELECT 1 AS a, a + 1` | [[1, 2]] | error (analysis, UNRESOLVED_COLUMN.WITHOUT_SUGGESTION) |
| `legacy.allowAutoGeneratedAliasForView` = `true` |  | (1 setup) `SELECT * FROM w_v` | error (analysis, CREATE_PERMANENT_VIEW_WITHOUT_ALIAS) | [[2]] |
| `legacy.allowHashOnMapType` = `true` |  | `SELECT hash(map(1, 2))` | error (analysis, DATATYPE_MISMATCH.HASH_MAP_TYPE) | [[-222940379]] |
| `legacy.allowNegativeScaleOfDecimal` = `true` |  | `SELECT typeof(1E10BD)` | [['decimal(11,0)']] | [['decimal(1,-10)']] |
| `legacy.allowNullComparisonResultInArraySort` = `true` |  | `SELECT array_sort(array(2, 1), (l, r) -> CAST(NULL AS INT))` | error (runtime) | [[[2, 1]]] |
| `legacy.allowParameterlessCount` = `true` |  | `SELECT count() FROM VALUES (1) t(x)` | error (analysis, WRONG_NUM_ARGS.WITH_SUGGESTION) | [[0]] |
| `legacy.allowStarWithSingleTableIdentifierInCount` = `true` |  | `SELECT count(t.*) FROM VALUES (1, NULL) t(x, y)` | error (analysis) | [[0]] |
| `legacy.allowZeroIndexInFormatString` = `true` |  | `SELECT format_string('%0$s', 'a')` | error (analysis, INVALID_PARAMETER_VALUE.ZERO_INDEX) | error (runtime) |
| `legacy.castComplexTypesToString.enabled` = `true` |  | `SELECT CAST(map(1, NULL) AS STRING), CAST(struct(1, NULL) AS STRING), CAST(array(1, NULL) AS STRING)` | [['{1 -> null}', '{1, null}', '[1, null]']] | [['[1 ->]', '[1,]', '[1,]']] |
| `legacy.charVarcharAsString` = `true` |  | (2 setup) `SELECT length(c), v FROM w_cv` | error (analysis, EXCEED_LIMIT_LENGTH) | [[2, 'abcdef']] |
| `legacy.createEmptyCollectionUsingStringType` = `true` |  | `SELECT typeof(array()), typeof(map())` | [['array<void>', 'map<void,void>']] | [['array<string>', 'map<string,string>']] |
| `legacy.createHiveTableByDefault` = `false` |  | (2 setup) `SELECT * FROM w_h` | error (analysis, NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT) | [[1]] |
| `legacy.ctePrecedencePolicy` = `CORRECTED` |  | `WITH t AS (SELECT 1 AS x), t2 AS (WITH t AS (SELECT 2 AS x) SELECT * FROM t) SELECT * FROM t2` | error (analysis, AMBIGUOUS_ALIAS_IN_NESTED_CTE) | [[2]] |
| `legacy.ctePrecedencePolicy` = `LEGACY` |  | `WITH t AS (SELECT 1 AS x), t2 AS (WITH t AS (SELECT 2 AS x) SELECT * FROM t) SELECT * FROM t2` | error (analysis, AMBIGUOUS_ALIAS_IN_NESTED_CTE) | [[1]] |
| `legacy.exponentLiteralAsDecimal.enabled` = `true` |  | `SELECT typeof(1E2), 1E2` | [['double', 100.0]] | [['decimal(3,0)', 1E+2]] |
| `legacy.followThreeValuedLogicInArrayExists` = `false` |  | `SELECT exists(array(1, NULL), x -> x > 5)` | [[None]] | [[False]] |
| `legacy.fromDayTimeString.enabled` = `true` |  | `SELECT INTERVAL '20 15:40:32.99899999' DAY TO HOUR` | error (analysis) | [[datetime.timedelta(days=20, seconds=54000)]] |
| `legacy.histogramNumericPropagateInputType` = `false` |  | `SELECT typeof(histogram_numeric(x, 2)) FROM VALUES (1), (2) t(x)` | [['array<struct<x:int,y:double>>']] | [['array<struct<x:double,y:double>>']] |
| `legacy.integerGroupingId` = `true` |  | `SELECT typeof(grouping_id()) FROM VALUES (1) t(a) GROUP BY ROLLUP(a)` | [['bigint'], ['bigint']] | [['int'], ['int']] |
| `legacy.interval.enabled` = `true` |  | `SELECT typeof(INTERVAL 1 DAY), typeof(DATE '2024-01-02' - DATE '2024-01-01'), typeof(TIMESTAMP '2024-01-02 00:…` | [['interval day', 'interval day', 'interval day to second']] | [['interval', 'interval', 'interval']] |
| `legacy.keepCommandOutputSchema` = `true` |  | `SHOW DATABASES` | [['default']] | [['default']] |
| `legacy.keepPartitionSpecAsStringLiteral` = `true` |  | (2 setup) `SELECT p FROM w_k` | [['5']] | [['05']] |
| `legacy.literal.pickMinimumPrecision` = `false` |  | `SELECT typeof(CAST(1 AS DECIMAL(10,2)) * 3), typeof(CAST(1 AS DECIMAL(10,2)) + 3)` | [['decimal(12,2)', 'decimal(11,2)']] | [['decimal(21,2)', 'decimal(13,2)']] |
| `legacy.lpadRpadAlwaysReturnString` = `true` |  | `SELECT typeof(lpad(X'01', 3, X'00'))` | [['binary']] | [['string']] |
| `legacy.negativeIndexInArrayInsert` = `true` |  | `SELECT array_insert(array(1, 2, 3), -1, 9)` | [[[1, 2, 3, 9]]] | [[[1, 2, 9, 3]]] |
| `legacy.notReserveProperties` = `true` |  | (1 setup) `SELECT 1` | error (analysis) | [[1]] |
| `legacy.nullInEmptyListBehavior` = `false` |  | `SELECT CAST(NULL AS INT) IN (SELECT x FROM VALUES (1) t(x) WHERE false)` | [[None]] | [[False]] |
| `legacy.parseNullPartitionSpecAsStringLiteral` = `true` |  | (2 setup) `SELECT p, p IS NULL FROM w_k2` | [[None, True]] | [['null', False]] |
| `legacy.parser.havingWithoutGroupByAsWhere` = `true` |  | (1 setup) `SELECT x FROM VALUES (1), (2) t(x) HAVING x > 1` | error (analysis, MISSING_GROUP_BY) | [[2]] |
| `legacy.percentileDiscCalculation` = `true` |  | `SELECT percentile_disc(0.1) WITHIN GROUP (ORDER BY x), percentile_disc(0.3) WITHIN GROUP (ORDER BY x), percent…` | [[0.0, 2.0, 4.0, 6.0, 0.0]] | [[0.0, 1.0, 4.0, 5.0, 0.0]] |
| `legacy.setCommandRejectsSparkCoreConfs` = `false` |  | `SET spark.task.cpus=2` | error (analysis, CANNOT_MODIFY_CONFIG) | [['spark.task.cpus', '2']] |
| `legacy.setopsPrecedence.enabled` = `true` |  | `SELECT 1 UNION SELECT 2 INTERSECT SELECT 3` | [[1]] | [] |
| `legacy.sizeOfNull` = `false` |  | `SELECT size(CAST(NULL AS ARRAY<INT>))` | [[-1]] | [[None]] |
| `legacy.statisticalAggregate` = `true` |  | `SELECT var_samp(x), stddev_samp(x), corr(x, x) FROM VALUES (1) t(x)` | [[None, None, None]] | [[NaN, NaN, NaN]] |
| `legacy.storeAnalyzedPlanForView` = `true` |  | (3 setup) `SELECT * FROM w_tv` | [[2]] | [[1]] |
| `legacy.timeParserPolicy` = `CORRECTED` |  | `SELECT to_date('2020-01-27T20:06:11.847', 'yyyy-MM-dd HH'), to_timestamp('2020-1-1 1', 'yyyy-MM-dd HH'), to_da…` | error (runtime, INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER) | [[None, None, None]] |
| `legacy.timeParserPolicy` = `LEGACY` |  | `SELECT to_date('2020-01-27T20:06:11.847', 'yyyy-MM-dd HH'), to_timestamp('2020-1-1 1', 'yyyy-MM-dd HH'), to_da…` | error (runtime, INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER) | [[None, datetime.datetime(2020, 1, 1, 1, 0), datetime.date(2020, 1, 31… |
| `legacy.typeCoercion.datetimeToString.enabled` = `true` |  | `SELECT DATE '2020-01-10' > '2020-1-9', TIMESTAMP '2020-01-10 00:00:00' = '2020-01-10'` | [[True, True]] | [[False, True]] |
| `mapKeyDedupPolicy` = `LAST_WIN` |  | `SELECT map(1, 'a', 1, 'b'), map_from_arrays(array(1, 1), array(1, 2)), str_to_map('a:1,a:2'), map_concat(map(1…` | error (runtime, DUPLICATED_MAP_KEY) | [[[(1, ('str', 'b')]), [(1, 2]), [(('str', 'a', '2')]), [(1, 2])]] |
| `optimizer.excludedRules` = `org.apache.spark.sql.catalyst.optimizer.ConstantFolding` |  | `SELECT size(map(CAST(NULL AS STRING), 1))` | [[1]] | error (runtime) |
| `orderByOrdinal` = `false` |  | `SELECT x, -x FROM VALUES (2),(1),(3) t(x) ORDER BY 2` | [[3, -3], [2, -2], [1, -1]] | [[2, -2], [1, -1], [3, -3]] |
| `parser.escapedStringLiterals` = `true` |  | `SELECT 'a\nb', length('\n'), 'a' RLIKE '\\w'` | [['a\nb', 1, True]] | [['a\\nb', 2, False]] |
| `parser.quotedRegexColumnNames` = `true` |  | `SELECT `(a)?+.+` FROM VALUES (1, 2, 3) t(a, b, c)` | error (analysis, UNRESOLVED_COLUMN.WITH_SUGGESTION) | [[2, 3]] |
| `session.timeZone` = `+05:30` |  | `SELECT CAST(timestamp_seconds(0) AS STRING), current_timezone()` | [['1970-01-01 00:00:00', 'UTC']] | [['1970-01-01 05:30:00', '+05:30']] |
| `session.timeZone` = `America/Los_Angeles` |  | `SELECT CAST(TIMESTAMP '2024-07-01 00:00:00 UTC' AS STRING), hour(from_unixtime(0)), CAST(CAST('2024-03-10 02:3…` | [['2024-07-01 00:00:00', 0, '2024-03-10 02:30:00', 1704067200, '1970-0… | [['2024-06-30 17:00:00', 16, '2024-03-10 03:30:00', 1704096000, '1969-… |
| `sources.partitionOverwriteMode` = `DYNAMIC` |  | (3 setup) `SELECT * FROM w_p ORDER BY a` | [[3, 1]] | [[2, 2], [3, 1]] |
| `stableDerivedColumnAlias.enabled` = `true` |  | `SELECT 1  +  1, 'a'  \|\|  'b'` | [[2, 'ab']] | [[2, 'ab']] |
| `storeAssignmentPolicy` = `LEGACY` |  | (4 setup) `SELECT * FROM w_s ORDER BY a` | error (analysis, INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST) | [[None, datetime.date(2020, 1, 1)], [-1294967296, None], [1, None]] |
| `storeAssignmentPolicy` = `STRICT` |  | (2 setup) `SELECT * FROM w_s3` | [[1]] | error (analysis, INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST) |
| `timestampType` = `TIMESTAMP_NTZ` |  | `SELECT typeof(TIMESTAMP '2024-01-01 00:00:00'), typeof(CAST('2024-01-01' AS TIMESTAMP)), typeof(to_timestamp('…` | [['timestamp', 'timestamp', 'timestamp', 'timestamp']] | [['timestamp_ntz', 'timestamp_ntz', 'timestamp_ntz', 'timestamp']] |
| `variable.substitute` = `false` |  | (1 setup) `SELECT '${w.var}'` | [['5']] | [['${w.var}']] |
| `view.maxNestedViewDepth` = `1` |  | (3 setup) `SELECT * FROM w_v3` | [[1]] | error (analysis) |
| `warehouse.dir` = `/tmp/x` |  | `SELECT 1` | [[1]] | cannot be set: static |

Witnesses that did not differ (improve the statements or reclassify the key, see B1):

`spark.sql.codegen.wholeStage`, `spark.sql.defaultCatalog`, `spark.sql.error.messageFormat`, `spark.sql.legacy.allowTempViewCreationWithMultipleNameparts`, `spark.sql.legacy.doLooseUpcast`, `spark.sql.legacy.groupingIdWithAppendedUserGroupBy`, `spark.sql.legacy.inSubqueryNullability`, `spark.sql.legacy.json.allowEmptyString.enabled`, `spark.sql.legacy.noCharPaddingInPredicate`, `spark.sql.legacy.respectNullabilityInTextDatasetConversion`, `spark.sql.legacy.useCurrentConfigsForView`, `spark.sql.legacy.useV1Command`, `spark.sql.legacy.v1IdentifierNoCatalog`, `spark.sql.maxMetadataStringLength`, `spark.sql.pivotMaxValues`, `spark.sql.readSideCharPadding`, `spark.sql.retainGroupColumns`, `spark.sql.shuffle.partitions`, `spark.sql.sources.default`.

## Appendix B: how the 478 settings split

Counts by prefix from `test/spark35_sqlconf.json`. The class is the starting assumption for B1; each key
is still checked against its `doc`.

| prefix | keys | starting class |
|---|---|---|
| `spark.sql.legacy.*` | 65 | `semantic` for most (35 have a differing witness; the others need one or a different class); `storage` / `client` for the Avro, Parquet, pandas, Dataset and path-option keys |
| `spark.sql.streaming.*` | 56 | `execution` (no streaming in the dialect) |
| `spark.sql.optimizer.*` | 41 | `execution` (see the caveat in B1, step 3) |
| `spark.sql.parquet.*`, `spark.sql.orc.*`, `spark.sql.avro.*`, `spark.sql.hive.*`, `spark.sql.files.*`, `spark.sql.sources.*`, `spark.sql.csv.*`, `spark.sql.json.*` | 103 | `storage`, except `sources.default`, `sources.partitionOverwriteMode`, `json.enablePartialResults`, and the datetime rebase keys if the dialect reads Parquet |
| `spark.sql.execution.*`, `spark.sql.adaptive.*`, `spark.sql.codegen.*`, `spark.sql.cbo.*`, `spark.sql.statistics.*`, `spark.sql.inMemoryColumnarStorage.*`, `spark.sql.shuffle.*`, join / sort / exchange / broadcast keys | about 110 | `execution` |
| `spark.sql.ui.*`, `spark.sql.thriftserver.*`, `spark.sql.thriftServer.*`, `spark.sql.repl.*`, `spark.sql.pyspark.*`, `spark.sql.cli.*`, `spark.sql.debug.*`, `spark.sql.planChangeLog.*`, `spark.sql.redaction.*` | about 25 | `client` |
| `spark.sql.ansi.*` | 4 | `semantic` |
| the remaining single keys (`caseSensitive`, `session.timeZone`, `timestampType`, `mapKeyDedupPolicy`, `storeAssignmentPolicy`, `groupByOrdinal`, ...) | about 75 | check each: most are `semantic` |
| static keys (`warehouse.dir`, `catalogImplementation`, `globalTempDatabase`, `extensions`, ...) | part of the above | `static` |
