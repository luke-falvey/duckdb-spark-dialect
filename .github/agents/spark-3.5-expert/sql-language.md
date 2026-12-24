# Spark SQL 3.5.10 — Language/Dialect Semantics & Migration Notes (expert digest)

Source tree: tag v3.5.10 (commit "Preparing Spark release v3.5.10-rc1"). All facts below were checked against
the files cited. Abbreviations: `[P]` = SqlBaseParser.g4, `[L]` = SqlBaseLexer.g4 (both in
`sql/api/src/main/antlr4/org/apache/spark/sql/catalyst/parser/` — NOTE: in 3.5 the grammar lives under `sql/api`,
not `sql/catalyst`), `[AST]` = `sql/catalyst/.../parser/AstBuilder.scala`, `[CONF]` = `sql/catalyst/.../internal/SQLConf.scala`,
`[FR]` = `sql/catalyst/.../analysis/FunctionRegistry.scala`, `[TC]` = `analysis/TypeCoercion.scala`,
`[GOLD]` = golden test outputs `sql/core/src/test/resources/sql-tests/results/*.sql.out` (authoritative observed
behaviour, default non-ANSI config, session TZ America/Los_Angeles in tests),
`[SCHEMA]` = `sql/core/src/test/resources/sql-functions/sql-expression-schema.md` (function -> output type).
Default mode everywhere below = **non-ANSI** (`spark.sql.ansi.enabled=false`) unless marked ANSI.

---------------------------------------------------------------------------------------------------
## 0. Key configs that change dialect semantics (defaults verified in [CONF])

| config | default | effect |
|---|---|---|
| spark.sql.ansi.enabled | false (true if env SPARK_ANSI_SQL_MODE=true) | runtime errors instead of NULL/wrap; ANSI type coercion |
| spark.sql.ansi.enforceReservedKeywords | false | only with ansi.enabled: reserved keywords rejected as identifiers |
| spark.sql.ansi.doubleQuotedIdentifiers | false | only with ansi.enabled: `"x"` is an identifier, not a string |
| spark.sql.ansi.relationPrecedence | false | only with ansi.enabled: `t1, t2 JOIN t3` = t1 X (t2 X t3) (else (t1 X t2) X t3) |
| spark.sql.storeAssignmentPolicy | ANSI | INSERT casting rules (ANSI / LEGACY / STRICT) |
| spark.sql.caseSensitive | false | identifier resolution case-insensitive |
| spark.sql.parser.escapedStringLiterals | false | true => no backslash unescaping in string literals (Spark 1.6 behaviour) |
| spark.sql.parser.quotedRegexColumnNames | false | true => backquoted names in SELECT are Java regexes |
| spark.sql.groupByOrdinal / orderByOrdinal | true / true | `GROUP BY 1`, `ORDER BY 1` are positions |
| spark.sql.groupByAliases | true | GROUP BY may reference SELECT aliases |
| spark.sql.lateralColumnAlias.enableImplicitResolution | true | `SELECT 1 AS a, a + 1` works (table columns win over LCA) |
| spark.sql.legacy.sizeOfNull | true | `size(NULL) = -1` (NULL if false or ANSI on) |
| spark.sql.mapKeyDedupPolicy | EXCEPTION | duplicate keys in map builders -> DUPLICATED_MAP_KEY; LAST_WIN keeps last |
| spark.sql.timestampType | TIMESTAMP_LTZ | what bare `TIMESTAMP` means (type name, literal, to_timestamp, make_timestamp) |
| spark.sql.session.timeZone | JVM default TZ | session TZ for LTZ conversions |
| spark.sql.legacy.timeParserPolicy | EXCEPTION | datetime parse: java.time; throws INCONSISTENT_BEHAVIOR_CROSS_VERSION when legacy (SimpleDateFormat) result would differ; LEGACY / CORRECTED |
| spark.sql.readSideCharPadding | true | CHAR(n) padded on read too |
| spark.sql.legacy.charVarcharAsString | false | true => CHAR/VARCHAR treated as STRING (no length semantics) |
| spark.sql.charAsVarchar | false | CHAR treated as VARCHAR in CREATE TABLE |
| spark.sql.decimalOperations.allowPrecisionLoss | true | decimal result-type adjustment (see §3.3) |
| spark.sql.legacy.literal.pickMinimumPrecision | true | int/long literals combined with decimals use minimal precision |
| spark.sql.legacy.setopsPrecedence.enabled | false | false => INTERSECT binds tighter than UNION/EXCEPT/MINUS |
| spark.sql.legacy.exponentLiteralAsDecimal.enabled | false | `1E2` is DOUBLE (true => DECIMAL) |
| spark.sql.legacy.allowNegativeScaleOfDecimal | false | negative decimal scale disallowed |
| spark.sql.legacy.ctePrecedencePolicy | EXCEPTION | name clash in nested WITH -> error; CORRECTED = inner wins; LEGACY = outer wins |
| spark.sql.legacy.interval.enabled | false | true => CalendarInterval for literals/date diffs (pre-3.2) |
| spark.sql.legacy.typeCoercion.datetimeToString.enabled | false | false => string compared to date/ts is cast to date/ts |
| spark.sql.legacy.castComplexTypesToString.enabled | false | false => `{}` for struct/map, `null` for null elements |
| spark.sql.legacy.statisticalAggregate | false | false => stddev_samp etc. return NULL (not NaN) on divide-by-zero |
| spark.sql.legacy.integerGroupingId | false | grouping_id() is BIGINT |
| spark.sql.legacy.followThreeValuedLogicInArrayExists | true | exists() uses 3-valued logic |
| spark.sql.legacy.allowNullComparisonResultInArraySort | false | array_sort comparator returning NULL -> error |
| spark.sql.legacy.negativeIndexInArrayInsert | false | 3.5 1-based negative index in array_insert |
| spark.sql.legacy.nullInEmptyListBehavior | true (internal, 3.5.0) | legacy: `NULL IN ()` may yield NULL instead of false |
| spark.sql.legacy.createEmptyCollectionUsingStringType | false | `array()`/`map()` element type NullType |
| spark.sql.legacy.allowHashOnMapType | false | hash on MAP disallowed |
| spark.sql.legacy.lpadRpadAlwaysReturnString | false | lpad/rpad on BINARY return BINARY |
| spark.sql.legacy.allowParameterlessCount | false | `count()` is an error |
| spark.sql.legacy.allowStarWithSingleTableIdentifierInCount | false | `count(t.*)` blocked |
| spark.sql.legacy.histogramNumericPropagateInputType | true | histogram_numeric x keeps input type |
| spark.sql.legacy.percentileDiscCalculation | false (since 3.3.4) | true restores old (incorrect) percentile_disc calc |
| spark.sql.legacy.keepCommandOutputSchema | false | SHOW/DESCRIBE schemas as of 3.2 |
| spark.sql.legacy.v1IdentifierNoCatalog | false | v1 identifiers include `spark_catalog` |
| spark.sql.jsonGenerator.ignoreNullFields | true | to_json drops null fields |
| spark.sql.chunkBase64String.enabled | true (3.5.2) | base64() output chunked into 76-char lines (MIME style) |
| spark.sql.legacy.noCharPaddingInPredicate | false (3.5.2, internal) | if true and readSideCharPadding=false, no CHAR padding in string comparison predicates |
| spark.sql.defaultColumn.enabled | true | column DEFAULT values supported |
| spark.sql.optimizer.decorrelateInnerQuery.enabled | true | correlated subquery decorrelation |

---------------------------------------------------------------------------------------------------
## 1. Lexical structure ([L], docs/sql-ref-literals.md, docs/sql-ref-identifier.md)

### 1.1 Case, whitespace, comments
- Lexer runs on an upper-cased view of input (`UpperCaseCharStream` in `sql/api/.../parser/parsers.scala`), so all
  keywords, literal suffixes (`L`, `bd`, `e`), `X''`, `R''` are case-insensitive. Text inside quotes keeps case.
- Unquoted identifier token: `IDENTIFIER : (LETTER | DIGIT | '_')+` with LETTER = [A-Z] (ASCII only after upper-casing)
  => identifiers may START with a digit (`1a` lexes as identifier: longest match). Ties resolved by rule order:
  `1L` -> BIGINT_LITERAL, `1e3` -> EXPONENT_VALUE, `1D` -> DOUBLE_LITERAL (rules precede IDENTIFIER).
  Non-ASCII letters require backquotes.
- Delimited identifier: backquotes `` `a.b` ``; embedded backquote doubled ``` `a``b` ```. Identifiers (quoted or not) are
  case-insensitive for resolution unless spark.sql.caseSensitive=true.
- Double-quoted text `"..."` is a STRING literal by default (DOUBLEQUOTED_STRING); only an identifier if
  ansi.enabled && ansi.doubleQuotedIdentifiers.
- `-- comment` to end of line; a backslash-newline (`\` + `\n`) continues a simple comment.
- `/* ... */` bracketed comments NEST (`BRACKETED_COMMENT : '/*' ( BRACKETED_COMMENT | . )*? '*/'`); unclosed comment
  -> error (markUnclosedComment). `/*+ ... */` is a hint (HENT_START) only where grammar expects hints.
- Statement may end with any number of `;` (`statement SEMICOLON* EOF`).
- Parameter markers: `?` (positional, 3.5) and `:name` (named, 3.4) are `constant`s; bound via `spark.sql(sql, args)`.
  Unbound -> UNBOUND_SQL_PARAMETER.
- `IDENTIFIER(strExpr)` clause (3.5, docs/sql-ref-identifier-clause.md): constant STRING -> (qualified) table, namespace,
  function or column name; `IDENTIFIER` alone is also a valid function name.
- Error-capturing: `test-table` unquoted in a name position gives INVALID_IDENTIFIER (`errorCapturingIdentifier`).

### 1.2 Operators (lexer tokens) & precedence ([P] valueExpression, booleanExpression)
- Tokens: `=`/`==` (EQ), `<=>` (null-safe eq), `<>` and `!=`, `<`, `<=`/`!>`, `>`, `>=`/`!<`, `+ - * / %`, `DIV`
  (keyword, integral division), `~` (bitwise not), `&`, `|`, `^` (bitwise XOR — NOT power), `||` (concat),
  `->` (lambda), `=>` (named argument), `::` NOT supported (no `::` cast in 3.5), `!` is a synonym of `NOT`,
  `REGEXP` is a synonym of `RLIKE`, `MINUS` keyword = EXCEPT.
- valueExpression precedence (high -> low): unary `- + ~` > `* / % DIV` > `+ - ||` > `&` > `^` > `|` >
  comparison (`= == <=> <> != < <= > >= !< !>`). Then predicates (`[NOT] BETWEEN/IN/LIKE/ILIKE/RLIKE`,
  `IS [NOT] NULL/TRUE/FALSE/UNKNOWN/DISTINCT FROM`), then `NOT` > `AND` > `OR`.
  -> `||` has the SAME precedence as `+`/`-` (left-assoc): `'a' || 1 + 2` = `('a' || 1) + 2`.
  -> comparisons are inside valueExpression and left-assoc: `1 < 2 = true` parses.

### 1.3 Literals
- String: `'...'` or `"..."` (when not an identifier). Adjacent string literals are concatenated: `'hello' 'world'`
  -> `helloworld` [GOLD literals]. Raw strings `r'...'` / `R"..."`: no escape processing.
- Escapes (`SparkParserUtils.unescapeSQLString`, sql/api/.../util/SparkParserUtils.scala), applied unless
  escapedStringLiterals=true: `\0`(NUL) `\'` `\"` `\b` `\n` `\r` `\t` `\Z`(0x1A) `\\`; `\%` and `\_` are KEPT as
  two chars (backslash + char, MySQL style, so LIKE escapes survive); any other `\x` -> `x`; `\uXXXX` (16-bit),
  `\UXXXXXXXX` (32-bit code point -> surrogate pair), octal `\[01][0-7][0-7]` (e.g. `'\110\145'` -> `He`).
  [GOLD] `'no-pattern\%'` -> `no-pattern\%`, `'pattern\\%'` -> `pattern\%`, `'pattern\\\%'` -> `pattern\\%`.
- Binary: `X'123456'` (hex; odd length left-padded with `0`; invalid hex -> INVALID_TYPED_LITERAL).
- Integral: no suffix => INT if fits, else BIGINT if fits, else DECIMAL(n,0) (`visitIntegerLiteral`);
  `9223372036854775808` -> decimal(19,0); >38 digits -> DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION.
  Suffixes: `Y` TINYINT, `S` SMALLINT, `L` BIGINT; out of range -> INVALID_NUMERIC_LITERAL_RANGE (e.g. `128Y`).
  Leading `-` is part of the literal (`-2147483648` is INT, `-9223372036854775808L` ok).
- Fractional: `1.5`, `.5`, `5.` => DECIMAL with precision = #digits, scale = #fraction digits (`0.3` decimal(1,1),
  `-5.2` decimal(2,1)); exponent without suffix (`1E2`, `1.5e5`) => DOUBLE (legacy flag -> DECIMAL);
  `D` DOUBLE, `F` FLOAT, `BD` DECIMAL (`123.0E-28BD` decimal with scale 30; `1.20E-38BD` -> error). `.e3` is a
  syntax error. `1E309` -> INVALID_NUMERIC_LITERAL_RANGE. Whitespace before a suffix makes it an alias:
  `0.3 F` = `0.3 AS F`.
- Boolean `TRUE`/`FALSE`; `NULL` (type VOID/NullType: `typeof(NULL)` = `void`).
- Typed literals (`visitTypeConstructor`): `DATE 'x'`, `TIMESTAMP 'x'`, `TIMESTAMP_LTZ 'x'`, `TIMESTAMP_NTZ 'x'`,
  `INTERVAL 'x'`, `X'..'`. Anything else -> UNSUPPORTED_TYPED_LITERAL (e.g. `GEO '...'`). Bad value -> INVALID_TYPED_LITERAL.
  - `TIMESTAMP 'x'` follows spark.sql.timestampType; with NTZ default, a literal that contains a zone part becomes LTZ.
  - Special values (`epoch`, `today`, `yesterday`, `tomorrow`, `now`) are accepted ONLY in typed literals and casts of
    foldable strings (3.2+).
  - `DATE` literal formats: `yyyy`, `yyyy-[m]m`, `yyyy-[m]m-[d]d`, `yyyy-[m]m-[d]d[T|space]anything`; trailing
    whitespace/ISO-control trimmed (`date '2019-01-01\t'` ok); `date'015'` error (year needs 4–7 digits).
- Interval literals ([P] `interval`): `INTERVAL '1-2' YEAR TO MONTH`, `INTERVAL '3 04:05:06.7' DAY TO SECOND`,
  `INTERVAL 3 DAYS 2 HOURS`, `INTERVAL '3' DAY`, `INTERVAL -'1' YEAR`, string form `INTERVAL '1 day 2 hours'`.
  Units: NANOSECOND(S), MICROSECOND(S), MILLISECOND(S), SECOND(S), MINUTE(S), HOUR(S), DAY(S), WEEK(S), MONTH(S), YEAR(S).
  Results are ANSI types: YearMonthIntervalType or DayTimeIntervalType (3.2+); mixing YM and DT units
  (`INTERVAL 1 MONTH 1 HOUR`) -> error (legacy.interval.enabled restores CalendarInterval). Only one from-to unit
  pair allowed. `INTERVAL '1'` without unit -> error (3.1+). `+interval '1 day'` ok; unary +/- on date/ts/binary/
  map/array/struct -> DATATYPE_MISMATCH.

---------------------------------------------------------------------------------------------------
## 2. Statements & query syntax ([P], docs/sql-ref-syntax*.md)

### 2.1 Statement inventory (labels in `statement` rule)
- DDL: CREATE/DROP/ALTER NAMESPACE|DATABASE|SCHEMA (props, location, comment); CREATE [OR REPLACE] [TEMPORARY]
  TABLE (USING provider | Hive `STORED AS` / `ROW FORMAT`), CREATE TABLE LIKE, REPLACE TABLE, CTAS/RTAS; ALTER TABLE
  ADD/DROP/RENAME/ALTER/CHANGE/REPLACE COLUMNS, SET/UNSET TBLPROPERTIES, SET SERDE, ADD/DROP/RENAME PARTITION,
  SET LOCATION, RECOVER PARTITIONS; DROP TABLE/VIEW [IF EXISTS] [PURGE]; CREATE [OR REPLACE] [GLOBAL] [TEMPORARY]
  VIEW [IF NOT EXISTS]; CREATE TEMPORARY VIEW ... USING; ALTER VIEW ... AS; CREATE/DROP [TEMPORARY] FUNCTION;
  CREATE/DROP INDEX (v2 only); COMMENT ON NAMESPACE/TABLE; TRUNCATE TABLE; MSCK REPAIR TABLE; REFRESH
  TABLE/FUNCTION/path; CACHE [LAZY] TABLE ... [AS query]; UNCACHE TABLE; CLEAR CACHE; ANALYZE TABLE(S).
  Column definitions support `NOT NULL`, `DEFAULT expr`, `GENERATED ALWAYS AS (expr)`, `COMMENT`; partition
  transforms (`years(c)`, `bucket(n,c)`, ...) and `PARTITIONED BY`, `CLUSTERED BY ... INTO n BUCKETS`, `SKEWED BY`.
- DML: INSERT INTO/OVERWRITE [TABLE] t [PARTITION(...) [IF NOT EXISTS]] [(cols) | BY NAME] query
  (BY NAME new in 3.5); `INSERT INTO t REPLACE WHERE cond query`; INSERT OVERWRITE [LOCAL] DIRECTORY;
  multi-insert `FROM src INSERT ... SELECT ... INSERT ... SELECT ...`; DELETE FROM; UPDATE ... SET; MERGE INTO ...
  USING ... ON ... WHEN MATCHED [AND c] THEN UPDATE/DELETE, WHEN NOT MATCHED [BY TARGET] THEN INSERT,
  WHEN NOT MATCHED BY SOURCE THEN UPDATE/DELETE (DELETE/UPDATE/MERGE need a v2 table supporting them);
  LOAD DATA [LOCAL] INPATH ... [OVERWRITE] INTO TABLE. 3.4+: INSERT with fewer columns than target fills
  DEFAULT / NULL for the rest.
- Aux: USE [NAMESPACE]; SET CATALOG; SET / SET k=v / RESET; SET TIME ZONE LOCAL|'tz'|interval; SHOW
  NAMESPACES/TABLES/TABLE EXTENDED/TBLPROPERTIES/COLUMNS/VIEWS/PARTITIONS/FUNCTIONS/CREATE TABLE [AS SERDE]/
  CURRENT NAMESPACE/CATALOGS; DESCRIBE NAMESPACE/TABLE/QUERY/FUNCTION [EXTENDED]; EXPLAIN [LOGICAL|FORMATTED|
  EXTENDED|CODEGEN|COST]; ADD/LIST FILE/JAR/ARCHIVE.
- Table-valued functions ([FR] TableFunctionRegistry): `range`, `explode`, `explode_outer`, `inline`, `inline_outer`,
  `json_tuple`, `posexplode`, `posexplode_outer`, `stack`, `sql_keywords`. TVF args may be `TABLE t`/`TABLE(query)`
  and named (`k => TABLE t`). File query: ``SELECT * FROM parquet.`/path` ``.

### 2.2 Query structure ([P] query/queryTerm/querySpecification/queryOrganization)
- `query := [WITH cte, ...] queryTerm queryOrganization`.
- CTE: `WITH name [(col aliases)] [AS] (query)`; **no RECURSIVE** keyword/recursive CTEs in 3.5. Nested name clash
  -> error by default (ctePrecedencePolicy=EXCEPTION).
- queryPrimary: `SELECT ...`, Hive `FROM t SELECT ...` (FROM-first, multiple bodies), `TABLE t`, `VALUES ...`,
  `( query )`. Bare `FROM t` without SELECT is invalid (3.0+).
- querySpecification order: `SELECT [hints] [ALL|DISTINCT] namedExpr, ...` (or TRANSFORM/MAP/REDUCE)
  `FROM ... [LATERAL VIEW ...]* [WHERE] [GROUP BY] [HAVING] [WINDOW w AS (...)]`.
- queryOrganization (fixed order): `ORDER BY` | `CLUSTER BY` | `DISTRIBUTE BY` | `SORT BY`, then `WINDOW`, then
  `LIMIT (ALL | expr)`, then `OFFSET expr` (OFFSET since 3.4). No `FETCH FIRST`, no `TOP`.
  ORDER BY combined with CLUSTER/DISTRIBUTE/SORT BY is rejected (COMBINATION_QUERY_RESULT_CLAUSES).
  CLUSTER BY x = DISTRIBUTE BY x SORT BY x. SORT BY = per-partition sort only.
- NOT supported in 3.5: `QUALIFY`, `SELECT * EXCEPT/REPLACE(...)` (star is only `*` or `qualifiedName.*`),
  `RECURSIVE` CTEs, `::` casts, `FETCH`, `TOP`, collations (`COLLATE` is only a reserved keyword), pipe syntax.
- SUPPORTED (verified): `GROUP BY ALL` and `ORDER BY ALL` (analysis/ResolveReferencesInAggregate.scala,
  ResolveReferencesInSort.scala; [GOLD] group-by-all, order-by-all): ALL is recognised only when it is the single
  grouping/order item AND does not resolve to a real column named `all` (a real column wins). GROUP BY ALL =
  all SELECT items that contain no aggregate; error UNRESOLVED_ALL_IN_GROUP_BY if an item mixes columns with
  aggregates (`id + count(*)`); if all items are aggregates -> global aggregate (one row even on empty input).
  ORDER BY ALL [ASC|DESC] [NULLS FIRST|LAST] sorts by every SELECT column left->right; only for global ORDER BY
  (not in window `ORDER BY all`).
- Lateral column alias (3.4+): later SELECT items / aggregates can reference earlier aliases; not in GROUP BY
  (UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY); ambiguity -> AMBIGUOUS_LATERAL_COLUMN_ALIAS.
- Column resolution in ORDER BY (ResolveReferencesInSort): (1) child output, (2) parameterless functions like
  `current_date`, (3) aggregate child (allows ORDER BY min(a) / grouping exprs), (4) missing attributes from below
  (ORDER BY column not in SELECT), (5) ORDER BY ALL, (6) outer refs. Columns named like `current_date` shadow the
  function ([GOLD] date.sql: view with column `current_date` -> typeof int).
- GROUP BY alias & ordinal: `GROUP BY 1` (position, 1-based; out of range GROUP_BY_POS_OUT_OF_RANGE; `*` in
  select with ordinal -> STAR_GROUP_BY_POS); aliases resolved only if aggregate list fully resolved.
- Regex columns: with quotedRegexColumnNames=true, ``SELECT `(a|b)?+.+` FROM t`` selects matching columns.

### 2.3 Grouping analytics ([P] aggregationClause, docs/sql-ref-syntax-qry-select-groupby.md)
- `GROUP BY a, b WITH ROLLUP|CUBE`, `GROUP BY a, b GROUPING SETS ((a),(b))` (Hive style), and ANSI style
  `GROUP BY ROLLUP(a,b)`, `CUBE(...)`, `GROUPING SETS(...)`, mixed and nested; multiple analytics in one GROUP BY
  form a cross product. ROLLUP of N elements -> N+1 sets; CUBE -> 2^N sets; `()` = global.
- Hive form: extra GROUP BY exprs not in the GROUPING SETS are included and always NULL.
- `grouping(col)` -> 1/0 (TINYINT), `grouping_id(...)` -> BIGINT bit vector (since 3.1). 3.3.1+: grouping__id
  computed over user group-by exprs + grouping-set columns (legacy.groupingIdWithAppendedUserGroupBy).
- Aggregate FILTER: `agg(...) FILTER (WHERE cond)`; DISTINCT inside aggregates; `count(*)`, `count(DISTINCT a, b)`.
- Max grouping sets size check -> GROUPING_SIZE_LIMIT_EXCEEDED.

### 2.4 FROM-clause features ([P] relation, joinType, sample, pivot/unpivot, lateralView)
- Joins: `[INNER] JOIN`, `CROSS JOIN`, `LEFT [OUTER]`, `RIGHT [OUTER]`, `FULL [OUTER]`, `[LEFT] SEMI`, `[LEFT] ANTI`,
  `NATURAL <type> JOIN`, `ON cond` or `USING (cols)`; comma joins; implicit cross joins allowed.
  `LATERAL (subquery)` and `JOIN LATERAL` (lateral subqueries, 3.2+; OUTER subquery cannot correlate ->
  INVALID_LATERAL_JOIN_TYPE). USING/NATURAL: coalesced key columns appear first.
- `LATERAL VIEW [OUTER] gen(args) tblAlias [AS col1, ...]` (multiple allowed); OUTER emits a NULL row when the
  generator produces none.
- PIVOT: `PIVOT (agg [AS a], ... FOR col | (c1,c2) IN (v [AS alias], ...))`; values must be literals
  (NON_LITERAL_PIVOT_VALUES), type-compatible (PIVOT_VALUE_DATA_TYPE_MISMATCH). Implicit group-by = all columns
  not used in aggregates/pivot column.
- UNPIVOT (3.4+): `UNPIVOT [INCLUDE|EXCLUDE NULLS] (valCol FOR nameCol IN (c1 [AS a], ...))` and multi-value form
  `((v1, v2) FOR name IN ((c1, c2) AS x, ...))`; default EXCLUDE NULLS; value columns need least common type
  (UNPIVOT_VALUE_DATA_TYPE_MISMATCH).
- TABLESAMPLE: `(x PERCENT)`, `(n ROWS)`, `(BUCKET x OUT OF y [ON col|rand()])`, `(bytes e.g. 100M)`,
  optional `REPEATABLE(seed)`. ROWS is a LIMIT. Negative percentage parsed then rejected.
- Time travel: `t VERSION AS OF v` / `TIMESTAMP AS OF expr` (FOR SYSTEM_VERSION/SYSTEM_TIME also accepted) — v2 sources only.
- Inline table: `VALUES (1,'a'), (2,'b') [AS] t(c1,c2)`; default column names `col1, col2, ...`; rows must have
  equal arity; column types = wider common type; values must be foldable (INVALID_INLINE_TABLE.*). `VALUES` can be
  a top-level query.

### 2.5 Set operators (docs/sql-ref-syntax-qry-select-setops.md)
- `UNION [ALL|DISTINCT]`, `INTERSECT [ALL|DISTINCT]`, `EXCEPT [ALL|DISTINCT]`, `MINUS [ALL|DISTINCT]` (= EXCEPT).
  Default (no quantifier) = DISTINCT. INTERSECT has higher precedence than UNION/EXCEPT (legacy flag -> left to right).
- Rows compared null-safely (NULL equals NULL). Arity mismatch -> NUM_COLUMNS_MISMATCH; types widened per
  column (non-ANSI: int ∪ string -> string; INCOMPATIBLE_COLUMN_TYPE if impossible). Names come from first input.
  EXCEPT ALL / INTERSECT ALL keep multiplicities (implemented via replicate rows).

### 2.6 Windows ([P] windowSpec/windowFrame)
- `OVER (PARTITION|DISTRIBUTE BY ... ORDER|SORT BY ... frame)`, `OVER (CLUSTER BY ...)`, named `WINDOW w AS (...)`,
  `OVER w`. Frames: `ROWS|RANGE [BETWEEN] bound [AND bound]`; bounds `UNBOUNDED PRECEDING|FOLLOWING`, `CURRENT ROW`,
  `expr PRECEDING|FOLLOWING`. No `GROUPS` frames, no `EXCLUDE`.
- Default frame: with ORDER BY -> `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`; without ORDER BY -> whole
  partition (`ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`). Ranking functions force their own frame
  ([SCHEMA]: lag(b) = `ROWS BETWEEN -1 FOLLOWING AND -1 FOLLOWING`, lead = `1 FOLLOWING AND 1 FOLLOWING`, ntile /
  percent_rank / row_number / rank = `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, cume_dist & nth_value keep
  `RANGE ... CURRENT ROW`).
- RANGE with value offsets requires exactly one ORDER BY expression of numeric/date/timestamp/interval type
  (DATATYPE_MISMATCH.RANGE_FRAME_*). Default ordering inside OVER: ASC NULLS FIRST.
- `IGNORE NULLS` / `RESPECT NULLS` after the call: `lag(x) IGNORE NULLS OVER (...)`.

### 2.7 Hints ([P] hint; plans/logical/hints.scala; analysis/ResolveHints.scala)
- `SELECT /*+ HINT(args), HINT2 */ ...` (comma optional). Join: BROADCAST (aliases BROADCASTJOIN, MAPJOIN), MERGE
  (SHUFFLE_MERGE, MERGEJOIN), SHUFFLE_HASH, SHUFFLE_REPLICATE_NL. Partitioning: COALESCE(n), REPARTITION(n|cols),
  REPARTITION_BY_RANGE, REBALANCE (only with AQE). Unknown hints are ignored with a warning.

### 2.8 TRANSFORM (script) — `SELECT TRANSFORM(cols) [ROW FORMAT ...] USING 'script' [AS (c type, ...)]`;
  also `MAP ... USING` / `REDUCE ... USING`. No input aliases (3.2+). Default field delim `\u0001` (no-serde mode).

### 2.9 Predicates ([P] predicate)
- `x [NOT] BETWEEN lo AND hi` (inclusive; = `x >= lo AND x <= hi`).
- `x [NOT] IN (list)`, `x [NOT] IN (subquery)`; `(a,b) IN ((1,2),...)` via row constructor.
- `[NOT] LIKE|ILIKE pattern [ESCAPE 'c']`; `LIKE|ILIKE ANY|SOME|ALL (p1, p2, ...)`; `[NOT] RLIKE|REGEXP regex`.
- `IS [NOT] NULL`, `IS [NOT] TRUE|FALSE|UNKNOWN`, `IS [NOT] DISTINCT FROM`.
- `EXISTS (subquery)`; scalar subqueries must return ≤1 row (SCALAR_SUBQUERY_TOO_MANY_ROWS) and 1 column.
- Special forms parsed specially: `CAST(x AS t)`, `TRY_CAST(x AS t)`, `EXTRACT(field FROM src)`,
  `SUBSTRING(s FROM p FOR l)` / `SUBSTR(s, p, l)`, `TRIM([BOTH|LEADING|TRAILING] [chars] FROM s)`,
  `OVERLAY(s PLACING r FROM p [FOR l])`, `POSITION(sub IN s)`, `FIRST(x [IGNORE NULLS])`, `LAST(...)`,
  `ANY_VALUE(...)`, `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)` and `PERCENTILE_DISC` (+FILTER, OVER),
  `STRUCT(a AS x, ...)`, `TIMESTAMPADD/DATEADD/DATE_ADD(unit, n, ts)`, `TIMESTAMPDIFF/DATEDIFF/DATE_DIFF(unit, a, b)`
  (unit is a bare keyword YEAR|QUARTER|MONTH|WEEK|DAY|DAYOFYEAR|HOUR|MINUTE|SECOND|MILLISECOND|MICROSECOND; a quoted
  unit -> INVALID_PARAMETER_VALUE.DATETIME_UNIT), `CURRENT_DATE`, `CURRENT_TIMESTAMP`, `CURRENT_USER`, `USER`
  (without parentheses), `CASE ... END`, lambdas `x -> e`, `(x, y) -> e`.
- Field / element access: `s.f`, `arr[i]` (0-based), `map[key]`, `s['f']` (string-literal key on struct = field).
- Named function arguments `f(a => 1)` are grammatical; only a few builtins accept them in 3.5 (e.g. `mask`,
  `count_min_sketch`, generator `explode` uses param name `collection`).

---------------------------------------------------------------------------------------------------
## 3. Data types (docs/sql-ref-datatypes.md, [P] dataType)

### 3.1 Names / aliases
- BOOLEAN; TINYINT|BYTE; SMALLINT|SHORT; INT|INTEGER; BIGINT|LONG; FLOAT|REAL; DOUBLE; DECIMAL|DEC|NUMERIC[(p[,s])]
  (bare DECIMAL = DECIMAL(10,0); DecimalType.USER_DEFAULT; SYSTEM_DEFAULT = (38,18)); STRING; CHAR|CHARACTER(n);
  VARCHAR(n); BINARY; DATE; TIMESTAMP (alias per spark.sql.timestampType), TIMESTAMP_LTZ, TIMESTAMP_NTZ; VOID;
  INTERVAL YEAR [TO MONTH] | INTERVAL MONTH; INTERVAL DAY|HOUR|MINUTE|SECOND [TO HOUR|MINUTE|SECOND];
  ARRAY<t>; MAP<k,v>; STRUCT<name[:] type [NOT NULL] [COMMENT '...'], ...> (`STRUCT<>` = empty struct).
  Bare `INTERVAL` type name maps to CalendarIntervalType (not storable in tables).
- No `DOUBLE PRECISION`, no `TIME`, `UUID`, `JSON`, `VARIANT` types in 3.5.
- Integral ranges: byte [-128,127], short [-32768,32767], int 32-bit, long 64-bit. FLOAT 4-byte, DOUBLE 8-byte.
- Decimal: max precision 38, max scale 38, negative scale disallowed by default.
- YearMonthInterval: year range [0..178956970]; stored as Int months. DayTimeInterval: days [0..106751991],
  microsecond precision, stored as Long micros. Interval columns are NOT supported in tables.
- TIMESTAMP_LTZ: instant (micros since epoch UTC), rendered in session TZ. TIMESTAMP_NTZ: wall-clock, no TZ.
  Range 0001-01-01 .. 9999-12-31, microsecond precision, Proleptic Gregorian calendar (3.0+).
- Casting interval to string: ANSI format `INTERVAL '3-1' YEAR TO MONTH`, `INTERVAL '3 00:00:01' DAY TO SECOND`;
  CalendarInterval -> `3 months 1 hours` style.

### 3.2 CHAR / VARCHAR (docs/sql-ref-datatypes.md; CharVarcharCodegenUtils.java)
- Allowed only in table schemas (and CAST, where they act as STRING). Elsewhere they are replaced by STRING.
- Write side: CHAR(n): shorter -> right-padded with spaces to n; longer -> trailing spaces trimmed down to n, if still
  > n -> EXCEED_LIMIT_LENGTH. VARCHAR(n): longer -> trailing spaces trimmed to n, else EXCEED_LIMIT_LENGTH; never padded.
- Read side: CHAR padded to n when readSideCharPadding=true (default).
- Comparison of CHAR columns pads the shorter side to the longer length (so 'a' = 'a  ' for CHAR).
- `length(char_col)` counts the padding (length includes trailing spaces).
- legacy.charVarcharAsString=true => plain STRING semantics.

### 3.3 Decimal arithmetic result types ([CONF] allowPrecisionLoss=true; expressions/arithmetic.scala;
    DecimalType.adjustPrecisionScale; analysis/DecimalPrecision.scala)
- Non-decimal operands are first widened: BYTE->DECIMAL(3,0), SHORT->(5,0), INT->(10,0), LONG->(20,0); literals
  INT/LONG use minimal precision for their value (pickMinimumPrecision). FLOAT/DOUBLE mixed with decimal -> DOUBLE.
- `+`/`-`: scale = max(s1,s2), precision = max(p1-s1, p2-s2) + scale + 1.
- `*`: precision = p1+p2+1, scale = s1+s2.
- `/`: scale = max(6, s1+p2+1), precision = p1-s1+s2 + scale.
- `%` and pmod: scale = max(s1,s2), precision = min(p1-s1, p2-s2) + scale.
- `div`: DECIMAL(max(p1-s1+s2,1), 0) internally, result cast to BIGINT.
- Union/coalesce/CASE of decimals ("wider"): scale = max(s1,s2), precision = max(s)+max(p1-s1,p2-s2) (bounded 38).
- adjustPrecisionScale when precision > 38 (allowPrecisionLoss=true): intDigits = p - s;
  scale = max(38 - intDigits, min(s, 6)); precision = 38. (So results keep ≥6 fractional digits if original scale ≥6.)
- allowPrecisionLoss=false: `+ - * %` just bounded to (min(p,38), min(s,38)); `/` uses
  intDig=min(38,p1-s1+s2), decDig=min(38,max(6,s1+p2+1)), if sum>38 then decDig -= (diff/2+1), intDig = 38-decDig.
- Overflow of decimal results: non-ANSI -> NULL; ANSI -> NUMERIC_VALUE_OUT_OF_RANGE. Rounding to result scale is
  HALF_UP. [GOLD decimalArithmeticOperations] `10.3 * 3.0` -> 30.90 decimal(6,2);
  `12345678901234567890.0 * 12345678901234567890.0` -> NULL decimal(38,2); `1e35BD / 0.1` -> NULL decimal(38,6).
- `/` on non-decimals ALWAYS yields DOUBLE (`5/2` = 2.5, `2L/2L` = 1.0); integer division is `div`.
- Sum result: integral -> BIGINT; DECIMAL(p,s) -> DECIMAL(min(38,p+10), s); float/double -> DOUBLE; intervals keep type.
  Avg result: DECIMAL(p,s) -> DECIMAL(min(38,p+4), min(38,s+4)); intervals -> interval; else DOUBLE
  (aggregate/Sum.scala, Average.scala).

### 3.4 Floating point special values (docs/sql-ref-datatypes.md)
- Strings `Inf`, `+Inf`, `Infinity`, `+Infinity`, `-Inf`, `-Infinity`, `NaN` (case-insensitive) cast to float/double.
- NaN = NaN is TRUE; NaN is greater than every other value incl. +Infinity (sorts last ascending); all NaNs group
  together; NaN is a normal join key. +Inf sorts below NaN; -Inf lowest. Inf*0 = NaN.
- -0.0 vs 0.0: equal in comparisons; normalized to 0.0 in grouping keys, window partition keys, join keys (3.0+),
  `hash(0.0) == hash(-0.0)` (3.2+), array_distinct/array_union treat them equal ([GOLD] -> `[0.0,NaN]`).
- `select -0.0` literal -> decimal 0.0 (decimal has no negative zero).

---------------------------------------------------------------------------------------------------
## 4. Casting (expressions/Cast.scala, ToStringBase.scala, UTF8String.java, docs/sql-ref-ansi-compliance.md)

### 4.1 Legal cast matrix (ANSI doc table; non-ANSI is a superset)
- ANSI disallows (but non-ANSI allows): Numeric<->Binary, Date<->Boolean, Timestamp<->Boolean, Date->Numeric
  (non-ANSI `CAST(date AS INT)` = NULL), plus Numeric->Date never allowed in either.
- Valid in ANSI: Numeric->{Numeric,String,Timestamp,Interval,Boolean}; String->everything scalar
  (Numeric/String/Date/Timestamp/TS_NTZ/Interval/Boolean/Binary); Date->{String,Date,Timestamp,TS_NTZ};
  Timestamp->{Numeric,String,Date,Timestamp,TS_NTZ}; TS_NTZ->{String,Date,Timestamp,TS_NTZ};
  Interval->{Numeric,String,Interval}; Boolean->{Numeric,String,Boolean}; Binary->{String,Binary};
  Array->Array, Map->Map, Struct->Struct (element-wise), and any complex -> String.
- `TRY_CAST(x AS t)`: like CAST but NULL instead of runtime error (all modes).

### 4.2 String -> numeric
- Integral (non-ANSI, `UTF8String.toLong/toInt` allowDecimal=true): trims leading/trailing whitespace AND ISO
  control chars; optional sign; digits; a '.' and following DIGITS are accepted and TRUNCATED
  (`'1.23'`->1, `'-4.56'`->-4, `'1.'`->1); any other char -> NULL (`'123.a'`, `'1e3'`, `'1中文'`, `''`);
  out of range -> NULL (no wrap) ([GOLD cast]).
- ANSI integral (`toIntExact` etc., allowDecimal=false): fraction NOT allowed -> CAST_INVALID_INPUT; overflow -> error.
- TINYINT/SMALLINT from string: parsed as int then range-checked (NULL non-ANSI if out of range).
- Double/Float from string: Java `Double.parseDouble` semantics after `toString` (so leading/trailing whitespace ok,
  `1d`/`1f` suffixes and hex float forms accepted by Java), else special literals (Inf/NaN variants) else NULL
  (ANSI: CAST_INVALID_INPUT).
- Decimal from string: `Decimal.fromString`; if it does not fit (p,s) -> NULL (`'123.45'` as decimal(4,2) -> NULL);
  rounding HALF_UP to target scale. ANSI -> NUMERIC_VALUE_OUT_OF_RANGE / CAST_INVALID_INPUT.

### 4.3 Numeric <-> numeric
- Non-ANSI: integral narrowing WRAPS (two's complement: `CAST(2147483648L AS INT)` = -2147483648); float/double ->
  integral truncates toward zero and saturates at type bounds (Scala `toInt`/`toLong`), NaN -> 0; decimal overflow ->
  NULL. ANSI: CAST_OVERFLOW for any out-of-range value.
- Numeric -> decimal rounds HALF_UP. Boolean -> numeric 1/0. Numeric -> boolean: non-zero = true.
- Timestamp -> numeric: seconds since epoch, `floorDiv(micros, 1e6)` for integral (so negative micro fractions floor),
  `micros/1e6` for double. Numeric -> timestamp: value seconds * 1e6 micros (overflow -> NULL non-ANSI /
  error ANSI); Inf/NaN double -> NULL ([GOLD]).
- Interval <-> numeric (3.3+): YM interval <-> integral months or years by end unit; DT interval -> number of end
  units (`cast(interval -'1 02:03:04.123' day to second as int)` = -93784); numeric -> interval multiplies by the
  end unit; decimal -> interval rounds half-up. Overflow -> CAST_OVERFLOW even non-ANSI.

### 4.4 String -> boolean / date / timestamp
- Boolean: trimAll + lowercase in {t,true,y,yes,1} -> true; {f,false,n,no,0} -> false; else NULL (ANSI error).
- Date (`SparkDateTimeUtils.stringToDate`): trimAll; `[+-]yyyy*` (4–7 digit year), `-[m]m`, `-[d]d`, then optional
  ` ` or `T` followed by anything (ignored). Invalid calendar dates -> NULL (`2020-02-30`). Formats with only year or
  year-month must consume whole input.
- Timestamp: `[+-]yyyy*[-[m]m[-[d]d]]`, then ` ` or `T`, `[h]h:[m]m:[s]s.[fraction up to 6 used][zone_id]`, or time-only
  `[T][h]h:[m]m:[s]s...` (date = current date). Zone ids: `Z`, `UTC`, `+hh:mm`, `GMT+h`, region ids, etc.
  Unparseable -> NULL (ANSI: CAST_INVALID_INPUT).
- String -> TIMESTAMP_NTZ ignores/doesn't accept zone semantics (literal with zone under NTZ default -> LTZ literal).
- Special values `epoch/now/today/yesterday/tomorrow` only for foldable strings.

### 4.5 To string
- Double/float -> Java `Double.toString`/`Float.toString` (`1.0E10`, `1.0E-5`, `Infinity`, `NaN`).
- Decimal -> `BigDecimal.toString` (may use scientific notation for tiny values) when non-ANSI; ANSI uses
  `toPlainString`.
- Date -> `yyyy-MM-dd`; Timestamp -> `yyyy-MM-dd HH:mm:ss[.fraction without trailing zeros]` in session TZ.
- Binary -> raw bytes interpreted as UTF-8 (not hex). Complex types (ToStringBase.scala): arrays `[1, 2, null]`
  (", " separator), structs `{1, a}` (values only, no field names), maps `{k1 -> v1, k2 -> null}`; NULL elements
  rendered `null` (3.1+; legacy.castComplexTypesToString: `[]` for struct/map and empty string for null).
  (Note: `show()`/JSON rendering differ from CAST; e.g. golden outputs print `[1,2]`/`{"a":1}` via Hive-style result
  formatting, not CAST.)
- Boolean -> `true`/`false`.

### 4.6 Store assignment (INSERT) — default ANSI policy
- Allowed: numeric->numeric (overflow -> CAST_OVERFLOW_IN_TABLE_INSERT), anything->string, date/ts/ntz among
  themselves, boolean->boolean, binary->binary, complex types recursively. Disallowed (AnalysisException
  INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST): string->numeric/date/bool, numeric->boolean/date, etc.
- LEGACY policy: any valid Cast (Hive-like); STRICT: no possible precision loss (e.g. double->int, decimal->double banned).

---------------------------------------------------------------------------------------------------
## 5. Implicit type coercion

### 5.1 Non-ANSI (default) — analysis/TypeCoercion.scala
- Rule list includes: InConversion, PromoteStrings, DecimalPrecision, BooleanEquality, FunctionArgumentConversion,
  ConcatCoercion, MapZipWithCoercion, EltCoercion, CaseWhenCoercion, IfCoercion, StackCoercion, Division,
  IntegralDivision, ImplicitTypeCasts, DateTimeOperations, WindowFrameCoercion, StringLiteralCoercion,
  WidenSetOperationTypes.
- Tightest common type: equal types; NullType -> other; integral vs decimal if decimal wide enough; numerics by
  precedence byte < short < int < long < float < double (decimal handled by DecimalPrecision); datetime:
  date + timestamp -> timestamp (NTZ/LTZ -> wider); interval types merge fields.
- Wider type (used by CASE/IF/COALESCE/NVL/GREATEST/LEAST/array()/map()/UNION/IN): tightest, else decimal widening,
  else **string promotion**: string with any atomic type except BINARY/BOOLEAN -> STRING. So `coalesce(1,'a')`,
  `CASE WHEN c THEN 1 ELSE 'x' END`, `SELECT 1 UNION SELECT 'a'` are STRING.
- Binary comparison (`=`, `<`, `<=>` ...) `findCommonTypeForBinaryComparison`: string vs date -> DATE; string vs
  timestamp -> TIMESTAMP; date vs timestamp -> TIMESTAMP; string vs DECIMAL -> DOUBLE; string vs other atomic
  (int, bigint, double, boolean, binary...) -> the OTHER type (string is cast); string vs interval -> no coercion.
  => `'1.5' = 1` casts '1.5' to INT -> 1 -> TRUE; `'abc' = 1` -> NULL; `'true' = true` -> TRUE.
- IN list uses WIDER common type (string promotion!) unlike `=`: `1 IN ('1.0')` compares strings `'1'` vs `'1.0'`
  -> FALSE, whereas `1 = '1.0'` -> TRUE. IN-subquery uses findWiderTypeForTwo per column.
- Arithmetic with a STRING operand: string cast to DOUBLE (`'1' + 1` = 2.0 DOUBLE; `abs('-2.19')` -> DOUBLE).
  Date/timestamp +/- string -> error (DATATYPE_MISMATCH), not coerced.
- `sum/avg` of string -> cast to DOUBLE.
- Functions with `ImplicitCastInputTypes` cast arguments to expected types (e.g. `date_add('2011-11-11', 1)`
  string -> date; `left('abcd','2')`).

### 5.2 ANSI coercion (docs/sql-ref-ansi-compliance.md "Type coercion"; analysis/AnsiTypeCoercion.scala)
- Type precedence lists: Byte->Short->Int->Long->Decimal->Float*->Double; Date->Timestamp_NTZ->Timestamp;
  String -> Long/Double/Date/Timestamp_NTZ/Timestamp/Boolean/Binary (string is not promoted to byte/short/int/
  decimal/float); complex recursive; NULL -> any type. (*Float skipped for least-common-type: int/long/decimal with
  float -> DOUBLE.)
- Examples (doc): `coalesce(1Y,1L,NULL)` BIGINT; `coalesce(1, DATE'2020-01-01')` error; `coalesce(1,1F)` DOUBLE;
  `coalesce(1BD,1F)` DOUBLE; `coalesce(1,'2147483648')` BIGINT; `coalesce(1.0,'2147483648')` DOUBLE;
  `coalesce(DATE'2021-01-01','2022-01-01')` DATE.
- Function calls follow store-assignment-like rules: `concat('total: ', 1)` ok (int->string); `ceil('0.1')`
  allowed only for string LITERAL; non-literal string column into numeric/date function -> DATATYPE_MISMATCH.

---------------------------------------------------------------------------------------------------
## 6. Overflow, division by zero, ANSI-sensitive behaviour

- Integral `+ - *` and `abs`, unary minus: non-ANSI wraps (Java semantics: `2147483647 + 1` = -2147483648,
  `abs(-2147483648)` = -2147483648); ANSI -> ARITHMETIC_OVERFLOW (hint try_add etc.).
- Float/double: IEEE (Inf/NaN), never errors.
- Decimal overflow: NULL (non-ANSI) / NUMERIC_VALUE_OUT_OF_RANGE (ANSI). sum(decimal) overflow -> NULL non-ANSI.
- Division by zero: `/`, `div`, `%`, `mod`, `pmod` -> NULL non-ANSI ([GOLD] `5/0`, `5 div 0`, `mod(7,0)`,
  `pmod(7,0)`, decimal `a % 0` all NULL); ANSI -> DIVIDE_BY_ZERO (intervals: INTERVAL_DIVIDED_BY_ZERO).
- `%` result sign follows dividend (Java); `pmod` returns non-negative for positive divisor (`pmod(-7,3)`=2,
  `pmod(-7,2)`=1).
- Array index: `arr[i]` 0-based, out of range NULL (ANSI: INVALID_ARRAY_INDEX); `element_at(arr,i)` 1-based,
  negative from end, out of range NULL (ANSI: INVALID_ARRAY_INDEX_IN_ELEMENT_AT), i=0 ALWAYS error
  INVALID_INDEX_OF_ZERO. Map lookup of missing key returns NULL in both modes (3.4+).
- `elt(n, ...)`: n out of range (incl. 0, negative) -> NULL non-ANSI; ANSI error.
- `size(NULL)` -> -1 non-ANSI default, NULL in ANSI.
- Datetime parsing functions (to_date/to_timestamp/unix_timestamp/to_unix_timestamp): invalid input -> NULL
  non-ANSI, error ANSI (CANNOT_PARSE_TIMESTAMP); invalid PATTERN always errors (3.1+).
- make_date/make_timestamp/make_interval: NULL on invalid fields non-ANSI; error ANSI. `make_timestamp(..., 60)` ->
  next minute (sec=60 allowed only with zero fraction: `60.007` -> NULL / INVALID_FRACTION_OF_SECOND).
- `next_day(d, 'xx')` -> NULL non-ANSI; ANSI throws IllegalArgumentException (no dedicated error class in 3.5).
- `parse_url` invalid url -> NULL non-ANSI; ANSI error.
- Casts: see §4. `round` on integral with negative scale wraps on overflow non-ANSI ([GOLD] `round(127y,-1)` = -126,
  `round(2147483647,-1)` = -2147483646), ANSI error.
- try_* family (always NULL instead of error, in any mode): try_cast, try_add, try_subtract, try_multiply,
  try_divide, try_sum, try_avg, try_element_at, try_to_timestamp, try_to_binary, try_to_number, try_aes_decrypt.
  try_divide always floating division (`try_divide(1,0)` NULL; supports `interval / number`).

---------------------------------------------------------------------------------------------------
## 7. NULL semantics (docs/sql-ref-null-semantics.md)

- Comparison operators return NULL if either side is NULL; `<=>` (EqualNullSafe) returns TRUE for NULL<=>NULL,
  FALSE if one side NULL. `equal_null(a,b)` == `a <=> b`. `IS [NOT] DISTINCT FROM` = null-safe.
- Three-valued AND/OR: FALSE AND NULL = FALSE; TRUE OR NULL = TRUE; otherwise NULL propagates; NOT NULL = NULL.
- Most expressions are null-intolerant (NULL in -> NULL out). Null-aware: coalesce, nvl, nvl2, ifnull, nullif,
  isnull, isnotnull, `<=>`, CASE, IF, concat_ws (skips), array_join (skips/replace), greatest/least (skip nulls),
  count, collect_*, aggregates.
- Aggregates ignore NULL inputs; `count(*)` counts rows; `count(expr)` non-null; sum/avg/min/max of empty or
  all-NULL -> NULL; count -> 0. `count(DISTINCT a, b)` ignores rows where any arg is NULL.
- WHERE/HAVING/JOIN ON keep rows only when condition is TRUE.
- GROUP BY / DISTINCT / set operations treat NULLs as equal (one group). PARTITION BY likewise.
- ORDER BY default: ASC -> NULLS FIRST, DESC -> NULLS LAST (SortOrder.defaultNullOrdering). Override with
  NULLS FIRST|LAST.
- `x IN (..., NULL)`: TRUE if match, else NULL (not FALSE). `x NOT IN (subquery containing NULL)` -> NULL -> no rows.
  `NULL IN (empty)`: should be FALSE; legacy flag (default true in 3.5) may give NULL.
- EXISTS/NOT EXISTS never return NULL.
- `exists(arr, pred)`: TRUE if any TRUE; else NULL if any NULL; else FALSE. `forall`: FALSE if any FALSE, else NULL if
  any NULL, else TRUE ([GOLD]/[SCHEMA] examples).
- `NULLIF(a,b)` = `CASE WHEN a = b THEN NULL ELSE a END`. `nvl2(a,b,c)` = b if a not null else c.
  `decode(x, s1, r1, ..., [def])` uses NULL-SAFE equality (`decode(null, 6,'Spark', NULL,'SQL')` = 'SQL').
- Untyped NULL literal has type VOID; it coerces to any type.

---------------------------------------------------------------------------------------------------
## 8. String semantics

- Strings are UTF-8 (`UTF8String`); comparison/sort is BINARY (byte-wise, case-sensitive); no collations in 3.5.
- `length`/`char_length`/`character_length` count Unicode code points (incl. trailing spaces); `octet_length` bytes;
  `bit_length` bits; for BINARY, length = bytes.
- Identifier case: case-insensitive resolution by default; string data always case-sensitive (`=`), use `ilike`,
  `lower()`/`upper()` for insensitive matching.

---------------------------------------------------------------------------------------------------
## 9. Built-in function inventory ([FR] `FunctionRegistry.expressions`, 3.5.10; groups = registry comments)
430 registered names (incl. operator names). `SHOW FUNCTIONS` also lists virtual operators `<>`, `!=`, `between`,
`case`, `||`. Aliases share a class (e.g. `ceil`/`ceiling`, `nvl`/`ifnull`, `std`/`stddev`/`stddev_samp`).
- misc non-aggregate: abs coalesce explode explode_outer greatest if inline inline_outer isnan ifnull isnull isnotnull
  least nanvl nullif nvl nvl2 posexplode posexplode_outer rand random randn stack when
- math: acos acosh asin asinh atan atan2 atanh bin bround cbrt ceil ceiling cos sec cosh conv degrees e exp expm1
  floor factorial hex hypot log log10 log1p log2 ln mod negative pi pmod positive pow power radians rint round
  shiftleft shiftright shiftrightunsigned sign signum sin csc sinh str_to_map sqrt tan cot tanh width_bucket
  + - * / div % ; try_add try_divide try_subtract try_multiply try_element_at try_avg try_sum try_to_binary
  try_to_timestamp try_aes_decrypt
- aggregate: approx_count_distinct avg corr count count_if covar_pop covar_samp first first_value any_value kurtosis
  last last_value max max_by mean min min_by percentile median skewness percentile_approx approx_percentile
  histogram_numeric std stddev stddev_pop stddev_samp sum variance var_pop var_samp collect_list array_agg
  collect_set count_min_sketch every bool_and any some bool_or regr_count regr_avgx regr_avgy regr_r2 regr_sxx
  regr_sxy regr_syy regr_slope regr_intercept mode hll_sketch_agg hll_union_agg
  (+ grammar-only: percentile_cont / percentile_disc ... WITHIN GROUP)
- string: ascii char chr contains startswith endswith base64 bit_length char_length character_length concat_ws
  decode elt encode find_in_set format_number format_string to_number try_to_number to_char to_varchar
  get_json_object initcap instr lcase length len levenshtein luhn_check like ilike lower octet_length locate lpad
  ltrim json_tuple position printf regexp_extract regexp_extract_all regexp_replace repeat replace overlay rlike
  regexp_like regexp rpad rtrim sentences soundex space split split_part substr substring left right
  substring_index translate trim btrim ucase unbase64 unhex upper xpath xpath_boolean xpath_double xpath_number
  xpath_float xpath_int xpath_long xpath_short xpath_string regexp_count regexp_substr regexp_instr
- url: url_encode url_decode parse_url
- datetime: add_months current_date curdate current_timestamp current_timezone localtimestamp datediff date_diff
  date_add dateadd date_format date_sub day dayofyear dayofmonth from_unixtime from_utc_timestamp hour last_day
  minute month months_between next_day now quarter second to_timestamp to_date to_binary to_unix_timestamp
  to_utc_timestamp to_timestamp_ntz to_timestamp_ltz trunc date_trunc unix_timestamp dayofweek weekday weekofyear
  year window session_window window_time make_date make_timestamp make_timestamp_ntz make_timestamp_ltz
  make_interval make_dt_interval make_ym_interval extract date_part datepart date_from_unix_date unix_date
  timestamp_seconds timestamp_millis timestamp_micros unix_seconds unix_millis unix_micros convert_timezone
- collection: array array_contains arrays_overlap array_insert array_intersect array_join array_position array_size
  array_sort array_except array_union array_compact map named_struct element_at map_contains_key map_from_arrays
  map_keys map_values map_entries map_from_entries map_concat size slice cardinality arrays_zip sort_array shuffle
  array_min array_max array_append reverse concat flatten sequence array_repeat array_remove array_prepend
  array_distinct transform map_filter filter exists forall aggregate reduce transform_values transform_keys
  map_zip_with zip_with get
- misc: assert_true raise_error crc32 md5 uuid hash xxhash64 sha sha1 sha2 aes_encrypt aes_decrypt
  spark_partition_id input_file_name input_file_block_start input_file_block_length monotonically_increasing_id
  current_database current_schema current_catalog current_user user reflect java_method version typeof equal_null
  hll_sketch_estimate hll_union
- grouping sets: grouping grouping_id
- window: lead lag row_number cume_dist nth_value ntile rank dense_rank percent_rank
- predicates/operators: and in not or <=> = == > >= < <= ! & ~ | ^ bit_count bit_and bit_or bit_xor bit_get getbit
- bitmap: bitmap_bucket_number bitmap_bit_position bitmap_construct_agg bitmap_count bitmap_or_agg
- json: to_json from_json schema_of_json json_array_length json_object_keys
- cast aliases: cast boolean tinyint smallint int bigint float double decimal date timestamp binary string
  (function-style casts, e.g. `int('1')`; `decimal(x)` -> DECIMAL(10,0))
- mask: mask ; csv: from_csv schema_of_csv to_csv
- Table-valued: range explode explode_outer inline inline_outer json_tuple posexplode posexplode_outer stack sql_keywords
- Added in 3.5.0 (ExpressionDescription `since`): array_prepend, bitmap_bit_position, bitmap_bucket_number,
  bitmap_construct_agg, bitmap_count, bitmap_or_agg, hll_sketch_agg, hll_sketch_estimate, hll_union, hll_union_agg,
  luhn_check, to_varchar, try_aes_decrypt.
- Added in 3.4.0: any_value, array_append, array_compact, array_insert, convert_timezone, curdate, date_diff,
  dateadd, datepart, equal_null, get, len, localtimestamp, make_timestamp_ltz, make_timestamp_ntz, mask, median,
  mode, reduce, regexp_count, regexp_instr, regexp_substr, regr_intercept/slope/sxx/sxy/syy, to_char,
  to_timestamp_ltz, to_timestamp_ntz, try_to_timestamp, url_decode, url_encode, window_time.
- NOT present in 3.5: collation functions, `try_reflect`, `nullifzero`/`zeroifnull`, `randstr`, `uniform`,
  `to_char(date, fmt)` (to_char is NUMBER-only in 3.5), `listagg`/`string_agg`, `try_parse_json`/variant functions,
  `array_agg ... ORDER BY`, `mode() WITHIN GROUP`.

---------------------------------------------------------------------------------------------------
## 10. Function semantics — details that matter for emulation
(return types from [SCHEMA]; behaviour from code/[GOLD]; non-ANSI default)

### 10.1 Conditional / null functions
- `if(c, a, b)`, `CASE`: result = wider common type of branches (non-ANSI string promotion: `if(c, 1, 'a')` STRING);
  condition NULL -> else branch. Simple CASE `CASE x WHEN v` uses `=` (NULL never matches).
- `coalesce(...)`: first non-null; type = wider common type; at least 1 arg. `nvl(a,b)`/`ifnull` = coalesce(a,b).
  `nvl2(a,b,c)`. `nullif(a,b)`. `nanvl(a,b)`: a unless NaN (DOUBLE result). `equal_null(a,b)` boolean never NULL.
- `greatest/least(...)`: ≥2 args, skip NULLs (NULL only if all NULL), same-type after coercion; NaN greatest.
- `decode(bin, charset)` (2 args) = charset decode; ≥3 args = Oracle-style DECODE with null-safe matching.
- `assert_true(c [, msg])` returns NULL or raises; `raise_error(msg)` -> NULL type, always throws.
- `typeof(x)` -> DDL type string (`int`, `array<int>`, `decimal(2,1)`, `void`).

### 10.2 Math
- `round(x, d=0)` HALF_UP; `bround` HALF_EVEN. Return type = input type for integral/float/double;
  DECIMAL(p,s): d>=0 -> DECIMAL(min(p-s+1+min(s,d),38), min(s,d)); d<0 -> DECIMAL(min(max(p-s+1, -d+1),38), 0).
  [SCHEMA] round(2.5,0) -> decimal(2,0) = 3; bround(2.5,0)=2; bround(25,-1)=20.
  Doubles/floats rounded via `BigDecimal.valueOf(double)` (decimal string repr of the double): `round(2.675, 2)`
  on DOUBLE gives 2.68 (not the binary-exact 2.67); NaN/Inf returned unchanged. FLOAT is widened to double first.
  `d` must be foldable INT. Integral negative d can overflow -> wraps (non-ANSI).
- `ceil/ceiling/floor(x)`: integral/double input -> BIGINT; DECIMAL(p,s) -> DECIMAL(p-s+1, 0) ([GOLD]
  `ceil(0.01)` decimal(1,0)). With scale arg `ceil(x, s)` -> DECIMAL (`ceil(3.1411,-3)` = 1000).
- `abs` same type; wraps at MIN_VALUE non-ANSI. `sign/signum` -> DOUBLE (-1.0/0.0/1.0), works on intervals.
- `exp, ln, log, log10, log2, log1p, sqrt, pow/power, cbrt, sin...` -> DOUBLE (StrictMath, 3.0+). `ln(0)`/`log` of
  non-positive -> NULL (Logarithm returns null for <= 0 input); `sqrt(-1)` -> NaN; `log(base, x)` two-arg form.
- `mod`/`%`: Java remainder sign; type per numeric widening / decimal rule. `pmod(a,b)` positive modulus
  (result can be negative if b negative). `div` -> BIGINT, truncates toward zero.
- `rand([seed])`/`random`, `randn`: per-partition seeded XORShift; `rand(null)` = `rand(0)`.
- `conv(num, from, to)`: STRING result; unsigned 64-bit semantics on overflow (`conv('-9223372036854775807', 36, 10)`
  -> 18446744073709551615 [GOLD]); negative to_base -> signed output.
- `hex(x)`: for integral -> uppercase hex of the long (two's complement for negatives); for string/binary -> hex of
  bytes. `unhex` -> BINARY (odd length left-padded with '0'; invalid -> NULL). `bin(x)` binary string of long.
- `width_bucket(v, min, max, n)` -> BIGINT; NULL for n<=0 or n=Long.MAX ([GOLD]).
- `factorial(n)` BIGINT, NULL outside [0,20]. `e()`, `pi()` DOUBLE.
- `shiftleft/shiftright/shiftrightunsigned(int|long, n)` type of first arg. `&`,`|`,`^`,`~` bitwise on integrals.
  `bit_count`, `bit_get/getbit(x,pos)` (pos out of range -> error).

### 10.3 String functions
- `concat(a, b, ...)`: NULL if ANY arg NULL; works on strings, binaries (all binary -> BINARY) and arrays (array
  concat; NULL array -> NULL). `||` is concat. `concat()` zero args -> empty string.
- `concat_ws(sep, ...)`: skips NULL args (and NULL elements of array<string> args, which are flattened); NULL sep ->
  NULL; requires ≥1 arg (`concat_ws()` -> WRONG_NUM_ARGS); `concat_ws('s')` -> ''.
- `substr/substring(s, pos[, len])` (also `FROM pos FOR len`): 1-based; pos=0 behaves like 1; negative pos counts from
  the end (`substr('Spark SQL', -3)` = 'SQL'); the window [start, start+len) is clipped to the string AFTER computing
  start, so `substr('abc', -5, 3)` = 'a' (start=-2, end=1). len<=0 -> ''. Default len = Int.MAX. Works on BINARY.
  (UTF8String.substringSQL)
- `left(s,n)`/`right(s,n)`: n<=0 -> ''; n>len -> whole string; NULL n -> NULL ([GOLD]).
- `instr(s, sub)` 1-based index, 0 if absent (empty sub -> 1). `locate(sub, s[, pos=1])`: pos<1 -> 0; NULL pos -> 0
  (Hive compat); NULL sub/s -> NULL. `position(sub IN s)` = locate.
- `lpad/rpad(s, len[, pad=' '])`: len<=0 -> ''; s longer than len -> truncated to len (rpad AND lpad keep the LEFT
  part: `lpad('hi',1,'??')`='h'); empty pad -> s truncated/unchanged (never padded). BINARY input (3.3+) -> BINARY
  with default pad 0x00; mixed string/binary args coerce (`lpad('abc',5,x'57')` = 'WWabc' string).
  Non-numeric len string -> NULL.
- `trim(s)`, `ltrim`, `rtrim`, `btrim`: default trims ONLY ASCII space 0x20 (not tabs/newlines). With a trim set,
  removes any of those chars from the end(s) (`TRIM(BOTH 'xyz' FROM 'yxTomxx')` = 'Tom'; [GOLD]). ARGUMENT ORDER
  TRAP: `btrim(str, trimStr)` is source-first (documented, `btrim('xyxtrimyyx','xy')`='trim'), but the 2-arg
  FUNCTION-CALL forms `trim(a, b)`, `ltrim(a, b)`, `rtrim(a, b)` bind to the auxiliary constructor
  `this(trimStr, srcStr)` (stringExpressions.scala StringTrim/StringTrimLeft/StringTrimRight) i.e. FIRST arg = chars to
  trim, SECOND = source (undocumented legacy Hive-2.3 order). Prefer `TRIM([BOTH|LEADING|TRAILING] chars FROM s)`.
- `split(str, regex[, limit=-1])`: Java regex (`String.split`) with limit<=0 => all splits and trailing empty strings
  KEPT (limit 0 is mapped to -1, unlike Java); limit>0 => at most `limit` elements, last holds the rest. Empty regex
  splits into characters and (3.4+) drops trailing empty string (`split('hello','')` = [h,e,l,l,o];
  `split('','')` = [""]). Leading empty strings are kept for matches at position 0 (Java behaviour).
- `split_part(str, delim, n)`: delimiter is LITERAL (not regex); 1-based; negative counts from end; out of range -> '';
  n=0 -> INVALID_INDEX_OF_ZERO; empty delim -> whole string for n=1/-1.
- `substring_index(s, delim, count)`: count>0 -> left of count-th delim; <0 -> right of |count|-th from right;
  count=0 or empty delim -> ''. Literal (case-sensitive) delimiter.
- `replace(s, search[, rep=''])`: literal, all occurrences; empty search -> s unchanged.
- `translate(s, from, to)`: char-wise mapping; chars in `from` without counterpart in `to` are deleted; first
  occurrence in `from` wins.
- `overlay(s PLACING r FROM pos [FOR len])`: len default = length(r).
- `repeat(s, n)`: n<=0 -> ''. `space(n)`: n<=0 -> ''. `reverse(s)` code-point reverse (also arrays).
- `initcap(s)`: lower-cases everything, upper-cases first letter after a SPACE (only ' ' is a word delimiter).
- `upper/lower/ucase/lcase`: ASCII fast path, otherwise Java `String.toUpperCase()/toLowerCase()` (Unicode-aware, e.g. ß -> SS).
- `ascii(s)`: code point of first char (`ascii('§')`=167), '' -> 0. `chr(n)`/`char(n)`: n<0 -> ''; uses n & 0xFF
  (`chr(256+65)`='A'); (n & 0xFF)==0 -> U+0000.
- `length(s)` chars; `len` alias (3.4). `octet_length`, `bit_length`.
- `format_number(x, d|fmt)`: Java DecimalFormat with Locale.US and default RoundingMode.HALF_EVEN, `#,###,###.##`
  grouping; d<0 -> NULL; d=0 -> no decimal point; string `fmt` = DecimalFormat pattern ('' -> default pattern).
- `format_string/printf(fmt, args...)`: Java `String.format` (Locale.US); argument index must start at `1$` (3.3+).
- `find_in_set(s, csv)`: 1-based; 0 if not found or s contains ','.
- `levenshtein(a, b[, threshold])` -> -1 if distance > threshold. `soundex`. `sentences(s[, lang, country])`.
- `elt(n, ...)` 1-based; out of range NULL (non-ANSI). `str_to_map(text, pairDelim=',', kvDelim=':')`: both delims
  are REGEXES; missing value -> NULL; duplicate keys -> mapKeyDedupPolicy (EXCEPTION).
- `base64(bin)`: since 3.5.2, output is CHUNKED into 76-char lines (`spark.sql.chunkBase64String.enabled=true`);
  `unbase64(str)` errors on malformed input (3.3+); `to_binary(str[, fmt])` fmt in hex (default)/utf-8/utf8/base64,
  errors on malformed (3.4+) => use `try_to_binary`. `encode(str, charset)`, `decode(bin, charset)`:
  charsets US-ASCII, ISO-8859-1, UTF-8, UTF-16BE, UTF-16LE, UTF-16.
- `contains/startswith/endswith(a, b)`: string or binary; NULL in -> NULL; empty needle -> true.
- `luhn_check(str)`: digits only (spaces fail), '' -> false.
- `mask(str[, upperChar='X', lowerChar='x', digitChar='n', otherChar=NULL])`: NULL replacement char = leave unchanged;
  supports named args.
- `to_number(str, fmt)` / `try_to_number` (3.3) and `to_char(num, fmt)`/`to_varchar` (3.4/3.5): format chars
  (case-insensitive) `0`/`9` digits, `.`/`D` decimal point (once), `,`/`G` grouping (needs digits both sides), `$`
  (once), `S`/`MI` sign at start or end (S prints '+' for positive, MI a space), `PR` angle brackets for negative at
  end. Result type DECIMAL(p,s) derived from the format (`to_number('454.2','000.0')` decimal(4,1)).
  to_number on mismatch -> error (INVALID_FORMAT / CANNOT_PARSE_DECIMAL); try_to_number -> NULL.
- `uuid()` 36-char random (non-deterministic). `md5`, `sha1`/`sha` -> lowercase hex STRING; `sha2(x, bits)` bits in
  {224,256,384,512,0(=256)}, other -> NULL. `crc32` -> BIGINT.
- `hash(...)` = Murmur3 x86_32, seed 42 -> INT; NULL args skipped (hash(NULL) = 42); `xxhash64` seed 42 -> BIGINT.
  Not allowed on MAP (DATATYPE_MISMATCH.HASH_MAP_TYPE) unless legacy flag.

### 10.4 Regex & LIKE (expressions/regexpExpressions.scala, util/StringUtils.escapeLikeRegex)
- All regex functions use `java.util.regex.Pattern` syntax (no POSIX classes beyond Java's; `\d` must be written
  `'\\d'` in a SQL literal because of string unescaping, or use `r'\d'`).
- `rlike/regexp/regexp_like(str, re)`: Matcher.find(0) — PARTIAL match (unanchored).
- `like`: whole-string match; `_` any one char, `%` any sequence (DOTALL: matches newlines); default escape `\`;
  `ESCAPE 'c'` (single char string literal, else INVALID_ESCAPE_CHAR). Escape must precede `_`, `%` or itself; escape
  before other char -> error; trailing escape -> error. `ilike` = like on lower-cased both sides.
  `LIKE ANY|SOME|ALL (p1, ...)`; `NOT LIKE ANY`.
- `regexp_extract(str, re[, idx=1])`: first match; group idx; no match -> '' (empty string, not NULL); group that did
  not participate -> ''; idx < 0 or > groupCount -> error INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX; idx 0 = whole
  match. `regexp_extract_all(str, re[, idx=1])` -> array of all matches' group.
- `regexp_replace(str, re, rep[, pos=1])`: Java `Matcher.replaceAll` semantics for `rep` (`$1` group refs, `\` escapes);
  pos is 1-based start of search.
- `regexp_count` (INT), `regexp_substr` (first match or NULL), `regexp_instr` (1-based start or 0).
- Invalid regex -> error INVALID_PARAMETER_VALUE.PATTERN. NULL pattern -> NULL.

### 10.5 Date/time functions (expressions/datetimeExpressions.scala; docs/sql-ref-datetime-pattern.md)
- Patterns: java.time DateTimeFormatter-based (CORRECTED parser) with Spark checks. Letters: G y D M/L d Q/q E F a h K
  k H m s S V z O X x Z, `'` escape, `''` quote, `[ ]` optional. Forbidden: week-based `Y W w u e c` and `A B n N p`
  (error); `E F q Q` are format-only (not for parsing). >6 `S` digits parse with truncation; for parsing the number of
  S is the MAX fraction length. `yy` parses to 2000-2099. Text width: <4 short, 4 full, 5+ invalid for some.
  Incompatible-with-legacy cases -> INCONSISTENT_BEHAVIOR_CROSS_VERSION (default timeParserPolicy=EXCEPTION).
  Missing fields default: year 1970, month 1, day 1 (`to_date('16','dd')` = 1970-01-16; `to_date('02-29','MM-dd')`
  -> NULL since 1970 not leap).
- `to_date(str[, fmt])` -> DATE; without fmt uses CAST rules; with fmt parses then truncates. `to_timestamp(str[, fmt])`
  -> type per spark.sql.timestampType; numeric arg = seconds since epoch (`to_timestamp(1)`).
  `to_timestamp_ntz`, `to_timestamp_ltz`. `try_to_timestamp` never errors.
- `unix_timestamp([ts|str[, fmt='yyyy-MM-dd HH:mm:ss']])` -> BIGINT seconds; fmt ignored for date/timestamp input;
  `to_unix_timestamp(x[, fmt])` same but requires arg. `from_unixtime(sec[, fmt='yyyy-MM-dd HH:mm:ss'])` -> STRING in
  session TZ.
- `date_format(ts|date|str, fmt)` -> STRING (session TZ).
- `current_date()`, `current_timestamp()`/`now()`, `localtimestamp()` (NTZ), `curdate()` (3.4): evaluated once per
  query (all calls same value); `current_date`, `current_timestamp`, `current_user`, `user` usable without `()`.
  `current_timezone()`.
- `date_add(d, n)` / `date_sub(d, n)`: n must be INT/SMALLINT/TINYINT (BIGINT, decimal, double -> DATATYPE_MISMATCH);
  string LITERAL n is cast (`'1'` ok, `'1.2'` -> SECOND_FUNCTION_ARGUMENT_NOT_INTEGER), non-literal string column ->
  error; timestamp input is truncated to date; result DATE. `date + int`, `int + date`, `date - int` work like date_add.
- 3-arg `dateadd/date_add/timestampadd(UNIT, n, ts)` -> TIMESTAMP (date input -> ts at 00:00); `datediff/date_diff/
  timestampdiff(UNIT, start, end)` -> BIGINT, counts whole units between (end - start). UNIT must be a bare keyword.
- `datediff(end, start)` 2-arg -> INT days (end - start), timestamps truncated to dates.
- `date - date` -> INTERVAL DAY; `ts - ts`, `date - ts` -> INTERVAL DAY TO SECOND; `date ± day-time interval` ->
  TIMESTAMP (3.2+); `date ± year-month interval` -> DATE; `ts ± interval` -> TIMESTAMP. String operands are
  asymmetric, as observed in [GOLD date.sql]: `'2001-10-01' - date'2001-09-28'` -> INTERVAL DAY (3 days) but
  `date'2001-10-01' - '2001-09-28'` and `date + '1'` -> DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE; `ts + '1'` ->
  BINARY_OP_DIFF_TYPES; `ts - '...'` error.
- `add_months(d, n)` -> DATE; uses LocalDate.plusMonths: end-of-month CLAMPS (`add_months('2016-08-31',1)` =
  2016-09-30) but does NOT snap to last day when input is last day (`add_months('2019-02-28',1)` = 2019-03-28) (3.0+).
- `months_between(t1, t2[, roundOff=true])` -> DOUBLE: if same day-of-month or both last-day-of-month -> integer
  months (time ignored); else months + (dayDiff*86400 + secDiff)/ (31*86400); roundOff -> `Math.round(x*1e8)/1e8`
  (half-up toward +inf). Dates converted using session TZ.
- `last_day(d)` DATE. `next_day(d, dow)` first date STRICTLY after d; dow accepts 2-letter, 3-letter, full names
  case-insensitive (`'TU'`, `'Mon'`, `'monday'`); invalid -> NULL (ANSI error).
- `trunc(date, fmt)` -> DATE: fmt YEAR|YYYY|YY, QUARTER, MONTH|MM|MON, WEEK (Monday); other (incl. 'DD') -> NULL.
  `date_trunc(fmt, ts)` -> TIMESTAMP: also DAY|DD, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND. Invalid -> NULL.
  Note argument order differs (trunc(date, fmt) vs date_trunc(fmt, ts)).
- `from_utc_timestamp(ts, tz)`: treat ts as UTC wall time, render in tz; `to_utc_timestamp(ts, tz)` inverse. Invalid
  tz -> error (3.0+). `convert_timezone([srcTz,] tgtTz, ts_ntz)` -> TIMESTAMP_NTZ (src default = session TZ).
- Field extractors -> INT: year, quarter, month, day/dayofmonth, dayofyear, hour, minute, second, weekofyear (ISO:
  Monday start, week 1 has >3 days), dayofweek (1=Sunday..7=Saturday), weekday (0=Monday..6=Sunday).
  `extract(field FROM src)`/`date_part('field', src)`/`datepart`: fields YEAR(S)/Y/YR(S), YEAROFWEEK, QUARTER/QTR,
  MONTH(S)/MON(S), WEEK(S)/W, DAY(S)/D, DAYOFWEEK/DOW (1=Sunday), DAYOFWEEK_ISO/DOW_ISO (1=Monday), DOY, HOUR(S)/H/HR,
  MINUTE(S)/M/MIN, SECOND(S)/S/SEC (-> DECIMAL(8,6) incl. fraction); also interval fields.
- `make_date(y,m,d)`, `make_timestamp(y,mo,d,h,mi,sec[,tz])` (sec DECIMAL(16,6); 60 -> next minute), `make_interval
  (years, months, weeks, days, hours, mins, secs)` -> CalendarInterval, `make_dt_interval(days,hours,mins,secs)`,
  `make_ym_interval(years, months)`.
- `timestamp_seconds(x)` (fractional ok; decimal with >6 fraction digits -> ArithmeticException 'Rounding necessary'),
  `timestamp_millis`, `timestamp_micros`, `unix_seconds/millis/micros(ts)` (floor), `unix_date(d)`, `date_from_unix_date(n)`.
- `window(ts, dur[, slide[, start]])`, `session_window(ts, gap)`, `window_time(window)` for time bucketing.

### 10.6 Collection functions
- `array(...)` element type = wider type; `array()` -> array<void> (3.0+). `map(k1,v1,...)`; NULL key -> NULL_MAP_KEY;
  duplicate keys -> DUPLICATED_MAP_KEY (mapKeyDedupPolicy=EXCEPTION; LAST_WIN keeps last). Map keys cannot be MAP.
  `named_struct('a', 1, ...)` (names must be foldable strings), `struct(a, b AS x)` (field names from column names,
  else col1, col2...).
- `size/cardinality(x)`: -1 for NULL (default), NULL with ANSI or sizeOfNull=false. `array_size(arr)` -> NULL for NULL.
- `array_contains(arr, v)`: TRUE if found; else NULL if arr has a NULL element; else FALSE; NULL v -> NULL; element
  types widened WITHOUT string promotion; untyped NULL literal as v -> DATATYPE_MISMATCH.NULL_TYPE.
- `element_at(arr, i)` 1-based, negative from end, 0 -> error, OOB NULL (ANSI error); `element_at(map, k)` NULL if
  missing. `try_element_at` returns NULL on OOB in any mode but index 0 STILL raises INVALID_INDEX_OF_ZERO ([GOLD]). `get(arr, i)` 0-based, OOB/negative -> NULL always. `arr[i]` 0-based.
- `array_position(arr, v)` BIGINT 1-based, 0 if absent. `array_remove(arr, v)` removes all equal (NULLs kept).
  `array_distinct`, `array_union`, `array_intersect`, `array_except`: no duplicates, order of first appearance,
  NULL treated as a value (kept once), -0.0/0.0 and NaN normalized.
- `sort_array(arr[, asc=true])`: asc -> NULLs FIRST; desc -> NULLs LAST; NaN greatest. `array_sort(arr[, cmp])`:
  ascending, NULLs LAST; custom comparator lambda must return int, NULL result -> error (3.2.2+ default).
- `array_min/array_max` skip NULLs; NaN greatest. `arrays_overlap(a,b)`: TRUE if common non-null; NULL if none common
  but either has NULL; FALSE otherwise.
- `array_join(arr, delim[, nullReplacement])`: NULLs skipped unless replacement given.
- `slice(arr, start, len)`: 1-based, negative start from end, start 0 -> error, len < 0 -> error.
- `array_insert(arr, pos, v)` (3.4): 1-based; pos > size pads with NULLs; pos 0 -> INVALID_INDEX_OF_ZERO; 3.5:
  negative index is 1-based from the end (-1 inserts AFTER last element) — legacy flag restores old 0-based-negative.
  `array_append(arr, v)`, `array_prepend(arr, v)` (append NULL allowed), NULL arr -> NULL. `array_compact` removes
  NULLs. `array_repeat(v, n)`. `flatten(arr<arr>)` (NULL inner -> NULL result). `arrays_zip(a, b, ...)` -> array of
  structs with field names = arg names or `0`,`1`... for non-column args; shorter arrays padded with NULL.
- `sequence(start, stop[, step])`: integral/date/timestamp; step default 1 or -1 (by direction), for dates 1 day;
  inclusive of stop when reachable; wrong-direction step -> error; too long -> error.
- `shuffle`, `reverse`, `concat(arrays)`.
- Maps: `map_keys`, `map_values`, `map_entries`, `map_from_entries`, `map_from_arrays(keys, values)` (NULL key ->
  error), `map_concat` (dup keys policy), `map_contains_key` (key type must be compatible: map<int,..> with '1' ->
  MAP_FUNCTION_DIFF_TYPES), `map_filter`, `map_zip_with`, `transform_keys` (dup check), `transform_values`.
  `str_to_map`. Map lookup `m[k]` NULL if missing (any mode, 3.4+).
- Higher-order: `transform(arr, x -> ..)` / `(x, i) -> ..` (i 0-based), `filter`, `exists`, `forall`,
  `aggregate/reduce(arr, zero, merge[, finish])`, `zip_with(a, b, f)` (pads shorter with NULL).

### 10.7 Generators
- `explode(arr|map)`: column `col` or `key`,`value`; NULL/empty input -> NO rows. `explode_outer`: one row of NULLs.
- `posexplode`: adds `pos` (0-based INT) before col. `inline(arr<struct>)`: columns = struct fields (col1, col2...
  for unnamed). `stack(n, e1, ..., ek)`: n rows, columns col0, col1, ...; missing trailing values padded with NULL;
  column types per position must match (StackCoercion widens).
- Only one generator per SELECT list (UNSUPPORTED_GENERATOR.MULTI_GENERATOR); generators not allowed nested in
  expressions; use LATERAL VIEW for multiple. Generators allowed in SELECT, LATERAL VIEW, FROM (as TVF).
- `json_tuple(json, k1, ...)` -> c0, c1, ... STRING.

### 10.8 Aggregates
- `count(*)`, `count(expr)`, `count(DISTINCT ...)` BIGINT. `count()` no args -> error. `count_if(bool)` BIGINT counts TRUE.
- `sum`, `avg/mean` types §3.3; integral sum overflow wraps non-ANSI (long), error ANSI; `try_sum/try_avg` -> NULL.
- `min/max` any orderable type (NaN max). `max_by(x, y)`/`min_by(x, y)`: x at max/min y (ties: arbitrary).
- `first/first_value(x[, ignoreNulls=false])`, `last/last_value(...)`, `any_value(x[, ignoreNulls])` (3.4):
  order-dependent, non-deterministic after shuffle; SQL `first(x IGNORE NULLS)` form.
- `collect_list/array_agg(x)` and `collect_set(x)`: ignore NULLs; order non-deterministic; empty input -> [] (not NULL).
- `percentile(col, p | array(p...)[, freq])`: exact, linear interpolation, DOUBLE (or interval).
  `median(col)` = percentile(col, 0.5) -> DOUBLE (3.4). `percentile_cont(p) WITHIN GROUP (ORDER BY x [DESC])` exact
  interpolated; `percentile_disc(p) WITHIN GROUP (...)` discrete (corrected calc since 3.3.4; legacy flag restores old).
- `percentile_approx/approx_percentile(col, p | array, accuracy=10000)`: returns an ACTUAL value of col (same type as
  col; numeric, date/timestamp, ANSI intervals), smallest value with ≥p fraction ≤ it; accuracy must be int in
  [1, Int.MaxValue].
- `approx_count_distinct(x[, relativeSD=0.05])` HLL++ BIGINT. `hll_sketch_agg/hll_union_agg/hll_sketch_estimate/
  hll_union` (Datasketches, 3.5).
- `mode(col)` (3.4): most frequent non-NULL value; NULL if none; ties: arbitrary.
- `stddev/std/stddev_samp`, `stddev_pop`, `variance/var_samp`, `var_pop`, `covar_samp/pop`, `corr`, `skewness`,
  `kurtosis`, `regr_*`: DOUBLE; sample stats with n=1 -> NULL (3.1+, not NaN).
- `bool_and/every`, `bool_or/any/some`: boolean; `bit_and/bit_or/bit_xor` integral.
- `histogram_numeric(x, nb)` -> array<struct<x: input type, y: double>> (3.3+).
- `count_min_sketch(col, eps, conf, seed)` BINARY. `grouping(c)`, `grouping_id(...)`.
- Aggregate in WHERE -> INVALID_WHERE_CONDITION; nested aggregate -> NESTED_AGGREGATE_FUNCTION; aggregate in GROUP BY
  -> GROUP_BY_AGGREGATE; non-grouped column -> MISSING_AGGREGATION.

### 10.9 Window functions
- `row_number()`, `rank()` (gaps), `dense_rank()`, `percent_rank()` = (rank-1)/(rows_in_partition-1) (0 for single
  row) DOUBLE, `cume_dist()` = rows ≤ current (peers included)/n DOUBLE, `ntile(n)` INT buckets 1..n (first buckets
  get the extra rows).
- `lag(x[, offset=1[, default=NULL]])`, `lead(...)`: offset counted in rows of the partition; default used only when
  the offset row does not exist (if the row exists but x is NULL, NULL is returned); `IGNORE NULLS` supported.
- `nth_value(x, n[, ignoreNulls])`: n-th row of the FRAME (default frame RANGE UNBOUNDED PRECEDING..CURRENT ROW ->
  NULL until n rows reached).
- Any aggregate can be used with OVER. Window function without OVER -> WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE.

### 10.10 JSON / CSV
- `from_json(str, schema[, options])`: schema DDL string (`'a INT, b DOUBLE'`, `'STRUCT<...>'`, `ARRAY<...>`,
  `MAP<STRING,...>`) or `schema_of_json(...)`; modes PERMISSIVE (default) and FAILFAST only (DROPMALFORMED rejected);
  malformed -> struct with NULL fields (partial results possible, 3.0+). Option names as in JSON datasource
  (`timestampFormat`, `dateFormat`, `allowNumericLeadingZeros`, ...).
- `to_json(struct|map|array[, options])`: NULL fields omitted (ignoreNullFields=true); map with struct keys renders
  key as `[1]`; timestamps formatted with session TZ; `timestampFormat` option.
- `schema_of_json(json)` -> DDL string e.g. `ARRAY<STRUCT<col: BIGINT>>` (integers infer BIGINT; quoted names).
- `get_json_object(json, '$.a.b[0]')` -> STRING (JSONPath subset: `$`, `.name`, `['name']`, `[n]`, `[*]`);
  invalid JSON/path -> NULL. `json_tuple`. `json_array_length` (NULL if not array), `json_object_keys`.
- `from_csv/to_csv/schema_of_csv` analogues.

### 10.11 Misc
- `reflect/java_method(class, method, args...)`, `version()`, `current_database/current_schema()`,
  `current_catalog()`, `spark_partition_id()`, `input_file_name()`, `monotonically_increasing_id()` (partition id
  in upper 31 bits, record number lower 33 bits).
- `aes_encrypt(input, key[, mode='GCM'[, padding='DEFAULT'[, iv[, aad]]]])`, `aes_decrypt`, `try_aes_decrypt`; modes
  ECB, CBC, GCM; key 16/24/32 bytes.
- `url_encode`, `url_decode` (application/x-www-form-urlencoded), `parse_url(url, part[, key])` part in HOST, PATH,
  QUERY, REF, PROTOCOL, FILE, AUTHORITY, USERINFO.

---------------------------------------------------------------------------------------------------
## 11. Migration / behaviour changes (docs/sql-migration-guide.md, 3.5.10 copy)

### 11.1 Patch-level 3.5.x
- 3.5.1: MySQL JDBC reads TINYINT(n>1) and TINYINT UNSIGNED as ByteType (was IntegerType).
- 3.5.2: MySQL JDBC TINYINT UNSIGNED -> ShortType (3.5.1 wrongly ByteType).
- 3.5.4: reading SQL tables that hit Hadoop `AccessControlException` / `BlockMissingException` now FAILS the task even
  with `spark.sql.files.ignoreCorruptFiles=true`.
- Configs introduced in patches ([CONF] version strings): 3.5.1 `spark.sql.legacy.avro.allowIncompatibleSchema`
  (false), `spark.sql.optimizer.excludeSubqueryRefsFromRemoveRedundantAliases.enabled` (true); 3.5.2
  `spark.sql.chunkBase64String.enabled` (true: base64 output chunked to 76-char lines),
  `spark.sql.legacy.noCharPaddingInPredicate` (false); 3.5.6 `spark.sql.legacy.dataFrameWriterV2IgnorePathOption`
  (false); 3.5.9 UDT-from-schema-string loading switch (`ALLOW_CREATING_UDT_FROM_STRING`, default true) plus an
  allow-list of UDT classes (security hardening).

### 11.2 3.4 -> 3.5
- JDBC DS v2 pushdown options default true: pushDownAggregate, pushDownLimit, pushDownOffset, pushDownTableSample
  (set `spark.sql.catalog.<cat>.pushDownAggregate=false` etc. to restore).
- Thrift server interrupts task on statement cancel (`spark.sql.thriftServer.interruptOnCancel=false` to restore).
- Row.json/prettyJson moved to `ToJsonUtil`; `plan` field moved from AnalysisException to EnhancedAnalysisException.
- `spark.sql.optimizer.canChangeCachedPlanOutputPartitioning` now true by default.
- `array_insert` negative index is 1-based from the end; -1 inserts at the END (after last element).
  Restore: `spark.sql.legacy.negativeIndexInArrayInsert=true`. ([GOLD] 3.5: `array_insert(array(1,3,4), -2, 2)` =
  [1,3,2,4]; legacy = [1,2,3,4]).
- Avro: reading interval as date/timestamp or decimal with lower precision -> AnalysisException
  (`spark.sql.legacy.avro.allowIncompatibleSchema=true` to restore).
- (Not in guide but new in 3.5 language: positional `?` parameters, IDENTIFIER clause, INSERT ... BY NAME,
  ORDER BY ALL [verified in analyzer], array_prepend/to_varchar/luhn_check/try_aes_decrypt/bitmap_*/hll_*,
  `spark.sql.legacy.nullInEmptyListBehavior`.)

### 11.3 3.3 -> 3.4
- INSERT INTO with an explicit column list shorter than the table fills missing columns with DEFAULT (or NULL);
  restore error with `spark.sql.defaultColumn.useNullsForMissingDefaultValues=false`.
- Teradata NUMBER / NUMBER(*) -> DECIMAL(38,18) (was (38,0)).
- v1 identifiers include `spark_catalog` (e.g. `spark_catalog.default.t`); restore `spark.sql.legacy.v1IdentifierNoCatalog=true`.
- ANSI mode: map lookup with a non-existing key returns NULL (was error).
- spark-sql CLI no longer prints `Error in query:` prefix.
- `split(str, '')` ignores trailing empty strings when regex is empty.
- `to_binary` errors on malformed input (use `try_to_binary`); base64 must follow RFC 4648 alphabet/padding,
  whitespace allowed (skipped) except after padding; hex only [0-9A-Fa-f]; fmt case-insensitive hex|base64|utf-8|utf8.
- Only `PartitionsAlreadyExistException` thrown when creating existing partitions.
- ALTER PARTITION spec values validated per `spark.sql.storeAssignmentPolicy` (e.g. `ADD PARTITION(p='a')` on int p
  fails); restore `spark.sql.legacy.skipTypeValidationOnAlterPartition=true`.
- Vectorized readers for nested types on by default (`spark.sql.orc|parquet.enableNestedColumnVectorizedReader`).
- BinaryType not supported in CSV.
- Runtime bloom filter joins on by default (`spark.sql.optimizer.runtime.bloomFilter.enabled`).
- Parquet INT64 timestamps with isAdjustedToUTC=false inferred as TIMESTAMP_NTZ (`spark.sql.parquet.inferTimestampNTZ.enabled=false`).
- CTAS with `spark.sql.legacy.allowNonEmptyLocationInCTAS=true` now APPENDs instead of overwrite.

### 11.4 3.2 -> 3.3
- `histogram_numeric` x field keeps input type (was DOUBLE); `spark.sql.legacy.histogramNumericPropagateInputType`.
- DayTimeIntervalType maps to Arrow Duration.
- `lpad`/`rpad` accept BINARY (result BINARY, default pad 0x00); restore string-only with
  `spark.sql.legacy.lpadRpadAlwaysReturnString=true`.
- User-specified non-nullable schemas for `DataFrameReader.json/csv(Dataset[String])` turned nullable
  (`spark.sql.legacy.respectNullabilityInTextDatasetConversion`).
- CSV/JSON/partition values without explicit date/timestamp pattern are parsed using CAST rules (date patterns
  `[+-]yyyy*`, `-[m]m`, `-[d]d`, `[d]d `, `[d]d *`, `[d]dT*`; timestamp patterns incl. `T`, zone id and time-only forms).
- `format_string/printf` no longer accept `0$` argument index; first arg is `1$`.
- CSV writes nulls as empty strings (not `""`); restore with nullValue `""` or
  `spark.sql.legacy.nullValueWrittenAsQuotedEmptyStringCsv=true`.
- DESCRIBE FUNCTION fails for non-existent functions.
- Table property `external` is reserved (`spark.sql.legacy.notReserveProperties=true` to ignore).
- DROP FUNCTION of an unqualified name matching a built-in fails.
- JSON float/double parse "+Infinity", "+INF", "-INF" (respecting allowNonNumericNumbers).
- INSERT OVERWRITE DIRECTORY uses built-in writers when convertMetastoreParquet/Orc (`spark.sql.hive.convertMetastoreInsertDir=false`).
- Return-type precision of round-like functions fixed -> old views may fail with CANNOT_UP_CAST_DATATYPE.
- `unbase64` errors on malformed input (use `try_to_binary(str, 'base64')`).
- Parquet isAdjustedToUTC=false timestamps inferred as TIMESTAMP_NTZ (`spark.sql.parquet.inferTimestampNTZ.enabled`).
- 3.3.1/3.2.3: `grouping__id` for `GROUP BY a GROUPING SETS (b)` computed over user group-by + grouping-set columns
  (`spark.sql.legacy.groupingIdWithAppendedUserGroupBy`).

### 11.5 Older changes still shaping 3.5 semantics (3.0–3.2 highlights)
- 3.2: `date - date` / `ts - ts` return DayTimeIntervalType; interval literals return ANSI interval types; unit-list
  literals cannot mix YM and DT fields (all restored by `spark.sql.legacy.interval.enabled`); `date ± day-time
  interval` returns TIMESTAMP; special datetime strings only in typed literals/foldable casts; `hash(0.0)=hash(-0.0)`;
  auto-generated casts stripped from column names (`floor(1)` named `FLOOR(1)`); `count(t.*)` blocked; typed
  literals allowed in partition specs; CTAS into non-empty location fails; views fail on auto-generated aliases
  (`spark.sql.legacy.allowAutoGeneratedAliasForView`); SHOW TABLES/TBLPROPERTIES/DESCRIBE NAMESPACE output schemas
  changed (`spark.sql.legacy.keepCommandOutputSchema`); AQE on by default; TRANSFORM no input aliases.
- 3.1: stddev/variance/skewness/kurtosis/covar_samp/corr return NULL instead of NaN on divide-by-zero
  (`spark.sql.legacy.statisticalAggregate`); `grouping_id()` BIGINT (`spark.sql.legacy.integerGroupingId`);
  datetime functions fail on invalid patterns; struct/map cast to string uses `{}` and nulls render as `null`
  (`spark.sql.legacy.castComplexTypesToString.enabled`); decimal SUM overflow -> NULL (non-ANSI); incomplete
  interval literals (`INTERVAL '1'`) error; `schema_of_json/csv` return quoted SQL-format schema; views capture SQL
  configs (`spark.sql.legacy.useCurrentConfigsForView`); temp views store SQL text (`spark.sql.legacy.storeAnalyzedPlanForView`);
  CHAR/VARCHAR semantics in table schemas (`spark.sql.legacy.charVarcharAsString`); INT96 rebase failures.
- 3.0: ANSI store assignment default; Proleptic Gregorian calendar & java.time parsing (`spark.sql.legacy.timeParserPolicy`);
  `1E2` literal is DOUBLE (`spark.sql.legacy.exponentLiteralAsDecimal.enabled`); negative decimal scale disallowed
  (`spark.sql.legacy.allowNegativeScaleOfDecimal`); string vs date/timestamp comparison casts string to
  date/timestamp (`spark.sql.legacy.typeCoercion.datetimeToString.enabled`); `add_months` no longer snaps to month
  end; `date_add/date_sub` second arg int/smallint/tinyint only; `percentile_approx` accuracy integral in
  [1, Int.Max]; hash on map disallowed (`spark.sql.legacy.allowHashOnMapType`); `array()`/`map()` empty -> NullType
  elements (`spark.sql.legacy.createEmptyCollectionUsingStringType`); `from_json` PERMISSIVE/FAILFAST only;
  map keys of map type and duplicate map keys disallowed (`spark.sql.mapKeyDedupPolicy`); `exists` 3-valued
  (`spark.sql.legacy.followThreeValuedLogicInArrayExists`); math functions use StrictMath; cast of 'Infinity'/'NaN'
  case-insensitive; interval string has no "interval" prefix; casting strings to integral/datetime/boolean trims
  whitespace (3.0.1+: only whitespace); `FROM t` without SELECT invalid; -0.0 normalized in grouping/join keys;
  invalid time zone ids rejected; `EXTRACT(SECOND ...)` returns DECIMAL(8,6); pattern letter `F` = aligned day of
  week in month; nested CTE name conflict policy (`spark.sql.legacy.ctePrecedencePolicy`, default EXCEPTION);
  `count()` without args disallowed (`spark.sql.legacy.allowParameterlessCount`); `size(null)` -1 unless
  `spark.sql.legacy.sizeOfNull=false`.

---------------------------------------------------------------------------------------------------
## 12. Error classes (common/utils/src/main/resources/error/error-classes.json + README.md)

### 12.1 Naming & structure
- 875 top-level error classes in 3.5.10, of which 555 are placeholders `_LEGACY_ERROR_TEMP_nnnn` (uncategorised).
- Class names are UPPER_SNAKE_CASE; many have sub-classes, reported as `CLASS.SUBCLASS` (e.g.
  `DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES`, `UNRESOLVED_COLUMN.WITH_SUGGESTION`).
- Each class has a message template with `<param>` placeholders and an optional SQLSTATE: 5 chars = 2-char class +
  3-char subclass (ANSI/ISO SQL standard, also PostgreSQL/DB2 codes). Spark reuses standard states; Spark-specific
  states use the `K**` subclass range / `K0` class (e.g. 42K09 data type mismatch, 42K0B inconsistent behaviour,
  KD000 datasource). Exceptions expose `getErrorClass`, `getSqlState`, `getMessageParameters`, query context
  (line/position fragment). Message prefix rendered as `[CLASS.SUBCLASS] message`.
- SQLSTATE classes seen: 0A feature not supported; 21 cardinality violation; 22 data exception (22003 numeric out of
  range, 22012 division by zero, 22018 invalid character value for cast, 22007 invalid datetime format, 22008
  datetime overflow, 22023 invalid parameter value, 2200E null value in map key...); 23 integrity constraint
  (23505 duplicate); 42 syntax error or access rule violation (42601 syntax, 42703 undefined column, 42883
  undefined function, 42P01 undefined table, 42P07 duplicate table, 42704 undefined object, 42803 grouping error,
  42K09 datatype mismatch...); 54 program limit exceeded; HY000 general/CLI; 39000 external routine.
- ANSI-mode runtime messages suggest `try_*` alternatives and the config to bypass.

### 12.2 ~60 frequently-seen classes (class | SQLSTATE | meaning)
Arithmetic / cast (mostly ANSI-mode runtime):
- DIVIDE_BY_ZERO | 22012 | division by zero (use try_divide).
- INTERVAL_DIVIDED_BY_ZERO | 22012 | interval / 0.
- ARITHMETIC_OVERFLOW | 22003 | integral/interval arithmetic overflow (use try_add etc.).
- BINARY_ARITHMETIC_OVERFLOW | 22003 | `<v1> <op> <v2> caused overflow`.
- NUMERIC_VALUE_OUT_OF_RANGE | 22003 | value cannot be represented as Decimal(p,s).
- CAST_INVALID_INPUT | 22018 | string malformed for target type (use try_cast).
- CAST_OVERFLOW | 22003 | value out of target range in CAST.
- CAST_OVERFLOW_IN_TABLE_INSERT | 22003 | overflow during INSERT store assignment.
- CANNOT_PARSE_DECIMAL | 22018 | to_number/decimal parse failure.
- CANNOT_PARSE_TIMESTAMP | 22007 | to_timestamp/to_date etc. parse failure (ANSI).
- CONVERSION_INVALID_INPUT | 22018 | to_binary / format-based conversion malformed.
- INVALID_FRACTION_OF_SECOND | 22023 | make_timestamp sec=60 with fraction.
- DATETIME_OVERFLOW | 22008 | datetime arithmetic overflow.
- INVALID_ARRAY_INDEX | 22003 | `arr[i]` out of bounds in ANSI (use get()).
- INVALID_ARRAY_INDEX_IN_ELEMENT_AT | 22003 | element_at OOB in ANSI (use try_element_at).
- INVALID_INDEX_OF_ZERO | 22003 | index 0 in element_at/array_insert/split_part/try_element_at.
- DUPLICATED_MAP_KEY | 23505 | duplicate map key under mapKeyDedupPolicy=EXCEPTION.
- NULL_MAP_KEY | 2200E | null used as map key.
- INVALID_PARAMETER_VALUE | 22023 | bad function parameter; subclasses AES_*, DATETIME_UNIT, PATTERN (bad regex),
  REGEX_GROUP_INDEX, ZERO_INDEX.
- INVALID_FORMAT | 42601 | to_number/to_char format errors (subclasses EMPTY, MISMATCH_INPUT, WRONG_NUM_DIGIT, ...).
- INCONSISTENT_BEHAVIOR_CROSS_VERSION | 42K0B | datetime pattern/parse would differ from Spark 2.x
  (DATETIME_PATTERN_RECOGNITION, PARSE_DATETIME_BY_NEW_PARSER, READ/WRITE_ANCIENT_DATETIME).
- SCALAR_SUBQUERY_TOO_MANY_ROWS | 21000 | scalar subquery returned >1 row.
- EXCEED_LIMIT_LENGTH | (none) | CHAR/VARCHAR length exceeded on write.
- MALFORMED_RECORD_IN_PARSING | 22023 | FAILFAST JSON/CSV parse failure.
- CANNOT_PARSE_JSON_FIELD | 2203G | JSON value not convertible to target type.
Parse errors:
- PARSE_SYNTAX_ERROR | 42601 | `Syntax error at or near <token>`.
- PARSE_EMPTY_STATEMENT | 42617 | empty SQL.
- INVALID_IDENTIFIER | 42602 | unquoted identifier with illegal chars (e.g. `a-b`).
- INVALID_TYPED_LITERAL | 42604 | bad value in DATE/TIMESTAMP/INTERVAL/X literal.
- UNSUPPORTED_TYPED_LITERAL | 0A000 | typed literal of unsupported type (e.g. `GEO '...'`).
- INVALID_NUMERIC_LITERAL_RANGE | (none) | `128Y`, `1E309`, etc.
- DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION | 22003 | decimal literal > 38 digits.
- INVALID_SQL_SYNTAX | 42000 | assorted invalid syntax (sub-classes).
- INVALID_SET_SYNTAX | 42000 | malformed SET command.
- UNBOUND_SQL_PARAMETER | 42P02 | parameter marker without binding.
Analysis / resolution:
- UNRESOLVED_COLUMN | 42703 | column not found (WITH_SUGGESTION lists candidates).
- UNRESOLVED_FIELD | 42703 | struct field not found.
- UNRESOLVED_MAP_KEY | 42703 | `m[key]` where key looks like a column; quote string keys.
- UNRESOLVED_ROUTINE | 42883 | function not found on search path.
- ROUTINE_NOT_FOUND | 42883 | function (persistent) not found.
- TABLE_OR_VIEW_NOT_FOUND | 42P01 | relation not found.
- TABLE_OR_VIEW_ALREADY_EXISTS | 42P07 ; VIEW_ALREADY_EXISTS | 42P07.
- SCHEMA_NOT_FOUND | 42704 ; SCHEMA_ALREADY_EXISTS | 42P06.
- FIELD_NOT_FOUND | 42704 | no such struct field.
- AMBIGUOUS_REFERENCE | 42704 ; AMBIGUOUS_COLUMN_OR_FIELD | 42702 ; AMBIGUOUS_LATERAL_COLUMN_ALIAS | 42702.
- COLUMN_ALREADY_EXISTS | 42711 | duplicate column name.
- DATATYPE_MISMATCH | 42K09 | type check failure; important sub-classes: BINARY_OP_DIFF_TYPES, BINARY_OP_WRONG_TYPE,
  UNEXPECTED_INPUT_TYPE, CAST_WITHOUT_SUGGESTION / CAST_WITH_FUNC_SUGGESTION / CAST_WITH_CONF_SUGGESTION, DATA_DIFF_TYPES,
  NULL_TYPE, NON_FOLDABLE_INPUT, INVALID_ARG_VALUE, WRONG_NUM_ARG_TYPES, RANGE_FRAME_*, SPECIFIED_WINDOW_FRAME_*,
  ARRAY_FUNCTION_DIFF_TYPES, MAP_FUNCTION_DIFF_TYPES, CREATE_MAP_KEY_DIFF_TYPES, HASH_MAP_TYPE, INVALID_ORDERING_TYPE,
  SEQUENCE_WRONG_INPUT_TYPES, FILTER_NOT_BOOLEAN, VALUE_OUT_OF_RANGE, IN_SUBQUERY_DATA_TYPE_MISMATCH.
- UNEXPECTED_INPUT_TYPE | 42K09 | parameter n of function requires type X.
- WRONG_NUM_ARGS | 42605 | wrong argument count.
- SECOND_FUNCTION_ARGUMENT_NOT_INTEGER | 22023 | date_add/date_sub second arg not integer.
- CANNOT_CAST_DATATYPE | 42846 ; CANNOT_UP_CAST_DATATYPE | (none) | invalid cast / unsafe up-cast (views, Datasets).
- MISSING_AGGREGATION | 42803 | non-aggregated column not in GROUP BY.
- MISSING_GROUP_BY | 42803 | aggregate/non-aggregate mix without GROUP BY.
- GROUP_BY_AGGREGATE | 42903 | aggregate in GROUP BY.
- GROUP_BY_POS_OUT_OF_RANGE / ORDER_BY_POS_OUT_OF_RANGE | 42805 | bad ordinal.
- STAR_GROUP_BY_POS | 0A000 | `*` with GROUP BY ordinal.
- UNRESOLVED_ALL_IN_GROUP_BY | 42803 | GROUP BY ALL cannot infer columns.
- NESTED_AGGREGATE_FUNCTION | 42607 | aggregate inside aggregate.
- INVALID_WHERE_CONDITION | 42903 | window/aggregate in WHERE.
- WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE | (none) ; UNSUPPORTED_EXPR_FOR_WINDOW | 42P20.
- EXPRESSION_TYPE_IS_NOT_ORDERABLE | (none) | ORDER BY on map etc.
- NUM_COLUMNS_MISMATCH | 42826 ; INCOMPATIBLE_COLUMN_TYPE | 42825 | set operation arity/type errors.
- INSERT_COLUMN_ARITY_MISMATCH | 21S01 | NOT_ENOUGH_DATA_COLUMNS / TOO_MANY_DATA_COLUMNS.
- INCOMPATIBLE_DATA_FOR_TABLE | KD000 | e.g. CANNOT_SAFELY_CAST under ANSI store assignment.
- UNSUPPORTED_GENERATOR | 0A000 | MULTI_GENERATOR, NESTED_IN_EXPRESSIONS, OUTSIDE_SELECT, NOT_GENERATOR.
- UNSUPPORTED_FEATURE | 0A000 | many sub-classes (e.g. LATERAL_COLUMN_ALIAS_IN_GROUP_BY, COMBINATION_QUERY_RESULT_CLAUSES).
- UNSUPPORTED_DATATYPE | 0A000 ; UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY | 0A000 (correlation restrictions).
- INVALID_SUBQUERY_EXPRESSION | 42823 | scalar subquery returning >1 column.
- INVALID_INLINE_TABLE | (none) | VALUES arity/type/non-foldable problems.
- NON_LITERAL_PIVOT_VALUES | 42K08 ; PIVOT_VALUE_DATA_TYPE_MISMATCH | 42K09 ; INCOMPARABLE_PIVOT_COLUMN | 42818.
- UNPIVOT_VALUE_DATA_TYPE_MISMATCH | 42K09.
- INVALID_LATERAL_JOIN_TYPE | 42613 ; NOT_A_CONSTANT_STRING | 42601 (IDENTIFIER clause arg) ; INVALID_SCHEMA | 42K07
  (from_json schema string) ; INVALID_ESCAPE_CHAR | (none) (LIKE ESCAPE not single char) ; INVALID_EXTRACT_FIELD | 42601 ;
  GROUPING_SIZE_LIMIT_EXCEEDED | 54000 ; TOO_MANY_ARRAY_ELEMENTS | 54000 ; INVALID_DEFAULT_VALUE | (none) ;
  INVALID_TEMP_OBJ_REFERENCE | (none) (persistent view referencing temp object).
