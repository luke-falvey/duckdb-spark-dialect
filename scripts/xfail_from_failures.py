"""Write test/xfail.toml entries for the cases that fail today, grouped by cause.

usage: python scripts/xfail_from_failures.py [--write] [--files GLOB ...]

Reads test/results/failures.txt and failures_spark_strict.txt (written by `run_duckdb.py` for the default and the
strict dialect), classifies every FAIL by the rules in RULES (first match wins: a regular expression over the SQL and
over the failure detail), and prints the entries (or, with --write, replaces the entries of the files in
test/xfail.toml that this run covered). A failure no rule matches gets the id `unclassified`: add a rule, or fix the
bug. Run the two dialects first:

    python test/run_duckdb.py [files]; python test/run_duckdb.py --dialect spark_strict [files]

The entries list case numbers per file (and configuration), so they stay valid while the generated file does not
change; regenerate a generated file and rerun this script.

Classification is by the failure's signature (classify()): the judge() detail kind (rows / column types / DuckDB error /
LENIENT in strict / Spark run-time error / phase / class) and Spark's error class in it, then the SQL, and the file or
configuration only as the fallback (`types-open-cN`, `corpus-open`, `settings-*`, `config-*`).
  types-interval, types-ntz   only "[only type names differ: interval | timestamp_ntz]" (rows otherwise equal)
  interval-values / -typing   other failures of statements with an INTERVAL range (ntz-values / -typing: TIMESTAMP_NTZ)
  ansi-implicit-cast          under ANSI only: type names differ, or Spark's DATATYPE_MISMATCH analysis error, for a case
                              that passes in the default configuration (--baseline)
  runtime-*                   rows where Spark raises a run-time error, by error class (RUNTIME_ERRORS)

Regenerating the whole file (all eight configurations, no expected failures applied):

    : > test/xfail.toml
    python test/run_duckdb.py --no-xfail --results R/default [--dialect spark_strict]   (both dialects, every run below)
    python test/run_duckdb.py --no-xfail --results R/ansi --config spark.sql.ansi.enabled=true <ansi files>  (likewise tz, apl)
    python scripts/xfail_from_failures.py --write --results R/default
    python scripts/xfail_from_failures.py --write --results R/ansi --config-slug ansi.enabled=true --baseline R/default
    ... (session.timeZone=America-Los_Angeles, decimalOperations.allowPrecisionLoss=false likewise)
"""
import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "test" / "results"
XFAIL = ROOT / "test" / "xfail.toml"

NAMES_REASON = ("Spark's generated column name (toPrettySQL of the analyzed expression) differs: the dialect rewrites "
                "the expression at parse time into a form its name builder (SparkNameText) does not spell like Spark yet, "
                "or Spark's parser / analyzer rewrites it first (phase 7, see known_differences.md)")
CLASS_REASON = ("spark_strict raises the error with another class (or none) than Spark's analyzer or runtime: DuckDB's "
                "own error reaches the user, or the dialect raises it at another point than Spark (phase 7)")

# (id, reason, regex over the SQL, regex over the detail); first match wins
RULES = [
    ("strict-filter-nondeterministic", "an aggregate FILTER (WHERE date_format(...) ...): Spark accepts it (the golden "
     "result); spark_strict's check for non-deterministic FILTER expressions (_LEGACY_ERROR_TEMP_1024, phase 6) "
     "counts date_format as non-deterministic; owner: phase 6 (engine limits)", r"FILTER\s*\(\s*WHERE",
     r"_LEGACY_ERROR_TEMP_1024"),
    ("regex-lookbehind", "a Java regular expression with lookbehind ((?<=...), (?<!...)): DuckDB's RE2 has no lookaround "
     "and the std::regex fallback (ECMAScript) no lookbehind; it would need a Java-compatible regex engine",
     r"\(\?<[=!]", None),
    ("struct-empty-field-name", "a struct field with an empty name (named_struct('', v)): DuckDB's STRUCT reads empty field "
     "names as an unnamed ROW and cannot mix them with named fields", r"named_struct\([^)]*''", None),
    ("corpus-file-statistics", "DESCRIBE EXTENDED ... PARTITION of a file-based table: Spark prints the statistics of the "
     "files it wrote (Partition Statistics after ANALYZE TABLE, Partition Parameters numFiles / totalSize), which "
     "depend on its file format and task count (Spark expert); file-based tables are out of scope (plan section 2, D1)",
     r"^\s*desc(ribe)?\s+(extended|formatted)\s+\S+\s+partition\b", r"^rows differ"),
    ("corpus-describe", "DESCRIBE [FORMATTED] / DESC FUNCTION / SHOW CREATE TABLE / ALTER TABLE CHANGE COLUMN print or "
     "change Spark catalog metadata (class names, locations, creation times, table properties, CHAR lengths) that "
     "the dialect does not emulate", r"^\s*(desc|describe|show\s+create|alter\s+table\s+\S+\s+change)\b", None),
    ("orderby-calendar-interval-phase", "Spark rejects ordering a CalendarInterval (ORDER BY, max / min, sort_array, "
     "array_max / array_min) at analysis; the dialect finds it in the plan (a parse-tree wrapper would change the result "
     "column names), so the same error class comes at run time", r"(?i)\b(ORDER BY|max|min|sort_array|array_max|array_min)\b",
     r"^error phase: .*INVALID_ORDERING_TYPE"),
    ("strict-calendar-interval-gaps", "spark_strict rejects ordering a CalendarInterval only where the plan shows its origin "
     "(make_interval, CAST(string AS INTERVAL)): a column of them from VALUES, a UNION, an aggregate over a struct of "
     "them, max_by and a join are not traced (DuckDB has one INTERVAL type)",
     r"(?i)(FROM VALUES \(make_interval|UNION ALL SELECT make_interval|max\(named_struct\('a', make_interval|"
     r"max_by\(1, make_interval|SELECT DISTINCT make_interval)", None),
    ("internal-error", "DuckDB raises an INTERNAL error (a bug of the extension: the database is invalidated)", None,
     r"^duckdb internal error"),
    ("decimal-sum-distinct-partitions", "an ungrouped sum / avg(DISTINCT) of decimals that overflows: single-partition "
     "Spark (and the dialect) raise NUMERIC_VALUE_OUT_OF_RANGE from the final, ungrouped aggregate; the golden was recorded "
     "with two partitions, where the partial sums are grouped and the class is ARITHMETIC_OVERFLOW",
     r"(?i)\b(sum|avg)\(DISTINCT ", r"spark ARITHMETIC_OVERFLOW, duckdb NUMERIC_VALUE_OUT_OF_RANGE"),
    ("ansi-get-index", "get() returns NULL for an index out of bounds in Spark whatever the ANSI setting; under "
     "spark.sql.ansi.enabled=true the dialect raises INVALID_ARRAY_INDEX", r"\bget\s*\(", r"INVALID_ARRAY_INDEX"),
    ("session-window-using-join", "session_window over a JOIN ... USING: the joined tables' names are not available in "
     "the query (the USING key is one merged column; a join with ON keeps them)", r"session_window.*\bUSING\b", None),
    ("tz-window", "window() buckets by the UTC epoch in Spark (displayed in the session zone); the extension buckets the session wall clock",
     r"window\s*\(", r"rows differ"),
    ("tz-dst-gap-cast", "a string or timestamp literal in a DST gap (America/Los_Angeles 2024-03-10 02:30) is moved forward by the gap in Spark; the cast keeps the wall clock",
     r"2024-03-10 02:30:00", r"rows differ"),
    ("tz-zone-names", "zone abbreviations (z) and long names (zzzz) of region zones need the time zone database; the extension prints the zone id",
     r"date_format\(|from_unixtime\(", r"rows differ"),
    ("strict-inline-table-string", "an inline table (VALUES) that mixes a string literal with another type: Spark "
     "rejects it at analysis (INCOMPATIBLE_TYPES_IN_INLINE_TABLE: no common type without string promotion); DuckDB "
     "casts the literal to the other type, which fails when the query runs", None,
     r"^error phase: spark analysis \[INVALID_INLINE_TABLE\.INCOMPATIBLE_TYPES_IN_INLINE_TABLE\]"),
    ("phase-map-key-type", "Spark rejects incompatible map function arguments at analysis "
     "(MAP_FUNCTION_DIFF_TYPES); the dialect fails when the query runs", None,
     r"^error phase: spark analysis \[DATATYPE_MISMATCH\.MAP_FUNCTION_DIFF_TYPES\]"),
    ("phase-element-at-zero", "Spark raises the index-zero error at run time; the extension folds the constant at bind time",
     r"element_at\(", r"error phase.*INVALID_INDEX_OF_ZERO"),
    ("phase-div-literal", "Spark raises division by a literal zero at analysis time; the extension at run time",
     r"\bdiv\s+0", r"error phase"),
    ("strict-char-varchar-schema", "a CHAR / VARCHAR(n) type in a schema string (from_json, ...) is accepted as STRING; "
     "Spark rejects it (UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING)", None, r"UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING"),
    ("phase-array-repeat", "Spark rejects the huge count at analysis time; the extension at run time",
     r"array_repeat", r"error phase"),
    ("phase-like-escape", "Spark rejects an invalid escape in a literal pattern at analysis time; the extension at run time",
     r"LIKE", r"error phase"),
    ("types-struct-field-names", "a struct built in a lambda has no field names in DuckDB (Spark: the argument names)",
     r"zip_with", r"column types differ"),
    ("types-interval", "date_part / extract of an interval field: Spark's field type depends on the interval range "
     "(plan 9.4); only the type names differ", r"(date_part|datepart|extract).*INTERVAL", r"^column types differ"),
    ("phase-typed-literal", "an invalid DATE / TIMESTAMP literal is INVALID_TYPED_LITERAL in both engines, but Spark "
     "raises it when it parses the query and the dialect when the plan is optimized (run time for the harness)",
     r"\b(date|timestamp(_ntz|_ltz)?)\s*'", r"error phase: spark analysis \[INVALID_TYPED_LITERAL\], duckdb runtime \(ParserException\)"),
    ("datetime-literal-forms", "Spark's DATE / TIMESTAMP literals accept partial and signed extended-year forms "
     "(date'0015', timestamp'-000001', date'-0001-1-28'); the dialect rejects them", r"\b(date|timestamp(_ntz|_ltz)?)\s*'",
     r"^duckdb error: Conversion Error: invalid (date|timestamp) field format"),
    ("macro-aggregate", "the aggregate is a macro of the dialect (stddev, var_samp, kurtosis, median, try_sum, ...): DuckDB "
     "applies no OVER, DISTINCT or FILTER to a macro",
     r"\b(stddev\w*|std|var_samp|variance|covar_samp|kurtosis|skewness|median|percentile|try_sum|try_avg|corr)\s*\("
     r"(DISTINCT\b|[^()]*\)\s*(OVER|FILTER))", None),
    ("subquery-argument", "a scalar subquery inside the body of a lambda argument (filter, exists, forall, array_sort, transform_keys, "
     "map_zip_with, ...): DuckDB rejects subqueries in lambdas (subquery arguments of the functions themselves bind)", None,
     r"Cannot copy BoundSubqueryExpression|subqueries in lambda expressions|TRY can not be used in combination with a scalar subquery"),
    ("foldable-arguments", "where Spark requires a foldable argument it accepts what it constant-folds (coalesce('a', 'a')) "
     "and rejects other forms (ifnull, a subquery); the dialect requires a literal or accepts any constant", None,
     r"FOLDABLE|must be a constant|must be string literals|needs to be a string literal|NON_STRING_LITERAL"),
    ("datasource-types", "Spark's parquet source rejects INTERVAL and VOID columns; the dialect creates the table",
     r"CREATE TABLE", r"UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE"),
    ("strict-array-function-types", "spark_strict accepts array functions over different numeric element types that "
     "Spark rejects (ARRAY_FUNCTION_DIFF_TYPES)", None, r"ARRAY_FUNCTION_DIFF_TYPES"),
    ("lenient-generator-window", "a generator over a window function: Spark rejects it, the dialect evaluates it",
     r"explode\(.*OVER", r"LENIENT in strict mode"),
    ("strict-names-star-duplicates", "CREATE TABLE / VIEW AS with SELECT *: spark_strict only compares the output "
     "names the parser knows (aliases, column references) for COLUMN_ALREADY_EXISTS, not the columns * expands to",
     r"\bCREATE\b.*\bAS\b.*\*", r"LENIENT in strict mode; spark error: \[COLUMN_ALREADY_EXISTS\]"),
    ("strict-names-order-by-alias", "ORDER BY a name two select-list aliases have: Spark resolves it in the FROM "
     "clause, else raises UNRESOLVED_COLUMN; spark_strict cannot tell whether the FROM clause has the column before "
     "binding and orders by one of them", r"\bAS\s+(\w+)\b.*\bAS\s+\1\b.*ORDER BY", r"LENIENT in strict mode; spark error: \[UNRESOLVED_COLUMN"),
    ("insert-nested-by-name", "INSERT with a column list: Spark matches the fields of structs inside arrays and maps by "
     "name (CANNOT_FIND_DATA / EXTRA_STRUCT_FIELDS for names that do not match); the dialect matches by position "
     "(DuckDB's plan does not record the column list, and INSERT's named_struct values lose their names)",
     r"\bbyname_", None),
    ("union-struct-field-names", "a UNION / INTERSECT / EXCEPT of structs that differ only in field names: Spark keeps "
     "the first input's names and matches by position; DuckDB's set binder makes a struct of all the fields (its STRUCT "
     "cast matches by name, so the dialect cannot cast by position there)",
     r"(?is)named_struct\(.*\b(UNION|INTERSECT|EXCEPT)\b.*named_struct\(", r"^(rows|column types) differ"),
]


def _tiers():
    """{case file folded name: tier} from the settings inventory (semantic keys)."""
    import tomllib
    inv = tomllib.loads((ROOT / "test" / "settings" / "inventory.toml").read_text())["keys"]
    out = {}
    for key, e in inv.items():
        if e.get("class") == "semantic":
            out[Path(e["cases"]).relative_to("test/cases").as_posix().replace("/", "__")] = e["tier"]
    return out


# Spark's run-time errors for which the dialect returns rows (judge(): "rows where Spark raises a run-time error
# [class]: message"), by error class or message; first match wins
RUNTIME_ERRORS = [
    ("runtime-interval-string", "casting a string that does not match the interval range's format raises in Spark; the "
     "dialect's one INTERVAL type parses it (plan 9.4)", r"Interval string does not match|Error parsing interval"),
    ("runtime-cast-error", "Spark raises CAST_INVALID_INPUT / CAST_OVERFLOW for a malformed or out-of-range value (ANSI "
     "casts, explicit or implicit, and casts to interval types); the dialect returns NULL or a value",
     r"\[CAST_INVALID_INPUT|\[CAST_OVERFLOW"),
    ("runtime-datetime-error", "Spark raises a run-time error for a datetime it cannot parse or build (CANNOT_PARSE_TIMESTAMP, "
     "INCONSISTENT_BEHAVIOR_CROSS_VERSION, invalid field values, unsupported pattern letters); the dialect returns a value "
     "(plan item 16 and the deferred ANSI datetime-parse errors)",
     r"CANNOT_PARSE_TIMESTAMP|INCONSISTENT_BEHAVIOR_CROSS_VERSION|INVALID_FRACTION_OF_SECOND|Invalid value for \w+"
     r"|Illegal pattern character|Illegal input for day|DATETIME_FIELD_OUT_OF_BOUNDS|Invalid date"),
    ("runtime-arithmetic-error", "Spark raises an arithmetic error (overflow, division by zero, decimal precision) for "
     "these values; the dialect returns a value", r"ARITHMETIC_OVERFLOW|DIVIDE_BY_ZERO|NUMERIC_VALUE_OUT_OF_RANGE"
     r"|INTERVAL_DIVIDED_BY_ZERO|INTERVAL_ARITHMETIC_OVERFLOW|\]: (?:Overflow|not in range|Rounding necessary|long overflow"
     r"|integer overflow)"),
    ("runtime-schema-string", "from_json / from_csv / schema_of_* raise CANNOT_PARSE_DATATYPE for a schema string at run "
     "time; the dialect accepts it", r"CANNOT_PARSE_DATATYPE"),
]

ANSI_REASON = ("ANSI mode changes Spark's implicit casts (AnsiTypeCoercion): the result type, or an analysis error where "
               "the dialect keeps the non-ANSI rules; rows otherwise equal")
INTERVAL_REASON = ("DuckDB has one INTERVAL type: Spark's interval ranges are not representable (plan 9.4); only the type "
                   "names differ (column types, typeof)")
NTZ_REASON = "TIMESTAMP_NTZ and TIMESTAMP are one DuckDB type (plan 9.3); only the type names differ (column types, typeof)"

TIERS = None
BASELINE = None  # {(file, index, dialect)} failing in the default configuration (--baseline), for ansi-implicit-cast


def spark_class(detail):
    """Spark's error class in a failure detail (error class / error phase / LENIENT / run-time error details)."""
    for pattern in (r"^error class: spark ([A-Z][A-Z0-9_.]*)", r"^error phase: spark \w+ \[([A-Z][A-Z0-9_.]*)\]",
                    r"^spark_strict error class: spark ([A-Z][A-Z0-9_.]*)",
                    r"^LENIENT in strict mode; spark error: \[([A-Z][A-Z0-9_.]*)\]",
                    r"^rows where Spark raises a run-time error \[([A-Z][A-Z0-9_.]*)\]"):
        m = re.match(pattern, detail)
        if m:
            return m.group(1)
    return None


def is_ansi(file, config):
    """The case runs with spark.sql.ansi.enabled=true: the --config / matrix value, or a file that sets it itself."""
    return ("ansi.enabled=true" in config or file.startswith(("ansi__", "spark_corpus__ansi__"))
            or file.endswith("-ansi.sql") or (file.startswith("types__") and "ansi" in file))


def ansi_only(file, config, index, dialect):
    """The case fails under ANSI only: it passes in the default configuration (unknown without --baseline, and for
    files that are ANSI on their own)."""
    if "ansi.enabled=true" not in config or BASELINE is None:
        return True
    return (file, index, dialect) not in BASELINE


GRAMMAR_SCOPED = None
GRAMMAR_AUDIT = "docs/plans/spark-parity/grammar_audit.md"
GRAMMAR_IDS = (  # (detail prefix, id, reason) for test/cases/grammar_audit.sql, the work list of plan phase 5
    ("duckdb internal error", "grammar-internal-error", "the dialect fails with an internal error on a statement of "
     "Spark's grammar (" + GRAMMAR_AUDIT + ")"),
    ("LENIENT in strict mode", "grammar-wrongly-accepted", "spark_strict accepts a statement Spark 3.5 rejects at parse "
     "or analysis time (" + GRAMMAR_AUDIT + ", phase 5 work list)"),
    ("error phase:", "grammar-wrong-phase", "both reject the statement, in different phases (" + GRAMMAR_AUDIT + ")"),
    ("duckdb error:", "grammar-missing", "Spark 3.5 accepts this alternative of its grammar; the dialect raises an error "
     "(" + GRAMMAR_AUDIT + ", phase 5 work list)"),
    ("setup failed:", "grammar-missing", "Spark 3.5 accepts this alternative of its grammar; the dialect raises an error "
     "(" + GRAMMAR_AUDIT + ", phase 5 work list)"),
    ("", "grammar-differs", "the dialect runs this alternative of Spark's grammar with another result (rows, column "
     "types or names, or rows where Spark raises a run-time error; " + GRAMMAR_AUDIT + ", phase 5 work list)"),
)


GRAMMAR_CAUSES = (  # (regex over the SQL, id, reason): audit entries whose cause is known and owned elsewhere
    (r"STRUCT<>", "duckdb-empty-struct-type", "STRUCT<> (a struct type without fields), which Spark accepts as a column "
     "type (Spark expert): DuckDB has no empty STRUCT type (`STRUCT()` is a syntax error, an empty child list is "
     "invalid), so the dialect cannot store or return it; an engine limit (owner: phase 6)"),
    (r"^\s*SHOW USER FUNCTIONS", "grammar-out-of-scope", "fails only because an earlier out-of-scope statement of the "
     "file was rejected: the user function it lists is CREATE FUNCTION of a JVM class (plan section 2, D1; "
     + GRAMMAR_AUDIT + ")"),
)


def grammar_audit_id(sql, detail):
    """The id of a failure of test/cases/grammar_audit.sql: `grammar-out-of-scope` for the entries the audit data marks
    out of scope (plan section 2), else by the kind of difference."""
    global GRAMMAR_SCOPED
    if GRAMMAR_SCOPED is None:
        import tomllib
        data = tomllib.loads((ROOT / "docs" / "plans" / "spark-parity" / "grammar_audit.toml").read_text())
        GRAMMAR_SCOPED = {e["sql"] for e in data["e"] if e.get("scope")}
    if sql.strip() in GRAMMAR_SCOPED:
        return ("grammar-out-of-scope", "out of scope by plan section 2 (file sources, Hive, JVM UDFs, script TRANSFORM, "
                "cluster): Spark runs it; the dialects reject it with a named UNSUPPORTED_FEATURE, or behave as "
                "recorded in the audit (" + GRAMMAR_AUDIT + ")")
    for pattern, ident, reason in GRAMMAR_CAUSES:
        if re.search(pattern, sql, re.I):
            return ident, reason
    for prefix, ident, reason in GRAMMAR_IDS:
        if detail.startswith(prefix):
            return ident, reason
    raise AssertionError("unreachable")


# promoted Spark SQL test inputs (spark_corpus__*): the cause, and the phase of docs/plans/full-parity-then-performance.md
# that owns it (phase 5 promoted the files); first match wins, before the corpus-open fallback
CORPUS_RULES = [
    ("grammar-out-of-scope", "out of scope by plan section 2 (file sources, Hive, JVM UDFs, script TRANSFORM, cluster): "
     "Spark runs it; the dialects reject it with a named UNSUPPORTED_FEATURE (owner: phase 5, D1)",
     None, r"UNSUPPORTED_FEATURE\] The feature is not supported: .*out of scope"),
    ("corpus-store-assignment", "INSERT of a DOUBLE NaN / Infinity into a DECIMAL column: Spark's cast yields NULL in "
     "every mode (the NumberFormatException of Decimal(NaN) is caught), so the INSERT writes NULL; DuckDB raises "
     "(spark-35-expert, Cast.scala); owner: phase 3 (casts and store assignment, decision D6)", None,
     r"CAST_OVERFLOW_IN_TABLE_INSERT|INCOMPATIBLE_DATA_FOR_TABLE"),
    ("corpus-function-args", "a function call Spark resolves (implicit argument casts such as extract(year FROM "
     "<string>), optional and named arguments, argument types) that the dialect's function signatures reject or "
     "resolve differently; owner: phase 2a (function arguments)", None,
     r"No function matches the given name and argument types|Macro \S+ does not support|NAMED_PARAMETERS_NOT_SUPPORTED"
     r"|WRONG_NUM_ARGS|function with name \S+ does not exist|Function with name \S+ does not exist"),
    ("corpus-random", "rand / randn(seed): Spark draws from XORShiftRandom(hashSeed(seed + partitionIndex)) (MurmurHash3 "
     "of the seed), so the values differ from DuckDB's generator and depend on the partitioning; owner: phase 6 "
     "(engine limits)", r"\b(rand|randn)\s*\(", r"^rows differ"),
    ("window-bool-aggregates", "every / some / any (bool_and / bool_or) as window functions, `every(v) OVER (...)`: "
     "Spark 3.5 accepts them; DuckDB's grammar reserves ANY / SOME for quantified comparisons and the dialect has no "
     "window form of them yet; owner: phase 6 (engine limits)", r"\b(every|some|any)\s*\([^()]*\)\s*OVER", None),
    ("duckdb-zero-length-identifier", "IDENTIFIER('``') names a column with the empty name, which Spark accepts "
     "(Spark expert); DuckDB's parser rejects a zero-length identifier anywhere (an empty quoted alias: zero-length "
     "delimited identifier), so the dialect cannot name it; an engine limit (owner: phase 6)", r"IDENTIFIER\('``'\)", None),
    ("grammar-out-of-scope", "fails only because an earlier out-of-scope statement of the file was rejected (CREATE "
     "FUNCTION of a JVM class, which DESCRIBE FUNCTION then describes; ALTER TABLE SET SERDEPROPERTIES, whose "
     "properties DESCRIBE then lists as Storage Properties); owner: phase 5, D1",
     r"DESCRIBE FUNCTION IDENTIFIER\('ident\.'|^\s*desc formatted char_tbl1\s*$", r"^(duckdb error|rows differ)"),
    ("corpus-group-by-all-names", "GROUP BY ALL / ORDER BY ALL with a column or alias named `all`: Spark resolves a "
     "relation column, then a SELECT alias, before ALL (ResolveReferencesInAggregate); owner: phase 7 (names and "
     "errors)", r"\bgroup by all\b|\border by all\b|\(all\)|\ball,", None),
    ("corpus-names-star", "name resolution Spark performs differently: a star with a database / struct qualifier "
     "(db.t.*, t.t.* as struct fields, STRUCT(s.*)), SELECT * without FROM in a LATERAL subquery (zero columns), an "
     "outer reference from a FROM subquery inside LATERAL, a NATURAL JOIN without common columns; owner: phase 7 "
     "(names and errors)",
     r"\w+\.\w+\.\*|STRUCT\(.*\w+\.\*|LATERAL\s*\(SELECT \*\)|natural\s+JOIN|LATERAL \(SELECT c1\)", None),
    ("corpus-settings", "the file runs under a Spark setting or substitution the dialect does not emulate "
     "(spark.sql.legacy.ctePrecedencePolicy, spark.sql.legacy.nullInEmptyListBehavior, spark.sql.variable.substitute "
     "${var} and SET hivevar:x (after which identifier-clause.sql reads other data in the lenient dialect), "
     "spark.sql.parser.quotedRegexColumnNames `regex` columns); owner: phase 4 (settings)",
     r"\$\{|^\s*WITH\b.*\bWITH\b|`\(|hivevar:|FROM IDENTIFIER\('(tab|s\.tab|`s`\.`tab`|t' \|\| 'a' \|\| 'b)'\)|"
     r"in \(select e from t_empty\)\) is null|a_nonnullable IN \(select b_nullable",
     r"^rows differ|syntax error at or near \"[{:]\"|Syntax error at or near '[{:]'|does not have a column named"),
    ("corpus-subquery-semantics", "IN / NOT IN / scalar subqueries with NULLs, empty inputs, correlation with several "
     "columns or grouping (count bug): Spark's rewrite (RewritePredicateSubquery, the count-bug fix) and DuckDB's "
     "planner give different rows or DuckDB lacks the plan (correlated multi-column IN); owner: phase 6 (engine "
     "limits)", r"\bIN\s*\(\s*SELECT|\(\s*SELECT\s+count", r"^rows differ|Correlated IN/ANY/ALL with multiple columns"),
    ("corpus-window-frames", "window frames: a RANGE offset frame over NULL order keys (Spark: all NULL keys are one "
     "peer group whose frame is only the NULL rows), RANGE bounds at the INT64 limits (Spark computes id + 4 and "
     "overflows or wraps), frames over DECIMAL order keys; owner: phase 6 (engine limits)", r"\bover\b",
     r"^rows differ|Overflow in (addition|subtraction)|Could not choose a best candidate"),
    ("corpus-regex-engine", "a Java-only regular expression construct (lookahead (?= / (?!): DuckDB's RE2 has no "
     "lookaround; owner: phase 6 (engine limits)", r"\(\?[=!]", None),
    ("corpus-function-results", "a built-in function returns another value or type than Spark for these arguments "
     "(to_char / to_number formats, schema_of_json options, histogram_numeric, mode ties, power(1, NaN), mod / pmod "
     "result types, hll sketches, count(DISTINCT *), date_part(NULL, ...), regexp_extract(_all): '' for a group that "
     "did not participate and the group index checked at run time on a match); owner: phase 2a (function arguments)",
     r"to_char|to_number|schema_of_json|histogram_numeric|\bmode\(|\bpower\(|\bmod\(|\bpmod\(|hll_|"
     r"count\(\s*DISTINCT|date_part\(null|percentile_approx\(distinct|regexp_", None),
    ("corpus-numeric-precision", "var_pop / var_samp / stddev: Spark's CentralMomentAgg (running mean and M2, merged "
     "with the parallel update) gives exact results where DuckDB's algorithm differs in the last digits; owner: phase 6 "
     "(engine limits)", r"\bvar_pop\(|\bvar_samp\(|\bstddev", r"^rows differ"),
    ("corpus-view-alias", "CREATE VIEW with an unaliased literal: Spark only rejects auto-generated aliases that "
     "ResolveAliases flags (literals, casts of columns and field access are exempt), the strict dialect's "
     "CREATE_PERMANENT_VIEW_WITHOUT_ALIAS check does not exempt them; owner: phase 7 (names and errors)",
     r"CREATE OR REPLACE VIEW viewtest AS", r"CREATE_PERMANENT_VIEW_WITHOUT_ALIAS"),
    ("corpus-pivot-names", "PIVOT whose IN values are tuples matched against a STRUCT column: the result differs; "
     "owner: phase 7 (names and errors)", r"PIVOT", r"^rows differ"),
    ("interval-values", "a value of an INTERVAL range differs (extract / date_part of the day-time interval column j of "
     "extract.sql): one DuckDB type for several Spark types (plan 9.4)",
     r"extract\(\w+ from j\)|date_part\('\w+', j\)", r"^rows differ"),
    ("corpus-grouping-analytics", "GROUP BY with GROUPING SETS / CUBE / ROLLUP mixed with plain columns or over an "
     "empty input: Spark keeps duplicate grouping sets and returns no row for empty input (even for ()), DuckDB "
     "merges / returns one; owner: phase 6 (engine limits)", r"GROUPING SETS|CUBE\s*\(|ROLLUP\s*\(", r"^rows differ"),
    ("corpus-join-column-order", "SELECT * over NATURAL JOIN / JOIN USING (also through a view, which keeps the schema "
     "stored at CREATE in Spark): Spark lists the join keys first (in the left side's or the USING list's order), "
     "then the other columns of the left and the right side; DuckDB keeps the left side's order; owner: phase 7 "
     "(names and errors)", r"natural\s+join|\busing\s*\(|^\s*desc\s+table\s+(v[0-9]a?|tt2[12]v|vv1)\s*$",
     r"^rows differ"),
    ("corpus-analysis-errors", "Spark rejects the statement at analysis (unresolved or ambiguous names, grouping and "
     "window rules, subquery correlation rules, data type checks); the dialect runs it or raises another class; owner: "
     "phase 7 (names and errors)", None,
     r"^LENIENT in strict mode|^error class:|^error phase:|UNRESOLVED_COLUMN|Referenced column .* not found|"
     r"Referenced table .* not found|Ambiguous reference|must appear in the GROUP BY clause|column names differ"),
]

# Phase 7 gate ids, by mechanism: (id, reason, test(spark, duckdb, sql, file)). The names rules see each pair of
# column names that differ (Spark's, the dialect's); the error-class rules Spark's and the dialect's classes.
NAME_RULES = [
    ("names-empty-alias",
     "Spark names the column by an empty string (the text of an empty literal); DuckDB takes an empty alias for no "
     "alias, so the column keeps DuckDB's own name (engine limit: ParsedExpression::GetAlias().empty() means unaliased)",
     lambda s, d, sql, f: s == ""),
    ("names-duplicate-columns",
     "Spark keeps duplicate output names of a derived table / CTE (x, x); DuckDB's binder makes the names of a "
     "subquery or CTE binding unique (x_1) and a binding cannot hold duplicates (engine limit, BindContext::AddSubquery / "
     "QueryResult::DeduplicateColumns; DuckDB expert ruling)",
     lambda s, d, sql, f: re.fullmatch(re.escape(s) + r"_\d+", d) is not None),
    ("names-subquery-outer-references",
     "a correlated subquery is named by its outer references (scalarsubquery(a), exists(a)); which bare column of a "
     "subquery is an outer reference is known only once it is resolved (Spark expert ruling: getOuterReferences of the "
     "analyzed plan); qualified references to the enclosing block are named",
     lambda s, d, sql, f: re.search(r"(scalarsubquery|exists|listquery)\([^)]", s) is not None),
    ("names-resolution-annotations",
     "Spark's analyzer marks resolved references in the name: outer(t.c) for a lateral / correlated column, "
     "lateralAliasReference(a) for a lateral column alias; which reference is which is known only after resolution",
     lambda s, d, sql, f: "outer(" in s or "lateralAliasReference(" in s),
    ("names-values-bare-rows",
     "a top-level VALUES list whose later rows are not parenthesized ((1), 2) keeps DuckDB's column name col0: the "
     "rewrite to SELECT * FROM VALUES needs the FROM form to take bare rows, a grammar gap; owned by phase 5",
     lambda s, d, sql, f: re.fullmatch(r"col\d+", s) is not None and re.fullmatch(r"col\d+", d) is not None),
    ("names-dst-overlap-literal",
     "a TIMESTAMP literal with a region zone at a wall time the zone repeats (DST end): Spark (java.time) takes the "
     "earlier offset, the dialect's post-bind name resolves it with ICU's cast, which takes the later one (phase 7)",
     lambda s, d, sql, f: "TIMESTAMP '" in s and "TIMESTAMP '" in d
     and re.search(r"\d\d:\d\d:\d\d [A-Z][a-z]+/[A-Z]", sql) is not None),
    ("names-analyzer-type-coercion",
     "the name shows a rewrite Spark's analyzer makes for the operands' types (BooleanEquality folds true = 1 to true, "
     "a DATE lambda accumulator is DateAdd, a string plus an interval keeps the cast operand), which the parser cannot "
     "know for columns and lambda variables",
     lambda s, d, sql, f: (s in ("true", "false") and d.startswith("(")) or "date_add(namedlambdavariable()" in s
     or re.search(r"CAST\(.* AS STRING\) [+-] INTERVAL", s) is not None or "is not true!" in s
     # a decimal literal compared with an integer, a string argument cast to a number, <=> of a boolean and a
     # number, a datetime minus / plus an interval column inside a call, typeof of a column's type
     or re.sub(r"\.\d+", "", d) == s or s.replace(" ", "") == d.replace(" ", "")
     or ("IS NOT NULL) AND" in s and "<=>" in d) or (d.count("(") > s.count("(") and re.search(r" [+-] [a-z]", s) is not None
                                                    and d.replace("(", "").replace(")", "") == s.replace("(", "").replace(")", ""))
     or re.search(r"lpad\(\w+, \d+, X'00'\)", s) is not None or s == d.replace("()", "")
     or (s.startswith("date_add(") and " + " in d) or ("CAST(" in s and "AS DECIMAL" in s and "AS DECIMAL" not in d)),
]

CLASS_RULES = [
    ("error-class-foldable-arguments",
     "spark_strict raises NON_FOLDABLE_INPUT when the statement is parsed (CheckFoldableArguments), before the error "
     "Spark's analyzer reports first; owned by phase 2 (foldable-arguments)",
     lambda s, d, sql, f: d == "DATATYPE_MISMATCH.NON_FOLDABLE_INPUT"),
    ("error-class-conf-rejected",
     "the dialect rejects a SET Spark accepts (UNSUPPORTED_FEATURE.SET_CONF, a class Spark 3.5 does not have), so the "
     "statement's own error is not reached; owned by phase 4 (conf-rejected)",
     lambda s, d, sql, f: d == "UNSUPPORTED_FEATURE.SET_CONF"),
    ("error-class-spark-classcast-defect",
     "Spark 3.5.10 fails with an internal ClassCastException (no error class) for get / schema_of_csv / schema_of_json "
     "of a non-array / non-string argument, before its type check (Spark expert ruling: GetArrayItem.dataType, "
     "SchemaOfCsv/Json.checkInputDataTypes); the dialect raises the DATATYPE_MISMATCH Spark intends",
     lambda s, d, sql, f: s == "None" and re.search(r"\b(get|schema_of_csv|schema_of_json)\s*\(", sql, re.I)),
    ("error-class-spark-internal-error",
     "Spark 3.5.10 raises INTERNAL_ERROR (an unexpected exception inside Spark) where the dialect raises the error class "
     "the construct deserves",
     lambda s, d, sql, f: s == "INTERNAL_ERROR"),
    ("error-class-spark-unwrapped-jdk",
     "Spark 3.5.10 lets a JDK exception through without an error class (aes_decrypt: IllegalArgumentException "
     "'Invalid buffer arguments' from GCMParameterSpec, before Spark's AES_CRYPTO_ERROR wrapping; Spark expert ruling)",
     lambda s, d, sql, f: s == "None" and re.search(r"\baes_(en|de)crypt", sql, re.I)),
    ("error-class-schema-argument",
     "the schema / options argument of from_csv / from_json / schema_of_*: Spark parses it with its DDL parser and "
     "raises INVALID_SCHEMA / PARSE_SYNTAX_ERROR / UNSUPPORTED_DATATYPE / INVALID_OPTIONS; owned by phase 2a "
     "(spark_foldable.inc, the schema-literal table)",
     lambda s, d, sql, f: re.search(r"\b(from_csv|from_json|schema_of_csv|schema_of_json|to_csv|to_json)\s*\(", sql, re.I)
     and (s.startswith(("INVALID_SCHEMA", "INVALID_OPTIONS", "PARSE_SYNTAX_ERROR", "UNSUPPORTED_DATATYPE")) or d == "None")),
    ("error-class-regex-pattern",
     "a pattern RE2 and Java's regex engine judge differently (or that DuckDB's optimizer compiles before the dialect's "
     "check): Spark's PatternSyntaxException is INVALID_PARAMETER_VALUE.PATTERN; owned by phase 6 (Java regular "
     "expressions)",
     lambda s, d, sql, f: "INVALID_PARAMETER_VALUE.PATTERN" in (s, d)),
    ("error-class-parser-rules",
     "Spark's parser (AstBuilder) rejects or accepts the statement with its own class (_LEGACY_ERROR_TEMP_00xx, "
     "UNSUPPORTED_FEATURE.*, PARSE_SYNTAX_ERROR) where the dialect's grammar decides otherwise; owned by phase 5 "
     "(grammar audit: implement or name-reject each rule)",
     lambda s, d, sql, f: "PARSE_SYNTAX_ERROR" in (s, d) or re.fullmatch(r"_LEGACY_ERROR_TEMP_00\d\d", s) is not None
     or f == "grammar_audit.sql" or d in ("UNSUPPORTED_FEATURE", "UNSUPPORTED_DATATYPE", "UNSUPPORTED_TYPED_LITERAL",
                                          "INVALID_SET_SYNTAX")),
    ("error-class-statements",
     "a statement other than a query (CREATE / INSERT / SHOW / DESCRIBE, functions defined by class name, the "
     "IDENTIFIER clause): its error is the catalog's or the command's, outside the strict rebind of SELECT; owned by "
     "phase 5 (statements and commands)",
     lambda s, d, sql, f: re.match(r"\s*(CREATE|INSERT|SHOW|DESC|DESCRIBE|ALTER|DROP|USE|SET|REFRESH|TRUNCATE)\b", sql, re.I)
     or re.search(r"identifier-clause|udf|udaf|show", f) is not None),
    ("error-class-runtime-checks",
     "a run-time error Spark raises with a class (overflow, invalid casts and inputs, write failures) where the dialect "
     "raises another or DuckDB's own; owned by phase 3 (ANSI and run-time errors)",
     lambda s, d, sql, f: s in ("ARITHMETIC_OVERFLOW", "NUMERIC_VALUE_OUT_OF_RANGE", "CAST_INVALID_INPUT",
                                "CONVERSION_INVALID_INPUT", "TASK_WRITE_FAILED", "INTERVAL_ARITHMETIC_OVERFLOW",
                                "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION", "_LEGACY_ERROR_TEMP_2159")
     or (s == "None" and d in ("CAST_OVERFLOW", "INTERVAL_ARITHMETIC_OVERFLOW"))),
    ("error-class-analysis-order",
     "Spark's analyzer reports another problem of the statement first (resolution before aggregation checks, the "
     "subquery and GROUP BY ALL checks, set-operation and window-frame checks) than DuckDB's binder, which stops at its "
     "first error; owned by phase 2 (analyzer parity in spark_strict)",
     lambda s, d, sql, f: s != "None" and d != "None"),
    ("error-class-duckdb-message",
     "DuckDB's own binder or run-time error reaches the user without a Spark class: the message has no mapping to "
     "Spark's class yet (phase 7, mapped case by case in SparkClassOfBinderMessage)",
     lambda s, d, sql, f: d == "None"),
]


def gate_id(detail, sql="", file=""):
    """The id of a failure of the phase 7 gates (generated names, spark_strict error classes / SQLSTATE), or None.
    They form their own scoreboard group (G), whatever else the case has; the owning phase is named where there is one."""
    if detail.startswith("generated names differ"):
        pairs = re.findall(r"""((?:"[^"]*"|'[^']*')) vs ((?:"[^"]*"|'[^']*'))""", detail)
        for ident, reason, test in NAME_RULES:
            for s, d in pairs:
                if test(s[1:-1], d[1:-1], sql, file):
                    return ident, reason
        return "names-open", NAMES_REASON
    if not detail.startswith("spark_strict error class:"):
        return None
    m = re.match(r"spark_strict error class: spark (\S+) \(\S+\), duckdb (\S+) \(\S+\)", detail)
    if m:
        for ident, reason, test in CLASS_RULES:
            if test(m.group(1), m.group(2), sql, file):
                return ident, reason
    return "error-class-open", CLASS_REASON


def classify(sql, detail, file="", config="", index=None, dialect="spark"):
    """(id, reason) of a FAIL, by its signature: the failure detail (and Spark's error class in it) first, the file and
    configuration only as the fallback."""
    global TIERS
    gate = gate_id(detail, sql, file)
    if gate:
        return gate
    if file == "grammar_audit.sql":
        return grammar_audit_id(sql, detail)
    if "UNSUPPORTED_FEATURE.SET_CONF" in detail:
        if TIERS is None:
            TIERS = _tiers()
        if TIERS.get(file, 3) >= 3:
            return ("conf-rejected", "a setting the dialect does not emulate is rejected by SET (plan 9.1); Spark accepts it")
        return ("conf-todo", "tier 1 / 2 setting not implemented yet (plan 9.2)")
    # only the type names differ (judge() tags these): the two types DuckDB cannot represent, or ANSI's result types
    tag = re.match(r"^(?:rows|column types) differ \[only type names differ: ([^\]]+)\]", detail)
    if tag and tag.group(1).startswith("interval"):
        return "types-interval", INTERVAL_REASON
    if tag and tag.group(1) == "timestamp_ntz":
        return "types-ntz", NTZ_REASON
    cls = spark_class(detail) or ""
    if is_ansi(file, config) and ansi_only(file, config, index, dialect):
        # ANSI's implicit casts: a different result type, or an analysis error (DATATYPE_MISMATCH) for a query the
        # non-ANSI rules accept, with the rows otherwise equal
        if tag or (cls.startswith("DATATYPE_MISMATCH") and not detail.startswith("rows where")):
            return "ansi-implicit-cast", ANSI_REASON
    if detail.startswith("rows where Spark raises a run-time error"):
        if re.search(r"(?=.*\bIN \(SELECT\b)(?=.*(GROUP BY|count\(\*\)))", sql, re.S | re.I) and "collectToPython" in detail:
            return "lenient-in-subquery-aggregate", (
                "an IN subquery over grouping columns in the select list of an aggregate query: Spark 3.5's planner "
                "fails (IllegalStateException: Couldn't find exists#..) when the query runs; spark_strict raises it, "
                "the lenient dialect returns the rows")
        for ident, reason, pattern in RUNTIME_ERRORS:
            if re.search(pattern, detail):
                return ident, reason
        return "runtime-error-other", ("Spark raises a run-time error for these values; the dialect returns a value (see "
                                       "the case for the error class)")
    if file.startswith("spark_corpus__"):
        # before the generic DESCRIBE rule: the column order of a view over a NATURAL / USING join, and statements that
        # fail because an earlier out-of-scope statement was rejected
        for ident, reason, sql_re, detail_re in CORPUS_RULES:
            if ident in ("corpus-join-column-order", "grammar-out-of-scope") and sql_re and \
                    re.search(sql_re, sql, re.S | re.I) and (not detail_re or re.search(detail_re, detail)):
                return ident, reason
    for ident, reason, sql_re, detail_re in RULES:
        if sql_re and not re.search(sql_re, sql, re.S | re.I):
            continue
        if detail_re and not re.search(detail_re, detail, re.S):
            continue
        return ident, reason
    # the rest of the failures that involve the two types DuckDB cannot represent: values (rows differ) and which
    # operations / casts are valid (errors, phases, classes)
    for family, pattern, plan in (("interval", r"\binterval\b|\bmake_(?:ym|dt)_interval\b", "9.4"), ("ntz", r"timestamp_ntz", "9.3")):
        if re.search(pattern, sql, re.I):
            name = "an INTERVAL range" if family == "interval" else "TIMESTAMP_NTZ"
            if detail.startswith("rows differ"):
                return f"{family}-values", (f"a value of {name} differs (casts to and from it, string rendering, "
                                            f"truncation, arithmetic): one DuckDB type for several Spark types (plan {plan})")
            return f"{family}-typing", (f"with {name} Spark accepts or rejects different operations and casts (or fails in "
                                        f"another phase) than the dialect's one type (plan {plan})")
    if file.startswith("spark_corpus__") and "ansi.enabled=true" in config and ansi_only(file, config, index, dialect):
        return "corpus-ansi", ("a PostgreSQL-derived corpus input under spark.sql.ansi.enabled=true (the ANSI half of the "
                               "configuration Spark's suite runs it with; spark.sql.legacy.interval.enabled is not "
                               "emulated) differs where the default configuration matches: ANSI casts, overflow and "
                               "invalid-input errors, type coercion; owner: phase 3 (ANSI mode)")
    if file.startswith("spark_corpus__"):
        for ident, reason, sql_re, detail_re in CORPUS_RULES:
            if sql_re and not re.search(sql_re, sql, re.S | re.I):
                continue
            if detail_re and not re.search(detail_re, detail, re.S):
                continue
            return ident, reason
        return "corpus-open", "difference from Spark found by a promoted Spark SQL test input, not yet fixed (see the case and docs/plans/spark-parity/known_differences.md)"
    if file == "generated_names.sql":
        return "names-generated", "Spark's generated column names (plan 9.5) are not implemented: a later statement cannot refer to them"
    if file == "settings__session_behaviour.sql":
        return "view-captures-settings", "Spark captures the settings in force when a view is created; the dialect expands views with the current settings"
    if file.startswith("types__"):
        matrix = file[len("types__"):].split("_")[0]
        return f"types-open-{matrix}", "difference from Spark found by the type matrix, not yet fixed (see the case and docs/plans/spark-parity/known_differences.md)"
    if file.startswith("settings__"):
        ident = "settings-" + file[len("settings__"):-len(".sql")]
        return ident, "the statement differs from Spark under this setting value (a missing feature or a bug, see the case)"
    if config:
        key = config.split("=")[0]
        return f"config-{key}", f"difference from Spark under {key}, found by rerunning the case files under the setting (workstream D)"
    return "unclassified", "no rule matches this failure: classify or fix it"


DETAIL_PREFIXES = "|".join(re.escape(p) for p in (
    "duckdb internal error", "LENIENT in strict mode", "rows where Spark raises", "error phase:", "error class:",
    "duckdb error:", "rows differ", "column types differ", "column names differ", "generated names differ",
    "spark_strict error class:", "setup failed:")) + r"|\d+ columns in Spark"


def parse(path, dialect):
    """{(file, config, index): (sql, detail)} of the FAIL blocks of a failures file."""
    out = {}
    if not path.exists():
        return out
    for block in re.split(r"\n(?=(?:FAIL|XFAIL|XPASS|LENIENT|PHASE|SKIP) \S+:\d+ )", path.read_text()):
        # the SQL can span lines (and contain blank lines): the detail is the last line that starts with a judge() prefix
        m = re.match(r"FAIL (\S+):(\d+) ?(\S*)\n  sql: (.*)\n  ((?:%s).*)" % DETAIL_PREFIXES, block, re.S)
        if not m:
            continue
        file, index, config, sql, detail = m.group(1), int(m.group(2)), m.group(3), m.group(4), m.group(5)
        out[(file, config, index)] = (sql, detail)
    return out


def ranges(numbers):
    numbers = sorted(numbers)
    parts, start, prev = [], None, None
    for n in numbers:
        if start is None:
            start = prev = n
        elif n == prev + 1:
            prev = n
        else:
            parts.append((start, prev))
            start = prev = n
    if start is not None:
        parts.append((start, prev))
    return [a if a == b else f"{a}-{b}" for a, b in parts]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--results", help="directory with failures.txt / failures_spark_strict.txt (default test/results)")
    ap.add_argument("--config-slug", default="", help="the --config slug this run used (entries of other configurations are kept)")
    ap.add_argument("--files", nargs="*", help="only these case files (glob on the folded name)")
    ap.add_argument("--baseline", help="results directory of the default configuration (no --config): a case that fails "
                    "there too is not attributed to ANSI's implicit casts")
    args = ap.parse_args()
    global BASELINE
    if args.baseline:
        base = Path(args.baseline).resolve()
        BASELINE = {(f, i, d) for d, name in (("spark", "failures.txt"), ("spark_strict", "failures_spark_strict.txt"))
                    for (f, c, i) in parse(base / name, d) if c == ""}
    results = Path(args.results).resolve() if args.results else RESULTS
    spark = parse(results / "failures.txt", "spark")
    strict = parse(results / "failures_spark_strict.txt", "spark_strict") or parse(results / "failures_strict.txt", "x")
    # (id, reason, file, config, dialects) -> [indexes]
    groups = defaultdict(list)
    import fnmatch
    for key in sorted(set(spark) | set(strict)):
        file, config, index = key
        if args.files and not any(fnmatch.fnmatchcase(file, g.replace("/", "__")) for g in args.files):
            continue
        # each dialect's failure is classified by its own detail; one entry for both when the ids agree
        ids = {d: classify(found[key][0], found[key][1], file, config, index, d)
               for d, found in (("spark", spark), ("spark_strict", strict)) if key in found}
        if len(set(ids.values())) == 1:
            ident, reason = next(iter(ids.values()))
            groups[(ident, reason, file, config, tuple(ids))].append(index)
        else:
            for d, (ident, reason) in ids.items():
                groups[(ident, reason, file, config, (d,))].append(index)
    lines = []
    unclassified = 0
    for (ident, reason, file, config, dialects), indexes in sorted(groups.items()):
        unclassified += len(indexes) if ident == "unclassified" else 0
        lines.append("[[xfail]]")
        lines.append(f'id = "{ident}"')
        lines.append(f'reason = "{reason}"')
        lines.append(f'file = "{file}"')
        lines.append(f'config = "{config}"')  # "" = the default configuration only
        if len(dialects) == 1:
            lines.append(f'dialects = ["{dialects[0]}"]')
        lines.append("cases = [" + ", ".join(f'"{r}"' if isinstance(r, str) else str(r) for r in ranges(indexes)) + "]")
        lines.append("")
    text = "\n".join(lines)
    total = sum(len(v) for v in groups.values())
    print(f"{total} failing cases in {len(groups)} entries, {unclassified} unclassified", file=sys.stderr)
    if not args.write:
        print(text)
        return
    # keep the entries of files this run did not cover
    kept = []
    if XFAIL.exists():
        covered = {k[2] for k in groups} | {f.replace("/", "__") for f in (args.files or []) if "*" not in f}
        block = []
        for line in XFAIL.read_text().splitlines():
            if line.startswith("[[xfail]]") and block:
                kept.append(block)
                block = []
            block.append(line)
        if block:
            kept.append(block)
        D_PREFIXES = ("ansi.enabled=true", "session.timeZone=America-Los_Angeles", "decimalOperations.allowPrecisionLoss=false")

        def replaced(block):
            file = next((l.split('"')[1] for l in block if l.startswith("file = ")), None)
            if file not in covered:
                return False
            config = next((l.split('"')[1] if l.count('"') >= 2 else "" for l in block if l.startswith("config = ")), "")
            if args.config_slug:
                return config == args.config_slug or config.startswith(args.config_slug + "_")
            # the default configuration: the entries of the workstream D runs stay (settings files have matrices of their own)
            return file.startswith("settings__") or not config.startswith(D_PREFIXES)
        kept = [b for b in kept if not replaced(b) and any(l.startswith("[[xfail]]") for l in b)]
    header = ("# Expected failures (see docs/plans/spark-parity-testing.md section 5.5). Generated by\n"
              "# scripts/xfail_from_failures.py from the failures of test/run_duckdb.py; an entry that matches a case\n"
              "# which passes makes the run fail (XPASS), an entry that matches no failing case is stale.\n\n")
    XFAIL.write_text(header + "\n".join("\n".join(b).rstrip() + "\n" for b in kept) + ("\n" if kept else "") + text)
    print(f"wrote {XFAIL}", file=sys.stderr)


if __name__ == "__main__":
    main()
