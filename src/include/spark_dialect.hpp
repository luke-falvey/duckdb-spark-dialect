//===----------------------------------------------------------------------===//
// spark_dialect: Spark SQL (3.5) dialect for DuckDB
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/peg/matcher.hpp"
#include "duckdb.hpp"
#include "duckdb/parser/peg/dialect_extension.hpp"
#include "duckdb/parser/peg/tokenizer/tokenizer.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/function/scalar_function.hpp"
#include <functional>

namespace duckdb {

class FunctionExpression;

//! Name of the catalog schema that holds the Spark function library.
static constexpr const char *SPARK_SCHEMA = "spark";

//! Tokenizer that applies Spark's lexical rules, then rewrites the token stream into tokens the
//! DuckDB-based grammar understands (see spark_tokenizer.cpp).
class SparkTokenizer final : public Tokenizer {
public:
	SparkTokenizer(const PEGKeywordHelper &keyword_helper, bool strict_p)
	    : Tokenizer(keyword_helper), strict(strict_p) {
	}
	bool TokenizeInput(TokenizerBehavior &behavior) const override;

protected:
	bool IsQuotedIdentifierDelimiter(char c) const override {
		return c == '`';
	}

	//! `spark_strict`: reject constructs Spark does not have
	bool strict;
};

//! Rewrite the tokens of a whole query (all statements) in place.
void SparkRewriteTokens(vector<MatcherToken> &tokens, bool strict, bool incomplete_tail = false);

//! Lexical Spark settings, which the tokenizer cannot read (it has no connection): a statement whose text they change
//! is parsed again with them in effect (see ReparseWithLexSettings in spark_grammar.cpp)
enum SparkLexFlag : int {
	//! a statement is being parsed again (no further reparse)
	SPARK_LEX_REPARSE = 1,
	//! spark.sql.parser.escapedStringLiterals: string literals are taken as written (no unescaping)
	SPARK_LEX_ESCAPED_STRING_LITERALS = 2,
	//! spark.sql.ansi.doubleQuotedIdentifiers (with ANSI mode): "x" is an identifier
	SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS = 4,
	//! spark.sql.legacy.fromDayTimeString.enabled: day-time interval literals (INTERVAL '...' DAY TO HOUR) are read
	//! with the legacy pattern of IntervalUtils.parseDayTimeLegacy
	SPARK_LEX_LEGACY_DAY_TIME = 8,
	//! spark.sql.legacy.keepPartitionSpecAsStringLiteral: a partition spec's literal is its text as written
	SPARK_LEX_KEEP_PARTITION_SPEC = 16,
	//! spark.sql.legacy.parseNullPartitionSpecAsStringLiteral: PARTITION (p = null) is the string 'null'
	SPARK_LEX_NULL_PARTITION_SPEC_STRING = 32
};
int SparkCurrentLexFlags();
//! spark_strict: a double-quoted text the tokenizer found where Spark wants a name, in [start, end) of the source
bool SparkPendingQuotedName(const string *source, idx_t start, idx_t end, string &text);
//! The ${...} references outside string literals in [start, end) of the last tokenized SQL, as (offset, length)
//! (spark.sql.variable.substitute substitutes them in the statement's text and parses it again)
vector<pair<idx_t, idx_t>> SparkPendingVariables(const string *source, idx_t start, idx_t end);
//! A SET / RESET key written with ${...}: the substituted key (INVALID_SET_SYNTAX when it is no key SetCommand takes)
string SparkSubstitutedConfKey(ClientContext &context, const string &key, bool reset = false);
//! The number of non-empty statements in the last tokenized SQL
idx_t SparkTokenizedStatements();
//! The source span [start, end) of the tokenized statement that starts at `start` (its first token's offset, up to its
//! `;` or the end of the input); false for a statement that does not start one (a nested CTAS / PREPARE body)
bool SparkStatementSpan(const string *source, idx_t start, idx_t &end);
//! The span of the tokenized statement `offset` lies in
bool SparkEnclosingStatementSpan(const string *source, idx_t offset, idx_t &start, idx_t &end);
//! The statement `text` parsed in the connection's dialect while a statement of kind `type` is bound (its text with a
//! function's `*` argument written out as columns, spark_semantics.cpp ExpandStarCalls)
unique_ptr<SQLStatement> SparkParseExpandedStatement(ClientContext &context, const string &text, StatementType type,
                                                     const set<idx_t> &star_columns);
//! Java's Double.toString (Float.toString with is_float; spark_format_string.cpp)
string SparkJavaDoubleString(double value, bool is_float);
//! The prefix of a double-quoted CREATE VIEW column name the tokenizer passes on for StatementPost to judge
static constexpr const char *SPARK_QUOTED_VIEW_COLUMN = "__spark_dq_view_column:";
//! the qualifier of a LATERAL (SELECT *) star without FROM, whose item the grammar drops
static constexpr const char *SPARK_LATERAL_STAR = "__spark_lateral_star";
//! The name that stands for Spark's empty identifier (`` and a column named by an empty string): DuckDB's tokenizer
//! rejects a zero-length quoted identifier and its binder reads an empty alias as none. A result column of this name
//! is renamed to "" after binding (SparkResultNames).
static constexpr const char *SPARK_EMPTY_NAME = "__spark_empty_name";

//! The prefix of a struct field name Spark repeats in one struct (named_struct('a', 1, 'a', 2)): DuckDB's STRUCT field
//! names are unique, so each repeated field is named __spark_dup_<position>_<name>
static constexpr const char *SPARK_DUP_FIELD_PREFIX = "__spark_dup_";

//! A name as Spark shows it: the empty-name placeholder is "", a repeated field's placeholder its name
inline string SparkVisibleName(const string &name) {
	if (name.size() > 13 && name[0] == '_' && name.compare(0, 12, SPARK_DUP_FIELD_PREFIX) == 0) {
		auto sep = name.find('_', 12);
		if (sep != string::npos && sep > 12 && name.find_first_not_of("0123456789", 12) == sep) {
			return SparkVisibleName(name.substr(sep + 1));
		}
	}
	return name == SPARK_EMPTY_NAME ? string() : name;
}

//! Spark's names of a struct's fields, with a repeated name (case-insensitive) as its placeholder
inline void SparkStructFieldNames(vector<string> &names) {
	for (idx_t i = 0; i < names.size(); i++) {
		if (names[i].empty()) {
			names[i] = SPARK_EMPTY_NAME;
		}
	}
	vector<bool> repeated(names.size(), false);
	for (idx_t i = 0; i < names.size(); i++) {
		for (idx_t j = i + 1; j < names.size(); j++) {
			if (StringUtil::CIEquals(names[i], names[j])) {
				repeated[i] = repeated[j] = true;
			}
		}
	}
	for (idx_t i = 0; i < names.size(); i++) {
		if (repeated[i]) {
			names[i] = string(SPARK_DUP_FIELD_PREFIX) + to_string(i) + "_" + names[i];
		}
	}
}

//! max / min of a FLOAT / DOUBLE keeping the first of equal values like Spark (spark_aggregates.cpp)
AggregateFunction SparkFloatMaxMin(bool max, const LogicalType &type);

//! max_by / min_by: Spark's MaxBy / MinBy, the later of tied orderings winning (spark_aggregates.cpp)
AggregateFunction SparkMaxMinBy(bool max, const LogicalType &value_type, const LogicalType &key_type);

//! The text of the statement being bound (set by the pre-bind hook, read by the post-bind hook): the names the query
//! spells, which tell DuckDB's generated names (a_1 for a duplicate a) from written ones
class SparkStatementTextState final : public ClientContextState {
public:
	string text;
	static SparkStatementTextState &Get(ClientContext &context) {
		return *context.registered_state->GetOrCreate<SparkStatementTextState>("spark_statement_text");
	}
};
//! The select items of the statement being bound that are conditionals the user wrote (If, CaseWhen, Coalesce and
//! the functions Spark replaces by them), collected before it is bound: a select item's bound root carries its column
//! name instead of the conditional mark (ExpressionBinder::Bind copies the parsed alias), and its parsed node's location
//! (SparkUserConditional)
class SparkUserConditionalState final : public ClientContextState {
public:
	//! a named select item's location -> (its name, whether it is a conditional the user wrote); a view's items index
	//! the view's own text, so only a location and name that both match decide
	unordered_map<idx_t, std::pair<string, bool>> roots;
	static SparkUserConditionalState &Get(ClientContext &context) {
		return *context.registered_state->GetOrCreate<SparkUserConditionalState>("spark_user_conditionals");
	}
};
//! The DECIMAL type of a Spark decimal literal (1E2BD: DECIMAL(3,0)) and its value without exponent in `plain`;
//! DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION beyond 38 digits
string SparkDecimalLiteralType(const string &number, string &plain);
//! Is the (upper case) word one of the keywords Spark reserves under spark.sql.ansi.enforceReservedKeywords?
bool SparkAnsiReservedKeyword(const string &upper);
//! While it lives, the TIMESTAMP keyword parsed on this thread is TIMESTAMP whatever spark.sql.timestampType says (a
//! type text DuckDB wrote, parsed again)
class SparkTimestampTypeGuard {
public:
	SparkTimestampTypeGuard();
	~SparkTimestampTypeGuard();

private:
	bool previous;
};
bool SparkTimestampTypeSuppressed();
//! Sets the lexical flags of this thread while it lives
class SparkLexFlagsGuard {
public:
	explicit SparkLexFlagsGuard(int flags);
	~SparkLexFlagsGuard();

private:
	int previous;
};

//! Drops the pending state of the texts tokenized while it lives (the reparse of one statement in
//! ReparseWithLexSettings) when it ends; the state of every text is kept apart by the text, so the outer one keeps its
class SparkPendingStateGuard {
public:
	SparkPendingStateGuard();
	~SparkPendingStateGuard();

private:
	idx_t sequence;
};

//! The matcher of the TopLevelStatement rule (SparkStatementMatcher, spark_grammar.cpp): `inner` is the grammar's own
//! rule, SpTopLevelStatement, set when the matchers are built (SparkMatcherFactory)
class SparkStatementMatcherBase : public AtomicMatcher {
public:
	SparkStatementMatcherBase() : AtomicMatcher(MatcherType::CUSTOM) {
	}
	optional_ptr<const Matcher> inner;
};

class SparkDialect final : public DialectExtension {
public:
	//! `strict` registers `spark_strict`, which rejects SQL that Spark 3.5 rejects; `spark` is lenient
	explicit SparkDialect(bool strict);
	void ApplyGrammarChanges(GrammarChangesInput &input) override;
	unique_ptr<Tokenizer> CreateTokenizer(CreateTokenizerInput &input) override;
	unique_ptr<MatcherFactory> CreateMatcherFactory(CreateMatcherFactoryInput &input) override;

private:
	bool strict;
};

//! Spark functions can raise errors (invalid input, malformed data), which DuckDB requires to be declared
inline void RegisterFallible(ExtensionLoader &loader, ScalarFunction function) {
	function.SetFallible();
	loader.RegisterFunction(std::move(function));
}

//! The types of CHAR(n) and VARCHAR(n) columns: a VARCHAR with the alias spark_char / spark_varchar and n as its modifier.
//! Two types of one alias are equal when their modifiers are, and one without modifiers equals them all, so a single
//! registration of a cast serves every length (DuckDB's cast map hashes a type by its id: an entry per length would be
//! compared with at every lookup of a VARCHAR's casts, that is for every string argument of every overload)
LogicalType SparkCharType(idx_t length);
LogicalType SparkVarcharType(idx_t length);
//! the n of a CHAR(n) / VARCHAR(n) column's type, or -1 for every other type
int64_t SparkCharLength(const LogicalType &type);
int64_t SparkVarcharLength(const LogicalType &type);
bool IsSparkCharVarchar(const LogicalType &type);
//! the casts of the CHAR(n) / VARCHAR(n) columns in database files of earlier builds, before a statement is bound
void SparkRegisterStoredCharTypes(ClientContext &context);

//! Register the Spark function library in the `spark` schema.
void RegisterSparkFunctions(ExtensionLoader &loader);
void RegisterSparkMacros(ExtensionLoader &loader);
//! an aggregate the dialect defines as a macro (lower-case name)
bool IsSparkMacroAggregate(const string &lower_name);
//! the body of macro aggregate `lower_name` for `call`'s arguments, with the call's DISTINCT and FILTER put on the
//! aggregates of the body; null when no overload fits
unique_ptr<ParsedExpression> ExpandSparkMacroAggregate(const string &lower_name, const FunctionExpression &call);
void RegisterSparkAggregates(ExtensionLoader &loader);
//! spark.sql.ansi.enabled (the `spark_ansi_enabled` setting): overflow, invalid casts, division by zero and invalid
//! array indexes are errors instead of NULL / wrap-around
bool SparkAnsiEnabled(ClientContext &context);

//! ANSI: the decimal sum / avg of an ungrouped aggregate or a window raises NUMERIC_VALUE_OUT_OF_RANGE (not
//! ARITHMETIC_OVERFLOW) when its total does not fit; the plan pass swaps the function for that variant
void SparkUngroupedDecimalAggregate(BoundAggregateFunction &function, bool ansi);
//! a decimal sum / avg beside one DISTINCT column set of an ungrouped aggregate: summed per distinct key first
bool SparkKeyedDecimalAggregate(BoundAggregateFunction &function, const vector<LogicalType> &key_types, bool ansi);
void SparkCollectSetDistinctInput(BoundAggregateFunction &function, const LogicalType &type);
//! Spark's XxHash64Function.hash(value, type, 42) per row (spark_library.cpp); valid[i] is false for a NULL row
void SparkXxHash64Rows(Vector &input, idx_t count, uint64_t *hashes, bool *valid);
//! Java 17's String.toUpperCase in the en_US locale (spark_library.cpp)
string SparkJavaUpperCase(const string &s);
//! HyperLogLog++'s update of every non-NULL row of input into one state's 2^p one-byte registers
void SparkHllAddRows(Vector &input, idx_t count, uint8_t *registers, int p);
void RegisterSparkFormatString(ExtensionLoader &loader);
void RegisterSparkTypeRules(ExtensionLoader &loader);
void RegisterSparkLibrary(ExtensionLoader &loader);
void RegisterSparkDatetime(ExtensionLoader &loader);
void RegisterSparkHashes(ExtensionLoader &loader);
void RegisterSparkFormats(ExtensionLoader &loader);
void RegisterSparkJsonPath(ExtensionLoader &loader);
void RegisterSparkExtras(ExtensionLoader &loader);
void RegisterSparkIntervals(ExtensionLoader &loader);
void RegisterSparkCasts(ExtensionLoader &loader);
//! the cast function of the casts Spark's analyzer rejects between an interval / TIMESTAMP_NTZ alias and another type
bool SparkRejectedAliasCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters);
BoundCastInfo SparkNtzToTimestampBind(BindCastInput &input, const LogicalType &source, const LogicalType &target);
void RegisterSparkConf(ExtensionLoader &loader);
//! Settings that change how a statement is analyzed (spark_semantics.cpp)
void RegisterSparkSemantics(ExtensionLoader &loader);
void RegisterSparkCatalog(ExtensionLoader &loader);
//! Spark's simpleString of a type (spark_functions.cpp)
string SparkTypeNameOf(const LogicalType &type);
//! Whether a select item's alias is the column name Spark generates for it (spark_grammar.cpp)
bool SparkIsGeneratedAlias(const ParsedExpression &item);
//! Does a parsed expression call one of Spark's aggregate functions (outside windows and subqueries)?
bool SparkContainsAggregate(const ParsedExpression &expr);
//! Names the fields of Spark row constructors `(a, b)` in `expr` (CreateStruct's rule; see spark_grammar.cpp)
void SparkNameRows(unique_ptr<ParsedExpression> &expr);

//! Spark's ANSI interval types (YearMonthIntervalType / DayTimeIntervalType with a start and end field, 0 YEAR,
//! 1 MONTH, 2 DAY, 3 HOUR, 4 MINUTE, 5 SECOND) are alias types of DuckDB's INTERVAL named after the range
//! (spark_interval_day_to_second). A plain INTERVAL has unknown range after storage.
string SparkIntervalAlias(int start, int end);
LogicalType SparkIntervalType(int start, int end);
LogicalType SparkCalendarIntervalType();
bool IsCalendarInterval(const LogicalType &type);
//! the range of an interval alias type; false for a plain INTERVAL or any other type
bool SparkIntervalRange(const LogicalType &type, int &start, int &end);
//! Whether java.util.regex compiles a pattern
bool SparkRegexCompiles(const string &pattern);
//! The pattern with which DuckDB's regexp functions (RE2) match any subject as java.util.regex matches `pattern`; false
//! when there is none. groups: a group is read; all: every match, not only the first
bool SparkRe2Pattern(const string &pattern, bool groups, bool all, string &re2);
//! String.matches; false for a pattern that does not compile
bool SparkRegexMatches(const string &pattern, bool insensitive, const string &text);
//! The BINARY a STRING value was cast from (CAST(bin AS STRING)), or null: functions of the bytes read them from it
//! (a VARCHAR is valid UTF-8, the cast replaced malformed bytes with U+FFFD; Spark's string keeps them). Also a
//! CASE / IF / COALESCE with such a branch. On a result it has taken the parts of e: the caller replaces e by it.
unique_ptr<Expression> SparkBinaryOfCastString(ClientContext &context, unique_ptr<Expression> &e);
//! the cast of an interval value to `target` (an interval alias): the value is kept; into a range it must belong to the
//! range's family (a conversion error otherwise)
BoundCastInfo SparkIntervalAliasCastInfo(const LogicalType &source, const LogicalType &target);
//! `text` read as Spark reads a string cast to INTERVAL <start> [TO <end>] (also its literal, INTERVAL '1' DAY)
bool SparkParseIntervalRangeString(const string &text, int start, int end, interval_t &out);
//! "interval day to second" (Spark's simpleString of the range)
string SparkIntervalTypeName(int start, int end);
//! Spark's DataType.sql spelling of a type (generated column names)
string SparkTypeSQL(const LogicalType &type);
//! Spark's column name of an interval literal, from interval_typed's arguments (spark_functions.cpp)
bool SparkIntervalLiteralName(const ParsedExpression &literal, const string &range, string &out);
string SparkIntervalRangeName(int start, int end);

//! The value of a Spark setting in this connection (the value set by `SET`, else Spark's default; empty if the key is
//! unknown), read at bind time by the functions a setting changes (spark_conf.cpp)
string SparkConfGet(ClientContext &context, const string &key);
//! A Spark fact recorded on a catalog entry when it was created (`spark.provider`, ...; spark_catalog.cpp), or ""
string SparkTag(const CatalogEntry &entry, const string &key);
bool SparkHasTag(const CatalogEntry &entry, const string &key);
//! a TIMESTAMP by a datetime pattern, with the offset of the session zone (spark_functions.cpp)
unique_ptr<Expression> SparkFormatSessionTimestamp(ClientContext &context, unique_ptr<Expression> value,
                                                   const string &pattern);
//! Registers the connection's Spark settings state, which rebinds prepared statements whose bind-time settings changed
void SparkConfTrackStatements(ClientContext &context);
//! spark_strict: DuckDB's type errors of a statement are reported as DATATYPE_MISMATCH (spark_functions.cpp)
void SparkTrackErrorClasses(ClientContext &context);
//! the statement being bound has an IN subquery under ANSI: DuckDB's type unification promotes a string with
//! AnsiTypeCoercion's rules in every context of it (spark_types.cpp; set by the pre-bind pass, cleared after the bind)
bool SparkAnsiStringCombineEverywhere(ClientContext &context);
void SparkSetAnsiStringCombine(ClientContext &context, bool value);
//! The sample_rate that marks TABLESAMPLE (n ROWS), a limit in Spark
constexpr double SPARK_SAMPLE_ROWS = -2.0;
//! Static checks of `SET key = value` (raises ParserException-like errors; see spark_conf.cpp)
void SparkConfCheck(const string &key, const string &value, ClientContext *context = nullptr);
void SparkConfCheckStatic(const string &key, ClientContext *context = nullptr);
//! The ${name} references of Spark's variable substitution replaced by the session's settings (when enabled)
string SparkSubstituteVariables(ClientContext &context, const string &input);
//! What SparkUnescape puts between `$` and `{` for `$\{` in a string literal: Spark substitutes ${...} before it
//! unescapes, so the escaped brace is no reference (SparkSubstituteVariables turns it back into `${`)
constexpr char ESCAPED_BRACE = '\x01';
//! A Spark session time zone id as a time zone name for DuckDB's TimeZone setting (empty: use it as is)
string SparkNormalizeTimeZone(const string &id);
enum class ZoneOffsetForm : uint8_t { NONE, VALID, INVALID };
//! An offset-form zone id (+05:30, -0800, GMT+5, UTC-07:00, UT+1): VALID with its custom ICU id, INVALID when Java's
//! ZoneId.of rejects it (+19:00, GMT+19), NONE for anything else
ZoneOffsetForm SparkParseZoneOffset(const string &id, string &canonical);
//! Exact region id. Include Java-only ids when validating a suffix that will not be used for conversion.
bool SparkIsRegionZoneId(const string &id, bool include_validation_only = false);
//! A zone id ZoneId.of rejects because of its case (utc, america/los_angeles, gmt+5) that ICU accepts
bool SparkZoneIdCaseMismatch(const string &id);
//! ZoneId.of (with Spark's short ids) accepts the id
bool SparkZoneIdKnown(const string &id);
bool SparkConfBool(ClientContext &context, const string &key);
class TableRef;
//! A FROM subquery written with LATERAL (the grammar marks it; DuckDB's transformer drops the keyword)
void SparkMarkWrittenLateral(TableRef &ref);
bool SparkIsWrittenLateral(const TableRef &ref);
//! Spark's default of a registered setting (empty if the key is unknown)
string SparkConfGetDefault(const string &key);
//! The session's value of a setting, also while the query of a view is bound (where SparkConfGet reads the view's)
string SparkConfGetSession(ClientContext &context, const string &key);
//! While the query of a view is bound: the value the view captured for `key` (true), else false
bool SparkConfViewOverride(ClientContext &context, const string &key, string &value);
//! The settings a view created now captures (the argument of spark_view_settings)
string SparkConfCaptureForView(ClientContext &context, bool temporary);
//! creating_view: the statement creates a view (its own settings wrapper is no nesting level)
void SparkConfClearViewSettings(ClientContext &context, bool creating_view = false);
//! A DECIMAL as java.math.BigDecimal renders it: toString() (1E-7 below 1e-6), or toPlainString() with `plain`
string SparkDecimalString(const Value &value, bool plain);
string SparkScalarString(const Value &value);
//! The parser names a TIMESTAMP literal of a session zone other than UTC (or with a zone or offset of its own) by
//! its text; SparkResultNames (post-bind) resolves the texts noted here with the zone rules, as Spark's name does
void SparkNoteZonedTimestampLiteral(ClientContext &context, const string &text);
bool SparkIsZonedTimestampLiteral(ClientContext &context, const string &text);
bool SparkHasZonedTimestampLiterals(ClientContext &context);
bool SparkConfEquals(ClientContext &context, const string &key, const string &expected);
//! spark.sql.parser.quotedRegexColumnNames: the columns a quoted regex matched when its COLUMNS expansion was bound
//! (key: "i" or "s" for the case sensitivity, then the pattern), for the name of a function call over the expansion.
//! Recorded and read on the binding thread; SparkRegexColumnNameMarker is the parser's placeholder in that name.
//! The key: the case flag, the pattern, then where the name was written (one key per written regex)
string SparkRegexColumnKey(bool insensitive, const string &pattern, const string &written_at);
bool SparkParseRegexColumnKey(const string &key, bool &insensitive, string &pattern);
//! index: the column's position in the FROM clause's columns (an index that does not increase starts the list
//! again); name null: no match
void SparkNoteRegexColumnMatch(const string &key, int64_t index, const string *name);
bool SparkRegexColumnMatches(const string &key, vector<string> &names);
//! After SparkResultNames used them, for each statement (thread-local, so nothing stays for the next one)
void SparkClearRegexColumnMatches();
string SparkRegexColumnNameMarker(const string &key);
string SparkResolveRegexColumnNames(const string &name);

//! Functions in the `spark` schema. The parser routes calls to these names into that schema.
bool IsSparkOverride(const string &lower_name);
void AddSparkOverride(const string &lower_name);
//! After the extension registered its functions: IsSparkOverride reads without a lock from then on
void FreezeSparkOverrides();
//! Spark 3.5 built-in function names (spark_function_names.hpp)
bool IsSparkFunction(const string &lower_name);
//! spark_strict: whether argument `position` of Spark function `lower_name` has argument types Spark's analyzer
//! rejects (src/spark_arg_types.inc); such arguments are wrapped in check_arg
bool HasArgTypeRule(const string &lower_name, idx_t position);
//! the lenient dialect: the rule of this slot rejects a misleading argument shape (owner decision D11,
//! D11RejectedKindShape), so the argument is wrapped in check_arg in both dialects
bool HasD11ArgTypeRule(const string &lower_name, idx_t position);
//! the strict-only rule of this slot accepts every value of a call to `constructor` (array, map, named_struct, ...)
bool ArgTypeRuleAcceptsConstructor(const string &lower_name, idx_t position, const string &constructor);
//! Whether argument `position` of a call of Spark function `lower_name` with `arity` arguments has a declared input
//! type (src/spark_arg_specs.inc, from the expression's inputTypes): the argument is wrapped in check_arg, which casts
//! it as Spark's analyzer does and, in spark_strict, rejects a type Spark rejects
bool HasArgTypeSpec(const string &lower_name, idx_t arity, idx_t position);
//! Whether any argument of `lower_name` has a row in spark_arg_specs.inc or spark_arg_types.inc (one lookup per call)
bool HasArgTypeRows(const string &lower_name);
//! A string / boolean / small integer literal that the declared type of this argument accepts as it is: check_arg
//! would hand it back unchanged, so it is not wrapped
bool ArgSpecAcceptsLiteral(const string &lower_name, idx_t arity, idx_t position, LiteralKind kind, const string &text);
//! Spark functions whose expression is not foldable even when all its arguments are (Expression.foldable of the
//! class: nvl, ifnull, left, aggregates, higher-order functions, ...; src/spark_foldable.inc)
bool SparkFunctionNotFoldable(const string &lower_name);
//! Spark's ToNumberParser format check (to_number, try_to_number, to_char): [INVALID_FORMAT.*] (spark_extras.cpp)
void CheckSparkNumberFormat(const string &format);
//! An argument Spark's analyzer requires to be foldable, or a literal (src/spark_foldable.inc)
struct SparkConstantArgument {
	const char *function;
	uint8_t arity;
	uint8_t position;
	bool literal;
	const char *error; // Spark's error class for another argument ("": DATATYPE_MISMATCH.NON_FOLDABLE_INPUT)
};
const SparkConstantArgument *FindSparkConstantArgument(const string &lower_name, idx_t arity, idx_t position);
bool HasSparkConstantArguments(const string &lower_name);
//! Spark's error class for an untyped NULL literal in this argument, or nullptr (src/spark_foldable.inc, from Spark's
//! answers with NULL in each argument)
const char *FindSparkNullArgumentError(const string &lower_name, idx_t arity, idx_t position);
//! The alias of the constant TRUE a Spark view's settings row binds to (spark_view_settings). It starts with a control
//! character, so only a quoted alias holding that byte, which no real query writes, can produce it.
inline const string &SparkViewSettingsRowAlias() {
	static const string alias("\x01spark_view_settings");
	return alias;
}
bool IsSparkIntString(const string &text);
//! The INT a string converts to with Spark's ANSI cast (UTF8String.toIntExact), false when it does not
bool SparkIntStringValue(const string &text, int32_t &value);
//! timestampadd / timestampdiff (and 3-argument dateadd / date_add / datediff / date_diff) with an unquoted unit:
//! the call rewritten for the `spark` schema, or nullptr (spark_functions.cpp)
unique_ptr<ParsedExpression> SparkDatetimeUnitCall(const string &lower_name, FunctionExpression &func);
//! The parse_datetime kernel for one string (flags as there; false: NULL), for the readers of nested JSON values
bool SparkParseDatetimeText(ClientContext &context, const string &text, const string &pattern, int32_t flags,
                            timestamp_t &result);
//! Under the LEGACY parser policy, a pattern SimpleDateFormat rejects ("Illegal pattern character"): the JSON / CSV
//! readers then read every value as they do when the format fails, with their default conversion
bool SparkLegacyPatternRejected(ClientContext &context, const string &pattern);
bool SparkReadDateText(const string &text, date_t &result);
//! SparkParseDatetimeText for many strings: the settings are read once
class SparkDatetimeTextParser {
public:
	SparkDatetimeTextParser(ClientContext &context, int32_t flags);
	~SparkDatetimeTextParser();
	bool Parse(const string &text, const string &pattern, timestamp_t &result);

private:
	struct State;
	unique_ptr<State> state;
};
//! Spark's TIMESTAMP_NTZ -> TIMESTAMP move of a wall clock of `zone` out of a DST gap, answered from the process-wide
//! offset tables (spark_functions.cpp). Normalize() false: the tables cannot answer (a chunk of time not learned yet, out
//! of their range), the caller uses the general expression. The tables stay share-locked until Finish(), which must be
//! called before any expression is evaluated; it learns the missing chunks for later calls.
class SparkWallNormalizer {
public:
	SparkWallNormalizer(ClientContext &context, const string &zone);
	~SparkWallNormalizer();
	bool Normalize(int64_t wall, int64_t &local);
	void Finish();

private:
	struct State;
	unique_ptr<State> state;
};
//! Bind an ad-hoc kernel (a ScalarFunction that is not in the catalog) so that plans using it can be copied
unique_ptr<Expression> BindSparkKernel(ClientContext &context, ScalarFunction function,
                                       vector<unique_ptr<Expression>> args);
//! Macros that use an argument inside a lambda have a variant `<name>__sq` for calls with a subquery argument
//! (spark_macros.cpp); the grammar renames such calls
static constexpr const char *SUBQUERY_MACRO_SUFFIX = "__sq";
void AddSubqueryMacro(const string &lower_name);
bool IsSubqueryMacro(const string &lower_name);
//! A dispatcher's bind against arguments that contain a (not copyable) subquery: the arguments are evaluated once, by
//! invoke(), and the bind sees references to them
unique_ptr<Expression> BindSharingSubqueries(FunctionBindExpressionInput &input, const function_bind_expression_t &bind);

//! array(...)[index] as the dialect binds it written inline, under the current conf and tags included: `base` is the
//! bound array constructor (list_value(...), or the constant list array() / array(NULL) folds to), `index` the bound
//! user index (no spark_ansi_index wrapping). For passes that inline an array constructor into a subscript.
unique_ptr<Expression> SparkConstructorItem(ClientContext &context, unique_ptr<Expression> base,
                                            unique_ptr<Expression> index);
//! Spark's Expression.nullable == false (an allow-list): the one nullability table of the dialect's rules
bool SparkNonNullable(const Expression &expr);
//! Whether each item of a bound select list is not nullable to Spark (its columns over VALUES without a NULL)
vector<bool> SparkNonNullableItems(LogicalOperator &plan);
//! The columns of a table with a DEFAULT, and its text as written
vector<pair<string, string>> SparkColumnDefaults(const CatalogEntry &entry);
//! ALTER TABLE ... ALTER COLUMN of a partition column is an error: Spark looks among the data columns only
void SparkCheckDataColumn(const CatalogEntry &entry, const string &column_name);

//! How Spark brings a column's DEFAULT to the column's type (ResolveDefaultColumns.coerceDefaultValue): as it is, by an
//! up-cast, or a literal by a TRY cast that must give a value; REJECT is INVALID_DEFAULT_VALUE.DATA_TYPE
enum class SparkDefaultCoercionKind { SAME, UP_CAST, LITERAL_CAST, REJECT };
SparkDefaultCoercionKind SparkDefaultValueCoercion(const LogicalType &source, const LogicalType &target);

//! Spark's Cast.forceNullable: a cast of a value that is not NULL may be NULL
bool SparkCastMayBeNull(const LogicalType &from, const LogicalType &to);

} // namespace duckdb
