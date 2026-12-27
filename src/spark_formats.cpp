//===----------------------------------------------------------------------===//
// Spark functions around data formats and sketches: from_json / schema_of_json, from_csv / to_csv /
// schema_of_csv, sentences, bitmaps, HLL sketches, monotonically_increasing_id.
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"
#include "spark_csv.hpp"
#include "spark_json.hpp"
#include <regex>

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/list.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/types/time.hpp"
#include "utf8proc.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include "utf8proc_wrapper.hpp"

namespace duckdb {

//! the Spark string of a scalar value (spark_functions.cpp)
string SparkScalarString(const Value &value);

namespace {

using ExprP = unique_ptr<Expression>;

bool InStrictDialect(ClientContext &context) {
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	return dialect.has_value() && *dialect == "spark_strict";
}

//===----------------------------------------------------------------------===//
// Spark DDL type strings: "a INT, b ARRAY<STRING>" / "STRUCT<a: INT>" / "MAP<STRING, INT>"
//===----------------------------------------------------------------------===//
struct DDLParser {
	explicit DDLParser(string text_p) : text(std::move(text_p)) {
	}
	string text;
	idx_t pos = 0;
	//! the names of the top-level struct fields declared TIMESTAMP_NTZ (one DuckDB type with TIMESTAMP, but Spark reads
	//! them with timestampNTZFormat, never with a zone)
	vector<string> ntz_fields;
	//! the paths (field names, "[]" for an array element, "{}" for a map value, joined by "/") of every TIMESTAMP_NTZ
	vector<string> ntz_paths;
	vector<string> path;
	idx_t fields_depth = 0;
	//! from_json reads an interval field as text and converts it afterwards: with this set, Type() returns VARCHAR for
	//! an interval at the top level and records the field's interval type here
	bool intervals_as_string = false;
	vector<pair<string, LogicalType>> interval_fields;
	//! spark_strict: CHAR / VARCHAR in a schema string is Spark's UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING
	//! (CharVarcharUtils.failIfHasCharVarchar; the lenient dialect reads them as STRING)
	bool reject_char_varchar = false;
	//! spark.sql.timestampType=TIMESTAMP_NTZ: TIMESTAMP is TIMESTAMP_NTZ (DataTypeAstBuilder reads the setting when the
	//! schema string is parsed)
	bool timestamp_ntz = false;
	string PathText() const {
		string out;
		for (auto &part : path) {
			out += (out.empty() ? "" : "/") + part;
		}
		return out;
	}

	void Skip() {
		while (pos < text.size() && isspace((unsigned char)text[pos])) {
			pos++;
		}
	}
	bool Consume(char c) {
		Skip();
		if (pos < text.size() && text[pos] == c) {
			pos++;
			return true;
		}
		return false;
	}
	string Word() {
		Skip();
		if (pos < text.size() && text[pos] == '`') {
			auto end = text.find('`', pos + 1);
			if (end == string::npos) {
				// without this, pos = npos + 1 wrapped to 0 and the parser started over, recursing without end
				throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema: unclosed quoted identifier "
				                            "starting at position %llu: %s",
				                            (unsigned long long)pos, text);
			}
			auto word = text.substr(pos + 1, end - pos - 1);
			pos = end + 1;
			while (pos < text.size() && text[pos] == '`' && (end = text.find('`', pos + 1)) != string::npos) {
				// (`` is a backquote of the name)
				word += text.substr(pos, end - pos);
				pos = end + 1;
			}
			return word;
		}
		idx_t start = pos;
		while (pos < text.size() && (isalnum((unsigned char)text[pos]) || text[pos] == '_')) {
			pos++;
		}
		return text.substr(start, pos - start);
	}
	//! a DECIMAL precision or scale: digits only (std::stoi threw for "x" and overflowed for 99999999999)
	idx_t Integer() {
		auto word = Word();
		if (word.empty() || word.size() > 9 || word.find_first_not_of("0123456789") != string::npos) {
			throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema: expected an integer, found '%s'",
			                            word);
		}
		return idx_t(std::stoul(word));
	}
	LogicalType Type() {
		auto name = StringUtil::Upper(Word());
		if (name == "INT" || name == "INTEGER") {
			return LogicalType::INTEGER;
		}
		if (name == "BIGINT" || name == "LONG") {
			return LogicalType::BIGINT;
		}
		if (name == "SMALLINT" || name == "SHORT") {
			return LogicalType::SMALLINT;
		}
		if (name == "TINYINT" || name == "BYTE") {
			return LogicalType::TINYINT;
		}
		if (name == "DOUBLE") {
			return LogicalType::DOUBLE;
		}
		if (name == "FLOAT" || name == "REAL") {
			return LogicalType::FLOAT;
		}
		if (name == "BOOLEAN") {
			return LogicalType::BOOLEAN;
		}
		if (name == "DATE") {
			return LogicalType::DATE;
		}
		if (name == "TIMESTAMP" || name == "TIMESTAMP_NTZ" || name == "TIMESTAMP_LTZ") {
			if (name == "TIMESTAMP_NTZ" || (name == "TIMESTAMP" && timestamp_ntz)) {
				ntz_paths.push_back(PathText());
				// the alias type of TIMESTAMP_NTZ (spark_extras.cpp), so that the result keeps Spark's type
				return LogicalType(LogicalTypeId::TIMESTAMP,
				                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_timestamp_ntz"));
			}
			return LogicalType::TIMESTAMP;
		}
		if (name == "BINARY") {
			return LogicalType::BLOB;
		}
		if (name == "STRING" || name == "VARCHAR" || name == "CHAR") {
			if (reject_char_varchar && name != "STRING") {
				throw InvalidInputException("[UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING] The char/varchar type can't be "
				                            "used in the table schema. If you want Spark treat them as string type as "
				                            "same as Spark 3.0 and earlier, please set "
				                            "\"spark.sql.legacy.charVarcharAsString\" to \"true\".");
			}
			if (Consume('(')) {
				Word();
				Consume(')');
			}
			return LogicalType::VARCHAR;
		}
		if (name == "DECIMAL" || name == "DEC" || name == "NUMERIC") {
			idx_t p = 10, s = 0;
			if (Consume('(')) {
				p = Integer();
				if (Consume(',')) {
					s = Integer();
				}
				Consume(')');
			}
			// checked here: LogicalType::DECIMAL raises an INTERNAL error for a width over 38 or a scale over the width
			if (p > 38) {
				throw InvalidInputException("[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision %llu exceeds "
				                            "max precision 38.",
				                            (unsigned long long)p);
			}
			if (p < 1) {
				throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema: decimal precision must be "
				                            "between 1 and 38, found %llu",
				                            (unsigned long long)p);
			}
			if (s > p) {
				throw InvalidInputException("[_LEGACY_ERROR_TEMP_1229] Decimal scale (%llu) cannot be greater than "
				                            "precision (%llu).",
				                            (unsigned long long)s, (unsigned long long)p);
			}
			return LogicalType::DECIMAL(uint8_t(p), uint8_t(s));
		}
		if (name == "ARRAY") {
			Consume('<');
			path.push_back("[]");
			auto child = Type();
			path.pop_back();
			Consume('>');
			return LogicalType::LIST(child);
		}
		if (name == "MAP") {
			Consume('<');
			path.push_back("{k}");
			auto key = Type();
			path.pop_back();
			Consume(',');
			path.push_back("{}");
			auto value = Type();
			path.pop_back();
			Consume('>');
			return LogicalType::MAP(key, value);
		}
		if (name == "STRUCT") {
			Consume('<');
			auto fields = Fields('>');
			Consume('>');
			return LogicalType::STRUCT(std::move(fields));
		}
		if (name == "INTERVAL") {
			// INTERVAL alone is the CalendarInterval, INTERVAL <field> [TO <field>] an ANSI interval
			static const char *FIELDS[] = {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"};
			auto field_index = [&](const string &word) {
				for (int f = 0; f < 6; f++) {
					if (StringUtil::CIEquals(word, FIELDS[f])) {
						return f;
					}
				}
				return -1;
			};
			auto save = pos;
			auto start = field_index(Word());
			LogicalType type;
			if (start < 0) {
				pos = save;
				type = SparkCalendarIntervalType();
			} else {
				auto end = start;
				auto after_start = pos;
				if (StringUtil::CIEquals(Word(), "TO")) {
					end = field_index(Word());
					if (end < start || (start < 2) != (end < 2)) {
						throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema: invalid interval type "
						                            "at position %llu: %s",
						                            (unsigned long long)after_start, text);
					}
				} else {
					pos = after_start;
				}
				type = SparkIntervalType(start, end);
			}
			if (intervals_as_string && path.size() == 1 && fields_depth == 1) {
				interval_fields.emplace_back(path[0], type);
				return LogicalType::VARCHAR;
			}
			return type;
		}
		// DataType.fromDDL reports the error of parseDataType (the text as one type) when parseTableSchema fails too:
		// a text that is a single unknown type name (with its parameters) is UNSUPPORTED_DATATYPE, any other text
		// PARSE_SYNTAX_ERROR
		throw InvalidInputException(SingleTypeName() ? "[UNSUPPORTED_DATATYPE] Unsupported data type \"%s\"."
		                                             : "[PARSE_SYNTAX_ERROR] Syntax error in schema at or near '%s'.",
		                            SingleTypeName() ? name : text);
	}
	//! whether the whole text is one type name: an identifier, then only <...> or (...) to its end
	bool SingleTypeName() const {
		idx_t k = 0;
		while (k < text.size() && isspace((unsigned char)text[k])) {
			k++;
		}
		if (k < text.size() && text[k] == '`') {
			auto end = text.find('`', k + 1);
			if (end == string::npos) {
				return false;
			}
			k = end + 1;
		} else {
			if (k >= text.size() || !(isalpha((unsigned char)text[k]) || text[k] == '_')) {
				return false;
			}
			while (k < text.size() && (isalnum((unsigned char)text[k]) || text[k] == '_')) {
				k++;
			}
		}
		while (k < text.size() && isspace((unsigned char)text[k])) {
			k++;
		}
		if (k < text.size() && (text[k] == '<' || text[k] == '(')) {
			auto close = text[k] == '<' ? '>' : ')';
			auto end = text.rfind(close);
			if (end == string::npos || end < k) {
				return false;
			}
			k = end + 1;
		}
		while (k < text.size() && isspace((unsigned char)text[k])) {
			k++;
		}
		return k == text.size();
	}
	child_list_t<LogicalType> Fields(char terminator) {
		child_list_t<LogicalType> fields;
		fields_depth++;
		while (true) {
			Skip();
			if (pos >= text.size() || text[pos] == terminator) {
				break;
			}
			auto field = Word();
			Consume(':');
			Skip();
			auto type_start = pos;
			path.push_back(field);
			auto type = Type();
			path.pop_back();
			auto written_type = StringUtil::Replace(text.substr(type_start, pos - type_start), " ", "");
			if (fields_depth == 1 && (StringUtil::CIEquals(written_type, "TIMESTAMP_NTZ") ||
			                          (timestamp_ntz && StringUtil::CIEquals(written_type, "TIMESTAMP")))) {
				ntz_fields.push_back(field);
			}
			// optional NOT NULL / COMMENT 'x' (a from_json / from_csv schema keeps neither)
			while (true) {
				Skip();
				auto save = pos;
				auto word = StringUtil::Upper(Word());
				if (word == "NOT") {
					if (StringUtil::Upper(Word()) != "NULL") {
						throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema at position %llu: %s",
						                            (unsigned long long)save, text);
					}
					continue;
				}
				if (word == "COMMENT") {
					Skip();
					if (pos >= text.size() || (text[pos] != '\'' && text[pos] != '"')) {
						throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema at position %llu: %s",
						                            (unsigned long long)save, text);
					}
					auto quote = text[pos++];
					while (pos < text.size() && text[pos] != quote) {
						pos += text[pos] == '\\' ? 2 : 1;
					}
					if (pos >= text.size()) {
						throw InvalidInputException("[PARSE_SYNTAX_ERROR] Syntax error in schema: unclosed comment at "
						                            "position %llu: %s",
						                            (unsigned long long)save, text);
					}
					pos++;
					continue;
				}
				pos = save;
				break;
			}
			fields.emplace_back(Identifier(field), type);
			if (!Consume(',')) {
				break;
			}
		}
		fields_depth--;
		return fields;
	}
	LogicalType Schema() {
		Skip();
		auto save = pos;
		auto first = StringUtil::Upper(Word());
		Skip();
		if ((first == "STRUCT" || first == "ARRAY" || first == "MAP") && pos < text.size() && text[pos] == '<') {
			pos = save;
			return Type();
		}
		pos = save;
		return LogicalType::STRUCT(Fields('\0'));
	}
};

//! A type as a Spark DDL type name (VARCHAR without a length is rejected by spark_strict, MAP(...) is not Spark's)
string SparkDDLName(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return "STRING";
	case LogicalTypeId::BLOB:
		return "BINARY";
	case LogicalTypeId::TIMESTAMP:
		// also TIMESTAMP_NTZ (its alias type has no name json_transform knows): the caller casts the result to the
		// schema's type, the NTZ values are read as wall clocks either way
		return "TIMESTAMP";
	case LogicalTypeId::LIST:
		return "ARRAY<" + SparkDDLName(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		return "MAP<" + SparkDDLName(MapType::KeyType(type)) + ", " + SparkDDLName(MapType::ValueType(type)) + ">";
	case LogicalTypeId::STRUCT: {
		string result = "STRUCT<";
		auto &children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			result += (i > 0 ? ", `" : "`") + children[i].first.GetIdentifierName() + "`: " + SparkDDLName(children[i].second);
		}
		return result + ">";
	}
	default:
		return type.ToString();
	}
}

string JsonStructure(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::STRUCT: {
		string result = "{";
		auto &children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			if (i > 0) {
				result += ",";
			}
			result += "\"" + children[i].first.GetIdentifierName() + "\":" + JsonStructure(children[i].second);
		}
		return result + "}";
	}
	case LogicalTypeId::LIST:
		return "[" + JsonStructure(ListType::GetChildType(type)) + "]";
	default:
		// json_transform parses the type names with the session's dialect: Spark's names
		return "\"" + SparkDDLName(type) + "\"";
	}
}

//! the schema argument of from_json / from_csv (ExprUtils.evalTypeExpr): a foldable STRING, else Spark's
//! INVALID_SCHEMA.NON_STRING_LITERAL (a number, a boolean, an untyped NULL, a column)
Value ConstantArgument(FunctionBindExpressionInput &input, idx_t i, const char *function) {
	if (i >= input.children.size()) {
		throw BinderException("%s expects a schema argument", function);
	}
	auto &type = input.children[i]->GetReturnType();
	if (!input.children[i]->IsFoldable() || type.id() != LogicalTypeId::VARCHAR) {
		throw BinderException("[INVALID_SCHEMA.NON_STRING_LITERAL] The input schema \"%s\" must be a string literal.",
		                      input.children[i]->ToString());
	}
	return ExpressionExecutor::EvaluateScalar(input.context, *input.children[i]);
}

string OptionValue(FunctionBindExpressionInput &input, idx_t index, const string &key) {
	if (index >= input.children.size() || !input.children[index]->IsFoldable()) {
		return "";
	}
	auto options = ExpressionExecutor::EvaluateScalar(input.context, *input.children[index]);
	if (options.IsNull() || options.type().id() != LogicalTypeId::MAP) {
		return "";
	}
	for (auto &entry : ListValue::GetChildren(options)) {
		auto &kv = StructValue::GetChildren(entry);
		if (StringUtil::CIEquals(kv[0].ToString(), key) && !kv[1].IsNull()) {
			return kv[1].ToString();
		}
	}
	return "";
}

//! The option's value, or false when the options do not name it (an empty value is a value)
bool OptionGiven(FunctionBindExpressionInput &input, idx_t index, const string &key, string &value) {
	if (index >= input.children.size() || !input.children[index]->IsFoldable()) {
		return false;
	}
	auto options = ExpressionExecutor::EvaluateScalar(input.context, *input.children[index]);
	if (options.IsNull() || options.type().id() != LogicalTypeId::MAP) {
		return false;
	}
	for (auto &entry : ListValue::GetChildren(options)) {
		auto &kv = StructValue::GetChildren(entry);
		if (StringUtil::CIEquals(kv[0].ToString(), key) && !kv[1].IsNull()) {
			value = kv[1].ToString();
			return true;
		}
	}
	return false;
}

ExprP Call(ClientContext &context, const string &name, vector<ExprP> args) {
	FunctionBinder binder(context);
	return binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier(name), std::move(args));
}

//===----------------------------------------------------------------------===//
// from_json: Spark's JacksonParser decides per JSON token whether a value converts to the schema's type. The input
// is read here and rewritten as JSON that DuckDB's json_transform converts without guessing: a value Spark does not
// convert becomes null (a struct field alone, an array or map as a whole), a non-string value of a STRING field its
// JSON text, malformed input a struct of NULLs.
//===----------------------------------------------------------------------===//
void AppendJsonString(string &out, const string &text) {
	out += '"';
	for (unsigned char c : text) {
		switch (c) {
		case '"':
			out += "\\\"";
			break;
		case '\\':
			out += "\\\\";
			break;
		case '\n':
			out += "\\n";
			break;
		case '\r':
			out += "\\r";
			break;
		case '\t':
			out += "\\t";
			break;
		case '\b':
			out += "\\b";
			break;
		case '\f':
			out += "\\f";
			break;
		default:
			if (c < 0x20) {
				char buffer[8];
				snprintf(buffer, sizeof(buffer), "\\u%04x", c);
				out += buffer;
			} else {
				out += char(c);
			}
		}
	}
	out += '"';
}

ExprP ParseWithFormat(ClientContext &context, ExprP text, const string &format, const LogicalType &target, bool ntz,
                      bool fallback);

//! A plain ISO text Spark's cast reads as a wall clock of the session zone: yyyy-MM-dd, optionally followed by ' ' or 'T'
//! and HH:mm:ss with up to 6 fraction digits, nothing else. false: any other text (Spark's cast decides)
bool PlainIsoWall(const string &text, int64_t &wall) {
	auto n = text.size();
	auto digits = [&](idx_t at, idx_t count, int32_t &value) {
		value = 0;
		for (idx_t i = at; i < at + count; i++) {
			if (i >= n || text[i] < '0' || text[i] > '9') {
				return false;
			}
			value = value * 10 + (text[i] - '0');
		}
		return true;
	};
	int32_t year, month, day, hour = 0, minute = 0, second = 0, micros = 0;
	if (n < 10 || !digits(0, 4, year) || text[4] != '-' || !digits(5, 2, month) || text[7] != '-' ||
	    !digits(8, 2, day) || year < 1 || !Date::IsValid(year, month, day)) {
		return false;
	}
	if (n > 10) {
		if (n < 19 || (text[10] != ' ' && text[10] != 'T') || !digits(11, 2, hour) || text[13] != ':' ||
		    !digits(14, 2, minute) || text[16] != ':' || !digits(17, 2, second) || hour > 23 || minute > 59 ||
		    second > 59) {
			return false;
		}
		if (n > 19) {
			if (text[19] != '.' || n == 20 || n > 26 || !digits(20, n - 20, micros)) {
				return false;
			}
			for (idx_t i = n; i < 26; i++) {
				micros *= 10;
			}
		}
	}
	wall = Timestamp::FromDatetime(Date::FromDate(year, month, day), Time::FromTime(hour, minute, second, micros)).value;
	return true;
}

//! A nested TIMESTAMP string read like a top-level field: the format option (zone letters applied) or Spark's default
//! cast, then moved out of a DST gap of the session zone. A plain text (an ISO wall clock without a format, a format
//! without zone letters) whose wall clock is not in a gap is read directly: the gap is told by the session zone's offset
//! table. The other strings are evaluated by Spark's expression in a batch: the first pass over a chunk's documents
//! (Pass) records them and the documents that hold them; after Flush(), those documents are read again (Replay), with
//! the values of their plain strings as the first pass read them. The expression is bound when the first string needs
//! it, so the session zone, the parser policy and ANSI are those of the statement.
class NestedTimestampReader {
public:
	NestedTimestampReader(ClientContext &context_p, const string &format_p, bool fallback_p)
	    : context(context_p), format(format_p), fallback(fallback_p) {
		plain_format = !format.empty() && format.find_first_of("zZXxVO") == string::npos;
		Value zone;
		if (context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull() &&
		    !FixedZoneName(zone.ToString())) {
			zone_name = zone.ToString();
			normalizer = make_uniq<SparkWallNormalizer>(context, zone_name);
		}
	}

	static bool FixedZoneName(const string &name) {
		string canonical;
		return name == "UTC" || name == "Etc/UTC" || name == "GMT" ||
		       SparkParseZoneOffset(name, canonical) == ZoneOffsetForm::VALID;
	}

	//! a new document of the first pass
	void BeginRow() {
		row_deferred = false;
		trace.clear();
	}
	//! whether the document read since BeginRow() holds a string for the expression
	bool RowDeferred() const {
		return row_deferred;
	}
	//! which strings of the document were read directly, for its Replay
	vector<bool> TakeTrace() {
		return std::move(trace);
	}
	//! read the document again, its direct strings as `trace` tells (nullptr: the first pass again)
	void Replay(vector<bool> *trace_p) {
		replay = trace_p;
		replay_at = 0;
	}

	//! the value as the JSON string json_transform converts, nullptr when Spark's value is NULL
	const string *Read(const string &text) {
		static const string placeholder = "\"\"";
		if (replay) {
			if ((*replay)[replay_at++]) {
				return Direct(text);
			}
			return Lookup(text);
		}
		// a string evaluated already (a repeated one) is answered from the results
		if (!results.empty() && results.find(text) != results.end()) {
			trace.push_back(false);
			return Lookup(text);
		}
		if (Plain(text)) {
			trace.push_back(true);
			return Direct(text);
		}
		trace.push_back(false);
		if (results.find(text) == results.end()) {
			pending.insert(text);
			row_deferred = true;
			return &placeholder;
		}
		return Lookup(text);
	}

	//! whether the deferred documents mostly wait for the same strings: evaluating them now lets the later documents
	//! of the chunk read those strings from the results instead of being deferred too
	bool RepeatsDominate(idx_t deferred_documents) const {
		return deferred_documents >= 32 && pending.size() * 4 <= deferred_documents;
	}

	//! evaluates the strings recorded by the first pass (the offset tables are released while ICU runs)
	void Flush() {
		if (pending.empty()) {
			return;
		}
		if (normalizer) {
			normalizer->Finish();
		}
		if (!executor) {
			Bind();
		}
		vector<string> texts, instants;
		for (auto &text : pending) {
			(IsInstant(text) ? instants : texts).push_back(text);
		}
		pending.clear();
		if (!instants.empty() && !instant_executor) {
			instant_bound = Lenient();
			instant_executor = make_uniq<ExpressionExecutor>(context, *instant_bound);
		}
		Evaluate(*executor, texts, 0);
		if (!instants.empty()) {
			Evaluate(*instant_executor, instants, 1);
		}
		if (normalizer) {
			// the later documents of the chunk read their plain strings with the tables again
			normalizer = make_uniq<SparkWallNormalizer>(context, zone_name);
		}
	}

	//! the text of an instant (ISO with its zone), read without the format option
	static string InstantText(const string &iso) {
		return "\x01" + iso;
	}

private:
	static bool IsInstant(const string &text) {
		return !text.empty() && text[0] == '\x01';
	}

	void Evaluate(ExpressionExecutor &expression, const vector<string> &texts, idx_t skip) {
		for (idx_t start = 0; start < texts.size(); start += STANDARD_VECTOR_SIZE) {
			idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, texts.size() - start);
			chunk.Reset();
			auto data = FlatVector::GetDataMutable<string_t>(chunk.data[0]);
			for (idx_t i = 0; i < count; i++) {
				data[i] = StringVector::AddString(chunk.data[0], texts[start + i].substr(skip));
			}
			chunk.SetCardinality(count);
			Vector out(LogicalType::TIMESTAMP, count);
			expression.ExecuteExpression(chunk, out);
			UnifiedVectorFormat out_data;
			out.ToUnifiedFormat(count, out_data);
			auto values = UnifiedVectorFormat::GetData<timestamp_t>(out_data);
			for (idx_t i = 0; i < count; i++) {
				auto idx = out_data.sel->get_index(i);
				Result result;
				result.valid = out_data.validity.RowIsValid(idx);
				if (result.valid) {
					AppendJsonString(result.json, Timestamp::ToString(values[idx]));
				}
				results[texts[start + i]] = std::move(result);
			}
		}
	}

	const string *Lookup(const string &text) {
		auto found = results.find(text);
		if (found == results.end()) {
			pending.insert(text);
			Flush();
			found = results.find(text);
		}
		return found->second.valid ? &found->second.json : nullptr;
	}

	//! whether the text is plain and outside a gap: read without the expression (Direct())
	bool Plain(const string &text) {
		if (IsInstant(text)) {
			return false;
		}
		int64_t wall;
		if (format.empty()) {
			if (!PlainIsoWall(text, wall)) {
				return false;
			}
		} else {
			if (!plain_format) {
				return false;
			}
			if (!parser) {
				// flag 4: the lenient reader of the JSON options, as the top-level fields
				parser = make_uniq<SparkDatetimeTextParser>(context, 4);
			}
			timestamp_t parsed;
			try {
				if (!parser->Parse(text, format, parsed)) {
					return false;
				}
			} catch (std::exception &) {
				return false;
			}
			wall = parsed.value;
		}
		if (normalizer) {
			int64_t local;
			if (!normalizer->Normalize(wall, local) || local != wall) {
				return false;
			}
		}
		if (!format.empty()) {
			last_wall = wall;
		}
		return true;
	}

	//! the JSON string of a plain text: an ISO text is DuckDB's cast of itself, a formatted one is rendered
	const string *Direct(const string &text) {
		scratch.clear();
		if (format.empty()) {
			scratch += '"';
			scratch += text;
			scratch += '"';
		} else {
			int64_t wall = last_wall;
			if (replay) {
				timestamp_t parsed;
				parser->Parse(text, format, parsed);
				wall = parsed.value;
			}
			AppendJsonString(scratch, Timestamp::ToString(timestamp_t(wall)));
		}
		return &scratch;
	}

	ExprP Lenient() {
		vector<ExprP> args;
		args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0));
		args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::TIMESTAMP)));
		FunctionBinder binder(context);
		return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(args));
	}

	void Bind() {
		auto reference = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0);
		if (format.empty()) {
			bound = Lenient();
		} else {
			bound = ParseWithFormat(context, std::move(reference), format, LogicalType::TIMESTAMP, false, fallback);
		}
		executor = make_uniq<ExpressionExecutor>(context, *bound);
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, STANDARD_VECTOR_SIZE);
	}

	bool plain_format = false;
	string zone_name;
	unique_ptr<SparkWallNormalizer> normalizer;
	unique_ptr<SparkDatetimeTextParser> parser;
	int64_t last_wall = 0;
	bool row_deferred = false;
	vector<bool> trace;
	vector<bool> *replay = nullptr;
	idx_t replay_at = 0;
	string scratch;
	ClientContext &context;
	string format;
	bool fallback;
	ExprP bound, instant_bound;
	unique_ptr<ExpressionExecutor> executor, instant_executor;
	DataChunk chunk;
	std::unordered_set<string> pending;
	struct Result {
		bool valid = false;
		string json;
	};
	std::unordered_map<string, Result> results;
};

struct SparkJsonSanitizer {
	static constexpr idx_t MAX_DEPTH = 1000;
	bool legacy_fallback = false;
	//! the top-level fields declared TIMESTAMP_NTZ: a JSON number is not a value of them (it is of TIMESTAMP)
	vector<string> ntz_fields;
	//! nested datetime values (below a top-level field) are read here: TIMESTAMP_NTZ paths, the format options
	vector<string> ntz_paths;
	string ts_format, ntz_format, date_format;
	ClientContext *context = nullptr;
	//! reads the nested TIMESTAMP strings that need Spark's expression (a DST session zone or zone letters)
	NestedTimestampReader *nested = nullptr;
	bool top_struct = false;
	vector<string> path;
	//! a datetime value converted here: below a top-level field, or a top-level field with a format option
	bool NestedLeaf(const string &format) const {
		return context && (path.size() > (top_struct ? 1 : 0) || !format.empty());
	}
	bool NtzLeaf() const {
		string text;
		for (auto &part : path) {
			text += (text.empty() ? "" : "/") + part;
		}
		return std::find(ntz_paths.begin(), ntz_paths.end(), text) != ntz_paths.end();
	}
	enum class Token { NONE, OBJECT, ARRAY, STRING, INT, FLOAT, NON_NUMERIC, TRUE_, FALSE_, NULL_ };

	SparkJsonSanitizer(const char *data, idx_t size) : p(data), end(data + size) {
	}
	const char *p;
	const char *end;
	SparkJsonSyntax syntax;
	//! a value somewhere in the record did not convert (Spark: a BadRecordException with a partial result)
	bool failed = false;
	//! spark.sql.json.enablePartialResults: a struct below the top level keeps the fields that converted; false: a
	//! field that does not convert fails the whole struct, up to the top-level field (or record) it is in
	bool partial_results = true;

	struct Malformed {};
	//! spark.sql.json.enablePartialResults=false: a failure below the top level that only the top-level object catches
	struct PropagateToRoot {};
	//! the top-level object ended while it read on after such a failure
	struct RootDone {};

	//! After a failure below the top level reached it, Jackson's parser stands just after the failing value and the
	//! top-level object reads on from there (JacksonParser.convertObject: nextUntil(END_OBJECT)): every key that
	//! follows, at whatever level of the input it is, is converted as a top-level field when the schema has it;
	//! values without a key (array elements) and containers inside arrays are skipped; the first closing brace ends
	//! the record, the rest of the input is not read
	template <class F>
	void ContinueAtRoot(F convert_field) {
		while (true) {
			SkipSpace();
			if (p >= end) {
				return;
			}
			if (*p == '}') {
				p++;
				return;
			}
			if (*p == ',' || *p == ']') {
				p++;
				continue;
			}
			if (*p == '"' || *p == '\'') {
				auto text = ReadString();
				SkipSpace();
				if (p < end && *p == ':') {
					p++;
					SkipSpace();
					try {
						convert_field(text);
					} catch (PropagateToRoot &) {
						// the same again, from the new position
						failed = true;
					}
				}
				continue;
			}
			string ignored;
			Raw(ignored, 1);
		}
	}

	void SkipSpace() {
		while (p < end) {
			if (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') {
				p++;
			} else if (*p == '/' && syntax.comments) {
				SkipComment();
			} else {
				return;
			}
		}
	}
	void SkipComment() {
		if (StartsWith(p, end, "//")) {
			while (p < end && *p != '\n' && *p != '\r') {
				p++;
			}
			return;
		}
		if (!StartsWith(p, end, "/*")) {
			throw Malformed();
		}
		for (p += 2; !StartsWith(p, end, "*/"); p++) {
			if (p >= end) {
				throw Malformed();
			}
		}
		p += 2;
	}
	static bool StartsWith(const char *pos, const char *end, const char *word) {
		auto n = strlen(word);
		return idx_t(end - pos) >= n && memcmp(pos, word, n) == 0;
	}
	bool AtWordEnd() const {
		return p >= end || !(isalnum((unsigned char)*p) || *p == '_');
	}
	static void AppendUtf8(string &out, uint32_t cp) {
		if (cp < 0x80) {
			out += char(cp);
		} else if (cp < 0x800) {
			out += char(0xC0 | (cp >> 6));
			out += char(0x80 | (cp & 0x3F));
		} else if (cp < 0x10000) {
			out += char(0xE0 | (cp >> 12));
			out += char(0x80 | ((cp >> 6) & 0x3F));
			out += char(0x80 | (cp & 0x3F));
		} else {
			out += char(0xF0 | (cp >> 18));
			out += char(0x80 | ((cp >> 12) & 0x3F));
			out += char(0x80 | ((cp >> 6) & 0x3F));
			out += char(0x80 | (cp & 0x3F));
		}
	}
	uint32_t Hex4() {
		if (end - p < 4) {
			throw Malformed();
		}
		uint32_t v = 0;
		for (int i = 0; i < 4; i++) {
			char c = *p++;
			v <<= 4;
			if (c >= '0' && c <= '9') {
				v |= uint32_t(c - '0');
			} else if (c >= 'a' && c <= 'f') {
				v |= uint32_t(c - 'a' + 10);
			} else if (c >= 'A' && c <= 'F') {
				v |= uint32_t(c - 'A' + 10);
			} else {
				throw Malformed();
			}
		}
		return v;
	}
	//! a string in double (or, like Spark's allowSingleQuotes, single) quotes, decoded
	string ReadString() {
		char quote = *p++;
		string out;
		while (true) {
			if (p >= end) {
				throw Malformed();
			}
			unsigned char c = (unsigned char)*p++;
			if (c == (unsigned char)quote) {
				return out;
			}
			if (c < 0x20 && !syntax.control_characters) {
				throw Malformed(); // unescaped control character
			}
			if (c != '\\') {
				out += char(c);
				continue;
			}
			if (p >= end) {
				throw Malformed();
			}
			char e = *p++;
			switch (e) {
			case '"':
			case '\\':
			case '/':
			case '\'':
				out += e;
				break;
			case 'b':
				out += '\b';
				break;
			case 'f':
				out += '\f';
				break;
			case 'n':
				out += '\n';
				break;
			case 'r':
				out += '\r';
				break;
			case 't':
				out += '\t';
				break;
			case 'u': {
				auto cp = Hex4();
				if (cp >= 0xD800 && cp <= 0xDBFF && end - p >= 6 && p[0] == '\\' && p[1] == 'u') {
					auto save = p;
					p += 2;
					auto low = Hex4();
					if (low >= 0xDC00 && low <= 0xDFFF) {
						cp = 0x10000 + ((cp - 0xD800) << 10) + (low - 0xDC00);
					} else {
						p = save;
					}
				}
				if (cp >= 0xD800 && cp <= 0xDFFF) {
					out += '?'; // (half a pair: Java writes it so)
				} else {
					AppendUtf8(out, cp);
				}
				break;
			}
			default:
				if (!syntax.any_escape) {
					throw Malformed();
				}
				out += e;
			}
		}
	}
	//! a field name: quoted, or with allowUnquotedFieldNames a word
	string ReadName() {
		SkipSpace();
		if (p < end && (*p == '"' || (*p == '\'' && syntax.single_quotes))) {
			return ReadString();
		}
		auto start = p;
		auto name_part = [](unsigned char c) {
			return c >= 0x80 || isalnum(c) || c == '_' || c == '$' || c == '-' || c == '@' || c == '#' || c == '*' || c == '+';
		};
		while (syntax.unquoted_names && p < end && name_part((unsigned char)*p)) {
			p++;
		}
		if (p == start) {
			throw Malformed();
		}
		return string(start, idx_t(p - start));
	}
	//! the next token's kind (the position stays at its start)
	Token Peek() {
		SkipSpace();
		if (p >= end) {
			throw Malformed();
		}
		char c = *p;
		if (c == '{') {
			return Token::OBJECT;
		}
		if (c == '[') {
			return Token::ARRAY;
		}
		if (c == '"' || (c == '\'' && syntax.single_quotes)) {
			return Token::STRING;
		}
		if (StartsWith(p, end, "true")) {
			return Token::TRUE_;
		}
		if (StartsWith(p, end, "false")) {
			return Token::FALSE_;
		}
		if (StartsWith(p, end, "null")) {
			return Token::NULL_;
		}
		if (!syntax.non_numeric) {
			if (c != '-' && !(c >= '0' && c <= '9')) {
				throw Malformed();
			}
		} else if (StartsWith(p, end, "NaN") || StartsWith(p, end, "Infinity") || StartsWith(p, end, "-Infinity") ||
		    StartsWith(p, end, "+Infinity") || StartsWith(p, end, "-INF") || StartsWith(p, end, "+INF")) {
			return Token::NON_NUMERIC;
		}
		if (c == '-' || (c >= '0' && c <= '9')) {
			return NumberKind();
		}
		throw Malformed();
	}
	//! INT or FLOAT for the number at the position (JSON's grammar: no leading zeros, no '+')
	Token NumberKind() {
		auto q = p;
		if (q < end && *q == '-') {
			q++;
		}
		if (q >= end || !isdigit((unsigned char)*q)) {
			throw Malformed();
		}
		if (*q == '0' && q + 1 < end && isdigit((unsigned char)q[1]) && !syntax.leading_zeros) {
			throw Malformed();
		}
		while (q < end && isdigit((unsigned char)*q)) {
			q++;
		}
		bool fractional = false;
		if (q < end && *q == '.') {
			fractional = true;
			q++;
			if (q >= end || !isdigit((unsigned char)*q)) {
				throw Malformed();
			}
			while (q < end && isdigit((unsigned char)*q)) {
				q++;
			}
		}
		if (q < end && (*q == 'e' || *q == 'E')) {
			fractional = true;
			q++;
			if (q < end && (*q == '+' || *q == '-')) {
				q++;
			}
			if (q >= end || !isdigit((unsigned char)*q)) {
				throw Malformed();
			}
			while (q < end && isdigit((unsigned char)*q)) {
				q++;
			}
		}
		return fractional ? Token::FLOAT : Token::INT;
	}
	string ReadNumber() {
		auto start = p;
		if (p < end && *p == '-') {
			p++;
		}
		while (p < end && (isdigit((unsigned char)*p) || *p == '.' || *p == 'e' || *p == 'E' || *p == '+' ||
		                   *p == '-')) {
			p++;
		}
		string number(start, idx_t(p - start));
		if (syntax.leading_zeros) {
			idx_t sign = number[0] == '-' ? 1 : 0;
			auto first = sign;
			while (first + 1 < number.size() && number[first] == '0' && isdigit((unsigned char)number[first + 1])) {
				first++;
			}
			number.erase(sign, first - sign);
		}
		return number;
	}
	string ReadNonNumeric() {
		for (auto word : {"NaN", "-Infinity", "+Infinity", "Infinity", "-INF", "+INF"}) {
			if (StartsWith(p, end, word)) {
				p += strlen(word);
				return word;
			}
		}
		throw Malformed();
	}
	void ReadWord(const char *word) {
		p += strlen(word);
		if (!AtWordEnd()) {
			throw Malformed();
		}
	}
	void Expect(char c) {
		SkipSpace();
		if (p >= end || *p != c) {
			throw Malformed();
		}
		p++;
	}
	//! the members of an object: key, then `value(key)` reads the value
	template <class F>
	void ReadObject(F value) {
		p++; // '{'
		SkipSpace();
		if (p < end && *p == '}') {
			p++;
			return;
		}
		while (true) {
			auto key = ReadName();
			Expect(':');
			value(key);
			SkipSpace();
			if (p < end && *p == ',') {
				p++;
				continue;
			}
			Expect('}');
			return;
		}
	}
	template <class F>
	void ReadArray(F element) {
		p++; // '['
		SkipSpace();
		if (p < end && *p == ']') {
			p++;
			return;
		}
		while (true) {
			element();
			SkipSpace();
			if (p < end && *p == ',') {
				p++;
				continue;
			}
			Expect(']');
			return;
		}
	}
	//! Jackson's text of a value (JsonGenerator.copyCurrentStructure): compact, numbers as Java writes them
	void Raw(string &out, idx_t depth) {
		if (depth > MAX_DEPTH) {
			throw Malformed();
		}
		switch (Peek()) {
		case Token::OBJECT: {
			out += '{';
			bool first = true;
			ReadObject([&](const string &key) {
				out += first ? "" : ",";
				first = false;
				AppendJsonString(out, key);
				out += ':';
				Raw(out, depth + 1);
			});
			out += '}';
			return;
		}
		case Token::ARRAY: {
			out += '[';
			bool first = true;
			ReadArray([&]() {
				out += first ? "" : ",";
				first = false;
				Raw(out, depth + 1);
			});
			out += ']';
			return;
		}
		case Token::STRING:
			AppendJsonString(out, ReadString());
			return;
		case Token::INT: {
			auto text = ReadNumber();
			hugeint_t value;
			if (text.size() < 39 && TryCast::Operation(string_t(text), value) &&
			    value >= hugeint_t(NumericLimits<int64_t>::Minimum()) &&
			    value <= hugeint_t(NumericLimits<int64_t>::Maximum())) {
				out += value.ToString();
			} else {
				out += text;
			}
			return;
		}
		case Token::FLOAT:
			out += SparkScalarString(duckdb::Value::DOUBLE(std::strtod(ReadNumber().c_str(), nullptr)));
			return;
		case Token::NON_NUMERIC: {
			auto word = ReadNonNumeric();
			AppendJsonString(out, word == "NaN" ? "NaN" : word[0] == '-' ? "-Infinity" : "Infinity");
			return;
		}
		case Token::TRUE_:
			ReadWord("true");
			out += "true";
			return;
		case Token::FALSE_:
			ReadWord("false");
			out += "false";
			return;
		default:
			ReadWord("null");
			out += "null";
			return;
		}
	}
	//! an integer token in range for a Spark integral type (Jackson's getByteValue also takes 128..255, wrapping)
	static bool IntegralText(const string &text, const LogicalType &type, string &out) {
		hugeint_t value;
		if (text.size() > 40 || !TryCast::Operation(string_t(text), value)) {
			return false;
		}
		int64_t min, max;
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			min = -128, max = 255;
			break;
		case LogicalTypeId::SMALLINT:
			min = NumericLimits<int16_t>::Minimum(), max = NumericLimits<int16_t>::Maximum();
			break;
		case LogicalTypeId::INTEGER:
			min = NumericLimits<int32_t>::Minimum(), max = NumericLimits<int32_t>::Maximum();
			break;
		default:
			min = NumericLimits<int64_t>::Minimum(), max = NumericLimits<int64_t>::Maximum();
			break;
		}
		if (value < hugeint_t(min) || value > hugeint_t(max)) {
			return false;
		}
		auto v = int64_t(value);
		if (type.id() == LogicalTypeId::TINYINT && v > 127) {
			v -= 256;
		}
		out += to_string(v);
		return true;
	}
	//! java.math.BigDecimal's grammar (after Spark removed the grouping commas)
	static bool DecimalText(string text) {
		text.erase(std::remove(text.begin(), text.end(), ','), text.end());
		idx_t i = 0, digits = 0;
		if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
			i++;
		}
		while (i < text.size() && isdigit((unsigned char)text[i])) {
			i++, digits++;
		}
		if (i < text.size() && text[i] == '.') {
			i++;
			while (i < text.size() && isdigit((unsigned char)text[i])) {
				i++, digits++;
			}
		}
		if (digits == 0) {
			return false;
		}
		if (i < text.size() && (text[i] == 'e' || text[i] == 'E')) {
			i++;
			if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
				i++;
			}
			idx_t exponent_digits = 0;
			while (i < text.size() && isdigit((unsigned char)text[i])) {
				i++, exponent_digits++;
			}
			if (exponent_digits == 0) {
				return false;
			}
		}
		return i == text.size();
	}
	//! a TIMESTAMP_NTZ / TIMESTAMP / DATE below a top-level field, read with its format option (a TIMESTAMP_NTZ never has
	//! a zone); written as the text json_transform converts. false: Spark's value is NULL
	bool NestedDatetime(bool date, bool ntz, string &out) {
		auto text = ReadString();
		auto &format = date ? date_format : ntz ? ntz_format : ts_format;
		if (!date && !ntz && nested) {
			auto json = nested->Read(text);
			if (!json) {
				return false;
			}
			out += *json;
			return true;
		}
		if (format.empty()) {
			// the default read of a TIMESTAMP_NTZ (stringToTimestampWithoutTimeZone): NULL where the text carries a zone
			static const std::regex zone_free("[^:]*(:[0-9]{1,2}){0,2}(\\.[0-9]*)?\\s*");
			// (std::regex recurses once per character: no timestamp is longer than 128 characters)
			if (text.size() > 128 || !std::regex_match(text, zone_free)) {
				return false;
			}
			AppendJsonString(out, text);
			return true;
		}
		timestamp_t parsed;
		// flag 2 (never the legacy parser) and 16 (no zone in the text) for a TIMESTAMP_NTZ, 4 (the lenient reader of
		// the JSON options) otherwise, as the top-level fields
		if (!SparkParseDatetimeText(*context, text, format, ntz ? 22 : 4, parsed)) {
			date_t day;
			if (date && legacy_fallback && SparkReadDateText(text, day)) {
				AppendJsonString(out, Date::ToString(day));
				return true;
			}
			return false;
		}
		AppendJsonString(out, date ? Date::ToString(Timestamp::GetDate(parsed)) : Timestamp::ToString(parsed));
		return true;
	}
	//! a number for a TIMESTAMP: seconds since the epoch (getLongValue * 1000000)
	bool EpochSeconds(string &out) {
		int64_t seconds;
		if (!TryCast::Operation(string_t(ReadNumber()), seconds)) {
			return false;
		}
		timestamp_t instant(int64_t(uint64_t(seconds) * uint64_t(1000000)));
		auto iso = Timestamp::ToString(instant) + "Z";
		if (!NestedLeaf(ts_format)) {
			AppendJsonString(out, iso); // (converted with the other texts of the column)
			return true;
		}
		if (nested) {
			auto json = nested->Read(NestedTimestampReader::InstantText(iso));
			out += json ? *json : string();
			return json != nullptr;
		}
		// a fixed offset (SanitizeJsonKernel's `direct`): GMT+hh:mm[:ss], or UTC
		Value zone;
		string canonical;
		if (context->TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull() &&
		    SparkParseZoneOffset(zone.ToString(), canonical) == ZoneOffsetForm::VALID) {
			auto sign = canonical.find_first_of("+-");
			auto digits = [&](idx_t at) {
				return sign != string::npos && canonical.size() > sign + at + 1 ? std::stoi(canonical.substr(sign + at, 2)) : 0;
			};
			int64_t offset = digits(1) * 3600 + digits(4) * 60 + digits(7);
			instant.value += (sign != string::npos && canonical[sign] == '-' ? -offset : offset) * 1000000;
		}
		AppendJsonString(out, Timestamp::ToString(instant));
		return true;
	}
	//! read a value for a field of `type`, write what json_transform should convert; false: Spark's value is NULL
	bool Convert(const LogicalType &type, string &out, idx_t depth) {
		if (depth > MAX_DEPTH) {
			throw Malformed();
		}
		auto token = Peek();
		if (token == Token::NULL_) {
			ReadWord("null");
			out += "null";
			return true;
		}
		switch (type.id()) {
		case LogicalTypeId::STRUCT: {
			if (token != Token::OBJECT) {
				string ignored;
				Raw(ignored, depth);
				return false;
			}
			auto &fields = StructType::GetChildTypes(type);
			vector<string> values(fields.size());
			vector<bool> present(fields.size(), false);
			// one field: false when its value did not convert (the field is NULL)
			auto convert_field = [&](const string &key) {
				for (idx_t i = 0; i < fields.size(); i++) {
					if (fields[i].first.GetIdentifierName() == key) {
						string value;
						bool converted;
						if (depth == 0 && Peek() == Token::INT &&
						    std::find(ntz_fields.begin(), ntz_fields.end(), key) != ntz_fields.end()) {
							string ignored;
							Raw(ignored, depth + 1);
							converted = false;
						} else {
							path.push_back(key);
							converted = Convert(fields[i].second, value, depth + 1);
							path.pop_back();
						}
						if (!converted) {
							value = "null";
							failed = true;
						}
						values[i] = std::move(value);
						present[i] = true;
						return converted;
					}
				}
				string ignored;
				Raw(ignored, depth + 1);
				return true;
			};
			if (depth > 0) {
				ReadObject([&](const string &key) {
					// spark.sql.json.enablePartialResults=false: a struct below the top level does not catch its
					// field's failure (JacksonParser.convertObject: NonFatal only if isRoot || enablePartialResults)
					if (!convert_field(key) && !partial_results) {
						throw PropagateToRoot();
					}
				});
			} else {
				try {
					ReadObject([&](const string &key) {
						try {
							convert_field(key);
						} catch (PropagateToRoot &) {
							// the field fails; Jackson stands just after the failing value, inside the nested input, and the
							// top-level object reads on from there
							for (idx_t i = 0; i < fields.size(); i++) {
								if (fields[i].first.GetIdentifierName() == key && !present[i]) {
									values[i] = "null"; // (an earlier value of a repeated key stays, like Spark's row)
									present[i] = true;
								}
							}
							failed = true;
							ContinueAtRoot(convert_field);
							throw RootDone();
						}
					});
				} catch (RootDone &) {
				}
			}
			out += '{';
			bool first = true;
			for (idx_t i = 0; i < fields.size(); i++) {
				if (!present[i]) {
					continue;
				}
				out += first ? "" : ",";
				first = false;
				AppendJsonString(out, fields[i].first.GetIdentifierName());
				out += ':';
				out += values[i];
			}
			out += '}';
			return true;
		}
		case LogicalTypeId::LIST: {
			if (depth == 0 && token == Token::OBJECT && ListType::GetChildType(type).id() == LogicalTypeId::STRUCT) {
				// a top-level object for an array of structs is an array of that one struct (SPARK-19595,
				// makeArrayRootConverter; the struct is not the top level for partial results)
				out += '[';
				bool converted = Convert(ListType::GetChildType(type), out, depth + 1);
				out += ']';
				return converted;
			}
			if (token != Token::ARRAY) {
				string ignored;
				Raw(ignored, depth);
				return false;
			}
			bool ok = true;
			out += '[';
			bool first = true;
			ReadArray([&]() {
				out += first ? "" : ",";
				first = false;
				path.push_back("[]");
				ok = Convert(ListType::GetChildType(type), out, depth + 1) && ok;
				path.pop_back();
			});
			out += ']';
			return ok;
		}
		case LogicalTypeId::MAP: {
			if (token != Token::OBJECT) {
				string ignored;
				Raw(ignored, depth);
				return false;
			}
			// a key that occurs again keeps its first position and takes the last value (Spark's map builder; JSON
			// maps ignore spark.sql.mapKeyDedupPolicy)
			bool ok = true;
			vector<pair<string, string>> entries;
			unordered_map<string, idx_t> positions;
			ReadObject([&](const string &key) {
				string value;
				path.push_back("{}");
				bool converted = Convert(MapType::ValueType(type), value, depth + 1);
				path.pop_back();
				if (!converted && !partial_results) {
					// JacksonParser.convertMap catches a value's failure only with partial results
					throw PropagateToRoot();
				}
				ok = converted && ok;
				auto found = positions.find(key);
				if (found != positions.end()) {
					entries[found->second].second = std::move(value);
				} else {
					positions[key] = entries.size();
					entries.emplace_back(key, std::move(value));
				}
			});
			out += '{';
			for (idx_t i = 0; i < entries.size(); i++) {
				out += i ? "," : "";
				AppendJsonString(out, entries[i].first);
				out += ':';
				out += entries[i].second;
			}
			out += '}';
			return ok;
		}
		case LogicalTypeId::VARCHAR:
			if (token == Token::STRING) {
				AppendJsonString(out, ReadString());
			} else {
				string text;
				Raw(text, depth);
				AppendJsonString(out, text);
			}
			return true;
		case LogicalTypeId::BOOLEAN:
			if (token == Token::TRUE_ || token == Token::FALSE_) {
				Raw(out, depth);
				return true;
			}
			break;
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
			if (token == Token::INT) {
				return IntegralText(ReadNumber(), type, out);
			}
			break;
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
			if (token == Token::INT || token == Token::FLOAT) {
				out += ReadNumber();
				return true;
			}
			if (token == Token::NON_NUMERIC || token == Token::STRING) {
				auto text = token == Token::STRING ? ReadString() : ReadNonNumeric();
				if (text == "NaN" || text == "+NaN" || text == "-NaN") {
					out += "\"NaN\"";
				} else if (text == "Infinity" || text == "+Infinity" || text == "+INF") {
					out += "\"Infinity\"";
				} else if (text == "-Infinity" || text == "-INF") {
					out += "\"-Infinity\"";
				} else {
					return false;
				}
				return true;
			}
			break;
		case LogicalTypeId::DECIMAL:
			if (token == Token::INT || token == Token::FLOAT) {
				AppendJsonString(out, ReadNumber());
				return true;
			}
			if (token == Token::STRING) {
				auto text = ReadString();
				if (!DecimalText(text)) {
					return false;
				}
				text.erase(std::remove(text.begin(), text.end(), ','), text.end());
				AppendJsonString(out, text);
				return true;
			}
			break;
		case LogicalTypeId::DATE:
		case LogicalTypeId::BLOB:
			if (token == Token::STRING) {
				if (type.id() == LogicalTypeId::DATE && NestedLeaf(date_format) && !date_format.empty()) {
					return NestedDatetime(true, false, out);
				}
				Raw(out, depth);
				return true;
			}
			break;
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
			if (type.id() == LogicalTypeId::TIMESTAMP && NtzLeaf() && NestedLeaf(ntz_format)) {
				if (token == Token::STRING) {
					return NestedDatetime(false, true, out);
				}
				break;
			}
			if (token == Token::STRING && type.id() == LogicalTypeId::TIMESTAMP && !NtzLeaf() && NestedLeaf(ts_format)) {
				return NestedDatetime(false, false, out);
			}
			if (token == Token::INT && type.id() == LogicalTypeId::TIMESTAMP) {
				return EpochSeconds(out);
			}
			if (token == Token::STRING || token == Token::INT) {
				Raw(out, depth);
				return true;
			}
			break;
		default:
			Raw(out, depth);
			return true;
		}
		string ignored;
		Raw(ignored, depth);
		return false;
	}
};

//! from_json's options that change how a malformed record is handled
struct JsonParseMode {
	bool legacy_fallback = false;
	//! mode FAILFAST: a malformed record raises MALFORMED_RECORD_IN_PARSING
	bool fail_fast = false;
	//! the STRING field of a struct schema that receives the text of a malformed record (columnNameOfCorruptRecord)
	string corrupt_field;
	//! the top-level TIMESTAMP_NTZ fields of the schema
	vector<string> ntz_fields;
	//! every TIMESTAMP_NTZ position of the schema, and the format options nested values are read with
	vector<string> ntz_paths;
	string ts_format, ntz_format, date_format;
	SparkJsonSyntax syntax;
};

//! The input rewritten for json_transform (see SparkJsonSanitizer), NULL for an empty input
void SanitizeJsonKernel(ClientContext &context, DataChunk &args, Vector &result, const LogicalType &type,
                        const JsonParseMode &mode) {
	bool is_struct = type.id() == LogicalTypeId::STRUCT;
	// the corrupt-record field is not parsed from the input (Spark removes it from the parsing schema)
	auto parse_type = type;
	if (is_struct && !mode.corrupt_field.empty()) {
		child_list_t<LogicalType> fields;
		for (auto &field : StructType::GetChildTypes(type)) {
			if (field.first.GetIdentifierName() != mode.corrupt_field) {
				fields.push_back(field);
			}
		}
		parse_type = LogicalType::STRUCT(std::move(fields));
	}
	// UTC or a fixed offset with a format without zone letters: nested TIMESTAMPs are parsed with the format directly
	Value zone;
	bool fixed_zone = !context.TryGetCurrentSetting(Identifier("TimeZone"), zone) || zone.IsNull() ||
	                  NestedTimestampReader::FixedZoneName(zone.ToString());
	bool direct =
	    fixed_zone && !mode.legacy_fallback && !mode.ts_format.empty() && mode.ts_format.find_first_of("zZXxVO") == string::npos;
	unique_ptr<NestedTimestampReader> nested;
	if (!direct) {
		nested = make_uniq<NestedTimestampReader>(context, mode.ts_format, mode.legacy_fallback);
	}
	// read when the query runs, the session's value also for a view's query (JacksonParser reads SQLConf.get)
	bool partial_results =
	    StringUtil::Lower(SparkConfGetSession(context, "spark.sql.json.enablePartialResults")) == "true";
	auto count = args.size();
	UnifiedVectorFormat input_data;
	args.data[0].ToUnifiedFormat(count, input_data);
	auto inputs = UnifiedVectorFormat::GetData<string_t>(input_data);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto outputs = FlatVector::GetDataMutable<string_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	// the documents with a nested string for Spark's expression, with the values of their other strings
	vector<pair<idx_t, vector<bool>>> deferred;
	bool replaying = false;
	std::function<void()> resolve_deferred;
	// false: the document waits for the strings of the chunk to be evaluated
	std::function<bool(idx_t)> convert = [&](idx_t i) -> bool {
		auto input = inputs[input_data.sel->get_index(i)];
		SparkJsonSanitizer reader(input.GetData(), input.GetSize());
		reader.syntax = mode.syntax;
		reader.ntz_fields = mode.ntz_fields;
		reader.legacy_fallback = mode.legacy_fallback;
		reader.ntz_paths = mode.ntz_paths;
		reader.ts_format = mode.ts_format;
		reader.ntz_format = mode.ntz_format;
		reader.date_format = mode.date_format;
		reader.context = &context;
		reader.nested = nested.get();
		reader.top_struct = is_struct;
		reader.partial_results = partial_results;
		if (nested && !replaying) {
			nested->BeginRow();
		}
		reader.SkipSpace();
		if (reader.p >= reader.end) {
			validity.SetInvalid(i);
			return true;
		}
		string out;
		bool bad = false, array_as_struct = false;
		try {
			array_as_struct = is_struct && reader.Peek() == SparkJsonSanitizer::Token::ARRAY;
			if (!reader.Convert(parse_type, out, 0)) {
				out = is_struct ? "{}" : "null";
				bad = true;
			} else if (is_struct && out == "null") {
				out = "{}";
			}
			bad = bad || reader.failed;
		} catch (SparkJsonSanitizer::Malformed &) {
			out = is_struct ? "{}" : "null";
			bad = true;
		} catch (SparkJsonSanitizer::PropagateToRoot &) {
			// a top-level array or map: the record fails
			out = "null";
			bad = true;
		}
		if (nested && !replaying && nested->RowDeferred()) {
			deferred.push_back(make_pair(i, nested->TakeTrace()));
			if (nested->RepeatsDominate(deferred.size())) {
				resolve_deferred();
			}
			return false;
		}
		if (bad && mode.fail_fast) {
			// the documents before this one fail first
			resolve_deferred();
			if (array_as_struct) {
				throw InvalidInputException(
				    "[MALFORMED_RECORD_IN_PARSING.CANNOT_PARSE_JSON_ARRAYS_AS_STRUCTS] Malformed records are detected "
				    "in record parsing: %s.\nParse Mode: FAILFAST. Parsing JSON arrays as structs is forbidden.",
				    input.GetString());
			}
			throw InvalidInputException(
			    "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: "
			    "[null].\nParse Mode: FAILFAST. To process malformed records as null result, try setting the option "
			    "'mode' as 'PERMISSIVE'.");
		}
		if (bad && !mode.corrupt_field.empty()) {
			// the record's text in the corrupt-record field, next to the fields that did convert
			string field;
			AppendJsonString(field, mode.corrupt_field);
			field += ':';
			AppendJsonString(field, input.GetString());
			out = out == "{}" ? "{" + field + "}" : out.substr(0, out.size() - 1) + "," + field + "}";
		}
		validity.SetValid(i);
		outputs[i] = StringVector::AddString(result, out);
		return true;
	};
	resolve_deferred = [&]() {
		if (replaying || !nested) {
			return;
		}
		nested->Flush();
		if (deferred.empty()) {
			return;
		}
		replaying = true;
		auto rows = std::move(deferred);
		deferred.clear();
		for (auto &row : rows) {
			nested->Replay(&row.second);
			convert(row.first);
		}
		nested->Replay(nullptr);
		replaying = false;
	};
	for (idx_t i = 0; i < count; i++) {
		if (!input_data.validity.RowIsValid(input_data.sel->get_index(i))) {
			validity.SetInvalid(i);
			continue;
		}
		convert(i);
	}
	resolve_deferred();
}

ExprP SanitizeJson(ClientContext &context, ExprP json, const LogicalType &type, const JsonParseMode &mode = {}) {
	json = BoundCastExpression::AddCastToType(context, std::move(json), LogicalType::VARCHAR);
	// the mode is part of the name: kernels with the same name and arguments are deduplicated
	auto name = string("spark_json_sanitize@@") + type.ToString() + (mode.fail_fast ? "_failfast" : "") +
	            (mode.corrupt_field.empty() ? "" : "_corrupt_" + mode.corrupt_field);
	for (auto &ntz : mode.ntz_fields) {
		name += "_ntz_" + ntz;
	}
	for (auto &ntz : mode.ntz_paths) {
		name += "_ntzpath_" + ntz;
	}
	name += "_fmt_" + mode.ts_format + "_" + mode.ntz_format + "_" + mode.date_format;
	if (mode.legacy_fallback) {
		name += "_legacy_fallback";
	}
	ScalarFunction function(Identifier(name), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                        [type, mode](DataChunk &args, ExpressionState &state, Vector &result) {
		                        SanitizeJsonKernel(state.GetContext(), args, result, type, mode);
	                        });
	if (mode.fail_fast || !mode.ts_format.empty() || !mode.ntz_format.empty() || !mode.date_format.empty()) {
		function.SetFallible();
	}
	vector<ExprP> args;
	args.push_back(std::move(json));
	return BindSparkKernel(context, std::move(function), std::move(args));
}

//! The name of the corrupt-record field of from_json / from_csv: the columnNameOfCorruptRecord option, else
//! spark.sql.columnNameOfCorruptRecord as Spark reads it when it builds the expression: for a constant input when the
//! query is analyzed (in a view, the view's value), for a column when the query runs (the session's value)
string CorruptRecordName(FunctionBindExpressionInput &input, const string &option) {
	if (!option.empty()) {
		return option;
	}
	static const string key = "spark.sql.columnNameOfCorruptRecord";
	return input.children[0]->IsFoldable() ? SparkConfGet(input.context, key) : SparkConfGetSession(input.context, key);
}

//! The corrupt-record field (CorruptRecordName) of a struct schema must be a STRING
//! (ExprUtils.verifyColumnNameOfCorruptRecord)
bool CorruptRecordFieldIsInvalid(const LogicalType &type, const string &corrupt) {
	if (type.id() != LogicalTypeId::STRUCT) {
		return false;
	}
	for (auto &field : StructType::GetChildTypes(type)) {
		if (field.first.GetIdentifierName() == corrupt && field.second.id() != LogicalTypeId::VARCHAR) {
			return true;
		}
	}
	return false;
}

//! from_json / from_csv with an invalid corrupt-record field: Spark raises _LEGACY_ERROR_TEMP_1097 when its parser
//! is created for the first non-NULL input, at run time
ExprP RejectCorruptRecordField(FunctionBindExpressionInput &input, const string &name, const LogicalType &type) {
	ScalarFunction reject(Identifier("spark_" + name + "_corrupt_record_type@@"), {LogicalType::VARCHAR}, type,
	                      [](DataChunk &args, ExpressionState &, Vector &result) {
		                      UnifiedVectorFormat data;
		                      args.data[0].ToUnifiedFormat(args.size(), data);
		                      for (idx_t i = 0; i < args.size(); i++) {
			                      if (data.validity.RowIsValid(data.sel->get_index(i))) {
				                      throw InvalidInputException("[_LEGACY_ERROR_TEMP_1097] The field for corrupt "
				                                                  "records must be string type and nullable.");
			                      }
		                      }
		                      result.SetVectorType(VectorType::CONSTANT_VECTOR);
		                      ConstantVector::SetNull(result, count_t(args.size()));
	                      });
	reject.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	reject.SetFallible();
	vector<ExprP> args;
	args.push_back(
	    BoundCastExpression::AddCastToType(input.context, std::move(input.children[0]), LogicalType::VARCHAR));
	return BindSparkKernel(input.context, std::move(reject), std::move(args));
}

//! The pattern Spark reads a DATE / TIMESTAMP without a dateFormat / timestampFormat option with: yyyy-MM-dd and
//! yyyy-MM-dd HH:mm:ss (the formatters' default patterns), but under LEGACY the JSON / CSV timestamp default
//! yyyy-MM-dd'T'HH:mm:ss.SSSXXX
string DefaultDatetimePattern(ClientContext &context, bool is_date) {
	if (is_date) {
		return "yyyy-MM-dd";
	}
	return StringUtil::CIEquals(SparkConfGet(context, "spark.sql.legacy.timeParserPolicy"), "LEGACY")
	           ? "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
	           : "yyyy-MM-dd HH:mm:ss";
}

//! A DATE / TIMESTAMP read with an explicit dateFormat / timestampFormat: to_timestamp's parse, which also converts a
//! zone read from the text (flags 4: the JSON / CSV readers' lenient legacy parser, no ANSI error)
ExprP CoalesceOf(ExprP first, ExprP second);

bool LegacyReadFallback(FunctionBindExpressionInput &input, const string &reader) {
	if (!SparkConfEquals(input.context, "spark.sql.legacy.timeParserPolicy", "LEGACY")) {
		return false;
	}
	auto value = OptionValue(input, 2, "enableDateTimeParsingFallback");
	if (value.empty()) {
		value = SparkConfGet(input.context, "spark.sql.legacy." + reader + ".enableDateTimeParsingFallback");
	}
	return !StringUtil::CIEquals(value, "false");
}

ExprP ParseWithFormat(ClientContext &context, ExprP text, const string &format, const LogicalType &target,
                      bool ntz, bool fallback) {
	// Bind both readers over a reference: a volatile or scalar-subquery input must run only once.
	ExprP original;
	if (fallback && !ntz) {
		original = std::move(text);
		text = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0);
	}
	vector<ExprP> args;
	args.push_back(std::move(text));
	args.push_back(make_uniq<BoundConstantExpression>(Value(format)));
	args.push_back(make_uniq<BoundConstantExpression>(Value(target)));
	// flag 2: TIMESTAMP_NTZ never uses the legacy parser; flag 16: a zone in the text is not a TIMESTAMP_NTZ value here
	args.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(ntz ? 22 : 4)));
	FunctionBinder binder(context);
	auto parsed = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("parse_with_format"), std::move(args));
	if (!original) {
		return parsed;
	}
	vector<ExprP> cast_args;
	cast_args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0));
	cast_args.push_back(make_uniq<BoundConstantExpression>(Value(target)));
	auto retry = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(cast_args));
	shared_ptr<Expression> expression = CoalesceOf(std::move(parsed), std::move(retry));
	Value zone;
	context.TryGetCurrentSetting(Identifier("TimeZone"), zone);
	auto key = "spark_legacy_read_fallback@@" + zone.ToString() + (SparkAnsiEnabled(context) ? "_ansi=1_" : "_ansi=0_") +
	           format;
	ScalarFunction fn(Identifier(key), {LogicalType::VARCHAR}, target,
	                  [expression](DataChunk &args, ExpressionState &state, Vector &out) {
		                  ExpressionExecutor executor(state.GetContext(), *expression);
		                  executor.ExecuteExpression(args, out);
	                  });
	fn.SetFallible();
	vector<ExprP> values;
	values.push_back(std::move(original));
	return BindSparkKernel(context, std::move(fn), std::move(values));
}

//! The default read of a TIMESTAMP_NTZ field (Spark's stringToTimestampWithoutTimeZone without a zone): the lenient
//! conversion of the text, NULL where the text carries a zone (a time part followed by anything but seconds)
ExprP WithoutZone(ClientContext &context, ExprP text) {
	// the CASE takes its THEN's type: a VARCHAR whatever the caller passes (an untyped NULL folded from a constant)
	text = BoundCastExpression::AddCastToType(context, std::move(text), LogicalType::VARCHAR);
	vector<ExprP> match_args;
	match_args.push_back(text->Copy());
	match_args.push_back(make_uniq<BoundConstantExpression>(Value("[^:]*(:[0-9]{1,2}){0,2}(\\.[0-9]*)?\\s*")));
	auto zone_free = Call(context, "regexp_full_match", std::move(match_args));
	return make_uniq<BoundCaseExpression>(std::move(zone_free), std::move(text),
	                                      make_uniq<BoundConstantExpression>(Value(LogicalType::VARCHAR)));
}

//! The Spark cast of a text field to an interval type (TRY: NULL when it does not convert): the dialect's
//! interval_range_cast of the range, or calendar_interval_cast for the CalendarInterval
ExprP IntervalFromText(ClientContext &context, ExprP text, const LogicalType &type) {
	FunctionBinder binder(context);
	vector<ExprP> args;
	args.push_back(BoundCastExpression::AddCastToType(context, std::move(text), LogicalType::VARCHAR));
	int start, end;
	if (SparkIntervalRange(type, start, end)) {
		args.push_back(make_uniq<BoundConstantExpression>(Value(StringUtil::Upper(SparkIntervalRangeName(start, end)))));
		args.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("interval_range_cast"), std::move(args));
	}
	return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("calendar_interval_cast"), std::move(args));
}

//! DateTimeUtils.cleanLegacyTimestampStr: the text without "GMT" (the readers' way of Spark 1 and 2)
ExprP WithoutGmt(ClientContext &context, ExprP text) {
	vector<ExprP> args;
	args.push_back(std::move(text));
	args.push_back(make_uniq<BoundConstantExpression>(Value("GMT")));
	args.push_back(make_uniq<BoundConstantExpression>(Value("")));
	return Call(context, "replace", std::move(args));
}

//! COALESCE(first, second), the second evaluated only for the rows where the first is NULL
ExprP CoalesceOf(ExprP first, ExprP second) {
	auto type = first->GetReturnType();
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, type);
	result->GetChildrenMutable().push_back(std::move(first));
	result->GetChildrenMutable().push_back(std::move(second));
	return std::move(result);
}

void JsonControlsKernel(DataChunk &args, ExpressionState &, Vector &result);
ExprP BindFromJsonFields(FunctionBindExpressionInput &input, vector<pair<string, LogicalType>> &interval_fields);
vector<pair<string, string>> OptionPairs(const Value &options);

//! spark_strict: a from_json / from_csv schema that is empty after Java's trim (only characters up to U+0020):
//! DataType.fromDDL's parser finds no type. Spark's ParseException.withCommand gives it the class PARSE_EMPTY_STATEMENT
//! for an empty command but keeps the text it rendered first ("[PARSE_SYNTAX_ERROR] Syntax error at or near end of
//! input."): the class, which the message's bracket carries here, is Spark's getErrorClass
static void RejectEmptySchema(ClientContext &context, const string &schema) {
	if (!InStrictDialect(context)) {
		return;
	}
	for (auto c : schema) {
		if ((unsigned char)c > 0x20) {
			return;
		}
	}
	throw BinderException("[PARSE_EMPTY_STATEMENT] Syntax error at or near end of input.");
}

//! from_json(json, schema[, options]). JacksonParser converts a JSON string to an interval field with Cast(text, type)
//! (anything else, or a value that does not convert, is NULL in PERMISSIVE mode): such fields are read as strings and
//! converted here.
ExprP BindFromJson(FunctionBindExpressionInput &input) {
	vector<pair<string, LogicalType>> interval_fields;
	auto result = BindFromJsonFields(input, interval_fields);
	if (interval_fields.empty() || result->GetReturnType().id() != LogicalTypeId::STRUCT) {
		return result;
	}
	child_list_t<LogicalType> final_fields;
	vector<ExprP> values;
	for (auto &field : StructType::GetChildTypes(result->GetReturnType())) {
		vector<ExprP> extract_args;
		extract_args.push_back(result->Copy());
		extract_args.push_back(make_uniq<BoundConstantExpression>(Value(field.first.GetIdentifierName())));
		auto value = Call(input.context, "struct_extract", std::move(extract_args));
		auto entry = std::find_if(interval_fields.begin(), interval_fields.end(), [&](const pair<string, LogicalType> &f) {
			return f.first == field.first.GetIdentifierName();
		});
		if (entry != interval_fields.end()) {
			value = IntervalFromText(input.context, std::move(value), entry->second);
		}
		final_fields.emplace_back(field.first, value->GetReturnType());
		values.push_back(std::move(value));
	}
	auto type = LogicalType::STRUCT(std::move(final_fields));
	auto row = BoundCastExpression::AddCastToType(input.context, Call(input.context, "row", std::move(values)), type);
	auto valid = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	valid->GetChildrenMutable().push_back(std::move(result));
	return make_uniq<BoundCaseExpression>(std::move(valid), std::move(row), make_uniq<BoundConstantExpression>(Value(type)));
}

ExprP BindFromJsonFields(FunctionBindExpressionInput &input, vector<pair<string, LogicalType>> &interval_fields) {
	if (input.children.size() < 2 || input.children.size() > 3) {
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `from_json` requires [2, 3] parameters but the "
		                      "actual number is %llu. Please, refer to "
		                      "'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.",
		                      (unsigned long long)input.children.size());
	}
	auto schema = ConstantArgument(input, 1, "from_json").ToString();
	RejectEmptySchema(input.context, schema);
	DDLParser schema_parser(schema);
	schema_parser.reject_char_varchar =
	    InStrictDialect(input.context) && !SparkConfBool(input.context, "spark.sql.legacy.charVarcharAsString");
	schema_parser.timestamp_ntz =
	    StringUtil::CIEquals(SparkConfGet(input.context, "spark.sql.timestampType"), "TIMESTAMP_NTZ");
	schema_parser.intervals_as_string = true;
	auto type = schema_parser.Schema();
	interval_fields = schema_parser.interval_fields;
	JsonParseMode mode;
	mode.legacy_fallback = LegacyReadFallback(input, "json");
	mode.ntz_fields = schema_parser.ntz_fields;
	if (input.children.size() > 2 && input.children[2]->IsFoldable()) {
		mode.syntax = SparkJsonSyntax(OptionPairs(ExpressionExecutor::EvaluateScalar(input.context, *input.children[2])));
	}
	if (StringUtil::CIEquals(OptionValue(input, 2, "allowUnquotedControlChars"), "true")) {
		// JSONOptions.allowUnquotedControlChars: a raw control character in a string is read as itself
		ScalarFunction controls(Identifier("spark_json_controls"), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
		                        JsonControlsKernel);
		vector<ExprP> controls_args;
		controls_args.push_back(
		    BoundCastExpression::AddCastToType(input.context, std::move(input.children[0]), LogicalType::VARCHAR));
		input.children[0] = BindSparkKernel(input.context, std::move(controls), std::move(controls_args));
	}
	auto mode_option = StringUtil::Upper(OptionValue(input, 2, "mode"));
	if (mode_option == "DROPMALFORMED") {
		// Spark raises this when the expression is evaluated, not at analysis
		ScalarFunction reject(Identifier("spark_from_json_dropmalformed@@"), {LogicalType::VARCHAR}, type,
		                      [](DataChunk &, ExpressionState &, Vector &) {
			                      throw InvalidInputException("[_LEGACY_ERROR_TEMP_1099] from_json() doesn't support the "
			                                                  "DROPMALFORMED mode. Acceptable modes are PERMISSIVE and "
			                                                  "FAILFAST.");
		                      });
		reject.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reject.SetFallible();
		vector<ExprP> reject_args;
		reject_args.push_back(BoundCastExpression::AddCastToType(input.context, std::move(input.children[0]),
		                                                         LogicalType::VARCHAR));
		return BindSparkKernel(input.context, std::move(reject), std::move(reject_args));
	}
	mode.fail_fast = mode_option == "FAILFAST"; // any other value is PERMISSIVE
	auto corrupt = CorruptRecordName(input, OptionValue(input, 2, "columnNameOfCorruptRecord"));
	if (CorruptRecordFieldIsInvalid(type, corrupt)) {
		return RejectCorruptRecordField(input, "from_json", type);
	}
	if (type.id() == LogicalTypeId::STRUCT) {
		for (auto &field : StructType::GetChildTypes(type)) {
			if (field.first.GetIdentifierName() == corrupt && field.second.id() == LogicalTypeId::VARCHAR) {
				mode.corrupt_field = corrupt;
			}
		}
	}
	auto ts_format = OptionValue(input, 2, "timestampFormat");
	auto ntz_format = OptionValue(input, 2, "timestampNTZFormat");
	auto date_format = OptionValue(input, 2, "dateFormat");
	// LEGACY: a pattern SimpleDateFormat rejects fails on every value, which Spark then reads with its default parse
	if (SparkLegacyPatternRejected(input.context, ts_format)) {
		ts_format.clear();
	}
	if (SparkLegacyPatternRejected(input.context, date_format)) {
		date_format.clear();
	}
	mode.ntz_paths = schema_parser.ntz_paths;
	mode.ts_format = ts_format;
	mode.ntz_format = ntz_format;
	mode.date_format = date_format;
	auto is_ntz = [&](const Identifier &name) {
		return std::find(mode.ntz_fields.begin(), mode.ntz_fields.end(), name.GetIdentifierName()) != mode.ntz_fields.end();
	};
	// a DATE / TIMESTAMP field without a format option is read by Spark's DefaultDateFormatter / DefaultTimestampFormatter:
	// the lenient string conversion, then the strict yyyy-MM-dd / yyyy-MM-dd HH:mm:ss pattern, which raises
	// PARSE_DATETIME_BY_NEW_PARSER where only the legacy parser reads the text (and rolls 2024-02-30 over under LEGACY).
	// One with a format option is parsed where the document is (a text that does not match makes the record malformed);
	// here it is ISO text, or the seconds of a number
	bool datetimes = false;
	if (type.id() == LogicalTypeId::STRUCT) {
		for (auto &field : StructType::GetChildTypes(type)) {
			datetimes = datetimes || field.second.id() == LogicalTypeId::TIMESTAMP || field.second.id() == LogicalTypeId::DATE;
		}
	}
	if (datetimes) {
		vector<ExprP> raw_args;
		auto sanitized = SanitizeJson(input.context, std::move(input.children[0]), type, mode);
		auto json_text = BoundCastExpression::AddCastToType(input.context, std::move(sanitized), LogicalType::JSON());
		// every DATE / TIMESTAMP field is extracted as text; the default-format ones are converted below like Spark's
		// string conversions (a number stays its text)
		child_list_t<LogicalType> text_fields;
		for (auto &field : StructType::GetChildTypes(type)) {
			bool is_datetime = field.second.id() == LogicalTypeId::TIMESTAMP || field.second.id() == LogicalTypeId::DATE;
			text_fields.emplace_back(field.first, is_datetime ? LogicalType::VARCHAR : field.second);
		}
		raw_args.push_back(std::move(json_text));
		raw_args.push_back(make_uniq<BoundConstantExpression>(Value(JsonStructure(LogicalType::STRUCT(text_fields)))));
		auto raw = Call(input.context, "json_transform", std::move(raw_args));
		FunctionBinder binder(input.context);
		vector<ExprP> values;
		auto &fields = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < fields.size(); i++) {
			vector<ExprP> extract_args;
			extract_args.push_back(raw->Copy());
			extract_args.push_back(make_uniq<BoundConstantExpression>(Value(fields[i].first.GetIdentifierName())));
			auto field = Call(input.context, "struct_extract", std::move(extract_args));
			// a constant NULL input folds json_transform (declared ANY) and struct_extract to untyped NULLs: the field
			// is typed as the text it was extracted as, for the expressions built over it (DuckDB engine expert)
			field = BoundCastExpression::AddCastToType(input.context, std::move(field), text_fields[i].second);
			if (text_fields[i].second.id() != LogicalTypeId::VARCHAR || fields[i].second.id() == LogicalTypeId::VARCHAR) {
				values.push_back(BoundCastExpression::AddCastToType(input.context, std::move(field), fields[i].second));
				continue;
			}
			bool is_date = fields[i].second.id() == LogicalTypeId::DATE;
			bool ntz = !is_date && is_ntz(fields[i].first);
			vector<ExprP> cast_args;
			cast_args.push_back(ntz ? WithoutZone(input.context, field->Copy()) : field->Copy());
			cast_args.push_back(make_uniq<BoundConstantExpression>(Value(fields[i].second)));
			if (ntz) {
				cast_args.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
			}
			auto lenient = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(cast_args));
			if (!ntz) {
				vector<ExprP> clean_args;
				clean_args.push_back(WithoutGmt(input.context, field->Copy()));
				clean_args.push_back(make_uniq<BoundConstantExpression>(Value(fields[i].second)));
				lenient = CoalesceOf(std::move(lenient), binder.BindScalarFunction(Identifier(SPARK_SCHEMA),
				                                                                   Identifier("try_cast_value"),
				                                                                   std::move(clean_args)));
			}
			vector<ExprP> strict_args;
			strict_args.push_back(std::move(field));
			strict_args.push_back(make_uniq<BoundConstantExpression>(
			    Value(ntz ? string("yyyy-MM-dd HH:mm:ss") : DefaultDatetimePattern(input.context, is_date))));
			if (ntz) {
				strict_args.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(6)));
			}
			auto strict = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("parse_datetime"), std::move(strict_args));
			auto converted = CoalesceOf(std::move(lenient), BoundCastExpression::AddCastToType(input.context, std::move(strict), fields[i].second));
			values.push_back(std::move(converted));
		}
		auto row = BoundCastExpression::AddCastToType(input.context, Call(input.context, "row", std::move(values)), type);
		// a NULL input is a NULL struct (malformed JSON stays a struct of NULLs: the sanitizer made it valid JSON)
		auto valid = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
		valid->GetChildrenMutable().push_back(raw->Copy());
		return make_uniq<BoundCaseExpression>(std::move(valid), std::move(row), make_uniq<BoundConstantExpression>(Value(type)));
	}
	auto json = SanitizeJson(input.context, std::move(input.children[0]), type, mode);
	vector<ExprP> args;
	args.push_back(BoundCastExpression::AddCastToType(input.context, std::move(json), LogicalType::JSON()));
	args.push_back(make_uniq<BoundConstantExpression>(Value(JsonStructure(type))));
	auto result = Call(input.context, "json_transform", std::move(args));
	if (result->GetReturnType().id() == LogicalTypeId::SQLNULL) {
		// a NULL (or empty) constant input: still the schema's type
		return make_uniq<BoundConstantExpression>(Value(type));
	}
	if (result->GetReturnType() != type) {
		// TIMESTAMP_NTZ leaves: json_transform returns DuckDB's TIMESTAMP (the same wall clock)
		return BoundCastExpression::AddCastToType(input.context, std::move(result), type);
	}
	return result;
}

//===----------------------------------------------------------------------===//
// CSV
//===----------------------------------------------------------------------===//
//! UnivocityParser's converters that are Java's parsers; NULL where they fail
template <class T, class F>
void CsvValuesOf(DataChunk &args, Vector &result, F parse) {
	UnaryExecutor::Execute<string_t, T>(args.data[0], result, args.size(), [&](string_t text) -> optional<T> {
		T value {};
		if (!parse(text.GetData(), text.GetSize(), value)) {
			return optional<T>();
		}
		return value;
	});
}

template <class T>
void CsvIntegers(DataChunk &args, Vector &result) {
	CsvValuesOf<T>(args, result, [](const char *data, idx_t size, T &value) {
		int64_t integer;
		if (!SparkCsvParseInteger(data, size, NumericLimits<T>::Minimum(), NumericLimits<T>::Maximum(), integer)) {
			return false;
		}
		value = static_cast<T>(integer);
		return true;
	});
}

template <class T>
void CsvDecimals(DataChunk &args, Vector &result, const LogicalType &type) {
	auto width = DecimalType::GetWidth(type), scale = DecimalType::GetScale(type);
	string plain, digits;
	CsvValuesOf<T>(args, result, [&](const char *data, idx_t size, T &value) {
		if (memchr(data, ',', size)) {
			// ExprUtils.getDecimalParser
			plain.assign(data, size);
			plain.erase(std::remove(plain.begin(), plain.end(), ','), plain.end());
			data = plain.data();
			size = plain.size();
		}
		bool negative;
		int64_t digits_scale;
		hugeint_t number;
		return SparkJavaParseDecimal(data, size, negative, digits, digits_scale) &&
		       SparkDecimalToScale(negative, digits, digits_scale, width, scale, number) &&
		       Hugeint::TryCast<T>(number, value);
	});
}

void CsvValues(DataChunk &args, Vector &result, const LogicalType &type, const string &nan, const string &positive,
               const string &negative) {
	auto special = [&](const char *data, idx_t size, double &value) {
		string_t text(data, NumericCast<uint32_t>(size));
		if (text == string_t(nan)) {
			value = std::numeric_limits<double>::quiet_NaN();
		} else if (text == string_t(negative)) {
			value = -std::numeric_limits<double>::infinity();
		} else if (text == string_t(positive)) {
			value = std::numeric_limits<double>::infinity();
		} else {
			return false;
		}
		return true;
	};
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		return CsvIntegers<int8_t>(args, result);
	case LogicalTypeId::SMALLINT:
		return CsvIntegers<int16_t>(args, result);
	case LogicalTypeId::INTEGER:
		return CsvIntegers<int32_t>(args, result);
	case LogicalTypeId::BIGINT:
		return CsvIntegers<int64_t>(args, result);
	case LogicalTypeId::BOOLEAN:
		return CsvValuesOf<bool>(args, result, SparkCsvParseBoolean);
	case LogicalTypeId::DOUBLE:
		return CsvValuesOf<double>(args, result, [&](const char *data, idx_t size, double &value) {
			return special(data, size, value) || SparkJavaParseDouble(data, size, value);
		});
	case LogicalTypeId::FLOAT:
		return CsvValuesOf<float>(args, result, [&](const char *data, idx_t size, float &value) {
			double other;
			if (special(data, size, other)) {
				value = static_cast<float>(other);
				return true;
			}
			return SparkJavaParseFloat(data, size, value);
		});
	default:
		switch (type.InternalType()) {
		case PhysicalType::INT16:
			return CsvDecimals<int16_t>(args, result, type);
		case PhysicalType::INT32:
			return CsvDecimals<int32_t>(args, result, type);
		case PhysicalType::INT64:
			return CsvDecimals<int64_t>(args, result, type);
		default:
			return CsvDecimals<hugeint_t>(args, result, type);
		}
	}
}

//! The CSVOptions of an options map (a constant argument), read once
vector<pair<string, string>> OptionPairs(const Value &options) {
	vector<pair<string, string>> result;
	if (options.IsNull() || options.type().id() != LogicalTypeId::MAP) {
		return result;
	}
	for (auto &entry : MapValue::GetChildren(options)) {
		auto &kv = StructValue::GetChildren(entry);
		if (!kv[0].IsNull() && !kv[1].IsNull()) {
			result.emplace_back(kv[0].ToString(), kv[1].ToString());
		}
	}
	return result;
}

//! A text field (0) converted by an expression, one value at a time; a value whose conversion raises did not convert
class TextProbe {
public:
	TextProbe(ClientContext &context, ExprP expression_p)
	    : expression(std::move(expression_p)), executor(context, *expression), result(expression->GetReturnType()) {
		input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 1);
	}
	bool Converts(const string_t &text) {
		input.Reset();
		result.Initialize();
		FlatVector::GetDataMutable<string_t>(input.data[0])[0] = StringVector::AddString(input.data[0], text);
		input.SetCardinality(1);
		try {
			executor.ExecuteExpression(input, result);
		} catch (InvalidInputException &) {
			return false;
		} catch (ConversionException &) {
			return false;
		} catch (OutOfRangeException &) {
			return false;
		}
		return !result.GetValue(0).IsNull();
	}

private:
	ExprP expression;
	ExpressionExecutor executor;
	DataChunk input;
	Vector result;
};

//! TIMESTAMP_NTZ as a type of its own (DuckDB's TIMESTAMP is Spark's TIMESTAMP)
bool IsNtzType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIMESTAMP && type.HasAlias();
}

} // namespace

LogicalType SparkTimestampNtzType() {
	return LogicalType(LogicalTypeId::TIMESTAMP,
	                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_timestamp_ntz"));
}

//===----------------------------------------------------------------------===//
// JsonInferSchema
//===----------------------------------------------------------------------===//
struct JsonType {
	//! (a struct can have fields of the same name, sorted; an array's element is its only field)
	enum class Kind : uint8_t { NONE, STRING, BOOLEAN, LONG, DOUBLE, DECIMAL, TIMESTAMP, NTZ, STRUCT, ARRAY };
	Kind kind = Kind::NONE;
	int64_t precision = 0, scale = 0;
	vector<pair<string, JsonType>> fields;

	JsonType() = default;
	explicit JsonType(Kind kind) : kind(kind) {
	}
	static JsonType Decimal(int64_t precision, int64_t scale) {
		JsonType result(Kind::DECIMAL);
		result.precision = precision;
		result.scale = scale;
		return result;
	}
	static JsonType Array(JsonType element) {
		JsonType result(Kind::ARRAY);
		result.fields.emplace_back(string(), std::move(element));
		return result;
	}
	bool operator==(const JsonType &other) const {
		return kind == other.kind && precision == other.precision && scale == other.scale && fields == other.fields;
	}
};

//! The inference options of JSONOptions
struct JsonInferenceOptions {
	JsonInferenceOptions(ClientContext &context, const vector<pair<string, string>> &options) : syntax(options) {
		primitives_as_string = SparkBooleanOption(options, "primitivesasstring", false);
		prefers_decimal = SparkBooleanOption(options, "prefersdecimal", false);
		drop_null = SparkBooleanOption(options, "dropfieldifallnull", false);
		case_sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
		if (!SparkBooleanOption(options, "infertimestamp", false)) {
			return;
		}
		bool legacy = SparkConfEquals(context, "spark.sql.legacy.timeParserPolicy", "LEGACY");
		auto text = []() { return make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0); };
		auto lenient = [&](ExprP value, bool is_ntz) {
			vector<ExprP> args;
			args.push_back(std::move(value));
			args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::TIMESTAMP)));
			if (is_ntz) {
				args.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
			}
			FunctionBinder binder(context);
			return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(args));
		};
		auto option = [&](const string &key) {
			auto value = SparkCsvOptions::Find(options, key);
			return value ? *value : string();
		};
		auto format = option("timestampformat"), ntz_format = option("timestampntzformat");
		if (format.empty() && legacy) {
			format = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
		}
		timestamp = make_uniq<TextProbe>(
		    context, format.empty() ? lenient(text(), false)
		                            : ParseWithFormat(context, text(), format, LogicalType::TIMESTAMP, false, false));
		if (StringUtil::CIEquals(SparkConfGet(context, "spark.sql.timestampType"), "TIMESTAMP_NTZ")) {
			ntz = make_uniq<TextProbe>(
			    context, ntz_format.empty() ? lenient(WithoutZone(context, text()), true)
			                                : ParseWithFormat(context, text(), ntz_format, LogicalType::TIMESTAMP, true, false));
		}
		if (legacy) {
			legacy_timestamp = make_uniq<TextProbe>(context, lenient(WithoutZone(context, text()), true));
		}
	}

	SparkJsonSyntax syntax;
	bool primitives_as_string, prefers_decimal, drop_null, case_sensitive;
	unique_ptr<TextProbe> timestamp, ntz, legacy_timestamp;
};

struct JsonTypes {
	using Kind = JsonType::Kind;
	JsonInferenceOptions &options;

	//! DecimalType(max(precision, scale), scale) of a BigDecimal, or DOUBLE when it is too long
	static JsonType NumberType(const string &text) {
		bool negative;
		string digits;
		int64_t scale;
		if (!SparkJavaParseDecimal(text.data(), text.size(), negative, digits, scale)) {
			throw SparkJsonSanitizer::Malformed();
		}
		auto precision = MaxValue<int64_t>(NumericCast<int64_t>(digits.size()), scale);
		if (precision > 38) {
			return JsonType(Kind::DOUBLE);
		}
		if (scale < 0) {
			throw BinderException("[INTERNAL_ERROR] Negative scale is not allowed: %lld. Set the config "
			                            "\"spark.sql.legacy.allowNegativeScaleOfDecimal\" to \"true\" to allow it.",
			                            (long long)scale);
		}
		return JsonType::Decimal(precision, scale);
	}

	JsonType StringField(const string &text) {
		if (text.empty()) {
			return JsonType();
		}
		if (options.prefers_decimal) {
			bool negative;
			string digits;
			int64_t scale;
			auto plain = StringUtil::Replace(text, ",", "");
			if (SparkJavaParseDecimal(plain.data(), plain.size(), negative, digits, scale) && digits.size() <= 38 &&
			    scale >= 0 && scale <= int64_t(digits.size())) {
				return JsonType::Decimal(NumericCast<int64_t>(digits.size()), scale);
			}
		}
		if (options.timestamp) {
			if (options.ntz && options.ntz->Converts(text)) {
				return JsonType(Kind::NTZ);
			}
			if (options.timestamp->Converts(text) ||
			    (options.legacy_timestamp && options.legacy_timestamp->Converts(text))) {
				return JsonType(Kind::TIMESTAMP);
			}
		}
		return JsonType(Kind::STRING);
	}

	//! inferField
	JsonType Infer(SparkJsonSanitizer &reader, idx_t depth) {
		using Token = SparkJsonSanitizer::Token;
		if (depth > SparkJsonSanitizer::MAX_DEPTH) {
			throw SparkJsonSanitizer::Malformed();
		}
		auto token = reader.Peek();
		switch (token) {
		case Token::OBJECT: {
			JsonType result(Kind::STRUCT);
			reader.ReadObject([&](const string &key) { result.fields.emplace_back(key, Infer(reader, depth + 1)); });
			std::stable_sort(result.fields.begin(), result.fields.end(),
			                 [](const pair<string, JsonType> &a, const pair<string, JsonType> &b) {
				                 return a.first < b.first;
			                 });
			return result;
		}
		case Token::ARRAY: {
			JsonType element;
			reader.ReadArray([&]() { element = Compatible(element, Infer(reader, depth + 1)); });
			return JsonType::Array(std::move(element));
		}
		case Token::STRING:
			return StringField(reader.ReadString());
		case Token::TRUE_:
		case Token::FALSE_:
			reader.ReadWord(token == Token::TRUE_ ? "true" : "false");
			return JsonType(options.primitives_as_string ? Kind::STRING : Kind::BOOLEAN);
		case Token::NULL_:
			reader.ReadWord("null");
			return JsonType();
		case Token::NON_NUMERIC:
			reader.ReadNonNumeric();
			if (options.prefers_decimal && !options.primitives_as_string) {
				throw SparkJsonSanitizer::Malformed();
			}
			return JsonType(options.primitives_as_string ? Kind::STRING : Kind::DOUBLE);
		default: {
			auto text = reader.ReadNumber();
			if (options.primitives_as_string) {
				return JsonType(Kind::STRING);
			}
			int64_t integer;
			if (token == Token::INT && TryCast::Operation(string_t(text), integer)) {
				return JsonType(Kind::LONG);
			}
			return token == Token::INT || options.prefers_decimal ? NumberType(text) : JsonType(Kind::DOUBLE);
		}
		}
	}

	//! TypeCoercion.findTightestCommonType
	bool Tightest(const JsonType &a, const JsonType &b, JsonType &result) const {
		if (a == b || b.kind == Kind::NONE) {
			result = a;
			return true;
		}
		if (a.kind == Kind::NONE) {
			result = b;
			return true;
		}
		auto pair_of = [&](Kind x, Kind y) {
			return (a.kind == x && b.kind == y) || (a.kind == y && b.kind == x);
		};
		if (pair_of(Kind::LONG, Kind::DOUBLE)) {
			result = JsonType(Kind::DOUBLE);
			return true;
		}
		if (pair_of(Kind::TIMESTAMP, Kind::NTZ)) {
			result = JsonType(Kind::TIMESTAMP);
			return true;
		}
		if (pair_of(Kind::LONG, Kind::DECIMAL)) {
			auto &decimal = a.kind == Kind::DECIMAL ? a : b;
			if (decimal.precision - decimal.scale >= 20) {
				result = decimal;
				return true;
			}
			return false;
		}
		if (a.kind != b.kind || a.fields.size() != b.fields.size() ||
		    (a.kind != Kind::ARRAY && a.kind != Kind::STRUCT)) {
			return false;
		}
		JsonType merged(a.kind);
		for (idx_t i = 0; i < a.fields.size(); i++) {
			JsonType field;
			auto &x = a.fields[i], &y = b.fields[i];
			if (!(options.case_sensitive ? x.first == y.first : StringUtil::CIEquals(x.first, y.first)) ||
			    !Tightest(x.second, y.second, field)) {
				return false;
			}
			merged.fields.emplace_back(x.first, std::move(field));
		}
		result = std::move(merged);
		return true;
	}

	//! compatibleType
	JsonType Compatible(const JsonType &a, const JsonType &b) const {
		JsonType result;
		if (Tightest(a, b, result)) {
			return result;
		}
		if (a.kind == Kind::STRUCT && b.kind == Kind::STRUCT) {
			result = JsonType(Kind::STRUCT);
			idx_t i = 0, j = 0;
			while (i < a.fields.size() || j < b.fields.size()) {
				auto order = i == a.fields.size()   ? 1
				             : j == b.fields.size() ? -1
				                                    : a.fields[i].first.compare(b.fields[j].first);
				if (order == 0) {
					result.fields.emplace_back(a.fields[i].first, Compatible(a.fields[i].second, b.fields[j].second));
					i++;
					j++;
				} else {
					result.fields.push_back(order < 0 ? a.fields[i++] : b.fields[j++]);
				}
			}
			return result;
		}
		if (a.kind == Kind::ARRAY && b.kind == Kind::ARRAY) {
			return JsonType::Array(Compatible(a.fields[0].second, b.fields[0].second));
		}
		auto number = [](const JsonType &type) {
			return type.kind == Kind::LONG || type.kind == Kind::DOUBLE || type.kind == Kind::DECIMAL;
		};
		if (number(a) && number(b)) {
			if (a.kind == Kind::DOUBLE || b.kind == Kind::DOUBLE) {
				return JsonType(Kind::DOUBLE);
			}
			auto x = a.kind == Kind::LONG ? JsonType::Decimal(20, 0) : a;
			auto y = b.kind == Kind::LONG ? JsonType::Decimal(20, 0) : b;
			auto scale = MaxValue(x.scale, y.scale);
			auto range = MaxValue(x.precision - x.scale, y.precision - y.scale);
			return range + scale > 38 ? JsonType(Kind::DOUBLE) : JsonType::Decimal(range + scale, scale);
		}
		return JsonType(Kind::STRING);
	}

	//! canonicalizeType: false for a type that is left out
	bool Canonical(const JsonType &type, JsonType &result) const {
		if (type.kind == Kind::NONE) {
			result = JsonType(Kind::STRING);
			return !options.drop_null;
		}
		if (type.kind == Kind::ARRAY) {
			JsonType element;
			if (!Canonical(type.fields[0].second, element)) {
				return false;
			}
			result = JsonType::Array(std::move(element));
			return true;
		}
		if (type.kind != Kind::STRUCT) {
			result = type;
			return true;
		}
		result = JsonType(Kind::STRUCT);
		for (auto &field : type.fields) {
			JsonType canonical;
			if (!field.first.empty() && Canonical(field.second, canonical)) {
				result.fields.emplace_back(field.first, std::move(canonical));
			}
		}
		return !result.fields.empty();
	}

	//! DataType.sql
	static string Sql(const JsonType &type) {
		switch (type.kind) {
		case Kind::BOOLEAN:
			return "BOOLEAN";
		case Kind::LONG:
			return "BIGINT";
		case Kind::DOUBLE:
			return "DOUBLE";
		case Kind::DECIMAL:
			return "DECIMAL(" + to_string(type.precision) + "," + to_string(type.scale) + ")";
		case Kind::TIMESTAMP:
			return "TIMESTAMP";
		case Kind::NTZ:
			return "TIMESTAMP_NTZ";
		case Kind::ARRAY:
			return "ARRAY<" + Sql(type.fields[0].second) + ">";
		case Kind::STRUCT: {
			string result;
			for (auto &field : type.fields) {
				bool plain = field.first.find_first_not_of("0123456789") != string::npos;
				for (auto c : field.first) {
					plain = plain && ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_');
				}
				result += (result.empty() ? "" : ", ") +
				          (plain ? field.first : "`" + StringUtil::Replace(field.first, "`", "``") + "`") + ": " +
				          Sql(field.second);
			}
			return "STRUCT<" + result + ">";
		}
		default:
			return "STRING";
		}
	}
};

void SchemaOfJsonKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	JsonInferenceOptions options(state.GetContext(), args.ColumnCount() > 1 ? OptionPairs(args.data[1].GetValue(0))
	                                                                       : vector<pair<string, string>>());
	JsonTypes types {options};
	using Kind = JsonType::Kind;
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		SparkJsonSanitizer reader(s.GetData(), s.GetSize());
		reader.syntax = options.syntax;
		JsonType type;
		try {
			reader.SkipSpace();
			if (reader.p < reader.end) {
				// (no token at all is a STRING: schema_of_json('') = 'STRING')
				type = types.Infer(reader, 0);
			}
		} catch (SparkJsonSanitizer::Malformed &) {
			throw InvalidInputException("com.fasterxml.jackson.core.JsonParseException: Malformed JSON");
		}
		if (type.kind != Kind::STRUCT && type.kind != Kind::ARRAY && type.kind != Kind::STRING && reader.p < reader.end &&
		    !strchr(" \t\r\n", *reader.p)) {
			// Jackson: a number must be followed by a separator ('2024-01-01')
			throw InvalidInputException("com.fasterxml.jackson.core.JsonParseException: Unexpected character ('%c' "
			                            "(code %d)): Expected space separating root-level values",
			                            *reader.p, int((unsigned char)*reader.p));
		}
		JsonType canonical;
		if (!types.Canonical(type, canonical)) {
			// SchemaOfJson: an empty struct (or array of them) stays, anything else is a STRING
			canonical = JsonType(type.kind == Kind::STRUCT ? Kind::STRUCT : Kind::STRING);
			if (type.kind == Kind::ARRAY && type.fields[0].second.kind == Kind::STRUCT) {
				canonical = JsonType::Array(JsonType(Kind::STRUCT));
			}
		}
		return StringVector::AddString(result, JsonTypes::Sql(canonical));
	});
}

//! CSVInferSchema
struct SparkCsvInference::State {
	State(ClientContext &context, const SparkCsvOptions &options) : options(options) {
		bool legacy = SparkConfEquals(context, "spark.sql.legacy.timeParserPolicy", "LEGACY");
		prefer_date = options.prefer_date && !legacy;
		default_ntz = StringUtil::CIEquals(SparkConfGet(context, "spark.sql.timestampType"), "TIMESTAMP_NTZ");
		auto text = []() { return make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0); };
		auto lenient = [&](ExprP value, bool ntz) {
			vector<ExprP> args;
			args.push_back(std::move(value));
			args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::TIMESTAMP)));
			if (ntz) {
				args.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
			}
			FunctionBinder binder(context);
			return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(args));
		};
		auto date_format = options.date_format.empty() ? "yyyy-MM-dd" : options.date_format;
		date = make_uniq<TextProbe>(context,
		                            ParseWithFormat(context, text(), date_format, LogicalType::DATE, false, false));
		auto format = options.timestamp_format;
		if (format.empty() && legacy) {
			format = DefaultDatetimePattern(context, false);
		}
		timestamp = make_uniq<TextProbe>(
		    context, format.empty() ? lenient(text(), false)
		                            : ParseWithFormat(context, text(), format, LogicalType::TIMESTAMP, false, false));
		if (default_ntz) {
			ntz = make_uniq<TextProbe>(
			    context, options.ntz_format.empty()
			                 ? lenient(WithoutZone(context, text()), true)
			                 : ParseWithFormat(context, text(), options.ntz_format, LogicalType::TIMESTAMP, true, false));
		}
		static const unordered_set<string> DATES = {"yyyy-MM-dd", "yyyy-M-d", "yyyy-M-dd", "yyyy-MM-d",
		                                            "yyyy-MM",    "yyyy-M",   "yyyy"};
		dates_are_timestamps = format.empty() && DATES.count(date_format);
		dates_are_ntz = options.ntz_format.empty() && DATES.count(date_format);
	}

	const SparkCsvOptions options;
	unique_ptr<TextProbe> date, timestamp, ntz;
	bool prefer_date, default_ntz, dates_are_timestamps, dates_are_ntz;

	LogicalType Infer(const LogicalType &so_far, const string_t &field) {
		auto data = field.GetData();
		auto size = field.GetSize();
		int64_t integer;
		switch (so_far.id()) {
		case LogicalTypeId::SQLNULL:
		case LogicalTypeId::INTEGER:
			if (SparkCsvParseInteger(data, size, NumericLimits<int32_t>::Minimum(), NumericLimits<int32_t>::Maximum(),
			                         integer)) {
				return LogicalType::INTEGER;
			}
			DUCKDB_EXPLICIT_FALLTHROUGH;
		case LogicalTypeId::BIGINT:
			if (SparkCsvParseInteger(data, size, NumericLimits<int64_t>::Minimum(), NumericLimits<int64_t>::Maximum(),
			                         integer)) {
				return LogicalType::BIGINT;
			}
			DUCKDB_EXPLICIT_FALLTHROUGH;
		case LogicalTypeId::DECIMAL: {
			bool negative;
			string digits;
			int64_t scale;
			if (SparkJavaParseDecimal(data, size, negative, digits, scale) && scale == 0 && digits.size() <= 38) {
				return LogicalType::DECIMAL(NumericCast<uint8_t>(digits.size()), 0);
			}
			DUCKDB_EXPLICIT_FALLTHROUGH;
		}
		case LogicalTypeId::DOUBLE: {
			double number;
			if (SparkJavaParseDouble(data, size, number) || field == string_t(options.nan_value) ||
			    field == string_t(options.negative_inf) || field == string_t(options.positive_inf)) {
				return LogicalType::DOUBLE;
			}
			if (prefer_date && date->Converts(field)) {
				return LogicalType::DATE;
			}
			break;
		}
		case LogicalTypeId::DATE:
			if (date->Converts(field)) {
				return LogicalType::DATE;
			}
			break;
		default:
			break;
		}
		if (so_far.id() == LogicalTypeId::VARCHAR) {
			return LogicalType::VARCHAR;
		}
		if (so_far.id() != LogicalTypeId::BOOLEAN) {
			if (default_ntz && !(so_far.id() == LogicalTypeId::TIMESTAMP && !IsNtzType(so_far)) && ntz->Converts(field)) {
				return SparkTimestampNtzType();
			}
			if (timestamp->Converts(field)) {
				return LogicalType::TIMESTAMP;
			}
		}
		bool boolean;
		return SparkCsvParseBoolean(data, size, boolean) ? LogicalType::BOOLEAN : LogicalType::VARCHAR;
	}

	LogicalType Merge(const LogicalType &a, const LogicalType &b) {
		if (a.id() == LogicalTypeId::SQLNULL || (a == b && IsNtzType(a) == IsNtzType(b))) {
			return b;
		}
		auto rank = [](const LogicalType &type) {
			return type.id() == LogicalTypeId::INTEGER   ? 1
			       : type.id() == LogicalTypeId::BIGINT  ? 2
			       : type.id() == LogicalTypeId::DECIMAL ? 3
			       : type.id() == LogicalTypeId::DOUBLE  ? 4
			                                             : 0;
		};
		if (rank(a) && rank(b)) {
			if (rank(a) != 3 && rank(b) != 3) {
				return rank(a) > rank(b) ? a : b;
			}
			auto width = [&](const LogicalType &type) {
				return rank(type) == 1 ? 10 : rank(type) == 2 ? 20 : DecimalType::GetWidth(type);
			};
			return rank(a) == 4 || rank(b) == 4 ? LogicalType(LogicalType::DOUBLE)
			                                    : LogicalType::DECIMAL(MaxValue<uint8_t>(width(a), width(b)), 0);
		}
		if (a.id() == LogicalTypeId::DATE || b.id() == LogicalTypeId::DATE) {
			auto &other = a.id() == LogicalTypeId::DATE ? b : a;
			if (other.id() == LogicalTypeId::TIMESTAMP && (IsNtzType(other) ? dates_are_ntz : dates_are_timestamps)) {
				return other;
			}
			return LogicalType::VARCHAR;
		}
		if (a.id() == LogicalTypeId::TIMESTAMP && b.id() == LogicalTypeId::TIMESTAMP) {
			return LogicalType::TIMESTAMP;
		}
		return LogicalType::VARCHAR;
	}
};

SparkCsvInference::SparkCsvInference(ClientContext &context, const SparkCsvOptions &options)
    : state(make_uniq<State>(context, options)) {
}
SparkCsvInference::~SparkCsvInference() {
}
void SparkCsvInference::Add(LogicalType &so_far, const string_t &field) {
	if (so_far.id() == LogicalTypeId::VARCHAR || field.GetSize() == 0 || field == string_t(state->options.null_value)) {
		return;
	}
	so_far = state->Merge(so_far, state->Infer(so_far, field));
}

//! The conversion of a CSV field (NULL for the null value) to `type`: NULL where UnivocityParser's converter fails
unique_ptr<Expression> SparkCsvConvert(ClientContext &context, unique_ptr<Expression> field, const LogicalType &type,
                                       bool ntz, const SparkCsvOptions &options) {
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return field;
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::DECIMAL: {
		if (type.id() == LogicalTypeId::DECIMAL && !options.locale.empty() &&
		    !StringUtil::CIEquals(options.locale, "en-US")) {
			throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: DECIMAL values of a CSV text in the "
			                      "locale %s.",
			                      options.locale);
		}
		auto nan = options.nan_value, positive = options.positive_inf, negative = options.negative_inf;
		ScalarFunction convert(Identifier("spark_csv_value@@" + type.ToString() + "@@" + nan + "@@" + positive + "@@" +
		                                  negative),
		                       {LogicalType::VARCHAR}, type,
		                       [type, nan, positive, negative](DataChunk &args, ExpressionState &, Vector &result) {
			                       CsvValues(args, result, type, nan, positive, negative);
		                       });
		vector<ExprP> args;
		args.push_back(std::move(field));
		return BindSparkKernel(context, std::move(convert), std::move(args));
	}
	default:
		break;
	}
	if (type.id() != LogicalTypeId::DATE && type.id() != LogicalTypeId::TIMESTAMP) {
		if (type.id() == LogicalTypeId::INTERVAL) {
			return IntervalFromText(context, std::move(field), type);
		}
		vector<ExprP> args;
		args.push_back(std::move(field));
		args.push_back(make_uniq<BoundConstantExpression>(Value(type)));
		FunctionBinder binder(context);
		return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(args));
	}
	bool is_date = type.id() == LogicalTypeId::DATE;
	if (!is_date && !ntz && !options.time_zone.empty() &&
	    options.time_zone != SparkConfGet(context, "spark.sql.session.timeZone")) {
		throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: a TIMESTAMP of a CSV text in a "
		                      "timeZone (%s) other than the session's.",
		                      options.time_zone);
	}
	auto format = is_date ? options.date_format : ntz ? options.ntz_format : options.timestamp_format;
	// the way of Spark 2 after the format: the option, the setting, else when no format is given
	auto fallback = options.fallback;
	if (fallback.empty()) {
		fallback = SparkConfGet(context, "spark.sql.legacy.csv.enableDateTimeParsingFallback");
	}
	bool legacy = SparkConfEquals(context, "spark.sql.legacy.timeParserPolicy", "LEGACY");
	bool given = StringUtil::CIEquals(fallback, "true") || StringUtil::CIEquals(fallback, "false");
	bool lenient = given ? StringUtil::CIEquals(fallback, "true") : legacy || format.empty();
	if (!ntz && SparkLegacyPatternRejected(context, format)) {
		format.clear(); // read as when the format fails: the default parse
	}
	if (!format.empty()) {
		return ParseWithFormat(context, std::move(field), format, type, ntz, lenient);
	}
	if (is_date && !lenient) {
		return ParseWithFormat(context, std::move(field), "yyyy-MM-dd", type, false, false);
	}
	// DefaultDateFormatter / DefaultTimestampFormatter: after the lenient conversion, the strict pattern (see from_json)
	FunctionBinder binder(context);
	vector<ExprP> cast_args;
	cast_args.push_back(ntz ? WithoutZone(context, field->Copy()) : field->Copy());
	cast_args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType(type.id()))));
	if (ntz) {
		cast_args.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
	}
	auto cast = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"), std::move(cast_args));
	if (!ntz) {
		vector<ExprP> clean_args;
		clean_args.push_back(WithoutGmt(context, field->Copy()));
		clean_args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType(type.id()))));
		cast = CoalesceOf(std::move(cast), binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("try_cast_value"),
		                                                             std::move(clean_args)));
	}
	vector<ExprP> strict_args;
	strict_args.push_back(std::move(field));
	strict_args.push_back(make_uniq<BoundConstantExpression>(
	    Value(ntz ? string("yyyy-MM-dd HH:mm:ss") : DefaultDatetimePattern(context, is_date))));
	if (ntz) {
		strict_args.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(6)));
	}
	auto strict = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("parse_datetime"), std::move(strict_args));
	return CoalesceOf(std::move(cast),
	                  BoundCastExpression::AddCastToType(context, std::move(strict), LogicalType(type.id())));
}

namespace {

//! schema_of_csv: SchemaOfCsv.eval
void SchemaOfCsvKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	SparkCsvOptions options(args.ColumnCount() > 1 ? OptionPairs(args.data[1].GetValue(0)) : vector<pair<string, string>>());
	SparkCsvParser parser(options);
	SparkCsvInference inference(state.GetContext(), options);
	SparkCsvRecord record;
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t line) {
		if (!parser.ParseLine(line.GetData(), line.GetSize(), record)) {
			throw InvalidInputException("schema_of_csv: the text holds no record (java.lang.NullPointerException in Spark)");
		}
		string out = "STRUCT<";
		for (idx_t i = 0; i < record.values.size(); i++) {
			LogicalType type = LogicalType::SQLNULL;
			inference.Add(type, record.values[i]);
			out += (i > 0 ? ", _c" : "_c") + to_string(i) + ": " +
			       (type.id() == LogicalTypeId::SQLNULL ? string("STRING")
			        : IsNtzType(type)                   ? string("TIMESTAMP_NTZ")
			                                            : SparkTypeSQL(type));
		}
		return StringVector::AddString(result, out + ">");
	});
}

//! The values of each line (univocity's parseLine), the null value as NULL; an empty list where there is no record
void CsvTokens(DataChunk &args, Vector &result, const SparkCsvOptions &options) {
	auto count = args.size();
	SparkCsvParser parser(options);
	SparkCsvRecord record;
	auto null_value = string_t(options.null_value);
	UnifiedVectorFormat format;
	args.data[0].ToUnifiedFormat(format);
	auto lines = UnifiedVectorFormat::GetData<string_t>(format);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	idx_t offset = 0;
	for (idx_t i = 0; i < count; i++) {
		auto idx = format.sel->get_index(i);
		entries[i] = list_entry_t(offset, 0);
		if (!format.validity.RowIsValid(idx)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		if (!parser.ParseLine(lines[idx].GetData(), lines[idx].GetSize(), record)) {
			continue;
		}
		ListVector::Reserve(result, offset + record.values.size());
		auto &child = ListVector::GetChildMutable(result);
		auto data = FlatVector::GetDataMutable<string_t>(child);
		for (auto &value : record.values) {
			if (value == null_value) {
				FlatVector::ValidityMutable(child).SetInvalid(offset++);
			} else {
				data[offset++] = StringVector::AddString(child, value);
			}
		}
		ListVector::SetListSize(result, offset);
		entries[i].length = record.values.size();
	}
	ListVector::SetListSize(result, offset);
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! from_csv(str, schema[, options]) -> struct, fields converted like UnivocityParser
ExprP BindFromCsv(FunctionBindExpressionInput &input) {
	if (input.children.size() < 2 || input.children.size() > 3) {
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `from_csv` requires [2, 3] parameters but the "
		                      "actual number is %llu. Please, refer to "
		                      "'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.",
		                      (unsigned long long)input.children.size());
	}
	auto schema = ConstantArgument(input, 1, "from_csv").ToString();
	RejectEmptySchema(input.context, schema);
	DDLParser schema_parser(schema);
	schema_parser.reject_char_varchar =
	    InStrictDialect(input.context) && !SparkConfBool(input.context, "spark.sql.legacy.charVarcharAsString");
	schema_parser.timestamp_ntz =
	    StringUtil::CIEquals(SparkConfGet(input.context, "spark.sql.timestampType"), "TIMESTAMP_NTZ");
	auto type = schema_parser.Schema();
	if (type.id() != LogicalTypeId::STRUCT) {
		throw BinderException("[INVALID_SCHEMA.NON_STRUCT_TYPE] The input schema \"%s\" is not a valid schema string. "
		                      "The input expression must be evaluated to a struct type.",
		                      schema);
	}
	auto corrupt = CorruptRecordName(input, OptionValue(input, 2, "columnNameOfCorruptRecord"));
	if (CorruptRecordFieldIsInvalid(type, corrupt)) {
		return RejectCorruptRecordField(input, "from_csv", type);
	}
	vector<pair<string, string>> pairs;
	if (input.children.size() > 2 && input.children[2]->IsFoldable()) {
		pairs = OptionPairs(ExpressionExecutor::EvaluateScalar(input.context, *input.children[2]));
	}
	auto text = BoundCastExpression::AddCastToType(input.context, std::move(input.children[0]), LogicalType::VARCHAR);
	// Spark reads the options when the expression is evaluated, not at analysis
	auto reject = [&](const string &message) {
		ScalarFunction function(Identifier("spark_from_csv_reject@@" + message), {LogicalType::VARCHAR}, type,
		                        [message](DataChunk &, ExpressionState &, Vector &) {
			                        throw InvalidInputException(message);
		                        });
		function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		function.SetFallible();
		vector<ExprP> reject_args;
		reject_args.push_back(std::move(text));
		return BindSparkKernel(input.context, std::move(function), std::move(reject_args));
	};
	unique_ptr<SparkCsvOptions> parsed_options;
	try {
		parsed_options = make_uniq<SparkCsvOptions>(pairs);
	} catch (InvalidInputException &e) {
		return reject(ErrorData(e).RawMessage());
	}
	auto &options = *parsed_options;
	if (options.mode == "DROPMALFORMED") {
		return reject("[_LEGACY_ERROR_TEMP_1099] from_csv() doesn't support the DROPMALFORMED mode. Acceptable modes are "
		              "PERMISSIVE and FAILFAST.");
	}
	bool fail_fast = options.mode == "FAILFAST";
	for (auto &field : StructType::GetChildTypes(type)) {
		if (field.second.IsNested() || field.second.id() == LogicalTypeId::BLOB) {
			return reject("[UNSUPPORTED_DATATYPE] Unsupported data type \"" + StringUtil::Upper(SparkTypeSQL(field.second)) +
			              "\".");
		}
	}
	// (the options are part of the name: kernels with the same name and arguments are deduplicated)
	string key = "spark_csv_tokens@@";
	for (auto &pair : pairs) {
		key += pair.first + "=" + to_string(pair.second.size()) + ":" + pair.second + ",";
	}
	ScalarFunction fields_fn(Identifier(key), {LogicalType::VARCHAR}, LogicalType::LIST(LogicalType::VARCHAR),
	                         [options = *parsed_options](DataChunk &args, ExpressionState &, Vector &result) {
		                         CsvTokens(args, result, options);
	                         });
	fields_fn.SetFallible();
	vector<ExprP> fn_args;
	fn_args.push_back(text->Copy());
	auto fields = BindSparkKernel(input.context, fields_fn, std::move(fn_args));
	vector<ExprP> values;
	auto &children = StructType::GetChildTypes(type);
	// the corrupt-record field (a STRING named like CorruptRecordName) takes no token: UnivocityParser parses the
	// schema without it, and a malformed record (a token count other than the parsed schema's, or a field that does not
	// convert) puts its text there (FailureSafeParser, PERMISSIVE)
	optional_idx corrupt_index;
	for (idx_t i = 0; i < children.size(); i++) {
		if (children[i].first.GetIdentifierName() == corrupt && children[i].second.id() == LogicalTypeId::VARCHAR) {
			corrupt_index = i;
		}
	}
	ExprP bad;
	auto or_bad = [&](ExprP condition) {
		bad = bad ? make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(bad),
		                                                  std::move(condition))
		          : std::move(condition);
	};
	auto is_null = [](ExprP value, bool negate) {
		auto test = make_uniq<BoundOperatorExpression>(
		    negate ? ExpressionType::OPERATOR_IS_NOT_NULL : ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
		test->GetChildrenMutable().push_back(std::move(value));
		return test;
	};
	vector<ExprP> len_args;
	len_args.push_back(fields->Copy());
	auto length = Call(input.context, "len", std::move(len_args));
	or_bad(BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_NOTEQUAL, length->Copy(),
	    make_uniq<BoundConstantExpression>(Value::BIGINT(int64_t(children.size() - (corrupt_index.IsValid() ? 1 : 0))))));
	idx_t token = 0;
	for (idx_t i = 0; i < children.size(); i++) {
		if (corrupt_index.IsValid() && i == corrupt_index.GetIndex()) {
			values.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::VARCHAR))); // filled in below
			continue;
		}
		vector<ExprP> extract_args;
		extract_args.push_back(fields->Copy());
		extract_args.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(int64_t(++token))));
		// (a constant NULL input folds to an untyped NULL)
		auto field = BoundCastExpression::AddCastToType(
		    input.context, Call(input.context, "list_extract", std::move(extract_args)), LogicalType::VARCHAR);
		bool ntz = children[i].second.id() == LogicalTypeId::TIMESTAMP &&
		           std::find(schema_parser.ntz_fields.begin(), schema_parser.ntz_fields.end(),
		                     children[i].first.GetIdentifierName()) != schema_parser.ntz_fields.end();
		auto value = SparkCsvConvert(input.context, field->Copy(), children[i].second, ntz, options);
		if ((corrupt_index.IsValid() || fail_fast) && children[i].second.id() != LogicalTypeId::VARCHAR) {
			or_bad(make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, is_null(std::move(field), true),
			                                             is_null(value->Copy(), false)));
		}
		values.push_back(std::move(value));
	}
	if (corrupt_index.IsValid()) {
		// (an empty text and a comment are malformed records without a text)
		auto record = make_uniq<BoundConjunctionExpression>(
		    ExpressionType::CONJUNCTION_AND, bad->Copy(),
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(length),
		                                      make_uniq<BoundConstantExpression>(Value::BIGINT(0))));
		values[corrupt_index.GetIndex()] = make_uniq<BoundCaseExpression>(
		    std::move(record), std::move(text), make_uniq<BoundConstantExpression>(Value(LogicalType::VARCHAR)));
	}
	auto row = BoundCastExpression::AddCastToType(input.context, Call(input.context, "row", std::move(values)), type);
	if (fail_fast) {
		ScalarFunction malformed(Identifier("spark_from_csv_malformed@@"), {LogicalType::BOOLEAN}, type,
		                         [](DataChunk &args, ExpressionState &, Vector &result) {
			                         throw InvalidInputException(
			                             "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in "
			                             "record parsing: [null].\nParse Mode: FAILFAST. To process malformed records as null "
			                             "result, try setting the option 'mode' as 'PERMISSIVE'.");
		                         });
		malformed.SetFallible();
		malformed.SetVolatile();
		vector<ExprP> malformed_args;
		malformed_args.push_back(bad->Copy());
		row = make_uniq<BoundCaseExpression>(
		    std::move(bad), BindSparkKernel(input.context, std::move(malformed), std::move(malformed_args)), std::move(row));
	}
	// a NULL input is a NULL struct (not a struct of NULL fields)
	return make_uniq<BoundCaseExpression>(is_null(std::move(fields), true), std::move(row),
	                                      make_uniq<BoundConstantExpression>(Value(type)));
}

//! The settings of a CSV record's writer (CSVOptions.asWriterSettings)
struct CsvWriterSettings {
	string separator, null_value, empty_value, line_separator;
	char quote, escape, escape_escape, comment;
	bool quote_all, trim_leading, trim_trailing, escape_quotes;

	//! univocity's CsvWriter: the characters that quote a value they are in, besides the separator
	bool Triggers(char c) const {
		return c == '\n' || c == '\r' || (escape_quotes && c == quote) || (!line_separator.empty() && c == line_separator[0]) ||
		       (line_separator.size() > 1 && c == line_separator[1]);
	}
	bool SeparatorAt(const string &text, idx_t i) const {
		return !separator.empty() && text.compare(i, separator.size(), separator) == 0;
	}

	//! appendQuoted: the rest of a value inside quotes
	void Quoted(const string &text, idx_t start, string &out) const {
		for (idx_t i = start; i < text.size(); i++) {
			auto c = text[i];
			if (c == quote) {
				out += escape;
			} else if (c == escape && escape_escape != '\0') {
				out += escape_escape;
			}
			if (c == '\n') {
				out += line_separator; // (a line break in a value is written as the file's)
			} else {
				out += c;
			}
		}
	}

	//! CsvWriter.append and processRow for one value; `special`: it stands for a NULL or empty one
	void Write(const string &text, bool special, idx_t column, string &line) const {
		bool quoted = quote_all;
		idx_t start = 0;
		while (trim_leading && start < text.size() && static_cast<unsigned char>(text[start]) <= ' ') {
			start++;
		}
		if (start < text.size() && (text[start] == quote || (column == 0 && text[0] == comment))) {
			quoted = true;
		}
		string out;
		bool trim = trim_trailing;
		if (quoted) {
			if (special && text.size() >= 2 && text[0] == quote && text.back() == quote) {
				out = text;
				quoted = false;
				trim = false;
			} else {
				Quoted(text, start, out);
			}
		} else {
			auto i = start;
			for (; i < text.size(); i++) {
				auto c = text[i];
				if (c == quote || c == escape) {
					// quoted when a later character asks for it, else the rest is written as it is
					bool needed = false;
					for (auto k = i; k < text.size() && !needed; k++) {
						needed = SeparatorAt(text, k) || Triggers(text[k]);
					}
					if (needed) {
						Quoted(text, i, out);
						quoted = true;
					} else {
						out.append(text, i, string::npos);
					}
					break;
				}
				if (SeparatorAt(text, i) || Triggers(c)) {
					Quoted(text, i, out);
					quoted = true;
					break;
				}
				out += c;
			}
		}
		while (trim && !out.empty() && static_cast<unsigned char>(out.back()) <= ' ') {
			out.pop_back();
		}
		if (quoted) {
			line += quote;
		}
		line += out;
		if (quoted) {
			line += quote;
		}
	}
};

//! csv_write_line(fields, sep, quote, escape, nullValue, emptyValue, flags, charToEscapeQuoteEscaping, comment, lineSep):
//! one record as univocity's CsvWriter writes it for Spark. An empty line is NULL (writeRowToString; a file has no line
//! for it: skipEmptyLines). flags: quoteAll, ignoreLeadingWhiteSpace, ignoreTrailingWhiteSpace, escapeQuotes as '1' / '0'.
void CsvWriteLineKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	auto setting = [&](idx_t i) {
		auto v = args.data[i].GetValue(0);
		return v.IsNull() ? string() : v.ToString();
	};
	auto character = [&](idx_t i) {
		auto text = setting(i);
		return text.empty() ? '\0' : text[0];
	};
	CsvWriterSettings writer;
	writer.separator = setting(1);
	writer.quote = character(2);
	writer.escape = character(3);
	writer.null_value = setting(4);
	writer.empty_value = setting(5);
	auto flags = setting(6);
	writer.quote_all = flags[0] == '1';
	writer.trim_leading = flags[1] == '1';
	writer.trim_trailing = flags[2] == '1';
	writer.escape_quotes = flags[3] == '1';
	writer.escape_escape = character(7);
	writer.comment = character(8);
	writer.line_separator = setting(9);
	UnifiedVectorFormat lists;
	args.data[0].ToUnifiedFormat(count, lists);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(lists);
	auto &child = ListVector::GetChild(args.data[0]);
	UnifiedVectorFormat values;
	child.ToUnifiedFormat(ListVector::GetListSize(args.data[0]), values);
	auto texts = UnifiedVectorFormat::GetData<string_t>(values);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	string line;
	for (idx_t i = 0; i < count; i++) {
		auto idx = lists.sel->get_index(i);
		if (!lists.validity.RowIsValid(idx)) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		line.clear();
		auto &entry = entries[idx];
		for (idx_t k = 0; k < entry.length; k++) {
			if (k) {
				line += writer.separator;
			}
			auto vidx = values.sel->get_index(entry.offset + k);
			if (!values.validity.RowIsValid(vidx)) {
				writer.Write(writer.null_value, true, k, line);
				continue;
			}
			auto value = texts[vidx].GetString();
			bool empty = value.empty();
			if (!empty && writer.trim_leading) {
				empty = true;
				for (auto c : value) {
					empty = empty && static_cast<unsigned char>(c) <= ' ';
				}
			}
			writer.Write(empty ? writer.empty_value : value, empty, k, line);
		}
		if (line.empty()) {
			FlatVector::SetNull(result, i, true);
			continue;
		}
		out[i] = StringVector::AddString(result, line);
	}
}

//! json_pretty(text, option): compact JSON as Jackson's DefaultPrettyPrinter lays it out (the option pretty)
void JsonPrettyKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		auto text = input.GetString();
		string out;
		vector<char> open;
		auto line_break = [&]() {
			idx_t depth = 0;
			for (auto c : open) {
				depth += c == '{';
			}
			out += "\n" + string(depth * 2, ' ');
		};
		for (idx_t i = 0; i < text.size(); i++) {
			auto c = text[i];
			switch (c) {
			case '"': {
				auto start = i++;
				while (i < text.size() && text[i] != '"') {
					i += text[i] == '\\' ? 2 : 1;
				}
				out.append(text, start, i + 1 - start);
				break;
			}
			case '{':
			case '[':
				out += c;
				if (i + 1 < text.size() && (text[i + 1] == '}' || text[i + 1] == ']')) {
					out += ' ';
					out += text[++i];
					break;
				}
				open.push_back(c);
				if (c == '{') {
					line_break();
				} else {
					out += ' ';
				}
				break;
			case '}':
			case ']':
				if (!open.empty()) {
					open.pop_back();
				}
				if (c == '}') {
					line_break();
				} else {
					out += ' ';
				}
				out += c;
				break;
			case ',':
				out += c;
				if (!open.empty() && open.back() == '{') {
					line_break();
				} else {
					out += ' ';
				}
				break;
			case ':':
				out += " : ";
				break;
			default:
				out += c;
			}
		}
		return StringVector::AddString(result, out);
	});
}

//! json_pretty(text, option): the text itself unless the option is true
ExprP BindJsonPretty(FunctionBindExpressionInput &input) {
	auto &option = input.children[1];
	if (option->IsFoldable()) {
		auto value = ExpressionExecutor::EvaluateScalar(input.context, *option);
		if (value.IsNull() || !StringUtil::CIEquals(value.ToString(), "true")) {
			return std::move(input.children[0]);
		}
	} else {
		throw BinderException("to_json expects constant options");
	}
	ScalarFunction pretty(Identifier("json_pretty_text"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, JsonPrettyKernel);
	vector<ExprP> args;
	args.push_back(std::move(input.children[0]));
	return BindSparkKernel(input.context, pretty, std::move(args));
}

//! to_csv(struct[, options]): the fields written as one CSV record (csv_write_line)
ExprP BindToCsv(FunctionBindExpressionInput &input) {
	if (input.children.empty() || input.children.size() > 2) {
		throw BinderException("to_csv expects one or two arguments");
	}
	auto value = std::move(input.children[0]);
	auto type = value->GetReturnType();
	if (type.id() == LogicalTypeId::SQLNULL) {
		// to_csv(NULL): StructsToCsv's NullType input is a null literal (ImplicitTypeCasts), the result NULL (live 3.5.10)
		return make_uniq<BoundConstantExpression>(Value(LogicalType::VARCHAR));
	}
	if (type.id() != LogicalTypeId::STRUCT) {
		throw BinderException("to_csv expects a struct");
	}
	FunctionBinder binder(input.context);
	vector<ExprP> parts;
	auto &children = StructType::GetChildTypes(type);
	for (idx_t i = 0; i < children.size(); i++) {
		vector<ExprP> extract_args;
		extract_args.push_back(value->Copy());
		extract_args.push_back(make_uniq<BoundConstantExpression>(Value(children[i].first.GetIdentifierName())));
		auto field = Call(input.context, "struct_extract", std::move(extract_args));
		auto field_type = children[i].second;
		// a TIMESTAMP_NTZ field is written with timestampNTZFormat (no zone), its wall clock as it is
		bool ntz = field_type.id() == LogicalTypeId::TIMESTAMP && field_type.GetAlias() == "spark_timestamp_ntz";
		auto format = OptionValue(input, 1,
		                          field_type.id() == LogicalTypeId::DATE ? "dateFormat"
		                          : ntz                                   ? "timestampNTZFormat"
		                                                                  : "timestampFormat");
		if (format.empty() && field_type.id() == LogicalTypeId::TIMESTAMP) {
			format = ntz ? "yyyy-MM-dd'T'HH:mm:ss.SSS" : "yyyy-MM-dd'T'HH:mm:ss.SSSXXX";
		}
		if (!format.empty() && (field_type.id() == LogicalTypeId::TIMESTAMP || field_type.id() == LogicalTypeId::DATE)) {
			vector<ExprP> format_args;
			format_args.push_back(ntz ? BoundCastExpression::Create(std::move(field), LogicalType::TIMESTAMP,
			                                                        BoundCastInfo(DefaultCasts::ReinterpretCast))
			                          : BoundCastExpression::AddCastToType(input.context, std::move(field),
			                                                               LogicalType::TIMESTAMP));
			format_args.push_back(make_uniq<BoundConstantExpression>(Value(format)));
			field = field_type.id() == LogicalTypeId::TIMESTAMP && !ntz
			            ? SparkFormatSessionTimestamp(input.context, std::move(format_args[0]), format)
			            : binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("format_datetime"),
			                                        std::move(format_args));
		}
		ExprP str;
		if (field_type.IsNested()) {
			// UnivocityGenerator writes an array / map / struct as the toString of Spark's internal value
			// (GenericArrayData [1,2], ArrayBasedMapData keys: [a], values: [1], an InternalRow [1]), which %s prints,
			// then quotes it like any field
			vector<ExprP> format_args;
			vector<ExprP> internal_args;
			internal_args.push_back(std::move(field));
			format_args.push_back(make_uniq<BoundConstantExpression>(Value("%s")));
			format_args.push_back(
			    binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("format_arg"), std::move(internal_args)));
			// (quoted by csv_write_line like any field)
			str = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("format_string_impl"),
			                                std::move(format_args));
		} else {
			vector<ExprP> str_args;
			str_args.push_back(std::move(field));
			str = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("as_string"), std::move(str_args));
		}
		parts.push_back(BoundCastExpression::AddCastToType(input.context, std::move(str), LogicalType::VARCHAR));
	}
	// the writer settings (CSVOptions: sep / delimiter, quote ('' is U+0000), escape, nullValue, emptyValue, quoteAll,
	// ignoreLeadingWhiteSpace / ignoreTrailingWhiteSpace, which default to true when writing)
	string sep = ",", quote = "\"", escape = "\\", null_value, empty_value = "\"\"", text;
	if (OptionGiven(input, 1, "sep", text) || OptionGiven(input, 1, "delimiter", text)) {
		sep = text == "\\t" ? "\t" : text;
	}
	if (OptionGiven(input, 1, "quote", text)) {
		quote = text;
	}
	if (OptionGiven(input, 1, "escape", text)) {
		escape = text;
	}
	OptionGiven(input, 1, "nullValue", null_value);
	OptionGiven(input, 1, "emptyValue", empty_value);
	auto flag = [&](const string &key, bool fallback) {
		string v;
		return OptionGiven(input, 1, key, v) ? StringUtil::CIEquals(v, "true") : fallback;
	};
	string flags;
	flags += flag("quoteAll", false) ? '1' : '0';
	flags += flag("ignoreLeadingWhiteSpace", true) ? '1' : '0';
	flags += flag("ignoreTrailingWhiteSpace", true) ? '1' : '0';
	flags += flag("escapeQuotes", true) ? '1' : '0';
	// CsvFormat.getCharToEscapeQuoteEscaping: the escape character itself, unless it is the quote
	string escape_escape = escape == quote ? string() : escape, comment = "#", line_separator = "\n";
	if (OptionGiven(input, 1, "charToEscapeQuoteEscaping", text)) {
		escape_escape = text;
	}
	if (OptionGiven(input, 1, "comment", text) && !text.empty()) {
		comment = text;
	}
	if (OptionGiven(input, 1, "lineSep", text)) {
		line_separator = text;
	}
	auto list = parts.empty() ? make_uniq<BoundConstantExpression>(Value::LIST(LogicalType::VARCHAR, {}))
	                          : Call(input.context, "list_value", std::move(parts));
	ScalarFunction write_fn(Identifier("csv_write_line"),
	                        {LogicalType::LIST(LogicalType::VARCHAR), LogicalType::VARCHAR, LogicalType::VARCHAR,
	                         LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                         LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                        LogicalType::VARCHAR, CsvWriteLineKernel);
	vector<ExprP> args;
	args.push_back(std::move(list));
	for (auto &setting : {sep, quote, escape, null_value, empty_value, flags, escape_escape, comment, line_separator}) {
		args.push_back(make_uniq<BoundConstantExpression>(Value(setting)));
	}
	ExprP line = BindSparkKernel(input.context, write_fn, std::move(args));
	// a NULL struct is NULL
	auto valid = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	valid->GetChildrenMutable().push_back(std::move(value));
	return make_uniq<BoundCaseExpression>(std::move(valid), std::move(line),
	                                      make_uniq<BoundConstantExpression>(Value(LogicalType::VARCHAR)));
}

//===----------------------------------------------------------------------===//
// sentences(str[, lang, country]): java.text.BreakIterator's sentences and words
//===----------------------------------------------------------------------===//
struct BreakRange {
	uint32_t start;
	uint8_t value; // (class << 1) | Character.isLetterOrDigit
};

#include "spark_break_rules.inc"

//! A break iterator's tables: see scripts/gen_break_rules.py, which derives them from the JDK's behaviour
struct BreakRules {
	template <size_t RANGES, size_t STATES, size_t CLASSES>
	BreakRules(const BreakRange (&ranges_p)[RANGES], const int8_t (&next_p)[STATES][CLASSES], const uint8_t (&flags_p)[STATES])
	    : ranges(ranges_p), range_count(RANGES), next(&next_p[0][0]), classes(CLASSES), flags(flags_p) {
		for (uint32_t cp = 0; cp < 0x80; cp++) {
			ascii[cp] = Find(cp);
		}
	}

	const BreakRange *ranges;
	idx_t range_count;
	const int8_t *next;
	idx_t classes;
	const uint8_t *flags;
	uint8_t ascii[0x80];

	uint8_t Find(uint32_t cp) const {
		auto after = std::upper_bound(ranges, ranges + range_count, cp,
		                              [](uint32_t value, const BreakRange &range) { return value < range.start; });
		return (after - 1)->value;
	}
	uint8_t Value(uint32_t cp) const {
		return cp < 0x80 ? ascii[cp] : Find(cp);
	}

	//! The end of the token of values[start, end) that begins at start
	idx_t Next(const vector<uint8_t> &values, idx_t start, idx_t end) const {
		idx_t accepted = start + 1, candidate = start + 1, at = start;
		idx_t state = 0;
		while (at < end) {
			auto following = next[state * classes + (values[at] >> 1)];
			if (following < 0) {
				return following == -2 ? candidate : accepted;
			}
			state = idx_t(following);
			at++;
			if (flags[state] & 1) {
				(flags[state] & 2 ? candidate : accepted) = at;
			}
		}
		// at the end of the text a break no later character confirmed holds only at the end itself
		return (flags[state] & 2) && candidate == at ? at : accepted;
	}
};

void SentencesKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	UnifiedVectorFormat format;
	args.data[0].ToUnifiedFormat(format);
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	vector<vector<vector<string>>> rows(count);
	idx_t total = 0;
	static const BreakRules sentence_rules(SENTENCE_RANGES, SENTENCE_NEXT, SENTENCE_FLAGS);
	static const BreakRules word_rules(WORD_RANGES, WORD_NEXT, WORD_FLAGS);
	vector<idx_t> offsets;
	vector<uint8_t> sentence_values, word_values;
	for (idx_t i = 0; i < count; i++) {
		auto idx = format.sel->get_index(i);
		if (!format.validity.RowIsValid(idx)) {
			continue;
		}
		auto text = UnifiedVectorFormat::GetData<string_t>(format)[idx];
		auto data = text.GetData();
		// the code points' byte offsets and classes
		offsets.clear();
		sentence_values.clear();
		word_values.clear();
		for (idx_t at = 0; at < text.GetSize();) {
			utf8proc_int32_t cp = static_cast<unsigned char>(data[at]);
			idx_t size = 1;
			if (cp >= 0x80) {
				auto length = utf8proc_iterate(reinterpret_cast<const utf8proc_uint8_t *>(data + at),
				                               utf8proc_ssize_t(text.GetSize() - at), &cp);
				size = length > 0 ? idx_t(length) : 1;
				cp = length > 0 ? cp : 0xFFFD;
			}
			offsets.push_back(at);
			sentence_values.push_back(sentence_rules.Value(uint32_t(cp)));
			word_values.push_back(word_rules.Value(uint32_t(cp)));
			at += size;
		}
		offsets.push_back(text.GetSize());
		for (idx_t start = 0, count_cp = word_values.size(); start < count_cp;) {
			auto end = sentence_rules.Next(sentence_values, start, count_cp);
			vector<string> sentence;
			while (start < end) {
				auto word_end = word_rules.Next(word_values, start, end);
				if (word_values[start] & 1) { // Spark keeps a word that begins with a letter or digit
					sentence.emplace_back(data + offsets[start], offsets[word_end] - offsets[start]);
				}
				start = word_end;
			}
			rows[i].push_back(std::move(sentence));
		}
		total += rows[i].size();
	}
	ListVector::Reserve(result, total);
	auto &inner = ListVector::GetChildMutable(result);
	auto inner_entries = FlatVector::GetDataMutable<list_entry_t>(inner);
	idx_t word_total = 0;
	for (auto &row : rows) {
		for (auto &s : row) {
			word_total += s.size();
		}
	}
	ListVector::Reserve(inner, word_total);
	auto &words = ListVector::GetChildMutable(inner);
	auto word_data = FlatVector::GetDataMutable<string_t>(words);
	idx_t offset = 0, word_offset = 0;
	for (idx_t i = 0; i < count; i++) {
		auto idx = format.sel->get_index(i);
		if (!format.validity.RowIsValid(idx)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			entries[i] = list_entry_t(offset, 0);
			continue;
		}
		entries[i] = list_entry_t(offset, rows[i].size());
		for (auto &s : rows[i]) {
			inner_entries[offset++] = list_entry_t(word_offset, s.size());
			for (auto &w : s) {
				word_data[word_offset++] = StringVector::AddString(words, w);
			}
		}
	}
	ListVector::SetListSize(inner, word_total);
	ListVector::SetListSize(result, total);
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//===----------------------------------------------------------------------===//
// Bitmaps (Spark 3.5): 32768 bits per bucket, little-endian bit order within bytes
//===----------------------------------------------------------------------===//
void BitmapFromPositionsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	auto &input = args.data[0];
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto value = input.GetValue(i);
		string bitmap(4096, '\0');
		if (!value.IsNull()) {
			for (auto &p : ListValue::GetChildren(value)) {
				if (p.IsNull()) {
					continue;
				}
				auto pos = p.GetValue<int64_t>();
				if (pos < 0 || pos >= 32768) {
					throw InvalidInputException("Bitmap position %lld is out of range", (long long)pos);
				}
				bitmap[pos / 8] = char(uint8_t(bitmap[pos / 8]) | (1 << (pos % 8)));
			}
		}
		out[i] = StringVector::AddStringOrBlob(result, bitmap);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

void BitmapOrListKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	auto &input = args.data[0];
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto value = input.GetValue(i);
		string bitmap(4096, '\0');
		if (!value.IsNull()) {
			for (auto &b : ListValue::GetChildren(value)) {
				if (b.IsNull()) {
					continue;
				}
				auto &bytes = StringValue::Get(b);
				for (idx_t k = 0; k < MinValue<idx_t>(bytes.size(), 4096); k++) {
					bitmap[k] = char(uint8_t(bitmap[k]) | uint8_t(bytes[k]));
				}
			}
		}
		out[i] = StringVector::AddStringOrBlob(result, bitmap);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

void BitmapCountKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, int64_t>(args.data[0], result, args.size(), [](string_t b) {
		int64_t total = 0;
		auto data = b.GetData();
		for (idx_t k = 0; k < b.GetSize(); k++) {
			total += __builtin_popcount(uint8_t(data[k]));
		}
		return total;
	});
}

//===----------------------------------------------------------------------===//
// HLL sketches: the sketch holds the distinct 64-bit hashes, so estimates are exact. Spark's DataSketches
// HLL estimate is exact for small cardinalities and approximate for large ones.
//===----------------------------------------------------------------------===//
string SerializeHashes(set<int64_t> &hashes) {
	string out;
	for (auto h : hashes) {
		out.append(reinterpret_cast<const char *>(&h), 8);
	}
	return out;
}

//! Spark's default lgConfigK; a sketch built with another one carries it in a trailing byte (the hashes are 8 bytes each)
constexpr int HLL_DEFAULT_LG_K = 12;

//! A binary the dialect did not write as a sketch: Spark's DataSketches reader raises a SketchesArgumentException
//! (no error class, Spark 3.5 does not wrap it in HLL_INVALID_INPUT_SKETCH_BUFFER) for bytes that are not a sketch
void CheckSketch(const char *data, idx_t size) {
	if (size % 8 == 0 || (size % 8 == 1 && uint8_t(data[size - 1]) >= 4 && uint8_t(data[size - 1]) <= 21)) {
		return;
	}
	throw InvalidInputException("Possible Corruption: the binary of %llu bytes is not an HLL sketch",
	                            (unsigned long long)size);
}

int SketchLgK(const string &bytes) {
	return bytes.size() % 8 == 1 ? int(uint8_t(bytes.back())) : HLL_DEFAULT_LG_K;
}

void AppendLgK(string &bytes, int lg_k) {
	if (lg_k != HLL_DEFAULT_LG_K) {
		bytes.push_back(char(lg_k));
	}
}

//! hll_from_list(hashes[, lgConfigK]): hll_sketch_agg; lgConfigK must be between 4 and 21 (HLL_INVALID_LG_K at run time)
void HllFromListKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		int lg_k = HLL_DEFAULT_LG_K;
		if (args.ColumnCount() > 1) {
			auto k = args.data[1].GetValue(i);
			if (k.IsNull() || k.GetValue<int32_t>() < 4 || k.GetValue<int32_t>() > 21) {
				throw InvalidInputException("[HLL_INVALID_LG_K] Invalid call to hll_sketch_agg; only valid lgConfigK "
				                            "values are between 4 and 21 inclusive: %s.",
				                            k.IsNull() ? string("null") : k.ToString());
			}
			lg_k = k.GetValue<int32_t>();
		}
		auto value = args.data[0].GetValue(i);
		set<int64_t> hashes;
		if (!value.IsNull()) {
			for (auto &h : ListValue::GetChildren(value)) {
				if (!h.IsNull()) {
					hashes.insert(h.GetValue<int64_t>());
				}
			}
		}
		auto bytes = SerializeHashes(hashes);
		AppendLgK(bytes, lg_k);
		out[i] = StringVector::AddStringOrBlob(result, bytes);
		validity.SetValid(i);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! hll_union_list(sketches[, allowDifferentLgConfigK]): sketches of different lgConfigK values are an error unless allowed
//! (a NULL flag is false); the union has the smallest of them
void HllUnionListKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		bool allow = false;
		if (args.ColumnCount() > 1) {
			auto flag = args.data[1].GetValue(i);
			allow = !flag.IsNull() && flag.GetValue<bool>();
		}
		auto value = args.data[0].GetValue(i);
		set<int64_t> hashes;
		int lg_k = -1;
		if (!value.IsNull()) {
			for (auto &sketch : ListValue::GetChildren(value)) {
				if (sketch.IsNull()) {
					continue;
				}
				auto &bytes = StringValue::Get(sketch);
				CheckSketch(bytes.data(), bytes.size());
				auto k = SketchLgK(bytes);
				if (lg_k >= 0 && k != lg_k && !allow) {
					throw InvalidInputException("[HLL_UNION_DIFFERENT_LG_K] Sketches have different lgConfigK values: %d "
					                            "and %d. Set the allowDifferentLgConfigK parameter to true to call "
					                            "hll_union with different lgConfigK values.",
					                            lg_k, k);
				}
				lg_k = lg_k < 0 ? k : MinValue(lg_k, k);
				for (idx_t k = 0; k + 8 <= bytes.size(); k += 8) {
					int64_t h;
					memcpy(&h, bytes.data() + k, 8);
					hashes.insert(h);
				}
			}
		}
		auto bytes = SerializeHashes(hashes);
		AppendLgK(bytes, lg_k < 0 ? HLL_DEFAULT_LG_K : lg_k);
		out[i] = StringVector::AddStringOrBlob(result, bytes);
		validity.SetValid(i);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

void HllEstimateKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, int64_t>(args.data[0], result, args.size(),
	                                           [](string_t b) {
		                                           CheckSketch(b.GetData(), b.GetSize());
		                                           return int64_t(b.GetSize() / 8);
	                                           });
}

//===----------------------------------------------------------------------===//
// monotonically_increasing_id: unique within the query, from 0; every call written counts for itself
//===----------------------------------------------------------------------===//
struct RowIdData : public FunctionData {
	shared_ptr<std::atomic<int64_t>> next = make_shared_ptr<std::atomic<int64_t>>(0);

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<RowIdData>();
		copy->next = next;
		return std::move(copy);
	}
	bool Equals(const FunctionData &) const override {
		return true;
	}
};

unique_ptr<FunctionData> BindMonotonicId(BindScalarFunctionInput &) {
	return make_uniq<RowIdData>();
}

void MonotonicIdKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<int64_t>(result);
	auto &data = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<RowIdData>();
	auto start = data.next->fetch_add(int64_t(count));
	for (idx_t i = 0; i < count; i++) {
		out[i] = start + int64_t(i);
	}
}

//! schema_of_json(json): Spark's SchemaOfJson requires a foldable json argument (checkInputDataTypes)
ExprP CheckSchemaOfJsonFoldable(FunctionBindExpressionInput &input) {
	if (!input.children.empty() && !input.children[0]->IsFoldable()) {
		throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"schema_of_json(%s)\" due to data "
		                      "type mismatch: the input json should be a foldable \"STRING\" expression; however, got "
		                      "\"%s\".",
		                      input.children[0]->ToString(), input.children[0]->ToString());
	}
	return nullptr;
}

//! from_json's option allowUnquotedControlChars: DuckDB's reader rejects a raw character below U+0020 inside a string, so
//! it becomes its escape and both read the same value
void JsonControlsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	// almost no document has one: the input itself then, without a copy
	UnifiedVectorFormat input;
	args.data[0].ToUnifiedFormat(args.size(), input);
	auto documents = UnifiedVectorFormat::GetData<string_t>(input);
	bool found = false;
	for (idx_t row = 0; row < args.size() && !found; row++) {
		auto idx = input.sel->get_index(row);
		if (!input.validity.RowIsValid(idx)) {
			continue;
		}
		auto data = const_data_ptr_cast(documents[idx].GetData());
		auto size = documents[idx].GetSize();
		uint8_t control = 0;
		for (idx_t i = 0; i < size; i++) {
			control |= uint8_t(data[i] < 0x20);
		}
		found = control != 0;
	}
	if (!found) {
		result.Reference(args.data[0]);
		return;
	}
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t value) {
		auto data = value.GetData();
		auto size = value.GetSize();
		bool any = false;
		for (idx_t i = 0; i < size && !any; i++) {
			any = (unsigned char)data[i] < 0x20;
		}
		if (!any) {
			return value;
		}
		string out;
		bool in_string = false;
		for (idx_t i = 0; i < size; i++) {
			unsigned char c = data[i];
			if (in_string && c == '\\' && i + 1 < size) {
				out += char(c);
				out += data[++i];
				continue;
			}
			if (c == '"') {
				in_string = !in_string;
			}
			if (in_string && c < 0x20) {
				switch (c) {
				case '\n':
					out += "\\n";
					break;
				case '\t':
					out += "\\t";
					break;
				case '\r':
					out += "\\r";
					break;
				case '\b':
					out += "\\b";
					break;
				case '\f':
					out += "\\f";
					break;
				default: {
					char buffer[8];
					snprintf(buffer, sizeof(buffer), "\\u%04x", c);
					out += buffer;
				}
				}
				continue;
			}
			out += char(c);
		}
		return StringVector::AddString(result, out);
	});
}

ScalarFunction Dispatch(const string &name, function_bind_expression_t bind) {
	ScalarFunction fun(Identifier(name), {}, LogicalType::ANY,
	                   [](DataChunk &, ExpressionState &, Vector &) { throw InternalException("not rewritten"); },
	                   nullptr, nullptr, nullptr, LogicalType::ANY);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetBindExpressionCallback(bind);
	return fun;
}

//! the options argument of to_json: ExprUtils.convertToMapData accepts a map() of strings only
ExprP BindOptionsMap(FunctionBindExpressionInput &input) {
	auto &options = input.children[0];
	auto type = options->GetReturnType();
	if (type.id() != LogicalTypeId::MAP && type.id() != LogicalTypeId::SQLNULL) {
		throw BinderException("[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function for "
		                      "options.");
	}
	if (type.id() == LogicalTypeId::MAP &&
	    (MapType::KeyType(type).id() != LogicalTypeId::VARCHAR || MapType::ValueType(type).id() != LogicalTypeId::VARCHAR)) {
		throw BinderException("[INVALID_OPTIONS.NON_STRING_TYPE] Invalid options: A type of keys and values in "
		                      "`map()` must be string, but got \"%s\".",
		                      StringUtil::Upper(type.ToString()));
	}
	if (type.id() == LogicalTypeId::MAP && options->IsFoldable()) {
		// (Spark's options are a CaseInsensitiveMap: the macros look the names up in lower case)
		auto value = ExpressionExecutor::EvaluateScalar(input.context, *options);
		if (!value.IsNull()) {
			vector<Value> keys, values;
			for (auto &item : MapValue::GetChildren(value)) {
				auto &pair = StructValue::GetChildren(item);
				keys.emplace_back(StringUtil::Lower(pair[0].ToString()));
				values.push_back(pair[1]);
			}
			return make_uniq<BoundConstantExpression>(Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, keys, values));
		}
	}
	return std::move(options);
}

template <function_bind_expression_t BIND>
ExprP BindSharing(FunctionBindExpressionInput &input) {
	return BindSharingSubqueries(input, BIND);
}

} // namespace

bool SparkBooleanOption(const vector<pair<string, string>> &options, const string &key, bool otherwise) {
	auto value = SparkCsvOptions::Find(options, key);
	if (!value) {
		return otherwise;
	}
	if (!StringUtil::CIEquals(*value, "true") && !StringUtil::CIEquals(*value, "false")) {
		throw InvalidInputException("For input string: \"%s\"", *value);
	}
	return StringUtil::CIEquals(*value, "true");
}

SparkJsonSyntax::SparkJsonSyntax(const vector<pair<string, string>> &options) {
	comments = SparkBooleanOption(options, "allowcomments", false);
	unquoted_names = SparkBooleanOption(options, "allowunquotedfieldnames", false);
	single_quotes = SparkBooleanOption(options, "allowsinglequotes", true);
	leading_zeros = SparkBooleanOption(options, "allownumericleadingzeros", false);
	non_numeric = SparkBooleanOption(options, "allownonnumericnumbers", true);
	any_escape = SparkBooleanOption(options, "allowbackslashescapinganycharacter", false);
	control_characters = SparkBooleanOption(options, "allowunquotedcontrolchars", false);
}

bool SparkJsonElements(const char *data, idx_t size, const SparkJsonSyntax &syntax, vector<string_t> &elements) {
	SparkJsonSanitizer reader(data, size);
	reader.syntax = syntax;
	bool objects = true;
	try {
		if (reader.Peek() != SparkJsonSanitizer::Token::ARRAY) {
			return false;
		}
		string ignored;
		reader.ReadArray([&]() {
			objects = reader.Peek() == SparkJsonSanitizer::Token::OBJECT && objects;
			auto start = reader.p;
			ignored.clear();
			reader.Raw(ignored, 1);
			elements.emplace_back(start, NumericCast<uint32_t>(reader.p - start));
		});
	} catch (SparkJsonSanitizer::Malformed &) {
		return false;
	}
	return objects;
}

struct SparkJsonInference::State {
	State(ClientContext &context, const vector<pair<string, string>> &options, const string &mode,
	      const string &corrupt_name)
	    : options(context, options), types {this->options}, mode(mode), corrupt_name(corrupt_name) {
	}

	JsonInferenceOptions options;
	JsonTypes types;
	string mode, corrupt_name;
	bool any = false;
	JsonType root;

	[[noreturn]] static void Malformed(const string &detail) {
		throw InvalidInputException("Malformed records are detected in schema inference. Parse "
		                            "Mode: FAILFAST. %s",
		                            detail);
	}

	JsonType WithCorrupt(JsonType type) const {
		if (mode == "FAILFAST") {
			Malformed("Reasons: Failed to infer a common schema. Struct types are expected, but another type was found.");
		}
		if (mode == "DROPMALFORMED") {
			return type;
		}
		auto position = type.fields.begin();
		for (; position != type.fields.end() && position->first <= corrupt_name; position++) {
			if (position->first == corrupt_name) {
				return type;
			}
		}
		type.fields.insert(position, make_pair(corrupt_name, JsonType(JsonType::Kind::STRING)));
		return type;
	}

	//! compatibleRootType
	JsonType Root(const JsonType &a, const JsonType &b) const {
		using Kind = JsonType::Kind;
		if (a.kind == Kind::ARRAY) {
			return Root(a.fields[0].second, b);
		}
		if (b.kind == Kind::ARRAY) {
			return Root(a, b.fields[0].second);
		}
		if (a.kind == Kind::STRUCT && b.kind != Kind::STRUCT) {
			return b.kind == Kind::NONE ? a : WithCorrupt(a);
		}
		if (b.kind == Kind::STRUCT && a.kind != Kind::STRUCT) {
			return a.kind == Kind::NONE ? b : WithCorrupt(b);
		}
		return types.Compatible(a, b);
	}
};

SparkJsonInference::SparkJsonInference(ClientContext &context, const vector<pair<string, string>> &options,
                                       const string &mode, const string &corrupt_name)
    : state(make_uniq<State>(context, options, mode, corrupt_name)) {
}
SparkJsonInference::~SparkJsonInference() {
}

void SparkJsonInference::Add(const char *data, idx_t size) {
	JsonType type;
	SparkJsonSanitizer reader(data, size);
	reader.syntax = state->options.syntax;
	try {
		reader.SkipSpace();
		if (reader.p < reader.end) {
			if (Utf8Proc::Analyze(data, size) == UnicodeType::INVALID) {
				throw SparkJsonSanitizer::Malformed();
			}
			type = state->types.Infer(reader, 0);
		}
	} catch (SparkJsonSanitizer::Malformed &) {
		if (state->mode == "FAILFAST") {
			State::Malformed("com.fasterxml.jackson.core.JsonParseException");
		}
		if (state->mode == "DROPMALFORMED") {
			return;
		}
		type = JsonType(JsonType::Kind::STRUCT);
		type.fields.emplace_back(state->corrupt_name, JsonType(JsonType::Kind::STRING));
	}
	if (!state->any) {
		state->any = true;
		state->root = std::move(type);
	} else if (!(type == state->root) || type.kind == JsonType::Kind::ARRAY) {
		state->root = state->Root(state->root, type);
	}
}

static LogicalType JsonLogicalType(const JsonType &type) {
	switch (type.kind) {
	case JsonType::Kind::BOOLEAN:
		return LogicalType::BOOLEAN;
	case JsonType::Kind::LONG:
		return LogicalType::BIGINT;
	case JsonType::Kind::DOUBLE:
		return LogicalType::DOUBLE;
	case JsonType::Kind::DECIMAL:
		return LogicalType::DECIMAL(uint8_t(type.precision), uint8_t(type.scale));
	case JsonType::Kind::TIMESTAMP:
		return LogicalType::TIMESTAMP;
	case JsonType::Kind::NTZ:
		return SparkTimestampNtzType();
	case JsonType::Kind::ARRAY:
		return LogicalType::LIST(JsonLogicalType(type.fields[0].second));
	case JsonType::Kind::STRUCT: {
		child_list_t<LogicalType> fields;
		for (auto &field : type.fields) {
			fields.emplace_back(Identifier(field.first), JsonLogicalType(field.second));
		}
		return LogicalType::STRUCT(std::move(fields));
	}
	default:
		return LogicalType::VARCHAR;
	}
}

child_list_t<LogicalType> SparkJsonInference::Finish() {
	JsonType root(JsonType::Kind::STRUCT);
	if (state->any) {
		root = state->Root(root, state->root);
	}
	JsonType canonical;
	child_list_t<LogicalType> result;
	if (state->types.Canonical(root, canonical)) {
		for (auto &field : canonical.fields) {
			result.emplace_back(Identifier(field.first), JsonLogicalType(field.second));
		}
	}
	return result;
}

static string SchemaTypeDDL(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TIMESTAMP:
		return IsNtzType(type) ? "TIMESTAMP_NTZ" : "TIMESTAMP_LTZ";
	case LogicalTypeId::LIST:
		return "ARRAY<" + SchemaTypeDDL(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		return "MAP<" + SchemaTypeDDL(MapType::KeyType(type)) + ", " + SchemaTypeDDL(MapType::ValueType(type)) + ">";
	case LogicalTypeId::STRUCT:
		return "STRUCT<" + SparkSchemaDDL(StructType::GetChildTypes(type)) + ">";
	case LogicalTypeId::VARCHAR:
		return "STRING";
	default:
		return SparkTypeSQL(type);
	}
}

string SparkSchemaDDL(const child_list_t<LogicalType> &columns) {
	string result;
	for (auto &column : columns) {
		result += (result.empty() ? "`" : ", `") +
		          StringUtil::Replace(column.first.GetIdentifierName(), "`", "``") + "`: " + SchemaTypeDDL(column.second);
	}
	return result;
}

void SparkCheckColumnNames(ClientContext &context, const child_list_t<LogicalType> &columns) {
	bool case_sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
	std::function<void(const LogicalType &)> check_type;
	auto check = [&](const child_list_t<LogicalType> &fields) {
		unordered_set<string> seen;
		for (auto &field : fields) {
			auto name = field.first.GetIdentifierName();
			name = case_sensitive ? name : StringUtil::Lower(name);
			if (!seen.insert(name).second) {
				throw BinderException("[COLUMN_ALREADY_EXISTS] The column `%s` already exists. Consider to choose another "
				                      "name or rename the existing column.",
				                      name);
			}
			check_type(field.second);
		}
	};
	check_type = [&](const LogicalType &type) {
		if (type.id() == LogicalTypeId::STRUCT) {
			check(StructType::GetChildTypes(type));
		} else if (type.id() == LogicalTypeId::LIST) {
			check_type(ListType::GetChildType(type));
		}
	};
	check(columns);
}

void RegisterSparkFormats(ExtensionLoader &loader) {
	RegisterFallible(loader, Dispatch("from_json", BindSharing<BindFromJson>));
	RegisterFallible(loader, Dispatch("from_csv", BindSharing<BindFromCsv>));
	RegisterFallible(loader, Dispatch("to_csv", BindSharing<BindToCsv>));
	RegisterFallible(loader, Dispatch("options_map", BindOptionsMap));
	RegisterFallible(loader, Dispatch("json_pretty", BindJsonPretty));
	{
		ScalarFunction schema_of_json(Identifier("schema_of_json_impl"), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
		                              SchemaOfJsonKernel);
		schema_of_json.SetBindExpressionCallback(CheckSchemaOfJsonFoldable);
		RegisterFallible(loader, schema_of_json);
	}
	RegisterFallible(loader, ScalarFunction(Identifier("spark_json_controls"), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                       JsonControlsKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("schema_of_csv"), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                       SchemaOfCsvKernel));
	// with an options map (a constant, as Spark requires)
	auto options_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
	RegisterFallible(loader, ScalarFunction(Identifier("schema_of_csv"), {LogicalType::VARCHAR, options_type},
	                                        LogicalType::VARCHAR, SchemaOfCsvKernel));
	{
		ScalarFunction schema_of_json(Identifier("schema_of_json_impl"), {LogicalType::VARCHAR, options_type},
		                              LogicalType::VARCHAR, SchemaOfJsonKernel);
		schema_of_json.SetBindExpressionCallback(CheckSchemaOfJsonFoldable);
		RegisterFallible(loader, schema_of_json);
	}
	ScalarFunction sentences(Identifier("sentences"), {LogicalType::VARCHAR},
	                         LogicalType::LIST(LogicalType::LIST(LogicalType::VARCHAR)), SentencesKernel);
	RegisterFallible(loader, sentences);
	// a NULL language or country is Locale.US in Spark (Sentences.eval), not a NULL result: only `str` is null-intolerant
	for (idx_t arity = 2; arity <= 3; arity++) {
		ScalarFunction localized(Identifier("sentences"), vector<LogicalType>(arity, LogicalType::VARCHAR),
		                         LogicalType::LIST(LogicalType::LIST(LogicalType::VARCHAR)), SentencesKernel);
		localized.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		RegisterFallible(loader, localized);
	}
	RegisterFallible(loader, ScalarFunction(Identifier("bitmap_from_positions"), {LogicalType::LIST(LogicalType::BIGINT)},
	                                       LogicalType::BLOB, BitmapFromPositionsKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("bitmap_or_list"), {LogicalType::LIST(LogicalType::BLOB)},
	                                       LogicalType::BLOB, BitmapOrListKernel));
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("bitmap_count_impl"), {LogicalType::BLOB}, LogicalType::BIGINT, BitmapCountKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("hll_from_list"), {LogicalType::LIST(LogicalType::BIGINT)},
	                                       LogicalType::BLOB, HllFromListKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("hll_union_list"), {LogicalType::LIST(LogicalType::BLOB)},
	                                       LogicalType::BLOB, HllUnionListKernel));
	{
		// the lgConfigK / allowDifferentLgConfigK forms: a NULL argument is an error or false, not a NULL result
		ScalarFunction from_list(Identifier("hll_from_list"),
		                         {LogicalType::LIST(LogicalType::BIGINT), LogicalType::INTEGER}, LogicalType::BLOB,
		                         HllFromListKernel);
		from_list.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		RegisterFallible(loader, from_list);
		ScalarFunction union_list(Identifier("hll_union_list"),
		                          {LogicalType::LIST(LogicalType::BLOB), LogicalType::BOOLEAN}, LogicalType::BLOB,
		                          HllUnionListKernel);
		union_list.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		RegisterFallible(loader, union_list);
	}
	RegisterFallible(loader, 
	    ScalarFunction(Identifier("hll_estimate"), {LogicalType::BLOB}, LogicalType::BIGINT, HllEstimateKernel));
	ScalarFunction monotonic(Identifier("monotonically_increasing_id"), {}, LogicalType::BIGINT, MonotonicIdKernel);
	monotonic.SetBindCallback(BindMonotonicId);
	monotonic.SetVolatile();
	RegisterFallible(loader, monotonic);
	for (auto name : {"from_json", "from_csv", "to_csv", "schema_of_csv", "sentences",
	                  "monotonically_increasing_id"}) {
		AddSparkOverride(name);
	}
}

} // namespace duckdb
