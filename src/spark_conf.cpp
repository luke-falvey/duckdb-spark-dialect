//===----------------------------------------------------------------------===//
// Spark SQL settings: SET / RESET state of a connection
//
// `SET key = value` is canonicalised by the tokenizer to `SET 'key' = 'value'`, which the grammar rule SpSetConf turns into
// `SELECT spark.spark_conf_set(key, value)` (spark_grammar.cpp); the state lives in the
// connection (ClientContext::registered_state), is validated like Spark validates it (value type, enum values, static
// and core keys), and is read by the functions that a setting changes through SparkConfGet() at bind time.
// A setting whose effect the dialect does not reproduce is rejected, never ignored (test/settings/inventory.toml).
//===----------------------------------------------------------------------===//
#include "spark_hive.hpp"
#include "spark_dialect.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/operator/logical_execute.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"

#include <mutex>
#include <unordered_map>

namespace duckdb {

namespace {

enum class ConfKind { BOOLEAN, INTEGER, DOUBLE, BYTES, TIME, ENUM, STRING, STATIC };
enum class ConfClass { SEMANTIC, COMMAND, STORAGE, EXECUTION, CLIENT, STATIC, UNOBSERVABLE };
enum class ConfStatus { EMULATED, PARTIAL, ACCEPTED, REJECTED };

struct ConfEntry {
	const char *key;
	const char *default_value;
	ConfKind kind;
	ConfClass cls;
	ConfStatus status;
	int tier;
	const char *values; // '|' separated: the legal values of an enum, or the values a partial setting emulates
};

const ConfEntry REGISTRY[] = {
#include "spark_conf_registry.inc"
};

struct SubstituteError {
	const char *key;
	const char *message;
};

const SubstituteError SUBSTITUTE_ERRORS[] = {
#include "spark_conf_substitute_errors.inc"
};

//! The error of substituting a registered setting that is not set (see spark_conf_substitute_errors.inc), or null
const char *SubstituteErrorOf(const string &key) {
	static const unordered_map<string, const char *> map = [] {
		unordered_map<string, const char *> m;
		for (auto &entry : SUBSTITUTE_ERRORS) {
			m[entry.key] = entry.message;
		}
		return m;
	}();
	auto found = map.find(key);
	return found == map.end() ? nullptr : found->second;
}

const unordered_map<string, const ConfEntry *> &Registry() {
	static const unordered_map<string, const ConfEntry *> map = [] {
		unordered_map<string, const ConfEntry *> m;
		for (auto &entry : REGISTRY) {
			m[entry.key] = &entry;
		}
		return m;
	}();
	return map;
}

//! The Spark settings of a connection. The functions read them, the session zone and ANSI when they are bound, so a
//! prepared statement is bound again when it runs under other values than it was prepared with: the settings it was
//! prepared under are recorded at the end of the query that registered it (PREPARE, also for API prepared statements)
class SparkConfState : public ClientContextState {
public:
	std::mutex lock;
	unordered_map<string, string> values;
	//! counts the changes of `values`
	idx_t generation = 0;
	//! while the query of a view is bound: the settings the view captured when it was created (innermost view last;
	//! null: the view reads the current settings, spark.sql.legacy.useCurrentConfigsForView)
	vector<unique_ptr<unordered_map<string, string>>> view_settings;
	//! per entry of view_settings: a stored plan (spark.sql.legacy.storeAnalyzedPlanForView), no level of
	//! spark.sql.view.maxNestedViewDepth
	vector<bool> view_stored;
	//! the statement being bound creates a view: the first spark_view_settings it binds is that view's own wrapper, which
	//! is no nesting level (spark.sql.view.maxNestedViewDepth)
	bool creating_view = false;

	//! what the binding of a statement depends on besides its text and the catalog
	idx_t BindGeneration(ClientContext &context) {
		// Native SET/RESET (including SET GLOBAL on another connection) need not pass
		// through ConfSetKernel. Cache option indices, not values looked up by name.
		auto read = [&](const char *name, optional_idx &index) {
			Value value;
			if (!index.IsValid()) {
				optional_ptr<const ConfigurationOption> option;
				index = DBConfig::GetConfig(context).TryGetSettingIndex(Identifier(name), option);
			}
			if (index.IsValid()) {
				context.TryGetCurrentUserSetting(index.GetIndex(), value);
			} else {
				context.TryGetCurrentSetting(Identifier(name), value);
			}
			return value;
		};
		auto &dialect = ClientConfig::GetConfig(context).current_dialect;
		auto zone = read("TimeZone", zone_index);
		auto ansi = read("spark_ansi_enabled", ansi_index);
		std::lock_guard<std::mutex> guard(lock);
		if (dialect != last_dialect || Value::NotDistinctFrom(zone, last_zone) == false ||
		    Value::NotDistinctFrom(ansi, last_ansi) == false) {
			last_dialect = dialect;
			last_zone = std::move(zone);
			last_ansi = std::move(ansi);
			generation++;
		}
		return generation;
	}

	void QueryEnd(ClientContext &context) override {
		{
			std::lock_guard<std::mutex> guard(lock);
			view_settings.clear();
			view_stored.clear();
			creating_view = false;
		}
		rebind_source.reset();
		auto &statements = ClientData::Get(context).prepared_statements;
		if (statements.empty() && prepared.empty()) {
			return;
		}
		for (auto it = prepared.begin(); it != prepared.end();) {
			it = it->second.first.expired() ? prepared.erase(it) : std::next(it);
		}
		optional_idx settings;
		for (auto &entry : statements) {
			auto known = prepared.find(entry.second.get());
			if (known != prepared.end() && known->second.first.lock() == entry.second) {
				continue;
			}
			if (!settings.IsValid()) {
				settings = BindGeneration(context);
			}
			prepared[entry.second.get()] = make_pair(weak_ptr<PreparedStatementData>(entry.second), settings.GetIndex());
		}
	}

	RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                          RebindQueryInfo current_rebind) override {
		auto known = prepared.find(&info.prepared_statement);
		rebind_source.reset();
		if (known == prepared.end() || known->second.first.expired()) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		auto current = BindGeneration(context);
		if (known->second.second == current) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		if (current_rebind == RebindQueryInfo::DO_NOT_REBIND && info.prepared_statement.statement_type ==
		        StatementType::SELECT_STATEMENT && info.prepared_statement.unbound_statement->named_param_map.empty()) {
			rebind_source = known->second.first;
			rebind_generation = current;
		}
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}

	void CacheReboundSelect(ClientContext &context, LogicalExecute &execute) {
		auto source = rebind_source.lock();
		rebind_source.reset();
		if (!source || execute.children.size() != 1 || execute.prepared->properties.always_require_rebind ||
		    !execute.prepared->properties.bound_all_parameters ||
		    execute.prepared->unbound_statement->query != source->unbound_statement->query) {
			return;
		}
		for (auto &entry : ClientData::Get(context).prepared_statements) {
			if (entry.second != source) {
				continue;
			}
			// A rebound EXECUTE normally owns an ephemeral child, unlike PREPARE.
			// Give the new data its own physical plan; never mutate a plan already in use.
			PhysicalPlanGenerator planner(context);
			execute.prepared->physical_plan = planner.Plan(std::move(execute.children[0]));
			execute.children.clear();
			entry.second = execute.prepared;
			prepared[entry.second.get()] = make_pair(weak_ptr<PreparedStatementData>(entry.second), rebind_generation);
			break;
		}
	}

private:
	//! the prepared statements of the connection with the settings they were bound under
	std::unordered_map<const PreparedStatementData *, pair<weak_ptr<PreparedStatementData>, idx_t>> prepared;
	weak_ptr<PreparedStatementData> rebind_source;
	idx_t rebind_generation = 0;
	optional_idx zone_index, ansi_index;
	std::optional<string> last_dialect;
	Value last_zone, last_ansi;
};

SparkConfState &State(ClientContext &context) {
	auto state = context.registered_state->GetOrCreate<SparkConfState>("spark_conf");
	return *state;
}

string Trim(const string &s) {
	size_t begin = 0, end = s.size();
	while (begin < end && isspace(static_cast<unsigned char>(s[begin]))) {
		begin++;
	}
	while (end > begin && isspace(static_cast<unsigned char>(s[end - 1]))) {
		end--;
	}
	return s.substr(begin, end - begin);
}

vector<string> SplitValues(const char *values) {
	vector<string> out;
	if (!values || !*values) {
		return out;
	}
	return StringUtil::Split(values, '|');
}

//! Hand scans of the value formats (no std::regex: it recursed once per character, and a 1 MB SET value
//! overflowed the stack)
bool ScanDigits(const string &v, idx_t &i) {
	auto start = i;
	while (i < v.size() && v[i] >= '0' && v[i] <= '9') {
		i++;
	}
	return i > start;
}

//! [+-]?[0-9]+
bool IsIntegerText(const string &v) {
	idx_t i = 0;
	if (i < v.size() && (v[i] == '+' || v[i] == '-')) {
		i++;
	}
	return ScanDigits(v, i) && i == v.size();
}

//! [+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?
bool IsDoubleText(const string &v) {
	idx_t i = 0;
	if (i < v.size() && (v[i] == '+' || v[i] == '-')) {
		i++;
	}
	if (ScanDigits(v, i)) {
		if (i < v.size() && v[i] == '.') {
			i++;
			ScanDigits(v, i);
		}
	} else {
		if (i >= v.size() || v[i] != '.') {
			return false;
		}
		i++;
		if (!ScanDigits(v, i)) {
			return false;
		}
	}
	if (i < v.size() && (v[i] == 'e' || v[i] == 'E')) {
		i++;
		if (i < v.size() && (v[i] == '+' || v[i] == '-')) {
			i++;
		}
		if (!ScanDigits(v, i)) {
			return false;
		}
	}
	return i == v.size();
}

//! -?[0-9]+(suffix)? with the suffix one of `suffixes`, case-insensitive
bool IsUnitText(const string &v, std::initializer_list<const char *> suffixes) {
	idx_t i = 0;
	if (i < v.size() && v[i] == '-') {
		i++;
	}
	if (!ScanDigits(v, i)) {
		return false;
	}
	if (i == v.size()) {
		return true;
	}
	auto rest = StringUtil::Lower(v.substr(i));
	for (auto suffix : suffixes) {
		if (rest == suffix) {
			return true;
		}
	}
	return false;
}

//! Spark's validation of a value for a registered setting (ConfigEntry value converters)
void Validate(const ConfEntry &entry, const string &raw) {
	auto value = Trim(raw);
	switch (entry.kind) {
	case ConfKind::BOOLEAN: {
		auto lower = StringUtil::Lower(value);
		if (lower != "true" && lower != "false") {
			throw InvalidInputException("%s should be boolean, but was %s", entry.key, raw);
		}
		break;
	}
	case ConfKind::INTEGER: {
		if (!IsIntegerText(value)) {
			throw InvalidInputException("%s should be int, but was %s", entry.key, raw);
		}
		break;
	}
	case ConfKind::DOUBLE: {
		if (!IsDoubleText(value)) {
			throw InvalidInputException("%s should be double, but was %s", entry.key, raw);
		}
		break;
	}
	case ConfKind::BYTES: {
		if (!IsUnitText(value, {"b", "k", "kb", "m", "mb", "g", "gb", "t", "tb", "p", "pb"})) {
			throw InvalidInputException("Size must be specified as bytes (b), kibibytes (k), mebibytes (m), gibibytes "
			                            "(g), tebibytes (t), or pebibytes(p). E.g. 50b, 100k, or 250m. Failed to parse "
			                            "byte string: %s",
			                            raw);
		}
		break;
	}
	case ConfKind::TIME: {
		if (!IsUnitText(value, {"us", "ms", "s", "m", "min", "h", "d"})) {
			throw InvalidInputException("Time must be specified as seconds (s), milliseconds (ms), microseconds (us), "
			                            "minutes (m or min), hour (h), or day (d). E.g. 50s, 100ms, or 250us. Failed to "
			                            "parse time string: %s",
			                            raw);
		}
		break;
	}
	case ConfKind::ENUM: {
		bool found = false;
		for (auto &legal : SplitValues(entry.values)) {
			found = found || StringUtil::CIEquals(legal, value);
		}
		if (!found) {
			string list;
			for (auto &legal : SplitValues(entry.values)) {
				list += (list.empty() ? "" : ", ") + legal;
			}
			throw InvalidInputException("The value of %s should be one of %s, but was %s", entry.key, list, raw);
		}
		break;
	}
	default:
		break;
	}
}

//! Does a value equal the setting's default (booleans and enums compare case-insensitively)?
bool IsDefault(const ConfEntry &entry, const string &raw) {
	auto value = Trim(raw);
	if (entry.kind == ConfKind::BOOLEAN || entry.kind == ConfKind::ENUM) {
		return StringUtil::CIEquals(value, entry.default_value);
	}
	return value == entry.default_value;
}

bool IsEmulatedValue(const ConfEntry &entry, const string &raw) {
	auto value = Trim(raw);
	for (auto &legal : SplitValues(entry.values)) {
		if (StringUtil::CIEquals(legal, value)) {
			return true;
		}
	}
	return false;
}

const char *const CORE_KEYS[] = {
#include "spark_conf_core_keys.inc"
};

//! Spark core settings (spark.task.cpus, spark.executor.memory, ...) cannot be changed with SET or RESET
bool IsCoreKey(const string &key) {
	static const unordered_set<string> keys(std::begin(CORE_KEYS), std::end(CORE_KEYS));
	return keys.count(key) > 0;
}

//! CANNOT_MODIFY_CONFIG for a core setting, unless spark.sql.legacy.setCommandRejectsSparkCoreConfs is false
void CheckCoreKey(ClientContext &context, const string &key) {
	if (Registry().find(key) != Registry().end() || !IsCoreKey(key)) {
		return;
	}
	string rejects = "true";
	{
		auto &conf = State(context);
		std::lock_guard<std::mutex> guard(conf.lock);
		auto it = conf.values.find("spark.sql.legacy.setCommandRejectsSparkCoreConfs");
		if (it != conf.values.end()) {
			rejects = StringUtil::Lower(Trim(it->second));
		}
	}
	if (rejects == "true") {
		throw InvalidInputException("[CANNOT_MODIFY_CONFIG] Cannot modify the value of the Spark config: \"%s\".", key);
	}
}

} // namespace

//! Spark's session time zone string (`ZoneId.of(id, ZoneId.SHORT_IDS)` forms) as a time zone DuckDB accepts:
//! region ids as they are, short ids (PST, EST, ...) mapped, `Z` and the offset forms (`+5`, `+05:30`, `-0800`,
//! `UTC+05:30`, `GMT-8`) as `GMT+hh:mm`. Returns the empty string for a string that is no such form (DuckDB then
//! decides whether it is a region id).
string SparkNormalizeTimeZone(const string &raw) {
	static const unordered_map<string, string> SHORT_IDS = {
	    {"ACT", "Australia/Darwin"}, {"AET", "Australia/Sydney"}, {"AGT", "America/Argentina/Buenos_Aires"},
	    {"ART", "Africa/Cairo"}, {"AST", "America/Anchorage"}, {"BET", "America/Sao_Paulo"}, {"BST", "Asia/Dhaka"},
	    {"CAT", "Africa/Harare"}, {"CNT", "America/St_Johns"}, {"CST", "America/Chicago"}, {"CTT", "Asia/Shanghai"},
	    {"EAT", "Africa/Addis_Ababa"}, {"ECT", "Europe/Paris"}, {"IET", "America/Indiana/Indianapolis"},
	    {"IST", "Asia/Kolkata"}, {"JST", "Asia/Tokyo"}, {"MIT", "Pacific/Apia"}, {"NET", "Asia/Yerevan"},
	    {"NST", "Pacific/Auckland"}, {"PLT", "Asia/Karachi"}, {"PNT", "America/Phoenix"},
	    {"PRT", "America/Puerto_Rico"}, {"PST", "America/Los_Angeles"}, {"SST", "Pacific/Guadalcanal"},
	    {"VST", "Asia/Ho_Chi_Minh"}, {"EST", "GMT-05:00"}, {"MST", "GMT-07:00"}, {"HST", "GMT-10:00"}};
	auto id = Trim(raw);
	auto short_id = SHORT_IDS.find(id);
	if (short_id != SHORT_IDS.end()) {
		return short_id->second;
	}
	if (id == "Z" || id == "UT") {
		return "UTC";
	}
	string canonical;
	return SparkParseZoneOffset(id, canonical) == ZoneOffsetForm::VALID ? canonical : string();
}

//! The offset forms of java.time.ZoneId.of (as Spark's getZoneId calls it): `Z`, ZoneOffset.of's +h, +hh, +hhmm,
//! +hh:mm, +hhmmss and +hh:mm:ss (Spark first pads a one-digit hour before a colon, and a one-digit minute after it: +5:30, +05:3), alone or after the prefix
//! UTC, GMT or UT; at most 18:00:00. The canonical form is the custom ICU zone id GMT+hh:mm[:ss].
ZoneOffsetForm SparkParseZoneOffset(const string &id, string &canonical) {
	string offset = id;
	for (auto prefix : {"UTC", "GMT", "UT"}) {
		auto length = strlen(prefix);
		if (StringUtil::StartsWith(id, prefix) && id.size() > length && (id[length] == '+' || id[length] == '-')) {
			offset = id.substr(length);
			break;
		}
	}
	if (offset.empty() || (offset[0] != '+' && offset[0] != '-')) {
		return ZoneOffsetForm::NONE;
	}
	if (offset.size() >= 3 && isdigit(static_cast<unsigned char>(offset[1])) && offset[2] == ':') {
		offset.insert(1, "0");
	}
	// Spark also pads a one-digit minute: +05:3 is +05:03
	if (offset.size() == 5 && isdigit(static_cast<unsigned char>(offset[1])) && isdigit(static_cast<unsigned char>(offset[2])) &&
	    offset[3] == ':' && isdigit(static_cast<unsigned char>(offset[4]))) {
		offset.insert(4, "0");
	}
	auto digit = [&](idx_t at) {
		return at < offset.size() && isdigit(static_cast<unsigned char>(offset[at]));
	};
	auto number = [&](idx_t at) {
		return (offset[at] - '0') * 10 + (offset[at + 1] - '0');
	};
	int hours = 0, minutes = 0, seconds = 0;
	bool ok = false;
	switch (offset.size()) {
	case 2:
		ok = digit(1);
		hours = ok ? offset[1] - '0' : 0;
		break;
	case 3:
		ok = digit(1) && digit(2);
		hours = ok ? number(1) : 0;
		break;
	case 5:
		ok = digit(1) && digit(2) && digit(3) && digit(4);
		if (ok) {
			hours = number(1);
			minutes = number(3);
		}
		break;
	case 6:
		ok = digit(1) && digit(2) && offset[3] == ':' && digit(4) && digit(5);
		if (ok) {
			hours = number(1);
			minutes = number(4);
		}
		break;
	case 7:
		ok = digit(1) && digit(2) && digit(3) && digit(4) && digit(5) && digit(6);
		if (ok) {
			hours = number(1);
			minutes = number(3);
			seconds = number(5);
		}
		break;
	case 9:
		ok = digit(1) && digit(2) && offset[3] == ':' && digit(4) && digit(5) && offset[6] == ':' && digit(7) &&
		     digit(8);
		if (ok) {
			hours = number(1);
			minutes = number(4);
			seconds = number(7);
		}
		break;
	default:
		break;
	}
	if (!ok || hours > 18 || minutes > 59 || seconds > 59 || (hours == 18 && (minutes > 0 || seconds > 0))) {
		return ZoneOffsetForm::INVALID;
	}
	char buffer[24];
	if (seconds != 0) {
		snprintf(buffer, sizeof(buffer), "GMT%c%02d:%02d:%02d", offset[0], hours, minutes, seconds);
	} else {
		snprintf(buffer, sizeof(buffer), "GMT%c%02d:%02d", offset[0], hours, minutes);
	}
	canonical = buffer;
	return ZoneOffsetForm::VALID;
}

//! The checks of `SET key = value` that do not depend on the session: static keys, the value's type and legal values,
//! and the rejection of a setting the dialect does not emulate. Raised at parse time by the tokenizer.
void SparkConfCheckStatic(const string &key, ClientContext *context) {
	if (context) {
		CheckCoreKey(*context, key);
	}
	auto found = Registry().find(key);
	if (found != Registry().end() && (found->second->kind == ConfKind::STATIC || found->second->cls == ConfClass::STATIC)) {
		throw InvalidInputException("[_LEGACY_ERROR_TEMP_1325] Cannot modify the value of a static config: %s.", key);
	}
}

void SparkConfCheck(const string &key, const string &value, ClientContext *context) {
	if (context) {
		CheckCoreKey(*context, key);
	}
	auto &registry = Registry();
	auto found = registry.find(key);
	if (found == registry.end()) {
		return;
	}
	auto &entry = *found->second;
	SparkConfCheckStatic(key, context);
	Validate(entry, value);
	if (key == "spark.sql.session.timeZone") {
		string canonical;
		auto zone = Trim(value);
		if (zone.empty() || SparkParseZoneOffset(zone, canonical) == ZoneOffsetForm::INVALID) {
			throw InvalidInputException("'%s' in spark.sql.session.timeZone is invalid. Cannot resolve the given "
			                            "timezone with ZoneId.of(_, ZoneId.SHORT_IDS)",
			                            zone);
		}
	}
	if (key == "spark.sql.view.maxNestedViewDepth" && std::stoll(Trim(value)) <= 0) {
		// Spark's checkValue (no error class)
		throw InvalidInputException("'%s' in spark.sql.view.maxNestedViewDepth is invalid. The maximum depth of a view "
		                            "reference in a nested view must be positive.",
		                            Trim(value));
	}
	bool rejected = entry.status == ConfStatus::REJECTED && !IsDefault(entry, value);
	bool partial = entry.status == ConfStatus::PARTIAL && !IsDefault(entry, value) && !IsEmulatedValue(entry, value);
	if (rejected || partial) {
		throw InvalidInputException("[SPARK_DIALECT_UNSUPPORTED_CONF] spark_dialect does not emulate %s = %s (a class of the dialect, not of Spark: Spark accepts this SET; SQLSTATE 0A000)", key, value);
	}
}

//! A key written with ${...} (SET ${k} = v, RESET ${k}): Spark substitutes the whole statement's text before parsing
//! it (SparkSqlParser.parse), so the key is the substituted text, which must then be a key SetCommand accepts
//! (SparkSqlAstBuilder.visitSetConfiguration: [a-zA-Z_\d\\.:]+), or INVALID_SET_SYNTAX
string SparkSubstitutedConfKey(ClientContext &context, const string &key, bool reset) {
	if (key.find("${") == string::npos) {
		return key;
	}
	auto substituted = SparkSubstituteVariables(context, key);
	StringUtil::Trim(substituted);
	bool valid = !substituted.empty();
	for (auto c : substituted) {
		valid = valid && (isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '.' || c == ':' || c == '\\');
	}
	if (!valid && reset) {
		// (ResetCommand: SparkSqlAstBuilder.visitResetConfiguration)
		throw ParserException("[_LEGACY_ERROR_TEMP_0043] Expected format is 'RESET' or 'RESET key'. If you want to "
		                      "include special characters in key, please use quotes, e.g., RESET `key`.");
	}
	if (!valid) {
		throw ParserException("[INVALID_SET_SYNTAX] Expected format is 'SET', 'SET key', or 'SET key=value'. If you want "
		                      "to include special characters in key, or include semicolon in value, please use "
		                      "backquotes, e.g., SET `key`=`value`.");
	}
	return substituted;
}

namespace {

void ConfSetKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t key_p, string_t value_p) {
		    auto key = SparkSubstitutedConfKey(context, key_p.GetString(), false);
		    if (StringUtil::StartsWith(key, "hivevar:") && key.size() > 8 && key.find('=') == string::npos) {
			    // SET hivevar:name = value sets `name` (SetCommand.VariableName: `hivevar:([^=]+)`, so a key with '='
			    // stays as written); ${name} then reads it. Reading SET hivevar:name shows the unset key, like Spark.
			    key = key.substr(8);
		    }
		    auto value = SparkSubstituteVariables(context, value_p.GetString());
		    auto &conf = State(context);
		    CheckCoreKey(context, key);
		    SparkConfCheck(key, value);
		    {
			    std::lock_guard<std::mutex> guard(conf.lock);
			    conf.values[key] = value;
			    conf.generation++;
		    }
		    return StringVector::AddString(result, value);
	    });
}

void ConfGetKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t key_p) {
		auto key = SparkSubstitutedConfKey(context, key_p.GetString(), false);
		auto &conf = State(context);
		if (key == "spark.sql.catalogImplementation" && SparkHiveSupport(&state.GetContext())) {
			return StringVector::AddString(result, "hive");
		}
		{
			std::lock_guard<std::mutex> guard(conf.lock);
			auto it = conf.values.find(key);
			if (it != conf.values.end()) {
				return StringVector::AddString(result, it->second);
			}
		}
		auto &registry = Registry();
		auto found = registry.find(key);
		if (found != registry.end()) {
			return StringVector::AddString(result, found->second->default_value);
		}
		return StringVector::AddString(result, "<undefined>");
	});
}

//! Spark's VariableSubstitution (ConfigReader): ${name} and ${spark:name} / ${sparkconf:name} / ${hivevar:name} /
//! ${hiveconf:name} read a setting (an unknown or unset one is the empty string), ${env:NAME} an environment variable; a
//! reference that does not resolve (an unknown prefix or an unset variable) stays as written, and a value
//! is substituted in turn. ${system:...} (JVM properties) is not emulated: Spark substitutes it, here it stays as
//! written. Only when spark.sql.variable.substitute is true (the default).
//! One match of Spark's VariableSubstitution pattern \$\{(?:(\w+?):)?(\S+?)\}, found by a linear scan (std::regex
//! recursed once per character of the statement: a 1 MB statement overflowed the stack)
struct VariableReference {
	idx_t begin = 0, end = 0; //! [begin, end) of the whole ${...}
	bool has_prefix = false;
	string prefix, name;
};

class VariableReferenceScanner {
public:
	explicit VariableReferenceScanner(const string &text_p) : text(text_p) {
	}
	//! the leftmost match starting at or after `from`
	bool Next(idx_t from, VariableReference &out) {
		for (auto start = text.find("${", from); start != string::npos; start = text.find("${", start + 1)) {
			idx_t body = start + 2;
			// the optional prefix group first: a run of word characters followed by ':'
			idx_t word_end = body;
			while (word_end < text.size() && IsWord(text[word_end])) {
				word_end++;
			}
			idx_t close;
			if (word_end > body && word_end < text.size() && text[word_end] == ':' && ShortestName(word_end + 1, close)) {
				out.has_prefix = true;
				out.prefix = text.substr(body, word_end - body);
				out.name = text.substr(word_end + 1, close - word_end - 1);
			} else if (ShortestName(body, close)) {
				out.has_prefix = false;
				out.prefix.clear();
				out.name = text.substr(body, close - body);
			} else {
				continue;
			}
			out.begin = start;
			out.end = close + 1;
			return true;
		}
		return false;
	}

private:
	const string &text;
	//! stop[i]: the first position >= i holding '}' or a blank (text.size() if none), built on first use
	vector<idx_t> stop;

	static bool IsWord(char c) {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
	}
	static bool IsBlank(char c) {
		return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r';
	}
	//! (\S+?)\}: at least one non-blank character from `at`, then the first '}' with no blank before it
	bool ShortestName(idx_t at, idx_t &close) {
		if (at >= text.size() || IsBlank(text[at])) {
			return false;
		}
		if (stop.empty()) {
			stop.resize(text.size() + 1);
			stop[text.size()] = text.size();
			for (idx_t i = text.size(); i > 0; i--) {
				char c = text[i - 1];
				stop[i - 1] = (c == '}' || IsBlank(c)) ? i - 1 : stop[i];
			}
		}
		close = stop[at + 1];
		return close < text.size() && text[close] == '}';
	}
};

string SubstituteVariables(ClientContext &context, const string &input, vector<string> &used) {
	string result;
	idx_t begin = 0;
	VariableReferenceScanner scanner(input);
	VariableReference match;
	while (scanner.Next(begin, match)) {
		result.append(input, begin, match.begin - begin);
		begin = match.end;
		auto whole = input.substr(match.begin, match.end - match.begin);
		auto prefix = match.prefix;
		auto name = match.name;
		auto ref = match.has_prefix ? prefix + ":" + name : name;
		for (auto &seen : used) {
			if (seen == ref) {
				throw InvalidInputException("Circular reference in %s: %s", input, ref);
			}
		}
		string replacement = whole;
		if (!match.has_prefix || prefix == "spark" || prefix == "sparkconf" || prefix == "hivevar" || prefix == "hiveconf") {
			if (auto message = SubstituteErrorOf(name)) {
				auto &conf = State(context);
				std::lock_guard<std::mutex> guard(conf.lock);
				if (conf.values.find(name) == conf.values.end()) {
					throw InvalidInputException("%s", message);
				}
			}
			// SQLConf.getConfString(key, ""): an unset setting is "" (a typed one fails to convert it, above); the
			// session zone and the warehouse directory are set when Spark's session starts
			bool is_set = name == "spark.sql.session.timeZone" || name == "spark.sql.warehouse.dir";
			if (!is_set) {
				auto &conf = State(context);
				std::lock_guard<std::mutex> guard(conf.lock);
				is_set = conf.values.find(name) != conf.values.end();
			}
			replacement = is_set ? SparkConfGet(context, name) : string();
		} else if (prefix == "env") {
			auto value = getenv(name.c_str());
			if (value) {
				replacement = value;
			}
		} else {
			result += replacement;
			continue;
		}
		if (replacement != whole) {
			used.push_back(ref);
			replacement = SubstituteVariables(context, replacement, used);
			used.pop_back();
		}
		result += replacement;
	}
	result.append(input, begin, string::npos);
	return result;
}

void SubstituteKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		return StringVector::AddString(result, SparkSubstituteVariables(context, input.GetString()));
	});
}

struct SubstituteBindData : public FunctionData {
	explicit SubstituteBindData(Value value_p) : value(std::move(value_p)) {
	}
	Value value;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<SubstituteBindData>(value);
	}
	bool Equals(const FunctionData &other) const override {
		return Value::NotDistinctFrom(value, other.Cast<SubstituteBindData>().value);
	}
};

//! A constant argument is substituted while binding (like current_setting), so the result is a constant for
//! PIVOT lists, from_json schemas and views, which keep the text of their creation
unique_ptr<FunctionData> SubstituteBind(BindScalarFunctionInput &input) {
	auto &argument = *input.GetArguments()[0];
	if (!argument.IsFoldable()) {
		return nullptr;
	}
	auto text = input.GetConstant(0);
	if (text.IsNull()) {
		return make_uniq<SubstituteBindData>(Value(LogicalType::VARCHAR));
	}
	return make_uniq<SubstituteBindData>(Value(SparkSubstituteVariables(input.GetClientContext(), text.ToString())));
}

unique_ptr<Expression> SubstituteBindExpression(FunctionBindExpressionInput &input) {
	if (!input.bind_data) {
		return nullptr;
	}
	return make_uniq<BoundConstantExpression>(input.bind_data->Cast<SubstituteBindData>().value);
}

//! The session time zone as Spark reports it: the value of spark.sql.session.timeZone when it was set, else the
//! connection's time zone
void SessionTimeZoneKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	string zone;
	{
		auto &conf = State(context);
		std::lock_guard<std::mutex> guard(conf.lock);
		auto it = conf.values.find("spark.sql.session.timeZone");
		if (it != conf.values.end()) {
			zone = Trim(it->second);
		}
	}
	if (zone.empty()) {
		Value setting;
		zone = context.TryGetCurrentSetting(Identifier("TimeZone"), setting) && !setting.IsNull() ? setting.ToString()
		                                                                                         : string("UTC");
		if (zone == "Z" || zone == "Etc/UTC" || zone == "Etc/Zulu" || zone == "Zulu") {
			zone = "UTC";
		}
	}
	result.SetValue(0, Value(zone));
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
}

void ConfResetKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t key_p) {
		auto key = SparkSubstitutedConfKey(context, key_p.GetString(), true);
		auto &registry = Registry();
		auto found = registry.find(key);
		if (found != registry.end() &&
		    (found->second->kind == ConfKind::STATIC || found->second->cls == ConfClass::STATIC)) {
			throw InvalidInputException("[_LEGACY_ERROR_TEMP_1325] Cannot modify the value of a static config: %s.", key);
		}
		CheckCoreKey(context, key);
		auto &conf = State(context);
		std::lock_guard<std::mutex> guard(conf.lock);
		if (key.empty()) {
			conf.values.clear();
		} else {
			conf.values.erase(key);
		}
		conf.generation++;
		return StringVector::AddString(result, "");
	});
}

void ConfListKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto &conf = State(context);
	vector<std::pair<string, string>> rows;
	{
		std::lock_guard<std::mutex> guard(conf.lock);
		for (auto &kv : conf.values) {
			rows.emplace_back(kv.first, kv.second);
		}
	}
	std::sort(rows.begin(), rows.end());
	ListVector::Reserve(result, rows.size());
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	entries[0] = list_entry_t(0, rows.size());
	auto &child = ListVector::GetChildMutable(result);
	auto &fields = StructVector::GetEntries(child);
	auto keys = FlatVector::GetDataMutable<string_t>(fields[0]);
	auto values = FlatVector::GetDataMutable<string_t>(fields[1]);
	for (idx_t i = 0; i < rows.size(); i++) {
		keys[i] = StringVector::AddString(fields[0], rows[i].first);
		values[i] = StringVector::AddString(fields[1], rows[i].second);
	}
	ListVector::SetListSize(result, rows.size());
}

} // namespace

void SparkConfTrackStatements(ClientContext &context) {
	State(context);
}

namespace {
//! Settings Spark reads when a query runs (in the expression's lazy state, on the executors), not when it analyzes it:
//! a view's captured settings do not apply to them (checked against Spark 3.5)
bool ReadAtRunTime(const string &key) {
	static const unordered_set<string> keys = {
	    "spark.sql.mapKeyDedupPolicy", "spark.sql.jsonGenerator.ignoreNullFields",
	    "spark.sql.legacy.castComplexTypesToString.enabled", "spark.sql.legacy.timeParserPolicy",
	    "spark.sql.legacy.json.enableDateTimeParsingFallback", "spark.sql.legacy.csv.enableDateTimeParsingFallback",
	    "spark.sql.session.timeZone"};
	return keys.count(key) > 0;
}
} // namespace

string SparkConfGet(ClientContext &context, const string &key) {
	if (key == "spark.sql.catalogImplementation" && SparkHiveSupport(&context)) {
		return "hive";
	}
	auto &conf = State(context);
	{
		std::lock_guard<std::mutex> guard(conf.lock);
		if (!conf.view_settings.empty() && conf.view_settings.back() && !ReadAtRunTime(key)) {
			// a view's query: the settings of its creation, the defaults for the others
			auto &captured = *conf.view_settings.back();
			auto it = captured.find(key);
			if (it != captured.end()) {
				return Trim(it->second);
			}
			auto found = Registry().find(key);
			return found == Registry().end() ? string() : string(found->second->default_value);
		}
		auto it = conf.values.find(key);
		if (it != conf.values.end()) {
			return Trim(it->second);
		}
	}
	auto &registry = Registry();
	auto found = registry.find(key);
	return found == registry.end() ? string() : string(found->second->default_value);
}

string SparkConfGetSession(ClientContext &context, const string &key) {
	auto &conf = State(context);
	{
		std::lock_guard<std::mutex> guard(conf.lock);
		auto it = conf.values.find(key);
		if (it != conf.values.end()) {
			return Trim(it->second);
		}
	}
	return SparkConfGetDefault(key);
}

string SparkSubstituteVariables(ClientContext &context, const string &input) {
	// a `$\{` the literal's escape produced (see SparkUnescape) is no reference: it becomes `${` again
	auto restore = [](string text) {
		return StringUtil::Replace(text, string("$") + ESCAPED_BRACE + "{", "${");
	};
	if (input.find("${") == string::npos || !SparkConfBool(context, "spark.sql.variable.substitute")) {
		return restore(input);
	}
	vector<string> used;
	return restore(SubstituteVariables(context, input, used));
}

bool SparkConfBool(ClientContext &context, const string &key) {
	return StringUtil::Lower(SparkConfGet(context, key)) == "true";
}

bool SparkConfEquals(ClientContext &context, const string &key, const string &expected) {
	return StringUtil::CIEquals(SparkConfGet(context, key), expected);
}

bool SparkConfViewOverride(ClientContext &context, const string &key, string &value) {
	auto &conf = State(context);
	std::lock_guard<std::mutex> guard(conf.lock);
	if (conf.view_settings.empty() || !conf.view_settings.back()) {
		return false;
	}
	auto &captured = *conf.view_settings.back();
	auto it = captured.find(key);
	value = it != captured.end() ? Trim(it->second) : SparkConfGetDefault(key);
	return true;
}

string SparkConfGetDefault(const string &key) {
	auto found = Registry().find(key);
	return found == Registry().end() ? string() : string(found->second->default_value);
}

namespace {

//! The settings a view captures: every Spark setting of the session and ANSI mode, as `<length>:<text>` pairs
string CaptureSettings(ClientContext &context, bool temporary) {
	vector<pair<string, string>> entries;
	{
		auto &conf = State(context);
		std::lock_guard<std::mutex> guard(conf.lock);
		for (auto &entry : conf.values) {
			entries.emplace_back(entry.first, entry.second);
		}
	}
	entries.emplace_back("spark.sql.ansi.enabled", SparkAnsiEnabled(context) ? "true" : "false");
	std::sort(entries.begin(), entries.end());
	string out = temporary ? "T" : "P";
	for (auto &entry : entries) {
		for (auto *text : {&entry.first, &entry.second}) {
			out += to_string(text->size()) + ":" + *text;
		}
	}
	return out;
}

unique_ptr<unordered_map<string, string>> ParseCapturedSettings(const string &text, bool &temporary) {
	auto result = make_uniq<unordered_map<string, string>>();
	temporary = !text.empty() && (text[0] == 'T' || text[0] == 'S');
	idx_t pos = 1;
	auto next = [&](string &out) {
		auto colon = text.find(':', pos);
		if (colon == string::npos) {
			return false;
		}
		auto length = std::stoull(text.substr(pos, colon - pos));
		out = text.substr(colon + 1, length);
		pos = colon + 1 + length;
		return true;
	};
	string key, value;
	while (pos < text.size() && next(key) && next(value)) {
		(*result)[key] = value;
	}
	return result;
}

struct ViewSettingsData : public FunctionData {
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ViewSettingsData>();
	}
	bool Equals(const FunctionData &) const override {
		return true;
	}
};

//! spark_view_settings('<captured>'): binding the query of a view starts here (the first thing its wrapper binds),
//! with the settings of the view's creation
unique_ptr<FunctionData> ViewSettingsBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &argument = *input.GetArguments()[0];
	if (!argument.IsFoldable()) {
		throw BinderException("spark_view_settings: the argument must be a constant");
	}
	auto text = input.GetConstant(0).ToString();
	bool temporary;
	auto captured = ParseCapturedSettings(text, temporary);
	// Spark: a permanent view reads the active settings under spark.sql.legacy.useCurrentConfigsForView: the session's,
	// or those of the view it is part of
	bool use_current = !temporary && SparkConfBool(context, "spark.sql.legacy.useCurrentConfigsForView");
	auto &conf = State(context);
	std::lock_guard<std::mutex> guard(conf.lock);
	if (use_current) {
		captured.reset();
		if (!conf.view_settings.empty() && conf.view_settings.back()) {
			captured = make_uniq<unordered_map<string, string>>(*conf.view_settings.back());
		}
	}
	conf.view_settings.push_back(std::move(captured));
	conf.view_stored.push_back(!text.empty() && text[0] == 'S');
	// spark.sql.view.maxNestedViewDepth: the session's value when the statement is analyzed (Spark never captures it
	// in a view); the outermost view is at depth 1
	auto limit_it = conf.values.find("spark.sql.view.maxNestedViewDepth");
	auto limit = std::stoll(limit_it == conf.values.end() ? SparkConfGetDefault("spark.sql.view.maxNestedViewDepth")
	                                                      : Trim(limit_it->second));
	idx_t depth = 0;
	for (auto stored_level : conf.view_stored) {
		depth += stored_level ? 0 : 1;
	}
	depth -= conf.creating_view && depth > 0 && !conf.view_stored.front() ? 1 : 0;
	if (!conf.view_stored.back() && int64_t(depth) > limit) {
		conf.view_settings.clear();
		conf.view_stored.clear();
		throw BinderException("[_LEGACY_ERROR_TEMP_1009] The depth of view exceeds the maximum view resolution depth "
		                      "(%lld): view nesting depth %llu. Analysis is aborted to avoid errors. Increase the value "
		                      "of spark.sql.view.maxNestedViewDepth to work around this.",
		                      limit, depth);
	}
	return make_uniq<ViewSettingsData>();
}

//! spark_view_settings_end(): the view's query is bound (its wrapper binds this last)
unique_ptr<FunctionData> ViewSettingsEndBind(BindScalarFunctionInput &input) {
	auto &conf = State(input.GetClientContext());
	std::lock_guard<std::mutex> guard(conf.lock);
	if (!conf.view_settings.empty()) {
		conf.view_settings.pop_back();
		conf.view_stored.pop_back();
	}
	return make_uniq<ViewSettingsData>();
}

unique_ptr<Expression> TrueBindExpression(FunctionBindExpressionInput &) {
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
}

//! spark_view_settings('...') binds to TRUE under SparkViewSettingsRowAlias, an alias starting with a control
//! character, so the optimizer can tell a view's settings row from a user's (SELECT true)
unique_ptr<Expression> ViewSettingsBindExpression(FunctionBindExpressionInput &) {
	auto result = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
	result->SetAlias(Identifier(SparkViewSettingsRowAlias()));
	return std::move(result);
}

void TrueKernel(DataChunk &args, ExpressionState &, Vector &result) {
	result.SetValue(0, Value::BOOLEAN(true));
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
}

} // namespace

string SparkConfCaptureForView(ClientContext &context, bool temporary) {
	return CaptureSettings(context, temporary);
}

void SparkConfClearViewSettings(ClientContext &context, bool creating_view) {
	auto &conf = State(context);
	std::lock_guard<std::mutex> guard(conf.lock);
	conf.view_settings.clear();
	conf.view_stored.clear();
	conf.creating_view = creating_view;
}

void RegisterSparkConf(ExtensionLoader &loader) {
	OptimizerExtension cache;
	cache.optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		if (plan->type == LogicalOperatorType::LOGICAL_EXECUTE && !plan->children.empty()) {
			State(input.context).CacheReboundSelect(input.context, plan->Cast<LogicalExecute>());
		}
	};
	OptimizerExtension::Register(DBConfig::GetConfig(loader.GetDatabaseInstance()), cache);
	auto varchar = LogicalType::VARCHAR;
	ScalarFunction set(Identifier("spark_conf_set"), {varchar, varchar}, varchar, ConfSetKernel);
	set.SetVolatile();
	set.SetFallible();
	loader.RegisterFunction(set);
	ScalarFunction get(Identifier("spark_conf_get"), {varchar}, varchar, ConfGetKernel);
	get.SetVolatile();
	loader.RegisterFunction(get);
	ScalarFunction reset(Identifier("spark_conf_reset"), {varchar}, varchar, ConfResetKernel);
	reset.SetVolatile();
	reset.SetFallible();
	loader.RegisterFunction(reset);
	ScalarFunction substitute(Identifier("spark_substitute"), {varchar}, varchar, SubstituteKernel, SubstituteBind);
	substitute.SetBindExpressionCallback(SubstituteBindExpression);
	substitute.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	substitute.SetFallible();
	loader.RegisterFunction(substitute);
	ScalarFunction view_settings(Identifier("spark_view_settings"), {varchar}, LogicalType::BOOLEAN, TrueKernel,
	                             ViewSettingsBind);
	view_settings.SetBindExpressionCallback(ViewSettingsBindExpression);
	loader.RegisterFunction(view_settings);
	ScalarFunction view_settings_end(Identifier("spark_view_settings_end"), {}, LogicalType::BOOLEAN, TrueKernel,
	                                 ViewSettingsEndBind);
	view_settings_end.SetBindExpressionCallback(TrueBindExpression);
	loader.RegisterFunction(view_settings_end);
	// CONSISTENT_WITHIN_QUERY (as DuckDB's current_setting): one value per query, read when the query is planned (a
	// prepared statement is bound again at every execution) and not VOLATILE, so that a filter over a column computed
	// from it (date_format(ts, 'yyyy')) is pushed below the projection as Spark pushes it (a fallible column beside it
	// is evaluated only for the rows that pass, fuzz seed 9172)
	ScalarFunction zone(Identifier("spark_session_timezone"), {}, varchar, SessionTimeZoneKernel);
	zone.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	loader.RegisterFunction(zone);
	// spark_session_timezone_after(x): the zone read when it runs, after `x` is computed (SET TIME ZONE LOCAL reads the
	// zone its own FROM subquery has just reset; a plan-time fold would read the zone before the reset)
	ScalarFunction zone_after(Identifier("spark_session_timezone_after"), {varchar}, varchar, SessionTimeZoneKernel);
	zone_after.SetVolatile();
	zone_after.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(zone_after);
	child_list_t<LogicalType> fields;
	fields.emplace_back(Identifier("key"), varchar);
	fields.emplace_back(Identifier("value"), varchar);
	ScalarFunction list(Identifier("spark_conf_list"), {}, LogicalType::LIST(LogicalType::STRUCT(std::move(fields))),
	                    ConfListKernel);
	list.SetVolatile();
	loader.RegisterFunction(list);
}

} // namespace duckdb
