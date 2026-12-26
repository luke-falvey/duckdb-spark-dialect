//===----------------------------------------------------------------------===//
// Hive tables (SET spark_hive_support = true): the storage formats of STORED AS / ROW FORMAT / USING hive, and Hive's
// text formats: LazySimpleSerDe (ROW FORMAT DELIMITED, STORED AS TEXTFILE) and OpenCSVSerde. The files are read and
// written by the same code as those of the data sources (spark_text_files.cpp, spark_write.cpp)
//===----------------------------------------------------------------------===//
#include "spark_hive.hpp"
#include "spark_catalog.hpp"
#include "spark_csv.hpp"
#include "spark_dialect.hpp"
#include "spark_json.hpp"

#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

namespace {

constexpr const char *LAZY_SIMPLE = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe";
constexpr const char *OPEN_CSV = "org.apache.hadoop.hive.serde2.OpenCSVSerde";
constexpr const char *TEXT_INPUT = "org.apache.hadoop.mapred.TextInputFormat";
constexpr const char *TEXT_OUTPUT = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat";
constexpr const char *PARQUET_SERDE = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe";

[[noreturn]] void ThrowUnsupported(const string &what) {
	throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: %s.", what);
}

const string *Property(const SparkOptionList &options, const string &key) {
	const string *result = nullptr;
	for (auto &option : options) {
		if (option.first == key) {
			result = &option.second;
		}
	}
	return result;
}

//! HiveSerDe.sourceToSerDe; false: no such format
bool SourceStorage(const string &source, SparkHiveStorage &storage) {
	auto key = StringUtil::Lower(source);
	if (StringUtil::StartsWith(key, "org.apache.spark.sql.parquet") ||
	    StringUtil::StartsWith(key, "org.apache.spark.sql.execution.datasources.parquet") || key == "parquetfile") {
		key = "parquet";
	} else if (StringUtil::StartsWith(key, "org.apache.spark.sql.orc") ||
	           StringUtil::StartsWith(key, "org.apache.spark.sql.hive.orc") ||
	           StringUtil::StartsWith(key, "org.apache.spark.sql.execution.datasources.orc") || key == "orcfile") {
		key = "orc";
	} else if (key == "avrofile") {
		key = "avro";
	}
	struct Entry {
		const char *input, *output, *serde;
	};
	static const unordered_map<string, Entry> FORMATS = {
	    {"textfile", {TEXT_INPUT, TEXT_OUTPUT, LAZY_SIMPLE}},
	    {"sequencefile",
	     {"org.apache.hadoop.mapred.SequenceFileInputFormat", "org.apache.hadoop.mapred.SequenceFileOutputFormat",
	      LAZY_SIMPLE}},
	    {"rcfile",
	     {"org.apache.hadoop.hive.ql.io.RCFileInputFormat", "org.apache.hadoop.hive.ql.io.RCFileOutputFormat",
	      "org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe"}},
	    {"orc",
	     {"org.apache.hadoop.hive.ql.io.orc.OrcInputFormat", "org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat",
	      "org.apache.hadoop.hive.ql.io.orc.OrcSerde"}},
	    {"parquet",
	     {"org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
	      "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat", PARQUET_SERDE}},
	    {"avro",
	     {"org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat",
	      "org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat", "org.apache.hadoop.hive.serde2.avro.AvroSerDe"}}};
	auto found = FORMATS.find(key);
	if (found == FORMATS.end()) {
		return false;
	}
	storage.input = found->second.input;
	storage.output = found->second.output;
	storage.serde = found->second.serde;
	return true;
}

SparkHiveStorage DefaultStorage(ClientContext &context) {
	SparkHiveStorage result;
	auto format = SparkConfGet(context, "hive.default.fileformat");
	if (format.empty() || !SourceStorage(format, result)) {
		SourceStorage("textfile", result);
	}
	return result;
}

//! What the statement does not say is the default format's
void FillDefaults(ClientContext &context, SparkHiveStorage &storage) {
	auto defaults = DefaultStorage(context);
	if (storage.input.empty()) {
		storage.input = defaults.input;
	}
	if (storage.output.empty()) {
		storage.output = defaults.output;
	}
	if (storage.serde.empty()) {
		storage.serde = defaults.serde;
	}
}

//! A class that Hive cannot load: the metastore's error
void CheckSerde(const string &serde) {
	static const unordered_set<string> KNOWN = {
	    LAZY_SIMPLE, OPEN_CSV, PARQUET_SERDE, "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
	    "org.apache.hadoop.hive.serde2.columnar.LazyBinaryColumnarSerDe",
	    "org.apache.hadoop.hive.serde2.columnar.ColumnarSerDe", "org.apache.hadoop.hive.serde2.avro.AvroSerDe",
	    "org.apache.hadoop.hive.serde2.lazybinary.LazyBinarySerDe", "org.apache.hadoop.hive.serde2.RegexSerDe",
	    "org.apache.hadoop.hive.serde2.MetadataTypedColumnsetSerDe"};
	if (!KNOWN.count(serde)) {
		throw BinderException("org.apache.hadoop.hive.ql.metadata.HiveException: java.lang.RuntimeException: "
		                      "MetaException(message:java.lang.ClassNotFoundException Class %s not found)",
		                      serde);
	}
}

//! DetermineHiveSerde with the HiveOptions of USING hive OPTIONS (...)
SparkHiveStorage StorageOfOptions(ClientContext &context, const SparkOptionList &options) {
	static const unordered_map<string, string> DELIMITERS = {{"fielddelim", "field.delim"},
	                                                         {"escapedelim", "escape.delim"},
	                                                         {"collectiondelim", "colelction.delim"},
	                                                         {"mapkeydelim", "mapkey.delim"},
	                                                         {"linedelim", "line.delim"}};
	string format, input, output, serde;
	SparkHiveStorage result;
	bool delimiters = false;
	for (auto &option : options) {
		auto key = StringUtil::Lower(option.first);
		auto delimiter = DELIMITERS.find(key);
		if (key == "fileformat") {
			format = StringUtil::Lower(option.second);
		} else if (key == "inputformat") {
			input = option.second;
		} else if (key == "outputformat") {
			output = option.second;
		} else if (key == "serde") {
			serde = option.second;
		} else if (delimiter != DELIMITERS.end()) {
			if (key == "linedelim" && option.second != "\n") {
				throw BinderException("Hive data source only support newline '\\n' as line delimiter, but given: %s.",
				                      option.second);
			}
			delimiters = true;
			result.properties.emplace_back(delimiter->second, option.second);
		} else {
			result.properties.emplace_back(key, option.second);
		}
	}
	if (input.empty() != output.empty()) {
		throw BinderException("Cannot specify only inputFormat or outputFormat, you have to specify both of them.");
	}
	if (!input.empty() && !format.empty()) {
		throw BinderException("Cannot specify fileFormat and inputFormat/outputFormat together for Hive data source.");
	}
	if (!format.empty() && !serde.empty() && format != "sequencefile" && format != "textfile" && format != "rcfile") {
		throw BinderException("fileFormat '%s' already specifies a serde.", format);
	}
	if (delimiters && !serde.empty()) {
		throw BinderException("Cannot specify delimiters with a custom serde.");
	}
	if (delimiters && format.empty()) {
		throw BinderException("Cannot specify delimiters without fileFormat.");
	}
	if (delimiters && format != "textfile") {
		throw BinderException("Cannot specify delimiters as they are only compatible with fileFormat 'textfile', not %s.",
		                      format);
	}
	if (!format.empty() && !SourceStorage(format, result)) {
		throw BinderException("invalid fileFormat: '%s'", format);
	}
	if (!input.empty()) {
		result.input = input;
		result.output = output;
	}
	if (!serde.empty()) {
		result.serde = serde;
	}
	FillDefaults(context, result);
	return result;
}

string TagOf(const InsertionOrderPreservingMap<string> &tags, const string &key) {
	auto found = tags.find(key);
	return found == tags.end() ? string() : found->second;
}

//! OpenCSVSerde knows only strings: with another data column they are all its strings
void DeserializerColumns(CreateTableInfo &table, const string &serde) {
	if (serde != OPEN_CSV) {
		return;
	}
	auto partitions = SparkMetaList(TagOf(table.tags, "spark.partition_columns"));
	vector<LogicalIndex> data;
	bool strings = true;
	for (auto &column : table.columns.Logical()) {
		bool partition = false;
		for (auto &name : partitions) {
			partition = partition || StringUtil::CIEquals(name, column.Name().GetIdentifierName());
		}
		if (!partition) {
			data.push_back(column.Logical());
			auto type = StringUtil::Upper(column.Type().ToString());
			strings = strings && (type == "VARCHAR" || type == "STRING");
		}
	}
	for (idx_t i = 0; !strings && i < data.size(); i++) {
		auto &column = table.columns.GetColumnMutable(data[i]);
		column.SetType(LogicalType::VARCHAR);
		column.SetComment(Value("from deserializer"));
	}
}

} // namespace

string SparkHiveStorage::Format() const {
	if (serde == PARQUET_SERDE) {
		return "parquet";
	}
	if (input == TEXT_INPUT && serde == LAZY_SIMPLE) {
		return "hivetext";
	}
	if (input == TEXT_INPUT && serde == OPEN_CSV) {
		return "hivecsv";
	}
	return "hive table (" + serde + ", " + input + ")";
}

bool SparkHiveSupport(optional_ptr<ClientContext> context) {
	Value value;
	return context && context->TryGetCurrentSetting(Identifier("spark_hive_support"), value) && !value.IsNull() &&
	       value.GetValue<bool>();
}

void SparkThrowNoHiveTable() {
	throw ParserException("[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT] CREATE Hive TABLE (AS SELECT) is not supported, if "
	                      "you want to enable it, please set \"spark.sql.catalogImplementation\" to \"hive\". (here: SET "
	                      "spark_hive_support = true, before SET current_dialect)");
}

SparkHiveStorage SparkHiveStorageOf(ClientContext &context, const SparkOptionList &clause, bool directory) {
	SparkHiveStorage result;
	string serde;
	for (auto &item : clause) {
		if (item.first == "stored_as") {
			if (!SourceStorage(item.second, result)) {
				if (directory) {
					throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: STORED AS with file format '%s'.",
					                      item.second);
				}
				throw BinderException("[_LEGACY_ERROR_TEMP_1059] STORED AS with file format '%s' is invalid.", item.second);
			}
		} else if (item.first == "input") {
			result.input = item.second;
		} else if (item.first == "output") {
			result.output = item.second;
		} else if (item.first == "serde") {
			serde = item.second;
		} else if (StringUtil::StartsWith(item.first, "p:")) {
			result.properties.emplace_back(item.first.substr(2), item.second);
		}
	}
	if (!serde.empty()) {
		result.serde = serde;
	}
	FillDefaults(context, result);
	return result;
}

bool SparkIsHiveTable(const InsertionOrderPreservingMap<string> &tags) {
	return StringUtil::CIEquals(TagOf(tags, "spark.provider"), "hive");
}

SparkOptionList SparkTableOptions(const InsertionOrderPreservingMap<string> &tags) {
	auto result = SparkMetaPairs(TagOf(tags, "spark.options"));
	if (SparkIsHiveTable(tags)) {
		for (auto &property : SparkMetaPairs(TagOf(tags, "spark.tblproperties"))) {
			result.push_back(property);
		}
	}
	return result;
}

bool SparkIsHiveText(const string &format) {
	return format == "hivetext" || format == "hivecsv";
}

string SparkTableFormat(const InsertionOrderPreservingMap<string> &tags) {
	if (!SparkIsHiveTable(tags)) {
		return StringUtil::Lower(TagOf(tags, "spark.provider"));
	}
	SparkHiveStorage storage;
	storage.serde = TagOf(tags, "spark.hive_serde");
	storage.input = TagOf(tags, "spark.hive_input");
	return storage.Format();
}

void SparkCreateHiveTable(optional_ptr<ClientContext> context, CreateInfo &info, bool strict) {
	if (info.type != CatalogType::TABLE_ENTRY) {
		return;
	}
	auto clause_tag = info.tags.find("spark.hive_clause");
	bool has_clause = clause_tag != info.tags.end();
	SparkOptionList clause;
	if (has_clause) {
		clause = SparkMetaPairs(clause_tag->second);
		info.tags.erase(clause_tag);
	}
	auto provider = TagOf(info.tags, "spark.provider");
	bool replaces = strict && info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT;
	if (!SparkHiveSupport(context)) {
		if (!replaces && (has_clause || StringUtil::CIEquals(provider, "hive"))) {
			SparkThrowNoHiveTable();
		}
		return;
	}
	auto &table = info.Cast<CreateTableInfo>();
	if (info.temporary && provider.empty() && (strict || has_clause)) {
		throw ParserException("[_LEGACY_ERROR_TEMP_0046] CREATE TEMPORARY TABLE without a provider is not allowed.");
	}
	if (replaces || info.temporary || (!provider.empty() && !StringUtil::CIEquals(provider, "hive"))) {
		return;
	}
	if (info.tags.find("spark.infer_schema") != info.tags.end() && !table.query) {
		throw BinderException("Unable to infer the schema. The schema specification is required to create the table `%s`.",
		                      table.GetQualifiedName().Name());
	}
	if (provider.empty() && !has_clause) {
		if (info.tags.find("spark.like") != info.tags.end()) {
			return; // (the source's storage)
		}
		if (!SparkConfBool(*context, "spark.sql.legacy.createHiveTableByDefault")) {
			return;
		}
	}
	SparkHiveStorage storage;
	if (provider.empty()) {
		storage = SparkHiveStorageOf(*context, clause, false);
	} else {
		if (info.tags.find("spark.bucket_columns") != info.tags.end()) {
			throw BinderException("Creating bucketed Hive serde table is not supported yet.");
		}
		storage = StorageOfOptions(*context, SparkMetaPairs(TagOf(info.tags, "spark.options")));
	}
	CheckSerde(storage.serde);
	if (!Property(storage.properties, "serialization.format")) {
		storage.properties.emplace_back("serialization.format", "1");
	}
	info.tags["spark.provider"] = "hive";
	info.tags["spark.hive_serde"] = storage.serde;
	info.tags["spark.hive_input"] = storage.input;
	info.tags["spark.hive_output"] = storage.output;
	info.tags["spark.options"] = SparkMetaPairsJson(storage.properties);
	// (Hive keeps NOT NULL in the schema and never checks it)
	vector<string> not_null;
	for (auto &constraint : table.constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			not_null.push_back(table.columns.GetColumn(constraint->Cast<NotNullConstraint>().index).Name().GetIdentifierName());
		}
	}
	if (!not_null.empty()) {
		info.tags["spark.not_null"] = SparkMetaListJson(not_null);
		table.constraints.erase(std::remove_if(table.constraints.begin(), table.constraints.end(),
		                                       [](const unique_ptr<Constraint> &constraint) {
			                                       return constraint->type == ConstraintType::NOT_NULL;
		                                       }),
		                        table.constraints.end());
	}
	// (the metastore adds this property)
	auto properties = SparkMetaPairs(TagOf(info.tags, "spark.tblproperties"));
	properties.emplace_back("transient_lastDdlTime",
	                        to_string(Timestamp::GetEpochSeconds(Timestamp::GetCurrentTimestamp())));
	info.tags["spark.tblproperties"] = SparkMetaPairsJson(properties);
	if (!table.query) {
		DeserializerColumns(table, storage.serde);
	}
}

void SparkSetHiveSerde(CreateInfo &info, const string &serde) {
	CheckSerde(serde);
	info.tags["spark.hive_serde"] = serde;
	DeserializerColumns(info.Cast<CreateTableInfo>(), serde);
}

//! LazySimpleSerDe has separators for seven levels (collectSeparators); `level` is that of the type's own separator
static void CheckNesting(const LogicalType &type, idx_t level) {
	auto id = type.id();
	if (id != LogicalTypeId::LIST && id != LogicalTypeId::MAP && id != LogicalTypeId::STRUCT) {
		return;
	}
	auto last = level + (id == LogicalTypeId::MAP ? 1 : 0);
	if (last > 7) {
		throw BinderException("MetaException(message:org.apache.hadoop.hive.serde2.SerDeException Number of levels of nesting "
		                      "supported for LazySimpleSerde is 7 Unable to work with level %llu. Use "
		                      "hive.serialization.extend.nesting.levels serde property for tables using LazySimpleSerde.)",
		                      last);
	}
	if (id == LogicalTypeId::LIST) {
		CheckNesting(ListType::GetChildType(type), last + 1);
	} else if (id == LogicalTypeId::MAP) {
		CheckNesting(MapType::KeyType(type), last + 1);
		CheckNesting(MapType::ValueType(type), last + 1);
	} else {
		for (auto &child : StructType::GetChildTypes(type)) {
			CheckNesting(child.second, last + 1);
		}
	}
}

void SparkCheckHiveTypes(const string &table, const child_list_t<LogicalType> &schema, bool text) {
	for (auto &column : schema) {
		auto &type = column.second;
		if (text) {
			CheckNesting(type, 1);
		}
		if (TypeVisitor::Contains(type, LogicalTypeId::INTERVAL)) {
			throw BinderException("[UNSUPPORTED_FEATURE.HIVE_WITH_ANSI_INTERVALS] The feature is not supported: Hive table %s "
			                      "with ANSI intervals.",
			                      table);
		}
		if (TypeVisitor::Contains(type, [](const LogicalType &part) {
			    return part.id() == LogicalTypeId::TIMESTAMP && part.GetAlias() == "spark_timestamp_ntz";
		    })) {
			throw BinderException("org.apache.hadoop.hive.ql.metadata.HiveException: java.lang.IllegalArgumentException: Error: "
			                      "type expected at the position 0 of 'timestamp_ntz' but 'timestamp_ntz' is found.");
		}
	}
}

//===----------------------------------------------------------------------===//
// Text
//===----------------------------------------------------------------------===//

namespace {

//! LazySerDeParameters
struct LazyOptions {
	explicit LazyOptions(const SparkOptionList &options) {
		auto byte = [&](const char *key, unsigned char fallback) { return ByteOf(Property(options, key), fallback); };
		separators[0] = byte("field.delim", byte("serialization.format", 1));
		separators[1] = byte("colelction.delim", 2);
		separators[2] = byte("mapkey.delim", 3);
		for (idx_t i = 3; i < LEVELS; i++) {
			separators[i] = static_cast<unsigned char>(i + 1);
		}
		auto null_format = Property(options, "serialization.null.format");
		null_text = null_format ? *null_format : "\\N";
		auto rest = Property(options, "serialization.last.column.takes.rest");
		last_takes_rest = rest && StringUtil::CIEquals(*rest, "true");
		auto escape_text = Property(options, "escape.delim");
		escaped = escape_text != nullptr;
		if (escaped) {
			escape = ByteOf(escape_text, '\\');
		}
		auto crlf = Property(options, "serialization.escape.crlf");
		escape_crlf = crlf && StringUtil::CIEquals(*crlf, "true");
		for (auto key : {"hive.serialization.extend.nesting.levels", "hive.serialization.extend.additional.nesting.levels",
		                 "timestamp.formats", "serialization.encoding"}) {
			auto value = Property(options, key);
			if (value && !value->empty() && !StringUtil::CIEquals(*value, "false") && !StringUtil::CIEquals(*value, "UTF-8")) {
				ThrowUnsupported("the SerDe property " + string(key) + " = " + *value);
			}
		}
	}

	//! LazyUtils.getByte: a number (-128 to 127), else the first character
	static unsigned char ByteOf(const string *text, unsigned char fallback) {
		if (!text || text->empty()) {
			return fallback;
		}
		int64_t number;
		if (SparkCsvParseInteger(text->data(), text->size(), -128, 127, number)) {
			return static_cast<unsigned char>(number);
		}
		return static_cast<unsigned char>((*text)[0]);
	}

	static constexpr idx_t LEVELS = 8;
	unsigned char separators[LEVELS];
	string null_text;
	bool last_takes_rest = false, escaped = false, escape_crlf = false;
	unsigned char escape = 0;
};

//! CSVReader / CSVWriter of OpenCSVSerde
struct OpenCsvOptions {
	explicit OpenCsvOptions(const SparkOptionList &options) {
		auto character = [&](const char *key, char fallback) {
			auto value = Property(options, key);
			if (!value) {
				return fallback;
			}
			if (value->empty()) {
				throw InvalidInputException("String index out of range: 0 (the SerDe property %s is empty)", key);
			}
			if (static_cast<unsigned char>((*value)[0]) >= 0x80) {
				ThrowUnsupported("the SerDe property " + string(key) + " outside ASCII");
			}
			return (*value)[0];
		};
		separator = character("separatorChar", ',');
		quote = character("quoteChar", '"');
		write_escape = character("escapeChar", '"');
		// (the reader refuses an escape character that is the quote, so that one stands for its default)
		escape = write_escape == '"' ? '\\' : write_escape;
	}
	char separator, quote, escape, write_escape;
};

//! The day (since 1970-01-01) of a date of the Julian or the Gregorian calendar, leniently (February 30 is March 1)
int64_t CalendarDay(int64_t year, int64_t month, int64_t day, bool julian) {
	auto a = (14 - month) / 12;
	auto y = year + 4800 - a;
	auto result = day + (153 * (month + 12 * a - 3) + 2) / 5 + 365 * y + y / 4;
	return result - 2440588 - (julian ? 32083 : y / 100 - y / 400 + 32045);
}

//! A date as java.sql.Date reads it, in the hybrid calendar, and `days` after it: the same year, month and day in the
//! proleptic Gregorian calendar
bool HybridDate(int64_t year, int64_t month, int64_t day, int64_t days, date_t &result) {
	static constexpr int64_t GREGORIAN_START = -141427; // 1582-10-15
	bool julian = year < 1582 || (year == 1582 && (month < 10 || (month == 10 && day < 15)));
	auto epoch_day = CalendarDay(year, month, day, julian) + days;
	if (epoch_day >= GREGORIAN_START) {
		if (epoch_day > int64_t(NumericLimits<int32_t>::Maximum()) / 2) {
			return false;
		}
		result = date_t(static_cast<int32_t>(epoch_day));
		return true;
	}
	auto c = epoch_day + 2440588 + 32082;
	auto d = (4 * c + 3) / 1461;
	auto e = c - 1461 * d / 4;
	auto m = (5 * e + 2) / 153;
	day = e - (153 * m + 2) / 5 + 1;
	month = m + 3 - 12 * (m / 10);
	year = d - 4800 + m / 10;
	if (month == 2 && day == 29 && !(year % 4 == 0 && (year % 100 != 0 || year % 400 == 0))) {
		month = 3; // (no such day in the proleptic Gregorian calendar)
		day = 1;
	}
	return Date::TryFromDate(static_cast<int32_t>(year), static_cast<int32_t>(month), static_cast<int32_t>(day), result);
}

//! Integer.parseInt of text[start, end)
bool ParseInt(const string &text, idx_t start, idx_t end, int64_t &result) {
	if (start >= end) {
		return false;
	}
	bool negative = text[start] == '-';
	if (negative || text[start] == '+') {
		start++;
	}
	if (start >= end) {
		return false;
	}
	result = 0;
	for (; start < end; start++) {
		if (!StringUtil::CharacterIsDigit(text[start])) {
			return false;
		}
		result = result * 10 + (text[start] - '0');
		if (result > int64_t(NumericLimits<int32_t>::Maximum()) + (negative ? 1 : 0)) {
			return false;
		}
	}
	result = negative ? -result : result;
	return true;
}

struct DateFields {
	int64_t year, month, day;
};

//! The date of text[0, end) (Date.valueOf); the positions of its dashes are checked like Java's
bool ParseDatePart(const string &text, idx_t end, DateFields &date) {
	auto first = text.find('-');
	auto second = first == string::npos ? string::npos : text.find('-', first + 1);
	if (first != 4 || second == string::npos || second >= end || second - first < 2 || second - first > 3 ||
	    end - second < 2 || end - second > 3) {
		return false;
	}
	return ParseInt(text, 0, first, date.year) && ParseInt(text, first + 1, second, date.month) &&
	       ParseInt(text, second + 1, end, date.day) && date.month >= 1 && date.month <= 12 && date.day >= 1 &&
	       date.day <= 31;
}

//! LazyDate
bool ParseHiveDate(const char *data, idx_t size, date_t &result) {
	DateFields date;
	return size > 0 && ParseDatePart(string(data, size), size, date) &&
	       HybridDate(date.year, date.month, date.day, 0, result);
}

//! LazyTimestamp: Timestamp.valueOf
bool ParseHiveTimestamp(const char *data, idx_t size, timestamp_t &result) {
	string text(data, size);
	idx_t blanks = 0;
	while (blanks < text.size() && static_cast<unsigned char>(text[blanks]) <= ' ') {
		blanks++;
	}
	text.erase(0, blanks);
	while (!text.empty() && static_cast<unsigned char>(text.back()) <= ' ') {
		text.pop_back();
	}
	auto dash = text.find('-');
	dash = dash == string::npos ? dash : text.find('-', dash + 1);
	auto space = dash == string::npos ? dash : text.find(' ', dash + 1);
	DateFields fields;
	if (space == string::npos || !ParseDatePart(text, space, fields)) {
		return false;
	}
	auto first = text.find(':', space + 1);
	auto second = first == string::npos ? first : text.find(':', first + 1);
	if (second == string::npos || second + 1 >= text.size()) {
		return false;
	}
	auto period = text.find('.', second + 1);
	int64_t hours, minutes, seconds, nanos = 0;
	auto seconds_end = period == string::npos ? text.size() : period;
	if (!ParseInt(text, space + 1, first, hours) || !ParseInt(text, first + 1, second, minutes) ||
	    !ParseInt(text, second + 1, seconds_end, seconds)) {
		return false;
	}
	if (period != string::npos) {
		auto digits = text.size() - period - 1;
		if (digits == 0 || digits > 9 || !StringUtil::CharacterIsDigit(text[period + 1]) ||
		    !ParseInt(text, period + 1, text.size(), nanos)) {
			return false;
		}
		for (; digits < 9; digits++) {
			nanos *= 10;
		}
	}
	auto time = hours * 3600 + minutes * 60 + seconds;
	auto days = time / 86400 - (time % 86400 < 0 ? 1 : 0);
	date_t date;
	if (!HybridDate(fields.year, fields.month, fields.day, days, date)) {
		return false;
	}
	result = timestamp_t((int64_t(date.days) * 86400 + time - days * 86400) * 1000000 + nanos / 1000);
	return true;
}

//! LazyUtils.isNumberMaybe
bool IsNumberMaybe(const char *data, idx_t size) {
	switch (size) {
	case 0:
		return false;
	case 1:
		return StringUtil::CharacterIsDigit(data[0]);
	case 2:
		return StringUtil::CharacterIsDigit(data[0]) || StringUtil::CharacterIsDigit(data[1]);
	case 4:
		return data[0] != 'N';
	default:
		return true;
	}
}

//! LazyInteger.parseInt / LazyLong.parseLong: the fraction is checked and dropped
bool ParseHiveInteger(const char *data, idx_t size, int64_t min, int64_t max, int64_t &result) {
	if (!IsNumberMaybe(data, size)) {
		return false;
	}
	idx_t i = 0;
	bool negative = data[0] == '-';
	if (negative || data[0] == '+') {
		i++;
	}
	if (i == size) {
		return false;
	}
	hugeint_t value = 0;
	for (; i < size && data[i] != '.'; i++) {
		if (!StringUtil::CharacterIsDigit(data[i])) {
			return false;
		}
		value = value * hugeint_t(10) + hugeint_t(data[i] - '0');
		if (value > hugeint_t(NumericLimits<int64_t>::Maximum()) + hugeint_t(1)) {
			return false;
		}
	}
	for (i++; i < size; i++) {
		if (!StringUtil::CharacterIsDigit(data[i])) {
			return false;
		}
	}
	if (negative) {
		value = -value;
	}
	if (value < hugeint_t(min) || value > hugeint_t(max)) {
		return false;
	}
	result = Hugeint::Cast<int64_t>(value);
	return true;
}

//! LazyHiveDecimal: HiveDecimal.create(text), rounded half up to the column's scale. It takes no more than 38 digits
//! before the point (before the exponent moves it), no exponent beyond two digits and none after `.1`
bool ParseHiveDecimal(const char *data, idx_t size, uint8_t width, uint8_t scale, hugeint_t &result) {
	idx_t i = 0;
	bool negative = size > 0 && data[0] == '-';
	if (size > 0 && (negative || data[0] == '+')) {
		i++;
	}
	string digits;
	int64_t point = -1;
	bool any = false, whole = false;
	for (; i < size && (StringUtil::CharacterIsDigit(data[i]) || (data[i] == '.' && point < 0)); i++) {
		if (data[i] == '.') {
			point = NumericCast<int64_t>(digits.size());
			continue;
		}
		any = true;
		whole = whole || point < 0;
		if (data[i] != '0' || !digits.empty() || point >= 0) {
			digits += data[i];
		}
	}
	if (!any) {
		return false;
	}
	if (point < 0) {
		point = NumericCast<int64_t>(digits.size());
	}
	if (point > 38) {
		return false;
	}
	if (i < size) {
		if (!whole || (data[i] != 'e' && data[i] != 'E')) {
			return false;
		}
		int64_t exponent;
		if (!ParseInt(string(data + i + 1, size - i - 1), 0, size - i - 1, exponent) || exponent > 99 || exponent < -99) {
			return false;
		}
		point += exponent;
	}
	result = 0;
	// the digits before `cut` stay, the next one rounds
	auto cut = point + scale;
	for (int64_t k = 0; k < cut; k++) {
		auto digit = k < NumericCast<int64_t>(digits.size()) ? digits[idx_t(k)] - '0' : 0;
		if (result == hugeint_t(0) && k >= NumericCast<int64_t>(digits.size())) {
			break; // (zero with a large exponent)
		}
		result = result * hugeint_t(10) + hugeint_t(digit);
		if (result >= Hugeint::POWERS_OF_TEN[width]) {
			return false;
		}
	}
	if (cut >= 0 && cut < NumericCast<int64_t>(digits.size()) && digits[idx_t(cut)] >= '5') {
		result += hugeint_t(1);
	}
	if (result >= Hugeint::POWERS_OF_TEN[width]) {
		return false;
	}
	if (negative) {
		result = -result;
	}
	return true;
}

//! LazyBinary: Base64 (Commons Codec, also the URL-safe alphabet) if every byte could be of it, else the bytes
string DecodeHiveBinary(const string &text) {
	auto sextet = [](char c) {
		return c >= 'A' && c <= 'Z'   ? c - 'A'
		       : c >= 'a' && c <= 'z' ? c - 'a' + 26
		       : c >= '0' && c <= '9' ? c - '0' + 52
		       : c == '+' || c == '-' ? 62
		       : c == '/' || c == '_' ? 63
		                              : -1;
	};
	for (auto c : text) {
		if (sextet(c) < 0 && c != '=' && c != ' ' && c != '\t' && c != '\r' && c != '\n') {
			return text;
		}
	}
	string result;
	uint32_t bits = 0;
	int count = 0;
	for (auto c : text) {
		if (c == '=') {
			break;
		}
		auto value = sextet(c);
		if (value < 0) {
			continue;
		}
		bits = (bits << 6) | static_cast<uint32_t>(value);
		if (++count == 4) {
			result += static_cast<char>(bits >> 16);
			result += static_cast<char>(bits >> 8);
			result += static_cast<char>(bits);
			bits = 0;
			count = 0;
		}
	}
	if (count == 2) {
		result += static_cast<char>(bits >> 4);
	} else if (count == 3) {
		result += static_cast<char>(bits >> 10);
		result += static_cast<char>(bits >> 2);
	}
	return result.empty() ? text : result;
}

void AddText(Vector &target, idx_t row, const string &text) {
	auto valid = Utf8Proc::Analyze(text.data(), text.size()) != UnicodeType::INVALID;
	auto value = StringVector::AddString(target, valid ? text : SparkDecodeText(text, "UTF-8"));
	FlatVector::GetDataMutable<string_t>(target)[row] = value;
}

//! The values of LazySimpleSerDe (LazyStruct, LazyArray, LazyMap, the lazy primitives)
class LazyReader {
public:
	explicit LazyReader(const SparkOptionList &properties) : options(properties) {
	}

	//! The fields of a struct (or of the row): calls field(index, text, size), size < 0 where it is missing
	template <class FUNC>
	void Fields(const char *text, idx_t size, idx_t count, idx_t level, bool takes_rest, FUNC &&field) {
		auto separator = Separator(level);
		idx_t begin = 0, index = 0;
		for (idx_t i = 0; index < count;) {
			if (takes_rest && index + 1 == count) {
				i = size;
			}
			if (i >= size || static_cast<unsigned char>(text[i]) == separator) {
				i = MinValue(i, size);
				field(index++, text + begin, NumericCast<int64_t>(i - begin));
				if (i >= size) {
					break;
				}
				begin = ++i;
			} else {
				i += Step(text, i, size);
			}
		}
		for (; index < count; index++) {
			field(index, text, -1);
		}
	}

	void Value(const char *text, int64_t length, idx_t level, Vector &target, idx_t row) {
		if (length < 0 || IsNull(text, idx_t(length)) || !Parse(text, idx_t(length), level, target, row)) {
			FlatVector::SetNull(target, row, true);
		}
	}

	bool IsNull(const char *text, idx_t size) const {
		return size == options.null_text.size() && memcmp(text, options.null_text.data(), size) == 0;
	}

	const LazyOptions options;

private:
	unsigned char Separator(idx_t level) const {
		if (level >= LazyOptions::LEVELS) {
			throw InvalidInputException("Number of levels of nesting supported for LazySimpleSerde is 7. Unable to work with "
			                            "level %llu.",
			                            level);
		}
		return options.separators[level];
	}

	//! an escaped character does not separate
	idx_t Step(const char *text, idx_t i, idx_t size) const {
		return options.escaped && static_cast<unsigned char>(text[i]) == options.escape && i + 1 < size ? 2 : 1;
	}

	string Text(const char *text, idx_t size) const {
		if (!options.escaped) {
			return string(text, size);
		}
		string result;
		for (idx_t i = 0; i < size; i++) {
			if (static_cast<unsigned char>(text[i]) == options.escape && i + 1 < size) {
				i++;
				result += text[i] == 'r' ? '\r' : text[i] == 'n' ? '\n' : text[i];
			} else {
				result += text[i];
			}
		}
		return result;
	}

	template <class T>
	bool Integer(const char *text, idx_t size, Vector &target, idx_t row) {
		int64_t value;
		if (!ParseHiveInteger(text, size, NumericLimits<T>::Minimum(), NumericLimits<T>::Maximum(), value)) {
			return false;
		}
		FlatVector::GetDataMutable<T>(target)[row] = static_cast<T>(value);
		return true;
	}

	bool Parse(const char *text, idx_t size, idx_t level, Vector &target, idx_t row) {
		auto &type = target.GetType();
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			return Integer<int8_t>(text, size, target, row);
		case LogicalTypeId::SMALLINT:
			return Integer<int16_t>(text, size, target, row);
		case LogicalTypeId::INTEGER:
			return Integer<int32_t>(text, size, target, row);
		case LogicalTypeId::BIGINT:
			return Integer<int64_t>(text, size, target, row);
		case LogicalTypeId::FLOAT:
			return IsNumberMaybe(text, size) &&
			       SparkJavaParseFloat(text, size, FlatVector::GetDataMutable<float>(target)[row]);
		case LogicalTypeId::DOUBLE:
			return IsNumberMaybe(text, size) &&
			       SparkJavaParseDouble(text, size, FlatVector::GetDataMutable<double>(target)[row]);
		case LogicalTypeId::BOOLEAN: {
			bool yes = size == 4 && StringUtil::CIEquals(string(text, size), "true");
			FlatVector::GetDataMutable<bool>(target)[row] = yes;
			return yes || (size == 5 && StringUtil::CIEquals(string(text, size), "false"));
		}
		case LogicalTypeId::DECIMAL: {
			hugeint_t value;
			if (!ParseHiveDecimal(text, size, DecimalType::GetWidth(type), DecimalType::GetScale(type), value)) {
				return false;
			}
			switch (type.InternalType()) {
			case PhysicalType::INT16:
				FlatVector::GetDataMutable<int16_t>(target)[row] = Hugeint::Cast<int16_t>(value);
				break;
			case PhysicalType::INT32:
				FlatVector::GetDataMutable<int32_t>(target)[row] = Hugeint::Cast<int32_t>(value);
				break;
			case PhysicalType::INT64:
				FlatVector::GetDataMutable<int64_t>(target)[row] = Hugeint::Cast<int64_t>(value);
				break;
			default:
				FlatVector::GetDataMutable<hugeint_t>(target)[row] = value;
			}
			return true;
		}
		case LogicalTypeId::DATE:
			return ParseHiveDate(text, size, FlatVector::GetDataMutable<date_t>(target)[row]);
		case LogicalTypeId::TIMESTAMP:
			return ParseHiveTimestamp(text, size, FlatVector::GetDataMutable<timestamp_t>(target)[row]);
		case LogicalTypeId::VARCHAR:
			AddText(target, row, Text(text, size));
			return true;
		case LogicalTypeId::BLOB: {
			auto value = StringVector::AddStringOrBlob(target, DecodeHiveBinary(string(text, size)));
			FlatVector::GetDataMutable<string_t>(target)[row] = value;
			return true;
		}
		case LogicalTypeId::STRUCT: {
			auto &children = StructVector::GetEntries(target);
			Fields(text, size, children.size(), level, false, [&](idx_t i, const char *part, int64_t length) {
				Value(part, length, level + 1, children[i], row);
			});
			return true;
		}
		case LogicalTypeId::LIST:
			Array(text, size, level, target, row);
			return true;
		case LogicalTypeId::MAP:
			Map(text, size, level, target, row);
			return true;
		case LogicalTypeId::SQLNULL:
			return false;
		default:
			ThrowUnsupported("Hive text columns of the type " + type.ToString());
		}
	}

	void Array(const char *text, idx_t size, idx_t level, Vector &target, idx_t row) {
		auto separator = Separator(level);
		auto start = ListVector::GetListSize(target);
		auto count = start;
		idx_t begin = 0;
		for (idx_t i = 0; size > 0;) {
			if (i >= size || static_cast<unsigned char>(text[i]) == separator) {
				i = MinValue(i, size);
				ListVector::Reserve(target, count + 1);
				auto &child = ListVector::GetChildMutable(target);
				ListVector::SetListSize(target, count + 1);
				Value(text + begin, NumericCast<int64_t>(i - begin), level + 1, child, count);
				count++;
				if (i >= size) {
					break;
				}
				begin = ++i;
			} else {
				i += Step(text, i, size);
			}
		}
		FlatVector::GetDataMutable<list_entry_t>(target)[row] = {start, count - start};
	}

	void Map(const char *text, idx_t size, idx_t level, Vector &target, idx_t row) {
		auto separator = Separator(level);
		auto key_separator = Separator(level + 1);
		auto start = ListVector::GetListSize(target);
		auto count = start;
		idx_t begin = 0, key_end = DConstants::INVALID_INDEX;
		unordered_set<string> seen;
		for (idx_t i = 0; size > 0;) {
			if (i >= size || static_cast<unsigned char>(text[i]) == separator) {
				i = MinValue(i, size);
				auto end = key_end == DConstants::INVALID_INDEX ? i : key_end;
				ListVector::Reserve(target, count + 1);
				auto &children = StructVector::GetEntries(ListVector::GetChildMutable(target));
				ListVector::SetListSize(target, count + 1);
				Value(text + begin, NumericCast<int64_t>(end - begin), level + 2, children[0], count);
				// (an entry without a key is left out, the first of two entries with the same key counts)
				if (FlatVector::Validity(children[0]).RowIsValid(count) &&
				    seen.insert(children[0].GetValue(count).ToString()).second) {
					Value(text + end + 1, NumericCast<int64_t>(i) - NumericCast<int64_t>(end) - 1, level + 2, children[1], count);
					count++;
				} else {
					FlatVector::ValidityMutable(children[0]).SetValid(count);
				}
				ListVector::SetListSize(target, count);
				key_end = DConstants::INVALID_INDEX;
				if (i >= size) {
					break;
				}
				begin = ++i;
			} else {
				if (key_end == DConstants::INVALID_INDEX && static_cast<unsigned char>(text[i]) == key_separator) {
					key_end = i;
				}
				i += Step(text, i, size);
			}
		}
		FlatVector::GetDataMutable<list_entry_t>(target)[row] = {start, count - start};
	}
};

//! au.com.bytecode.opencsv.CSVParser 2.3, one line (a quote left open: that text is lost)
void ParseOpenCsv(const OpenCsvOptions &options, const char *line, idx_t size, vector<string> &tokens) {
	tokens.clear();
	if (size == 0) {
		return;
	}
	string text;
	bool quoted = false, in_field = false;
	idx_t character = 0; // (Java's position, as far as it matters: beyond the third character)
	auto next_is = [&](idx_t i, char c) { return (quoted || in_field) && i + 1 < size && line[i + 1] == c; };
	auto blank = [&]() {
		for (auto c : text) {
			if (static_cast<unsigned char>(c) > ' ') {
				return false;
			}
		}
		return true;
	};
	for (idx_t i = 0; i < size; i++, character++) {
		auto c = line[i];
		if ((c & 0xC0) == 0x80 && character > 0) {
			character--; // (the rest of a UTF-8 sequence)
		}
		if (c == options.escape) {
			if (next_is(i, options.quote) || next_is(i, options.escape)) {
				text += line[++i];
				character++;
			}
		} else if (c == options.quote) {
			if (next_is(i, options.quote)) {
				text += line[++i];
				character++;
			} else {
				if (character > 2 && line[i - 1] != options.separator && i + 1 < size && line[i + 1] != options.separator) {
					if (!text.empty() && blank()) {
						text.clear();
					} else {
						text += c;
					}
				}
				quoted = !quoted;
			}
			in_field = !in_field;
		} else if (c == options.separator && !quoted) {
			tokens.push_back(std::move(text));
			text.clear();
			in_field = false;
		} else {
			text += c;
			in_field = true;
		}
	}
	if (!quoted) {
		tokens.push_back(std::move(text));
	}
}

} // namespace

struct SparkHiveRowReader::Impl {
	unique_ptr<LazyReader> lazy;
	unique_ptr<OpenCsvOptions> csv;
	vector<LogicalType> types;
	//! the position of a column in the chunk, or invalid
	vector<idx_t> positions;
	vector<string> tokens;
};

SparkHiveRowReader::SparkHiveRowReader(const string &format, const SparkOptionList &options, vector<LogicalType> types,
                                       vector<idx_t> required)
    : impl(make_uniq<Impl>()) {
	if (format == "hivecsv") {
		impl->csv = make_uniq<OpenCsvOptions>(options);
	} else {
		impl->lazy = make_uniq<LazyReader>(options);
	}
	impl->positions.resize(types.size(), DConstants::INVALID_INDEX);
	for (idx_t i = 0; i < required.size(); i++) {
		impl->positions[required[i]] = i;
	}
	impl->types = std::move(types);
}

SparkHiveRowReader::~SparkHiveRowReader() = default;

void SparkHiveRowReader::Read(const char *line, idx_t size, DataChunk &values, idx_t row) {
	if (impl->lazy) {
		auto &lazy = *impl->lazy;
		lazy.Fields(line, size, impl->types.size(), 0, lazy.options.last_takes_rest,
		            [&](idx_t i, const char *text, int64_t length) {
			            if (impl->positions[i] != DConstants::INVALID_INDEX) {
				            lazy.Value(text, length, 1, values.data[impl->positions[i]], row);
			            }
		            });
		return;
	}
	ParseOpenCsv(*impl->csv, line, size, impl->tokens);
	for (idx_t i = 0; i < impl->positions.size(); i++) {
		if (impl->positions[i] == DConstants::INVALID_INDEX) {
			continue;
		}
		auto &target = values.data[impl->positions[i]];
		if (i < impl->tokens.size()) {
			AddText(target, row, impl->tokens[i]);
		} else {
			FlatVector::SetNull(target, row, true);
		}
	}
}

//===----------------------------------------------------------------------===//
// Writing
//===----------------------------------------------------------------------===//

namespace {

//! The text of a value whose SQL is `value` (LazySimpleSerDe.serialize), NULL never
string LazyValueSql(const LazyOptions &options, const string &value, const LogicalType &type, idx_t level) {
	auto separator = [&](idx_t at) {
		if (at >= LazyOptions::LEVELS) {
			throw BinderException("Number of levels of nesting supported for LazySimpleSerde is 7. Unable to work with level "
			                      "%llu.",
			                      at);
		}
		return SparkSqlString(string(1, static_cast<char>(options.separators[at])));
	};
	string text;
	auto main = string("\"system\".main.");
	auto name = "__e" + to_string(level);
	switch (type.id()) {
	case LogicalTypeId::SQLNULL:
		text = "CAST(NULL AS VARCHAR)";
		break;
	case LogicalTypeId::VARCHAR:
		text = "CAST(" + value + " AS VARCHAR)";
		if (options.escaped) {
			string special;
			for (auto c : options.separators) {
				special += static_cast<char>(c);
			}
			text = "\"system\".spark.hive_escape(" + text + ", " + SparkSqlString(string(1, static_cast<char>(options.escape))) +
			       ", " + SparkSqlString(special + (options.escape_crlf ? "\r\n" : "")) + ")";
		}
		break;
	case LogicalTypeId::BLOB:
		text = main + "to_base64(" + value + ")";
		break;
	case LogicalTypeId::DECIMAL:
		text = "CAST(" + value + " AS VARCHAR)";
		break;
	case LogicalTypeId::LIST:
		text = "CASE WHEN " + value + " IS NOT NULL THEN coalesce(" + main + "array_to_string(" + main + "list_transform(" +
		       value + ", lambda " + name + ": " + LazyValueSql(options, name, ListType::GetChildType(type), level + 1) + "), " +
		       separator(level) + "), '') END";
		break;
	case LogicalTypeId::MAP:
		text = "CASE WHEN " + value + " IS NOT NULL THEN coalesce(" + main + "array_to_string(" + main + "list_transform(" +
		       main + "map_entries(" + value + "), lambda " + name + ": " +
		       LazyValueSql(options, name + ".key", MapType::KeyType(type), level + 2) + " || " + separator(level + 1) + " || " +
		       LazyValueSql(options, name + ".value", MapType::ValueType(type), level + 2) + "), " + separator(level) +
		       "), '') END";
		break;
	case LogicalTypeId::STRUCT: {
		vector<string> fields;
		auto &children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			fields.push_back(LazyValueSql(options, main + "struct_extract_at(" + value + ", " + to_string(i + 1) + ")",
			                              children[i].second, level + 1));
		}
		text = "CASE WHEN " + value + " IS NOT NULL THEN " + StringUtil::Join(fields, " || " + separator(level) + " || ") +
		       " END";
		break;
	}
	default:
		text = "\"system\".spark.as_string(" + value + ")";
	}
	return "coalesce(" + text + ", " + SparkSqlString(options.null_text) + ")";
}

//! hive_escape(text, escape, special): `escape` before itself and before every character of `special`
void EscapeFunction(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t text, string_t escape, string_t special) {
		    string output;
		    auto mark = escape.GetData()[0];
		    for (idx_t i = 0; i < text.GetSize(); i++) {
			    auto c = text.GetData()[i];
			    if (c == mark || memchr(special.GetData(), c, special.GetSize())) {
				    output += mark;
				    c = c == '\r' ? 'r' : c == '\n' ? 'n' : c;
			    }
			    output += c;
		    }
		    return StringVector::AddString(result, output);
	    });
}

//! hive_csv_field(text, quote, escape): a field of CSVWriter
void CsvFieldFunction(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t text, string_t quote, string_t escape) {
		    auto mark = quote.GetData()[0];
		    string output(1, mark);
		    for (idx_t i = 0; i < text.GetSize(); i++) {
			    auto c = text.GetData()[i];
			    if (c == mark || c == escape.GetData()[0]) {
				    output += escape.GetData()[0];
			    }
			    output += c;
		    }
		    return StringVector::AddString(result, output + mark);
	    });
}

} // namespace

string SparkHiveLineSql(const string &format, const SparkOptionList &options, const vector<LogicalType> &types) {
	vector<string> fields;
	string separator;
	if (format == "hivecsv") {
		OpenCsvOptions csv(options);
		separator = string(1, csv.separator);
		for (idx_t i = 0; i < types.size(); i++) {
			if (types[i].id() != LogicalTypeId::VARCHAR) {
				throw BinderException("OpenCSVSerde writes only STRING columns (the column %llu is %s)", i + 1,
				                      SparkTypeSQL(types[i]));
			}
			fields.push_back("coalesce(\"system\".spark.hive_csv_field(CAST(c" + to_string(i) + " AS VARCHAR), " +
			                 SparkSqlString(string(1, csv.quote)) + ", " + SparkSqlString(string(1, csv.write_escape)) +
			                 "), '')");
		}
	} else {
		LazyOptions lazy(options);
		separator = string(1, static_cast<char>(lazy.separators[0]));
		for (idx_t i = 0; i < types.size(); i++) {
			fields.push_back(LazyValueSql(lazy, "c" + to_string(i), types[i], 1));
		}
	}
	return StringUtil::Join(fields, " || " + SparkSqlString(separator) + " || ");
}

void RegisterSparkHive(ExtensionLoader &loader) {
	vector<LogicalType> texts = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
	loader.RegisterFunction(ScalarFunction(Identifier("hive_escape"), texts, LogicalType::VARCHAR, EscapeFunction));
	loader.RegisterFunction(ScalarFunction(Identifier("hive_csv_field"), texts, LogicalType::VARCHAR, CsvFieldFunction));
}

} // namespace duckdb
