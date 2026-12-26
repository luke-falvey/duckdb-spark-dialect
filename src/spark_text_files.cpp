//===----------------------------------------------------------------------===//
// CSV, JSON, text and binary files: spark_read_records, the scan of Spark's record readers
// (CSVFileFormat / UnivocityParser, JsonFileFormat / JacksonParser, TextFileFormat, BinaryFileFormat)
//===----------------------------------------------------------------------===//
#include "spark_text_files.hpp"
#include "spark_catalog.hpp"
#include "spark_csv.hpp"
#include "spark_dialect.hpp"
#include "spark_hive.hpp"
#include "spark_json.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/partition_info.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "utf8proc_wrapper.hpp"
#include <algorithm>
#include <atomic>

namespace duckdb {

namespace {

using OptionList = vector<pair<string, string>>;

[[noreturn]] void ThrowUnsupported(const string &what) {
	throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: %s.", what);
}

string TextOption(const OptionList &options, const string &key) {
	auto value = SparkCsvOptions::Find(options, key);
	return value ? *value : string();
}

//! The options of all record formats
struct RecordOptions {
	RecordOptions(ClientContext &context, const string &format, const OptionList &options) {
		csv = format == "csv";
		json = format == "json";
		if (SparkIsHiveText(format)) {
			return; // (SerDe properties)
		}
		auto separator = SparkCsvOptions::Find(options, "linesep");
		if (separator && separator->empty()) {
			throw InvalidInputException("requirement failed: 'lineSep' cannot be an empty string.");
		}
		line_separator = separator ? *separator : string();
		whole = format == "text" ? SparkBooleanOption(options, "wholetext", false)
		                         : (csv || json) && SparkBooleanOption(options, "multiline", false);
		if (!csv && !json) {
			return;
		}
		encoding = TextOption(options, "encoding");
		if (encoding.empty()) {
			encoding = TextOption(options, "charset");
		}
		encoding = StringUtil::Upper(encoding);
		if (encoding == "UTF-8" || encoding == "UTF8") {
			encoding.clear();
		}
		if (!encoding.empty()) {
			SparkDecodeText(string(), encoding);
			bool wide = StringUtil::StartsWith(encoding, "UTF");
			if (json && !whole && (encoding == "UTF-16" || encoding == "UTF-32")) {
				throw InvalidInputException("requirement failed: The %s encoding must not be included in the denyList when "
				                            "multiLine is disabled: denylist: UTF-16, UTF-32",
				                            encoding);
			}
			if (json && !whole && line_separator.empty()) {
				throw InvalidInputException("requirement failed: The lineSep option must be specified for the %s encoding",
				                            encoding);
			}
			if (csv && !whole && wide) {
				ThrowUnsupported("CSV files in " + encoding + " without multiLine");
			}
		}
		corrupt_name = TextOption(options, "columnnameofcorruptrecord");
		if (!SparkCsvOptions::Find(options, "columnnameofcorruptrecord")) {
			corrupt_name = SparkConfGet(context, "spark.sql.columnNameOfCorruptRecord");
		}
		mode = StringUtil::Upper(TextOption(options, "mode"));
		if (mode != "DROPMALFORMED" && mode != "FAILFAST") {
			mode = "PERMISSIVE";
		}
	}

	bool csv, json;
	//! wholetext / multiLine: a file is not split into lines
	bool whole = false;
	string line_separator, encoding, corrupt_name, mode;
};

bool IsBlank(const string_t &line) {
	auto data = line.GetData();
	for (idx_t i = 0; i < line.GetSize(); i++) {
		if ((unsigned char)data[i] > 0x20) {
			return false;
		}
	}
	return true;
}

//! Hadoop reads a file through the codec of its extension
void CheckCodec(const string &file) {
	for (auto codec : {".bz2", ".deflate", ".lz4", ".snappy", ".zst"}) {
		if (StringUtil::EndsWith(file, codec)) {
			ThrowUnsupported("reading " + string(codec) + " files");
		}
	}
}

unique_ptr<FileHandle> OpenRecordFile(FileSystem &fs, const string &file) {
	CheckCodec(file);
	auto flags = FileFlags::FILE_FLAGS_READ;
	flags.SetCompression(StringUtil::EndsWith(file, ".gz") ? FileCompressionType::GZIP : FileCompressionType::UNCOMPRESSED);
	return fs.OpenFile(file, flags);
}

//! The lines of a file as Hadoop's LineRecordReader splits them
class RecordFile {
public:
	RecordFile(ClientContext &context, const string &file, const RecordOptions &options)
	    : options(options), handle(OpenRecordFile(FileSystem::GetFileSystem(context), file)) {
	}

	//! The whole text, decoded. `strip`: without a UTF-8 byte order mark
	const string &Whole(bool strip) {
		while (Fill()) {
		}
		if (strip) {
			SkipMark();
			buffer.erase(0, position);
			position = 0;
		}
		if (!options.encoding.empty()) {
			buffer = SparkDecodeText(buffer, options.encoding);
		} else if (options.json && buffer.size() >= 2) {
			// (Jackson detects UTF-16 and UTF-32 by the mark or the first characters)
			auto mark = [&](const char *bytes, idx_t size) { return buffer.compare(0, size, bytes, size) == 0; };
			auto zeros = [&](idx_t i) { return i < buffer.size() && buffer[i] == 0; };
			string charset = mark("\xFF\xFE\0\0", 4) || (zeros(1) && zeros(2) && zeros(3))   ? "UTF-32LE"
			                 : mark("\0\0\xFE\xFF", 4) || (zeros(0) && zeros(1) && zeros(2)) ? "UTF-32BE"
			                 : mark("\xFF\xFE", 2) || zeros(1)                              ? "UTF-16LE"
			                 : mark("\xFE\xFF", 2) || zeros(0)                              ? "UTF-16BE"
			                                                                             : "";
			if (!charset.empty()) {
				buffer = SparkDecodeText(buffer, charset);
				SkipMark();
				buffer.erase(0, position);
				position = 0;
			}
		}
		return buffer;
	}

	//! The next line. It stays valid until the next call
	bool Next(string_t &line) {
		if (!options.encoding.empty() && StringUtil::StartsWith(options.encoding, "UTF") && !started) {
			started = true;
			Whole(true);
		}
		if (!started) {
			started = true;
			Fill();
			SkipMark();
		}
		while (true) {
			idx_t length, separator;
			if (Find(length, separator)) {
				line = Line(position, length);
				position += length + separator;
				scanned = position;
				return true;
			}
			if (ended) {
				if (position >= buffer.size()) {
					return false;
				}
				line = Line(position, buffer.size() - position);
				position = scanned = buffer.size();
				return true;
			}
			Fill();
		}
	}

private:
	static constexpr idx_t BLOCK = 1 << 20;

	const RecordOptions &options;
	unique_ptr<FileHandle> handle;
	string buffer, decoded;
	idx_t position = 0, scanned = 0;
	bool ended = false, started = false;

	string_t Line(idx_t start, idx_t length) {
		if (!options.encoding.empty() && !StringUtil::StartsWith(options.encoding, "UTF")) {
			decoded = SparkDecodeText(buffer.substr(start, length), options.encoding);
			return string_t(decoded.data(), NumericCast<uint32_t>(decoded.size()));
		}
		return string_t(buffer.data() + start, NumericCast<uint32_t>(length));
	}

	void SkipMark() {
		if (position == 0 && buffer.size() >= 3 && memcmp(buffer.data(), "\xEF\xBB\xBF", 3) == 0) {
			position = scanned = 3;
		}
	}

	//! One more block after the unread text; false at the end of the file
	bool Fill() {
		if (ended) {
			return false;
		}
		if (position > 0) {
			buffer.erase(0, position);
			scanned -= position;
			position = 0;
		}
		auto size = buffer.size();
		buffer.resize(size + BLOCK);
		auto read = handle->Read(&buffer[size], BLOCK);
		buffer.resize(size + NumericCast<idx_t>(MaxValue<int64_t>(read, 0)));
		ended = read <= 0;
		return !ended;
	}

	bool Find(idx_t &length, idx_t &separator) {
		auto data = buffer.data() + scanned;
		auto size = buffer.size() - scanned;
		if (!options.line_separator.empty()) {
			auto found = buffer.find(options.line_separator, scanned);
			if (found == string::npos) {
				scanned = MaxValue(position, buffer.size() - MinValue(buffer.size(), options.line_separator.size() - 1));
				return false;
			}
			length = found - position;
			separator = options.line_separator.size();
			return true;
		}
		auto line_feed = static_cast<const char *>(memchr(data, '\n', size));
		auto carriage = static_cast<const char *>(memchr(data, '\r', line_feed ? idx_t(line_feed - data) : size));
		if (carriage) {
			if (carriage + 1 == buffer.data() + buffer.size() && !ended) {
				scanned = idx_t(carriage - buffer.data());
				return false;
			}
			length = idx_t(carriage - buffer.data()) - position;
			separator = carriage + 1 < buffer.data() + buffer.size() && carriage[1] == '\n' ? 2 : 1;
			return true;
		}
		if (line_feed) {
			length = idx_t(line_feed - buffer.data()) - position;
			separator = 1;
			return true;
		}
		scanned = buffer.size();
		return false;
	}
};

//! Invalid UTF-8 as Java decodes it (U+FFFD)
string_t ValidText(const string_t &text, string &storage) {
	if (Utf8Proc::Analyze(text.GetData(), text.GetSize()) != UnicodeType::INVALID) {
		return text;
	}
	storage = SparkDecodeText(text.GetString(), "UTF-8");
	return string_t(storage.data(), NumericCast<uint32_t>(storage.size()));
}

struct RecordScanData : public TableFunctionData {
	string format;
	vector<string> files;
	OptionList option_list;
	//! the data columns
	vector<string> names;
	vector<LogicalType> types;
	//! the partition columns read from the files' directories
	vector<string> partitions;
	idx_t corrupt = DConstants::INVALID_INDEX;
	bool pruning = true;
	unique_ptr<RecordOptions> options;
	unique_ptr<SparkCsvOptions> csv;
	//! Spark raises this when the query runs (the options and schema of a view or table are not checked before)
	string error;

	unique_ptr<FunctionData> Copy() const override {
		auto result = make_uniq<RecordScanData>();
		result->format = format;
		result->files = files;
		result->option_list = option_list;
		result->names = names;
		result->types = types;
		result->partitions = partitions;
		result->corrupt = corrupt;
		result->pruning = pruning;
		result->error = error;
		if (options) {
			result->options = make_uniq<RecordOptions>(*options);
		}
		if (csv) {
			result->csv = make_uniq<SparkCsvOptions>(*csv);
		}
		return std::move(result);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<RecordScanData>();
		return format == other.format && files == other.files && option_list == other.option_list && names == other.names &&
		       types == other.types && partitions == other.partitions;
	}
};

unique_ptr<FunctionData> RecordScanBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<RecordScanData>();
	auto texts = [&](idx_t i) {
		vector<string> values;
		for (auto &value : ListValue::GetChildren(input.inputs[i])) {
			values.push_back(value.GetValue<string>());
		}
		return values;
	};
	result->format = input.inputs[0].GetValue<string>();
	result->files = texts(1);
	result->option_list = SparkMetaPairs(input.inputs[2].GetValue<string>());
	result->names = texts(3);
	if (input.inputs[4].type().id() == LogicalTypeId::STRUCT) {
		for (auto &column : StructType::GetChildTypes(input.inputs[4].type())) {
			result->types.push_back(column.second);
		}
	}
	result->partitions = texts(5);
	try {
		result->options = make_uniq<RecordOptions>(context, result->format, result->option_list);
		if (result->options->csv) {
			result->csv = make_uniq<SparkCsvOptions>(result->option_list);
			result->pruning =
			    !result->csv->multi_line &&
			    SparkBooleanOption(result->option_list, "columnpruning",
			                       SparkConfBool(context, "spark.sql.csv.parser.columnPruning.enabled"));
		}
	} catch (InvalidInputException &e) {
		result->error = ErrorData(e).RawMessage();
	}
	if (result->error.empty() && (result->options->csv || result->options->json)) {
		for (idx_t i = 0; i < result->names.size(); i++) {
			if (result->names[i] != result->options->corrupt_name) {
				continue;
			}
			if (result->types[i].id() != LogicalTypeId::VARCHAR) {
				result->error = "[_LEGACY_ERROR_TEMP_1097] The field for corrupt records must be string type and nullable.";
			}
			result->corrupt = i;
		}
	}
	if (result->format == "text" && result->types.size() > 1) {
		result->error = "[INTERNAL_ERROR] assertion failed: Text data source only produces a single data column named "
		                "\"value\".";
	}
	for (idx_t i = 0; i < result->types.size(); i++) {
		names.emplace_back("c" + to_string(i));
		return_types.push_back(result->types[i]);
	}
	for (idx_t i = 0; i < result->partitions.size(); i++) {
		names.emplace_back("p" + to_string(i));
		return_types.push_back(LogicalType::VARCHAR);
	}
	if (names.empty()) {
		names.emplace_back("none");
		return_types.push_back(LogicalType::BOOLEAN);
	}
	return std::move(result);
}

struct RecordScanGlobal : public GlobalTableFunctionState {
	atomic<idx_t> next_file {0};
	idx_t file_count = 0;
	vector<column_t> columns;
	//! the data columns the query reads, without the corrupt record column
	vector<idx_t> required;
	bool corrupt = false;

	idx_t MaxThreads() const override {
		return MaxValue<idx_t>(file_count, 1);
	}
};

unique_ptr<GlobalTableFunctionState> RecordScanInit(ClientContext &, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<RecordScanData>();
	if (!data.error.empty()) {
		if (StringUtil::StartsWith(data.error, "[INTERNAL_ERROR]")) {
			throw BinderException(data.error); // (Spark's, not DuckDB's: the database stays usable)
		}
		throw InvalidInputException(data.error);
	}
	auto result = make_uniq<RecordScanGlobal>();
	result->file_count = data.files.size();
	result->columns = input.column_ids;
	for (idx_t i = 0; i < data.types.size(); i++) {
		if (std::find(input.column_ids.begin(), input.column_ids.end(), i) == input.column_ids.end()) {
			continue;
		}
		if (i == data.corrupt) {
			result->corrupt = true;
		} else {
			result->required.push_back(i);
		}
	}
	if (data.options->json && result->corrupt && result->required.empty()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1285] Since Spark 2.3, the queries from raw "
		                      "JSON/CSV files are disallowed when the referenced columns only include the internal corrupt "
		                      "record column (named _corrupt_record by default).");
	}
	return std::move(result);
}

//! The records of one file, as chunks: `values` holds the required columns, `corrupt` the text of bad records
class RecordReader {
public:
	RecordReader(ClientContext &context, const RecordScanData &data, const RecordScanGlobal &scan)
	    : context(context), data(data), scan(scan), corrupt(LogicalType::VARCHAR) {
	}
	virtual ~RecordReader() = default;
	virtual void Open(const string &file) = 0;
	//! The next rows; false at the end of the file. (0 rows can be followed by more)
	virtual bool Read(idx_t &count) = 0;

	ClientContext &context;
	const RecordScanData &data;
	const RecordScanGlobal &scan;
	DataChunk values;
	Vector corrupt;

protected:
	[[noreturn]] static void ThrowMalformed(const string &record) {
		throw InvalidInputException(
		    "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record parsing: %s.\nParse "
		    "Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'.",
		    record);
	}
};

class CsvReader : public RecordReader {
public:
	CsvReader(ClientContext &context, const RecordScanData &data, const RecordScanGlobal &scan)
	    : RecordReader(context, data, scan), options(*data.csv), parser(options), executor(context) {
		vector<LogicalType> texts, types;
		for (auto column : scan.required) {
			auto &type = data.types[column];
			auto text = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, texts.size());
			converters.push_back(SparkCsvConvert(context, std::move(text), type,
			                                     type.id() == LogicalTypeId::TIMESTAMP && type.HasAlias(), options));
			texts.push_back(LogicalType::VARCHAR);
			types.push_back(type);
		}
		for (auto &converter : converters) {
			executor.AddExpression(*converter);
		}
		if (!texts.empty()) {
			tokens.Initialize(Allocator::Get(context), texts);
			values.Initialize(Allocator::Get(context), types);
		}
		data_columns = data.types.size() - (data.corrupt == DConstants::INVALID_INDEX ? 0 : 1);
		pruned = data.pruning && scan.required.size() < data_columns;
		for (auto column : scan.required) {
			positions.push_back(column > data.corrupt ? column - 1 : column);
		}
		Utf8Proc::CodepointToUtf8(NumericCast<int>(options.comment), comment_size, comment);
	}

	void Open(const string &file) override {
		source = make_uniq<RecordFile>(context, file, *data.options);
		if (options.multi_line) {
			whole = source->Whole(true);
			whole = ValidText(string_t(whole.data(), NumericCast<uint32_t>(whole.size())), storage).GetString();
			parser.Begin(whole.data(), whole.size());
			string_t text;
			if (options.header && parser.Next(record, text)) {
				CheckHeader(file);
			}
			return;
		}
		string_t line;
		while (options.header && source->Next(line)) {
			if (Skipped(line)) {
				continue;
			}
			if (!options.enforce_schema && parser.ParseLine(line.GetData(), line.GetSize(), record)) {
				CheckHeader(file);
			}
			break;
		}
	}

	bool Read(idx_t &count) override {
		count = 0;
		bool more = true;
		if (!scan.required.empty()) {
			tokens.Reset();
			values.Reset();
		}
		bool keep_text = scan.corrupt || data.options->mode == "FAILFAST";
		corrupt.Initialize();
		auto texts = FlatVector::GetDataMutable<string_t>(corrupt);
		auto null_value = string_t(options.null_value);
		bool any_bad = false;
		string_t line;
		while (count < STANDARD_VECTOR_SIZE) {
			bool has_record;
			if (options.multi_line) {
				more = has_record = parser.Next(record, line);
			} else {
				more = source->Next(line);
				if (more && Skipped(line)) {
					continue;
				}
				if (more && pruned && scan.required.empty()) {
					// (a record of no columns: the line is not even parsed)
					bad[count] = false;
					FlatVector::ValidityMutable(corrupt).SetInvalid(count);
					count++;
					continue;
				}
				if (more) {
					line = ValidText(line, storage);
					has_record = parser.ParseLine(line.GetData(), line.GetSize(), record);
				}
			}
			if (!more) {
				break;
			}
			bad[count] = !has_record || (!pruned && record.values.size() != data_columns);
			any_bad = any_bad || bad[count];
			for (idx_t i = 0; i < positions.size(); i++) {
				auto &column = tokens.data[i];
				if (!has_record || positions[i] >= record.values.size() || record.values[positions[i]] == null_value) {
					FlatVector::ValidityMutable(column).SetInvalid(count);
				} else {
					FlatVector::GetDataMutable<string_t>(column)[count] =
					    StringVector::AddString(column, record.values[positions[i]]);
				}
			}
			if (keep_text) {
				texts[count] = StringVector::AddString(corrupt, line);
			}
			count++;
		}
		if (count == 0) {
			return more;
		}
		if (!positions.empty()) {
			tokens.SetCardinality(count);
			values.SetCardinality(count);
			executor.Execute(tokens, values);
			for (idx_t i = 0; i < positions.size(); i++) {
				auto &tokens_valid = FlatVector::Validity(tokens.data[i]);
				UnifiedVectorFormat converted;
				values.data[i].ToUnifiedFormat(count, converted);
				if (converted.validity.CannotHaveNull()) {
					continue;
				}
				for (idx_t row = 0; row < count; row++) {
					if (tokens_valid.RowIsValid(row) && !converted.validity.RowIsValid(converted.sel->get_index(row))) {
						bad[row] = any_bad = true;
					}
				}
			}
		}
		Finish(count, any_bad);
		return more;
	}

private:
	void Finish(idx_t &count, bool any_bad) {
		if (any_bad && data.options->mode == "FAILFAST") {
			for (idx_t row = 0; row < count; row++) {
				if (bad[row]) {
					ThrowMalformed(FlatVector::GetData<string_t>(corrupt)[row].GetString());
				}
			}
		}
		if (any_bad && data.options->mode == "DROPMALFORMED") {
			SelectionVector good(count);
			idx_t kept = 0;
			for (idx_t row = 0; row < count; row++) {
				if (!bad[row]) {
					good.set_index(kept++, row);
				}
			}
			if (!positions.empty()) {
				values.Slice(good, kept);
			}
			corrupt.SetVectorType(VectorType::CONSTANT_VECTOR);
			ConstantVector::SetNull(corrupt, count_t(kept));
			count = kept;
			return;
		}
		for (idx_t row = 0; row < count; row++) {
			if (!bad[row]) {
				FlatVector::ValidityMutable(corrupt).SetInvalid(row);
			}
		}
	}

	bool Skipped(const string_t &line) const {
		return IsBlank(line) || (options.comments && line.GetSize() >= idx_t(comment_size) &&
		                         memcmp(line.GetData(), comment, idx_t(comment_size)) == 0);
	}

	//! CSVHeaderChecker, with enforceSchema = false
	void CheckHeader(const string &file) {
		if (options.enforce_schema) {
			return;
		}
		vector<string> header, schema;
		bool selected = data.pruning && positions.size() < data_columns;
		if (selected) {
			for (auto position : positions) {
				header.push_back(position < record.values.size() ? record.values[position].GetString() : "null");
			}
		} else {
			for (auto &value : record.values) {
				header.push_back(value.GetString());
			}
		}
		for (idx_t i = 0; i < data.names.size(); i++) {
			if (i != data.corrupt &&
			    (!data.pruning || std::find(scan.required.begin(), scan.required.end(), i) != scan.required.end())) {
				schema.push_back(data.names[i]);
			}
		}
		if (header.size() != schema.size()) {
			throw InvalidInputException("Number of column in CSV header is not equal to number of fields in the schema:\n "
			                            "Header length: %llu, schema size: %llu\nCSV file: file://%s",
			                            (unsigned long long)header.size(), (unsigned long long)schema.size(), file);
		}
		bool case_sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
		for (idx_t i = 0; i < header.size(); i++) {
			if (case_sensitive ? header[i] != schema[i] : !StringUtil::CIEquals(header[i], schema[i])) {
				throw InvalidInputException("CSV header does not conform to the schema.\n Header: %s\n Schema: %s\nExpected: "
				                            "%s but found: %s\nCSV file: file://%s",
				                            StringUtil::Join(header, ", "), StringUtil::Join(schema, ", "), schema[i],
				                            header[i], file);
			}
		}
	}

	const SparkCsvOptions &options;
	SparkCsvParser parser;
	SparkCsvRecord record;
	unique_ptr<RecordFile> source;
	string whole, storage;
	vector<unique_ptr<Expression>> converters;
	ExpressionExecutor executor;
	DataChunk tokens;
	idx_t data_columns;
	bool pruned;
	//! the required columns' positions in a record
	vector<idx_t> positions;
	bool bad[STANDARD_VECTOR_SIZE];
	char comment[8];
	int comment_size = 0;
};

class JsonRecordReader : public RecordReader {
public:
	JsonRecordReader(ClientContext &context, const RecordScanData &data, const RecordScanGlobal &scan)
	    : RecordReader(context, data, scan), syntax(data.option_list), executor(context) {
		auto &options = *data.options;
		child_list_t<LogicalType> fields;
		vector<LogicalType> types;
		for (auto column : scan.required) {
			fields.emplace_back(Identifier(data.names[column]), data.types[column]);
			types.push_back(data.types[column]);
		}
		// (the parser's own column for bad records)
		string corrupt_name = options.corrupt_name.empty() ? "_corrupt_record" : options.corrupt_name;
		while (std::find(data.names.begin(), data.names.end(), corrupt_name) != data.names.end()) {
			corrupt_name += "_";
		}
		fields.emplace_back(Identifier(corrupt_name), LogicalType::VARCHAR);
		vector<Value> keys, texts;
		for (auto &option : data.option_list) {
			auto key = StringUtil::Lower(option.first);
			if (key == "columnnameofcorruptrecord" || key == "path" || (key == "mode" && options.mode != "FAILFAST")) {
				continue;
			}
			if (key == "timezone" && option.second != SparkConfGet(context, "spark.sql.session.timeZone")) {
				ThrowUnsupported("JSON files in a timeZone (" + option.second + ") other than the session's");
			}
			keys.emplace_back(option.first);
			texts.emplace_back(option.second);
		}
		keys.emplace_back("columnNameOfCorruptRecord");
		texts.emplace_back(corrupt_name);
		vector<unique_ptr<Expression>> args;
		args.push_back(make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 0));
		args.push_back(make_uniq<BoundConstantExpression>(Value(SparkSchemaDDL(fields))));
		args.push_back(make_uniq<BoundConstantExpression>(
		    Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, std::move(keys), std::move(texts))));
		FunctionBinder binder(context);
		expression = binder.BindScalarFunction(Identifier("spark"), Identifier("from_json"), std::move(args));
		executor.AddExpression(*expression);
		input.Initialize(Allocator::Get(context), {LogicalType::VARCHAR});
		if (!types.empty()) {
			values.InitializeEmpty(types);
		}
	}

	void Open(const string &file) override {
		source = make_uniq<RecordFile>(context, file, *data.options);
		finished = false;
		results.clear();
		result = 0;
	}

	bool Read(idx_t &count) override {
		count = 0;
		if (result >= results.size()) {
			if (finished) {
				return false;
			}
			NextRecords();
			return true;
		}
		auto &chunk = *results[result];
		auto &struct_vector = chunk.data[0];
		struct_vector.Flatten();
		auto &children = StructVector::GetEntries(struct_vector);
		auto first = result * STANDARD_VECTOR_SIZE;
		auto size = chunk.size();
		result++;
		corrupt.Initialize();
		SelectionVector good(size);
		auto texts = FlatVector::GetDataMutable<string_t>(corrupt);
		for (idx_t row = 0; row < size; row++) {
			auto &record = records[document_record[first + row]];
			if (record.bad && data.options->mode == "DROPMALFORMED") {
				continue;
			}
			if (record.bad && scan.corrupt) {
				texts[count] = StringVector::AddString(corrupt, record.text);
			} else {
				FlatVector::ValidityMutable(corrupt).SetInvalid(count);
			}
			good.set_index(count++, row);
		}
		for (idx_t i = 0; i < scan.required.size(); i++) {
			if (count < size) {
				values.data[i].Slice(children[i], good, count);
			} else {
				values.data[i].Reference(children[i]);
			}
		}
		return true;
	}

private:
	struct Record {
		string text;
		bool bad;
	};

	void AddRecord(const string_t &line) {
		auto text = line.GetData();
		auto size = line.GetSize();
		idx_t start = 0;
		while (start < size && strchr(" \t\r\n", text[start]) && text[start]) {
			start++;
		}
		if (start >= size) {
			return;
		}
		if (Utf8Proc::Analyze(text, size) == UnicodeType::INVALID) {
			records.push_back({SparkDecodeText(string(text, size), "UTF-8"), true});
			AddDocument("{");
			return;
		}
		records.push_back({string(text, size), false});
		if (size - start >= 4 && memcmp(text + start, "null", 4) == 0) {
			// (a root null is no row: rootConverterReturnNullError)
			records.back().bad = true;
		}
		if (text[start] != '[') {
			AddDocument(string_t(text, NumericCast<uint32_t>(size)));
			return;
		}
		elements.clear();
		if (!SparkJsonElements(text, size, syntax, elements)) {
			records.back().bad = true;
			AddDocument("{");
			return;
		}
		for (auto &element : elements) {
			AddDocument(element);
		}
	}

	void AddDocument(const string_t &text) {
		if (document_record.size() % STANDARD_VECTOR_SIZE == 0) {
			documents.push_back(make_uniq<DataChunk>());
			documents.back()->Initialize(Allocator::Get(context), {LogicalType::VARCHAR});
		}
		auto &chunk = *documents.back();
		auto row = document_record.size() % STANDARD_VECTOR_SIZE;
		FlatVector::GetDataMutable<string_t>(chunk.data[0])[row] = StringVector::AddString(chunk.data[0], text);
		chunk.SetCardinality(row + 1);
		document_record.push_back(records.size() - 1);
	}

	//! The next lines (or the whole file), parsed
	void NextRecords() {
		records.clear();
		documents.clear();
		document_record.clear();
		results.clear();
		result = 0;
		if (data.options->whole) {
			auto &text = source->Whole(true);
			AddRecord(string_t(text.data(), NumericCast<uint32_t>(text.size())));
			finished = true;
		} else {
			string_t line;
			while (document_record.size() < STANDARD_VECTOR_SIZE) {
				if (!source->Next(line)) {
					finished = true;
					break;
				}
				AddRecord(line);
			}
		}
		for (auto &document : documents) {
			auto chunk = make_uniq<DataChunk>();
			chunk->Initialize(Allocator::Get(context), {expression->GetReturnType()});
			chunk->SetCardinality(document->size());
			executor.Execute(*document, *chunk);
			chunk->data[0].Flatten();
			auto &flags = *StructVector::GetEntries(chunk->data[0]).rbegin();
			UnifiedVectorFormat format;
			GetVector(flags).ToUnifiedFormat(document->size(), format);
			auto first = results.size() * STANDARD_VECTOR_SIZE;
			for (idx_t row = 0; row < document->size(); row++) {
				if (format.validity.RowIsValid(format.sel->get_index(row))) {
					records[document_record[first + row]].bad = true;
				}
			}
			results.push_back(std::move(chunk));
		}
	}

	static Vector &GetVector(Vector &vector) {
		return vector;
	}
	static Vector &GetVector(unique_ptr<Vector> &vector) {
		return *vector;
	}

	SparkJsonSyntax syntax;
	unique_ptr<RecordFile> source;
	unique_ptr<Expression> expression;
	ExpressionExecutor executor;
	DataChunk input;
	bool finished = true;
	vector<Record> records;
	vector<string_t> elements;
	vector<unique_ptr<DataChunk>> documents, results;
	//! the record of each document
	vector<idx_t> document_record;
	idx_t result = 0;
};

class TextReader : public RecordReader {
public:
	TextReader(ClientContext &context, const RecordScanData &data, const RecordScanGlobal &scan)
	    : RecordReader(context, data, scan) {
		if (!scan.required.empty()) {
			values.Initialize(Allocator::Get(context), {LogicalType::VARCHAR});
		}
	}

	void Open(const string &file) override {
		source = make_uniq<RecordFile>(context, file, *data.options);
		finished = false;
	}

	bool Read(idx_t &count) override {
		count = 0;
		if (finished) {
			return false;
		}
		if (!scan.required.empty()) {
			values.Reset();
		}
		string_t line;
		while (count < STANDARD_VECTOR_SIZE) {
			if (data.options->whole) {
				auto &text = source->Whole(false);
				finished = true;
				if (text.empty()) {
					return false;
				}
				line = string_t(text.data(), NumericCast<uint32_t>(text.size()));
			} else if (!source->Next(line)) {
				finished = true;
				break;
			}
			if (!scan.required.empty()) {
				auto &column = values.data[0];
				FlatVector::GetDataMutable<string_t>(column)[count] =
				    StringVector::AddString(column, ValidText(line, storage));
			}
			count++;
			if (finished) {
				break;
			}
		}
		return true;
	}

private:
	unique_ptr<RecordFile> source;
	string storage;
	bool finished = true;
};

//! The lines of a Hive text table through its SerDe (spark_hive.cpp)
class HiveReader : public RecordReader {
public:
	HiveReader(ClientContext &context, const RecordScanData &data, const RecordScanGlobal &scan)
	    : RecordReader(context, data, scan), reader(data.format, data.option_list, data.types, scan.required) {
		vector<LogicalType> types;
		for (auto column : scan.required) {
			types.push_back(data.types[column]);
		}
		if (!types.empty()) {
			values.Initialize(Allocator::Get(context), types);
		}
	}

	void Open(const string &file) override {
		source = make_uniq<RecordFile>(context, file, *data.options);
	}

	bool Read(idx_t &count) override {
		count = 0;
		if (!scan.required.empty()) {
			values.Reset();
		}
		string_t line;
		while (count < STANDARD_VECTOR_SIZE) {
			if (!source->Next(line)) {
				return false;
			}
			if (!scan.required.empty()) {
				reader.Read(line.GetData(), line.GetSize(), values, count);
			}
			count++;
		}
		return true;
	}

private:
	SparkHiveRowReader reader;
	unique_ptr<RecordFile> source;
};

class BinaryReader : public RecordReader {
public:
	BinaryReader(ClientContext &context, const RecordScanData &data, const RecordScanGlobal &scan)
	    : RecordReader(context, data, scan) {
		vector<LogicalType> types;
		for (auto column : scan.required) {
			types.push_back(data.types[column]);
		}
		if (!types.empty()) {
			values.Initialize(Allocator::Get(context), types);
		}
	}

	void Open(const string &file) override {
		path = file;
	}

	bool Read(idx_t &count) override {
		auto &fs = FileSystem::GetFileSystem(context);
		auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
		auto size = handle->GetFileSize();
		if (size == 0) {
			count = 0; // (PartitioningAwareFileIndex.listFiles leaves empty files out)
			return false;
		}
		if (!scan.required.empty()) {
			values.Reset();
		}
		for (idx_t i = 0; i < scan.required.size(); i++) {
			auto &column = values.data[i];
			switch (scan.required[i]) {
			case 0:
				FlatVector::GetDataMutable<string_t>(column)[0] = StringVector::AddString(column, "file:" + path);
				break;
			case 1: {
				// (the file system's milliseconds)
				auto modified = Timestamp::GetEpochMs(fs.GetLastModifiedTime(*handle));
				FlatVector::GetDataMutable<timestamp_t>(column)[0] = Timestamp::FromEpochMs(modified);
				break;
			}
			case 2:
				FlatVector::GetDataMutable<int64_t>(column)[0] = NumericCast<int64_t>(size);
				break;
			default: {
				string content(size, '\0');
				handle->Read(&content[0], size, 0);
				FlatVector::GetDataMutable<string_t>(column)[0] = StringVector::AddStringOrBlob(column, content);
			}
			}
		}
		count = 1;
		return false;
	}

private:
	string path;
};

struct RecordScanLocal : public LocalTableFunctionState {
	unique_ptr<RecordReader> reader;
	bool open = false;
	idx_t file = 0;
};

unique_ptr<LocalTableFunctionState> RecordScanLocalInit(ExecutionContext &context, TableFunctionInitInput &input,
                                                        GlobalTableFunctionState *global) {
	auto &data = input.bind_data->Cast<RecordScanData>();
	auto &scan = global->Cast<RecordScanGlobal>();
	auto result = make_uniq<RecordScanLocal>();
	if (data.options->csv) {
		result->reader = make_uniq<CsvReader>(context.client, data, scan);
	} else if (data.options->json) {
		result->reader = make_uniq<JsonRecordReader>(context.client, data, scan);
	} else if (SparkIsHiveText(data.format)) {
		result->reader = make_uniq<HiveReader>(context.client, data, scan);
	} else if (data.format == "binaryfile") {
		result->reader = make_uniq<BinaryReader>(context.client, data, scan);
	} else {
		result->reader = make_uniq<TextReader>(context.client, data, scan);
	}
	return std::move(result);
}

void RecordScan(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &data = input.bind_data->Cast<RecordScanData>();
	auto &scan = input.global_state->Cast<RecordScanGlobal>();
	auto &local = input.local_state->Cast<RecordScanLocal>();
	auto &reader = *local.reader;
	idx_t count = 0;
	while (count == 0) {
		if (!local.open) {
			local.file = scan.next_file++;
			if (local.file >= data.files.size()) {
				return;
			}
			reader.Open(data.files[local.file]);
			local.open = true;
		}
		local.open = reader.Read(count);
	}
	for (idx_t i = 0; i < scan.columns.size(); i++) {
		auto column = scan.columns[i];
		auto &target = output.data[i];
		if (column < data.types.size()) {
			if (column == data.corrupt) {
				target.Reference(reader.corrupt);
			} else {
				auto position = std::find(scan.required.begin(), scan.required.end(), column) - scan.required.begin();
				target.Reference(reader.values.data[idx_t(position)]);
			}
			continue;
		}
		Value value(target.GetType());
		if (column == MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
			value = Value(data.files[local.file]);
		} else if (column < data.types.size() + data.partitions.size()) {
			string text;
			if (SparkFilePartitionValue(data.files[local.file], data.partitions[column - data.types.size()], text)) {
				value = Value(text);
			}
		}
		target.Reference(value, count_t(count));
	}
	output.SetCardinality(count);
}

virtual_column_map_t RecordScanVirtualColumns(ClientContext &, optional_ptr<FunctionData>) {
	virtual_column_map_t result;
	result.insert(make_pair(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN)));
	result.insert(
	    make_pair(MultiFileReader::COLUMN_IDENTIFIER_FILENAME, TableColumn("filename", LogicalType::VARCHAR)));
	return result;
}

OperatorPartitionData RecordScanPartition(ClientContext &, TableFunctionGetPartitionInput &input) {
	if (input.partition_info.RequiresPartitionColumns()) {
		throw InternalException("spark_read_records: partition columns are not supported");
	}
	return OperatorPartitionData(input.local_state->Cast<RecordScanLocal>().file);
}

//! The files in the order of Spark's first partition: the largest first
vector<string> LargestFirst(ClientContext &context, const vector<string> &files) {
	auto &fs = FileSystem::GetFileSystem(context);
	vector<pair<int64_t, string>> sized;
	for (auto &file : files) {
		sized.emplace_back(files.size() == 1 ? 0 : fs.OpenFile(file, FileFlags::FILE_FLAGS_READ)->GetFileSize(), file);
	}
	std::stable_sort(sized.begin(), sized.end(),
	                 [](const pair<int64_t, string> &a, const pair<int64_t, string> &b) { return a.first > b.first; });
	vector<string> result;
	for (auto &file : sized) {
		result.push_back(file.second);
	}
	return result;
}

child_list_t<LogicalType> CsvSchema(ClientContext &context, const vector<string> &files, const OptionList &option_list) {
	RecordOptions options(context, "csv", option_list);
	SparkCsvOptions csv(option_list);
	SparkCsvParser parser(csv);
	SparkCsvRecord record;
	auto ordered = csv.multi_line ? files : LargestFirst(context, files);
	char comment[8];
	int comment_size = 0;
	Utf8Proc::CodepointToUtf8(NumericCast<int>(csv.comment), comment_size, comment);
	auto is_comment = [&](const string_t &line) {
		return csv.comments && line.GetSize() >= idx_t(comment_size) &&
		       memcmp(line.GetData(), comment, idx_t(comment_size)) == 0;
	};
	vector<string> header;
	string first_line, storage;
	bool found = false;
	for (idx_t i = 0; i < ordered.size() && !found; i++) {
		RecordFile file(context, ordered[i], options);
		string_t line;
		if (csv.multi_line) {
			auto text = ValidText(file.Whole(true), storage).GetString();
			parser.Begin(text.data(), text.size());
			found = parser.Next(record, line);
			for (auto &value : record.values) {
				header.push_back(value.GetString());
			}
			continue;
		}
		while (!found && file.Next(line)) {
			// (this one line is filtered by SQL's trim: only spaces make it empty)
			if (is_comment(line) || line.GetString().find_first_not_of(' ') == string::npos) {
				continue;
			}
			line = ValidText(line, storage);
			first_line = line.GetString();
			if (!parser.ParseLine(first_line.data(), first_line.size(), record)) {
				return {};
			}
			found = true;
			for (auto &value : record.values) {
				header.push_back(value.GetString());
			}
		}
	}
	if (!found) {
		return {};
	}
	// CSVUtils.makeSafeHeader
	bool case_sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
	auto key = [&](const string &name) { return case_sensitive ? name : StringUtil::Lower(name); };
	unordered_map<string, idx_t> repeats;
	for (auto &name : header) {
		repeats[key(name)]++;
	}
	child_list_t<LogicalType> result;
	for (idx_t i = 0; i < header.size(); i++) {
		auto name = header[i];
		if (!csv.header || name.empty() || name == csv.null_value) {
			name = "_c" + to_string(i);
		} else if (repeats[key(name)] > 1) {
			name += to_string(i);
		}
		result.emplace_back(Identifier(name), csv.infer_schema ? LogicalType(LogicalTypeId::SQLNULL) : LogicalType::VARCHAR);
	}
	if (!csv.infer_schema) {
		return result;
	}
	SparkCsvInference inference(context, csv);
	auto add = [&]() {
		for (idx_t i = 0; i < MinValue(result.size(), record.values.size()); i++) {
			inference.Add(result[i].second, record.values[i]);
		}
	};
	for (auto &path : ordered) {
		RecordFile file(context, path, options);
		string_t line;
		if (csv.multi_line) {
			auto text = ValidText(file.Whole(true), storage).GetString();
			parser.Begin(text.data(), text.size());
			if (csv.header) {
				parser.Next(record, line);
			}
			while (parser.Next(record, line)) {
				add();
			}
			continue;
		}
		while (file.Next(line)) {
			if (IsBlank(line) || is_comment(line)) {
				continue;
			}
			line = ValidText(line, storage);
			if ((csv.header && line == string_t(first_line)) || !parser.ParseLine(line.GetData(), line.GetSize(), record)) {
				continue;
			}
			add();
		}
	}
	for (auto &column : result) {
		if (column.second.id() == LogicalTypeId::SQLNULL) {
			column.second = LogicalType::VARCHAR;
		}
	}
	return result;
}

child_list_t<LogicalType> JsonSchema(ClientContext &context, const vector<string> &files, const OptionList &option_list) {
	RecordOptions options(context, "json", option_list);
	SparkJsonInference inference(context, option_list, options.mode, options.corrupt_name);
	for (auto &path : options.whole ? files : LargestFirst(context, files)) {
		RecordFile file(context, path, options);
		if (options.whole) {
			auto &text = file.Whole(true);
			inference.Add(text.data(), text.size());
			continue;
		}
		string_t line;
		while (file.Next(line)) {
			inference.Add(line.GetData(), line.GetSize());
		}
	}
	return inference.Finish();
}

} // namespace

bool SparkIsRecordFormat(const string &format) {
	return format == "csv" || format == "json" || format == "text" || format == "binaryfile" || SparkIsHiveText(format);
}

child_list_t<LogicalType> SparkRecordSchema(ClientContext &context, const string &format, const vector<string> &files,
                                            const OptionList &options) {
	if (format == "text") {
		return {{Identifier("value"), LogicalType::VARCHAR}};
	}
	if (format == "binaryfile") {
		return {{Identifier("path"), LogicalType::VARCHAR},
		        {Identifier("modificationTime"), LogicalType::TIMESTAMP},
		        {Identifier("length"), LogicalType::BIGINT},
		        {Identifier("content"), LogicalType::BLOB}};
	}
	auto ratio = SparkCsvOptions::Find(options, "samplingratio");
	double sampled;
	if (ratio && (!SparkJavaParseDouble(ratio->data(), ratio->size(), sampled) || !(sampled > 0))) {
		throw InvalidInputException("requirement failed: samplingRatio (%s) should be greater than 0", *ratio);
	}
	auto result = format == "csv" ? CsvSchema(context, files, options) : JsonSchema(context, files, options);
	SparkCheckColumnNames(context, result);
	return result;
}

void SparkCheckRecordTypes(const string &format, const child_list_t<LogicalType> &schema) {
	for (auto &column : schema) {
		auto &type = column.second;
		bool supported = format == "text"  ? type == LogicalType::VARCHAR
		                 : format == "csv" ? !type.IsNested() && type.id() != LogicalTypeId::BLOB
		                                   : true;
		if (!supported) {
			throw BinderException("[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The %s datasource doesn't support the column `%s` of "
			                      "the type \"%s\".",
			                      format == "text" ? "Text" : StringUtil::Upper(format), column.first.GetIdentifierName(),
			                      SparkTypeSQL(type));
		}
	}
}

const vector<string> &SparkRecordScanFiles(const FunctionData &data) {
	return data.Cast<RecordScanData>().files;
}

void RegisterSparkTextFiles(ExtensionLoader &loader) {
	auto texts = LogicalType::LIST(LogicalType::VARCHAR);
	FunctionSignature signature;
	signature.AddPositionalOnly("format", LogicalType::VARCHAR);
	signature.AddPositionalOnly("files", texts);
	signature.AddPositionalOnly("options", LogicalType::VARCHAR);
	signature.AddPositionalOnly("names", texts);
	signature.AddPositionalOnly("schema", LogicalType::ANY);
	signature.AddPositionalOnly("partitions", texts);
	TableFunction scan("spark_read_records", signature, RecordScan, RecordScanBind);
	scan.init_global = RecordScanInit;
	scan.init_local = RecordScanLocalInit;
	scan.projection_pushdown = true;
	scan.get_virtual_columns = RecordScanVirtualColumns;
	scan.get_partition_data = RecordScanPartition;
	loader.RegisterFunction(scan);
}

} // namespace duckdb
