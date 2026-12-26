//===----------------------------------------------------------------------===//
// Writing files as Spark 3.5's FileFormatWriter and HadoopMapReduceCommitProtocol do: INSERT INTO / OVERWRITE a table
// with a LOCATION, CREATE TABLE ... LOCATION ... AS SELECT and INSERT OVERWRITE DIRECTORY.
//
// The rows go to files below <path>/_temporary/<job>; when all are written, the files are moved to <path> (and their
// partition directories), the partitions are registered and an empty _SUCCESS is left. An error before that leaves
// no file of the job. As in Spark, a static INSERT OVERWRITE deletes the old files before the query runs, a dynamic
// one when the job commits; files are not part of the transaction (a ROLLBACK does not remove them).
//===----------------------------------------------------------------------===//
#include "spark_write.hpp"

#include "spark_catalog.hpp"
#include "spark_dialect.hpp"
#include "spark_files.hpp"
#include "spark_hive.hpp"
#include "spark_json.hpp"
#include "spark_text_files.hpp"

#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/statement/copy_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/expression_binder/where_binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

namespace duckdb {

namespace {

using OptionList = vector<pair<string, string>>;

[[noreturn]] void ThrowUnsupported(const string &what) {
	throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: %s (see README, \"Files\").", what);
}

string Option(const OptionList &options, const string &key) {
	string result;
	for (auto &option : options) {
		if (StringUtil::CIEquals(option.first, key)) {
			result = option.second;
		}
	}
	return result;
}

bool HasOption(const OptionList &options, const string &key) {
	for (auto &option : options) {
		if (StringUtil::CIEquals(option.first, key)) {
			return true;
		}
	}
	return false;
}

constexpr const char *DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__";

string SparkJsonString(const string &text) {
	string result = "\"";
	for (auto c : text) {
		if (c == '"' || c == '\\') {
			result += '\\';
		}
		if (static_cast<unsigned char>(c) < 0x20) {
			result += StringUtil::Format("\\u%04X", int(c));
		} else {
			result += c;
		}
	}
	return result + "\"";
}

//===----------------------------------------------------------------------===//
// What a statement writes
//===----------------------------------------------------------------------===//

struct WriteJob {
	string format;
	//! the directory (absolute, local)
	string path;
	OptionList options;
	//! the columns of the rows: the data (Parquet: the columns, else one line of text), then the partition values as text
	idx_t data_columns = 0;
	vector<string> partition_columns;
	//! `.snappy.parquet`, `.csv`, `.json.gz`, ...
	string extension;
	//! INSERT OVERWRITE DIRECTORY
	bool overwrite_directory = false;
	//! LOAD DATA: these files (copy or move, path) are the new ones
	bool loads = false;
	vector<pair<string, string>> load;

	// Parquet
	optional_ptr<const CopyFunction> copy;
	unique_ptr<FunctionData> copy_data;
	//! the same without compression (ParquetOutputFile)
	unique_ptr<FunctionData> plain_copy_data;
	vector<LogicalType> file_types;

	// text
	string line_separator = "\n";
	string header;
	string charset;
	bool gzip = false;

	//! INSERT: the table, whose partitions are registered
	optional_ptr<TableCatalogEntry> table;
	//! INSERT ... PARTITION (k = v): the static values
	vector<pair<string, string>> static_values;
	//! the data columns that take no NULL, with their names
	vector<pair<idx_t, string>> not_null;
	//! CREATE TABLE ... AS SELECT: the table, created when the files are written
	unique_ptr<BoundCreateTableInfo> create;
	optional_ptr<SchemaCatalogEntry> schema;
};

//! INSERT OVERWRITE is a DELETE and an INSERT (spark_tokenizer.cpp): the DELETE of a table over files only leaves its
//! scope here for the INSERT. That runs in the same query, or in the next one (a client that splits the statements)
struct OverwriteState : public ClientContextState {
	struct Scope {
		//! the static partition values (JSON pairs)
		string spec;
		bool dynamic = false;
		//! the queries begun since
		idx_t age = 0;
	};
	mutex lock;
	unordered_map<string, Scope> scopes;

	void QueryBegin(ClientContext &) override {
		lock_guard<mutex> guard(lock);
		for (auto it = scopes.begin(); it != scopes.end();) {
			it = ++it->second.age > 1 ? scopes.erase(it) : std::next(it);
		}
	}
	static shared_ptr<OverwriteState> Get(ClientContext &context) {
		return context.registered_state->GetOrCreate<OverwriteState>("spark_file_overwrite");
	}
};

void BeginOverwriteFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto overwrite = OverwriteState::Get(state.GetContext());
	lock_guard<mutex> guard(overwrite->lock);
	OverwriteState::Scope scope;
	scope.spec = args.data[1].GetValue(0).ToString();
	scope.dynamic = args.data[2].GetValue(0).GetValue<bool>();
	overwrite->scopes[args.data[0].GetValue(0).ToString()] = std::move(scope);
	result.Reference(Value::BIGINT(0), count_t(args.size()));
}

//===----------------------------------------------------------------------===//
// Values: Spark's types as the Parquet file's
//===----------------------------------------------------------------------===//

bool IsNtz(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIMESTAMP && type.GetAlias() == "spark_timestamp_ntz";
}

//! The type a column has in a Parquet file: a TIMESTAMP is an instant there; CHAR, VARCHAR, ... are plain
LogicalType FileType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TIMESTAMP:
		return IsNtz(type) ? LogicalType::TIMESTAMP : LogicalType::TIMESTAMP_TZ;
	case LogicalTypeId::LIST:
		return LogicalType::LIST(FileType(ListType::GetChildType(type)));
	case LogicalTypeId::MAP:
		return LogicalType::MAP(FileType(MapType::KeyType(type)), FileType(MapType::ValueType(type)));
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> children;
		for (auto &child : StructType::GetChildTypes(type)) {
			children.emplace_back(child.first, FileType(child.second));
		}
		return LogicalType::STRUCT(std::move(children));
	}
	case LogicalTypeId::DECIMAL:
		return LogicalType::DECIMAL(DecimalType::GetWidth(type), DecimalType::GetScale(type));
	case LogicalTypeId::INTERVAL: {
		// (a plain INTERVAL: SparkCheckWriteTypes)
		int start, end;
		return SparkIntervalRange(type, start, end) && end <= 1 ? LogicalType::INTEGER : LogicalType::BIGINT;
	}
	default:
		return LogicalType(type.id());
	}
}

unique_ptr<Expression> WallInstant(ClientContext &context, unique_ptr<Expression> wall) {
	FunctionBinder binder(context);
	vector<unique_ptr<Expression>> args;
	args.push_back(BoundCastExpression::AddCastToType(context, std::move(wall), LogicalType::TIMESTAMP));
	return BoundCastExpression::AddCastToType(
	    context,
	    binder.BindScalarFunction(Identifier("spark"), Identifier("session_wall_instant"), std::move(args)),
	    LogicalType::TIMESTAMP_TZ);
}

//! StructType.json, which Spark leaves in the footer
string TypeJson(const LogicalType &type) {
	auto fields = [](const child_list_t<LogicalType> &children) {
		vector<string> parts;
		for (auto &child : children) {
			parts.push_back("{\"name\":" + SparkJsonString(child.first.GetIdentifierName()) + ",\"type\":" +
			                TypeJson(child.second) + ",\"nullable\":true,\"metadata\":{}}");
		}
		return "{\"type\":\"struct\",\"fields\":[" + StringUtil::Join(parts, ",") + "]}";
	};
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		return fields(StructType::GetChildTypes(type));
	case LogicalTypeId::LIST:
		return "{\"type\":\"array\",\"elementType\":" + TypeJson(ListType::GetChildType(type)) + ",\"containsNull\":true}";
	case LogicalTypeId::MAP:
		return "{\"type\":\"map\",\"keyType\":" + TypeJson(MapType::KeyType(type)) + ",\"valueType\":" +
		       TypeJson(MapType::ValueType(type)) + ",\"valueContainsNull\":true}";
	case LogicalTypeId::VARCHAR:
		return "\"string\"";
	case LogicalTypeId::TINYINT:
		return "\"byte\"";
	case LogicalTypeId::SMALLINT:
		return "\"short\"";
	case LogicalTypeId::INTEGER:
		return "\"integer\"";
	case LogicalTypeId::BIGINT:
		return "\"long\"";
	default:
		return "\"" + SparkTypeNameOf(type) + "\"";
	}
}

//! Converts vectors of nested values; the session wall clocks in them become instants
class NestedConverter {
public:
	explicit NestedConverter(ClientContext &context)
	    : instant(WallInstant(context, make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP, 0))),
	      executor(context, *instant) {
	}

	void Convert(Vector &input, Vector &output, idx_t count) {
		auto &type = input.GetType();
		auto &target = output.GetType();
		if (type.id() == LogicalTypeId::TIMESTAMP && target.id() == LogicalTypeId::TIMESTAMP_TZ) {
			for (idx_t start = 0; start < count; start += STANDARD_VECTOR_SIZE) {
				auto size = MinValue<idx_t>(count - start, STANDARD_VECTOR_SIZE);
				DataChunk chunk;
				chunk.InitializeEmpty({LogicalType::TIMESTAMP});
				Vector wall(LogicalType::TIMESTAMP, size);
				VectorOperations::Copy(input, wall, start + size, start, 0);
				chunk.data[0].Reference(wall);
				chunk.SetCardinality(size);
				Vector part(LogicalType::TIMESTAMP_TZ, size);
				executor.ExecuteExpression(chunk, part);
				VectorOperations::Copy(part, output, size, 0, start);
			}
			return;
		}
		switch (type.id()) {
		case LogicalTypeId::LIST:
		case LogicalTypeId::MAP: {
			input.Flatten(count);
			auto size = ListVector::GetListSize(input);
			ListVector::Reserve(output, size);
			auto from = FlatVector::GetData<list_entry_t>(input);
			auto to = FlatVector::GetDataMutable<list_entry_t>(output);
			for (idx_t i = 0; i < count; i++) {
				to[i] = from[i];
			}
			FlatVector::SetValidity(output, FlatVector::Validity(input));
			Convert(ListVector::GetChildMutable(input), ListVector::GetChildMutable(output), size);
			ListVector::SetListSize(output, size);
			return;
		}
		case LogicalTypeId::STRUCT: {
			input.Flatten(count);
			FlatVector::SetValidity(output, FlatVector::Validity(input));
			auto &from = StructVector::GetEntries(input);
			auto &to = StructVector::GetEntries(output);
			for (idx_t i = 0; i < from.size(); i++) {
				Convert(from[i], to[i], count);
			}
			return;
		}
		default:
			output.Reinterpret(input);
		}
	}

private:
	unique_ptr<Expression> instant;
	ExpressionExecutor executor;
};

//===----------------------------------------------------------------------===//
// Files
//===----------------------------------------------------------------------===//

class OutputFile {
public:
	virtual ~OutputFile() = default;
	virtual void Write(ExecutionContext &context, DataChunk &rows) = 0;
	virtual void Close(ExecutionContext &context) = 0;
};

//! Spark 3.5.10 refuses a page whose bit-packed run holds more than seven values beyond the page's
//! (VectorizedRleValuesReader.readNextGroup). DuckDB's writer pads the last run of the definition and repetition levels
//! and of the dictionary's indexes to 256 values, so its pages of fewer than 249 values may be refused. ParquetPages
//! gives such runs of an uncompressed file their true number of groups, in place: one byte each, the padding stays as
//! unread bytes at the end of the levels
class ParquetPages {
public:
	explicit ParquetPages(string &file) : bytes(file) {
	}

	void Repair() {
		if (bytes.size() < 12 || bytes.compare(bytes.size() - 4, 4, "PAR1") != 0) {
			throw InternalException("ParquetPages: no Parquet file");
		}
		position = bytes.size() - 8;
		limit = bytes.size();
		auto footer = Length();
		position = bytes.size() - 8 - footer;
		limit = bytes.size() - 8;
		auto metadata = ReadStruct();
		// FileMetaData: 2 schema, 4 row_groups; the levels of the leaves, in their order
		vector<pair<idx_t, idx_t>> leaves;
		idx_t element = 1;
		auto &schema = metadata.Field(2).items;
		auto root_children = schema[0].Field(5).number;
		for (int64_t k = 0; k < root_children; k++) {
			Leaves(schema, element, 0, 0, leaves);
		}
		for (auto &group : metadata.Field(4).items) {
			auto &columns = group.Field(1).items;
			for (idx_t c = 0; c < columns.size(); c++) {
				// ColumnMetaData: 4 codec, 7 total_compressed_size, 9 data_page_offset, 11 dictionary_page_offset
				auto &column = columns[c].Field(3);
				if (column.Field(4).number != 0) {
					throw InternalException("ParquetPages: compressed pages");
				}
				auto start = column.Field(9).number;
				if (column.Has(11) && column.Field(11).number > 0) {
					start = MinValue(start, column.Field(11).number);
				}
				Column(NumericCast<idx_t>(start), NumericCast<idx_t>(column.Field(7).number), leaves[c].first,
				       leaves[c].second);
			}
		}
	}

private:
	//! a value of Thrift's compact protocol: a number, or the fields of a struct / the items of a list
	struct Node {
		int64_t number = 0;
		vector<Node> items;
		vector<int64_t> ids;

		bool Has(int64_t id) const {
			return std::find(ids.begin(), ids.end(), id) != ids.end();
		}
		const Node &Field(int64_t id) const {
			static const Node MISSING;
			for (idx_t i = 0; i < ids.size(); i++) {
				if (ids[i] == id) {
					return items[i];
				}
			}
			return MISSING;
		}
	};

	uint8_t Byte() {
		if (position >= limit) {
			throw InternalException("ParquetPages: unexpected end");
		}
		return static_cast<uint8_t>(bytes[position++]);
	}
	uint64_t Varint() {
		uint64_t result = 0;
		for (idx_t shift = 0; shift < 64; shift += 7) {
			auto byte = Byte();
			result |= uint64_t(byte & 0x7F) << shift;
			if (!(byte & 0x80)) {
				break;
			}
		}
		return result;
	}
	int64_t ZigZag() {
		auto value = Varint();
		return static_cast<int64_t>(value >> 1) ^ -static_cast<int64_t>(value & 1);
	}
	idx_t Length() {
		idx_t result = 0;
		for (idx_t i = 0; i < 4; i++) {
			result |= idx_t(Byte()) << (8 * i);
		}
		return result;
	}

	Node ReadValue(uint8_t type) {
		Node result;
		switch (type) {
		case 1: // true, false: the field's type is the value
		case 2:
			result.number = type == 1;
			return result;
		case 3:
			result.number = Byte();
			return result;
		case 4:
		case 5:
		case 6:
			result.number = ZigZag();
			return result;
		case 7:
			position += 8;
			return result;
		case 8: {
			position += Varint();
			return result;
		}
		case 9:
		case 10: {
			auto header = Byte();
			idx_t size = header >> 4;
			if (size == 15) {
				size = Varint();
			}
			for (idx_t i = 0; i < size; i++) {
				if ((header & 15) <= 2) {
					Byte(); // (a boolean in a list is a byte)
				} else {
					result.items.push_back(ReadValue(header & 15));
				}
			}
			return result;
		}
		case 12:
			return ReadStruct();
		default:
			throw InternalException("ParquetPages: unknown type %d", int(type));
		}
	}

	Node ReadStruct() {
		Node result;
		int64_t id = 0;
		while (true) {
			auto header = Byte();
			if (header == 0) {
				return result;
			}
			id = header >> 4 ? id + (header >> 4) : ZigZag();
			result.ids.push_back(id);
			result.items.push_back(ReadValue(header & 15));
		}
	}

	//! SchemaElement: 3 repetition_type (0 required, 1 optional, 2 repeated), 5 num_children
	static void Leaves(const vector<Node> &schema, idx_t &element, idx_t definition, idx_t repetition,
	                   vector<pair<idx_t, idx_t>> &leaves) {
		auto &node = schema[element++];
		auto kind = node.Field(3).number;
		definition += kind != 0;
		repetition += kind == 2;
		auto children = node.Field(5).number;
		if (children == 0) {
			leaves.emplace_back(definition, repetition);
		}
		for (int64_t k = 0; k < children; k++) {
			Leaves(schema, element, definition, repetition, leaves);
		}
	}

	static idx_t BitWidth(idx_t max_level) {
		idx_t result = 0;
		for (; max_level; max_level >>= 1) {
			result++;
		}
		return result;
	}

	//! The runs of `count` values up to `end`
	void Runs(idx_t end, idx_t bit_width, idx_t count) {
		idx_t seen = 0;
		while (seen < count && position < end) {
			auto start = position;
			auto header = Varint();
			if (!(header & 1)) {
				seen += header >> 1;
				position += (bit_width + 7) / 8;
				continue;
			}
			auto groups = header >> 1;
			if (seen + groups * 8 > count + 7) {
				auto needed = (count - seen + 7) / 8;
				if (position != start + 1 || needed >= 64) {
					return; // (a page of more values: the run is within what Spark accepts)
				}
				bytes[start] = static_cast<char>(needed << 1 | 1);
				return;
			}
			seen += groups * 8;
			position += groups * bit_width;
		}
	}

	void Column(idx_t start, idx_t size, idx_t definition, idx_t repetition) {
		auto end = start + size;
		position = start;
		while (position < end) {
			// PageHeader: 1 type (0 data page), 3 compressed_page_size, 5 data_page_header (1 num_values, 2 encoding)
			auto header = ReadStruct();
			auto next = position + NumericCast<idx_t>(header.Field(3).number);
			if (header.Field(1).number == 0) {
				auto count = NumericCast<idx_t>(header.Field(5).Field(1).number);
				auto encoding = header.Field(5).Field(2).number;
				for (auto level : {repetition, definition}) {
					if (level) {
						auto levels_end = Length();
						levels_end += position;
						Runs(levels_end, BitWidth(level), count);
						position = levels_end;
					}
				}
				if (encoding == 2 || encoding == 8) { // PLAIN_DICTIONARY, RLE_DICTIONARY
					auto width = Byte();
					Runs(next, width, count);
				}
			}
			position = next;
		}
	}

	string &bytes;
	idx_t position = 0;
	idx_t limit = 0;
};

//! One Parquet file. Its row groups are cut here, so that only a file of fewer rows than a page needs (ParquetPages) or
//! with very large values has short pages: such a file is written uncompressed, with its runs repaired
class ParquetOutputFile : public OutputFile {
	static constexpr idx_t ROW_GROUP_ROWS = 122880;
	static constexpr idx_t ROW_GROUP_BYTES = idx_t(128) << 20;
	static constexpr idx_t PAGE_ROWS = 249;
	static constexpr idx_t LARGE_VALUE = idx_t(200) << 10;

public:
	ParquetOutputFile(ClientContext &context, const WriteJob &job, const string &path) : job(job), path(path) {
	}
	void Write(ExecutionContext &context, DataChunk &rows) override {
		if (!tail) {
			tail = NewRows(context.client);
		}
		tail->Append(rows);
		if (full && tail->Count() >= PAGE_ROWS) {
			Flush(context.client, std::move(full));
		}
		if (!full && (tail->Count() >= ROW_GROUP_ROWS ||
		              (tail->Count() >= PAGE_ROWS && tail->SizeInBytes() >= ROW_GROUP_BYTES))) {
			full = std::move(tail);
		}
	}
	void Close(ExecutionContext &context) override {
		if (full && tail) {
			full->Combine(*tail); // (fewer rows than a page needs)
			tail.reset();
		}
		auto rest = full ? std::move(full) : std::move(tail);
		if (rest && rest->Count() > 0) {
			Flush(context.client, std::move(rest));
		}
		CloseEmpty(context.client);
	}
	//! a file without rows
	void CloseEmpty(ClientContext &context) {
		Open(context, false);
		job.copy->copy_to_finalize(context, *Data(), *global);
		global.reset();
		if (!repair) {
			return;
		}
		auto &fs = FileSystem::GetFileSystem(context);
		string bytes;
		{
			auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
			bytes.resize(NumericCast<idx_t>(handle->GetFileSize()));
			handle->Read(&bytes[0], bytes.size(), 0);
		}
		auto repaired = bytes;
		ParquetPages(repaired).Repair();
		if (repaired != bytes) {
			auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			handle->Write(QueryContext(context), &repaired[0], repaired.size(), 0);
			handle->Close();
		}
	}

private:
	unique_ptr<ColumnDataCollection> NewRows(ClientContext &context) const {
		return make_uniq<ColumnDataCollection>(BufferAllocator::Get(context), job.file_types);
	}
	optional_ptr<FunctionData> Data() const {
		return repair ? job.plain_copy_data.get() : job.copy_data.get();
	}
	void Open(ClientContext &context, bool short_pages) {
		if (!global) {
			repair = short_pages;
			global = job.copy->copy_to_initialize_global(context, *Data(), path);
		}
	}
	void Flush(ClientContext &context, unique_ptr<ColumnDataCollection> rows) {
		Open(context, rows->Count() < PAGE_ROWS || rows->SizeInBytes() / rows->Count() > LARGE_VALUE);
		auto batch = job.copy->prepare_batch(context, *Data(), *global, std::move(rows));
		job.copy->flush_batch(context, *Data(), *global, *batch);
	}

	const WriteJob &job;
	string path;
	unique_ptr<GlobalFunctionData> global;
	//! rows of a row group that waits until the rows after it fill a page, and the rows after it
	unique_ptr<ColumnDataCollection> full;
	unique_ptr<ColumnDataCollection> tail;
	bool repair = false;
};

class TextOutputFile : public OutputFile {
public:
	TextOutputFile(ClientContext &context, const WriteJob &job, const string &path) : job(job) {
		FileOpenFlags flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW;
		if (job.gzip) {
			flags |= FileCompressionType::GZIP;
		}
		handle = FileSystem::GetFileSystem(context).OpenFile(path, flags);
		if (!job.header.empty()) {
			Line(job.header.data(), job.header.size());
		}
	}
	void Write(ExecutionContext &, DataChunk &rows) override {
		UnifiedVectorFormat lines;
		rows.data[0].ToUnifiedFormat(rows.size(), lines);
		auto data = UnifiedVectorFormat::GetData<string_t>(lines);
		for (idx_t i = 0; i < rows.size(); i++) {
			auto index = lines.sel->get_index(i);
			if (lines.validity.RowIsValid(index)) {
				Line(data[index].GetData(), data[index].GetSize());
			} else if (job.format != "csv") {
				Line("", 0); // (a CSV writer skips a row that has no text)
			}
		}
	}
	void Close(ExecutionContext &) override {
		CloseEmpty();
	}
	void CloseEmpty() {
		Flush();
		handle->Close();
	}

private:
	void Line(const char *text, idx_t size) {
		buffer.append(text, size);
		buffer += job.line_separator;
		if (buffer.size() >= idx_t(1) << 20) {
			Flush();
		}
	}
	void Flush() {
		if (buffer.empty()) {
			return;
		}
		if (!job.charset.empty()) {
			// (a UTF-16 encoder writes its mark once)
			buffer = SparkEncodeText(buffer, job.charset, !flushed);
		}
		flushed = true;
		handle->Write(buffer.data(), buffer.size());
		buffer.clear();
	}

	const WriteJob &job;
	unique_ptr<FileHandle> handle;
	string buffer;
	bool flushed = false;
};

unique_ptr<OutputFile> OpenOutput(ClientContext &context, const WriteJob &job, const string &path) {
	if (job.format == "parquet") {
		return make_uniq<ParquetOutputFile>(context, job, path);
	}
	return make_uniq<TextOutputFile>(context, job, path);
}

//! Deletes a file or directory with all it holds, if it exists
void DeleteTree(FileSystem &fs, const string &path) {
	if (fs.DirectoryExists(path)) {
		fs.RemoveDirectory(path);
	} else if (fs.FileExists(path)) {
		fs.RemoveFile(path);
	}
}

//===----------------------------------------------------------------------===//
// The operator
//===----------------------------------------------------------------------===//

//! A partition's values as text (NULL: Spark's default partition), in the order of the partition columns
struct PartitionValues {
	vector<pair<string, string>> values;

	//! k=v/j=w
	string Directory() const {
		vector<string> parts;
		for (auto &item : values) {
			parts.push_back(SparkEscapePathName(item.first) + "=" +
			                (IsDefault(item.second) ? string(DEFAULT_PARTITION) : SparkEscapePathName(item.second)));
		}
		return StringUtil::Join(parts, "/");
	}
	//! the side table's key (spark_catalog.cpp)
	string Key() const {
		auto pairs = values;
		for (auto &item : pairs) {
			item.first = StringUtil::Lower(item.first);
			if (IsDefault(item.second)) {
				item.second = string("\x01null", 5);
			}
		}
		return SparkMetaPairsJson(pairs);
	}
	static bool IsDefault(const string &value) {
		return value.empty() || value == DEFAULT_PARTITION || value == string("\x01null", 5);
	}
};

class WriteGlobalState : public GlobalSinkState {
public:
	WriteGlobalState(ClientContext &context, const WriteJob &job)
	    : fs(FileSystem::GetFileSystem(context)), id(UUID::ToString(UUID::GenerateRandomUUID())) {
		root = job.path + "/_temporary/" + id;
		if (job.table) {
			auto overwrite = OverwriteState::Get(context);
			lock_guard<mutex> guard(overwrite->lock);
			auto found = overwrite->scopes.find(SparkTag(*job.table, SPARK_TAG_ID));
			if (found != overwrite->scopes.end()) {
				replaces = true;
				scope = found->second;
				if (!job.static_values.empty()) {
					scope.spec = SparkMetaPairsJson(job.static_values); // (as the columns' types: k = 01 is k=1)
				}
				overwrite->scopes.erase(found);
			}
			if (!job.partition_columns.empty()) {
				registered = SparkRegisteredPartitions(context, *job.table);
			}
		}
		if (job.overwrite_directory) {
			replaces = true;
		}
		if (replaces && !scope.dynamic && !job.loads) {
			DeleteReplaced(job);
		}
		fs.CreateDirectoriesRecursive(root);
	}
	~WriteGlobalState() override {
		try {
			Cleanup();
		} catch (...) { // NOLINT: the error that ended the job is the one to report
		}
	}

	//! a new file of the job, below its temporary directory
	string NewFile(const WriteJob &job, const PartitionValues &partition, idx_t task, idx_t number) {
		auto directory = partition.values.empty() ? string() : partition.Directory();
		bool dynamic = !directory.empty() && !(SparkIsHiveText(job.format) && IsStatic(job));
		auto name = StringUtil::Format("part-%05d-%s%sc%03d%s", task, id, dynamic ? "." : "-", number, job.extension);
		lock_guard<mutex> guard(lock);
		auto folder = root;
		if (!directory.empty()) {
			folder += "/" + directory;
			if (created.insert(directory).second) {
				fs.CreateDirectoriesRecursive(folder);
			}
		}
		files.push_back({folder + "/" + name, name, partition});
		return files.back().temporary;
	}

	//! every partition column has a static value
	static bool IsStatic(const WriteJob &job) {
		return !job.static_values.empty() && job.static_values.size() == job.partition_columns.size();
	}
	static PartitionValues StaticPartition(const WriteJob &job) {
		PartitionValues result;
		result.values = Ordered(job, job.static_values);
		return result;
	}

	//! LOAD DATA (Hive.copyFiles, Hive.replaceFiles)
	void Load(ClientContext &context, const WriteJob &job) {
		auto partition = StaticPartition(job);
		auto key = partition.Key();
		auto target = partition.values.empty() ? job.path : job.path + "/" + partition.Directory();
		bool found = partition.values.empty();
		for (auto &item : registered) {
			PartitionValues values;
			values.values = Ordered(job, item.values);
			if (values.Key() == key) {
				found = true;
				target = item.location.empty() ? target : SparkLocalPath(item.location);
			}
		}
		for (auto &file : job.load) {
			if (StringUtil::StartsWith(file.second, target + "/")) {
				ThrowUnsupported("LOAD DATA of files that are in the table's own directory");
			}
		}
		Cleanup();
		if (replaces) {
			DeleteContents(target);
		}
		fs.CreateDirectoriesRecursive(target);
		for (auto &file : job.load) {
			auto name = file.second.substr(file.second.rfind('/') + 1);
			auto dot = name.rfind('.');
			auto base = name.substr(0, dot);
			auto extension = dot == string::npos || dot + 1 == name.size() ? string() : name.substr(dot);
			auto path = target + "/" + name;
			for (idx_t i = 1; fs.FileExists(path); i++) {
				path = target + "/" + base + "_copy_" + to_string(i) + extension;
			}
			CopyFile(file.second, path);
			if (file.first == "move") {
				fs.RemoveFile(file.second);
			}
		}
		if (!found) {
			SparkRegisterPartitions(context, *job.table, {{key, Value("1")}});
		}
	}

	//! InsertIntoHadoopFsRelationCommand after its job
	void Commit(ClientContext &context, const WriteJob &job) {
		unordered_map<string, string> custom;
		for (auto &partition : registered) {
			PartitionValues values;
			values.values = Ordered(job, partition.values);
			known.insert(values.Key());
			if (!partition.location.empty()) {
				custom[values.Key()] = SparkLocalPath(partition.location);
			}
		}
		unordered_map<string, string> targets;
		vector<pair<string, Value>> changes;
		for (auto &file : files) {
			auto key = file.partition.Key();
			auto target = targets.find(key);
			if (target == targets.end()) {
				auto place = custom.find(key);
				auto directory = file.partition.values.empty() ? string() : "/" + file.partition.Directory();
				target = targets.emplace(key, place == custom.end() ? job.path + directory : place->second).first;
				if (scope.dynamic) {
					DeleteContents(target->second);
				}
				fs.CreateDirectoriesRecursive(target->second);
				if (!file.partition.values.empty() && !known.count(key)) {
					changes.emplace_back(key, Value("1"));
				}
			}
			fs.MoveFile(file.temporary, target->second + "/" + file.name);
		}
		if (files.empty() && !job.static_values.empty() && job.static_values.size() == job.partition_columns.size()) {
			// (a static partition is registered, or stays so, also without rows)
			PartitionValues values;
			values.values = Ordered(job, job.static_values);
			targets.emplace(values.Key(), string());
			if (!known.count(values.Key())) {
				changes.emplace_back(values.Key(), Value("1"));
			}
		}
		Cleanup();
		string marked = job.path;
		if (SparkIsHiveText(job.format) && !job.overwrite_directory) {
			// (Hive moves the files out of the job's directory, for a static partition the directory itself)
			marked = IsStatic(job) ? targets.begin()->second : string();
		}
		if (!marked.empty()) {
			fs.OpenFile(marked + "/_SUCCESS", FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW)->Close();
		}
		if (replaces && !scope.dynamic) {
			// the replaced partitions that got no rows are gone
			for (auto &partition : registered) {
				PartitionValues values;
				values.values = Ordered(job, partition.values);
				auto key = values.Key();
				if (InScope(values) && !targets.count(key)) {
					changes.emplace_back(key, Value(LogicalType::VARCHAR));
				}
			}
		}
		if (job.table && !changes.empty()) {
			SparkRegisterPartitions(context, *job.table, changes);
		}
	}

	FileSystem &fs;
	string id;
	string root;
	mutex lock;
	atomic<idx_t> tasks {0};
	atomic<idx_t> rows {0};
	struct File {
		string temporary;
		string name;
		PartitionValues partition;
	};
	vector<File> files;

private:
	static vector<pair<string, string>> Ordered(const WriteJob &job, const vector<pair<string, string>> &values) {
		vector<pair<string, string>> result;
		for (auto &column : job.partition_columns) {
			for (auto &item : values) {
				if (StringUtil::CIEquals(item.first, column)) {
					result.emplace_back(column, item.second);
				}
			}
		}
		return result;
	}

	//! whether a partition has the static values of the INSERT OVERWRITE
	bool InScope(const PartitionValues &partition) const {
		for (auto &wanted : SparkMetaPairs(scope.spec)) {
			for (auto &item : partition.values) {
				if (StringUtil::CIEquals(item.first, wanted.first) && item.second != wanted.second &&
				    !(PartitionValues::IsDefault(item.second) && PartitionValues::IsDefault(wanted.second))) {
					return false;
				}
			}
		}
		return true;
	}

	//! Everything in a directory but the files this job wrote
	void DeleteContents(const string &path) {
		if (!fs.DirectoryExists(path)) {
			return;
		}
		vector<string> names;
		fs.ListFiles(path, [&](const string &name, bool) {
			if (name != "_temporary") {
				names.push_back(name);
			}
		});
		for (auto &name : names) {
			DeleteTree(fs, path + "/" + name);
		}
	}

	void CopyFile(const string &from, const string &to) {
		auto input = fs.OpenFile(from, FileFlags::FILE_FLAGS_READ);
		auto output = fs.OpenFile(to, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
		string buffer(idx_t(1) << 20, '\0');
		while (true) {
			auto size = input->Read(&buffer[0], buffer.size());
			if (size <= 0) {
				break;
			}
			output->Write(&buffer[0], NumericCast<idx_t>(size));
		}
		output->Close();
	}

	//! InsertIntoHadoopFsRelationCommand.deleteMatchingPartitions
	void DeleteReplaced(const WriteJob &job) {
		PartitionValues prefix;
		prefix.values = Ordered(job, SparkMetaPairs(scope.spec));
		auto path = prefix.values.empty() ? job.path : job.path + "/" + prefix.Directory();
		if (path.empty() || path == "/") {
			ThrowUnsupported("overwriting the root directory");
		}
		DeleteTree(fs, path);
		for (auto &partition : registered) {
			PartitionValues values;
			values.values = Ordered(job, partition.values);
			if (!partition.location.empty() && InScope(values)) {
				DeleteTree(fs, SparkLocalPath(partition.location));
			}
		}
	}

	void Cleanup() {
		if (cleaned) {
			return;
		}
		cleaned = true;
		DeleteTree(fs, root);
		auto parent = root.substr(0, root.rfind('/'));
		bool empty = true;
		fs.ListFiles(parent, [&](const string &, bool) { empty = false; });
		if (empty) {
			DeleteTree(fs, parent);
		}
	}

	OverwriteState::Scope scope;
	bool replaces = false;
	bool cleaned = false;
	vector<SparkFilePartition> registered;
	unordered_set<string> known;
	unordered_set<string> created;
};

class WriteLocalState : public LocalSinkState {
public:
	explicit WriteLocalState(ClientContext &context, idx_t task) : task(task), converter(context) {
	}

	struct Open {
		PartitionValues partition;
		unique_ptr<OutputFile> file;
		SelectionVector rows;
		idx_t count = 0;
	};
	idx_t task;
	idx_t rows = 0;
	NestedConverter converter;
	unordered_map<string, unique_ptr<Open>> open;
	//! how many files a partition got from this task
	unordered_map<string, idx_t> numbers;
};

//! More open files than this are closed (their partition gets another file for later rows)
constexpr idx_t MAX_OPEN_FILES = 128;

class PhysicalSparkWrite : public PhysicalOperator {
public:
	PhysicalSparkWrite(PhysicalPlan &plan, shared_ptr<WriteJob> job_p, bool parallel, idx_t cardinality)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, {LogicalType::BIGINT}, cardinality),
	      job(std::move(job_p)), parallel(parallel) {
	}

	shared_ptr<WriteJob> job;
	bool parallel;

	string GetName() const override {
		return "SPARK_WRITE_FILES";
	}
	InsertionOrderPreservingMap<string> ParamsToString() const override {
		InsertionOrderPreservingMap<string> result;
		result["Format"] = job->format;
		result["Path"] = job->path;
		return result;
	}

	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return parallel;
	}
	bool SinkOrderDependent() const override {
		return true;
	}
	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<WriteGlobalState>(context, *job);
	}
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override {
		return make_uniq<WriteLocalState>(context.client, DConstants::INVALID_INDEX);
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &global = input.global_state.Cast<WriteGlobalState>();
		auto &local = input.local_state.Cast<WriteLocalState>();
		if (local.task == DConstants::INVALID_INDEX) {
			local.task = global.tasks++;
		}
		local.rows += chunk.size();
		DataChunk data;
		data.InitializeEmpty(job->file_types);
		vector<unique_ptr<Vector>> converted;
		for (idx_t i = 0; i < job->data_columns; i++) {
			auto &column = chunk.data[i];
			if (column.GetType() == job->file_types[i]) {
				data.data[i].Reference(column);
				continue;
			}
			converted.push_back(make_uniq<Vector>(job->file_types[i], chunk.size()));
			local.converter.Convert(column, *converted.back(), chunk.size());
			data.data[i].Reference(*converted.back());
		}
		data.SetCardinality(chunk.size());
		for (auto &column : job->not_null) {
			UnifiedVectorFormat format;
			data.data[column.first].ToUnifiedFormat(chunk.size(), format);
			for (idx_t i = 0; i < chunk.size(); i++) {
				if (!format.validity.RowIsValid(format.sel->get_index(i))) {
					throw ConstraintException("NOT NULL constraint failed: %s", column.second);
				}
			}
		}
		if (job->partition_columns.empty()) {
			Target(context, global, local, string(), PartitionValues()).file->Write(context, data);
			return SinkResultType::NEED_MORE_INPUT;
		}
		// the rows of each partition
		vector<UnifiedVectorFormat> values(job->partition_columns.size());
		for (idx_t i = 0; i < values.size(); i++) {
			chunk.data[job->data_columns + i].ToUnifiedFormat(chunk.size(), values[i]);
		}
		vector<reference<WriteLocalState::Open>> touched;
		string key;
		for (idx_t row = 0; row < chunk.size(); row++) {
			key.clear();
			for (auto &column : values) {
				auto index = column.sel->get_index(row);
				if (column.validity.RowIsValid(index)) {
					auto &text = UnifiedVectorFormat::GetData<string_t>(column)[index];
					key += to_string(text.GetSize()) + ":";
					key.append(text.GetData(), text.GetSize());
				} else {
					key += "0:"; // (an empty string is the default partition too)
				}
			}
			auto found = local.open.find(key);
			if (found == local.open.end()) {
				PartitionValues partition;
				for (idx_t i = 0; i < values.size(); i++) {
					auto index = values[i].sel->get_index(row);
					partition.values.emplace_back(
					    job->partition_columns[i], values[i].validity.RowIsValid(index)
					                                   ? UnifiedVectorFormat::GetData<string_t>(values[i])[index].GetString()
					                                   : string());
				}
				Target(context, global, local, key, partition);
				found = local.open.find(key);
			}
			auto &open = *found->second;
			if (open.count == 0) {
				open.rows.Initialize(STANDARD_VECTOR_SIZE);
				touched.push_back(open);
			}
			open.rows.set_index(open.count++, row);
		}
		for (auto &open_ref : touched) {
			auto &open = open_ref.get();
			DataChunk part;
			part.InitializeEmpty(job->file_types);
			part.Slice(data, open.rows, open.count);
			open.file->Write(context, part);
			open.count = 0;
		}
		if (local.open.size() > MAX_OPEN_FILES) {
			CloseAll(context, local);
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override {
		auto &local = input.local_state.Cast<WriteLocalState>();
		CloseAll(context, local);
		input.global_state.Cast<WriteGlobalState>().rows += local.rows;
		return SinkCombineResultType::FINISHED;
	}

	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &global = input.global_state.Cast<WriteGlobalState>();
		if (job->loads) {
			global.Load(context, *job);
			return SinkFinalizeType::READY;
		}
		bool hive_static = SparkIsHiveText(job->format) && WriteGlobalState::IsStatic(*job);
		if (global.files.empty() && (job->partition_columns.empty() || hive_static)) {
			// a job without rows writes one file (it holds the schema or the header)
			auto path = global.NewFile(*job, WriteGlobalState::StaticPartition(*job), 0, 0);
			auto file = OpenOutput(context, *job, path);
			if (job->format == "parquet") {
				static_cast<ParquetOutputFile &>(*file).CloseEmpty(context);
			} else {
				static_cast<TextOutputFile &>(*file).CloseEmpty();
			}
		}
		if (job->create) {
			auto created = job->schema->catalog.CreateTable(context, *job->create);
			if (created) {
				job->table = created->Cast<TableCatalogEntry>();
			}
		}
		global.Commit(context, *job);
		return SinkFinalizeType::READY;
	}

	SourceResultType GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &) const override {
		chunk.SetCardinality(1);
		chunk.SetValue(0, 0, Value::BIGINT(NumericCast<int64_t>(sink_state->Cast<WriteGlobalState>().rows.load())));
		return SourceResultType::FINISHED;
	}

private:
	WriteLocalState::Open &Target(ExecutionContext &context, WriteGlobalState &global, WriteLocalState &local,
	                              const string &key, const PartitionValues &partition) const {
		auto found = local.open.find(key);
		if (found != local.open.end()) {
			return *found->second;
		}
		auto open = make_uniq<WriteLocalState::Open>();
		open->partition = partition;
		open->file = OpenOutput(context.client, *job, global.NewFile(*job, partition, local.task, local.numbers[key]++));
		auto &result = *open;
		local.open[key] = std::move(open);
		return result;
	}
	static void CloseAll(ExecutionContext &context, WriteLocalState &local) {
		for (auto &item : local.open) {
			item.second->file->Close(context);
		}
		local.open.clear();
	}
};

class LogicalSparkWrite : public LogicalExtensionOperator {
public:
	LogicalSparkWrite(TableIndex table_index, shared_ptr<WriteJob> job) : table_index(table_index), job(std::move(job)) {
	}

	TableIndex table_index;
	shared_ptr<WriteJob> job;

	string GetExtensionName() const override {
		return "spark_dialect";
	}
	string GetName() const override {
		return "SPARK_WRITE_FILES";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return {ColumnBinding(table_index, ProjectionIndex(0))};
	}
	vector<TableIndex> GetTableIndex() const override {
		return {table_index};
	}
	idx_t EstimateCardinality(ClientContext &) override {
		return 1;
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		vector<LogicalType> child_types;
		for (auto &expression : expressions) {
			child_types.push_back(expression->GetReturnType());
		}
		auto &projection =
		    planner.Make<PhysicalProjection>(child_types, std::move(expressions), child.estimated_cardinality);
		projection.children.push_back(child);
		bool parallel = !PhysicalPlanGenerator::PreserveInsertionOrder(context, projection);
		auto &write = planner.Make<PhysicalSparkWrite>(job, parallel, idx_t(1));
		write.children.push_back(projection);
		return write;
	}

protected:
	void ResolveTypes() override {
		types = {LogicalType::BIGINT};
	}
};

//===----------------------------------------------------------------------===//
// Planning a job
//===----------------------------------------------------------------------===//

string TextCodec(const OptionList &options) {
	auto name = HasOption(options, "compression") ? Option(options, "compression") : Option(options, "codec");
	auto codec = StringUtil::Lower(name);
	if (codec.empty() || codec == "none" || codec == "uncompressed") {
		return string();
	}
	if (codec == "gzip") {
		return codec;
	}
	if (codec == "bzip2" || codec == "deflate" || codec == "lz4" || codec == "snappy") {
		ThrowUnsupported("writing files with the codec " + codec);
	}
	throw InvalidInputException("Codec [%s] is not available. Known codecs are bzip2, deflate, uncompressed, lz4, gzip, "
	                            "snappy, none.",
	                            name);
}

void PrepareParquet(ClientContext &context, WriteJob &job, const vector<Identifier> &names,
                    const child_list_t<LogicalType> &schema) {
	auto name = Option(job.options, "compression");
	if (name.empty()) {
		name = Option(job.options, "parquet.compression");
	}
	if (name.empty()) {
		name = SparkConfGet(context, "spark.sql.parquet.compression.codec");
	}
	auto codec = StringUtil::Lower(name);
	static const unordered_map<string, pair<string, string>> CODECS = {
	    {"none", {"uncompressed", ""}},    {"uncompressed", {"uncompressed", ""}}, {"snappy", {"snappy", ".snappy"}},
	    {"gzip", {"gzip", ".gz"}},         {"zstd", {"zstd", ".zstd"}},            {"brotli", {"brotli", ".br"}},
	    {"lz4_raw", {"lz4_raw", ".lz4raw"}}, {"lz4raw", {"lz4_raw", ".lz4raw"}}};
	auto found = CODECS.find(codec);
	if (found == CODECS.end()) {
		if (codec == "lz4" || codec == "lzo") {
			ThrowUnsupported("writing Parquet files with the codec " + codec);
		}
		throw InvalidInputException("Codec [%s] is not available. Available codecs are brotli, uncompressed, lzo, snappy, "
		                            "lz4_raw, none, zstd, lz4, gzip.",
		                            codec);
	}
	job.extension = found->second.second + ".parquet";
	auto &entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::COPY_FUNCTION_ENTRY,
	                                                         QualifiedName(Identifier(SYSTEM_CATALOG),
	                                                                       Identifier(DEFAULT_SCHEMA), Identifier("parquet"))))
	                  .Cast<CopyFunctionCatalogEntry>();
	job.copy = entry.function;
	CopyInfo info;
	info.is_from = false;
	info.format = "parquet";
	info.options[Identifier("codec")] = {Value(found->second.first)};
	// (the reader of Spark, and of the dialects, takes the dates and timestamps as they are)
	child_list_t<Value> metadata;
	metadata.emplace_back("org.apache.spark.version", Value("3.5.10"));
	metadata.emplace_back("org.apache.spark.sql.parquet.row.metadata", Value(TypeJson(LogicalType::STRUCT(schema))));
	info.options[Identifier("kv_metadata")] = {Value::STRUCT(std::move(metadata))};
	CopyFunctionBindInput input(info, job.copy->function_info);
	input.file_extension = "parquet";
	job.copy_data = job.copy->copy_to_bind(context, input, names, job.file_types);
	info.options[Identifier("codec")] = {Value("uncompressed")};
	CopyFunctionBindInput plain(info, job.copy->function_info);
	plain.file_extension = "parquet";
	job.plain_copy_data = job.copy->copy_to_bind(context, plain, names, job.file_types);
}

string SqlOptions(const OptionList &options) {
	vector<string> keys, values;
	for (auto &option : options) {
		// (the last of two values counts)
		auto key = StringUtil::Lower(option.first);
		for (idx_t i = 0; i < keys.size(); i++) {
			if (keys[i] == SparkSqlString(key)) {
				keys.erase(keys.begin() + NumericCast<int64_t>(i));
				values.erase(values.begin() + NumericCast<int64_t>(i));
				break;
			}
		}
		keys.push_back(SparkSqlString(key));
		values.push_back(SparkSqlString(option.second));
	}
	if (keys.empty()) {
		return "MAP([]::VARCHAR[], []::VARCHAR[])";
	}
	return "MAP([" + StringUtil::Join(keys, ", ") + "], [" + StringUtil::Join(values, ", ") + "])";
}

//! Binds a DuckDB expression over the columns c0, c1, ... of `table_index`
unique_ptr<Expression> BindSql(Binder &parent, ClientContext &context, const string &sql, TableIndex table_index,
                               const vector<LogicalType> &types) {
	Parser parser(ParserOptions::Builtin());
	parser.ParseQuery("SELECT " + sql);
	auto &node = parser.statements[0]->Cast<SelectStatement>().node->Cast<SelectNode>();
	auto binder = Binder::CreateBinder(context, &parent);
	vector<Identifier> names;
	for (idx_t i = 0; i < types.size(); i++) {
		names.emplace_back("c" + to_string(i));
	}
	binder->bind_context.AddGenericBinding(table_index, Identifier("__spark_rows"), names, types);
	WhereBinder expression_binder(*binder, context);
	expression_binder.target_type = LogicalType::INVALID;
	return expression_binder.Bind(node.select_list[0]);
}

//! `child`'s columns are the table's: the data columns, then the partition columns
unique_ptr<LogicalOperator> PlanJob(Binder &binder, ClientContext &context, shared_ptr<WriteJob> job,
                                    unique_ptr<LogicalOperator> child, vector<unique_ptr<Expression>> values,
                                    const vector<Identifier> &names) {
	vector<LogicalType> types;
	child_list_t<LogicalType> data;
	for (idx_t i = 0; i < values.size(); i++) {
		types.push_back(values[i]->GetReturnType());
		if (i < job->data_columns) {
			data.emplace_back(names[i], types[i]);
		}
	}
	SparkCheckWriteTypes(job->format, data);
	auto rows_index = binder.GenerateTableIndex();
	auto rows = make_uniq<LogicalProjection>(rows_index, std::move(values));
	rows->children.push_back(std::move(child));
	rows->ResolveOperatorTypes();
	auto columns = job->data_columns;
	vector<unique_ptr<Expression>> output;
	vector<string> fields, headers;
	for (idx_t i = 0; i < columns; i++) {
		fields.push_back(SparkSqlIdentifier(names[i].GetIdentifierName()) + " := c" + to_string(i));
		headers.push_back("h" + to_string(i) + " := " + SparkSqlString(names[i].GetIdentifierName()));
	}
	auto spark = string("\"system\".spark.");
	if (job->format == "parquet") {
		for (idx_t i = 0; i < columns; i++) {
			unique_ptr<Expression> value =
			    make_uniq<BoundColumnRefExpression>(types[i], ColumnBinding(rows_index, ProjectionIndex(i)));
			auto type = FileType(types[i]);
			job->file_types.push_back(type);
			if (types[i].id() == LogicalTypeId::TIMESTAMP && type.id() == LogicalTypeId::TIMESTAMP_TZ) {
				value = WallInstant(context, std::move(value));
			} else if (types[i].id() == LogicalTypeId::INTERVAL) {
				auto column = "CAST(c" + to_string(i) + " AS INTERVAL)";
				value = BindSql(binder, context,
				                type.id() == LogicalTypeId::INTEGER
				                    ? "CAST(\"system\".main.date_part('year', " + column +
				                          ") * 12 + \"system\".main.date_part('month', " + column + ") AS INTEGER)"
				                    : "CAST(\"system\".main.epoch_us(" + column + ") AS BIGINT)",
				                rows_index, types);
			}
			output.push_back(std::move(value));
		}
		vector<Identifier> data_names(names.begin(), names.begin() + NumericCast<int64_t>(columns));
		PrepareParquet(context, *job, data_names, data);
	} else {
		job->file_types.push_back(LogicalType::VARCHAR);
		if (!SparkIsHiveText(job->format) && HasOption(job->options, "lineSep")) {
			job->line_separator = Option(job->options, "lineSep");
			if (job->line_separator.empty()) {
				throw InvalidInputException("requirement failed: 'lineSep' cannot be an empty string.");
			}
		}
		job->gzip = !SparkIsHiveText(job->format) && !TextCodec(job->options).empty();
		job->extension = SparkIsHiveText(job->format) ? "" : job->format == "text" ? ".txt" : "." + job->format;
		if (job->gzip) {
			job->extension += ".gz";
		}
		if (job->format != "text" && !SparkIsHiveText(job->format)) {
			job->charset = StringUtil::Upper(Option(job->options, "encoding"));
			if (job->charset.empty()) {
				job->charset = StringUtil::Upper(Option(job->options, "charset"));
			}
			if (job->charset == "UTF-8" || job->charset == "UTF8") {
				job->charset.clear();
			}
			if (!job->charset.empty()) {
				SparkEncodeText(string(), job->charset, false); // (an unknown charset raises)
			}
			auto zone = Option(job->options, "timeZone");
			if (!zone.empty() && zone != SparkConfGet(context, "spark.sql.session.timeZone")) {
				ThrowUnsupported("writing " + job->format + " files in a timeZone other than the session's");
			}
		}
		string line = "c0";
		auto options = SqlOptions(job->options);
		if (SparkIsHiveText(job->format)) {
			line = SparkHiveLineSql(job->format, job->options,
			                        vector<LogicalType>(types.begin(), types.begin() + NumericCast<int64_t>(columns)));
		} else if (job->format == "json") {
			line = spark + "to_json(struct_pack(" + StringUtil::Join(fields, ", ") + "), " + options + ")";
		} else if (job->format == "csv") {
			line = spark + "to_csv(struct_pack(" + StringUtil::Join(fields, ", ") + "), " + options + ")";
			if (StringUtil::CIEquals(Option(job->options, "header"), "true")) {
				auto header = BindSql(binder, context, spark + "to_csv(struct_pack(" + StringUtil::Join(headers, ", ") +
				                                           "), " + options + ")",
				                      rows_index, types);
				job->header = ExpressionExecutor::EvaluateScalar(context, *header).ToString();
			}
		}
		output.push_back(BoundCastExpression::AddCastToType(context, BindSql(binder, context, line, rows_index, types),
		                                                    LogicalType::VARCHAR));
	}
	for (idx_t i = columns; i < types.size(); i++) {
		output.push_back(BoundCastExpression::AddCastToType(
		    context, BindSql(binder, context, spark + "as_string(c" + to_string(i) + ")", rows_index, types),
		    LogicalType::VARCHAR));
	}
	if (job->format != "parquet") {
		job->data_columns = 1;
	}
	auto result = make_uniq<LogicalSparkWrite>(binder.GenerateTableIndex(), std::move(job));
	result->expressions = std::move(output);
	result->children.push_back(std::move(rows));
	result->ResolveOperatorTypes();
	return std::move(result);
}

vector<unique_ptr<Expression>> ChildColumns(LogicalOperator &child) {
	child.ResolveOperatorTypes();
	auto bindings = child.GetColumnBindings();
	vector<unique_ptr<Expression>> result;
	for (idx_t i = 0; i < bindings.size(); i++) {
		result.push_back(make_uniq<BoundColumnRefExpression>(child.types[i], bindings[i]));
	}
	return result;
}

bool IsPartition(const vector<string> &partition_columns, const Identifier &name) {
	for (auto &column : partition_columns) {
		if (StringUtil::CIEquals(column, name.GetIdentifierName())) {
			return true;
		}
	}
	return false;
}

void CheckWritable(ClientContext &context, const string &format, const string &location) {
	if (format == "binaryfile") {
		throw InvalidInputException("[_LEGACY_ERROR_TEMP_2075] Write is not supported for binary file data source.");
	}
	if (!SparkIsFileFormat(format) || !StringUtil::StartsWith(location, "file:/")) {
		ThrowUnsupported("writing the files of " + location + " (" + format + ")");
	}
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	if (!dialect.has_value() || (*dialect != "spark" && *dialect != "spark_strict")) {
		ThrowUnsupported("writing a file-based table outside the Spark dialects");
	}
}

unique_ptr<LogicalOperator> PlanInsert(Binder &binder, ClientContext &context, LogicalInsert &insert) {
	auto &table = insert.table;
	auto job = make_shared_ptr<WriteJob>();
	job->format = SparkTableFormat(table.tags);
	auto location = SparkTag(table, "spark.location");
	CheckWritable(context, job->format, location);
	if (insert.return_chunk || insert.on_conflict_info.action_type != OnConflictAction::THROW) {
		ThrowUnsupported("RETURNING and ON CONFLICT for a file-based table");
	}
	job->path = SparkLocalPath(location);
	job->options = SparkTableOptions(table.tags);
	job->partition_columns = SparkMetaList(SparkTag(table, "spark.partition_columns"));
	job->table = table;
	job->static_values = SparkStaticPartitionValues(*insert.children[0]);
	string load;
	if (SparkFindMark(*insert.children[0], SPARK_LOAD_MARK, load)) {
		job->loads = true;
		job->load = SparkMetaPairs(load);
	}
	auto input = ChildColumns(*insert.children[0]);
	vector<unique_ptr<Expression>> values;
	vector<Identifier> names;
	for (auto &column : table.GetColumns().Physical()) {
		unique_ptr<Expression> value;
		if (insert.column_index_map.empty()) {
			value = std::move(input[column.StorageOid()]);
		} else {
			auto mapped = insert.column_index_map[column.Physical()];
			value = mapped == DConstants::INVALID_INDEX ? std::move(insert.bound_defaults[column.StorageOid()])
			                                            : input[mapped]->Copy();
		}
		if (value->GetReturnType() != column.Type()) {
			value = BoundCastExpression::AddCastToType(context, std::move(value), column.Type());
		}
		values.push_back(std::move(value));
		names.push_back(column.Name());
		job->data_columns += !IsPartition(job->partition_columns, column.Name());
	}
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			ThrowUnsupported("a constraint other than NOT NULL on a file-based table");
		}
		auto index = table.GetColumns().LogicalToPhysical(constraint->Cast<NotNullConstraint>().index).index;
		if (index < job->data_columns && job->format == "parquet") {
			job->not_null.emplace_back(index, table.name.GetIdentifierName() + "." + names[index].GetIdentifierName());
		}
	}
	auto child = std::move(insert.children[0]);
	if (job->loads) {
		child = make_uniq<LogicalEmptyResult>(std::move(child)); // (the files are taken as they are)
	}
	return PlanJob(binder, context, std::move(job), std::move(child), std::move(values), names);
}

unique_ptr<LogicalOperator> PlanCreate(Binder &binder, ClientContext &context, LogicalCreateTable &create) {
	auto &info = create.info->Base().Cast<CreateTableInfo>();
	auto tag = [&](const string &key) {
		auto entry = info.tags.find(key);
		return entry == info.tags.end() ? string() : entry->second;
	};
	auto job = make_shared_ptr<WriteJob>();
	job->format = SparkTableFormat(info.tags);
	auto location = tag("spark.location");
	CheckWritable(context, job->format, location);
	job->path = SparkLocalPath(location);
	job->options = SparkTableOptions(info.tags);
	job->partition_columns = SparkMetaList(tag("spark.partition_columns"));
	auto values = ChildColumns(*create.children[0]);
	vector<Identifier> names;
	idx_t i = 0;
	for (auto &column : info.columns.Logical()) {
		if (values[i]->GetReturnType() != column.Type()) {
			values[i] = BoundCastExpression::AddCastToType(context, std::move(values[i]), column.Type());
		}
		names.push_back(column.Name());
		job->data_columns += !IsPartition(job->partition_columns, column.Name());
		i++;
	}
	if (!job->partition_columns.empty()) {
		// the partition columns are the table's last, in the order of PARTITIONED BY
		vector<idx_t> order;
		for (idx_t k = 0; k < names.size(); k++) {
			if (!IsPartition(job->partition_columns, names[k])) {
				order.push_back(k);
			}
		}
		if (order.empty()) {
			throw BinderException("[ALL_PARTITION_COLUMNS_NOT_ALLOWED] Cannot use all columns for partition columns.");
		}
		for (auto &column : job->partition_columns) {
			for (idx_t k = 0; k < names.size(); k++) {
				if (StringUtil::CIEquals(names[k].GetIdentifierName(), column)) {
					order.push_back(k);
				}
			}
		}
		ColumnList columns;
		vector<unique_ptr<Expression>> ordered;
		vector<Identifier> ordered_names;
		for (auto k : order) {
			columns.AddColumn(info.columns.GetColumn(LogicalIndex(k)).Copy());
			ordered.push_back(std::move(values[k]));
			ordered_names.push_back(names[k]);
		}
		info.columns = std::move(columns);
		values = std::move(ordered);
		names = std::move(ordered_names);
	}
	job->schema = create.schema;
	job->create = std::move(create.info);
	return PlanJob(binder, context, std::move(job), std::move(create.children[0]), std::move(values), names);
}

//===----------------------------------------------------------------------===//
// INSERT OVERWRITE DIRECTORY 'path' USING format OPTIONS (...) query: the tokenizer writes
// COPY (query) TO 'path' (FORMAT spark_files, ...)
//===----------------------------------------------------------------------===//

BoundStatement DirectoryPlan(Binder &binder, CopyStatement &statement) {
	auto &context = binder.context;
	auto &info = *statement.info;
	auto job = make_shared_ptr<WriteJob>();
	auto option = [&](const char *name) {
		auto parsed = info.parsed_options.find(Identifier(name));
		if (parsed != info.parsed_options.end() && parsed->second) {
			return parsed->second->Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
		}
		auto found = info.options.find(Identifier(name));
		return found == info.options.end() || found->second.empty() ? string() : found->second[0].ToString();
	};
	job->format = StringUtil::Lower(option("spark_format"));
	job->options = SparkMetaPairs(option("spark_options"));
	if (job->format == "hive") {
		if (!SparkHiveSupport(&context)) {
			throw BinderException("[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT] INSERT OVERWRITE DIRECTORY with the Hive "
			                      "format is not supported, if you want to enable it, please set "
			                      "\"spark.sql.catalogImplementation\" to \"hive\".");
		}
		auto storage = SparkHiveStorageOf(context, job->options, true);
		job->format = storage.Format();
		job->options = storage.properties;
	} else {
		SparkCheckDataSource(job->format);
	}
	auto location = info.file_path;
	job->path = SparkLocalPath(location);
	CheckWritable(context, job->format, "file:" + job->path);
	job->overwrite_directory = true;
	auto query = binder.Bind(*info.select_statement);
	SparkCheckOverwrite(*query.plan, job->path, string());
	auto values = ChildColumns(*query.plan);
	job->data_columns = values.size();
	BoundStatement result;
	result.names = {Identifier("Count")};
	result.types = {LogicalType::BIGINT};
	result.plan = PlanJob(binder, context, std::move(job), std::move(query.plan), std::move(values), query.names);
	auto &properties = binder.GetStatementProperties();
	properties.return_type = StatementReturnType::CHANGED_ROWS;
	return result;
}

unique_ptr<Expression> MarkBind(FunctionBindExpressionInput &input, bool value, const string &mark) {
	string text = mark;
	for (auto &child : input.children) {
		text += ExpressionExecutor::EvaluateScalar(input.context, *child).ToString();
	}
	auto result = make_uniq<BoundConstantExpression>(Value::BOOLEAN(value));
	result->SetAlias(Identifier(text));
	return std::move(result);
}

unique_ptr<Expression> OverwriteMarkBind(FunctionBindExpressionInput &input) {
	return MarkBind(input, true, SPARK_OVERWRITE_MARK);
}

unique_ptr<Expression> LoadMarkBind(FunctionBindExpressionInput &input) {
	return MarkBind(input, true, SPARK_LOAD_MARK);
}

unique_ptr<Expression> OverwriteProbeBind(FunctionBindExpressionInput &input) {
	return MarkBind(input, false, SPARK_OVERWRITE_PROBE);
}

void NeverRuns(DataChunk &, ExpressionState &, Vector &) {
	throw InternalException("a mark of INSERT OVERWRITE was executed");
}

void CollectFiles(LogicalOperator &plan, vector<string> &files) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = plan.Cast<LogicalGet>();
		auto name = get.function.GetName().GetIdentifierName();
		if (name == "read_parquet") {
			for (auto &file : get.bind_data->Cast<MultiFileBindData>().file_list->GetAllFiles()) {
				files.push_back(file.path);
			}
		} else if (name == "spark_read_records") {
			auto &names = SparkRecordScanFiles(*get.bind_data);
			files.insert(files.end(), names.begin(), names.end());
		}
	}
	for (auto &child : plan.children) {
		CollectFiles(*child, files);
	}
}

} // namespace

bool SparkFindMark(LogicalOperator &plan, const string &mark, string &text) {
	bool found = false;
	std::function<void(Expression &)> search = [&](Expression &expr) {
		auto &alias = expr.GetAlias().GetIdentifierName();
		if (!found && StringUtil::StartsWith(alias, mark)) {
			found = true;
			text = alias.substr(mark.size());
		}
		ExpressionIterator::EnumerateChildren(expr, search);
	};
	for (auto &expr : plan.expressions) {
		search(*expr);
	}
	for (auto &child : plan.children) {
		found = found || SparkFindMark(*child, mark, text);
	}
	return found;
}

string SparkBeginOverwriteSql(const string &table_id, const string &spec, bool dynamic) {
	return "SELECT \"system\".spark.spark_begin_overwrite(" + SparkSqlString(table_id) + ", " + SparkSqlString(spec) + ", " +
	       (dynamic ? "true" : "false") + ") AS \"Count\"";
}

bool SparkDynamicOverwrite(ClientContext &context, const CatalogEntry &table, const string &spec) {
	if (SparkIsHiveText(SparkTableFormat(table.tags))) {
		return true; // (Hive replaces what is there when the new files are written)
	}
	auto mode = SparkIsHiveTable(table.tags) ? string("DYNAMIC")
	                                         : SparkConfGet(context, "spark.sql.sources.partitionOverwriteMode");
	auto options = SparkMetaPairs(SparkTag(table, "spark.options"));
	if (HasOption(options, "partitionOverwriteMode")) {
		mode = Option(options, "partitionOverwriteMode");
	}
	return StringUtil::CIEquals(mode, "DYNAMIC") &&
	       SparkMetaPairs(spec).size() < SparkMetaList(SparkTag(table, "spark.partition_columns")).size();
}

void SparkCheckHivePartitions(ClientContext &context, const InsertionOrderPreservingMap<string> &tags,
                              const vector<pair<string, string>> &static_values) {
	auto partition_tag = tags.find("spark.partition_columns");
	if (partition_tag == tags.end() || SparkTableFormat(tags) == "parquet") {
		return;
	}
	bool dynamic = false;
	for (auto &column : SparkMetaList(partition_tag->second)) {
		bool found = false;
		for (auto &item : static_values) {
			found = found || StringUtil::CIEquals(item.first, column);
		}
		if (found && dynamic) {
			throw InvalidInputException("Dynamic partition cannot be the parent of a static "
			                            "partition.");
		}
		dynamic = dynamic || !found;
	}
	if (dynamic && static_values.empty() &&
	    !StringUtil::CIEquals(SparkConfGet(context, "hive.exec.dynamic.partition.mode"), "nonstrict")) {
		throw InvalidInputException("Dynamic partition strict mode requires at least one static "
		                            "partition column. To turn this off set hive.exec.dynamic.partition.mode=nonstrict");
	}
}

void SparkCheckOverwrite(LogicalOperator &plan, const string &path, const string &table) {
	vector<string> files;
	CollectFiles(plan, files);
	for (auto &file : files) {
		if (file == path || StringUtil::StartsWith(file, path + "/")) {
			if (table.empty()) {
				throw BinderException("[UNSUPPORTED_OVERWRITE.PATH] Can't overwrite the target that is also being read from. "
				                      "The target path is \"file:%s\".",
				                      path);
			}
			throw BinderException("[UNSUPPORTED_OVERWRITE.TABLE] Can't overwrite the target that is also being read from. "
			                      "The target table is %s.",
			                      table);
		}
	}
}

void SparkCheckWriteTypes(const string &format, const child_list_t<LogicalType> &schema) {
	if (format != "parquet") {
		SparkCheckRecordTypes(format, schema);
		return;
	}
	for (auto &column : schema) {
		if (TypeVisitor::Contains(column.second, LogicalTypeId::SQLNULL)) {
			throw BinderException("[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The Parquet datasource doesn't support the column "
			                      "`%s` of the type \"%s\".",
			                      column.first.GetIdentifierName(), SparkTypeSQL(column.second));
		}
		int start, end;
		if (column.second.id() == LogicalTypeId::INTERVAL && !SparkIntervalRange(column.second, start, end)) {
			throw BinderException("[UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE] The Parquet datasource doesn't support the column "
			                      "`%s` of the type \"%s\".",
			                      column.first.GetIdentifierName(), SparkTypeSQL(column.second));
		}
		if (column.second.id() != LogicalTypeId::INTERVAL && TypeVisitor::Contains(column.second, LogicalTypeId::INTERVAL)) {
			ThrowUnsupported("writing Parquet files with nested INTERVAL values");
		}
	}
}

void SparkWriteFilesPlan(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> &plan) {
	if (plan->type == LogicalOperatorType::LOGICAL_INSERT) {
		auto &insert = plan->Cast<LogicalInsert>();
		if (!SparkHasTag(insert.table, "spark.location")) {
			return;
		}
		string spec;
		bool probe = SparkFindMark(*plan, SPARK_OVERWRITE_PROBE, spec);
		plan = PlanInsert(binder, context, insert);
		if (probe) {
			// the INSERT that INSERT OVERWRITE only binds, before it deletes anything
			vector<unique_ptr<Expression>> count;
			count.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
			auto nothing = make_uniq<LogicalProjection>(plan->GetTableIndex()[0], std::move(count));
			nothing->children.push_back(make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()));
			nothing->ResolveOperatorTypes();
			plan = std::move(nothing);
		}
		return;
	}
	if (plan->type == LogicalOperatorType::LOGICAL_CREATE_TABLE) {
		auto &create = plan->Cast<LogicalCreateTable>();
		auto &info = create.info->Base();
		if (create.children.empty() || info.tags.find("spark.location") == info.tags.end()) {
			return;
		}
		if (create.schema.GetEntry(create.schema.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY,
		                           info.Cast<CreateTableInfo>().GetQualifiedName().Name())) {
			return; // IF NOT EXISTS, or DuckDB's error
		}
		plan = PlanCreate(binder, context, create);
		return;
	}
	for (auto &child : plan->children) {
		SparkWriteFilesPlan(binder, context, child);
	}
}

void RegisterSparkWrite(ExtensionLoader &loader) {
	ScalarFunction begin(Identifier("spark_begin_overwrite"),
	                     {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN}, LogicalType::BIGINT,
	                     BeginOverwriteFunction);
	begin.SetVolatile();
	loader.RegisterFunction(begin);
	ScalarFunction mark(Identifier("spark_file_overwrite"), {LogicalType::VARCHAR}, LogicalType::BOOLEAN, NeverRuns);
	mark.SetBindExpressionCallback(OverwriteMarkBind);
	ScalarFunction load(Identifier("spark_load_mark"), {LogicalType::VARCHAR}, LogicalType::BOOLEAN, NeverRuns);
	load.SetBindExpressionCallback(LoadMarkBind);
	loader.RegisterFunction(load);
	loader.RegisterFunction(mark);
	ScalarFunction probe(Identifier("spark_overwrite_probe"), {LogicalType::VARCHAR}, LogicalType::BOOLEAN, NeverRuns);
	probe.SetBindExpressionCallback(OverwriteProbeBind);
	loader.RegisterFunction(probe);
	CopyFunction directory(Identifier("spark_files"));
	directory.plan = DirectoryPlan;
	// (COPY finds its formats in the default schema)
	CreateCopyFunctionInfo info(std::move(directory));
	info.SetQualifiedName(QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier("spark_files")));
	info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	auto &db = loader.GetDatabaseInstance();
	Catalog::GetSystemCatalog(db).CreateCopyFunction(CatalogTransaction::GetSystemTransaction(db), info);
}

} // namespace duckdb
