//===----------------------------------------------------------------------===//
// Spark catalog metadata and catalog commands.
//
// The metadata store (decided in phase 5 with the DuckDB engine expert; see the PR and README "How it works"):
//  - comments of tables, views and columns are DuckDB's own comments;
//  - facts fixed when an object is created are tags of its catalog entry (`spark.id`, `spark.provider`,
//    `spark.options`, `spark.partition_columns`, `spark.tblproperties`, `spark.view_text`, ...): serialized with the
//    entry and copied by every ALTER, so they follow RENAME / ADD COLUMN / ... and disappear with DROP;
//  - values that change later (SET / UNSET TBLPROPERTIES, registered partitions, database properties and comments)
//    are rows of a hidden table `<database>.__spark.meta` keyed by the entry's `spark.id` (temporary objects:
//    `temp.__spark.meta`), written in the same statement (one MultiStatement, one transaction) as the change.
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"
#include "spark_catalog.hpp"
#include "spark_files.hpp"
#include "spark_hive.hpp"
#include "spark_write.hpp"
#include "spark_text_files.hpp"

#include "duckdb/main/database_manager.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_alter.hpp"
#include "duckdb/planner/operator/logical_create.hpp"
#include "duckdb/planner/operator/logical_drop.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include <algorithm>

namespace duckdb {

bool SparkHasTag(const CatalogEntry &entry, const string &key);

//===----------------------------------------------------------------------===//
// The JSON subset the tokenizer writes: arrays of strings and arrays of [key, value] string pairs
//===----------------------------------------------------------------------===//
namespace {

struct JsonReader {
	const string &text;
	idx_t pos = 0;

	explicit JsonReader(const string &text_p) : text(text_p) {
	}
	void Space() {
		while (pos < text.size() && StringUtil::CharacterIsSpace(text[pos])) {
			pos++;
		}
	}
	bool Consume(char c) {
		Space();
		if (pos < text.size() && text[pos] == c) {
			pos++;
			return true;
		}
		return false;
	}
	void Expect(char c) {
		if (!Consume(c)) {
			throw InternalException("spark metadata: malformed value %s", text);
		}
	}
	string String() {
		Expect('"');
		string out;
		while (pos < text.size() && text[pos] != '"') {
			char c = text[pos++];
			if (c != '\\' || pos >= text.size()) {
				out += c;
				continue;
			}
			char e = text[pos++];
			switch (e) {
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
				auto code = std::stoi(text.substr(pos, 4), nullptr, 16);
				out += static_cast<char>(code);
				pos += 4;
				break;
			}
			default:
				out += e;
			}
		}
		Expect('"');
		return out;
	}
};

} // namespace

vector<string> SparkMetaList(const string &json) {
	vector<string> result;
	if (json.empty()) {
		return result;
	}
	JsonReader reader(json);
	reader.Expect('[');
	if (reader.Consume(']')) {
		return result;
	}
	do {
		result.push_back(reader.String());
	} while (reader.Consume(','));
	reader.Expect(']');
	return result;
}

vector<pair<string, string>> SparkMetaPairs(const string &json) {
	vector<pair<string, string>> result;
	if (json.empty()) {
		return result;
	}
	JsonReader reader(json);
	reader.Expect('[');
	if (reader.Consume(']')) {
		return result;
	}
	do {
		reader.Expect('[');
		auto key = reader.String();
		reader.Expect(',');
		auto value = reader.String();
		reader.Expect(']');
		result.emplace_back(std::move(key), std::move(value));
	} while (reader.Consume(','));
	reader.Expect(']');
	return result;
}

static string JsonQuote(const string &value) {
	string out = "\"";
	for (auto c : value) {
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
		default:
			if (static_cast<unsigned char>(c) < 0x20) {
				char buffer[8];
				snprintf(buffer, sizeof(buffer), "\\u%04x", static_cast<unsigned char>(c));
				out += buffer;
			} else {
				out += c;
			}
		}
	}
	return out + "\"";
}

string SparkMetaListJson(const vector<string> &values) {
	string out = "[";
	for (idx_t i = 0; i < values.size(); i++) {
		out += (i ? "," : "") + JsonQuote(values[i]);
	}
	return out + "]";
}

string SparkMetaPairsJson(const vector<pair<string, string>> &values) {
	string out = "[";
	for (idx_t i = 0; i < values.size(); i++) {
		out += string(i ? "," : "") + "[" + JsonQuote(values[i].first) + "," + JsonQuote(values[i].second) + "]";
	}
	return out + "]";
}

//===----------------------------------------------------------------------===//
// CREATE: the tokenizer's SPARK_META clause into tags and comments
//===----------------------------------------------------------------------===//

//! Spark's data source tables put the partition columns last, in the order of PARTITIONED BY
static void MovePartitionColumnsLast(CreateTableInfo &table, const vector<string> &partition_columns) {
	auto &columns = table.columns;
	if (columns.LogicalColumnCount() == 0 || partition_columns.empty()) {
		return;
	}
	vector<idx_t> order;
	vector<bool> is_partition(columns.LogicalColumnCount(), false);
	vector<idx_t> partition_order;
	for (auto &name : partition_columns) {
		bool found = false;
		for (auto &column : columns.Logical()) {
			if (StringUtil::CIEquals(column.Name().GetIdentifierName(), name)) {
				found = true;
				auto index = column.Logical().index;
				if (!is_partition[index]) {
					is_partition[index] = true;
					partition_order.push_back(index);
				}
				break;
			}
		}
		if (!found) {
			vector<string> names;
			for (auto &column : columns.Logical()) {
				names.push_back(column.Name().GetIdentifierName());
			}
			throw BinderException("[COLUMN_NOT_DEFINED_IN_TABLE] partition column `%s` is not defined in table "
			                      "`spark_catalog`.`default`.`%s`, defined table columns are: `%s`.",
			                      name, table.GetQualifiedName().Name().GetIdentifierName(),
			                      StringUtil::Join(names, "`, `"));
		}
	}
	for (idx_t i = 0; i < is_partition.size(); i++) {
		if (!is_partition[i]) {
			order.push_back(i);
		}
	}
	order.insert(order.end(), partition_order.begin(), partition_order.end());
	bool unchanged = true;
	for (idx_t i = 0; i < order.size(); i++) {
		unchanged = unchanged && order[i] == i;
	}
	if (unchanged) {
		return;
	}
	for (auto &constraint : table.constraints) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			return; // a constraint that names columns by position other than NOT NULL: keep the written order
		}
	}
	vector<idx_t> new_position(order.size());
	ColumnList reordered;
	for (idx_t i = 0; i < order.size(); i++) {
		new_position[order[i]] = i;
		reordered.AddColumn(columns.GetColumn(LogicalIndex(order[i])).Copy());
	}
	for (auto &constraint : table.constraints) {
		auto &not_null = constraint->Cast<NotNullConstraint>();
		not_null.index = LogicalIndex(new_position[not_null.index.index]);
	}
	table.columns = std::move(reordered);
}

void SparkApplyCreateMeta(CreateInfo &info, const vector<pair<string, string>> &items) {
	info.tags[SPARK_TAG_ID] = UUID::ToString(UUID::GenerateRandomUUID());
	info.tags[SPARK_TAG_CREATED] = to_string(Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp()));
	for (auto &item : items) {
		auto &key = item.first;
		auto &value = item.second;
		if (key == "comment") {
			info.comment = Value(value);
		} else if (key == "column_comments") {
			for (auto &column_comment : SparkMetaPairs(value)) {
				Identifier name(column_comment.first);
				if (info.type == CatalogType::TABLE_ENTRY) {
					auto &table = info.Cast<CreateTableInfo>();
					if (table.columns.ColumnExists(name)) {
						table.columns.GetColumnMutable(name).SetComment(Value(column_comment.second));
					}
				}
			}
			if (info.type == CatalogType::VIEW_ENTRY) {
				// a view's column comments (DuckDB keys its own by the query's names, not the view's column list)
				info.tags["spark.column_comments"] = value;
			}
		} else if (key == "options") {
			// OPTIONS (path '...') is the table's location
			vector<pair<string, string>> options;
			for (auto &option : SparkMetaPairs(value)) {
				if (StringUtil::CIEquals(option.first, "path")) {
					info.tags["spark.location"] = option.second;
				} else {
					options.push_back(option);
				}
			}
			if (!options.empty()) {
				info.tags["spark.options"] = SparkMetaPairsJson(options);
			}
		} else {
			info.tags["spark." + key] = value;
		}
	}
	auto location = info.tags.find("spark.location");
	if (location != info.tags.end() && StringUtil::StartsWith(location->second, "/")) {
		location->second = "file:" + location->second;
	}
	if (info.type == CatalogType::TABLE_ENTRY) {
		auto partitions = info.tags.find("spark.partition_columns");
		if (partitions != info.tags.end() && info.tags.find("spark.infer_schema") != info.tags.end()) {
			throw BinderException("[SPECIFY_PARTITION_IS_NOT_ALLOWED] It is not allowed to specify partition columns when "
			                      "the table schema is not defined. When the table schema is not provided, schema and "
			                      "partition columns will be inferred.");
		}
		if (partitions != info.tags.end()) {
			MovePartitionColumnsLast(info.Cast<CreateTableInfo>(), SparkMetaList(partitions->second));
		}
		if (info.tags.find("spark.provider") != info.tags.end()) {
			// CREATE TABLE ... USING stores the data columns as nullable (CreateDataSourceTableCommand: the relation's
			// schema is asNullable); only a partition column keeps its NOT NULL
			auto &table = info.Cast<CreateTableInfo>();
			auto partition_names = SparkMetaList(partitions == info.tags.end() ? string() : partitions->second);
			vector<unique_ptr<Constraint>> kept;
			for (auto &constraint : table.constraints) {
				if (constraint->type == ConstraintType::NOT_NULL) {
					auto &column = table.columns.GetColumn(constraint->Cast<NotNullConstraint>().index);
					bool partition = false;
					for (auto &name : partition_names) {
						partition = partition || StringUtil::CIEquals(name, column.Name().GetIdentifierName());
					}
					if (!partition) {
						continue;
					}
				}
				kept.push_back(std::move(constraint));
			}
			table.constraints = std::move(kept);
		}
	}
}

//! spark_strict: a data source name (DataSource.lookupDataSource, a Spark distribution without extra packages). The
//! lenient dialect keeps a table of an unknown source, so that `USING delta` runs on DuckDB's storage
void SparkCheckDataSource(const string &provider) {
	auto name = StringUtil::Lower(provider);
	static const unordered_set<string> SOURCES = {"parquet", "orc",  "csv",    "json",   "text",    "binaryfile",
	                                              "noop",    "rate", "libsvm", "socket", "console", "image",
	                                              "rate-micro-batch"};
	if (SOURCES.count(name) || StringUtil::StartsWith(provider, "org.apache.spark.") ||
	    provider == "com.databricks.spark.csv") {
		return;
	}
	if (name == "jdbc") {
		throw ParserException("[UNSUPPORTED_FEATURE] The feature is not supported: a table of another database (USING "
		                      "jdbc): out of scope of the Spark dialects "
		                      "(docs/plans/full-parity-then-performance.md, section 2).");
	}
	if (name == "avro" || provider == "com.databricks.spark.avro") {
		throw ParserException("[_LEGACY_ERROR_TEMP_1139] Failed to find data source: %s. Avro is built-in but external "
		                      "data source module since Spark 2.4. Please deploy the application as per the deployment "
		                      "section of Apache Avro Data Source Guide.",
		                      provider);
	}
	if (name == "kafka") {
		throw ParserException("[_LEGACY_ERROR_TEMP_1140] Failed to find data source: %s. Please deploy the application "
		                      "as per the deployment section of Structured Streaming + Kafka Integration Guide.",
		                      provider);
	}
	throw ParserException("[DATA_SOURCE_NOT_FOUND] Failed to find the data source: %s. Please find packages at "
	                      "`https://spark.apache.org/third-party-projects.html`.",
	                      provider);
}

//===----------------------------------------------------------------------===//
// Tables with a LOCATION (or OPTIONS (path ...)): Spark reads and writes the files there, which the dialects do not
// (plan section 2, D1). The definition is kept for SHOW CREATE TABLE, DESCRIBE, ...; the data is never the empty table
// DuckDB would hold in its place.
//===----------------------------------------------------------------------===//
[[noreturn]] static void ThrowLocationTable(const string &what) {
	throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: %s (see README, \"Files\").", what);
}

//! Whether a local directory holds a data file (Spark skips names that start with _ or .), or the path is a file
static bool HasDataFiles(FileSystem &fs, const string &path, idx_t depth = 0) {
	if (!fs.DirectoryExists(path)) {
		return depth == 0 && fs.FileExists(path);
	}
	bool found = false;
	vector<string> directories;
	fs.ListFiles(path, [&](const string &name, bool is_directory) {
		if (name.empty() || name[0] == '.' || (name[0] == '_' && name.find('=') == string::npos)) {
			return;
		}
		if (is_directory) {
			directories.push_back(fs.JoinPath(path, name));
		} else {
			found = true;
		}
	});
	for (auto &directory : directories) {
		found = found || (depth < 64 && HasDataFiles(fs, directory, depth + 1));
	}
	return found;
}

//! Whether files exist at a LOCATION: a local path (`/x`, `file:/x`, `file:///x`); the files of another file system are
//! not looked at (nothing reads them)
static bool LocationHasFiles(ClientContext &context, const string &location) {
	auto path = StringUtil::StartsWith(location, "file:/") ? location.substr(5) : location;
	if (!StringUtil::StartsWith(path, "/")) {
		return false;
	}
	while (StringUtil::StartsWith(path, "//")) {
		path = path.substr(1);
	}
	try {
		return HasDataFiles(FileSystem::GetFileSystem(context), path);
	} catch (const std::exception &) {
		return false; // no access (enable_external_access, permissions)
	}
}

static void CheckLocationTable(optional_ptr<const CatalogEntry> table) {
	if (table && table->type == CatalogType::TABLE_ENTRY && table->tags.find("spark.location") != table->tags.end()) {
		ThrowLocationTable("reading or writing the file-based table `" + table->name.GetIdentifierName() +
		                   "` (its LOCATION is " + table->tags.at("spark.location") + ")");
	}
}

static bool IsFileTable(const CreateInfo &info) {
	auto provider = info.tags.find("spark.provider");
	return provider != info.tags.end() && SparkIsFileFormat(SparkTableFormat(info.tags));
}

//! The statement writes the files of the table: a pass before the optimizers plans it, in the Spark dialects
static void CheckCanWrite(Binder &binder, ClientContext &context, optional_ptr<const CatalogEntry> table) {
	auto &config = ClientConfig::GetConfig(context);
	if (!config.current_dialect.has_value() ||
	    (*config.current_dialect != "spark" && *config.current_dialect != "spark_strict") || !Settings::Get<EnableOptimizerSetting>(context)) {
		CheckLocationTable(table);
		ThrowLocationTable("writing files outside the Spark dialects, or without the optimizer");
	}
	// (the files may change between two executions of a prepared statement)
	binder.SetAlwaysRequireRebind();
}

string SparkDatabaseName(const string &schema);

static void CheckLocationCreate(Binder &binder, ClientContext &context, LogicalCreateTable &create) {
	auto &info = create.info->Base();
	auto all_partitions = info.tags.find("spark.partition_columns");
	if (all_partitions != info.tags.end() &&
	    SparkMetaList(all_partitions->second).size() == info.Cast<CreateTableInfo>().columns.LogicalColumnCount()) {
		throw BinderException("[ALL_PARTITION_COLUMNS_NOT_ALLOWED] Cannot use all columns for partition columns.");
	}
	auto provider = info.tags.find("spark.provider");
	if (provider != info.tags.end()) {
		auto format = SparkTableFormat(info.tags);
		if (SparkIsHiveTable(info.tags)) {
			child_list_t<LogicalType> schema;
			for (auto &column : info.Cast<CreateTableInfo>().columns.Logical()) {
				schema.emplace_back(column.Name(), column.Type());
			}
			SparkCheckHiveTypes("`spark_catalog`.`" + SparkDatabaseName(create.schema.name.GetIdentifierName()) + "`.`" +
			                        StringUtil::Lower(info.Cast<CreateTableInfo>().GetQualifiedName().Name().GetIdentifierName()) +
			                        "`",
			                    schema, format == "hivetext");
			if (!create.children.empty()) {
				SparkCheckHivePartitions(context, info.tags, {});
				for (auto &column : schema) {
					if (format == "hivecsv" && column.second.id() != LogicalTypeId::VARCHAR) {
						ThrowLocationTable("CREATE TABLE AS SELECT with OpenCSVSerde and columns other than STRING");
					}
				}
			}
		}
		if (format == "text" || format == "csv") {
			auto partition_tag = info.tags.find("spark.partition_columns");
			auto partitions = SparkMetaList(partition_tag == info.tags.end() ? string() : partition_tag->second);
			child_list_t<LogicalType> schema;
			for (auto &column : info.Cast<CreateTableInfo>().columns.Logical()) {
				bool partition = false;
				for (auto &name : partitions) {
					partition = partition || StringUtil::CIEquals(name, column.Name().GetIdentifierName());
				}
				if (!partition) {
					schema.emplace_back(column.Name(), column.Type());
				}
			}
			SparkCheckRecordTypes(format, schema);
		}
	}
	auto location = info.tags.find("spark.location");
	if (location == info.tags.end()) {
		return;
	}
	if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT &&
	    create.schema.GetEntry(create.schema.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY,
	                           info.Cast<CreateTableInfo>().GetQualifiedName().Name())) {
		return; // IF NOT EXISTS: nothing is created
	}
	if (!create.children.empty()) {
		CheckCanWrite(binder, context, nullptr);
		auto path = SparkLocalPath(location->second);
		auto &fs = FileSystem::GetFileSystem(context);
		bool empty = true;
		if (fs.DirectoryExists(path)) {
			fs.ListFiles(path, [&](const string &, bool) { empty = false; });
		}
		if (!empty && !SparkConfBool(context, "spark.sql.legacy.allowNonEmptyLocationInCTAS")) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1241] CREATE-TABLE-AS-SELECT cannot create table with location to a "
			                      "non-empty directory file:%s. To allow overwriting the existing non-empty directory, set "
			                      "'spark.sql.legacy.allowNonEmptyLocationInCTAS' to true.",
			                      path);
		}
		return;
	}
	if (!IsFileTable(info) && LocationHasFiles(context, location->second)) {
		auto serde = info.tags.find("spark.hive_serde");
		if (serde != info.tags.end()) {
			ThrowLocationTable("CREATE TABLE over existing files with the SerDe " + serde->second);
		}
		ThrowLocationTable("CREATE TABLE over the existing files of " + location->second);
	}
}

static vector<SparkFilePartition> RegisteredPartitions(ClientContext &context, const CatalogEntry &table);

//! A bound scan of a table with a LOCATION becomes a scan of its files (the DuckDB table behind it is empty)
static void ReplaceLocationScan(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> &plan) {
	auto &get = plan->Cast<LogicalGet>();
	auto entry = get.GetTable();
	if (!entry || entry->type != CatalogType::TABLE_ENTRY || !SparkHasTag(*entry, "spark.location")) {
		return;
	}
	auto &table = entry->Cast<TableCatalogEntry>();
	auto location = SparkTag(table, "spark.location");
	auto format = SparkTableFormat(table.tags);
	if (!SparkIsFileFormat(format) || !StringUtil::StartsWith(location, "file:/")) {
		CheckLocationTable(&table);
	}
	child_list_t<LogicalType> schema;
	for (auto &column : table.GetColumns().Logical()) {
		schema.emplace_back(column.Name(), column.Type());
	}
	auto partition_columns = SparkMetaList(SparkTag(table, "spark.partition_columns"));
	vector<SparkFilePartition> registered;
	if (!partition_columns.empty()) {
		registered = RegisteredPartitions(context, table);
	}
	auto ref = SparkQueryRef(SparkFileTableSql(context, format, location, SparkTableOptions(table.tags),
	                                           schema, partition_columns, registered));
	auto scan_binder = Binder::CreateBinder(context, &binder);
	auto bound = scan_binder->Bind(*ref);
	// (the files may change between two executions of a prepared statement)
	binder.SetAlwaysRequireRebind();
	auto bindings = bound.plan->GetColumnBindings();
	vector<unique_ptr<Expression>> expressions;
	for (auto &index : get.GetColumnIds()) {
		if (index.IsVirtualColumn()) {
			if (index.GetPrimaryIndex() != COLUMN_IDENTIFIER_EMPTY) {
				ThrowLocationTable("rowid of the file-based table `" + table.name.GetIdentifierName() + "`");
			}
			expressions.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
			continue;
		}
		auto column = index.GetPrimaryIndex();
		unique_ptr<Expression> value = make_uniq<BoundColumnRefExpression>(bound.types[column], bindings[column]);
		if (bound.types[column] == LogicalType::VARCHAR && schema[column].second.id() == LogicalTypeId::VARCHAR &&
		    schema[column].second != LogicalType::VARCHAR) {
			value = SparkFileText(std::move(value), schema[column].second);
		} else if (bound.types[column] != schema[column].second) {
			value = BoundCastExpression::AddCastToType(context, std::move(value), schema[column].second);
		}
		value->SetAlias(schema[column].first);
		expressions.push_back(std::move(value));
	}
	auto projection = make_uniq<LogicalProjection>(get.table_index, std::move(expressions));
	projection->children.push_back(std::move(bound.plan));
	plan = std::move(projection);
}

//===----------------------------------------------------------------------===//
// ALTER TABLE t ADD COLUMNS of a partitioned table
//===----------------------------------------------------------------------===//

//! Spark adds the columns before the partition columns, which stay the last ones (AlterTableAddColumnsCommand); DuckDB
//! appends them. After DuckDB's own ALTER each partition column is moved behind the new column: added under another
//! name, filled from the old one (ALTER ... TYPE ... USING), the old one dropped and its name, default, NOT NULL and
//! comment given to the new one. One statement, so all of it or nothing.
static void AddColumnBeforePartitions(ClientContext &context, AlterInfo &info) {
	auto &name = info.GetQualifiedName();
	auto &catalog = Catalog::GetCatalog(context, name.Catalog());
	catalog.Alter(context, info);
	auto lookup = [&]() {
		return Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, name), OnEntryNotFound::RETURN_NULL);
	};
	auto entry = lookup();
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return;
	}
	auto partitions = SparkMetaList(SparkTag(*entry, "spark.partition_columns"));
	auto &table = entry->Cast<TableCatalogEntry>();
	auto &columns = table.GetColumns();
	auto count = columns.LogicalColumnCount();
	if (partitions.empty() || count <= partitions.size() ||
	    !StringUtil::CIEquals(columns.GetColumn(LogicalIndex(count - 1 - partitions.size())).Name().GetIdentifierName(),
	                          partitions[0])) {
		return; // (no column was added: IF NOT EXISTS)
	}
	for (auto &constraint : table.GetConstraints()) {
		if (constraint->type != ConstraintType::NOT_NULL) {
			return; // a constraint DuckDB's own syntax made: its columns cannot be dropped
		}
	}
	struct Partition {
		ColumnDefinition column;
		bool not_null;
	};
	vector<Partition> moved;
	for (auto &partition : partitions) {
		auto &column = columns.GetColumn(Identifier(partition));
		bool not_null = false;
		for (auto &constraint : table.GetConstraints()) {
			not_null = not_null || constraint->Cast<NotNullConstraint>().index == column.Logical();
		}
		moved.push_back(Partition {column.Copy(), not_null});
	}
	AlterEntryData data(name, OnEntryNotFound::THROW_EXCEPTION);
	auto alter = [&](AlterInfo &step) {
		catalog.Alter(context, step);
	};
	for (auto &partition : moved) {
		auto column = partition.column.Name();
		Identifier fresh("__spark_partition_" + column.GetIdentifierName());
		AddColumnInfo add(data, ColumnDefinition(fresh, partition.column.Type()), false, AddColumnConstraints());
		alter(add);
		ChangeColumnTypeInfo fill(data, {fresh}, partition.column.Type(), make_uniq<ColumnRefExpression>(column));
		alter(fill);
		RemoveColumnInfo remove(data, column.GetIdentifierName(), false, false);
		alter(remove);
		RenameColumnInfo rename(data, fresh, column);
		alter(rename);
		if (partition.column.HasDefaultValue()) {
			SetDefaultInfo set_default(data, {column}, partition.column.DefaultValue().Copy());
			alter(set_default);
		}
		if (partition.not_null) {
			SetNotNullInfo not_null(data, {column});
			alter(not_null);
		}
		if (!partition.column.Comment().IsNull()) {
			SetColumnCommentInfo comment(name, column, partition.column.Comment(), OnEntryNotFound::THROW_EXCEPTION);
			comment.catalog_entry_type = CatalogType::TABLE_ENTRY;
			alter(comment);
		}
	}
}

class PhysicalSparkAddColumn : public PhysicalOperator {
public:
	PhysicalSparkAddColumn(PhysicalPlan &plan, unique_ptr<AlterInfo> info)
	    : PhysicalOperator(plan, PhysicalOperatorType::EXTENSION, {LogicalType::BOOLEAN}, 1), info(std::move(info)) {
	}

	unique_ptr<AlterInfo> info;

	string GetName() const override {
		return "SPARK_ADD_COLUMN";
	}
	bool IsSource() const override {
		return true;
	}
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &, OperatorSourceInput &) const override {
		AddColumnBeforePartitions(context.client, *info);
		return SourceResultType::FINISHED;
	}
};

class LogicalSparkAddColumn : public LogicalExtensionOperator {
public:
	explicit LogicalSparkAddColumn(unique_ptr<AlterInfo> info) : info(std::move(info)) {
	}

	unique_ptr<AlterInfo> info;

	string GetExtensionName() const override {
		return "spark_dialect";
	}
	string GetName() const override {
		return "SPARK_ADD_COLUMN";
	}
	idx_t EstimateCardinality(ClientContext &) override {
		return 1;
	}
	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		return planner.Make<PhysicalSparkAddColumn>(info->Copy());
	}

protected:
	void ResolveTypes() override {
		types = {LogicalType::BOOLEAN};
	}
};

static bool AddsToPartitionedTable(ClientContext &context, AlterInfo &info) {
	if (info.type != AlterType::ALTER_TABLE ||
	    info.Cast<AlterTableInfo>().alter_table_type != AlterTableType::ADD_COLUMN) {
		return false;
	}
	auto entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, info.GetQualifiedName()),
	                               OnEntryNotFound::RETURN_NULL);
	return entry && entry->type == CatalogType::TABLE_ENTRY && SparkHasTag(*entry, "spark.partition_columns");
}

//! CREATE / DROP / ALTER ... ADD COLUMN that DuckDB refuses when it runs the statement: Spark's error of the same case
static void CheckExistingEntries(ClientContext &context, LogicalOperator &plan) {
	auto create = [&](SchemaCatalogEntry &schema, CreateInfo &info) {
		if (info.on_conflict != OnCreateConflict::ERROR_ON_CONFLICT) {
			return;
		}
		auto &name = info.GetQualifiedName().Name();
		auto entry = schema.GetEntry(schema.ParentCatalog().GetCatalogTransaction(context), CatalogType::TABLE_ENTRY, name);
		if (entry) {
			if (!info.temporary && info.type == CatalogType::VIEW_ENTRY && entry->type == CatalogType::TABLE_ENTRY) {
				throw CatalogException("[_LEGACY_ERROR_TEMP_1278] `%s` is not a view.", name.GetIdentifierName());
			}
			throw CatalogException("[%s] Cannot create table or view `%s` because it already exists. Choose a different "
			                       "name, drop or replace the existing object, or add the IF NOT EXISTS clause to tolerate "
			                       "pre-existing objects.",
			                       info.temporary && info.type == CatalogType::VIEW_ENTRY
			                           ? "TEMP_TABLE_OR_VIEW_ALREADY_EXISTS"
			                           : "TABLE_OR_VIEW_ALREADY_EXISTS",
			                       name.GetIdentifierName());
		}
	};
	//! (a schema of the current catalog)
	auto find_schema = [&](const QualifiedName &name) -> optional_ptr<SchemaCatalogEntry> {
		if (!name.Catalog().empty() && name.Catalog() != DatabaseManager::GetDefaultDatabase(context)) {
			return nullptr;
		}
		CatalogEntryRetriever retriever(context);
		return Catalog::GetSchema(retriever, EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(name.Schema())),
		                          OnEntryNotFound::RETURN_NULL);
	};
	switch (plan.type) {
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		create(plan.Cast<LogicalCreateTable>().schema, plan.Cast<LogicalCreateTable>().info->Base());
		break;
	case LogicalOperatorType::LOGICAL_CREATE_VIEW:
		if (plan.Cast<LogicalCreate>().schema) {
			create(*plan.Cast<LogicalCreate>().schema, *plan.Cast<LogicalCreate>().info);
		}
		break;
	case LogicalOperatorType::LOGICAL_CREATE_SCHEMA: {
		auto &info = *plan.Cast<LogicalCreate>().info;
		if (info.on_conflict == OnCreateConflict::ERROR_ON_CONFLICT && find_schema(info.GetQualifiedName())) {
			throw CatalogException("[SCHEMA_ALREADY_EXISTS] Cannot create schema `%s` because it already exists. Choose a "
			                       "different name, drop the existing schema, or add the IF NOT EXISTS clause to tolerate "
			                       "pre-existing schema.",
			                       info.GetQualifiedName().Schema().GetIdentifierName());
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_DROP: {
		auto parse_info = plan.Cast<LogicalDrop>().info.get();
		if (!parse_info || parse_info->info_type != ParseInfoType::DROP_INFO) {
			break;
		}
		auto &info = parse_info->Cast<DropInfo>();
		auto &name = info.GetQualifiedName();
		if (info.type == CatalogType::TABLE_ENTRY || info.type == CatalogType::VIEW_ENTRY) {
			auto entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, name),
			                               OnEntryNotFound::RETURN_NULL);
			if (entry && entry->type != info.type &&
			    (entry->type == CatalogType::TABLE_ENTRY || entry->type == CatalogType::VIEW_ENTRY)) {
				bool view = entry->type == CatalogType::VIEW_ENTRY;
				throw CatalogException("[WRONG_COMMAND_FOR_OBJECT_TYPE] The operation DROP %s requires a %s. But %s is a %s. "
				                       "Use DROP %s instead.",
				                       view ? "TABLE" : "VIEW", view ? "TABLE" : "VIEW", name.Name().GetIdentifierName(),
				                       view ? "VIEW" : "TABLE", view ? "VIEW" : "TABLE");
			}
		} else if (info.type == CatalogType::SCHEMA_ENTRY && !info.cascade) {
			// (the schema is the last part of DROP's name)
			auto &schema = name.Name().empty() ? name.Schema() : name.Name();
			auto entry = find_schema(QualifiedName(Identifier(), schema, Identifier()));
			bool current = name.Catalog().empty() || name.Catalog() == DatabaseManager::GetDefaultDatabase(context);
			if (!entry && current && info.if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
				throw CatalogException("[SCHEMA_NOT_FOUND] The schema `%s` cannot be found. Verify the spelling and "
				                       "correctness of the schema and catalog.",
				                       schema.GetIdentifierName());
			}
			bool found = false;
			if (entry) {
				entry->Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &) { found = true; });
				entry->Scan(context, CatalogType::SCALAR_FUNCTION_ENTRY,
				            [&](CatalogEntry &function) { found = found || !function.internal; });
			}
			if (found) {
				throw CatalogException("[SCHEMA_NOT_EMPTY] Cannot drop a schema `%s` because it contains objects. Use DROP "
				                       "SCHEMA ... CASCADE to drop the schema and all its objects.",
				                       entry->name.GetIdentifierName());
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_ALTER: {
		auto &info = *plan.Cast<LogicalAlter>().info;
		if (info.type != AlterType::ALTER_TABLE ||
		    info.Cast<AlterTableInfo>().alter_table_type != AlterTableType::ADD_COLUMN ||
		    info.Cast<AddColumnInfo>().if_column_not_exists) {
			break;
		}
		auto &column = info.Cast<AddColumnInfo>().new_column.Name();
		auto entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, info.GetQualifiedName()),
		                               OnEntryNotFound::RETURN_NULL);
		if (entry && entry->type == CatalogType::TABLE_ENTRY && entry->Cast<TableCatalogEntry>().ColumnExists(column)) {
			throw CatalogException("[COLUMN_ALREADY_EXISTS] The column `%s` already exists. Consider to choose another name "
			                       "or rename the existing column.",
			                       column.GetIdentifierName());
		}
		break;
	}
	default:
		break;
	}
}

static constexpr const char *DROPPED_PARTITION = "__spark_dropped_partition";

static bool ReadsTable(LogicalOperator &plan, TableCatalogEntry &table) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto entry = plan.Cast<LogicalGet>().GetTable();
		if (entry && entry.get() == &table) {
			return true;
		}
	}
	for (auto &child : plan.children) {
		if (ReadsTable(*child, table)) {
			return true;
		}
	}
	return false;
}

static bool DropsPartition(LogicalOperator &plan) {
	bool found = false;
	std::function<void(Expression &)> search = [&](Expression &expr) {
		found = found || expr.GetAlias() == DROPPED_PARTITION;
		ExpressionIterator::EnumerateChildren(expr, search);
	};
	for (auto &expr : plan.expressions) {
		search(*expr);
	}
	for (auto &child : plan.children) {
		found = found || DropsPartition(*child);
	}
	return found;
}

void SparkCreateFromFiles(ClientContext &context, CreateTableInfo &table) {
	auto infer = table.tags.find("spark.infer_schema");
	if (infer == table.tags.end()) {
		return;
	}
	table.tags.erase(infer);
	if (table.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ||
	    table.on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
		CatalogEntryRetriever retriever(context);
		auto bound = Binder::BindTableName(retriever, table.GetQualifiedName());
		if (Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, bound), OnEntryNotFound::RETURN_NULL)) {
			return; // nothing is created, or TABLE_OR_VIEW_ALREADY_EXISTS
		}
	}
	auto tag = [&](const string &key) {
		auto entry = table.tags.find(key);
		return entry == table.tags.end() ? string() : entry->second;
	};
	child_list_t<LogicalType> schema;
	vector<string> partition_columns;
	SparkFileSchema(context, StringUtil::Lower(tag("spark.provider")), tag("spark.location"),
	                SparkMetaPairs(tag("spark.options")), schema, partition_columns);
	ColumnList columns;
	for (auto &column : schema) {
		columns.AddColumn(ColumnDefinition(column.first, column.second));
	}
	table.columns = std::move(columns);
	if (!partition_columns.empty()) {
		table.tags["spark.partition_columns"] = SparkMetaListJson(partition_columns);
	}
}

void SparkCheckLocationPlan(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> &plan) {
	CheckExistingEntries(context, *plan);
	switch (plan->type) {
	case LogicalOperatorType::LOGICAL_GET:
		ReplaceLocationScan(binder, context, plan);
		return;
	case LogicalOperatorType::LOGICAL_INSERT: {
		auto &table = plan->Cast<LogicalInsert>().table;
		if (SparkIsHiveTable(table.tags)) {
			SparkCheckHivePartitions(context, table.tags, SparkStaticPartitionValues(*plan->children[0]));
		}
		if (SparkHasTag(table, "spark.location")) {
			// (the pre-optimizer pass writes the files, SparkWriteFilesPlan)
			CheckCanWrite(binder, context, &table);
			string spec;
			// (IF NOT EXISTS reads the table itself, to look for the partition)
			if (SparkFindMark(*plan, SPARK_OVERWRITE_PROBE, spec) && spec != "exists" &&
			    !SparkDynamicOverwrite(context, table, spec)) {
				for (auto &child : plan->children) {
					SparkCheckLocationPlan(binder, context, child);
				}
				SparkCheckOverwrite(*plan, SparkLocalPath(SparkTag(table, "spark.location")),
				                    "`spark_catalog`.`" + SparkDatabaseName(table.ParentSchema().name.GetIdentifierName()) +
				                        "`.`" + StringUtil::Lower(table.name.GetIdentifierName()) + "`");
				return;
			}
		}
		string spec;
		if (!SparkHasTag(table, "spark.location") && SparkFindMark(*plan, SPARK_OVERWRITE_PROBE, spec) && spec != "exists" &&
		    ReadsTable(*plan, table)) {
			// (the DELETE would come before the query reads the rows)
			auto name = "`spark_catalog`.`" + SparkDatabaseName(table.ParentSchema().name.GetIdentifierName()) + "`.`" +
			            StringUtil::Lower(table.name.GetIdentifierName()) + "`";
			auto format = SparkTableFormat(table.tags);
			if (SparkDynamicOverwrite(context, table, spec) || (SparkIsHiveTable(table.tags) && format != "parquet")) {
				ThrowLocationTable("INSERT OVERWRITE of the managed table " + name + " with a query that reads it");
			}
			throw BinderException("[UNSUPPORTED_OVERWRITE.TABLE] Can't overwrite the target that is also being read from. The "
			                      "target table is %s.",
			                      name);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_UPDATE:
		if (SparkHasTag(plan->Cast<LogicalUpdate>().table, "spark.location") && DropsPartition(*plan)) {
			return; // RENAME PARTITION
		}
		CheckLocationTable(&plan->Cast<LogicalUpdate>().table);
		break;
	case LogicalOperatorType::LOGICAL_DELETE:
		if (SparkHasTag(plan->Cast<LogicalDelete>().table, "spark.location")) {
			auto &table = plan->Cast<LogicalDelete>().table;
			string spec;
			if (DropsPartition(*plan)) {
				return;
			}
			if (SparkFindMark(*plan, SPARK_OVERWRITE_MARK, spec)) {
				CheckCanWrite(binder, context, &table);
				auto query = Binder::CreateBinder(context, &binder);
				plan = query->Bind(*SparkQueryRef(SparkBeginOverwriteSql(SparkTag(table, SPARK_TAG_ID), spec,
				                                                         SparkDynamicOverwrite(context, table, spec))))
				           .plan;
				return;
			}
			if (plan->children[0]->type == LogicalOperatorType::LOGICAL_GET) {
				throw BinderException("[_LEGACY_ERROR_TEMP_1266] Operation not allowed: TRUNCATE TABLE on external tables: "
				                      "`spark_catalog`.`%s`.`%s`.",
				                      SparkDatabaseName(table.ParentSchema().name.GetIdentifierName()),
				                      StringUtil::Lower(table.name.GetIdentifierName()));
			}
		}
		CheckLocationTable(&plan->Cast<LogicalDelete>().table);
		break;
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		CheckLocationCreate(binder, context, plan->Cast<LogicalCreateTable>());
		break;
	case LogicalOperatorType::LOGICAL_ALTER:
		if (AddsToPartitionedTable(context, *plan->Cast<LogicalAlter>().info)) {
			plan = make_uniq<LogicalSparkAddColumn>(std::move(plan->Cast<LogicalAlter>().info));
		}
		return;
	default:
		break;
	}
	for (auto &child : plan->children) {
		SparkCheckLocationPlan(binder, context, child);
	}
}

//===----------------------------------------------------------------------===//
// Reading: helpers
//===----------------------------------------------------------------------===//

string SparkSqlString(const string &value) {
	return "'" + StringUtil::Replace(value, "'", "''") + "'";
}

string SparkSqlIdentifier(const string &value) {
	return "\"" + StringUtil::Replace(value, "\"", "\"\"") + "\"";
}

//! A Spark database name for a DuckDB schema (the dialect maps Spark's `default` to `main`)
string SparkDatabaseName(const string &schema) {
	return StringUtil::CIEquals(schema, "main") ? "default" : StringUtil::Lower(schema);
}

//! The catalog string of a column type, as Spark's DESCRIBE prints it (CHAR / VARCHAR keep their length)
string SparkCatalogTypeName(const LogicalType &type) {
	auto length = SparkCharLength(type);
	if (length >= 0) {
		return "char(" + to_string(length) + ")";
	}
	length = SparkVarcharLength(type);
	if (length >= 0) {
		return "varchar(" + to_string(length) + ")";
	}
	return SparkTypeNameOf(type);
}

vector<pair<string, string>> SparkColumnDefaults(const CatalogEntry &entry) {
	auto created = SparkMetaPairs(SparkTag(entry, "spark.column_defaults"));
	vector<pair<string, string>> result;
	if (entry.type != CatalogType::TABLE_ENTRY) {
		return result;
	}
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		if (column.Generated() || !column.HasDefaultValue()) {
			continue;
		}
		auto name = column.Name().GetIdentifierName();
		auto &value = column.DefaultValue();
		if (value.GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &call = value.Cast<FunctionExpression>();
			if (call.FunctionName() == Identifier("column_default") && call.GetArguments().size() == 2 &&
			    call.GetArguments()[0].GetExpression().GetExpressionClass() == ExpressionClass::CONSTANT) {
				result.emplace_back(name, call.GetArguments()[0]
				                              .GetExpression()
				                              .Cast<ConstantExpression>()
				                              .GetLiteral()
				                              .ToValue()
				                              .ToString());
				continue;
			}
		}
		for (auto &item : created) {
			if (StringUtil::CIEquals(item.first, name)) {
				result.push_back(item);
			}
		}
	}
	return result;
}

string SparkTag(const CatalogEntry &entry, const string &key) {
	auto it = entry.tags.find(key);
	return it == entry.tags.end() ? string() : it->second;
}

bool SparkHasTag(const CatalogEntry &entry, const string &key) {
	return entry.tags.find(key) != entry.tags.end();
}

//! java.util.Date.toString in UTC (`Mon Dec 07 02:07:28 UTC 2026`)
static string JavaDateString(int64_t epoch_ms) {
	static const char *DAYS[] = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"};
	static const char *MONTHS[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
	auto ts = Timestamp::FromEpochMs(epoch_ms);
	date_t date;
	dtime_t time;
	Timestamp::Convert(ts, date, time);
	int32_t year, month, day, hour, minute, second, micros;
	Date::Convert(date, year, month, day);
	Time::Convert(time, hour, minute, second, micros);
	char buffer[64];
	snprintf(buffer, sizeof(buffer), "%s %s %02d %02d:%02d:%02d UTC %d", DAYS[Date::ExtractISODayOfTheWeek(date) % 7],
	         MONTHS[month - 1], day, hour, minute, second, year);
	return buffer;
}

//! A table or view of the catalog, found with Spark's name resolution (a temporary view first)
struct SparkRelation {
	optional_ptr<CatalogEntry> entry;
	string catalog;
	string schema;
	string name;
	bool temporary = false;
	bool is_view = false;
};

static SparkRelation ResolveRelation(ClientContext &context, TableFunctionBindInput &input, const string &text,
                                     bool throw_if_missing = true) {
	QualifiedName name;
	string error;
	if (!QualifiedName::TryParse(text, name, error)) {
		throw ParserException(error);
	}
	CatalogEntryRetriever retriever(context);
	auto bound = Binder::BindTableName(retriever, name);
	auto entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, bound),
	                               throw_if_missing ? OnEntryNotFound::THROW_EXCEPTION : OnEntryNotFound::RETURN_NULL);
	SparkRelation result;
	if (!entry) {
		return result;
	}
	Binder::RegisterEntryRead(input.binder, context, *entry);
	result.entry = entry;
	result.catalog = entry->ParentCatalog().GetName().GetIdentifierName();
	result.schema = entry->ParentSchema().name.GetIdentifierName();
	// Spark's session catalog keeps table, view and database names in lower case
	result.name = StringUtil::Lower(entry->name.GetIdentifierName());
	result.temporary = entry->temporary || entry->ParentCatalog().IsTemporaryCatalog();
	result.is_view = entry->type == CatalogType::VIEW_ENTRY;
	return result;
}

//! The side table of a catalog if it exists: `"<catalog>"."__spark"."meta"`, else empty
static string SideTable(ClientContext &context, const string &catalog) {
	auto entry = Catalog::GetEntry<TableCatalogEntry>(
	    context, QualifiedName(Identifier(catalog), Identifier(SPARK_META_SCHEMA), Identifier(SPARK_META_TABLE)),
	    OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		return string();
	}
	return SparkSqlIdentifier(catalog) + "." + SparkSqlIdentifier(SPARK_META_SCHEMA) + "." +
	       SparkSqlIdentifier(SPARK_META_TABLE);
}

//! An expression for the table properties of an entry: its CREATE properties with the later SET / UNSET applied
//! (LIST(STRUCT(key, value)), see spark_meta_props)
static string PropertiesExpression(ClientContext &context, const SparkRelation &relation, const string &created_key) {
	auto &entry = *relation.entry;
	string created = SparkSqlString(SparkTag(entry, created_key));
	auto side = SideTable(context, relation.catalog);
	string overrides = "NULL";
	if (!side.empty() && SparkHasTag(entry, SPARK_TAG_ID)) {
		overrides = "(SELECT list({'k': key, 'v': value} ORDER BY seq) FROM " + side +
		            " WHERE id = " + SparkSqlString(SparkTag(entry, SPARK_TAG_ID)) + " AND kind = 'tblprop')";
	}
	return "system.spark.spark_meta_props(" + created + ", " + overrides + ")";
}

static unique_ptr<TableRef> QueryRef(const string &sql) {
	Parser parser(ParserOptions::Builtin());
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw InternalException("spark catalog: unexpected query %s", sql);
	}
	auto select = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
	return make_uniq<SubqueryRef>(std::move(select));
}

//! Rows of string columns, built as one query (a row value may be an SQL expression); rows whose `keep` expression is
//! false (or NULL) are left out
struct RowsBuilder {
	vector<string> columns;
	vector<string> rows;
	//! the SQL type of each column (VARCHAR when not given)
	vector<string> types;

	explicit RowsBuilder(vector<string> columns_p, vector<string> types_p = {})
	    : columns(std::move(columns_p)), types(std::move(types_p)) {
		types.resize(columns.size(), "VARCHAR");
	}
	static string Literal(const string &value) {
		return SparkSqlString(value);
	}
	static string Null() {
		return "NULL::VARCHAR";
	}
	void Add(const vector<string> &values, const string &keep = "true") {
		string row = "(" + to_string(rows.size()) + ", " + keep;
		for (auto &value : values) {
			row += ", " + value;
		}
		rows.push_back(row + ")");
	}
	void AddLiterals(const vector<string> &values) {
		vector<string> literal;
		for (auto &value : values) {
			literal.push_back(Literal(value));
		}
		Add(literal);
	}
	unique_ptr<TableRef> Build() const {
		string names;
		for (auto &column : columns) {
			names += ", " + SparkSqlIdentifier(column);
		}
		string select;
		for (idx_t i = 0; i < columns.size(); i++) {
			select += string(i ? ", " : "") + "CAST(" + SparkSqlIdentifier(columns[i]) + " AS " + types[i] + ") AS " +
			          SparkSqlIdentifier(columns[i]);
		}
		string sql;
		if (rows.empty()) {
			string nulls;
			for (idx_t i = 0; i < columns.size(); i++) {
				nulls += string(i ? ", " : "") + "NULL::" + types[i] + " AS " + SparkSqlIdentifier(columns[i]);
			}
			sql = "SELECT " + nulls + " WHERE false";
		} else {
			sql = "SELECT " + select + " FROM (VALUES " + StringUtil::Join(rows, ", ") + ") AS __spark_rows(__ord, __keep" +
			      names + ") WHERE __keep ORDER BY __ord";
		}
		return QueryRef(sql);
	}
};

//===----------------------------------------------------------------------===//
// spark_meta_props(created VARCHAR, overrides LIST(STRUCT(k, v))) -> LIST(STRUCT(key, value)):
// the properties of CREATE with the later SET (v not NULL) / UNSET (v NULL) applied in order
// spark_meta_props_text(LIST(STRUCT(key, value))) -> VARCHAR: Spark's `[k=v, ...]` (sorted by key, redacted), NULL
// when empty
//===----------------------------------------------------------------------===//

static LogicalType PropsType() {
	child_list_t<LogicalType> fields;
	fields.emplace_back("key", LogicalType::VARCHAR);
	fields.emplace_back("value", LogicalType::VARCHAR);
	return LogicalType::LIST(LogicalType::STRUCT(std::move(fields)));
}

static vector<pair<string, string>> MergeProps(const Value &created, const Value &overrides) {
	vector<pair<string, string>> result;
	if (!created.IsNull()) {
		result = SparkMetaPairs(created.ToString());
	}
	if (!overrides.IsNull()) {
		for (auto &item : ListValue::GetChildren(overrides)) {
			auto &fields = StructValue::GetChildren(item);
			auto key = fields[0].ToString();
			auto it = std::find_if(result.begin(), result.end(),
			                       [&](const pair<string, string> &p) { return p.first == key; });
			if (fields[1].IsNull()) {
				if (it != result.end()) {
					result.erase(it);
				}
			} else if (it != result.end()) {
				it->second = fields[1].ToString();
			} else {
				result.emplace_back(key, fields[1].ToString());
			}
		}
	}
	return result;
}

static Value PropsValue(const vector<pair<string, string>> &props) {
	vector<Value> items;
	for (auto &p : props) {
		child_list_t<Value> fields;
		fields.emplace_back("key", Value(p.first));
		fields.emplace_back("value", Value(p.second));
		items.push_back(Value::STRUCT(std::move(fields)));
	}
	return Value::LIST(ListType::GetChildType(PropsType()), std::move(items));
}

static void MetaPropsFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		result.SetValue(row, PropsValue(MergeProps(args.data[0].GetValue(row), args.data[1].GetValue(row))));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! spark.redaction.regex (default): a key or value that matches is shown as `*********(redacted)`
//! (?i)secret|password|token|access[.]?key, searched by hand (a value can be long)
bool SparkRedacted(const string &key, const string &value) {
	auto contains = [](const string &text) {
		auto lower = StringUtil::Lower(text);
		return lower.find("secret") != string::npos || lower.find("password") != string::npos ||
		       lower.find("token") != string::npos || lower.find("accesskey") != string::npos ||
		       lower.find("access.key") != string::npos;
	};
	return contains(key) || contains(value);
}

string SparkPropsText(vector<pair<string, string>> props, bool sort) {
	if (sort) {
		std::stable_sort(props.begin(), props.end(),
		                 [](const pair<string, string> &a, const pair<string, string> &b) { return a.first < b.first; });
	}
	vector<string> parts;
	for (auto &p : props) {
		parts.push_back(p.first + "=" + (SparkRedacted(p.first, p.second) ? "*********(redacted)" : p.second));
	}
	return "[" + StringUtil::Join(parts, ", ") + "]";
}

static void MetaPropsTextFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto value = args.data[0].GetValue(row);
		vector<pair<string, string>> props;
		if (!value.IsNull()) {
			for (auto &item : ListValue::GetChildren(value)) {
				auto &fields = StructValue::GetChildren(item);
				// view.* properties are Spark's own (the view's settings), never printed by DESCRIBE
				if (!StringUtil::StartsWith(fields[0].ToString(), "view.")) {
					props.emplace_back(fields[0].ToString(), fields[1].ToString());
				}
			}
		}
		result.SetValue(row, props.empty() ? Value(LogicalType::VARCHAR) : Value(SparkPropsText(props, true)));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//===----------------------------------------------------------------------===//
// DESCRIBE [EXTENDED] table [column]:
//   spark_describe_table(name, extended, column, partition_spec)
//===----------------------------------------------------------------------===//

struct DescribedColumn {
	string name;
	string type;
	Value comment;
};

static vector<DescribedColumn> RelationColumns(ClientContext &context, SparkRelation &relation) {
	vector<DescribedColumn> result;
	if (!relation.is_view) {
		for (auto &column : relation.entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
			result.push_back(
			    {SparkVisibleName(column.Name().GetIdentifierName()), SparkCatalogTypeName(column.Type()), column.Comment()});
		}
		return result;
	}
	auto &view = relation.entry->Cast<ViewCatalogEntry>();
	// the view's current schema (what SELECT * FROM v returns here); when a relation of the view was renamed or
	// dropped, the schema of its last binding, as Spark describes the schema stored with the view
	try {
		view.BindView(context, BindViewAction::FORCE_REBIND);
	} catch (std::exception &) {
		if (!view.GetColumnInfo()) {
			throw;
		}
	}
	auto columns = view.GetColumnInfo();
	for (idx_t i = 0; i < columns->names.size(); i++) {
		// a view's schema is its query's: a column read from a CHAR / VARCHAR column keeps that type
		auto &name = i < view.aliases.size() ? view.aliases[i] : columns->names[i];
		auto comment = view.GetColumnComment(i);
		for (auto &item : SparkMetaPairs(SparkTag(view, "spark.column_comments"))) {
			if (comment.IsNull() && StringUtil::CIEquals(item.first, name.GetIdentifierName())) {
				comment = Value(item.second);
			}
		}
		result.push_back({SparkVisibleName(name.GetIdentifierName()), SparkCatalogTypeName(columns->types[i]), comment});
	}
	return result;
}

static string CommentSql(const Value &comment) {
	return comment.IsNull() ? RowsBuilder::Null() : RowsBuilder::Literal(comment.ToString());
}

static void DescribeColumnRows(RowsBuilder &rows, ClientContext &context, SparkRelation &relation,
                               const string &column_name, bool extended) {
	auto columns = RelationColumns(context, relation);
	for (auto &column : columns) {
		if (!StringUtil::CIEquals(column.name, column_name)) {
			continue;
		}
		rows.AddLiterals({"col_name", column.name});
		rows.AddLiterals({"data_type", column.type});
		rows.AddLiterals({"comment", column.comment.IsNull() ? "NULL" : column.comment.ToString()});
		if (extended) {
			for (auto stat : {"min", "max", "num_nulls", "distinct_count", "avg_col_len", "max_col_len", "histogram"}) {
				rows.AddLiterals({stat, "NULL"});
			}
			for (auto &item : SparkColumnDefaults(*relation.entry)) {
				if (StringUtil::CIEquals(item.first, column.name)) {
					rows.AddLiterals({"default", item.second});
				}
			}
		}
		return;
	}
	throw BinderException("[UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] A column, variable, or function parameter with name "
	                      "`%s` cannot be resolved.",
	                      column_name);
}

//! DESCRIBE's rows about a Hive table's storage
static vector<pair<string, string>> HiveStorageRows(const CatalogEntry &entry) {
	if (!SparkIsHiveTable(entry.tags)) {
		return {};
	}
	return {{"Serde Library", SparkTag(entry, "spark.hive_serde")},
	        {"InputFormat", SparkTag(entry, "spark.hive_input")},
	        {"OutputFormat", SparkTag(entry, "spark.hive_output")}};
}

//! CatalogTable.toLinkedHashMap without Partition Columns / Schema: (key, SQL expression of the value; NULL: no
//! entry) in Spark's order
static vector<pair<string, string>> DetailedTableInfo(ClientContext &context, SparkRelation &relation) {
	vector<pair<string, string>> info;
	auto &entry = *relation.entry;
	auto lit = [](const string &value) {
		return RowsBuilder::Literal(value);
	};
	auto partition_columns = SparkMetaList(SparkTag(entry, "spark.partition_columns"));
	if (!relation.temporary) {
		info.emplace_back("Catalog", lit("spark_catalog"));
		info.emplace_back("Database", lit(SparkDatabaseName(relation.schema)));
	}
	info.emplace_back("Table", lit(relation.name));
	auto created = SparkTag(entry, SPARK_TAG_CREATED);
	info.emplace_back("Created Time", lit(JavaDateString(created.empty() ? 0 : std::stoll(created))));
	info.emplace_back("Last Access", lit("UNKNOWN"));
	info.emplace_back("Created By", lit(relation.temporary ? "Spark " : "Spark 3.5.10"));
	auto location = SparkTag(entry, "spark.location");
	info.emplace_back("Type", lit(relation.is_view ? "VIEW" : location.empty() ? "MANAGED" : "EXTERNAL"));
	auto provider = SparkTag(entry, "spark.provider");
	if (!relation.is_view && !provider.empty()) {
		info.emplace_back("Provider", lit(provider));
	}
	auto num_buckets = SparkTag(entry, "spark.num_buckets");
	if (!num_buckets.empty()) {
		auto quoted = [](const vector<string> &names) {
			vector<string> parts;
			for (auto &name : names) {
				parts.push_back("`" + StringUtil::Replace(name, "`", "``") + "`");
			}
			return "[" + StringUtil::Join(parts, ", ") + "]";
		};
		info.emplace_back("Num Buckets", lit(num_buckets));
		info.emplace_back("Bucket Columns", lit(quoted(SparkMetaList(SparkTag(entry, "spark.bucket_columns")))));
		info.emplace_back("Sort Columns", lit(quoted(SparkMetaList(SparkTag(entry, "spark.sort_columns")))));
	}
	if (!entry.comment.IsNull()) {
		info.emplace_back("Comment", lit(entry.comment.ToString()));
	}
	if (relation.is_view && !SparkHasTag(entry, "spark.datasource_view")) {
		auto text = SparkTag(entry, "spark.view_text");
		auto &view = entry.Cast<ViewCatalogEntry>();
		info.emplace_back("View Text", lit(text));
		info.emplace_back("View Original Text", lit(text));
		if (!relation.temporary) {
			info.emplace_back("View Catalog and Namespace", lit("spark_catalog." + SparkDatabaseName(relation.schema)));
		}
		vector<string> names;
		auto columns = view.GetColumnInfo();
		if (columns) {
			for (auto &name : columns->names) {
				names.push_back(name.GetIdentifierName());
			}
		}
		info.emplace_back("View Query Output Columns", lit("[" + StringUtil::Join(names, ", ") + "]"));
	}
	if (!relation.temporary) {
		info.emplace_back("Table Properties",
		                  "system.spark.spark_meta_props_text(" +
		                      PropertiesExpression(context, relation, "spark.tblproperties") + ")");
	}
	if (!relation.is_view) {
		info.emplace_back("Location",
		                  lit(location.empty() ? "file:/spark-warehouse/" + relation.name : location));
		for (auto &item : HiveStorageRows(entry)) {
			info.emplace_back(item.first, lit(item.second));
		}
		auto options = SparkMetaPairs(SparkTag(entry, "spark.options"));
		if (!options.empty()) {
			info.emplace_back("Storage Properties", lit(SparkPropsText(options, false)));
		}
		if (!partition_columns.empty() || SparkIsHiveTable(entry.tags)) {
			info.emplace_back("Partition Provider", lit("Catalog"));
		}
	}
	return info;
}

//! The `k=v` values of a partition spec in the table's partition column order (Spark's errors for a spec that is
//! not the table's, or a partition that does not exist when `must_exist`)
static vector<string> CheckPartition(ClientContext &context, SparkRelation &relation, const string &spec_json,
                                     bool must_exist, bool dropped = false);

static unique_ptr<TableRef> DescribeTableBind(ClientContext &context, TableFunctionBindInput &input) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	bool extended = input.inputs[1].GetValue<bool>();
	auto column = input.inputs[2].IsNull() ? string() : input.inputs[2].GetValue<string>();
	auto &entry = *relation.entry;
	if (!column.empty()) {
		RowsBuilder rows({"info_name", "info_value"});
		DescribeColumnRows(rows, context, relation, column, extended);
		return rows.Build();
	}
	RowsBuilder rows({"col_name", "data_type", "comment"});
	auto columns = RelationColumns(context, relation);
	for (auto &c : columns) {
		rows.Add({RowsBuilder::Literal(c.name), RowsBuilder::Literal(c.type), CommentSql(c.comment)});
	}
	auto spec = input.inputs[3];
	if (!spec.IsNull() && relation.is_view) {
		throw BinderException("[FORBIDDEN_OPERATION] The operation DESC PARTITION is not allowed on the %s: `%s`.",
		                      relation.temporary ? "TEMPORARY VIEW" : "VIEW", relation.name);
	}
	if (relation.temporary && relation.is_view) {
		// Spark describes a temporary view by its schema only
		return rows.Build();
	}
	vector<string> partition_values;
	if (!spec.IsNull()) {
		// a leading \x02: under EXPLAIN (no existence check)
		auto text = spec.ToString();
		bool explain = !text.empty() && text[0] == '\x02';
		partition_values = CheckPartition(context, relation, explain ? text.substr(1) : text, !explain);
	}
	auto partition_columns = SparkMetaList(SparkTag(entry, "spark.partition_columns"));
	if (!partition_columns.empty()) {
		rows.AddLiterals({"# Partition Information", "", ""});
		rows.AddLiterals({"# col_name", "data_type", "comment"});
		for (auto &name : partition_columns) {
			for (auto &c : columns) {
				if (StringUtil::CIEquals(c.name, name)) {
					rows.Add({RowsBuilder::Literal(c.name), RowsBuilder::Literal(c.type), CommentSql(c.comment)});
				}
			}
		}
	}
	if (extended && !spec.IsNull()) {
		auto location = SparkTag(entry, "spark.location");
		if (location.empty()) {
			location = "file:/spark-warehouse/" + relation.name;
		}
		auto created = SparkTag(entry, SPARK_TAG_CREATED);
		rows.AddLiterals({"", "", ""});
		rows.AddLiterals({"# Detailed Partition Information", "", ""});
		rows.AddLiterals({"Database", SparkDatabaseName(relation.schema), ""});
		rows.AddLiterals({"Table", relation.name, ""});
		rows.AddLiterals({"Partition Values", "[" + StringUtil::Join(partition_values, ", ") + "]", ""});
		rows.AddLiterals({"Location", location + "/" + StringUtil::Join(partition_values, "/"), ""});
		for (auto &item : HiveStorageRows(entry)) {
			rows.AddLiterals({item.first, item.second, ""});
		}
		auto partition_options = SparkMetaPairs(SparkTag(entry, "spark.options"));
		if (!partition_options.empty()) {
			rows.AddLiterals({"Storage Properties", SparkPropsText(partition_options, false), ""});
		}
		rows.AddLiterals({"Created Time", JavaDateString(created.empty() ? 0 : std::stoll(created)), ""});
		rows.AddLiterals({"Last Access", "UNKNOWN", ""});
		rows.AddLiterals({"", "", ""});
		rows.AddLiterals({"# Storage Information", "", ""});
		auto num_buckets = SparkTag(entry, "spark.num_buckets");
		if (!num_buckets.empty()) {
			auto quoted = [](const vector<string> &names) {
				vector<string> parts;
				for (auto &name : names) {
					parts.push_back("`" + StringUtil::Replace(name, "`", "``") + "`");
				}
				return "[" + StringUtil::Join(parts, ", ") + "]";
			};
			rows.AddLiterals({"Num Buckets", num_buckets, ""});
			rows.AddLiterals({"Bucket Columns", quoted(SparkMetaList(SparkTag(entry, "spark.bucket_columns"))), ""});
			rows.AddLiterals({"Sort Columns", quoted(SparkMetaList(SparkTag(entry, "spark.sort_columns"))), ""});
		}
		rows.AddLiterals({"Location", location, ""});
		for (auto &item : HiveStorageRows(entry)) {
			rows.AddLiterals({item.first, item.second, ""});
		}
		auto options = SparkMetaPairs(SparkTag(entry, "spark.options"));
		if (!options.empty()) {
			rows.AddLiterals({"Storage Properties", SparkPropsText(options, false), ""});
		}
	} else if (extended) {
		rows.AddLiterals({"", "", ""});
		rows.AddLiterals({"# Detailed Table Information", "", ""});
		for (auto &item : DetailedTableInfo(context, relation)) {
			// a NULL value (no table properties): no row
			rows.Add({RowsBuilder::Literal(item.first), item.second, RowsBuilder::Literal("")}, item.second + " IS NOT NULL");
		}
	}
	auto defaults = SparkColumnDefaults(entry);
	if (!defaults.empty()) {
		rows.AddLiterals({"", "", ""});
		rows.AddLiterals({"# Column Default Values", "", ""});
		for (auto &item : defaults) {
			for (auto &c : columns) {
				if (StringUtil::CIEquals(c.name, item.first)) {
					rows.AddLiterals({c.name, c.type, item.second});
				}
			}
		}
	}
	return rows.Build();
}

//===----------------------------------------------------------------------===//
// SHOW TBLPROPERTIES name [(key)]: spark_show_tblproperties(name, key)
//===----------------------------------------------------------------------===//

static unique_ptr<TableRef> ShowTblPropertiesBind(ClientContext &context, TableFunctionBindInput &input) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	auto props = PropertiesExpression(context, relation, "spark.tblproperties");
	if (relation.temporary && relation.is_view) {
		props = "[]::STRUCT(key VARCHAR, value VARCHAR)[]";
	} else if (!relation.is_view) {
		// V1Table.addV2TableProperties: the data source options too
		vector<string> options;
		for (auto &option : SparkMetaPairs(SparkTag(*relation.entry, "spark.options"))) {
			options.push_back("{'key': " + SparkSqlString("option." + option.first) + ", 'value': " +
			                  SparkSqlString(option.second) + "}");
		}
		if (!options.empty()) {
			props = "system.main.list_concat(" + props + ", [" + StringUtil::Join(options, ", ") + "])";
		}
	}
	string sql;
	if (input.inputs[1].IsNull()) {
		sql = "SELECT p.key AS key, CASE WHEN system.spark.spark_redacted(p.key, p.value) THEN '*********(redacted)' "
		      "ELSE p.value END AS value FROM (SELECT unnest(" + props + ") AS p) ORDER BY p.key";
	} else {
		auto key = input.inputs[1].GetValue<string>();
		string missing = "Table spark_catalog." + SparkDatabaseName(relation.schema) + "." + relation.name +
		                 " does not have property: " + key;
		sql = "SELECT " + SparkSqlString(key) + " AS key, coalesce((SELECT p.value FROM (SELECT unnest(" + props +
		      ") AS p) WHERE p.key = " + SparkSqlString(key) + "), " + SparkSqlString(missing) + ") AS value";
	}
	return QueryRef(sql);
}

//===----------------------------------------------------------------------===//
// Name patterns of SHOW ... LIKE (StringUtils.filterPattern): `|` separates alternatives, `*` is `.*`, the rest is
// a Java regular expression, matched case-insensitively against the whole name
//===----------------------------------------------------------------------===//

bool SparkNameMatches(const string &name, const string &pattern) {
	auto trimmed = pattern;
	StringUtil::Trim(trimmed);
	for (auto &part : StringUtil::Split(trimmed, '|')) {
		auto regex = StringUtil::Replace(part, "*", ".*");
		// (Spark ignores a pattern that does not compile)
		if (SparkRegexMatches(regex, true, name)) {
			return true;
		}
	}
	return false;
}

static void NameMatchesFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto name = args.data[0].GetValue(row);
		auto pattern = args.data[1].GetValue(row);
		result.SetValue(row, Value::BOOLEAN(pattern.IsNull() ||
		                                    (!name.IsNull() && SparkNameMatches(name.ToString(), pattern.ToString()))));
	}
}

static string PatternFilter(const Value &pattern, const string &column) {
	if (pattern.IsNull()) {
		return "true";
	}
	return "system.spark.spark_name_matches(" + column + ", " + SparkSqlString(pattern.ToString()) + ")";
}

//! The DuckDB schema of a Spark database name (`default` is `main`), the current schema when empty
static string SchemaFilter(const Value &database) {
	if (database.IsNull()) {
		return "current_schema()";
	}
	auto name = database.ToString();
	return SparkSqlString(StringUtil::CIEquals(name, "default") ? "main" : name);
}

static string NamespaceExpression(const string &column) {
	return "CASE WHEN " + column + " = 'main' THEN 'default' ELSE lower(" + column + ") END";
}

//! Schemas the Spark dialects never show (DuckDB's own and the metadata store's)
static const char *HIDDEN_SCHEMAS = "('__spark', 'information_schema', 'pg_catalog', 'global_temp')";

//! Raises Spark's error for a database that does not exist (SCHEMA_NOT_FOUND)
static void CheckDatabase(ClientContext &context, const Value &database) {
	if (database.IsNull()) {
		return;
	}
	auto name = database.ToString();
	if (StringUtil::CIEquals(name, "global_temp")) {
		return;
	}
	auto schema = StringUtil::CIEquals(name, "default") ? string("main") : name;
	CatalogEntryRetriever retriever(context);
	auto entry = Catalog::GetSchema(retriever, EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(schema))),
	                                OnEntryNotFound::RETURN_NULL);
	if (!entry || StringUtil::CIEquals(schema, SPARK_META_SCHEMA)) {
		throw CatalogException("[SCHEMA_NOT_FOUND] The schema `%s` cannot be found. Verify the spelling and "
		                       "correctness of the schema and catalog.",
		                       name);
	}
}

//===----------------------------------------------------------------------===//
// SHOW TABLES / VIEWS [IN db] [LIKE pattern]: spark_show_tables(database, pattern, views)
//===----------------------------------------------------------------------===//

static unique_ptr<TableRef> ShowTablesBind(ClientContext &context, TableFunctionBindInput &input) {
	auto database = input.inputs[0];
	auto pattern = input.inputs[1];
	bool views = input.inputs[2].GetValue<bool>();
	CheckDatabase(context, database);
	auto name_column = views ? string("viewName") : string("tableName");
	bool global = !database.IsNull() && StringUtil::CIEquals(database.ToString(), "global_temp");
	auto schema = SchemaFilter(database);
	string persistent;
	if (!global) {
		string tables = "SELECT schema_name, lower(table_name) AS name FROM duckdb_tables() WHERE database_name = "
		                "current_database() AND schema_name = " +
		                schema + " AND NOT temporary AND NOT internal";
		string view_list = "SELECT schema_name, lower(view_name) AS name FROM duckdb_views() WHERE database_name = "
		                   "current_database() AND schema_name = " +
		                   schema + " AND NOT temporary AND NOT internal";
		persistent = "SELECT " + NamespaceExpression("schema_name") + " AS namespace, name, false AS temporary FROM (" +
		             (views ? view_list : tables + " UNION ALL " + view_list) + ")";
	}
	// local temporary views (namespace ''), and the global ones (temporary views named `global_temp.v`) when listing
	// global_temp
	string temps = "SELECT CASE WHEN starts_with(view_name, '__spark_global_temp.') THEN 'global_temp' ELSE '' END AS "
	               "namespace, lower(CASE WHEN starts_with(view_name, '__spark_global_temp.') THEN view_name[21:] ELSE view_name END) "
	               "AS name, true AS temporary FROM duckdb_views() WHERE temporary AND NOT internal AND schema_name = "
	               "'main' AND (NOT starts_with(view_name, '__spark_global_temp.')" +
	               string(global ? " OR true" : "") + ")";
	if (!views) {
		temps += " UNION ALL SELECT '' AS namespace, lower(table_name) AS name, true AS temporary FROM duckdb_tables() WHERE "
		         "temporary AND schema_name = 'main'";
	}
	string sql = "SELECT namespace, name AS " + SparkSqlIdentifier(name_column) +
	             ", temporary AS isTemporary FROM (" + (persistent.empty() ? "" : persistent + " UNION ALL ") + temps +
	             ") WHERE " + PatternFilter(pattern, "name") + " ORDER BY namespace = '', namespace, name";
	return QueryRef(sql);
}

//===----------------------------------------------------------------------===//
// SHOW DATABASES [LIKE pattern]: spark_show_databases(pattern)
//===----------------------------------------------------------------------===//

static unique_ptr<TableRef> ShowDatabasesBind(ClientContext &, TableFunctionBindInput &input) {
	string sql = "SELECT namespace FROM (SELECT DISTINCT " + NamespaceExpression("schema_name") +
	             " AS namespace FROM duckdb_schemas() WHERE database_name = current_database() AND "
	             "schema_name NOT IN " +
	             HIDDEN_SCHEMAS + ") WHERE " + PatternFilter(input.inputs[0], "namespace") + " ORDER BY namespace";
	return QueryRef(sql);
}

//===----------------------------------------------------------------------===//
// DESCRIBE DATABASE [EXTENDED] db: spark_describe_database(name, extended)
//===----------------------------------------------------------------------===//

static unique_ptr<TableRef> DescribeDatabaseBind(ClientContext &context, TableFunctionBindInput &input) {
	auto database = input.inputs[0];
	bool extended = input.inputs[1].GetValue<bool>();
	CheckDatabase(context, database);
	auto name = database.ToString();
	auto schema_name = StringUtil::CIEquals(name, "default") ? string("main") : name;
	CatalogEntryRetriever retriever(context);
	auto schema = Catalog::GetSchema(
	    retriever, EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(schema_name))),
	    OnEntryNotFound::THROW_EXCEPTION);
	auto catalog = schema->ParentCatalog().GetName().GetIdentifierName();
	auto id = SparkHasTag(*schema, SPARK_TAG_ID) ? SparkTag(*schema, SPARK_TAG_ID) : "schema:" + schema_name;
	auto side = SideTable(context, catalog);
	auto created_comment = !schema->comment.IsNull() ? SparkSqlString(schema->comment.ToString())
	                                                  : SparkSqlString(schema_name == "main" ? "default database" : "");
	string comment = created_comment;
	string props = "system.spark.spark_meta_props(" + SparkSqlString(SparkTag(*schema, "spark.dbproperties")) + ", NULL)";
	if (!side.empty()) {
		comment = "coalesce((SELECT last(value ORDER BY seq) FROM " + side + " WHERE id = " + SparkSqlString(id) +
		          " AND kind = 'dbcomment'), " + created_comment + ")";
		props = "system.spark.spark_meta_props(" + SparkSqlString(SparkTag(*schema, "spark.dbproperties")) +
		        ", (SELECT list({'k': key, 'v': value} ORDER BY seq) FROM " + side + " WHERE id = " +
		        SparkSqlString(id) + " AND kind = 'dbprop'))";
	}
	RowsBuilder rows({"info_name", "info_value"});
	rows.AddLiterals({"Catalog Name", "spark_catalog"});
	rows.AddLiterals({"Namespace Name", SparkDatabaseName(schema_name)});
	rows.Add({RowsBuilder::Literal("Comment"), comment});
	auto location = SparkTag(*schema, "spark.location");
	auto created_location = SparkSqlString(
	    location.empty() ? "file:/spark-warehouse" + string(schema_name == "main" ? "" : "/" + schema_name + ".db") : location);
	if (!side.empty()) {
		// ALTER DATABASE ... SET LOCATION: the last one (a relative path is in the warehouse)
		created_location = "coalesce((SELECT CASE WHEN system.main.regexp_matches(l, '^[a-zA-Z][a-zA-Z0-9+.-]*:') THEN l WHEN "
		                   "system.main.starts_with(l, '/') THEN 'file:' || l ELSE 'file:/spark-warehouse/' || l END FROM "
		                   "(SELECT last(value ORDER BY seq) AS l FROM " + side + " WHERE id = " + SparkSqlString(id) +
		                   " AND kind = 'dblocation') AS __spark_location WHERE l IS NOT NULL), " + created_location + ")";
	}
	rows.Add({RowsBuilder::Literal("Location"), created_location});
	rows.AddLiterals({"Owner", "root"});
	if (extended) {
		rows.Add({RowsBuilder::Literal("Properties"), "system.spark.spark_meta_db_props_text(" + props + ")"});
	}
	return rows.Build();
}

//! Spark's `((k,v), (k2,v2))` of DESCRIBE DATABASE EXTENDED (sorted by key), '' when empty
static void MetaDbPropsTextFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto value = args.data[0].GetValue(row);
		vector<pair<string, string>> props;
		if (!value.IsNull()) {
			for (auto &item : ListValue::GetChildren(value)) {
				auto &fields = StructValue::GetChildren(item);
				props.emplace_back(fields[0].ToString(), fields[1].ToString());
			}
		}
		std::stable_sort(props.begin(), props.end(),
		                 [](const pair<string, string> &a, const pair<string, string> &b) { return a.first < b.first; });
		vector<string> parts;
		for (auto &p : props) {
			parts.push_back("(" + p.first + "," + (SparkRedacted(p.first, p.second) ? "*********(redacted)" : p.second) + ")");
		}
		result.SetValue(row, Value(props.empty() ? string() : "(" + StringUtil::Join(parts, ", ") + ")"));
	}
}

//===----------------------------------------------------------------------===//
// SHOW COLUMNS: spark_show_columns(name)
//===----------------------------------------------------------------------===//

static unique_ptr<TableRef> ShowColumnsBind(ClientContext &context, TableFunctionBindInput &input) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	RowsBuilder rows({"col_name"});
	for (auto &column : RelationColumns(context, relation)) {
		rows.AddLiterals({column.name});
	}
	return rows.Build();
}

//===----------------------------------------------------------------------===//
// SHOW CREATE TABLE name [AS SERDE]: spark_show_create_table(name, serde)
//===----------------------------------------------------------------------===//

//! quoteIfNeeded: a name of letters, digits and underscores (not only digits) stays, others are backquoted
static string QuoteIfNeeded(const string &name) {
	bool plain = !name.empty();
	bool digits = true;
	for (auto c : name) {
		plain = plain && (StringUtil::CharacterIsAlphaNumeric(c) || c == '_');
		digits = digits && StringUtil::CharacterIsDigit(c);
	}
	if (plain && !digits) {
		return name;
	}
	return "`" + StringUtil::Replace(name, "`", "``") + "`";
}

static string EscapeSingleQuoted(const string &value) {
	return StringUtil::Replace(value, "'", "\\'");
}

//! DataType.sql: the type as Spark writes it in DDL (`INT`, `ARRAY<STRING>`, `STRUCT<a: INT>`, `CHAR(5)`)
string SparkSqlTypeName(const LogicalType &type) {
	if (IsSparkCharVarchar(type)) {
		return StringUtil::Upper(SparkCatalogTypeName(type));
	}
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return "ARRAY<" + SparkSqlTypeName(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		return "MAP<" + SparkSqlTypeName(MapType::KeyType(type)) + ", " + SparkSqlTypeName(MapType::ValueType(type)) +
		       ">";
	case LogicalTypeId::STRUCT: {
		vector<string> fields;
		for (auto &child : StructType::GetChildTypes(type)) {
			fields.push_back(QuoteIfNeeded(child.first.GetIdentifierName()) + ": " + SparkSqlTypeName(child.second));
		}
		return "STRUCT<" + StringUtil::Join(fields, ", ") + ">";
	}
	default:
		return StringUtil::Upper(SparkTypeNameOf(type));
	}
}

//! SHOW CREATE TABLE ... AS SERDE of a Hive table, without TBLPROPERTIES
static string HiveCreateText(SparkRelation &relation, const string &database) {
	auto &entry = *relation.entry;
	auto partitions = SparkMetaList(SparkTag(entry, "spark.partition_columns"));
	vector<string> data, last;
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		auto line = QuoteIfNeeded(column.Name().GetIdentifierName()) + " " + SparkSqlTypeName(column.Type());
		for (auto &name : SparkMetaList(SparkTag(entry, "spark.not_null"))) {
			if (StringUtil::CIEquals(name, column.Name().GetIdentifierName())) {
				line += " NOT NULL";
			}
		}
		if (!column.Comment().IsNull()) {
			line += " COMMENT '" + EscapeSingleQuoted(column.Comment().ToString()) + "'";
		}
		bool partition = false;
		for (auto &name : partitions) {
			partition = partition || StringUtil::CIEquals(name, column.Name().GetIdentifierName());
		}
		(partition ? last : data).push_back(line);
	}
	auto location = SparkTag(entry, "spark.location");
	string text = location.empty() ? "CREATE TABLE " : "CREATE EXTERNAL TABLE ";
	text += QuoteIfNeeded(database) + "." + QuoteIfNeeded(relation.name) + " (\n  " + StringUtil::Join(data, ",\n  ") + ")\n";
	if (!entry.comment.IsNull()) {
		text += "COMMENT '" + EscapeSingleQuoted(entry.comment.ToString()) + "'\n";
	}
	if (!last.empty()) {
		text += "PARTITIONED BY (" + StringUtil::Join(last, ", ") + ")\n";
	}
	auto buckets = SparkMetaList(SparkTag(entry, "spark.bucket_columns"));
	if (!buckets.empty()) {
		text += "CLUSTERED BY (" + StringUtil::Join(buckets, ", ") + ")\n";
		auto sorts = SparkMetaList(SparkTag(entry, "spark.sort_columns"));
		if (!sorts.empty()) {
			text += "SORTED BY (" + StringUtil::Join(sorts, ", ") + ")\n";
		}
		text += "INTO " + SparkTag(entry, "spark.num_buckets") + " BUCKETS\n";
	}
	text += "ROW FORMAT SERDE '" + SparkTag(entry, "spark.hive_serde") + "'\n";
	auto options = SparkMetaPairs(SparkTag(entry, "spark.options"));
	std::stable_sort(options.begin(), options.end(),
	                 [](const pair<string, string> &a, const pair<string, string> &b) { return a.first < b.first; });
	vector<string> parts;
	for (auto &option : options) {
		parts.push_back("'" + EscapeSingleQuoted(option.first) + "' = '" +
		                EscapeSingleQuoted(SparkRedacted(option.first, option.second) ? "*********(redacted)" : option.second) +
		                "'");
	}
	if (!parts.empty()) {
		text += "WITH SERDEPROPERTIES (\n  " + StringUtil::Join(parts, ",\n  ") + ")\n";
	}
	text += "STORED AS\n  INPUTFORMAT '" + SparkTag(entry, "spark.hive_input") + "'\n  OUTPUTFORMAT '" +
	        SparkTag(entry, "spark.hive_output") + "'\n";
	if (!location.empty()) {
		text += "LOCATION '" + EscapeSingleQuoted(location) + "'\n";
	}
	return text;
}

static unique_ptr<TableRef> ShowCreateTableBind(ClientContext &context, TableFunctionBindInput &input) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	bool serde = input.inputs[1].GetValue<bool>();
	auto &entry = *relation.entry;
	if (relation.temporary) {
		throw BinderException("[EXPECT_PERMANENT_VIEW_NOT_TEMP] %s is a temp view. 'SHOW CREATE TABLE' expects a "
		                      "table or permanent view.",
		                      relation.name);
	}
	auto database = SparkDatabaseName(relation.schema);
	string text;
	string tail;
	vector<string> lines;
	auto props = PropertiesExpression(context, relation, "spark.tblproperties");
	if (relation.is_view) {
		if (serde) {
			// Spark: a view is shown like this with AS SERDE too
		}
		text = "CREATE VIEW " + QuoteIfNeeded(database) + "." + QuoteIfNeeded(relation.name) + " ";
		for (auto &column : RelationColumns(context, relation)) {
			lines.push_back(QuoteIfNeeded(column.name) +
			                (column.comment.IsNull() ? string() : " COMMENT '" + EscapeSingleQuoted(column.comment.ToString()) + "'"));
		}
		if (!lines.empty()) {
			text += "(\n  " + StringUtil::Join(lines, ",\n  ") + ")\n";
		}
		if (!entry.comment.IsNull()) {
			text += "COMMENT '" + EscapeSingleQuoted(entry.comment.ToString()) + "'\n";
		}
		tail = "AS " + SparkTag(entry, "spark.view_text") + "\n";
		string sql = "SELECT " + SparkSqlString(text) + " || system.spark.spark_meta_create_props(" + props + ", true) || " +
		             SparkSqlString(tail) + " AS createtab_stmt";
		return QueryRef(sql);
	}
	auto provider = SparkTag(entry, "spark.provider");
	if (serde) {
		if (!provider.empty() && !StringUtil::CIEquals(provider, "hive")) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1274] `spark_catalog`.`%s`.`%s` is a Spark data source table. "
			                      "Use `SHOW CREATE TABLE` without `AS SERDE` instead.",
			                      database, relation.name);
		}
	}
	bool hive = SparkIsHiveTable(entry.tags);
	if (hive && serde) {
		return QueryRef("SELECT " + SparkSqlString(HiveCreateText(relation, database)) +
		                " || system.spark.spark_meta_create_props(" + props + ", false) AS createtab_stmt");
	}
	if (hive) {
		// (the data source that reads the same files)
		auto storage = SparkTag(entry, "spark.hive_serde") + " " + SparkTag(entry, "spark.hive_input");
		static const vector<pair<string, string>> SOURCES = {
		    {"LazySimpleSerDe org.apache.hadoop.mapred.TextInputFormat", "text"},
		    {"ParquetHiveSerDe org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat", "parquet"},
		    {"OrcSerde org.apache.hadoop.hive.ql.io.orc.OrcInputFormat", "orc"},
		    {"AvroSerDe org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat", "avro"}};
		provider.clear();
		for (auto &source : SOURCES) {
			if (StringUtil::EndsWith(storage, "." + source.first)) {
				provider = source.second;
			}
		}
		if (provider.empty()) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1273] Failed to execute SHOW CREATE TABLE against table %s, which is "
			                      "created by Hive and uses the following unsupported serde configuration\n SERDE: %s "
			                      "INPUTFORMAT: %s OUTPUTFORMAT: %s\nPlease use `SHOW CREATE TABLE %s AS SERDE` to show Hive DDL "
			                      "instead.",
			                      relation.name, SparkTag(entry, "spark.hive_serde"), SparkTag(entry, "spark.hive_input"),
			                      SparkTag(entry, "spark.hive_output"), relation.name);
		}
	}
	text = (hive ? "CREATE TABLE " : "CREATE TABLE spark_catalog.") + QuoteIfNeeded(database) + "." +
	       QuoteIfNeeded(relation.name) + " ";
	auto defaults = SparkColumnDefaults(entry);
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		auto line = QuoteIfNeeded(column.Name().GetIdentifierName()) + " " + SparkSqlTypeName(column.Type());
		for (auto &name : SparkMetaList(SparkTag(entry, "spark.not_null"))) {
			if (StringUtil::CIEquals(name, column.Name().GetIdentifierName())) {
				line += " NOT NULL";
			}
		}
		for (auto &constraint : entry.Cast<TableCatalogEntry>().GetConstraints()) {
			if (constraint->type == ConstraintType::NOT_NULL &&
			    constraint->Cast<NotNullConstraint>().index == column.Logical()) {
				line += " NOT NULL";
			}
		}
		for (auto &item : defaults) {
			if (StringUtil::CIEquals(item.first, column.Name().GetIdentifierName())) {
				line += " DEFAULT " + item.second;
			}
		}
		if (!column.Comment().IsNull()) {
			line += " COMMENT '" + EscapeSingleQuoted(column.Comment().ToString()) + "'";
		}
		lines.push_back(line);
	}
	text += "(\n  " + StringUtil::Join(lines, ",\n  ") + ")\n";
	text += "USING " + (provider.empty() ? string("hive") : provider) + "\n";
	auto options = SparkMetaPairs(SparkTag(entry, "spark.options"));
	if (!options.empty() && !hive) {
		std::stable_sort(options.begin(), options.end(),
		                 [](const pair<string, string> &a, const pair<string, string> &b) { return a.first < b.first; });
		vector<string> parts;
		for (auto &option : options) {
			parts.push_back("'" + EscapeSingleQuoted(option.first) + "' = '" +
			                EscapeSingleQuoted(SparkRedacted(option.first, option.second) ? "*********(redacted)" : option.second) + "'");
		}
		text += "OPTIONS (\n  " + StringUtil::Join(parts, ",\n  ") + ")\n";
	}
	auto partitions = SparkMetaList(SparkTag(entry, "spark.partition_columns"));
	if (!partitions.empty()) {
		text += "PARTITIONED BY (" + StringUtil::Join(partitions, ", ") + ")\n";
	}
	auto buckets = SparkMetaList(SparkTag(entry, "spark.bucket_columns"));
	if (!buckets.empty()) {
		text += "CLUSTERED BY (" + StringUtil::Join(buckets, ", ") + ")\n";
		auto sorts = SparkMetaList(SparkTag(entry, "spark.sort_columns"));
		if (!sorts.empty()) {
			text += "SORTED BY (" + StringUtil::Join(sorts, ", ") + ")\n";
		}
		text += "INTO " + SparkTag(entry, "spark.num_buckets") + " BUCKETS\n";
	}
	if (!entry.comment.IsNull()) {
		text += "COMMENT '" + EscapeSingleQuoted(entry.comment.ToString()) + "'\n";
	}
	auto location = SparkTag(entry, "spark.location");
	if (!location.empty()) {
		text += "LOCATION '" + EscapeSingleQuoted(location) + "'\n";
	}
	string sql = "SELECT " + SparkSqlString(text) + " || system.spark.spark_meta_create_props(" + props +
	             ", false) AS createtab_stmt";
	return QueryRef(sql);
}

//! The TBLPROPERTIES clause of SHOW CREATE TABLE (sorted by key; view.* properties left out of a view's), '' when empty
static void MetaCreatePropsFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto value = args.data[0].GetValue(row);
		bool view = args.data[1].GetValue(row).GetValue<bool>();
		vector<pair<string, string>> props;
		if (!value.IsNull()) {
			for (auto &item : ListValue::GetChildren(value)) {
				auto &fields = StructValue::GetChildren(item);
				auto key = fields[0].ToString();
				if (view && StringUtil::StartsWith(key, "view.")) {
					continue;
				}
				auto text = fields[1].ToString();
				props.emplace_back(key, !view && SparkRedacted(key, text) ? "*********(redacted)" : text);
			}
		}
		std::stable_sort(props.begin(), props.end(),
		                 [](const pair<string, string> &a, const pair<string, string> &b) { return a.first < b.first; });
		vector<string> parts;
		for (auto &p : props) {
			parts.push_back("'" + EscapeSingleQuoted(p.first) + "' = '" + EscapeSingleQuoted(p.second) + "'");
		}
		result.SetValue(row, Value(props.empty() ? string() : "TBLPROPERTIES (\n  " + StringUtil::Join(parts, ",\n  ") + ")\n"));
	}
}

//===----------------------------------------------------------------------===//
// DESC FUNCTION [EXTENDED] name / SHOW [USER | SYSTEM | ALL] FUNCTIONS [LIKE pattern]
//===----------------------------------------------------------------------===//

struct SparkFunctionDoc {
	const char *name;
	const char *class_name;
	const char *usage;
	const char *extended;
};

static const SparkFunctionDoc SPARK_FUNCTION_DOCS[] = {
#include "spark_function_docs.inc"
};

static string ConstantArgument(FunctionBindExpressionInput &input, idx_t index);

//! The class of a function CREATE FUNCTION f AS 'class' made, its name in `name`; empty: another macro
static string ClassFunction(const CatalogEntry &entry, string &name) {
	if (entry.type != CatalogType::MACRO_ENTRY || entry.internal) {
		return string();
	}
	auto &macros = entry.Cast<MacroCatalogEntry>().macros;
	if (macros.size() != 1 || macros[0]->type != MacroType::SCALAR_MACRO) {
		return string();
	}
	auto &body = *macros[0]->Cast<ScalarMacroFunction>().expression;
	if (body.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return string();
	}
	auto &call = body.Cast<FunctionExpression>();
	auto &arguments = call.GetArguments();
	if (call.FunctionName() != Identifier("spark_class_function") || arguments.size() < 2) {
		return string();
	}
	auto text = [&](idx_t i) {
		return arguments[i].GetExpression().Cast<ConstantExpression>().GetLiteral().text;
	};
	name = text(1);
	return text(0);
}

static mutex class_function_lock;
static std::atomic<bool> any_class_function {false};

static unordered_set<string> &ClassFunctionNames() {
	static unordered_set<string> names;
	return names;
}

void SparkAddClassFunction(const string &stored_name) {
	lock_guard<mutex> guard(class_function_lock);
	ClassFunctionNames().insert(stored_name);
	any_class_function = true;
}

bool SparkAnyClassFunction() {
	return any_class_function;
}

bool SparkIsClassFunction(const string &stored_name) {
	if (!any_class_function) {
		return false;
	}
	lock_guard<mutex> guard(class_function_lock);
	return ClassFunctionNames().count(stored_name) > 0;
}

static optional_ptr<SchemaCatalogEntry> FunctionSchema(ClientContext &context, const Value &database) {
	CheckDatabase(context, database);
	auto name = database.IsNull() ? string() : database.ToString();
	auto schema = StringUtil::CIEquals(name, "default") ? string("main") : name;
	if (database.IsNull()) {
		schema = ClientData::Get(context).catalog_search_path->GetDefault().GetSchema().GetIdentifierName();
	}
	CatalogEntryRetriever retriever(context);
	// (not the schema `main` of DuckDB's own catalogs)
	auto catalog = Identifier(DatabaseManager::GetDefaultDatabase(context));
	return Catalog::GetSchema(retriever,
	                          EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(catalog, Identifier(schema), Identifier())),
	                          OnEntryNotFound::RETURN_NULL);
}

//! The class functions of a database, by name: name -> class
static std::map<string, string> ClassFunctions(ClientContext &context, const Value &database, string &database_name) {
	std::map<string, string> result;
	auto schema = FunctionSchema(context, database);
	if (!schema) {
		return result;
	}
	database_name = SparkDatabaseName(schema->name.GetIdentifierName());
	schema->Scan(context, CatalogType::SCALAR_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
		string name;
		auto class_name = ClassFunction(entry, name);
		if (!name.empty()) {
			result[name] = class_name;
		}
	});
	return result;
}

//! spark_check_new_function(database, stored name, name, mode): true, or ROUTINE_ALREADY_EXISTS
static unique_ptr<Expression> CheckNewFunctionBind(FunctionBindExpressionInput &input) {
	auto database = ConstantArgument(input, 0);
	auto schema = FunctionSchema(input.context, database.empty() ? Value() : Value(database));
	if (schema && ConstantArgument(input, 3) == "error" &&
	    schema->GetEntry(schema->GetCatalogTransaction(input.context), CatalogType::MACRO_ENTRY,
	                     Identifier(ConstantArgument(input, 1)))) {
		throw CatalogException("[ROUTINE_ALREADY_EXISTS] Cannot create the function `%s`.`%s` because it already exists. Choose "
		                       "a different name, drop or replace the existing function, or add the IF NOT EXISTS clause to "
		                       "tolerate a pre-existing function.",
		                       SparkDatabaseName(schema->name.GetIdentifierName()), ConstantArgument(input, 2));
	}
	SparkAddClassFunction(ConstantArgument(input, 1));
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
}

//! spark_class_function(class, name, arguments...): a call of a function of CREATE FUNCTION f AS 'class'
static unique_ptr<Expression> ClassFunctionBind(FunctionBindExpressionInput &input) {
	throw BinderException("[CANNOT_LOAD_FUNCTION_CLASS] Cannot load class %s when registering the function `%s`, please make "
	                      "sure it is on the classpath.",
	                      ConstantArgument(input, 0), ConstantArgument(input, 1));
}

//! REFRESH FUNCTION loads the function's class again
static unique_ptr<TableRef> RefreshFunctionBind(ClientContext &context, TableFunctionBindInput &input) {
	auto name = input.inputs[0].GetValue<string>();
	string database_name;
	auto functions = ClassFunctions(context, input.inputs[1], database_name);
	auto entry = functions.find(StringUtil::Lower(name));
	if (entry == functions.end()) {
		throw BinderException("[UNRESOLVED_ROUTINE] Cannot resolve function `%s` on search path [`system`.`builtin`, "
		                      "`system`.`session`, `spark_catalog`.`default`].",
		                      name);
	}
	throw BinderException("[CANNOT_LOAD_FUNCTION_CLASS] Cannot load class %s when registering the function "
	                      "`spark_catalog`.`%s`.`%s`, please make sure it is on the classpath.",
	                      entry->second, database_name, entry->first);
}

static unique_ptr<TableRef> DescribeFunctionBind(ClientContext &context, TableFunctionBindInput &input) {
	auto name = input.inputs[0].GetValue<string>();
	bool extended = input.inputs[1].GetValue<bool>();
	auto &database = input.inputs[2];
	RowsBuilder rows({"function_desc"});
	string database_name;
	auto functions = ClassFunctions(context, database, database_name);
	auto created = functions.find(StringUtil::Lower(name));
	if (created != functions.end() && (!database.IsNull() || !IsSparkFunction(created->first))) {
		rows.AddLiterals({"Function: spark_catalog." + database_name + "." + created->first});
		rows.AddLiterals({"Class: " + created->second});
		rows.AddLiterals({"Usage: N/A."});
		if (extended) {
			rows.AddLiterals({"Extended Usage:\n    No example/argument for " + created->first + ".\n"});
		}
		return rows.Build();
	}
	for (auto &doc : SPARK_FUNCTION_DOCS) {
		if (!StringUtil::CIEquals(doc.name, name)) {
			continue;
		}
		rows.AddLiterals({string("Function: ") + doc.name});
		if (*doc.class_name) {
			rows.AddLiterals({string("Class: ") + doc.class_name});
		}
		rows.AddLiterals({string("Usage: ") + doc.usage});
		if (extended) {
			rows.AddLiterals({string("Extended Usage:") + doc.extended});
		}
		return rows.Build();
	}
	throw BinderException("[UNRESOLVED_ROUTINE] Cannot resolve function `%s` on search path [`system`.`builtin`, "
	                      "`system`.`session`, `spark_catalog`.`default`].",
	                      name);
}

static unique_ptr<TableRef> ShowFunctionsBind(ClientContext &context, TableFunctionBindInput &input) {
	auto kind = input.inputs[0].GetValue<string>();
	auto pattern = input.inputs[1];
	vector<string> names;
	if (kind != "user") {
		for (auto &doc : SPARK_FUNCTION_DOCS) {
			if (pattern.IsNull() || SparkNameMatches(doc.name, pattern.ToString())) {
				names.emplace_back(doc.name);
			}
		}
	}
	if (kind != "system") {
		string database_name;
		for (auto &function : ClassFunctions(context, input.inputs[2], database_name)) {
			if (pattern.IsNull() || SparkNameMatches(function.first, pattern.ToString())) {
				names.push_back("spark_catalog." + database_name + "." + function.first);
			}
		}
	} else {
		CheckDatabase(context, input.inputs[2]);
	}
	std::sort(names.begin(), names.end());
	RowsBuilder rows({"function"});
	for (auto &name : names) {
		rows.AddLiterals({name});
	}
	return rows.Build();
}

//===----------------------------------------------------------------------===//
// Writing: the statements of a Spark command (the grammar's SPARK_COMMAND, one MultiStatement)
//===----------------------------------------------------------------------===//

//! The qualified side table for a relation name `"c"."s"."t"` (its catalog when it has three parts)
static string SideTableFor(const string &name_text) {
	QualifiedName name;
	string error;
	string prefix;
	if (QualifiedName::TryParse(name_text, name, error) && !name.Catalog().GetIdentifierName().empty()) {
		prefix = SparkSqlIdentifier(name.Catalog().GetIdentifierName()) + ".";
	}
	return prefix + SparkSqlIdentifier(SPARK_META_SCHEMA) + "." + SparkSqlIdentifier(SPARK_META_TABLE);
}

static void EnsureSideTable(vector<string> &statements, const string &side) {
	auto dot = side.rfind('.');
	auto schema = side.substr(0, dot);
	statements.push_back("CREATE SCHEMA IF NOT EXISTS " + schema);
	statements.push_back("CREATE TABLE IF NOT EXISTS " + side +
	                     " (id VARCHAR, kind VARCHAR, key VARCHAR, value VARCHAR, seq BIGINT)");
	// rows of entries that no longer exist (dropped, also natively; replaced) are never read again: remove them
	statements.push_back("DELETE FROM " + side +
	                     " WHERE id NOT LIKE 'schema:%' AND id NOT IN (SELECT tags['spark.id'] FROM duckdb_tables() "
	                     "WHERE tags['spark.id'] IS NOT NULL UNION ALL SELECT tags['spark.id'] FROM duckdb_views() WHERE "
	                     "tags['spark.id'] IS NOT NULL UNION ALL SELECT tags['spark.id'] FROM duckdb_schemas() WHERE "
	                     "tags['spark.id'] IS NOT NULL)");
}

static string InsertRows(const string &side, const string &id, const string &kind,
                         const vector<pair<string, string>> &rows, bool null_values = false,
                         const string &filter = string()) {
	vector<string> values;
	for (auto &row : rows) {
		// (the row's position orders row_number(): Spark's analyzer rejects a ranking function without ORDER BY)
		values.push_back("(" + SparkSqlString(row.first) + ", " +
		                 (null_values ? string("NULL::VARCHAR") : SparkSqlString(row.second)) + ", " +
		                 to_string(values.size()) + ")");
	}
	return "INSERT INTO " + side + " SELECT " + id + ", " + SparkSqlString(kind) +
	       ", k, v, (SELECT coalesce(max(seq), 0) FROM " + side + ") + row_number() OVER (ORDER BY i) FROM (VALUES " +
	       StringUtil::Join(values, ", ") + ") AS __spark_rows(k, v, i)" + (filter.empty() ? "" : " WHERE " + filter);
}

//! A partition spec as the side table keys it: JSON pairs with lower-case column names
static string PartitionKey(const string &spec_json) {
	auto pairs = SparkMetaPairs(spec_json);
	for (auto &p : pairs) {
		p.first = StringUtil::Lower(p.first);
	}
	return SparkMetaPairsJson(pairs);
}

//! The object kind ("table" / "view") a table-property command was written for: its last argument
static idx_t arg_count_kind(const vector<string> &args) {
	return args.size() - 1;
}

vector<string> SparkCommandStatements(const vector<string> &args) {
	vector<string> statements;
	if (args.empty()) {
		throw InternalException("spark command: no arguments");
	}
	auto &kind = args[0];
	auto arg = [&](idx_t i) -> const string & {
		if (i >= args.size()) {
			throw InternalException("spark command %s: missing argument %d", kind, i);
		}
		return args[i];
	};
	if (kind == "set_tblproperties" || kind == "unset_tblproperties") {
		auto &name = arg(1);
		auto side = SideTableFor(name);
		auto id = "system.spark.spark_entry_id(" + SparkSqlString(name) + ", '" + arg(arg_count_kind(args)) + "')";
		EnsureSideTable(statements, side);
		// the property `comment` is the table's comment (Spark keeps both in one map)
		auto comment_target = string(arg(arg_count_kind(args)) == "view" ? "VIEW " : "TABLE ") + name;
		if (kind == "set_tblproperties") {
			vector<pair<string, string>> properties;
			for (auto &property : SparkMetaPairs(arg(2))) {
				if (property.first == "comment") {
					statements.push_back("COMMENT ON " + comment_target + " IS " + SparkSqlString(property.second));
				} else {
					properties.push_back(property);
				}
			}
			if (!properties.empty()) {
				statements.push_back(InsertRows(side, id, "tblprop", properties));
			}
		} else {
			vector<pair<string, string>> keys;
			for (auto &key : SparkMetaList(arg(3))) {
				if (key == "comment") {
					statements.push_back("COMMENT ON " + comment_target + " IS NULL");
					continue;
				}
				keys.emplace_back(key, string());
			}
			if (keys.empty()) {
				return statements;
			}
			string filter;
			if (arg(2) != "1") {
				// UNSET without IF EXISTS: every key must be set (UNSET_NONEXISTENT_PROPERTIES)
				auto props = "system.spark.spark_meta_props(system.spark.spark_entry_tag(" + SparkSqlString(name) +
				             ", 'relation', 'spark.tblproperties'), (SELECT list({'k': key, 'v': value} ORDER BY seq) "
				             "FROM " +
				             side + " WHERE id = " + id + " AND kind = 'tblprop'))";
				filter = "system.spark.spark_check_unset(" + props + ", " + SparkSqlString(arg(3)) + ", " +
				         SparkSqlString(name) + ")";
			}
			statements.push_back(InsertRows(side, id, "tblprop", keys, true, filter));
		}
		return statements;
	}
	if (kind == "create_class_function") {
		// arguments: database (or ''), name, class, what to do when it exists. The macro takes any arguments (its unused
		// parameters keep DuckDB from binding the body before it is called)
		auto name = StringUtil::Lower(arg(2));
		auto database = StringUtil::CIEquals(arg(1), "default") ? string("main") : arg(1);
		auto stored = (IsSparkFunction(name) ? SPARK_CLASS_FUNCTION_PREFIX : "") + name;
		statements.push_back("SET VARIABLE __spark_check = system.spark.spark_check_new_function(" + SparkSqlString(arg(1)) +
		                     ", " + SparkSqlString(stored) + ", " + SparkSqlString(name) + ", " + SparkSqlString(arg(4)) + ")");
		statements.push_back("RESET VARIABLE __spark_check");
		vector<string> parameters, arguments;
		for (idx_t i = 0; i < 64; i++) {
			parameters.push_back("__p" + to_string(i) + " := NULL");
			arguments.push_back("__p" + to_string(i));
		}
		statements.push_back("CREATE " + string(arg(4) == "replace" ? "OR REPLACE " : "") + "MACRO " +
		                     (arg(4) == "ignore" ? "IF NOT EXISTS " : "") +
		                     (database.empty() ? "" : SparkSqlIdentifier(database) + ".") + SparkSqlIdentifier(stored) + "(" +
		                     StringUtil::Join(parameters, ", ") + ") AS system.spark.spark_class_function(" +
		                     SparkSqlString(arg(3)) + ", " + SparkSqlString(name) + ", " + StringUtil::Join(arguments, ", ") +
		                     ")");
		return statements;
	}
	if (kind == "set_dblocation") {
		auto side = SideTableFor(string());
		EnsureSideTable(statements, side);
		statements.push_back(InsertRows(side, "system.spark.spark_entry_id(" + SparkSqlString(arg(1)) + ", 'database')",
		                                "dblocation", {{"location", arg(2)}}));
		return statements;
	}
	if (kind == "add_resources") {
		vector<string> calls;
		for (idx_t i = 2; i < args.size(); i++) {
			calls.push_back("system.spark.spark_add_resource(" + SparkSqlString(arg(1)) + ", " + SparkSqlString(args[i]) + ")");
		}
		statements.push_back("SET VARIABLE __spark_check = " + StringUtil::Join(calls, " AND "));
		statements.push_back("RESET VARIABLE __spark_check");
		return statements;
	}
	if (kind == "set_dbproperties" || kind == "comment_database") {
		auto &database = arg(1);
		auto side = SideTableFor(string());
		auto id = "system.spark.spark_entry_id(" + SparkSqlString(database) + ", 'database')";
		EnsureSideTable(statements, side);
		if (kind == "set_dbproperties") {
			statements.push_back(InsertRows(side, id, "dbprop", SparkMetaPairs(arg(2))));
		} else {
			statements.push_back(InsertRows(side, id, "dbcomment", {{"comment", arg(2)}}));
		}
		return statements;
	}
	if (kind == "add_partitions" || kind == "drop_partitions") {
		auto &name = arg(1);
		auto side = SideTableFor(name);
		auto id = "system.spark.spark_entry_id(" + SparkSqlString(name) + ", 'relation')";
		bool add = kind == "add_partitions";
		// arguments: table, IF [NOT] EXISTS, the partitions' specs (ADD: spec, location, spec, location, ...)
		const idx_t step = add ? 2 : 1;
		vector<string> checks;
		if (arg(2) != "1") {
			// without IF [NOT] EXISTS: PARTITIONS_ALREADY_EXIST / PARTITIONS_NOT_FOUND
			for (idx_t i = 3; i < args.size(); i += step) {
				checks.push_back("system.spark.spark_check_partition(" + SparkSqlString(name) + ", " +
				                 SparkSqlString(args[i]) + ", " + (add ? "'new'" : "'dropped'") + ")");
			}
		}
		for (idx_t i = 4; add && i < args.size(); i += step) {
			if (!args[i].empty()) {
				checks.push_back("system.spark.spark_check_partition_location(" + SparkSqlString(name) + ", " +
				                 SparkSqlString(args[i]) + ")");
			}
		}
		if (!checks.empty()) {
			statements.push_back("SET VARIABLE __spark_check = " + StringUtil::Join(checks, " AND "));
			statements.push_back("RESET VARIABLE __spark_check");
		}
		EnsureSideTable(statements, side);
		vector<pair<string, string>> specs;
		for (idx_t i = 3; i < args.size(); i += step) {
			// (the value: the partition's own directory, or 1)
			auto location = add ? args[i + 1] : string();
			bool absolute = StringUtil::StartsWith(location, "/") || StringUtil::StartsWith(location, "file:/");
			specs.emplace_back(PartitionKey(args[i]), absolute ? location : "1");
		}
		auto check = "system.spark.spark_check_partition_spec(" + SparkSqlString(name) + ", k)";
		if (add) {
			if (arg(2) == "1") {
				// IF NOT EXISTS: a registered partition keeps its directory
				check += " AND k NOT IN (SELECT key FROM (SELECT key, last(value ORDER BY seq) AS v FROM " + side +
				         " WHERE id = " + id + " AND kind = 'partition' GROUP BY key) WHERE v IS NOT NULL)";
			}
			statements.push_back(InsertRows(side, id, "partition", specs, false, check));
		} else {
			statements.push_back(InsertRows(side, id, "partition", specs, true, check));
			// Spark deletes the partition's data
			for (idx_t i = 3; i < args.size(); i++) {
				vector<string> conditions;
				for (auto &column : SparkMetaPairs(args[i])) {
					conditions.push_back(SparkSqlIdentifier(column.first) + " IS NOT DISTINCT FROM " +
					                     (column.second == "\x01null" ? string("NULL") : SparkSqlString(column.second)));
				}
				// (a table over files has no rows here, and its files stay: Spark's external table)
				conditions.push_back("system.spark.spark_dropped_partition()");
				statements.push_back("DELETE FROM " + name + " WHERE " + StringUtil::Join(conditions, " AND "));
			}
		}
		return statements;
	}
	if (kind == "repair_partitions") {
		// arguments: table, ADD | DROP | SYNC
		auto side = SideTableFor(arg(1));
		EnsureSideTable(statements, side);
		statements.push_back("INSERT INTO " + side + " SELECT system.spark.spark_entry_id(" + SparkSqlString(arg(1)) +
		                     ", 'relation'), 'partition', k, v, (SELECT coalesce(max(seq), 0) FROM " + side +
		                     ") + row_number() OVER (ORDER BY k) FROM system.spark.spark_repair_table(" +
		                     SparkSqlString(arg(1)) + ", " + SparkSqlString(arg(2)) + ")");
		return statements;
	}
	if (kind == "rename_partition") {
		// arguments: table, the partition's spec, its new spec
		auto &name = arg(1);
		auto side = SideTableFor(name);
		auto id = "system.spark.spark_entry_id(" + SparkSqlString(name) + ", 'relation')";
		statements.push_back("SET VARIABLE __spark_check = system.spark.spark_check_partition(" + SparkSqlString(name) +
		                     ", " + SparkSqlString(arg(2)) + ", 'known') AND system.spark.spark_check_partition(" +
		                     SparkSqlString(name) + ", " + SparkSqlString(arg(3)) + ", 'new')");
		statements.push_back("RESET VARIABLE __spark_check");
		EnsureSideTable(statements, side);
		// (a table over files: the partition keeps its directory)
		statements.push_back("INSERT INTO " + side + " SELECT " + id + ", 'partition', " +
		                     SparkSqlString(PartitionKey(arg(3))) + ", system.spark.spark_partition_place(" +
		                     SparkSqlString(name) + ", " + SparkSqlString(PartitionKey(arg(2))) +
		                     "), (SELECT coalesce(max(seq), 0) + 1 FROM " + side + ")");
		statements.push_back(InsertRows(side, id, "partition", {{PartitionKey(arg(2)), "1"}}, true));
		// the partition's rows move to the new values
		vector<string> sets, conditions;
		auto to = SparkMetaPairs(arg(3));
		for (auto &column : SparkMetaPairs(arg(2))) {
			conditions.push_back("CAST(" + SparkSqlIdentifier(column.first) + " AS VARCHAR) IS NOT DISTINCT FROM " +
			                     (column.second == string("\x01null", 5) ? string("NULL") : SparkSqlString(column.second)));
		}
		for (auto &column : to) {
			sets.push_back(SparkSqlIdentifier(column.first) + " = " +
			               (column.second == string("\x01null", 5) ? string("NULL") : SparkSqlString(column.second)));
		}
		conditions.push_back("system.spark.spark_dropped_partition()");
		statements.push_back("UPDATE " + name + " SET " + StringUtil::Join(sets, ", ") + " WHERE " +
		                     StringUtil::Join(conditions, " AND "));
		return statements;
	}
	if (kind == "set_location") {
		// arguments: table, the location
		auto &name = arg(1);
		auto side = SideTableFor(name);
		EnsureSideTable(statements, side);
		// (the call replaces the table's entry; no row is inserted)
		statements.push_back("INSERT INTO " + side + " SELECT NULL, NULL, NULL, NULL, NULL WHERE "
		                     "system.spark.spark_set_location(" + SparkSqlString(name) + ", " + SparkSqlString(arg(2)) + ")");
		return statements;
	}
	if (kind == "set_serde") {
		// arguments: table, the SerDe class (or empty), the properties
		auto &name = arg(1);
		auto side = SideTableFor(name);
		EnsureSideTable(statements, side);
		// (the call replaces the table's entry; no row is inserted)
		statements.push_back("INSERT INTO " + side + " SELECT NULL, NULL, NULL, NULL, NULL WHERE "
		                     "system.spark.spark_set_serde(" + SparkSqlString(name) + ", " + SparkSqlString(arg(2)) + ", " +
		                     SparkSqlString(arg(3)) + ")");
		return statements;
	}
	if (kind == "set_partition_location") {
		// arguments: table, the partition's spec, the location
		auto &name = arg(1);
		auto side = SideTableFor(name);
		statements.push_back("SET VARIABLE __spark_check = system.spark.spark_check_partition(" + SparkSqlString(name) +
		                     ", " + SparkSqlString(arg(2)) + ", 'known') AND system.spark.spark_check_partition_location(" +
		                     SparkSqlString(name) + ", " + SparkSqlString(arg(3)) + ")");
		statements.push_back("RESET VARIABLE __spark_check");
		EnsureSideTable(statements, side);
		statements.push_back(InsertRows(side, "system.spark.spark_entry_id(" + SparkSqlString(name) + ", 'relation')",
		                                "partition", {{PartitionKey(arg(2)), arg(3)}}));
		return statements;
	}
	if (kind == "change_column") {
		// arguments: table, column, new name, type, has comment, comment, position
		auto &name = arg(1);
		// the check is bound (and raises) in a statement that returns no rows
		statements.push_back("SET VARIABLE __spark_check = system.spark.spark_check_change_column(" +
		                     SparkSqlString(name) + ", " + SparkSqlString(arg(2)) + ", " + SparkSqlString(arg(3)) +
		                     ", " + SparkSqlString(arg(4)) + ", " + SparkSqlString(arg(7)) + ")");
		statements.push_back("RESET VARIABLE __spark_check");
		if (arg(5) == "1") {
			statements.push_back("COMMENT ON COLUMN " + name + "." + SparkSqlIdentifier(arg(2)) + " IS " +
			                     SparkSqlString(arg(6)));
		}
		return statements;
	}
	throw InternalException("spark command: unknown command %s", kind);
}

//===----------------------------------------------------------------------===//
// Bind-time helpers of the commands: constants of the catalog entry a command changes
//===----------------------------------------------------------------------===//

static string ConstantArgument(FunctionBindExpressionInput &input, idx_t i) {
	if (i >= input.children.size() || !input.children[i]->IsFoldable()) {
		throw BinderException("spark catalog helper: constant argument expected");
	}
	auto value = ExpressionExecutor::EvaluateScalar(input.context, *input.children[i]);
	return value.IsNull() ? string() : value.ToString();
}

static optional_ptr<CatalogEntry> CommandEntry(ClientContext &context, const string &name_text, const string &kind) {
	if (kind == "database") {
		auto schema = StringUtil::CIEquals(name_text, "default") ? string("main") : name_text;
		CatalogEntryRetriever retriever(context);
		auto entry = Catalog::GetSchema(
		    retriever, EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(schema))),
		    OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			throw CatalogException("[SCHEMA_NOT_FOUND] The schema `%s` cannot be found. Verify the spelling and "
			                       "correctness of the schema and catalog.",
			                       name_text);
		}
		return entry.get();
	}
	QualifiedName name;
	string error;
	if (!QualifiedName::TryParse(name_text, name, error)) {
		throw ParserException(error);
	}
	CatalogEntryRetriever retriever(context);
	auto bound = Binder::BindTableName(retriever, name);
	return Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, bound), OnEntryNotFound::THROW_EXCEPTION);
}

static unique_ptr<Expression> EntryIdBind(FunctionBindExpressionInput &input) {
	auto name = ConstantArgument(input, 0);
	auto kind = ConstantArgument(input, 1);
	// ('table' / 'view': the relation ALTER TABLE / ALTER VIEW ... TBLPROPERTIES names)
	bool typed = kind == "table" || kind == "view";
	auto entry = CommandEntry(input.context, name, typed ? string("relation") : kind);
	auto &dialect = ClientConfig::GetConfig(input.context).current_dialect;
	if (typed && dialect.has_value() && *dialect == "spark_strict" &&
	    (entry->type == CatalogType::VIEW_ENTRY) != (kind == "view")) {
		bool view = kind == "view";
		throw BinderException("[_LEGACY_ERROR_TEMP_%s] %s is a %s. 'ALTER %s ... SET TBLPROPERTIES' expects a %s. Please use "
		                      "ALTER %s instead.",
		                      view ? "1015" : "1013", entry->name.GetIdentifierName(), view ? "table" : "view",
		                      view ? "VIEW" : "TABLE", view ? "view" : "table", view ? "TABLE" : "VIEW");
	}
	string id = SparkTag(*entry, SPARK_TAG_ID);
	if (id.empty()) {
		// an entry created outside the Spark dialects (DuckDB SQL, DuckDB's own main schema): keyed by name
		id = (kind == "database" ? "schema:" : "name:") + entry->ParentCatalog().GetName().GetIdentifierName() + "." +
		     (kind == "database" ? string() : entry->ParentSchema().name.GetIdentifierName() + ".") +
		     entry->name.GetIdentifierName();
	}
	return make_uniq<BoundConstantExpression>(Value(id));
}

static unique_ptr<Expression> EntryTagBind(FunctionBindExpressionInput &input) {
	auto entry = CommandEntry(input.context, ConstantArgument(input, 0), ConstantArgument(input, 1));
	return make_uniq<BoundConstantExpression>(Value(SparkTag(*entry, ConstantArgument(input, 2))));
}

//! spark_check_unset(properties, keys_json, table): true, or UNSET_NONEXISTENT_PROPERTIES
static void CheckUnsetFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto props = args.data[0].GetValue(row);
		vector<string> missing;
		for (auto &key : SparkMetaList(args.data[1].GetValue(row).ToString())) {
			bool found = false;
			if (!props.IsNull()) {
				for (auto &item : ListValue::GetChildren(props)) {
					found = found || StructValue::GetChildren(item)[0].ToString() == key;
				}
			}
			if (!found) {
				missing.push_back("`" + key + "`");
			}
		}
		if (!missing.empty()) {
			QualifiedName name;
			string error;
			QualifiedName::TryParse(args.data[2].GetValue(row).ToString(), name, error);
			throw InvalidInputException("[UNSET_NONEXISTENT_PROPERTIES] Attempted to unset non-existent properties [%s] "
			                            "in table `spark_catalog`.`%s`.`%s`.",
			                            StringUtil::Join(missing, ", "),
			                            SparkDatabaseName(name.Schema().GetIdentifierName().empty()
			                                                  ? string("main")
			                                                  : name.Schema().GetIdentifierName()),
			                            name.Name().GetIdentifierName());
		}
		result.SetValue(row, Value::BOOLEAN(true));
	}
}

//! spark_check_partition_spec(table, spec_json): a partition spec must name every partition column of the table
static unique_ptr<Expression> CheckPartitionSpecBind(FunctionBindExpressionInput &input) {
	auto name = ConstantArgument(input, 0);
	auto entry = CommandEntry(input.context, name, "relation");
	auto columns = SparkMetaList(SparkTag(*entry, "spark.partition_columns"));
	if (columns.empty()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1231] PARTITION spec is not allowed on the non-partitioned table "
		                      "`spark_catalog`.`%s`.`%s`.",
		                      SparkDatabaseName(entry->ParentSchema().name.GetIdentifierName()),
		                      entry->name.GetIdentifierName());
	}
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
}

//! spark_check_partition_location(table, location): ALTER TABLE ... ADD PARTITION ... LOCATION over existing files adds
//! their rows to the table in Spark; only a table over files reads them here
static unique_ptr<Expression> CheckPartitionLocationBind(FunctionBindExpressionInput &input) {
	auto entry = CommandEntry(input.context, ConstantArgument(input, 0), "relation");
	auto location = ConstantArgument(input, 1);
	bool absolute = StringUtil::StartsWith(location, "/") || StringUtil::StartsWith(location, "file:/");
	if (SparkHasTag(*entry, "spark.location")) {
		if (!absolute) {
			ThrowLocationTable("ADD PARTITION with the relative or remote LOCATION " + location);
		}
	} else if (LocationHasFiles(input.context, location)) {
		ThrowLocationTable("ADD PARTITION over the existing files of " + location);
	}
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
}

//! The directory of a registered partition of a table over files ("1": of another table)
static string PartitionPlace(const CatalogEntry &table, const SparkFilePartition &partition) {
	if (!SparkHasTag(table, "spark.location")) {
		return "1";
	}
	if (!partition.location.empty()) {
		return partition.location;
	}
	auto location = SparkTag(table, "spark.location");
	for (auto &column : SparkMetaList(SparkTag(table, "spark.partition_columns"))) {
		for (auto &item : partition.values) {
			if (StringUtil::CIEquals(item.first, column)) {
				location += "/" + SparkEscapePathName(column) + "=" +
				            (item.second == "__HIVE_DEFAULT_PARTITION__" ? item.second : SparkEscapePathName(item.second));
			}
		}
	}
	return location;
}

//! spark_partition_place(table, key): PartitionPlace
static unique_ptr<Expression> PartitionPlaceBind(FunctionBindExpressionInput &input) {
	auto entry = CommandEntry(input.context, ConstantArgument(input, 0), "relation");
	SparkFilePartition partition;
	partition.values = SparkMetaPairs(ConstantArgument(input, 1));
	for (auto &item : partition.values) {
		if (item.second == string("\x01null", 5)) {
			item.second = "__HIVE_DEFAULT_PARTITION__";
		}
	}
	for (auto &registered : RegisteredPartitions(input.context, *entry)) {
		if (registered.values == partition.values) {
			partition.location = registered.location;
		}
	}
	return make_uniq<BoundConstantExpression>(Value(PartitionPlace(*entry, partition)));
}

//! spark_set_location(table, location): ALTER TABLE ... SET LOCATION. False, when done
static void SetLocationFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto entry = CommandEntry(context, args.data[0].GetValue(0).ToString(), "relation");
	auto location = args.data[1].GetValue(0).ToString();
	if (StringUtil::StartsWith(location, "/")) {
		location = "file:" + location;
	}
	if (entry->type != CatalogType::TABLE_ENTRY) {
		throw BinderException("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'ALTER TABLE ... SET LOCATION ...' expects a table but "
		                      "`spark_catalog`.`%s`.`%s` is a view.",
		                      SparkDatabaseName(entry->ParentSchema().name.GetIdentifierName()), entry->name);
	}
	auto &table = entry->Cast<TableCatalogEntry>();
	if (!StringUtil::StartsWith(location, "file:/")) {
		ThrowLocationTable("SET LOCATION with the relative or remote path " + location);
	}
	bool files = SparkHasTag(table, "spark.location");
	if (!SparkIsFileFormat(SparkTableFormat(table.tags))) {
		ThrowLocationTable("SET LOCATION of a table that has no file format of this extension");
	}
	if (!files && (!table.IsDuckTable() || table.Cast<DuckTableEntry>().GetStorage().GetTotalRows() != 0 ||
	               !SparkMetaList(SparkTag(table, "spark.partition_columns")).empty())) {
		// (its rows are in DuckDB's storage: a new location would lose them)
		ThrowLocationTable("SET LOCATION of a managed table with rows or partitions");
	}
	// the registered partitions stay where they are
	vector<pair<string, Value>> places;
	for (auto &partition : RegisteredPartitions(context, table)) {
		if (partition.location.empty()) {
			auto place = PartitionPlace(table, partition);
			for (auto &item : partition.values) {
				if (item.second == "__HIVE_DEFAULT_PARTITION__") {
					item.second = string("\x01null", 5);
				}
			}
			places.emplace_back(SparkMetaPairsJson(partition.values), Value(place));
		}
	}
	if (!places.empty()) {
		SparkRegisterPartitions(context, table, places);
	}
	auto info = unique_ptr_cast<CreateInfo, CreateTableInfo>(table.GetInfo());
	info->tags["spark.location"] = location;
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	auto &catalog = Catalog::GetCatalog(context, table.ParentCatalog().GetName());
	catalog.CreateTable(context, std::move(info));
	result.Reference(Value::BOOLEAN(false), count_t(args.size()));
}

//! spark_set_serde(table, serde, properties): ALTER TABLE ... SET SERDE / SERDEPROPERTIES
static void SetSerdeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto entry = CommandEntry(context, args.data[0].GetValue(0).ToString(), "relation");
	auto serde = args.data[1].GetValue(0).ToString();
	auto properties = SparkMetaPairs(args.data[2].GetValue(0).ToString());
	auto name = StringUtil::Format("`spark_catalog`.`%s`.`%s`",
	                               SparkDatabaseName(entry->ParentSchema().name.GetIdentifierName()), entry->name);
	if (entry->type != CatalogType::TABLE_ENTRY) {
		throw BinderException("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'ALTER TABLE ... SET [SERDE|SERDEPROPERTIES]' expects a "
		                      "table but %s is a view.",
		                      name);
	}
	auto &table = entry->Cast<TableCatalogEntry>();
	bool hive = SparkIsHiveTable(table.tags);
	if (!serde.empty() && !hive) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1248] Operation not allowed: ALTER TABLE SET SERDE is not supported for "
		                      "tables created with the datasource API.");
	}
	if (hive) {
		// Spark reads the files that are there with the new SerDe, but the partitions with their own
		if (!SparkMetaList(SparkTag(table, "spark.partition_columns")).empty() && table.IsDuckTable() &&
		    (!RegisteredPartitions(context, table).empty() ||
		     table.Cast<DuckTableEntry>().GetStorage().GetTotalRows() != 0)) {
			ThrowLocationTable("SET SERDE / SERDEPROPERTIES of a Hive table with partitions");
		}
		if (!SparkHasTag(table, "spark.location") &&
		    (!table.IsDuckTable() || table.Cast<DuckTableEntry>().GetStorage().GetTotalRows() != 0)) {
			ThrowLocationTable("SET SERDE / SERDEPROPERTIES of a managed Hive table with rows");
		}
	}
	auto info = unique_ptr_cast<CreateInfo, CreateTableInfo>(table.GetInfo());
	auto options = SparkMetaPairs(SparkTag(table, "spark.options"));
	for (auto &property : properties) {
		bool found = false;
		for (auto &option : options) {
			if (option.first == property.first) {
				option.second = property.second;
				found = true;
			}
		}
		if (!found) {
			options.push_back(property);
		}
	}
	info->tags["spark.options"] = SparkMetaPairsJson(options);
	if (!serde.empty()) {
		SparkSetHiveSerde(*info, serde);
	}
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	Catalog::GetCatalog(context, table.ParentCatalog().GetName()).CreateTable(context, std::move(info));
	result.Reference(Value::BOOLEAN(false), count_t(args.size()));
}

//! The files of LOAD DATA (FileSystem.globStatus, and Hive's listing of the directories among them)
static vector<string> LoadFiles(ClientContext &context, const string &path) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto local = SparkLocalPath(path);
	vector<string> found;
	if (fs.DirectoryExists(local) || fs.FileExists(local)) {
		found.push_back(local);
	} else if (local.find_first_of("*?[{") != string::npos) {
		if (local.find('{') != string::npos) {
			ThrowLocationTable("LOAD DATA with the path pattern " + path);
		}
		for (auto &file : fs.GlobFiles(local, FileGlobOptions::ALLOW_EMPTY)) {
			found.push_back(file.path);
		}
	}
	if (found.empty()) {
		throw BinderException("[LOAD_DATA_PATH_NOT_EXISTS] LOAD DATA input path does not exist: %s.", path);
	}
	vector<string> files;
	for (auto &item : found) {
		if (!fs.DirectoryExists(item)) {
			files.push_back(item);
			continue;
		}
		fs.ListFiles(item, [&](const string &name, bool directory) {
			if (name.empty() || name[0] == '.' || name[0] == '_') {
				return;
			}
			if (directory) {
				ThrowLocationTable("LOAD DATA of a directory with subdirectories (" + item + ")");
			}
			files.push_back(fs.JoinPath(item, name));
		});
	}
	std::sort(files.begin(), files.end());
	return files;
}

//! spark_load_data(table, path, local, spec): the rows of the files as the table's data columns, with the mark that lets
//! a table over files take the files themselves
static unique_ptr<TableRef> LoadDataBind(ClientContext &context, TableFunctionBindInput &input) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	auto path = input.inputs[1].GetValue<string>();
	bool local = input.inputs[2].GetValue<bool>();
	auto &entry = *relation.entry;
	auto name = "`spark_catalog`.`" + SparkDatabaseName(relation.schema) + "`.`" + relation.name + "`";
	if (relation.is_view) {
		throw BinderException("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'LOAD DATA' expects a table but %s is a view.", name);
	}
	auto partitions = SparkMetaList(SparkTag(entry, "spark.partition_columns"));
	vector<pair<string, string>> spec;
	if (!input.inputs[3].IsNull()) {
		spec = SparkMetaPairs(input.inputs[3].GetValue<string>());
	}
	for (auto &item : spec) {
		bool found = false;
		for (auto &column : partitions) {
			found = found || StringUtil::CIEquals(column, item.first);
		}
		if (!found) {
			throw BinderException("%s is not a valid partition column in table %s.", item.first, name);
		}
		if (item.second.find("\x01" "dynamic") != string::npos) {
			ThrowLocationTable("LOAD DATA with a partition column without a value");
		}
	}
	if (!SparkIsHiveTable(entry.tags)) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1261] LOAD DATA is not supported for datasource tables: %s.", name);
	}
	if (!partitions.empty() && spec.empty()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1262] LOAD DATA target table %s is partitioned, but no partition spec is "
		                      "provided.",
		                      name);
	}
	if (partitions.size() != spec.size()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1263] LOAD DATA target table %s is partitioned, but number of columns in "
		                      "provided partition spec (%d) do not match number of partitioned columns in table (%d).",
		                      name, int(spec.size()), int(partitions.size()));
	}
	auto files = LoadFiles(context, path);
	child_list_t<LogicalType> schema;
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		bool partition = false;
		for (auto &item : partitions) {
			partition = partition || StringUtil::CIEquals(item, column.Name().GetIdentifierName());
		}
		if (!partition) {
			schema.emplace_back(column.Name(), column.Type());
		}
	}
	vector<pair<string, string>> mark;
	for (auto &file : files) {
		mark.emplace_back(local ? "copy" : "move", file);
	}
	auto sql = SparkFilesSql(context, SparkTableFormat(entry.tags), files,
	                         SparkTableOptions(entry.tags), schema);
	return QueryRef("SELECT * FROM (" + sql + ") WHERE system.spark.spark_load_mark(" +
	                SparkSqlString(SparkMetaPairsJson(mark)) + ")");
}

//! spark_dropped_partition(): true, in the DELETE of DROP PARTITION (SparkCheckLocationPlan finds it by its alias)
static unique_ptr<Expression> DroppedPartitionBind(FunctionBindExpressionInput &) {
	auto result = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
	result->SetAlias(Identifier(DROPPED_PARTITION));
	return std::move(result);
}

//===----------------------------------------------------------------------===//
// INSERT INTO t PARTITION (p = 'v', q) query: spark_static_partition(table, spec, (query)) places the static values
// at their columns' positions; the query's columns fill the other columns in table order (Spark's static partition
// insert)
//===----------------------------------------------------------------------===//

struct StaticPartitionData : public TableFunctionData {
	//! per output column: the input column, or invalid for a static value
	vector<optional_idx> input_column;
	vector<Value> constants;
	//! the static columns with their values as text
	vector<pair<string, string>> values;
};

static unique_ptr<FunctionData> StaticPartitionBind(ClientContext &context, TableFunctionBindInput &input,
                                                    vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	if (relation.is_view) {
		throw BinderException("[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'INSERT' expects a table. Please use ALTER VIEW "
		                      "instead.");
	}
	auto spec = SparkMetaPairs(input.inputs[1].GetValue<string>());
	// with a column list or BY NAME the static columns follow the query's
	bool by_name = false;
	vector<string> listed;
	for (idx_t i = 0; i < spec.size();) {
		by_name = by_name || spec[i].first == "\x01" "byname";
		if (spec[i].first == "\x01" "column") {
			listed.push_back(spec[i].second);
		} else if (spec[i].first != "\x01" "byname") {
			i++;
			continue;
		}
		spec.erase(spec.begin() + NumericCast<int64_t>(i));
	}
	auto partition_columns = SparkMetaList(SparkTag(*relation.entry, "spark.partition_columns"));
	auto table_name = "`spark_catalog`.`" + SparkDatabaseName(relation.schema) + "`.`" + relation.name + "`";
	for (auto &item : spec) {
		bool found = false;
		for (auto &column : partition_columns) {
			found = found || StringUtil::CIEquals(column, item.first);
		}
		if (!found) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1231] %s is not a valid partition column in table %s.", item.first,
			                      table_name);
		}
	}
	bool dynamic = false;
	for (auto &column : partition_columns) {
		for (auto &item : spec) {
			if (!StringUtil::CIEquals(column, item.first)) {
				continue;
			}
			if (item.second == string("\x01dynamic", 8)) {
				dynamic = true;
			} else if (dynamic && !SparkIsHiveTable(relation.entry->tags)) {
				throw BinderException("[_LEGACY_ERROR_TEMP_1147] The ordering of partition columns is [%s]. All partition "
				                      "columns having constant values need to appear before other partition columns that do "
				                      "not have an assigned constant value.",
				                      StringUtil::Join(partition_columns, ","));
			}
		}
	}
	auto result = make_uniq<StaticPartitionData>();
	idx_t next_input = 0;
	auto &columns = relation.entry->Cast<TableCatalogEntry>().GetColumns();
	idx_t needed = 0;
	auto written = listed;
	if (by_name) {
		for (auto &name : input.input_table_names) {
			written.push_back(name.GetIdentifierName());
		}
	}
	if (!written.empty()) {
		if (written.size() != input.input_table_types.size()) {
			bool fewer = input.input_table_types.size() < written.size();
			throw BinderException("[INSERT_COLUMN_ARITY_MISMATCH.%s] Cannot write to %s, the reason is %s data columns:\n"
			                      "Table columns: %d.\nData columns: %d.",
			                      fewer ? "NOT_ENOUGH_DATA_COLUMNS" : "TOO_MANY_DATA_COLUMNS", table_name,
			                      fewer ? "not enough" : "too many", written.size(), input.input_table_types.size());
		}
		for (idx_t i = 0; i < written.size(); i++) {
			bool extra = by_name && !columns.ColumnExists(Identifier(written[i]));
			for (auto &item : spec) {
				extra = extra || (StringUtil::CIEquals(item.first, written[i]) && item.second != string("\x01dynamic", 8));
			}
			if (extra) {
				throw BinderException("[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS] Cannot write incompatible data for the "
				                      "table %s: Cannot write extra columns `%s`.",
				                      table_name, written[i]);
			}
			result->input_column.emplace_back(i);
			result->constants.emplace_back();
			names.push_back(Identifier(written[i]));
			return_types.push_back(input.input_table_types[i]);
		}
	}
	for (auto &column : columns.Logical()) {
		bool is_static = false;
		for (auto &item : spec) {
			is_static = is_static || (StringUtil::CIEquals(item.first, column.Name().GetIdentifierName()) &&
			                          item.second != string("\x01dynamic", 8));
		}
		needed += is_static ? 0 : 1;
	}
	if (written.empty() && needed != input.input_table_types.size()) {
		throw BinderException("[INSERT_COLUMN_ARITY_MISMATCH.NOT_ENOUGH_DATA_COLUMNS] Cannot write to %s, the reason is "
		                      "not enough data columns:\nTable columns: %d.\nData columns: %d.",
		                      table_name, needed, input.input_table_types.size());
	}
	vector<string> output;
	if (written.empty()) {
		for (auto &column : columns.Logical()) {
			output.push_back(column.Name().GetIdentifierName());
		}
	} else {
		for (auto &item : spec) {
			if (item.second != string("\x01dynamic", 8)) {
				output.push_back(item.first); // (in the order the tokenizer lists them)
			}
		}
	}
	for (auto &output_name : output) {
		auto &column = columns.GetColumn(Identifier(output_name));
		auto name = column.Name().GetIdentifierName();
		optional_ptr<const pair<string, string>> static_value;
		for (auto &item : spec) {
			if (StringUtil::CIEquals(item.first, name) && item.second != string("\x01dynamic", 8)) {
				static_value = &item;
			}
		}
		names.push_back(column.Name());
		if (static_value) {
			// the value as the column's type (Spark casts the spec's literal to the partition column's type)
			result->input_column.emplace_back();
			Value value = static_value->second == string("\x01null", 5) ? Value(LogicalType::VARCHAR)
			                                                             : Value(static_value->second);
			// PartitioningUtils.castPartitionSpec: an ANSI cast under spark.sql.storeAssignmentPolicy ANSI / STRICT
			// (CAST_INVALID_INPUT for a value that does not convert), a non-ANSI cast (NULL) under LEGACY
			string error;
			auto cast_value = value.DefaultTryCastAs(column.Type(), &error);
			if (!cast_value) {
				if (StringUtil::CIEquals(SparkConfGet(context, "spark.sql.storeAssignmentPolicy"), "LEGACY")) {
					cast_value = Value(column.Type());
				} else {
					throw BinderException("[CAST_INVALID_INPUT] The value '%s' of the type \"STRING\" cannot be cast "
					                          "to \"%s\" because it is malformed. Correct the value as per the syntax, or "
					                          "change its target type.",
					                          value.ToString(), StringUtil::Upper(SparkTypeNameOf(column.Type())));
				}
			}
			result->constants.push_back(*cast_value);
			result->values.emplace_back(name, cast_value->IsNull() ? string("\x01null", 5) : cast_value->ToString());
			return_types.push_back(column.Type());
		} else {
			result->input_column.emplace_back(next_input);
			result->constants.emplace_back();
			return_types.push_back(input.input_table_types[next_input]);
			next_input++;
		}
	}
	return std::move(result);
}

vector<pair<string, string>> SparkStaticPartitionValues(const LogicalOperator &plan) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = plan.Cast<LogicalGet>();
		if (get.function.GetName() == Identifier("spark_static_partition") && get.bind_data) {
			return get.bind_data->Cast<StaticPartitionData>().values;
		}
	}
	// (IF NOT EXISTS joins the rows with the table's)
	return !plan.children.empty() && plan.type != LogicalOperatorType::LOGICAL_INSERT
	           ? SparkStaticPartitionValues(*plan.children[0])
	           : vector<pair<string, string>>();
}

static OperatorResultType StaticPartitionFunction(ExecutionContext &, TableFunctionInput &data_p, DataChunk &input,
                                                  DataChunk &output) {
	auto &data = data_p.bind_data->Cast<StaticPartitionData>();
	for (idx_t i = 0; i < data.input_column.size(); i++) {
		if (data.input_column[i].IsValid()) {
			output.data[i].Reference(input.data[data.input_column[i].GetIndex()]);
		} else {
			output.data[i].Reference(data.constants[i], count_t(input.size()));
		}
	}
	output.SetCardinality(input.size());
	return OperatorResultType::NEED_MORE_INPUT;
}

//===----------------------------------------------------------------------===//
// SHOW PARTITIONS t [PARTITION (spec)]: spark_show_partitions(name, spec): the partitions of the rows (Spark creates a
// partition for each value written) and the ones registered with ALTER TABLE ADD PARTITION
//===----------------------------------------------------------------------===//

static vector<string> PartitionColumnsOf(SparkRelation &relation, const string &command) {
	auto columns = SparkMetaList(SparkTag(*relation.entry, "spark.partition_columns"));
	if (columns.empty() && !relation.is_view && command != "SHOW PARTITIONS") {
		// (DDLUtils.verifyPartitionProviderIsHive)
		throw BinderException("[_LEGACY_ERROR_TEMP_1251] %s is not allowed on %s since its partition metadata is not stored "
		                      "in the Hive metastore. To import this information into the metastore, run `msck repair table "
		                      "%s`.",
		                      command, relation.name, relation.name);
	}
	if (columns.empty() || relation.is_view) {
		throw BinderException("[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] The partition command is invalid. "
		                      "Table `spark_catalog`.`%s`.`%s` is not partitioned.",
		                      SparkDatabaseName(relation.schema), relation.name);
	}
	return columns;
}

//! `p=v/q=w` of a registered partition (its key: JSON pairs) in the table's partition column order
static void PartitionStringFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto key = args.data[0].GetValue(row).ToString();
		auto start = key.find_first_not_of(" \t\n\r");
		if (start == string::npos || key[start] != '[') {
			// not a partition's key: another kind of side-table row (a table property's key), which the query's filter
			// drops, but DuckDB's statistics propagation can fold this call on it first (when it is the side table's
			// only key)
			result.SetValue(row, Value(LogicalType::VARCHAR));
			continue;
		}
		auto spec = SparkMetaPairs(key);
		auto columns = SparkMetaList(args.data[1].GetValue(row).ToString());
		vector<string> parts;
		for (auto &column : columns) {
			for (auto &item : spec) {
				if (StringUtil::CIEquals(item.first, column)) {
					parts.push_back(SparkEscapePathName(column) + "=" +
					                (item.second == string("\x01null", 5) ? "__HIVE_DEFAULT_PARTITION__"
					                                                       : SparkEscapePathName(item.second)));
				}
			}
		}
		result.SetValue(row, Value(StringUtil::Join(parts, "/")));
	}
}

//! whether a partition string `p=v/q=w` matches a (partial) spec
static void PartitionMatchesFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto partition = args.data[0].GetValue(row).ToString();
		auto spec = SparkMetaPairs(args.data[1].GetValue(row).ToString());
		bool matches = true;
		for (auto &item : spec) {
			auto value = item.second == string("\x01null", 5) ? string("__HIVE_DEFAULT_PARTITION__") : item.second;
			bool found = false;
			for (auto &part : StringUtil::Split(partition, '/')) {
				auto eq = part.find('=');
				found = found || (StringUtil::CIEquals(SparkUnescapePathName(part.substr(0, eq)), item.first) &&
				                  SparkUnescapePathName(part.substr(eq + 1)) == value);
			}
			matches = matches && found;
		}
		result.SetValue(row, Value::BOOLEAN(matches));
	}
}

//! The rows (key, v) of the partitions registered for a table; empty when its database has no side table
static string RegisteredPartitionRows(ClientContext &context, const string &catalog, const CatalogEntry &table) {
	auto side = SideTable(context, catalog);
	if (side.empty() || !SparkHasTag(table, SPARK_TAG_ID)) {
		return string();
	}
	return "(SELECT key, last(value ORDER BY seq) AS v FROM " + side + " WHERE id = " +
	       SparkSqlString(SparkTag(table, SPARK_TAG_ID)) + " AND kind = 'partition' GROUP BY key)";
}

//! The side table of a table's catalog, if it exists
static optional_ptr<DuckTableEntry> SideTableEntry(ClientContext &context, const CatalogEntry &table) {
	auto entry = Catalog::GetEntry<TableCatalogEntry>(
	    context,
	    QualifiedName(table.ParentCatalog().GetName(), Identifier(SPARK_META_SCHEMA), Identifier(SPARK_META_TABLE)),
	    OnEntryNotFound::RETURN_NULL);
	if (!entry || !entry->IsDuckTable()) {
		return nullptr;
	}
	return entry->Cast<DuckTableEntry>();
}

//! The registered partitions of a table over files, as this transaction sees them; `last`: the side table's last seq
static vector<SparkFilePartition> RegisteredPartitions(ClientContext &context, const CatalogEntry &table, int64_t &last) {
	vector<SparkFilePartition> result;
	last = 0;
	auto side = SideTableEntry(context, table);
	if (!side || !SparkHasTag(table, SPARK_TAG_ID)) {
		return result;
	}
	auto id = SparkTag(table, SPARK_TAG_ID);
	//! key -> (seq, value)
	map<string, pair<int64_t, Value>> partitions;
	auto &transaction = DuckTransaction::Get(context, side->catalog);
	auto &storage = side->GetStorage();
	vector<StorageIndex> columns;
	for (idx_t i = 0; i < 5; i++) {
		columns.emplace_back(i);
	}
	TableScanState state;
	storage.InitializeScan(context, transaction, state, columns);
	DataChunk chunk;
	chunk.Initialize(context, side->GetTypes());
	while (true) {
		chunk.Reset();
		storage.Scan(transaction, chunk, state);
		if (chunk.size() == 0) {
			break;
		}
		for (idx_t row = 0; row < chunk.size(); row++) {
			auto seq = chunk.GetValue(4, row).GetValue<int64_t>();
			last = MaxValue(last, seq);
			if (chunk.GetValue(0, row).ToString() != id || chunk.GetValue(1, row).ToString() != "partition") {
				continue;
			}
			auto key = chunk.GetValue(2, row).ToString();
			auto found = partitions.find(key);
			if (found == partitions.end() || found->second.first <= seq) {
				partitions[key] = {seq, chunk.GetValue(3, row)};
			}
		}
	}
	for (auto &item : partitions) {
		if (item.second.second.IsNull()) {
			continue; // dropped
		}
		SparkFilePartition partition;
		partition.values = SparkMetaPairs(item.first);
		for (auto &value : partition.values) {
			if (value.second == string("\x01null", 5)) {
				value.second = "__HIVE_DEFAULT_PARTITION__";
			}
		}
		auto location = item.second.second.ToString();
		partition.location = location == "1" ? string() : location;
		result.push_back(std::move(partition));
	}
	return result;
}

static vector<SparkFilePartition> RegisteredPartitions(ClientContext &context, const CatalogEntry &table) {
	int64_t last;
	return RegisteredPartitions(context, table, last);
}

vector<SparkFilePartition> SparkRegisteredPartitions(ClientContext &context, const CatalogEntry &table) {
	return RegisteredPartitions(context, table);
}

void SparkRegisterPartitions(ClientContext &context, const CatalogEntry &table, const vector<pair<string, Value>> &changes) {
	auto &catalog = Catalog::GetCatalog(context, table.ParentCatalog().GetName());
	auto side = SideTableEntry(context, table);
	if (!side) {
		// (as EnsureSideTable)
		CreateSchemaInfo schema;
		schema.SetQualifiedName(QualifiedName(catalog.GetName(), Identifier(SPARK_META_SCHEMA), Identifier()));
		schema.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
		catalog.CreateSchema(context, schema);
		auto info = make_uniq<CreateTableInfo>(
		    QualifiedName(catalog.GetName(), Identifier(SPARK_META_SCHEMA), Identifier(SPARK_META_TABLE)));
		info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
		for (auto name : {"id", "kind", "key", "value"}) {
			info->columns.AddColumn(ColumnDefinition(Identifier(name), LogicalType::VARCHAR));
		}
		info->columns.AddColumn(ColumnDefinition(Identifier("seq"), LogicalType::BIGINT));
		catalog.CreateTable(context, std::move(info));
		side = SideTableEntry(context, table);
	}
	int64_t seq;
	RegisteredPartitions(context, table, seq);
	InternalAppender appender(context, *side);
	for (auto &change : changes) {
		appender.BeginRow();
		appender.Append(Value(SparkTag(table, SPARK_TAG_ID)));
		appender.Append(Value("partition"));
		appender.Append(Value(change.first));
		appender.Append(change.second);
		appender.Append(Value::BIGINT(++seq));
		appender.EndRow();
	}
	appender.Close();
}

static string PartitionsQuery(ClientContext &context, SparkRelation &relation, const vector<string> &columns) {
	vector<string> parts;
	for (auto &column : columns) {
		parts.push_back(SparkSqlString(SparkEscapePathName(column) + "=") + " || coalesce(system.spark.spark_escape_path(CAST(" +
		                SparkSqlIdentifier(column) + " AS VARCHAR)), '__HIVE_DEFAULT_PARTITION__')");
	}
	string table = SparkSqlIdentifier(relation.catalog) + "." + SparkSqlIdentifier(relation.schema) + "." +
	               SparkSqlIdentifier(relation.name);
	string sql = "SELECT DISTINCT " + StringUtil::Join(parts, " || '/' || ") + " AS partition FROM " + table;
	if (SparkHasTag(*relation.entry, "spark.location")) {
		sql = "SELECT NULL::VARCHAR AS partition WHERE false"; // (over files: the registered partitions alone)
	}
	auto rows = RegisteredPartitionRows(context, relation.catalog, *relation.entry);
	if (!rows.empty()) {
		sql += " UNION SELECT system.spark.spark_partition_string(key, " +
		       SparkSqlString(SparkMetaListJson(columns)) + ") FROM " + rows + " WHERE v IS NOT NULL";
	}
	return sql;
}

//! Whether the table has the partition `k=v/k2=v2` (its rows or a registered partition). The rows are read through a
//! connection of their own: a bind cannot run a query in its own context. It sees what the session committed (a
//! statement of an open explicit transaction is not visible there)
static bool PartitionExists(ClientContext &context, SparkRelation &relation, const vector<string> &columns,
                            const string &partition, bool if_unknown) {
	Connection connection(DatabaseInstance::GetDatabase(context));
	auto result = connection.Query("SELECT count(*) FROM (" + PartitionsQuery(context, relation, columns) +
	                               ") WHERE partition = " + SparkSqlString(partition));
	if (result->HasError()) {
		return if_unknown; // cannot tell (e.g. a schema created by this open transaction): no error
	}
	auto chunk = result->Fetch();
	return chunk && chunk->size() > 0 && chunk->GetValue(0, 0).GetValue<int64_t>() > 0;
}

static vector<string> CheckPartition(ClientContext &context, SparkRelation &relation, const string &spec_json,
                                     bool must_exist, bool dropped) {
	auto columns = PartitionColumnsOf(relation, must_exist ? "ALTER TABLE DROP PARTITION" : "ALTER TABLE ADD PARTITION");
	auto pairs = SparkMetaPairs(spec_json);
	vector<string> values;
	vector<string> written;
	for (auto &item : pairs) {
		written.push_back(item.first);
		// PartitioningUtils.normalizePartitionSpec: every key is a partition column, before the spec is matched
		bool partition_column = false;
		for (auto &column : columns) {
			partition_column = partition_column || StringUtil::CIEquals(item.first, column);
		}
		if (!partition_column) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1231] %s is not a valid partition column in table "
			                      "`spark_catalog`.`%s`.`%s`.",
			                      item.first, SparkDatabaseName(relation.schema), relation.name);
		}
	}
	if (dropped && pairs.size() < columns.size()) {
		// SessionCatalog.dropPartitions takes a partial specification, which names no partition of the catalog
		vector<string> spec;
		for (auto &item : pairs) {
			spec.push_back("`" + item.first + "` = " + item.second);
		}
		throw BinderException("[PARTITIONS_NOT_FOUND] The partition(s) PARTITION (%s) cannot be found in table "
		                      "`%s`.`%s`.",
		                      StringUtil::Join(spec, ", "), SparkDatabaseName(relation.schema), relation.name);
	}
	for (auto &column : columns) {
		bool found = false;
		for (auto &item : pairs) {
			if (StringUtil::CIEquals(item.first, column)) {
				values.push_back(SparkEscapePathName(column) + "=" +
				                 (item.second == string("\x01null", 5) ? "__HIVE_DEFAULT_PARTITION__"
				                                                        : SparkEscapePathName(item.second)));
				found = true;
			}
		}
		if (!found || pairs.size() != columns.size()) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1232] Partition spec is invalid. The spec (%s) must match the "
			                      "partition spec (%s) defined in table '`spark_catalog`.`%s`.`%s`'.",
			                      StringUtil::Join(written, ", "), StringUtil::Join(columns, ", "),
			                      SparkDatabaseName(relation.schema), relation.name);
		}
	}
	if (must_exist && !PartitionExists(context, relation, columns, StringUtil::Join(values, "/"), true)) {
		vector<string> spec;
		for (auto &column : columns) {
			for (auto &item : pairs) {
				if (StringUtil::CIEquals(item.first, column)) {
					spec.push_back("`" + column + "` = " + item.second);
				}
			}
		}
		throw BinderException("[PARTITIONS_NOT_FOUND] The partition(s) PARTITION (%s) cannot be found in table "
		                      "`%s`.`%s`.",
		                      StringUtil::Join(spec, ", "), SparkDatabaseName(relation.schema), relation.name);
	}
	return values;
}

static unique_ptr<TableRef> ShowPartitionsBind(ClientContext &context, TableFunctionBindInput &input) {
	auto relation = ResolveRelation(context, input, input.inputs[0].GetValue<string>());
	auto columns = PartitionColumnsOf(relation, "SHOW PARTITIONS");
	string filter = "true";
	if (!input.inputs[1].IsNull()) {
		filter = "system.spark.spark_partition_matches(partition, " + SparkSqlString(input.inputs[1].ToString()) + ")";
	}
	return QueryRef("SELECT partition FROM (" + PartitionsQuery(context, relation, columns) + ") WHERE " + filter +
	                " ORDER BY partition");
}

//! [MSCK] REPAIR TABLE t: Spark's RepairTableCommand requires a partitioned table (the partitions of the files are
//! not discovered here: a partitioned table has nothing to repair)
static unique_ptr<TableRef> RepairTableBind(ClientContext &context, TableFunctionBindInput &input) {
	// Spark's database `default` (also as spark_catalog.default) is DuckDB's schema main
	auto text = input.inputs[0].GetValue<string>();
	// (the parts arrive quoted from the statement: "default"."t")
	for (auto prefix : {"spark_catalog.", "\"spark_catalog\"."}) {
		if (StringUtil::StartsWith(StringUtil::Lower(text), prefix)) {
			text = text.substr(strlen(prefix));
		}
	}
	for (auto prefix : {"default.", "\"default\"."}) {
		if (StringUtil::StartsWith(StringUtil::Lower(text), prefix)) {
			text = "main." + text.substr(strlen(prefix));
		}
	}
	auto relation = ResolveRelation(context, input, text);
	if (relation.is_view) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1013] %s is a %s. 'MSCK REPAIR TABLE' expects a table.",
		                      relation.name, relation.temporary ? "temp view" : "view");
	}
	if (SparkMetaList(SparkTag(*relation.entry, "spark.partition_columns")).empty()) {
		throw BinderException("[NOT_A_PARTITIONED_TABLE] Operation MSCK REPAIR TABLE is not allowed for "
		                      "`spark_catalog`.`%s`.`%s` because it is not a partitioned table.",
		                      SparkDatabaseName(relation.schema), relation.name);
	}
	// the changes of a table over files: (k, v) rows of the side table (v NULL: the partition is dropped)
	vector<string> changes;
	auto mode = input.inputs[1].GetValue<string>();
	auto location = SparkTag(*relation.entry, "spark.location");
	if (StringUtil::StartsWith(location, "file:/")) {
		auto columns = SparkMetaList(SparkTag(*relation.entry, "spark.partition_columns"));
		unordered_set<string> found, known;
		auto registered = RegisteredPartitions(context, *relation.entry);
		for (auto &partition : registered) {
			known.insert(PartitionKey(SparkMetaPairsJson(partition.values)));
		}
		for (auto &partition : SparkPartitionDirectories(context, location, columns)) {
			auto key = PartitionKey(SparkMetaPairsJson(partition.values));
			found.insert(key);
			if (mode != "DROP" && !known.count(key)) {
				changes.push_back("(" + SparkSqlString(key) + ", '1')");
			}
		}
		for (auto &partition : registered) {
			auto key = PartitionKey(SparkMetaPairsJson(partition.values));
			if (mode != "ADD" && partition.location.empty() && !found.count(key)) {
				changes.push_back("(" + SparkSqlString(key) + ", NULL)");
			}
		}
	}
	if (changes.empty()) {
		return QueryRef("SELECT NULL::VARCHAR AS k, NULL::VARCHAR AS v WHERE false");
	}
	return QueryRef("SELECT k, v::VARCHAR AS v FROM (VALUES " + StringUtil::Join(changes, ", ") + ") AS changes(k, v)");
}

//===----------------------------------------------------------------------===//
// ALTER TABLE t CHANGE / ALTER COLUMN: spark_check_change_column(table, column, new_name, type, position) raises
// Spark's errors for what a v1 table does not support (another type or name, a position)
//===----------------------------------------------------------------------===//

//! A Spark type as written in DDL, as its catalog string (`INTEGER` -> int, `LONG` -> bigint, `DECIMAL` ->
//! decimal(10,0), ...): enough to tell whether CHANGE COLUMN keeps the type
static string NormalizedTypeText(const string &text) {
	string compact;
	for (auto c : text) {
		if (!StringUtil::CharacterIsSpace(c)) {
			compact += StringUtil::CharacterToLower(c);
		}
	}
	static const unordered_map<string, string> ALIASES = {
	    {"integer", "int"},   {"long", "bigint"},     {"short", "smallint"}, {"byte", "tinyint"},
	    {"real", "float"},    {"dec", "decimal(10,0)"}, {"decimal", "decimal(10,0)"}, {"numeric", "decimal(10,0)"},
	    {"timestamp_ltz", "timestamp"}, {"char", "char(1)"}, {"character", "char(1)"}};
	auto it = ALIASES.find(compact);
	if (it != ALIASES.end()) {
		return it->second;
	}
	for (auto prefix : {"dec(", "numeric("}) {
		if (StringUtil::StartsWith(compact, prefix)) {
			compact = "decimal(" + compact.substr(strlen(prefix));
		}
	}
	if (StringUtil::StartsWith(compact, "decimal(") && compact.find(',') == string::npos) {
		compact = compact.substr(0, compact.size() - 1) + ",0)";
	}
	if (StringUtil::StartsWith(compact, "interval") && compact.size() > 8) {
		// an interval range keeps Spark's spacing (`interval day to second`), as the column's type prints
		static const char *FIELDS[] = {"year", "month", "day", "hour", "minute", "second"};
		auto rest = compact.substr(8);
		for (auto start : FIELDS) {
			for (auto end : FIELDS) {
				if (rest == string(start) || rest == string(start) + "to" + end) {
					return rest == string(start) ? "interval " + rest : string("interval ") + start + " to " + end;
				}
			}
		}
	}
	return compact;
}

void SparkCheckDataColumn(const CatalogEntry &entry, const string &column_name) {
	bool found = false;
	string schema = "root\n";
	for (auto &c : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		found = found || StringUtil::CIEquals(c.Name().GetIdentifierName(), column_name);
		auto simple = SparkTypeNameOf(c.Type());
		schema += " |-- " + c.Name().GetIdentifierName() + ": " + (simple == "int" ? string("integer") : simple) +
		          " (nullable = true)\n";
	}
	if (!found) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1331] Missing field %s in table spark_catalog.%s.%s with schema:\n%s",
		                      column_name, SparkDatabaseName(entry.Cast<TableCatalogEntry>().ParentSchema().name.GetIdentifierName()),
		                      entry.name.GetIdentifierName(), schema);
	}
	auto partitions = SparkMetaList(SparkTag(entry, "spark.partition_columns"));
	auto partition = [&](const string &name) {
		return std::any_of(partitions.begin(), partitions.end(),
		                   [&](const string &other) { return StringUtil::CIEquals(name, other); });
	};
	if (!partition(column_name)) {
		return;
	}
	vector<string> data;
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		if (!partition(column.Name().GetIdentifierName())) {
			data.push_back("`" + column.Name().GetIdentifierName() + "`");
		}
	}
	throw BinderException("[_LEGACY_ERROR_TEMP_1246] Can't find column `%s` given table data columns [%s].", column_name,
	                      StringUtil::Join(data, ", "));
}

static unique_ptr<Expression> CheckChangeColumnBind(FunctionBindExpressionInput &input) {
	auto name = ConstantArgument(input, 0);
	auto column_name = ConstantArgument(input, 1);
	auto new_name = ConstantArgument(input, 2);
	auto type = ConstantArgument(input, 3);
	auto position = ConstantArgument(input, 4);
	auto entry = CommandEntry(input.context, name, "relation");
	auto database = SparkDatabaseName(entry->ParentSchema().name.GetIdentifierName());
	auto table = "`spark_catalog`.`" + database + "`.`" + entry->name.GetIdentifierName() + "`";
	if (entry->type == CatalogType::VIEW_ENTRY) {
		bool temporary = entry->temporary || entry->ParentCatalog().IsTemporaryCatalog();
		throw BinderException("[_LEGACY_ERROR_TEMP_1013] %s is a %s. 'ALTER TABLE ... CHANGE COLUMN' expects a table.",
		                      entry->name.GetIdentifierName(), temporary ? "temp view" : "view");
	}
	auto &columns = entry->Cast<TableCatalogEntry>().GetColumns();
	SparkCheckDataColumn(*entry, column_name);
	optional_ptr<const ColumnDefinition> column = &columns.GetColumn(Identifier(column_name));
	if (!position.empty()) {
		throw BinderException("[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table %s does not "
		                      "support ALTER COLUMN ... FIRST | ALTER. Please check the current catalog and namespace "
		                      "to make sure the qualified table name is expected, and also check the catalog "
		                      "implementation which is configured by \"spark.sql.catalog\".",
		                      table);
	}
	auto current = SparkCatalogTypeName(column->Type());
	bool same_type = type.empty() || NormalizedTypeText(type) == current;
	bool same_name = StringUtil::CIEquals(new_name, column->Name().GetIdentifierName());
	if (!same_type || !same_name) {
		throw BinderException("[NOT_SUPPORTED_CHANGE_COLUMN] ALTER TABLE ALTER/CHANGE COLUMN is not supported for "
		                      "changing %s's column `%s` with type \"%s\" to `%s` with type \"%s\".",
		                      table, column->Name().GetIdentifierName(), StringUtil::Upper(current), new_name,
		                      StringUtil::Upper(type.empty() ? current : NormalizedTypeText(type)));
	}
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
}

//===----------------------------------------------------------------------===//
// spark_table_command_error(relation, message): a command Spark rejects for a session-catalog (v1, datasource)
// table once the table resolves (REPLACE WHERE, REPLACE COLUMNS, SET SERDE, LOAD DATA, CREATE / DROP INDEX, time
// travel): TABLE_OR_VIEW_NOT_FOUND for a table that does not exist, else the message, in which {table} is
// `spark_catalog`.`db`.`t` and {db.table} db.t
//===----------------------------------------------------------------------===//

//! spark_bind_error(message): raises `message` when the query block it is the FROM of is bound (spark_strict: an
//! unknown function inside a subquery, reported when Spark analyzes that subquery: after the enclosing relations
//! resolve, before the subquery's own)
static unique_ptr<TableRef> BindErrorBind(ClientContext &, TableFunctionBindInput &input) {
	throw BinderException(input.inputs[0].ToString());
}

static unique_ptr<TableRef> TableCommandErrorBind(ClientContext &context, TableFunctionBindInput &input) {
	// (raised here: the statement may be run through an API without the planning-error hook that classifies a
	// missing table)
	auto relation = ResolveRelation(context, input, input.inputs[0].ToString(), false);
	if (!relation.entry) {
		QualifiedName name;
		string error;
		QualifiedName::TryParse(input.inputs[0].ToString(), name, error);
		vector<string> parts;
		for (auto *part : {&name.Catalog(), &name.Schema(), &name.Name()}) {
			if (!part->empty()) {
				parts.push_back("`" + part->GetIdentifierName() + "`");
			}
		}
		throw BinderException("[TABLE_OR_VIEW_NOT_FOUND] The table or view %s cannot be found. Verify the spelling and "
		                      "correctness of the schema and catalog.",
		                      StringUtil::Join(parts, "."));
	}
	auto database = SparkDatabaseName(relation.schema);
	auto message = input.inputs[1].ToString();
	message = StringUtil::Replace(message, "{table}", "`spark_catalog`.`" + database + "`.`" + relation.name + "`");
	message = StringUtil::Replace(message, "{db.table}", database + "." + relation.name);
	throw BinderException(message);
}

//===----------------------------------------------------------------------===//
// SHOW TABLE EXTENDED [IN db] LIKE pattern: spark_show_table_extended(database, pattern)
//===----------------------------------------------------------------------===//

//! DataType.typeName of StructType.treeString (`integer`, `long`, `struct`, `array`, ...)
static string TreeTypeName(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return "array";
	case LogicalTypeId::MAP:
		return "map";
	case LogicalTypeId::STRUCT:
		return "struct";
	default:
		break;
	}
	auto simple = SparkTypeNameOf(type);
	static const unordered_map<string, string> NAMES = {
	    {"int", "integer"}, {"bigint", "long"}, {"smallint", "short"}, {"tinyint", "byte"}};
	auto it = NAMES.find(simple);
	return it == NAMES.end() ? simple : it->second;
}

static void TreeString(string &out, const string &prefix, const string &name, const LogicalType &type,
                       const string &nullability) {
	out += prefix + "-- " + name + ": " + TreeTypeName(type) + " (" + nullability + " = true)\n";
	auto child_prefix = prefix + "    |";
	switch (type.id()) {
	case LogicalTypeId::LIST:
		TreeString(out, child_prefix, "element", ListType::GetChildType(type), "containsNull");
		break;
	case LogicalTypeId::MAP:
		out += child_prefix + "-- key: " + TreeTypeName(MapType::KeyType(type)) + "\n";
		TreeString(out, child_prefix, "value", MapType::ValueType(type), "valueContainsNull");
		break;
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			TreeString(out, child_prefix, child.first.GetIdentifierName(), child.second, "nullable");
		}
		break;
	default:
		break;
	}
}

static unique_ptr<TableRef> ShowTableExtendedBind(ClientContext &context, TableFunctionBindInput &input) {
	auto database = input.inputs[0];
	auto pattern = input.inputs[1].ToString();
	CheckDatabase(context, database);
	auto schema_name = database.IsNull() ? string() : database.ToString();
	if (StringUtil::CIEquals(schema_name, "default")) {
		schema_name = "main";
	}
	CatalogEntryRetriever retriever(context);
	vector<SparkRelation> relations;
	bool spec_given = !input.inputs[2].IsNull();
	auto collect = [&](optional_ptr<SchemaCatalogEntry> schema, bool temporary) {
		if (!schema) {
			return;
		}
		// the scan of TABLE_ENTRY lists tables and views (one catalog set)
		for (auto type : {CatalogType::TABLE_ENTRY}) {
			schema->Scan(context, type, [&](CatalogEntry &entry) {
				if (entry.internal) {
					return;
				}
				auto name = entry.name.GetIdentifierName();
				if (temporary && StringUtil::StartsWith(name, "__spark_global_temp.")) {
					return;
				}
				// with PARTITION the pattern is the table's name as it is (ShowTablesCommand: getTableMetadata)
				if (spec_given ? !StringUtil::CIEquals(name, pattern) : !SparkNameMatches(StringUtil::Lower(name), pattern)) {
					return;
				}
				SparkRelation relation;
				relation.entry = &entry;
				relation.catalog = entry.ParentCatalog().GetName().GetIdentifierName();
				relation.schema = entry.ParentSchema().name.GetIdentifierName();
				relation.name = StringUtil::Lower(name);
				relation.temporary = temporary;
				relation.is_view = entry.type == CatalogType::VIEW_ENTRY;
				relations.push_back(relation);
			});
		}
	};
	auto lookup = [&](string catalog, const string &schema) {
		if (catalog.empty()) {
			// the current database (a lone name "main" could also name a catalog; the search path can start at temp)
			catalog = DatabaseManager::GetDefaultDatabase(context).GetIdentifierName();
		}
		return Catalog::GetSchema(
		    retriever,
		    EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(catalog), Identifier(), Identifier(schema))),
		    OnEntryNotFound::RETURN_NULL);
	};
	auto current = schema_name.empty() ? ClientData::Get(context).catalog_search_path->GetDefault().GetSchema().GetIdentifierName()
	                                   : schema_name;
	collect(lookup(string(), current), false);
	collect(lookup(TEMP_CATALOG, DEFAULT_SCHEMA), true);
	std::stable_sort(relations.begin(), relations.end(), [](const SparkRelation &a, const SparkRelation &b) {
		return a.temporary != b.temporary ? !a.temporary : a.name < b.name;
	});
	RowsBuilder rows({"namespace", "tableName", "isTemporary", "information"}, {"VARCHAR", "VARCHAR", "BOOLEAN", "VARCHAR"});
	auto spec = input.inputs[2];
	if (!spec.IsNull()) {
		// PARTITION (spec): the partition of the one table the pattern names
		if (relations.empty()) {
			throw BinderException("[TABLE_OR_VIEW_NOT_FOUND] The table or view `%s`.`%s` cannot be found. Verify the "
			                      "spelling and correctness of the schema and catalog.",
			                      SparkDatabaseName(current), pattern);
		}
		if (relations.size() != 1 || relations[0].is_view) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1236] Table or view not found or not a table: %s", pattern);
		}
		auto &relation = relations[0];
		auto values = CheckPartition(context, relation, spec.ToString(), true);
		string path;
		for (auto &value : values) {
			path += "/" + value;
		}
		auto location = SparkTag(*relation.entry, "spark.location");
		auto created = SparkTag(*relation.entry, SPARK_TAG_CREATED);
		auto text = "Partition Values: [" + StringUtil::Join(values, ", ") + "]\nLocation: " +
		            (location.empty() ? "file:/spark-warehouse/" + relation.name : location) + path +
		            "\nCreated Time: " + JavaDateString(created.empty() ? 0 : std::stoll(created)) +
		            "\nLast Access: UNKNOWN\n";
		rows.Add({SparkSqlString(SparkDatabaseName(relation.schema)), SparkSqlString(relation.name), "false",
		          SparkSqlString(text)});
		return rows.Build();
	}
	for (auto &relation : relations) {
		string information = "''";
		for (auto &item : DetailedTableInfo(context, relation)) {
			information += " || coalesce(" + SparkSqlString(item.first + ": ") + " || " + item.second + " || '\n', '')";
		}
		auto partition_columns = SparkMetaList(SparkTag(*relation.entry, "spark.partition_columns"));
		string tail;
		if (!partition_columns.empty()) {
			vector<string> quoted;
			for (auto &column : partition_columns) {
				quoted.push_back("`" + column + "`");
			}
			tail += "Partition Columns: [" + StringUtil::Join(quoted, ", ") + "]\n";
		}
		string tree = "root\n";
		for (auto &column : RelationColumns(context, relation)) {
			(void)column;
		}
		if (relation.is_view) {
			auto &view = relation.entry->Cast<ViewCatalogEntry>();
			view.BindView(context, BindViewAction::BIND_IF_UNBOUND);
			auto columns = view.GetColumnInfo();
			for (idx_t i = 0; columns && i < columns->names.size(); i++) {
				auto &name = i < view.aliases.size() ? view.aliases[i] : columns->names[i];
				TreeString(tree, " |", name.GetIdentifierName(), columns->types[i], "nullable");
			}
		} else {
			for (auto &column : relation.entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
				TreeString(tree, " |", column.Name().GetIdentifierName(), column.Type(), "nullable");
			}
		}
		tail += "Schema: " + tree + "\n";
		information += " || " + SparkSqlString(tail);
		rows.Add({SparkSqlString(relation.temporary ? string() : SparkDatabaseName(relation.schema)),
		          SparkSqlString(relation.name), relation.temporary ? "true" : "false", information});
	}
	return rows.Build();
}

//! A type name that DuckDB prints, without nested types
static string DescribedName(const string &text) {
	string name;
	auto id = TransformStringToLogicalTypeId(text);
	if (id != LogicalTypeId::UNBOUND && id != LogicalTypeId::INVALID && id != LogicalTypeId::DECIMAL &&
	    LogicalType(id).IsComplete()) {
		name = SparkTypeNameOf(LogicalType(id));
	} else {
		name = StringUtil::Lower(text);
	}
	// the dialect's alias types (DESCRIBE prints their names without the schema that resolves them)
	if (name == "spark_timestamp_ntz") {
		name = "timestamp_ntz";
	} else if (name == "spark_calendar_interval") {
		name = "interval";
	} else if (StringUtil::StartsWith(name, "spark_interval_")) {
		name = "interval " + StringUtil::Replace(name.substr(15), "_", " ");
	} else if (StringUtil::StartsWith(name, "spark_char(") || StringUtil::StartsWith(name, "spark_varchar(") ||
	           StringUtil::StartsWith(name, "spark_char_") || StringUtil::StartsWith(name, "spark_varchar_")) {
		name = "string";
	}
	return name;
}

//! Spark's simpleString of the type that DuckDB prints as text[pos...], up to a ',' or ')' or the end
static string DescribedType(const string &text, idx_t &pos) {
	auto word = [&]() {
		idx_t start = pos;
		if (pos < text.size() && text[pos] == '"') {
			string name;
			for (pos++; pos < text.size(); pos++) {
				if (text[pos] == '"') {
					if (pos + 1 >= text.size() || text[pos + 1] != '"') {
						break;
					}
					pos++;
				}
				name += text[pos];
			}
			pos++;
			return name;
		}
		while (pos < text.size() && !strchr(" (),[", text[pos])) {
			pos++;
		}
		return text.substr(start, pos - start);
	};
	auto skip = [&](char c) {
		while (pos < text.size() && (text[pos] == ' ' || text[pos] == c)) {
			pos++;
		}
	};
	auto base = word();
	string result;
	if (base == "STRUCT" || base == "MAP") {
		vector<string> parts;
		skip('(');
		while (pos < text.size() && text[pos] != ')') {
			string field;
			if (base == "STRUCT") {
				field = SparkVisibleName(word()) + ":";
				skip(' ');
			}
			parts.push_back(field + DescribedType(text, pos));
			skip(',');
		}
		pos++;
		result = (base == "STRUCT" ? "struct<" : "map<") + StringUtil::Join(parts, ",") + ">";
	} else {
		// "TIMESTAMP WITH TIME ZONE", "DECIMAL(3,2)"
		while (pos < text.size() && !strchr("),[", text[pos])) {
			base += text[pos];
			if (text[pos++] == '(') {
				while (pos < text.size() && text[pos - 1] != ')') {
					base += text[pos++];
				}
			}
		}
		result = DescribedName(base);
	}
	while (pos < text.size() && text[pos] == '[') {
		while (pos < text.size() && text[pos++] != ']') {
		}
		result = "array<" + result + ">";
	}
	return result;
}

//! spark_type_text(duckdb_type_string): Spark's simpleString of a type DuckDB's DESCRIBE printed (DESCRIBE QUERY)
static void TypeTextFunction(DataChunk &args, ExpressionState &, Vector &result) {
	for (idx_t row = 0; row < args.size(); row++) {
		auto text = args.data[0].GetValue(row);
		if (text.IsNull()) {
			result.SetValue(row, Value(LogicalType::VARCHAR));
			continue;
		}
		idx_t pos = 0;
		result.SetValue(row, Value(DescribedType(text.ToString(), pos)));
	}
}

//! spark_source_comment(table, column): the comment of a table's column, NULL when none (DESCRIBE QUERY)
struct SourceCommentData : public FunctionData {
	case_insensitive_map_t<Value> comments;
	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<SourceCommentData>();
		copy->comments = comments;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other) const override {
		return comments.size() == other.Cast<SourceCommentData>().comments.size();
	}
};

static unique_ptr<FunctionData> SourceCommentBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arguments = input.GetArguments();
	auto result = make_uniq<SourceCommentData>();
	if (arguments.empty() || !arguments[0]->IsFoldable()) {
		return std::move(result);
	}
	auto name = ExpressionExecutor::EvaluateScalar(context, *arguments[0]).ToString();
	QualifiedName qualified;
	string error;
	if (!QualifiedName::TryParse(name, qualified, error)) {
		return std::move(result);
	}
	CatalogEntryRetriever retriever(context);
	auto entry = Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, Binder::BindTableName(retriever, qualified)),
	                               OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		return std::move(result);
	}
	SparkRelation relation;
	relation.entry = entry;
	relation.is_view = entry->type == CatalogType::VIEW_ENTRY;
	for (auto &column : RelationColumns(context, relation)) {
		result->comments[column.name] = column.comment;
	}
	return std::move(result);
}

static void SourceCommentFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &data = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<SourceCommentData>();
	for (idx_t row = 0; row < args.size(); row++) {
		auto column = args.data[1].GetValue(row);
		auto it = column.IsNull() ? data.comments.end() : data.comments.find(column.ToString());
		result.SetValue(row, it == data.comments.end() ? Value(LogicalType::VARCHAR) : it->second);
	}
}

//! spark_check_partition(table, spec, must_exist): Spark's errors for a spec that is not the table's, a partition that
//! does not exist (must_exist) or one that does (not must_exist: PARTITIONS_ALREADY_EXIST)
static unique_ptr<Expression> CheckPartitionBind(FunctionBindExpressionInput &input) {
	auto name = ConstantArgument(input, 0);
	auto spec = ConstantArgument(input, 1);
	auto mode = ConstantArgument(input, 2);
	bool must_exist = mode != "new";
	auto entry = CommandEntry(input.context, name, "relation");
	SparkRelation relation;
	relation.entry = entry;
	relation.catalog = entry->ParentCatalog().GetName().GetIdentifierName();
	relation.schema = entry->ParentSchema().name.GetIdentifierName();
	relation.name = StringUtil::Lower(entry->name.GetIdentifierName());
	relation.is_view = entry->type == CatalogType::VIEW_ENTRY;
	auto values = CheckPartition(input.context, relation, spec, must_exist, mode == "dropped");
	if (!must_exist) {
		auto columns = PartitionColumnsOf(relation, "PARTITION");
		if (PartitionExists(input.context, relation, columns, StringUtil::Join(values, "/"), false)) {
			vector<string> parts;
			for (auto &item : SparkMetaPairs(spec)) {
				parts.push_back("`" + item.first + "` = " + item.second);
			}
			throw BinderException("[PARTITIONS_ALREADY_EXIST] Cannot ADD or RENAME TO partition(s) PARTITION (%s) in "
			                      "table `spark_catalog`.`%s`.`%s` because they already exist. Choose a different name, "
			                      "drop the existing partition, or add the IF NOT EXISTS clause to tolerate a "
			                      "pre-existing partition.",
			                      StringUtil::Join(parts, ", "), SparkDatabaseName(relation.schema), relation.name);
		}
	}
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
}

void RegisterSparkCatalog(ExtensionLoader &loader) {
	auto varchar = LogicalType::VARCHAR;
	auto overrides = LogicalType::LIST(LogicalType::STRUCT({{"k", varchar}, {"v", varchar}}));
	ScalarFunction props(Identifier("spark_meta_props"), {varchar, overrides}, PropsType(), MetaPropsFunction);
	props.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(props);
	ScalarFunction props_text(Identifier("spark_meta_props_text"), {PropsType()}, varchar, MetaPropsTextFunction);
	props_text.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(props_text);

	TableFunction describe("spark_describe_table",
	                       FunctionSignature()
	                           .AddPositionalOnly("relation", varchar)
	                           .AddPositionalOnly("extended", LogicalType::BOOLEAN)
	                           .AddPositionalOnly("column", varchar)
	                           .AddPositionalOnly("partition", varchar),
	                       nullptr, nullptr);
	describe.bind_replace = DescribeTableBind;
	loader.RegisterFunction(describe);
	TableFunction tblproperties(
	    "spark_show_tblproperties",
	    FunctionSignature().AddPositionalOnly("relation", varchar).AddPositionalOnly("key", varchar), nullptr, nullptr);
	tblproperties.bind_replace = ShowTblPropertiesBind;
	loader.RegisterFunction(tblproperties);

	ScalarFunction name_matches(Identifier("spark_name_matches"), {varchar, varchar}, LogicalType::BOOLEAN,
	                            NameMatchesFunction);
	name_matches.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	name_matches.SetFallible(); // (a pattern that backtracks too deeply)
	loader.RegisterFunction(name_matches);
	ScalarFunction db_props_text(Identifier("spark_meta_db_props_text"), {PropsType()}, varchar,
	                             MetaDbPropsTextFunction);
	db_props_text.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(db_props_text);
	ScalarFunction create_props(Identifier("spark_meta_create_props"), {PropsType(), LogicalType::BOOLEAN}, varchar,
	                            MetaCreatePropsFunction);
	create_props.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(create_props);

	auto constant_helper = [&](const char *name, vector<LogicalType> arguments, LogicalType type,
	                           function_bind_expression_t bind) {
		ScalarFunction function(Identifier(name), std::move(arguments), std::move(type), nullptr);
		function.SetBindExpressionCallback(bind);
		function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		loader.RegisterFunction(function);
	};
	constant_helper("spark_entry_id", {varchar, varchar}, varchar, EntryIdBind);
	constant_helper("spark_entry_tag", {varchar, varchar, varchar}, varchar, EntryTagBind);
	constant_helper("spark_check_change_column", {varchar, varchar, varchar, varchar, varchar}, LogicalType::BOOLEAN,
	                CheckChangeColumnBind);
	constant_helper("spark_check_new_function", {varchar, varchar, varchar, varchar}, LogicalType::BOOLEAN,
	                CheckNewFunctionBind);
	{
		ScalarFunction class_function(Identifier("spark_class_function"), {varchar, varchar}, LogicalType::SQLNULL, nullptr,
		                              nullptr, nullptr, nullptr, LogicalType::ANY);
		class_function.SetBindExpressionCallback(ClassFunctionBind);
		class_function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		loader.RegisterFunction(class_function);
	}
	constant_helper("spark_check_partition", {varchar, varchar, varchar}, LogicalType::BOOLEAN,
	                CheckPartitionBind);
	constant_helper("spark_check_partition_spec", {varchar, varchar}, LogicalType::BOOLEAN, CheckPartitionSpecBind);
	constant_helper("spark_partition_place", {varchar, varchar}, varchar, PartitionPlaceBind);
	ScalarFunction set_location(Identifier("spark_set_location"), {varchar, varchar}, LogicalType::BOOLEAN,
	                            SetLocationFunction);
	set_location.SetVolatile();
	set_location.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	loader.RegisterFunction(set_location);
	ScalarFunction set_serde(Identifier("spark_set_serde"), {varchar, varchar, varchar}, LogicalType::BOOLEAN,
	                         SetSerdeFunction);
	set_serde.SetVolatile();
	set_serde.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	loader.RegisterFunction(set_serde);
	ScalarFunction escape_path(Identifier("spark_escape_path"), {varchar}, varchar,
	                           [](DataChunk &args, ExpressionState &, Vector &result) {
		                           UnaryExecutor::Execute<string_t, string_t>(
		                               args.data[0], result, args.size(), [&](string_t text) {
			                               return StringVector::AddString(result, SparkEscapePathName(text.GetString()));
		                               });
	                           });
	loader.RegisterFunction(escape_path);
	constant_helper("spark_dropped_partition", {}, LogicalType::BOOLEAN, DroppedPartitionBind);
	constant_helper("spark_check_partition_location", {varchar, varchar}, LogicalType::BOOLEAN, CheckPartitionLocationBind);
	ScalarFunction check_unset(Identifier("spark_check_unset"), {PropsType(), varchar, varchar}, LogicalType::BOOLEAN,
	                           CheckUnsetFunction);
	check_unset.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	check_unset.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	loader.RegisterFunction(check_unset);

	ScalarFunction source_comment(Identifier("spark_source_comment"), {varchar, varchar}, varchar,
	                              SourceCommentFunction, SourceCommentBind);
	source_comment.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(source_comment);
	ScalarFunction type_text(Identifier("spark_type_text"), {varchar}, varchar, TypeTextFunction);
	loader.RegisterFunction(type_text);
	ScalarFunction redacted(Identifier("spark_redacted"), {varchar, varchar}, LogicalType::BOOLEAN,
	                        [](DataChunk &args, ExpressionState &, Vector &result) {
		                        for (idx_t row = 0; row < args.size(); row++) {
			                        result.SetValue(row, Value::BOOLEAN(SparkRedacted(
			                                                 args.data[0].GetValue(row).ToString(),
			                                                 args.data[1].GetValue(row).ToString())));
		                        }
	                        });
	loader.RegisterFunction(redacted);
	ScalarFunction partition_string(Identifier("spark_partition_string"), {varchar, varchar}, varchar,
	                                PartitionStringFunction);
	loader.RegisterFunction(partition_string);
	ScalarFunction partition_matches(Identifier("spark_partition_matches"), {varchar, varchar}, LogicalType::BOOLEAN,
	                                 PartitionMatchesFunction);
	loader.RegisterFunction(partition_matches);
	TableFunction static_partition("spark_static_partition",
	                               FunctionSignature()
	                                   .AddPositionalOnly("relation", varchar)
	                                   .AddPositionalOnly("spec", varchar)
	                                   .AddPositionalOnly("input", LogicalType::TABLE),
	                               nullptr, StaticPartitionBind);
	static_partition.in_out_function = StaticPartitionFunction;
	loader.RegisterFunction(static_partition);

	auto table_function = [&](const char *name, vector<pair<const char *, LogicalType>> parameters,
	                          table_function_bind_replace_t bind) {
		FunctionSignature signature;
		for (auto &parameter : parameters) {
			signature.AddPositionalOnly(parameter.first, parameter.second);
		}
		TableFunction function(name, signature, nullptr, nullptr);
		function.bind_replace = bind;
		loader.RegisterFunction(function);
	};
	table_function("spark_show_tables", {{"database", varchar}, {"pattern", varchar}, {"views", LogicalType::BOOLEAN}},
	               ShowTablesBind);
	table_function("spark_show_databases", {{"pattern", varchar}}, ShowDatabasesBind);
	table_function("spark_describe_database", {{"database", varchar}, {"extended", LogicalType::BOOLEAN}},
	               DescribeDatabaseBind);
	table_function("spark_show_columns", {{"relation", varchar}}, ShowColumnsBind);
	table_function("spark_show_create_table", {{"relation", varchar}, {"serde", LogicalType::BOOLEAN}},
	               ShowCreateTableBind);
	table_function("spark_refresh_function", {{"name", varchar}, {"database", varchar}}, RefreshFunctionBind);
	table_function("spark_describe_function",
	               {{"name", varchar}, {"extended", LogicalType::BOOLEAN}, {"database", varchar}},
	               DescribeFunctionBind);
	table_function("spark_show_table_extended", {{"database", varchar}, {"pattern", varchar}, {"spec", varchar}},
	               ShowTableExtendedBind);
	table_function("spark_show_partitions", {{"relation", varchar}, {"spec", varchar}}, ShowPartitionsBind);
	table_function("spark_table_command_error", {{"relation", varchar}, {"message", varchar}}, TableCommandErrorBind);
	table_function("spark_load_data",
	               {{"relation", varchar}, {"path", varchar}, {"local", LogicalType::BOOLEAN}, {"spec", varchar}}, LoadDataBind);
	table_function("spark_bind_error", {{"message", varchar}}, BindErrorBind);
	table_function("spark_repair_table", {{"relation", varchar}, {"mode", varchar}}, RepairTableBind);
	table_function("spark_show_functions", {{"kind", varchar}, {"pattern", varchar}, {"database", varchar}},
	               ShowFunctionsBind);
}

} // namespace duckdb
