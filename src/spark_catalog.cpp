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

#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include <algorithm>
#include <regex>

namespace duckdb {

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
				} else if (info.type == CatalogType::VIEW_ENTRY) {
					info.Cast<CreateViewInfo>().column_comments_map[name] = Value(column_comment.second);
				}
			}
		} else {
			info.tags["spark." + key] = value;
		}
	}
	if (info.type == CatalogType::TABLE_ENTRY) {
		auto partitions = info.tags.find("spark.partition_columns");
		if (partitions != info.tags.end()) {
			MovePartitionColumnsLast(info.Cast<CreateTableInfo>(), SparkMetaList(partitions->second));
		}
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
	return StringUtil::CIEquals(schema, "main") ? "default" : schema;
}

//! The catalog string of a column type, as Spark's DESCRIBE prints it (CHAR / VARCHAR keep their length)
string SparkCatalogTypeName(const LogicalType &type) {
	if (type.HasAlias()) {
		auto alias = type.GetAlias();
		if (StringUtil::StartsWith(alias, "spark_char_")) {
			return "char(" + alias.substr(11) + ")";
		}
		if (StringUtil::StartsWith(alias, "spark_varchar_")) {
			return "varchar(" + alias.substr(14) + ")";
		}
	}
	return SparkTypeNameOf(type);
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
	result.name = entry->name.GetIdentifierName();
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

	explicit RowsBuilder(vector<string> columns_p) : columns(std::move(columns_p)) {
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
			select += string(i ? ", " : "") + "CAST(" + SparkSqlIdentifier(columns[i]) + " AS VARCHAR) AS " +
			          SparkSqlIdentifier(columns[i]);
		}
		string sql;
		if (rows.empty()) {
			string nulls;
			for (idx_t i = 0; i < columns.size(); i++) {
				nulls += string(i ? ", " : "") + "NULL::VARCHAR AS " + SparkSqlIdentifier(columns[i]);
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
bool SparkRedacted(const string &key, const string &value) {
	static const std::regex pattern("secret|password|token|access[.]?key", std::regex::icase);
	return std::regex_search(key, pattern) || std::regex_search(value, pattern);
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
			result.push_back({column.Name().GetIdentifierName(), SparkCatalogTypeName(column.Type()), column.Comment()});
		}
		return result;
	}
	auto &view = relation.entry->Cast<ViewCatalogEntry>();
	view.BindView(context, BindViewAction::FORCE_REBIND);
	auto columns = view.GetColumnInfo();
	for (idx_t i = 0; i < columns->names.size(); i++) {
		// a view's schema is its query's: CHAR / VARCHAR are strings there
		auto &name = i < view.aliases.size() ? view.aliases[i] : columns->names[i];
		result.push_back({name.GetIdentifierName(), SparkTypeNameOf(columns->types[i]),
		                  view.GetColumnComment(i)});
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
			for (auto &item : SparkMetaPairs(SparkTag(*relation.entry, "spark.column_defaults"))) {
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
	if (relation.temporary && relation.is_view) {
		// Spark describes a temporary view by its schema only
		return rows.Build();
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
	if (extended) {
		rows.AddLiterals({"", "", ""});
		rows.AddLiterals({"# Detailed Table Information", "", ""});
		rows.AddLiterals({"Catalog", "spark_catalog", ""});
		rows.AddLiterals({"Database", SparkDatabaseName(relation.schema), ""});
		rows.AddLiterals({"Table", relation.name, ""});
		auto created = SparkTag(entry, SPARK_TAG_CREATED);
		rows.AddLiterals({"Created Time", JavaDateString(created.empty() ? 0 : std::stoll(created)), ""});
		rows.AddLiterals({"Last Access", "UNKNOWN", ""});
		rows.AddLiterals({"Created By", "Spark 3.5.10", ""});
		auto location = SparkTag(entry, "spark.location");
		rows.AddLiterals({"Type", relation.is_view ? "VIEW" : location.empty() ? "MANAGED" : "EXTERNAL", ""});
		auto provider = SparkTag(entry, "spark.provider");
		if (!relation.is_view && !provider.empty()) {
			rows.AddLiterals({"Provider", provider, ""});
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
			rows.AddLiterals({"Num Buckets", num_buckets, ""});
			rows.AddLiterals({"Bucket Columns", quoted(SparkMetaList(SparkTag(entry, "spark.bucket_columns"))), ""});
			rows.AddLiterals({"Sort Columns", quoted(SparkMetaList(SparkTag(entry, "spark.sort_columns"))), ""});
		}
		if (!entry.comment.IsNull()) {
			rows.AddLiterals({"Comment", entry.comment.ToString(), ""});
		}
		if (relation.is_view) {
			auto text = SparkTag(entry, "spark.view_text");
			auto &view = entry.Cast<ViewCatalogEntry>();
			rows.AddLiterals({"View Text", text, ""});
			rows.AddLiterals({"View Original Text", text, ""});
			rows.AddLiterals({"View Catalog and Namespace", "spark_catalog." + SparkDatabaseName(relation.schema), ""});
			vector<string> names;
			auto info = view.GetColumnInfo();
			if (info) {
				for (auto &name : info->names) {
					names.push_back(name.GetIdentifierName());
				}
			}
			rows.AddLiterals({"View Query Output Columns", "[" + StringUtil::Join(names, ", ") + "]", ""});
		}
		auto props = "system.spark.spark_meta_props_text(" + PropertiesExpression(context, relation, "spark.tblproperties") + ")";
		rows.Add({RowsBuilder::Literal("Table Properties"), props, RowsBuilder::Literal("")}, props + " IS NOT NULL");
		if (!relation.is_view) {
			rows.AddLiterals({"Location", location.empty() ? "file:/spark-warehouse/" + relation.name : location, ""});
			auto options = SparkMetaPairs(SparkTag(entry, "spark.options"));
			if (!options.empty()) {
				rows.AddLiterals({"Storage Properties", SparkPropsText(options, false), ""});
			}
			if (!partition_columns.empty()) {
				rows.AddLiterals({"Partition Provider", "Catalog", ""});
			}
		}
	}
	auto defaults = SparkMetaPairs(SparkTag(entry, "spark.column_defaults"));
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
	}
	string sql;
	if (input.inputs[1].IsNull()) {
		sql = "SELECT p.key AS key, p.value AS value FROM (SELECT unnest(" + props + ") AS p)";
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
		try {
			if (std::regex_match(name, std::regex(regex, std::regex::icase))) {
				return true;
			}
		} catch (std::regex_error &) {
			// Spark ignores a pattern that does not compile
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
	return "CASE WHEN " + column + " = 'main' THEN 'default' ELSE " + column + " END";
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
		string tables = "SELECT schema_name, table_name AS name FROM duckdb_tables() WHERE database_name = "
		                "current_database() AND schema_name = " +
		                schema + " AND NOT temporary AND NOT internal";
		string view_list = "SELECT schema_name, view_name AS name FROM duckdb_views() WHERE database_name = "
		                   "current_database() AND schema_name = " +
		                   schema + " AND NOT temporary AND NOT internal";
		persistent = "SELECT " + NamespaceExpression("schema_name") + " AS namespace, name, false AS temporary FROM (" +
		             (views ? view_list : tables + " UNION ALL " + view_list) + ")";
	}
	// local temporary views (namespace ''), and the global ones when listing global_temp
	string temps = "SELECT CASE WHEN schema_name = 'global_temp' THEN 'global_temp' ELSE '' END AS namespace, view_name "
	               "AS name, true AS temporary FROM duckdb_views() WHERE temporary AND NOT internal AND (schema_name = "
	               "'main'" +
	               string(global ? " OR schema_name = 'global_temp'" : "") + ")";
	if (!views) {
		temps += " UNION ALL SELECT '' AS namespace, table_name AS name, true AS temporary FROM duckdb_tables() WHERE "
		         "temporary AND schema_name = 'main'";
	}
	string sql = "SELECT namespace, name AS " + SparkSqlIdentifier(name_column) +
	             ", temporary AS isTemporary FROM (" + (persistent.empty() ? "" : persistent + " UNION ALL ") + temps +
	             ") WHERE " + PatternFilter(pattern, "name") + " ORDER BY temporary, namespace, name";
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
	rows.AddLiterals({"Location", location.empty() ? "file:/spark-warehouse" + string(schema_name == "main" ? "" : "/" + schema_name + ".db") : location});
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
	return StringUtil::Replace(StringUtil::Replace(value, "\\", "\\\\"), "'", "\\'");
}

//! DataType.sql: the type as Spark writes it in DDL (`INT`, `ARRAY<STRING>`, `STRUCT<a: INT>`, `CHAR(5)`)
string SparkSqlTypeName(const LogicalType &type) {
	if (type.HasAlias()) {
		auto alias = type.GetAlias();
		if (StringUtil::StartsWith(alias, "spark_char_") || StringUtil::StartsWith(alias, "spark_varchar_")) {
			return StringUtil::Upper(SparkCatalogTypeName(type));
		}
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
	text = "CREATE TABLE spark_catalog." + QuoteIfNeeded(database) + "." + QuoteIfNeeded(relation.name) + " ";
	auto defaults = SparkMetaPairs(SparkTag(entry, "spark.column_defaults"));
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		auto line = QuoteIfNeeded(column.Name().GetIdentifierName()) + " " + SparkSqlTypeName(column.Type());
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
	if (!options.empty()) {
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

static unique_ptr<TableRef> DescribeFunctionBind(ClientContext &, TableFunctionBindInput &input) {
	auto name = input.inputs[0].GetValue<string>();
	bool extended = input.inputs[1].GetValue<bool>();
	RowsBuilder rows({"function_desc"});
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
	throw BinderException("[ROUTINE_NOT_FOUND] The function `%s` cannot be found. Verify the spelling and "
	                      "correctness of the schema and catalog.",
	                      name);
}

static unique_ptr<TableRef> ShowFunctionsBind(ClientContext &, TableFunctionBindInput &input) {
	auto kind = input.inputs[0].GetValue<string>();
	auto pattern = input.inputs[1];
	RowsBuilder rows({"function"});
	if (kind != "user") {
		for (auto &doc : SPARK_FUNCTION_DOCS) {
			if (pattern.IsNull() || SparkNameMatches(doc.name, pattern.ToString())) {
				rows.AddLiterals({doc.name});
			}
		}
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
		values.push_back("(" + SparkSqlString(row.first) + ", " +
		                 (null_values ? string("NULL::VARCHAR") : SparkSqlString(row.second)) + ")");
	}
	return "INSERT INTO " + side + " SELECT " + id + ", " + SparkSqlString(kind) +
	       ", k, v, (SELECT coalesce(max(seq), 0) FROM " + side + ") + row_number() OVER () FROM (VALUES " +
	       StringUtil::Join(values, ", ") + ") AS __spark_rows(k, v)" + (filter.empty() ? "" : " WHERE " + filter);
}

//! A partition spec as the side table keys it: JSON pairs with lower-case column names
static string PartitionKey(const string &spec_json) {
	auto pairs = SparkMetaPairs(spec_json);
	for (auto &p : pairs) {
		p.first = StringUtil::Lower(p.first);
	}
	return SparkMetaPairsJson(pairs);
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
		auto id = "system.spark.spark_entry_id(" + SparkSqlString(name) + ", 'relation')";
		EnsureSideTable(statements, side);
		if (kind == "set_tblproperties") {
			statements.push_back(InsertRows(side, id, "tblprop", SparkMetaPairs(arg(2))));
		} else {
			vector<pair<string, string>> keys;
			for (auto &key : SparkMetaList(arg(3))) {
				keys.emplace_back(key, string());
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
		EnsureSideTable(statements, side);
		vector<pair<string, string>> specs;
		for (idx_t i = 3; i < args.size(); i++) {
			specs.emplace_back(PartitionKey(args[i]), "1");
		}
		auto check = "system.spark.spark_check_partition_spec(" + SparkSqlString(name) + ", k)";
		if (kind == "add_partitions") {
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
				statements.push_back("DELETE FROM " + name + " WHERE " + StringUtil::Join(conditions, " AND "));
			}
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
	auto entry = CommandEntry(input.context, name, kind);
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
	constant_helper("spark_check_partition_spec", {varchar, varchar}, LogicalType::BOOLEAN, CheckPartitionSpecBind);
	ScalarFunction check_unset(Identifier("spark_check_unset"), {PropsType(), varchar, varchar}, LogicalType::BOOLEAN,
	                           CheckUnsetFunction);
	check_unset.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	check_unset.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	loader.RegisterFunction(check_unset);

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
	table_function("spark_describe_function", {{"name", varchar}, {"extended", LogicalType::BOOLEAN}},
	               DescribeFunctionBind);
	table_function("spark_show_functions", {{"kind", varchar}, {"pattern", varchar}}, ShowFunctionsBind);
}

} // namespace duckdb
