//===----------------------------------------------------------------------===//
// Reading files the way Spark's file sources do (DataSource, InMemoryFileIndex, PartitioningAwareFileIndex,
// PartitioningUtils, ParquetToSparkSchemaConverter of Spark 3.5).
//
// A file relation (SELECT * FROM parquet.`/path`, a view or table over files) becomes a query over DuckDB's reader,
// built when the statement is bound: the files are listed and their partition directories read with Spark's rules, the
// footers are checked, and every column is converted to the type and value Spark reads. What Spark reads differently
// from DuckDB and is not emulated raises UNSUPPORTED_FEATURE; it never returns other rows.
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"
#include "spark_catalog.hpp"
#include "spark_files.hpp"
#include "spark_hive.hpp"
#include "spark_text_files.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include <algorithm>
#include <regex>

namespace duckdb {

namespace {

[[noreturn]] void ThrowUnsupported(const string &what) {
	throw BinderException("[UNSUPPORTED_FEATURE] The feature is not supported: %s (see README, \"Files\").", what);
}

[[noreturn]] void ThrowNoSchema(const string &format) {
	throw BinderException("[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for %s. It must be specified manually.",
	                      format);
}

//===----------------------------------------------------------------------===//
// Paths: org.apache.hadoop.fs.Path and globbing (FileSystem.globStatus) over a local file system
//===----------------------------------------------------------------------===//

//! A path without its scheme, absolute, without empty and `.` components, `..` resolved
string LocalPath(const string &text) {
	string path = text;
	auto colon = path.find(':');
	auto slash = path.find('/');
	if (colon != string::npos && (slash == string::npos || colon < slash)) {
		if (!StringUtil::CIEquals(path.substr(0, colon), "file")) {
			ThrowUnsupported("files of another file system (" + text + ")");
		}
		path = path.substr(colon + 1);
		if (StringUtil::StartsWith(path, "//")) {
			// file://authority/path
			auto end = path.find('/', 2);
			auto authority = path.substr(2, end == string::npos ? string::npos : end - 2);
			if (!authority.empty() || end == string::npos) {
				ThrowUnsupported("files of another host (" + text + ")");
			}
			path = path.substr(end);
		}
	}
	if (!StringUtil::StartsWith(path, "/")) {
		path = FileSystem::GetWorkingDirectory() + "/" + path;
	}
	vector<string> parts;
	for (auto &part : StringUtil::Split(path, '/')) {
		if (part.empty() || part == ".") {
			continue;
		}
		if (part == "..") {
			if (!parts.empty()) {
				parts.pop_back();
			}
			continue;
		}
		parts.push_back(part);
	}
	return "/" + StringUtil::Join(parts, "/");
}

bool IsGlob(const string &path) {
	return path.find_first_of("{}[]*?\\") != string::npos;
}

//! {a,b} of a glob, expanded (org.apache.hadoop.fs.GlobExpander: also across path separators)
void ExpandBraces(const string &pattern, vector<string> &result) {
	auto open = pattern.find('{');
	if (open == string::npos) {
		result.push_back(pattern);
		return;
	}
	idx_t depth = 0;
	vector<string> choices;
	string current;
	for (idx_t i = open; i < pattern.size(); i++) {
		auto c = pattern[i];
		if (c == '{' && depth++ == 0) {
			continue;
		}
		if (c == '}' && --depth == 0) {
			choices.push_back(current);
			for (auto &choice : choices) {
				ExpandBraces(pattern.substr(0, open) + choice + pattern.substr(i + 1), result);
			}
			return;
		}
		if (c == ',' && depth == 1) {
			choices.push_back(current);
			current.clear();
			continue;
		}
		current += c;
	}
	throw BinderException("Illegal file pattern: Unclosed group near index %s: %s", to_string(pattern.size()), pattern);
}

string BaseName(const string &path) {
	return path.substr(path.rfind('/') + 1);
}

string ParentPath(const string &path) {
	auto slash = path.rfind('/');
	return slash == 0 || slash == string::npos ? "/" : path.substr(0, slash);
}

string ChildPath(const string &directory, const string &name) {
	return directory == "/" ? "/" + name : directory + "/" + name;
}

//! The files and directories a path names; empty when a glob matches nothing
vector<string> GlobPaths(FileSystem &fs, const string &path) {
	if (path.find('\\') != string::npos) {
		ThrowUnsupported("an escaped character in a path (" + path + ")");
	}
	vector<string> patterns, result;
	ExpandBraces(path, patterns);
	for (auto &pattern : patterns) {
		vector<string> found = {"/"};
		for (auto &part : StringUtil::Split(pattern, '/')) {
			if (part.empty()) {
				continue;
			}
			vector<string> next;
			for (auto &directory : found) {
				if (!IsGlob(part)) {
					next.push_back(ChildPath(directory, part));
					continue;
				}
				// (`**` is `*` to Hadoop; [^a] is its negated class like DuckDB's [!a])
				auto text = StringUtil::Replace(part, "[^", "[!");
				if (!fs.DirectoryExists(directory)) {
					continue;
				}
				fs.ListFiles(directory, [&](const string &name, bool) {
					if (Glob(name.c_str(), name.size(), text.c_str(), text.size())) {
						next.push_back(ChildPath(directory, name));
					}
				});
			}
			found = std::move(next);
		}
		for (auto &match : found) {
			if (fs.DirectoryExists(match) || fs.FileExists(match)) {
				result.push_back(match);
			}
		}
	}
	std::sort(result.begin(), result.end());
	result.erase(std::unique(result.begin(), result.end()), result.end());
	return result;
}

//! InMemoryFileIndex.shouldFilterOut / PartitioningAwareFileIndex.isDataPath
bool IsHidden(const string &name) {
	return name.empty() || name[0] == '.' || (name[0] == '_' && name.find('=') == string::npos) ||
	       StringUtil::EndsWith(name, "._COPYING_");
}

//! The data source options that change what is read
struct FileOptions {
	string glob;
	string base;
	string datetime_rebase;
	string int96_rebase;
	bool recursive = false;
	bool merge = false;

	FileOptions(ClientContext &context, const vector<pair<string, string>> &options) {
		merge = SparkConfBool(context, "spark.sql.parquet.mergeSchema");
		datetime_rebase = SparkConfGet(context, "spark.sql.parquet.datetimeRebaseModeInRead");
		int96_rebase = SparkConfGet(context, "spark.sql.parquet.int96RebaseModeInRead");
		for (auto &option : options) {
			auto key = StringUtil::Lower(option.first);
			auto flag = [&]() {
				auto value = StringUtil::Lower(option.second);
				if (value != "true" && value != "false") {
					throw BinderException("For input string: \"%s\"", option.second);
				}
				return value == "true";
			};
			if (key == "mergeschema") {
				merge = flag();
			} else if (key == "recursivefilelookup") {
				recursive = flag();
			} else if (key == "pathglobfilter") {
				glob = option.second;
			} else if (key == "basepath") {
				base = option.second;
			} else if (key == "datetimerebasemode") {
				datetime_rebase = option.second;
			} else if (key == "int96rebasemode") {
				int96_rebase = option.second;
			} else if ((key == "ignorecorruptfiles" || key == "ignoremissingfiles") && !flag()) {
				continue;
			} else if (key == "ignorecorruptfiles" || key == "ignoremissingfiles" || key == "paths" ||
			           key == "modifiedbefore" || key == "modifiedafter") {
				ThrowUnsupported("the data source option " + option.first);
			}
		}
		datetime_rebase = StringUtil::Upper(datetime_rebase);
		int96_rebase = StringUtil::Upper(int96_rebase);
	}
};

struct PartitionColumn {
	string name;
	LogicalType type;
};

struct FileListing {
	//! sorted by path
	vector<string> files;
	vector<PartitionColumn> partitions;
};

//! A directory with data files, and its data files
using LeafDirectories = map<string, vector<string>>;

void ListLeaves(FileSystem &fs, const string &directory, LeafDirectories &leaves, idx_t depth = 0) {
	vector<string> directories;
	fs.ListFiles(directory, [&](const string &name, bool is_directory) {
		if (IsHidden(name)) {
			return;
		}
		auto path = ChildPath(directory, name);
		if (is_directory) {
			directories.push_back(path);
		} else {
			leaves[directory].push_back(path);
		}
	});
	if (depth > 256) {
		ThrowUnsupported("directories nested more than 256 levels deep (" + directory + ")");
	}
	for (auto &child : directories) {
		ListLeaves(fs, child, leaves, depth + 1);
	}
}

//===----------------------------------------------------------------------===//
// Partition directories (PartitioningUtils.parsePartitions)
//===----------------------------------------------------------------------===//

constexpr const char *DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__";

//! ExternalCatalogUtils.unescapePathName: %XX is one character
string UnescapePathName(const string &text) {
	string result;
	for (idx_t i = 0; i < text.size(); i++) {
		if (text[i] == '%' && i + 2 < text.size() + 0 && StringUtil::CharacterIsHex(text[i + 1]) &&
		    StringUtil::CharacterIsHex(text[i + 2])) {
			auto code = std::stoi(text.substr(i + 1, 2), nullptr, 16);
			if (code >= 0x80) {
				ThrowUnsupported("a partition value with the escape " + text.substr(i, 3));
			}
			result += static_cast<char>(code);
			i += 2;
		} else {
			result += text[i];
		}
	}
	return result;
}

using PartitionValues = vector<pair<string, string>>;

//! The `k=v` directories of a leaf directory below its base path, and the directory they start in
bool ParsePartition(const string &leaf, const unordered_set<string> &bases, PartitionValues &values, string &base) {
	auto current = leaf;
	bool finished = leaf == "/";
	while (!finished) {
		auto name = BaseName(current);
		if (StringUtil::Lower(name) == "_temporary") {
			return false;
		}
		if (bases.count(current)) {
			break;
		}
		auto equals = name.find('=');
		bool column = equals != string::npos;
		if (column) {
			if (equals == 0 || equals + 1 == name.size()) {
				throw BinderException("[INTERNAL_ERROR] assertion failed: Empty partition column %s in '%s'",
				                      equals == 0 ? "name" : "value", name);
			}
			values.insert(values.begin(), {UnescapePathName(name.substr(0, equals)), UnescapePathName(name.substr(equals + 1))});
		}
		finished = (!column && !values.empty()) || ParentPath(current) == "/";
		if (!finished) {
			current = ParentPath(current);
		}
	}
	base = current;
	return !values.empty();
}

//! PartitioningUtils.inferPartitionColumnValue: the type of one directory value
LogicalType InferPartitionType(const string &value, bool infer) {
	if (value == DEFAULT_PARTITION) {
		return LogicalType::SQLNULL;
	}
	if (!infer) {
		return LogicalType::VARCHAR;
	}
	static const std::regex INTEGER("[+-]?[0-9]+");
	static const std::regex DECIMAL("[+-]?([0-9]*)(?:\\.([0-9]*))?(?:[eE]([+-]?[0-9]{1,9}))?");
	static const std::regex DOUBLE("\\s*[+-]?(NaN|Infinity|((([0-9]+\\.?[0-9]*|\\.[0-9]+)([eE][+-]?[0-9]+)?)|"
	                               "(0[xX]([0-9a-fA-F]+\\.?[0-9a-fA-F]*|\\.[0-9a-fA-F]+)[pP][+-]?[0-9]+))[fFdD]?)\\s*");
	static const std::regex DATE("[0-9]{4}-[0-9]{2}-[0-9]{2}");
	static const std::regex TIMESTAMP("([0-9]{4}-[0-9]{2}-[0-9]{2}) ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9])?");
	if (value.size() > 1000) {
		return LogicalType::VARCHAR; // (longer than any number of a type; std::regex recurses)
	}
	if (std::regex_match(value, INTEGER)) {
		bool negative = value[0] == '-';
		string digits = value.substr(value[0] == '-' || value[0] == '+' ? 1 : 0);
		digits.erase(0, MinValue<idx_t>(digits.find_first_not_of('0'), digits.size() - 1));
		auto within = [&](const string &max) {
			return digits.size() < max.size() || (digits.size() == max.size() && digits <= max);
		};
		if (within(negative ? "2147483648" : "2147483647")) {
			return LogicalType::INTEGER;
		}
		if (within(negative ? "9223372036854775808" : "9223372036854775807")) {
			return LogicalType::BIGINT;
		}
	}
	std::smatch match;
	if (std::regex_match(value, match, DECIMAL) && match[1].length() + match[2].length() > 0) {
		// java.math.BigDecimal with a scale of 0 or less
		int64_t scale = match[2].length() - (match[3].matched ? std::stoll(match[3].str()) : 0);
		string digits = match[1].str() + match[2].str();
		auto start = digits.find_first_not_of('0');
		int64_t precision = start == string::npos ? 1 : NumericCast<int64_t>(digits.size() - start);
		if (scale <= 0 && precision - scale <= 38) {
			return LogicalType::DECIMAL(NumericCast<uint8_t>(precision - scale), 0);
		}
	}
	if (std::regex_match(value, DOUBLE)) {
		return LogicalType::DOUBLE;
	}
	if (std::regex_match(value, DATE) || std::regex_match(value, TIMESTAMP)) {
		date_t date;
		idx_t position = 0;
		bool special = false;
		auto text = value.substr(0, 10);
		if (Date::TryConvertDate(text.c_str(), text.size(), position, date, special, true) == DateCastResult::SUCCESS &&
		    !special) {
			return value.size() == 10 ? LogicalType::DATE : LogicalType::TIMESTAMP;
		}
	}
	return LogicalType::VARCHAR;
}

//! PartitioningUtils.findWiderTypeForPartitionColumn
LogicalType WiderPartitionType(const LogicalType &a, const LogicalType &b) {
	if (a == b || b.id() == LogicalTypeId::SQLNULL) {
		return a;
	}
	if (a.id() == LogicalTypeId::SQLNULL) {
		return b;
	}
	auto is = [&](LogicalTypeId x, LogicalTypeId y) {
		return (a.id() == x && b.id() == y) || (a.id() == y && b.id() == x);
	};
	if (is(LogicalTypeId::INTEGER, LogicalTypeId::BIGINT)) {
		return LogicalType::BIGINT;
	}
	if (is(LogicalTypeId::INTEGER, LogicalTypeId::DOUBLE)) {
		return LogicalType::DOUBLE;
	}
	if (is(LogicalTypeId::DATE, LogicalTypeId::TIMESTAMP)) {
		return LogicalType::TIMESTAMP;
	}
	auto precision = [](const LogicalType &type) -> idx_t {
		return type.id() == LogicalTypeId::INTEGER  ? 10
		       : type.id() == LogicalTypeId::BIGINT ? 20
		       : type.id() == LogicalTypeId::DECIMAL ? DecimalType::GetWidth(type)
		                                             : 0;
	};
	if (precision(a) && precision(b)) {
		return LogicalType::DECIMAL(NumericCast<uint8_t>(MaxValue(precision(a), precision(b))), 0);
	}
	return LogicalType::VARCHAR;
}

//! Sorted, each once, with the names of pathGlobFilter
void FinishFiles(vector<string> &files, const FileOptions &options) {
	std::sort(files.begin(), files.end());
	files.erase(std::unique(files.begin(), files.end()), files.end());
	if (options.glob.empty()) {
		return;
	}
	vector<string> patterns, kept;
	ExpandBraces(StringUtil::Replace(options.glob, "[^", "[!"), patterns);
	for (auto &file : files) {
		auto name = BaseName(file);
		for (auto &pattern : patterns) {
			if (Glob(name.c_str(), name.size(), pattern.c_str(), pattern.size())) {
				kept.push_back(file);
				break;
			}
		}
	}
	files = std::move(kept);
}

//! The data files of the paths and their partition columns
FileListing ListFiles(ClientContext &context, const string &text, const FileOptions &options, bool must_exist) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto path = LocalPath(text);
	vector<string> roots;
	if (IsGlob(path)) {
		roots = GlobPaths(fs, path);
	} else if (fs.DirectoryExists(path) || fs.FileExists(path)) {
		roots.push_back(path);
	}
	FileListing result;
	if (roots.empty()) {
		if (!must_exist) {
			return result;
		}
		throw BinderException("[PATH_NOT_FOUND] Path does not exist: file:%s.", path);
	}
	LeafDirectories leaves;
	unordered_set<string> bases;
	vector<string> root_files;
	for (auto &root : roots) {
		if (fs.DirectoryExists(root)) {
			bases.insert(root);
			ListLeaves(fs, root, leaves);
		} else {
			auto parent = ParentPath(root);
			bases.insert(parent);
			if (!IsHidden(BaseName(root))) {
				root_files.push_back(root);
				leaves[parent].push_back(root);
			}
		}
	}
	if (options.recursive) {
		result.files = std::move(root_files);
		for (auto &leaf : leaves) {
			result.files.insert(result.files.end(), leaf.second.begin(), leaf.second.end());
		}
		FinishFiles(result.files, options);
		return result;
	}
	if (!options.base.empty()) {
		auto base_path = LocalPath(options.base);
		for (auto &root : roots) {
			if (root != base_path && !StringUtil::StartsWith(root, base_path == "/" ? "/" : base_path + "/")) {
				throw BinderException("Wrong basePath %s for the root path: file:%s", options.base, root);
			}
		}
		bases = {base_path};
	}
	bool case_sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
	bool infer = SparkConfBool(context, "spark.sql.sources.partitionColumnTypeInference.enabled");
	map<string, string> partition_bases;
	vector<string> partition_files;
	for (auto &leaf : leaves) {
		PartitionValues values;
		string leaf_base;
		bool partitioned = ParsePartition(leaf.first, bases, values, leaf_base);
		// (a directory without partition columns is its own base path)
		partition_bases.emplace(StringUtil::Lower(partitioned ? leaf_base : leaf.first), leaf.first);
		if (!partitioned) {
			continue;
		}
		bool first = result.partitions.empty();
		if (!first && values.size() != result.partitions.size()) {
			throw BinderException("[INTERNAL_ERROR] assertion failed: Conflicting partition column names detected.");
		}
		for (idx_t i = 0; i < values.size(); i++) {
			auto type = InferPartitionType(values[i].second, infer);
			if (first) {
				for (auto &column : result.partitions) {
					if (case_sensitive ? column.name == values[i].first
					                   : StringUtil::CIEquals(column.name, values[i].first)) {
						throw BinderException("[COLUMN_ALREADY_EXISTS] The column `%s` already exists. Consider to "
						                      "choose another name or rename the existing column.",
						                      StringUtil::Lower(column.name));
					}
				}
				result.partitions.push_back({values[i].first, type});
				continue;
			}
			auto &column = result.partitions[i];
			if (column.name != values[i].first) {
				if (!case_sensitive && StringUtil::CIEquals(column.name, values[i].first)) {
					ThrowUnsupported("partition directories whose column names differ in case (" + column.name + ", " +
					                 values[i].first + ")");
				}
				throw BinderException(
				    "[INTERNAL_ERROR] assertion failed: Conflicting partition column names detected.");
			}
			column.type = WiderPartitionType(column.type, type);
		}
		partition_files.insert(partition_files.end(), leaf.second.begin(), leaf.second.end());
	}
	if (!result.partitions.empty()) {
		if (partition_bases.size() > 1) {
			throw BinderException("[INTERNAL_ERROR] assertion failed: Conflicting directory structures detected. "
			                      "Suspicious paths: file:%s, file:%s",
			                      partition_bases.begin()->second, partition_bases.rbegin()->second);
		}
		result.files = std::move(partition_files);
	} else {
		// no partitions: the files directly in each path
		result.files = std::move(root_files);
		for (auto &root : roots) {
			auto entry = leaves.find(root);
			if (entry != leaves.end() && fs.DirectoryExists(root)) {
				result.files.insert(result.files.end(), entry->second.begin(), entry->second.end());
			}
		}
	}
	FinishFiles(result.files, options);
	return result;
}

//===----------------------------------------------------------------------===//
// Parquet schemas
//===----------------------------------------------------------------------===//

enum class Conversion : uint8_t {
	NONE,
	CAST,         // CAST(x AS type)
	DATE_VALUE,   // a DATE: old dates are checked
	INSTANT,      // TIMESTAMP WITH TIME ZONE -> the session's wall clock
	INSTANT_UTC,  // a TIMESTAMP that holds an instant (INT96, or inferTimestampNTZ = false)
	INTERVAL,     // the months or microseconds of an ANSI interval
	NESTED        // from the children
};

struct FileColumn {
	string name;
	//! the type Spark reads
	LogicalType type;
	Conversion conversion = Conversion::NONE;
	bool int96 = false;
	vector<FileColumn> children;

	bool Any(const std::function<bool(const FileColumn &)> &test) const {
		if (test(*this)) {
			return true;
		}
		for (auto &child : children) {
			if (child.Any(test)) {
				return true;
			}
		}
		return false;
	}
	bool operator==(const FileColumn &other) const {
		if (type != other.type || conversion != other.conversion || int96 != other.int96 ||
		    children.size() != other.children.size()) {
			return false;
		}
		for (idx_t i = 0; i < children.size(); i++) {
			if (!(children[i] == other.children[i]) || children[i].name != other.children[i].name) {
				return false;
			}
		}
		return true;
	}
};

//! One row of parquet_schema
struct SchemaNode {
	string name, physical, converted, logical;
	idx_t children = 0;
};

LogicalType SparkNtzType() {
	return LogicalType(LogicalTypeId::TIMESTAMP,
	                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_timestamp_ntz"));
}

class SchemaReader {
public:
	//! `types`: the DuckDB types of the top-level columns
	SchemaReader(ClientContext &context, const vector<SchemaNode> &nodes, const vector<LogicalType> &types)
	    : nodes(nodes), types(types) {
		infer_ntz = SparkConfBool(context, "spark.sql.parquet.inferTimestampNTZ.enabled");
		if (SparkConfBool(context, "spark.sql.parquet.binaryAsString")) {
			ThrowUnsupported("spark.sql.parquet.binaryAsString = true");
		}
		if (!SparkConfBool(context, "spark.sql.parquet.int96AsTimestamp")) {
			ThrowUnsupported("spark.sql.parquet.int96AsTimestamp = false");
		}
	}

	vector<FileColumn> Read() {
		vector<FileColumn> result;
		if (nodes.empty()) {
			return result;
		}
		position = 1;
		for (idx_t i = 0; i < nodes[0].children; i++) {
			auto &node = nodes.at(position);
			// the leaves of this column, in order: the leaves of the DuckDB type in the same order
			leaves.clear();
			leaf = 0;
			CollectLeaves();
			auto column = Map(types.at(i));
			if (leaf != leaves.size()) {
				ThrowUnsupported("the Parquet column `" + node.name + "` of the type " + types.at(i).ToString());
			}
			column.name = node.name;
			result.push_back(std::move(column));
		}
		return result;
	}

private:
	void CollectLeaves() {
		auto &node = nodes.at(position++);
		if (!node.physical.empty()) {
			leaves.push_back(node);
			return;
		}
		for (idx_t i = 0; i < node.children; i++) {
			CollectLeaves();
		}
	}

	[[noreturn]] static void Illegal(const SchemaNode &node) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1174] Illegal Parquet type: %s%s.", node.physical,
		                      node.logical.empty() ? "" : " (" + node.logical + ")");
	}

	FileColumn Leaf(LogicalType target, Conversion conversion) {
		FileColumn result;
		result.type = std::move(target);
		result.conversion = conversion;
		return result;
	}

	FileColumn Map(const LogicalType &type) {
		FileColumn result;
		switch (type.id()) {
		case LogicalTypeId::STRUCT: {
			child_list_t<LogicalType> fields;
			for (auto &child : StructType::GetChildTypes(type)) {
				result.children.push_back(Map(child.second));
				result.children.back().name = child.first.GetIdentifierName();
				fields.emplace_back(child.first, result.children.back().type);
			}
			result.type = LogicalType::STRUCT(std::move(fields));
			break;
		}
		case LogicalTypeId::LIST:
			result.children.push_back(Map(ListType::GetChildType(type)));
			result.type = LogicalType::LIST(result.children[0].type);
			break;
		case LogicalTypeId::MAP:
			result.children.push_back(Map(MapType::KeyType(type)));
			result.children.push_back(Map(MapType::ValueType(type)));
			result.type = LogicalType::MAP(result.children[0].type, result.children[1].type);
			break;
		default:
			return MapLeaf(type);
		}
		for (auto &child : result.children) {
			if (child.conversion != Conversion::NONE) {
				result.conversion = Conversion::NESTED;
			}
		}
		return result;
	}

	FileColumn MapLeaf(const LogicalType &type) {
		if (leaf >= leaves.size()) {
			ThrowUnsupported("a Parquet column of the type " + type.ToString());
		}
		auto &node = leaves[leaf++];
		if (node.physical == "INT96") {
			auto result = Leaf(LogicalType::TIMESTAMP, Conversion::INSTANT_UTC);
			result.int96 = true;
			return result;
		}
		if (StringUtil::Contains(node.logical, "NANOS=NanoSeconds") || StringUtil::StartsWith(node.logical, "Time(") ||
		    StringUtil::StartsWith(node.logical, "TimeType") || StringUtil::StartsWith(node.converted, "TIME_") ||
		    node.converted == "INTERVAL") {
			Illegal(node);
		}
		switch (type.id()) {
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::DECIMAL:
			if (node.physical == "FIXED_LEN_BYTE_ARRAY" && type.id() != LogicalTypeId::DECIMAL) {
				Illegal(node); // (FLOAT16)
			}
			return Leaf(type, Conversion::NONE);
		case LogicalTypeId::UTINYINT:
			return Leaf(LogicalType::SMALLINT, Conversion::CAST);
		case LogicalTypeId::USMALLINT:
			return Leaf(LogicalType::INTEGER, Conversion::CAST);
		case LogicalTypeId::UINTEGER:
			return Leaf(LogicalType::BIGINT, Conversion::CAST);
		case LogicalTypeId::UBIGINT:
			return Leaf(LogicalType::DECIMAL(20, 0), Conversion::CAST);
		case LogicalTypeId::DATE:
			return Leaf(LogicalType::DATE, Conversion::DATE_VALUE);
		case LogicalTypeId::ENUM:
			return Leaf(LogicalType::VARCHAR, Conversion::CAST);
		case LogicalTypeId::VARCHAR:
			return Leaf(LogicalType::VARCHAR, type.HasAlias() ? Conversion::CAST : Conversion::NONE);
		case LogicalTypeId::BLOB:
			if (node.physical != "BYTE_ARRAY" || type.HasAlias()) {
				Illegal(node);
			}
			return Leaf(LogicalType::BLOB, Conversion::NONE);
		case LogicalTypeId::TIMESTAMP_TZ:
			return Leaf(LogicalType::TIMESTAMP, Conversion::INSTANT);
		case LogicalTypeId::TIMESTAMP:
			return infer_ntz ? Leaf(SparkNtzType(), Conversion::CAST) : Leaf(LogicalType::TIMESTAMP, Conversion::INSTANT_UTC);
		default:
			Illegal(node);
		}
	}

	const vector<SchemaNode> &nodes;
	const vector<LogicalType> &types;
	bool infer_ntz;
	idx_t position = 0;
	vector<SchemaNode> leaves;
	idx_t leaf = 0;
};

//! A query over the files' metadata, in a connection of its own (a bind cannot run a query in its own context)
vector<vector<Value>> MetadataQuery(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	if (result->HasError()) {
		result->ThrowError("Reading the files' metadata: ");
	}
	vector<vector<Value>> rows;
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		for (idx_t row = 0; row < chunk->size(); row++) {
			rows.emplace_back();
			for (idx_t column = 0; column < chunk->ColumnCount(); column++) {
				rows.back().push_back(chunk->GetValue(column, row));
			}
		}
	}
	return rows;
}

string FileListSql(const vector<string> &files) {
	vector<string> items;
	for (auto &file : files) {
		// (the reader expands globs: a name with glob characters is matched literally through a class)
		string text;
		for (auto c : file) {
			if (c == '*' || c == '?' || c == '[') {
				text += string("[") + c + "]";
			} else {
				text += c;
			}
		}
		items.push_back(SparkSqlString(text));
	}
	return "[" + StringUtil::Join(items, ", ") + "]";
}

//! How dates and timestamps written in the calendar of Spark 2 are read (DataSourceUtils.datetimeRebaseSpec)
enum class Rebase : uint8_t { CORRECTED, EXCEPTION, LEGACY, LEGACY_ZONE };

//! Files of one schema and calendar
struct ParquetGroup {
	//! the columns, in order
	vector<FileColumn> columns;
	vector<string> files;
	Rebase datetime = Rebase::CORRECTED;
	Rebase int96 = Rebase::CORRECTED;
};

struct ParquetMetadata {
	//! by the first file (in path order) of each schema, then the calendar their dates are in
	vector<ParquetGroup> groups;
	//! top-level columns whose statistics rule old dates out
	unordered_set<string> modern;
};

//! The ANSI interval columns, which only Spark's own schema in a footer names (the file has INT32 months or INT64
//! microseconds)
void IntervalColumns(vector<FileColumn> &columns, const string &schema) {
	idx_t known = 0, named = 0;
	for (auto pos = schema.find("\":\"interval "); pos != string::npos; pos = schema.find("\":\"interval ", pos + 1)) {
		named++;
	}
	for (auto &column : columns) {
		auto prefix = "{\"name\":\"" + column.name + "\",\"type\":\"interval ";
		auto pos = schema.find(prefix);
		if (pos == string::npos || (column.type != LogicalType::INTEGER && column.type != LogicalType::BIGINT)) {
			continue;
		}
		pos += prefix.size() - strlen("interval ");
		auto name = schema.substr(pos, schema.find('"', pos) - pos);
		for (int start = 0; start <= 5; start++) {
			for (int end = start; end <= (start <= 1 ? 1 : 5); end++) {
				if (SparkIntervalTypeName(start, end) == name) {
					column.type = SparkIntervalType(start, end);
					column.conversion = Conversion::INTERVAL;
					known++;
				}
			}
		}
	}
	if (known != named || StringUtil::Contains(schema, "\":\"udt\"")) {
		ThrowUnsupported("Parquet files with nested INTERVAL columns or columns of a user-defined type");
	}
}

//! A scan leaves empty files out (PartitioningAwareFileIndex.listFiles)
void RemoveEmptyFiles(ClientContext &context, vector<string> &files) {
	auto &fs = FileSystem::GetFileSystem(context);
	files.erase(std::remove_if(files.begin(), files.end(),
	                           [&](const string &file) {
		                           return fs.OpenFile(file, FileFlags::FILE_FLAGS_READ)->GetFileSize() == 0;
	                           }),
	            files.end());
}

ParquetMetadata ReadParquetMetadata(ClientContext &context, const vector<string> &files, const FileOptions &options) {
	auto &db = DatabaseInstance::GetDatabase(context);
	if (!db.ExtensionIsLoaded("parquet")) {
		ExtensionHelper::AutoLoadExtension(context, "parquet");
	}
	Connection connection(db);
	MetadataQuery(connection, "RESET current_dialect");
	auto list = FileListSql(files);
	auto schemas = MetadataQuery(
	    connection, "SELECT min(file_name), nodes, list(file_name ORDER BY file_name) FROM (SELECT file_name, list({'n': name, 'p': coalesce(type, ''), 'c': "
	                "coalesce(converted_type, ''), 'l': coalesce(logical_type, ''), 'd': coalesce(duckdb_type, ''), 'k': "
	                "coalesce(num_children, 0)} ORDER BY column_id) AS nodes FROM parquet_schema(" +
	                    list + ") GROUP BY file_name) GROUP BY nodes ORDER BY 1");
	ParquetMetadata result;
	bool case_sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
	for (idx_t row = 0; row < schemas.size(); row++) {
		vector<SchemaNode> nodes;
		for (auto &item : ListValue::GetChildren(schemas[row][1])) {
			auto &fields = StructValue::GetChildren(item);
			SchemaNode node;
			node.name = fields[0].ToString();
			node.physical = fields[1].ToString();
			node.converted = fields[2].ToString();
			node.logical = fields[3].ToString();
			node.children = NumericCast<idx_t>(fields[5].GetValue<int64_t>());
			nodes.push_back(std::move(node));
		}
		auto example = connection.Query("SELECT * FROM read_parquet(" + FileListSql({schemas[row][0].ToString()}) +
		                                ", hive_partitioning = false) LIMIT 0");
		if (example->HasError()) {
			example->ThrowError();
		}
		if (!nodes.empty() && nodes[0].children != example->GetTypes().size()) {
			ThrowUnsupported("the Parquet schema of " + schemas[row][0].ToString());
		}
		auto columns = SchemaReader(context, nodes, example->GetTypes()).Read();
		unordered_set<string> names;
		for (auto &column : columns) {
			if (!names.insert(StringUtil::Lower(column.name)).second) {
				if (case_sensitive) {
					ThrowUnsupported("Parquet columns that differ only in case (`" + column.name + "`)");
				}
				throw BinderException("[COLUMN_ALREADY_EXISTS] The column `%s` already exists. Consider to choose "
				                      "another name or rename the existing column.",
				                      StringUtil::Lower(column.name));
			}
		}
		ParquetGroup group;
		group.columns = std::move(columns);
		for (auto &file : ListValue::GetChildren(schemas[row][2])) {
			group.files.push_back(file.ToString());
		}
		result.groups.push_back(std::move(group));
	}
	// what Spark wrote into the footers: the version and calendar (DataSourceUtils.datetimeRebaseSpec), the schema
	auto footers = MetadataQuery(
	    connection,
	    "SELECT file_name, max(decode(value)) FILTER (key = 'org.apache.spark.version'::BLOB), "
	    "count(*) FILTER (key = 'org.apache.spark.legacyDateTime'::BLOB) > 0, "
	    "count(*) FILTER (key = 'org.apache.spark.legacyINT96'::BLOB) > 0, "
	    "max(decode(value)) FILTER (key = 'org.apache.spark.timeZone'::BLOB), "
	    "max(decode(value)) FILTER (key = 'org.apache.spark.sql.parquet.row.metadata'::BLOB AND "
	    "(contains(decode(value), '\":\"interval ') OR contains(decode(value), '\":\"udt\"'))) FROM parquet_kv_metadata(" +
	        list + ") WHERE starts_with(key::VARCHAR, 'org.apache.spark.') GROUP BY 1");
	auto session_zone = SparkConfGet(context, "spark.sql.session.timeZone");
	auto by_setting = [](const string &setting) {
		return setting == "CORRECTED" ? Rebase::CORRECTED : setting == "LEGACY" ? Rebase::LEGACY : Rebase::EXCEPTION;
	};
	// timestamps are converted in the zone of the writer (or of the session)
	auto in_zone = [](Rebase mode, const string &zone) {
		bool utc = zone == "UTC" || zone == "Etc/UTC" || zone == "GMT" || zone == "Z";
		return mode == Rebase::LEGACY && !utc ? Rebase::LEGACY_ZONE : mode;
	};
	auto default_modes = std::make_pair(in_zone(by_setting(options.datetime_rebase), session_zone),
	                                    in_zone(by_setting(options.int96_rebase), session_zone));
	unordered_map<string, std::pair<Rebase, Rebase>> modes;
	for (auto &footer : footers) {
		if (!footer[5].IsNull()) {
			auto file = footer[0].ToString();
			for (auto &group : result.groups) {
				if (std::find(group.files.begin(), group.files.end(), file) != group.files.end()) {
					IntervalColumns(group.columns, footer[5].ToString());
				}
			}
		}
		if (footer[1].IsNull()) {
			continue;
		}
		auto version = footer[1].ToString();
		bool spark2 = version < "3";
		auto zone = footer[4].IsNull() ? session_zone : footer[4].ToString();
		auto datetime = spark2 || footer[2].GetValue<bool>() ? Rebase::LEGACY : Rebase::CORRECTED;
		auto int96 = spark2 || StringUtil::StartsWith(version, "3.0.") || footer[3].GetValue<bool>() ? Rebase::LEGACY
		                                                                                         : Rebase::CORRECTED;
		modes[footer[0].ToString()] = std::make_pair(in_zone(datetime, zone), in_zone(int96, zone));
	}
	vector<ParquetGroup> groups;
	bool dates = false;
	for (auto &group : result.groups) {
		auto first = groups.size();
		for (auto &file : group.files) {
			auto known = modes.find(file);
			auto mode = known == modes.end() ? default_modes : known->second;
			auto target = first;
			while (target < groups.size() &&
			       (groups[target].datetime != mode.first || groups[target].int96 != mode.second)) {
				target++;
			}
			if (target == groups.size()) {
				ParquetGroup part;
				part.columns = group.columns;
				part.datetime = mode.first;
				part.int96 = mode.second;
				groups.push_back(std::move(part));
			}
			groups[target].files.push_back(file);
		}
		for (auto &column : group.columns) {
			for (auto i = first; i < groups.size(); i++) {
				dates = dates || (column.conversion == Conversion::DATE_VALUE && groups[i].datetime != Rebase::CORRECTED);
			}
		}
	}
	result.groups = std::move(groups);
	if (dates) {
		auto modern = MetadataQuery(
		    connection, "SELECT path_in_schema FROM parquet_metadata(" + list +
		                    ") GROUP BY 1 HAVING bool_and(coalesce(TRY_CAST(stats_min_value AS DATE) >= DATE "
		                    "'1582-10-15', stats_null_count = num_values, false))");
		for (idx_t row = 0; row < modern.size(); row++) {
			result.modern.insert(modern[row][0].ToString());
		}
	}
	return result;
}

//===----------------------------------------------------------------------===//
// The query of a scan
//===----------------------------------------------------------------------===//

string TypeSql(const LogicalType &type) {
	if (type.id() == LogicalTypeId::TIMESTAMP && type.HasAlias()) {
		return "\"system\".spark.spark_timestamp_ntz";
	}
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return TypeSql(ListType::GetChildType(type)) + "[]";
	case LogicalTypeId::MAP:
		return "MAP(" + TypeSql(MapType::KeyType(type)) + ", " + TypeSql(MapType::ValueType(type)) + ")";
	case LogicalTypeId::STRUCT: {
		vector<string> fields;
		for (auto &field : StructType::GetChildTypes(type)) {
			fields.push_back(SparkSqlIdentifier(field.first.GetIdentifierName()) + " " + TypeSql(field.second));
		}
		return "STRUCT(" + StringUtil::Join(fields, ", ") + ")";
	}
	default:
		// (the dialect's alias types: CHAR(n), VARCHAR(n), the interval ranges)
		return (type.HasAlias() ? "\"system\".spark." : "") + type.ToString();
	}
}

//! CharVarcharCodegenUtils.readSidePadding for a CHAR(n) column
string PaddedSql(const string &text, const LogicalType &type) {
	auto length = SparkCharLength(type);
	if (length <= 0) {
		return text;
	}
	return "CASE WHEN \"system\".main.length(" + text + ") < " + to_string(length) + " THEN \"system\".main.rpad(" + text +
	       ", " + to_string(length) + ", ' ') ELSE " + text + " END";
}

struct ConversionSql {
	const ParquetGroup &group;
	idx_t depth = 0;

	static string Check(const string &value, Rebase mode) {
		return mode == Rebase::CORRECTED
		           ? value
		           : "\"system\".spark.spark_file_datetime(" + value + ", " +
		                 (mode == Rebase::EXCEPTION ? "'EXCEPTION'"
		                  : mode == Rebase::LEGACY  ? "'LEGACY'"
		                                            : "'LEGACY_ZONE'") +
		                 ")";
	}

	static string Main(const string &function) {
		return "\"system\".main." + function;
	}

	//! the months or microseconds of an ANSI interval as its type
	static string IntervalValue(const string &value, const LogicalType &type) {
		int start, end;
		SparkIntervalRange(type, start, end);
		return "CAST(" + Main(end <= 1 ? "to_months" : "to_microseconds") + "(" + value + ") AS " + TypeSql(type) + ")";
	}

	[[noreturn]] static void Incompatible(const FileColumn &column, const LogicalType &type) {
		ThrowUnsupported("reading the Parquet column `" + column.name + "` of the type " + SparkTypeSQL(column.type) +
		                 " as " + SparkTypeSQL(type));
	}

	//! `value` of the file's column as Spark reads it for the type `type` (its own type, or a declared or merged one).
	//! Raises where Spark's reader fails or its result is not emulated
	string Convert(const FileColumn &column, const LogicalType &type, const string &value, bool modern = false) {
		if (column.type == type) {
			switch (column.conversion) {
			case Conversion::NONE:
				return value;
			case Conversion::CAST:
				return "CAST(" + value + " AS " + TypeSql(type) + ")";
			case Conversion::DATE_VALUE:
				return modern ? value
				              : Check(value, group.datetime == Rebase::LEGACY_ZONE ? Rebase::LEGACY : group.datetime);
			case Conversion::INSTANT:
				return "\"system\".spark.instant_wall(" + Check(value, group.datetime) + ")";
			case Conversion::INSTANT_UTC:
				return "\"system\".spark.instant_wall(" + Check(Main("timezone") + "('UTC', " + value + ")", group.int96) +
				       ")";
			case Conversion::INTERVAL:
				return IntervalValue(value, type);
			case Conversion::NESTED:
				break;
			}
		}
		if (column.type.id() != type.id() || !type.IsNested()) {
			return ConvertLeaf(column, type, value);
		}
		auto element = "e" + to_string(depth++);
		string result;
		if (type.id() == LogicalTypeId::STRUCT) {
			vector<string> fields;
			bool any = false;
			for (auto &field : StructType::GetChildTypes(type)) {
				auto name = field.first.GetIdentifierName();
				auto child = Find(column.children, name);
				any = any || child;
				fields.push_back(SparkSqlIdentifier(name) + " := " +
				                 (child ? Convert(*child, field.second,
				                                  Main("struct_extract") + "(" + value + ", " + SparkSqlString(child->name) + ")")
				                        : "CAST(NULL AS " + TypeSql(field.second) + ")"));
			}
			if (!any) {
				Incompatible(column, type);
			}
			result = Main("struct_pack") + "(" + StringUtil::Join(fields, ", ") + ")";
		} else if (type.id() == LogicalTypeId::LIST) {
			result = Main("list_transform") + "(" + value + ", lambda " + element + ": " +
			         Convert(column.children[0], ListType::GetChildType(type), element) + ")";
		} else if (type.id() == LogicalTypeId::MAP) {
			result = Main("map") + "(" + Main("list_transform") + "(" + Main("map_keys") + "(" + value + "), lambda " +
			         element + ": " + Convert(column.children[0], MapType::KeyType(type), element) + "), " +
			         Main("list_transform") + "(" + Main("map_values") + "(" + value + "), lambda " + element + ": " +
			         Convert(column.children[1], MapType::ValueType(type), element) + "))";
		} else {
			Incompatible(column, type);
		}
		return "CASE WHEN " + value + " IS NOT NULL THEN " + result + " END";
	}

	static optional_ptr<const FileColumn> Find(const vector<FileColumn> &columns, const string &name) {
		for (auto &column : columns) {
			if (StringUtil::CIEquals(column.name, name)) {
				return &column;
			}
		}
		return nullptr;
	}

	//! Whether a column gives `type` a value at all (a struct without any of the wanted fields is a missing column)
	static bool Matches(const FileColumn &column, const LogicalType &type) {
		if (column.type.id() != type.id()) {
			return true;
		}
		if (type.id() == LogicalTypeId::LIST) {
			return Matches(column.children[0], ListType::GetChildType(type));
		}
		if (type.id() != LogicalTypeId::STRUCT) {
			return true;
		}
		for (auto &field : StructType::GetChildTypes(type)) {
			auto child = Find(column.children, field.first.GetIdentifierName());
			if (child && Matches(*child, field.second)) {
				return true;
			}
		}
		return false;
	}

private:
	//! ParquetVectorUpdaterFactory: the conversions between a file's type and another requested type
	string ConvertLeaf(const FileColumn &column, const LogicalType &type, const string &value) {
		auto rank = [](const LogicalType &t) {
			return t.id() == LogicalTypeId::TINYINT    ? 1
			       : t.id() == LogicalTypeId::SMALLINT ? 2
			       : t.id() == LogicalTypeId::INTEGER  ? 3
			                                           : 0;
		};
		if (type.IsNested() || column.type.IsNested()) {
			Incompatible(column, type);
		}
		auto own = Convert(column, column.type, value);
		auto from = rank(column.type), to = rank(type);
		if (from && to) {
			if (from < to) {
				return "CAST(" + own + " AS " + type.ToString() + ")";
			}
			// the low bits of the INT32
			string half = to == 1 ? "128" : "32768", mask = to == 1 ? "255" : "65535";
			return "CAST(((CAST(" + own + " AS BIGINT) + " + half + ") & " + mask + ") - " + half + " AS " + type.ToString() +
			       ")";
		}
		if (from && type.id() == LogicalTypeId::DATE) {
			return "(DATE '1970-01-01' + CAST(" + own + " AS INTEGER))";
		}
		int start, end;
		if (type.id() == LogicalTypeId::INTERVAL && SparkIntervalRange(type, start, end)) {
			// the months (INT32) or microseconds (INT64) of an ANSI interval
			if (column.type == (end <= 1 ? LogicalType::INTEGER : LogicalType::BIGINT)) {
				return IntervalValue(own, type);
			}
			int own_start, own_end;
			if (column.conversion == Conversion::INTERVAL && SparkIntervalRange(column.type, own_start, own_end) &&
			    (own_end <= 1) == (end <= 1)) {
				return IntervalValue(value, type);
			}
		}
		if (column.type.id() == LogicalTypeId::DECIMAL && type.id() == LogicalTypeId::DECIMAL &&
		    DecimalType::GetScale(column.type) == DecimalType::GetScale(type) &&
		    DecimalType::GetWidth(column.type) < DecimalType::GetWidth(type)) {
			return "CAST(" + own + " AS " + type.ToString() + ")";
		}
		if (type.id() == LogicalTypeId::VARCHAR &&
		    (column.type.id() == LogicalTypeId::VARCHAR || column.type.id() == LogicalTypeId::BLOB)) {
			auto text = column.type.id() == LogicalTypeId::BLOB
			                ? "\"system\".spark.cast_value(" + own + ", CAST(NULL AS VARCHAR))"
			                : own;
			return PaddedSql(text, type);
		}
		if (column.type.id() == LogicalTypeId::VARCHAR && type.id() == LogicalTypeId::BLOB) {
			return Main("encode") + "(" + own + ")";
		}
		if (type == LogicalType::TIMESTAMP && IsNtzColumn(column)) {
			return "\"system\".spark.instant_wall(" + Check(Main("timezone") + "('UTC', " + value + ")", group.datetime) +
			       ")";
		}
		Incompatible(column, type);
	}

	static bool IsNtzColumn(const FileColumn &column) {
		return column.type.id() == LogicalTypeId::TIMESTAMP && column.type.HasAlias();
	}
};

//! StructType.merge (mergeSchema): the fields of `a`, then the new ones of `b`
LogicalType MergeTypes(const LogicalType &a, const LogicalType &b) {
	if (a == b) {
		return a;
	}
	if (a.id() == b.id()) {
		switch (a.id()) {
		case LogicalTypeId::STRUCT: {
			child_list_t<LogicalType> fields = StructType::GetChildTypes(a);
			for (auto &field : StructType::GetChildTypes(b)) {
				bool found = false;
				for (auto &own : fields) {
					if (StringUtil::CIEquals(own.first.GetIdentifierName(), field.first.GetIdentifierName())) {
						own.second = MergeTypes(own.second, field.second);
						found = true;
					}
				}
				if (!found) {
					fields.push_back(field);
				}
			}
			return LogicalType::STRUCT(std::move(fields));
		}
		case LogicalTypeId::LIST:
			return LogicalType::LIST(MergeTypes(ListType::GetChildType(a), ListType::GetChildType(b)));
		case LogicalTypeId::MAP:
			return LogicalType::MAP(MergeTypes(MapType::KeyType(a), MapType::KeyType(b)),
			                        MergeTypes(MapType::ValueType(a), MapType::ValueType(b)));
		case LogicalTypeId::DECIMAL:
			if (DecimalType::GetScale(a) == DecimalType::GetScale(b)) {
				return LogicalType::DECIMAL(MaxValue(DecimalType::GetWidth(a), DecimalType::GetWidth(b)),
				                            DecimalType::GetScale(a));
			}
			break;
		default:
			break;
		}
	}
	throw BinderException("[CANNOT_MERGE_SCHEMAS] Failed merging schemas: [CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE] Failed "
	                      "to merge incompatible data types \"%s\" and \"%s\".",
	                      SparkTypeSQL(a), SparkTypeSQL(b));
}

//! The data columns Spark infers: the first file's, or all files' (mergeSchema)
child_list_t<LogicalType> InferredColumns(const ParquetMetadata &metadata, const FileOptions &options) {
	auto columns = [](const ParquetGroup &group) {
		child_list_t<LogicalType> result;
		for (auto &column : group.columns) {
			result.emplace_back(Identifier(column.name), column.type);
		}
		return LogicalType::STRUCT(std::move(result));
	};
	auto result = columns(metadata.groups[0]);
	for (idx_t i = 1; options.merge && i < metadata.groups.size(); i++) {
		result = MergeTypes(result, columns(metadata.groups[i]));
	}
	return StructType::GetChildTypes(result);
}

} // namespace

bool SparkIsFileFormat(const string &format) {
	return format == "parquet" || SparkIsRecordFormat(format);
}

namespace {

string SourceName(const string &format) {
	return format == "parquet" ? "Parquet" : format == "text" ? "Text" : StringUtil::Upper(format);
}

void CheckReadable(const string &format) {
	if (!SparkIsFileFormat(format)) {
		ThrowUnsupported("reading " + format + " files");
	}
}

//! The value of a partition column: a registered partition's (`constants`), or `value`, the text of the directory's name
string PartitionSql(const string &name, const LogicalType &type, optional_ptr<const PartitionValues> constants,
                    string value, bool hive = false) {
	if (constants) {
		for (auto &item : *constants) {
			if (StringUtil::CIEquals(item.first, name)) {
				value = item.second == DEFAULT_PARTITION && !(hive && type.id() == LogicalTypeId::VARCHAR)
				            ? "CAST(NULL AS VARCHAR)" : SparkSqlString(item.second);
			}
		}
	}
	if (type.id() == LogicalTypeId::SQLNULL) {
		return "NULL";
	}
	if (type.id() != LogicalTypeId::VARCHAR) {
		return "\"system\".spark.cast_value(" + value + ", CAST(NULL AS " + TypeSql(type) + "))";
	}
	return value;
}

string TextListSql(const vector<string> &texts) {
	vector<string> items;
	for (auto &text : texts) {
		items.push_back(SparkSqlString(text));
	}
	return "[" + StringUtil::Join(items, ", ") + "]";
}

//! The rows of CSV, JSON and text files. `data`: the data source's own columns, by position
string RecordQuery(const string &format, const vector<string> &files, const vector<pair<string, string>> &options,
                   const child_list_t<LogicalType> &data, const vector<PartitionColumn> &partitions,
                   optional_ptr<const PartitionValues> constants, const child_list_t<LogicalType> &schema) {
	vector<string> names, types, raw, select;
	for (idx_t i = 0; i < data.size(); i++) {
		names.push_back(data[i].first.GetIdentifierName());
		// (CHAR and VARCHAR columns are read as strings)
		auto &type = data[i].second;
		types.push_back("c" + to_string(i) + " " + (type.id() == LogicalTypeId::VARCHAR ? "VARCHAR" : TypeSql(type)));
	}
	for (auto &partition : partitions) {
		raw.push_back(partition.name);
	}
	for (auto &wanted : schema) {
		auto name = wanted.first.GetIdentifierName();
		string value;
		for (idx_t i = 0; i < partitions.size(); i++) {
			if (StringUtil::CIEquals(partitions[i].name, name)) {
				value = PartitionSql(name, wanted.second, constants, "__spark_files.p" + to_string(i),
				                     SparkIsHiveText(format));
			}
		}
		for (idx_t i = 0; value.empty() && i < data.size(); i++) {
			if (names[i] == name) {
				value = "__spark_files.c" + to_string(i);
				auto length = MaxValue(SparkCharLength(data[i].second), SparkVarcharLength(data[i].second));
				if (SparkIsHiveText(format) && length > 0) {
					// (Hive cuts the text at the declared length)
					value = "\"system\".main.substring(" + value + ", 1, " + to_string(length) + ")";
				}
				if (data[i].second.id() == LogicalTypeId::VARCHAR) {
					value = PaddedSql(value, data[i].second);
				} else if (data[i].second.id() == LogicalTypeId::TIMESTAMP_TZ) {
					value = "\"system\".spark.instant_wall(" + value + ")";
				}
			}
		}
		select.push_back(value + " AS " + SparkSqlIdentifier(name));
	}
	if (select.empty()) {
		ThrowUnsupported("files without columns");
	}
	return "SELECT " + StringUtil::Join(select, ", ") + " FROM \"system\".spark.spark_read_records(" +
	       SparkSqlString(format) + ", " + TextListSql(files) + ", " + SparkSqlString(SparkMetaPairsJson(options)) + ", " +
	       TextListSql(names) + ", " +
	       (types.empty() ? string("NULL") : "CAST(NULL AS STRUCT(" + StringUtil::Join(types, ", ") + "))") + ", " +
	       TextListSql(raw) + ") AS __spark_files";
}

//! A declared schema's own columns: those that are no partition columns
child_list_t<LogicalType> DataColumns(const child_list_t<LogicalType> &schema, const vector<PartitionColumn> &partitions) {
	child_list_t<LogicalType> result;
	for (auto &column : schema) {
		bool partition = false;
		for (auto &item : partitions) {
			partition = partition || StringUtil::CIEquals(column.first.GetIdentifierName(), item.name);
		}
		if (!partition) {
			result.push_back(column);
		}
	}
	return result;
}

//! The rows of a listing as `schema` (which names every partition column): one SELECT for each schema of the files.
//! `constants`: a registered partition's values, else the partition columns come from the directories' names
void ScanQueries(const ParquetMetadata &metadata, const vector<string> &files, const vector<PartitionColumn> &partitions,
                 optional_ptr<const PartitionValues> constants, const child_list_t<LogicalType> &schema,
                 vector<string> &queries) {
	unordered_set<string> wanted_files(files.begin(), files.end());
	bool hive = !partitions.empty() && !constants;
	for (auto &group : metadata.groups) {
		vector<string> group_files;
		for (auto &file : group.files) {
			if (wanted_files.count(file)) {
				group_files.push_back(file);
			}
		}
		if (group_files.empty()) {
			continue;
		}
		ConversionSql conversion {group};
		vector<string> select;
		for (auto &wanted : schema) {
			auto name = wanted.first.GetIdentifierName();
			auto &type = wanted.second;
			string value;
			for (auto &partition : partitions) {
				if (!StringUtil::CIEquals(partition.name, name)) {
					continue;
				}
				value = PartitionSql(name, type, constants, "__spark_files." + SparkSqlIdentifier(partition.name));
			}
			if (value.empty()) {
				auto column = ConversionSql::Find(group.columns, name);
				if (column && ConversionSql::Matches(*column, type)) {
					value = conversion.Convert(*column, type, "__spark_files." + SparkSqlIdentifier(column->name),
					                           metadata.modern.count(column->name) > 0);
				} else {
					value = "CAST(NULL AS " + TypeSql(type) + ")";
				}
			}
			select.push_back(value + " AS " + SparkSqlIdentifier(name));
		}
		if (select.empty()) {
			ThrowUnsupported("files without columns");
		}
		queries.push_back("SELECT " + StringUtil::Join(select, ", ") + " FROM \"system\".main.read_parquet(" +
		                  FileListSql(group_files) +
		                  (hive ? ", hive_partitioning = true, hive_types_autocast = false"
		                        : ", hive_partitioning = false") +
		                  ") AS __spark_files");
	}
}

//! The inferred schema with the partition columns: a partition column that the files hold too stays at its position with
//! the directories' type, the others follow the data columns
child_list_t<LogicalType> WithPartitions(child_list_t<LogicalType> schema, const vector<PartitionColumn> &partitions) {
	for (auto &partition : partitions) {
		bool found = false;
		for (auto &column : schema) {
			if (StringUtil::CIEquals(column.first.GetIdentifierName(), partition.name)) {
				column.second = partition.type;
				found = true;
			}
		}
		if (!found) {
			schema.emplace_back(Identifier(partition.name), partition.type);
		}
	}
	return schema;
}

//! A declared schema over partition directories: the partition columns follow the data columns (with their declared types)
child_list_t<LogicalType> DeclaredWithPartitions(const child_list_t<LogicalType> &schema,
                                                 const vector<PartitionColumn> &partitions) {
	child_list_t<LogicalType> data, last;
	for (auto &partition : partitions) {
		last.emplace_back(Identifier(partition.name), partition.type);
	}
	for (auto &column : schema) {
		bool partition = false;
		for (idx_t i = 0; i < partitions.size(); i++) {
			if (StringUtil::CIEquals(column.first.GetIdentifierName(), partitions[i].name)) {
				last[i] = column;
				partition = true;
			}
		}
		if (!partition) {
			data.push_back(column);
		}
	}
	data.insert(data.end(), last.begin(), last.end());
	return data;
}

string EmptyScan(const child_list_t<LogicalType> &schema) {
	vector<string> select;
	for (auto &column : schema) {
		select.push_back("CAST(NULL AS " + TypeSql(column.second) + ") AS " +
		                 SparkSqlIdentifier(column.first.GetIdentifierName()));
	}
	return "SELECT " + StringUtil::Join(select, ", ") + " WHERE false";
}

} // namespace

bool SparkFilePartitionValue(const string &file, const string &column, string &value) {
	auto end = file.rfind('/');
	while (end != string::npos && end > 0) {
		auto start = file.rfind('/', end - 1);
		auto name = file.substr(start == string::npos ? 0 : start + 1, end - (start == string::npos ? 0 : start + 1));
		auto equals = name.find('=');
		if (equals != string::npos && StringUtil::CIEquals(UnescapePathName(name.substr(0, equals)), column)) {
			value = UnescapePathName(name.substr(equals + 1));
			return value != DEFAULT_PARTITION;
		}
		end = start;
	}
	return false;
}

string SparkFileScanSql(ClientContext &context, const string &format, const string &path,
                        const vector<pair<string, string>> &option_list,
                        optional_ptr<const child_list_t<LogicalType>> declared) {
	CheckReadable(format);
	FileOptions options(context, option_list);
	auto listing = ListFiles(context, path, options, true);
	if (listing.files.empty()) {
		if (!declared) {
			ThrowNoSchema(SourceName(format));
		}
		return EmptyScan(DeclaredWithPartitions(*declared, listing.partitions));
	}
	if (SparkIsRecordFormat(format)) {
		if (declared) {
			auto data = DataColumns(*declared, listing.partitions);
			SparkCheckRecordTypes(format, data);
			return RecordQuery(format, listing.files, option_list, data, listing.partitions, nullptr,
			                   DeclaredWithPartitions(*declared, listing.partitions));
		}
		auto data = SparkRecordSchema(context, format, listing.files, option_list);
		auto raw = data;
		if (format == "binaryfile") {
			raw[1].second = LogicalType::TIMESTAMP_TZ;
		}
		return RecordQuery(format, listing.files, option_list, raw, listing.partitions, nullptr,
		                   WithPartitions(data, listing.partitions));
	}
	auto metadata = ReadParquetMetadata(context, listing.files, options);
	auto schema = declared ? DeclaredWithPartitions(*declared, listing.partitions)
	                       : WithPartitions(InferredColumns(metadata, options), listing.partitions);
	vector<string> queries;
	ScanQueries(metadata, listing.files, listing.partitions, nullptr, schema, queries);
	return StringUtil::Join(queries, " UNION ALL ");
}

void SparkFileSchema(ClientContext &context, const string &format, const string &path,
                     const vector<pair<string, string>> &option_list, child_list_t<LogicalType> &columns,
                     vector<string> &partition_columns) {
	if (path.empty()) {
		if (format != "text") {
			ThrowNoSchema(SourceName(format));
		}
		columns.emplace_back(Identifier("value"), LogicalType::VARCHAR);
		return;
	}
	CheckReadable(format);
	FileOptions options(context, option_list);
	auto listing = ListFiles(context, path, options, false);
	if (listing.files.empty() && format != "text") {
		ThrowNoSchema(SourceName(format));
	}
	if (SparkIsRecordFormat(format)) {
		columns = SparkRecordSchema(context, format, listing.files, option_list);
	} else {
		columns = InferredColumns(ReadParquetMetadata(context, listing.files, options), options);
	}
	for (auto &partition : listing.partitions) {
		if (partition.type.id() == LogicalTypeId::SQLNULL) {
			ThrowUnsupported("a table whose partition column `" + partition.name + "` has no value");
		}
		for (auto &column : columns) {
			if (StringUtil::CIEquals(column.first.GetIdentifierName(), partition.name)) {
				ThrowUnsupported("a table whose files hold the partition column `" + partition.name + "`");
			}
		}
		partition_columns.push_back(partition.name);
	}
	columns = WithPartitions(std::move(columns), listing.partitions);
}

string SparkFilesSql(ClientContext &context, const string &format, vector<string> files,
                     const vector<pair<string, string>> &option_list, const child_list_t<LogicalType> &schema) {
	CheckReadable(format);
	if (files.empty()) {
		return EmptyScan(schema);
	}
	if (SparkIsRecordFormat(format)) {
		return RecordQuery(format, files, option_list, schema, {}, nullptr, schema);
	}
	FileOptions options(context, option_list);
	RemoveEmptyFiles(context, files);
	if (files.empty()) {
		return EmptyScan(schema);
	}
	vector<string> queries;
	ScanQueries(ReadParquetMetadata(context, files, options), files, {}, nullptr, schema, queries);
	return StringUtil::Join(queries, " UNION ALL ");
}

string SparkFileTableSql(ClientContext &context, const string &format, const string &path,
                         const vector<pair<string, string>> &option_list, const child_list_t<LogicalType> &schema,
                         const vector<string> &partition_columns, const vector<SparkFilePartition> &registered) {
	CheckReadable(format);
	FileOptions options(context, option_list);
	vector<string> queries;
	if (partition_columns.empty()) {
		auto listing = ListFiles(context, path, options, false);
		if (!listing.partitions.empty()) {
			auto read = DeclaredWithPartitions(schema, listing.partitions);
			bool same = read.size() == schema.size();
			for (idx_t i = 0; same && i < read.size(); i++) {
				same = read[i].first == schema[i].first;
			}
			if (!same) {
				ThrowUnsupported("a table without PARTITIONED BY over partition directories (" +
				                 listing.partitions[0].name + "=...) whose last columns are not the partition columns");
			}
		}
		if (listing.files.empty()) {
			return EmptyScan(schema);
		}
		if (SparkIsRecordFormat(format)) {
			return RecordQuery(format, listing.files, option_list, DataColumns(schema, listing.partitions),
			                   listing.partitions, nullptr, schema);
		}
		RemoveEmptyFiles(context, listing.files);
		if (listing.files.empty()) {
			return EmptyScan(schema);
		}
		auto metadata = ReadParquetMetadata(context, listing.files, options);
		ScanQueries(metadata, listing.files, listing.partitions, nullptr, schema, queries);
		return StringUtil::Join(queries, " UNION ALL ");
	}
	// the files directly in each registered partition's directory
	struct Group {
		vector<string> files;
		PartitionValues values;
	};
	auto &fs = FileSystem::GetFileSystem(context);
	map<string, string> directories;
	for (auto &item : SparkPartitionDirectories(context, path, partition_columns)) {
		directories[SparkMetaPairsJson(item.values)] = item.location;
	}
	vector<Group> groups;
	vector<string> all;
	for (auto &partition : registered) {
		auto location = partition.location;
		if (location.empty()) {
			auto entry = directories.find(SparkMetaPairsJson(partition.values));
			if (entry == directories.end()) {
				continue;
			}
			location = entry->second;
		} else {
			location = LocalPath(location);
		}
		Group group;
		if (fs.DirectoryExists(location)) {
			fs.ListFiles(location, [&](const string &name, bool is_directory) {
				if (!is_directory && !IsHidden(name)) {
					group.files.push_back(ChildPath(location, name));
				}
			});
		}
		if (group.files.empty()) {
			continue;
		}
		FinishFiles(group.files, options);
		group.values = partition.values;
		all.insert(all.end(), group.files.begin(), group.files.end());
		groups.push_back(std::move(group));
	}
	if (groups.empty()) {
		return EmptyScan(schema);
	}
	std::sort(all.begin(), all.end());
	all.erase(std::unique(all.begin(), all.end()), all.end());
	if (all.empty()) {
		return EmptyScan(schema);
	}
	vector<PartitionColumn> partitions;
	for (auto &column : partition_columns) {
		partitions.push_back({column, LogicalType::VARCHAR});
	}
	if (SparkIsRecordFormat(format)) {
		for (auto &group : groups) {
			queries.push_back(RecordQuery(format, group.files, option_list, DataColumns(schema, partitions), partitions,
			                              &group.values, schema));
		}
		return StringUtil::Join(queries, " UNION ALL ");
	}
	all.clear();
	for (auto &group : groups) {
		RemoveEmptyFiles(context, group.files);
		all.insert(all.end(), group.files.begin(), group.files.end());
	}
	if (all.empty()) {
		return EmptyScan(schema);
	}
	auto metadata = ReadParquetMetadata(context, all, options);
	for (auto &group : groups) {
		ScanQueries(metadata, group.files, partitions, &group.values, schema, queries);
	}
	return StringUtil::Join(queries, " UNION ALL ");
}

vector<SparkFilePartition> SparkPartitionDirectories(ClientContext &context, const string &path,
                                                     const vector<string> &partition_columns) {
	auto &fs = FileSystem::GetFileSystem(context);
	auto root = LocalPath(path);
	vector<SparkFilePartition> result;
	// RepairTableCommand.scanPartitions: exactly the table's columns, in order (other directories are skipped)
	std::function<void(const string &, PartitionValues &)> scan = [&](const string &directory, PartitionValues &values) {
		if (values.size() == partition_columns.size()) {
			result.push_back({values, directory});
			return;
		}
		vector<string> names;
		if (fs.DirectoryExists(directory)) {
			fs.ListFiles(directory, [&](const string &name, bool is_directory) {
				if (is_directory && !IsHidden(name)) {
					names.push_back(name);
				}
			});
		}
		std::sort(names.begin(), names.end());
		for (auto &name : names) {
			auto equals = name.find('=');
			auto &column = partition_columns[values.size()];
			if (equals == string::npos || equals + 1 == name.size() ||
			    !StringUtil::CIEquals(UnescapePathName(name.substr(0, equals)), column)) {
				continue;
			}
			values.emplace_back(StringUtil::Lower(column), UnescapePathName(name.substr(equals + 1)));
			scan(ChildPath(directory, name), values);
			values.pop_back();
		}
	};
	PartitionValues values;
	scan(root, values);
	return result;
}

//! ExternalCatalogUtils.escapePathName
string SparkEscapePathName(const string &text) {
	string result;
	for (auto c : text) {
		auto byte = static_cast<unsigned char>(c);
		if (byte < 0x20 || byte == 0x7F || strchr("\"#%'*/:=?\\{[]^", c)) {
			result += StringUtil::Format("%%%02X", int(byte));
		} else {
			result += c;
		}
	}
	return result;
}

string SparkUnescapePathName(const string &text) {
	return UnescapePathName(text);
}

string SparkLocalPath(const string &text) {
	return LocalPath(text);
}

unique_ptr<TableRef> SparkQueryRef(const string &sql) {
	Parser parser(ParserOptions::Builtin());
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw InternalException("spark files: unexpected query %s", sql);
	}
	return make_uniq<SubqueryRef>(unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0])));
}

namespace {

//! SELECT ... FROM format.`path` (ResolveSQLOnFile): a two-part name that is no table, whose first part is a file format
unique_ptr<TableRef> DirectQuery(ClientContext &context, ReplacementScanInput &input,
                                 optional_ptr<ReplacementScanData>) {
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	if (!dialect.has_value() || (*dialect != "spark" && *dialect != "spark_strict")) {
		return nullptr;
	}
	auto format = StringUtil::Lower(input.schema_name);
	static const unordered_set<string> FILES = {"parquet", "orc", "csv", "json", "text", "binaryfile", "avro"};
	static const unordered_set<string> OTHERS = {"hive", "jdbc", "rate", "socket", "console", "noop"};
	bool files = FILES.count(format) > 0;
	if ((!files && !OTHERS.count(format)) || !input.catalog_name.empty() ||
	    !SparkConfBool(context, "spark.sql.runSQLOnFiles")) {
		return nullptr;
	}
	if (!files || input.table_name.empty() || input.table_name == "__spark_empty_name") {
		throw BinderException("[UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY] Unsupported data source type for direct query on "
		                      "files: %s",
		                      input.schema_name);
	}
	unique_ptr<TableRef> result;
	try {
		result = SparkQueryRef(SparkFileScanSql(context, format, input.table_name, {}, nullptr));
	} catch (std::exception &e) {
		// ResolveSQLOnFile: a failure of the job that reads the schema says no more than this
		ErrorData error(e);
		if (error.Type() != ExceptionType::INVALID_INPUT && !StringUtil::Contains(error.RawMessage(), "_LEGACY_ERROR_TEMP_1174")) {
			throw;
		}
		throw BinderException("[UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY] Unsupported data source type for direct query on "
		                      "files: %s (%s)",
		                      input.schema_name, error.RawMessage());
	}
	// (the path is no qualifier of the columns)
	result->alias = Identifier("__spark_direct_query");
	return result;
}

//! spark_file_scan(format, path, NULL::STRUCT(columns)): the files of a view or table with a declared schema
unique_ptr<TableRef> FileScanBind(ClientContext &context, TableFunctionBindInput &input) {
	auto &type = input.inputs[2].type();
	bool declared = type.id() == LogicalTypeId::STRUCT;
	return SparkQueryRef(SparkFileScanSql(context, StringUtil::Lower(input.inputs[0].GetValue<string>()),
	                                      input.inputs[1].GetValue<string>(),
	                                      SparkMetaPairs(input.inputs[3].GetValue<string>()),
	                                      declared ? &StructType::GetChildTypes(type) : nullptr));
}

//! RebaseDateTime.rebaseJulianToGregorianDays: the date with the same year, month and day in the proleptic Gregorian
//! calendar as a day before 1582-10-15 of the hybrid calendar (February 29 of a year that has none there: March 1)
int64_t RebaseJulianDays(int64_t days) {
	int64_t c = days + 2440588 + 32082; // Julian day number from the epoch day, then the Julian calendar's date
	int64_t d = (4 * c + 3) >= 0 ? (4 * c + 3) / 1461 : -((-(4 * c + 3) + 1460) / 1461);
	int64_t e = c - (d >= 0 ? 1461 * d / 4 : -((-1461 * d + 3) / 4));
	int64_t m = (5 * e + 2) / 153;
	auto day = e - (153 * m + 2) / 5 + 1;
	auto month = m + 3 - 12 * (m / 10);
	auto year = d - 4800 + m / 10;
	return Date::EpochDays(Date::FromDate(NumericCast<int32_t>(year), NumericCast<int32_t>(month), 1)) + day - 1;
}

//! spark_file_datetime(value, mode): a DATE before 1582-10-15 or an instant before 1900-01-01T00:00:00Z of a file whose
//! calendar is not known (EXCEPTION: Spark's error) or is the one of Spark 2 (LEGACY: converted; LEGACY_ZONE: a
//! timestamp that Spark converts in a zone other than UTC)
template <class T>
void FileDatetime(DataChunk &args, ExpressionState &, Vector &result) {
	constexpr int64_t LIMIT = std::is_same<T, date_t>::value ? -141427 : -2208988800000000LL;
	auto mode = args.data[1].GetValue(0).ToString();
	bool legacy = mode == "LEGACY", legacy_zone = mode == "LEGACY_ZONE";
	constexpr int64_t DAY = std::is_same<T, date_t>::value ? 1 : Interval::MICROS_PER_DAY;
	constexpr int64_t SWITCH = -141427 * DAY;
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [&](T value) {
		if (reinterpret_cast<const typename std::conditional<std::is_same<T, date_t>::value, int32_t, int64_t>::type &>(
		        value) < LIMIT) {
			if (legacy) {
				auto number = static_cast<int64_t>(
				    reinterpret_cast<const typename std::conditional<std::is_same<T, date_t>::value, int32_t, int64_t>::type &>(
				        value));
				if (number >= SWITCH) {
					return value;
				}
				auto days = number / DAY - (number % DAY < 0 ? 1 : 0);
				return T(static_cast<typename std::conditional<std::is_same<T, date_t>::value, int32_t, int64_t>::type>(
				    RebaseJulianDays(days) * DAY + (number - days * DAY)));
			}
			if (legacy_zone) {
				throw InvalidInputException("[UNSUPPORTED_FEATURE] The feature is not supported: timestamps before "
				                            "1900-01-01T00:00:00Z in the calendar of Spark 2 and a time zone other than UTC.");
			}
			throw InvalidInputException(
			    "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.READ_ANCIENT_DATETIME] You may get a different result due to the "
			    "upgrading to Spark >= 3.0: reading dates before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z "
			    "from Parquet files can be ambiguous, as the files may be written by Spark 2.x or legacy versions of "
			    "Hive, which uses a legacy hybrid calendar that is different from Spark 3.0+'s Proleptic Gregorian "
			    "calendar.");
		}
		return value;
	});
}

} // namespace

namespace {

//===----------------------------------------------------------------------===//
// input_file_name(): the scan's file name, carried up to the operator that reads it
//===----------------------------------------------------------------------===//

bool IsFileScan(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto name = op.Cast<LogicalGet>().function.GetName().GetIdentifierName();
	return StringUtil::CIEquals(name, "read_parquet") || StringUtil::CIEquals(name, "spark_read_records");
}

bool ReadsFiles(const LogicalOperator &op) {
	if (IsFileScan(op)) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsFiles(*child)) {
			return true;
		}
	}
	return false;
}

//! A relation of one row that reads nothing (the wrapper of a view's query)
bool IsOneRow(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		return IsOneRow(*op.children[0]);
	}
	return op.type == LogicalOperatorType::LOGICAL_DUMMY_SCAN;
}

//! The file name as an output of `op`, or nothing where its rows are not those of one scan
bool ExposeFileName(LogicalOperator &op, ColumnBinding &binding) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		if (!IsFileScan(op)) {
			return false;
		}
		auto &get = op.Cast<LogicalGet>();
		if (!get.projection_ids.empty()) {
			return false;
		}
		binding = ColumnBinding(get.table_index, get.AddColumnId(MultiFileReader::COLUMN_IDENTIFIER_FILENAME));
		return true;
	}
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_ORDER_BY: {
		auto &map = op.type == LogicalOperatorType::LOGICAL_FILTER ? op.Cast<LogicalFilter>().projection_map
		                                                           : op.Cast<LogicalOrder>().projection_map;
		return map.empty() && ExposeFileName(*op.children[0], binding);
	}
	case LogicalOperatorType::LOGICAL_LIMIT:
		return ExposeFileName(*op.children[0], binding);
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		return IsOneRow(*op.children[0])   ? ExposeFileName(*op.children[1], binding)
		       : IsOneRow(*op.children[1]) ? ExposeFileName(*op.children[0], binding)
		                                   : false;
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		ColumnBinding child;
		if (!ExposeFileName(*op.children[0], child)) {
			return false;
		}
		auto &projection = op.Cast<LogicalProjection>();
		binding = ColumnBinding(projection.table_index, ProjectionIndex(op.expressions.size()));
		op.expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::VARCHAR, child));
		return true;
	}
	case LogicalOperatorType::LOGICAL_UNION: {
		auto &setop = op.Cast<LogicalSetOperation>();
		if (!setop.setop_all) {
			return false;
		}
		for (auto &child : op.children) {
			ColumnBinding column;
			// (the name is the last column of every side)
			if (child->type != LogicalOperatorType::LOGICAL_PROJECTION && child->type != LogicalOperatorType::LOGICAL_UNION) {
				return false;
			}
			if (!ExposeFileName(*child, column) || column.column_index != ProjectionIndex(setop.column_count)) {
				return false;
			}
		}
		binding = ColumnBinding(setop.table_index, ProjectionIndex(setop.column_count++));
		return true;
	}
	default:
		return false;
	}
}

//! input_file_name() is spark_nondeterministic_value('') and its block functions the same of -1::BIGINT
bool IsInputFileCall(const Expression &expr, bool &name) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	if (function.Function().GetName().GetIdentifierName() != "spark_nondeterministic_value" ||
	    function.GetChildren().size() != 1) {
		return false;
	}
	const Expression *value = function.GetChildren()[0].get();
	if (BoundCastExpression::IsCast(*value)) {
		value = &BoundCastExpression::Child(value->Cast<BoundFunctionExpression>());
	}
	if (value->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &constant = value->Cast<BoundConstantExpression>().GetValue();
	name = constant.type().id() == LogicalTypeId::VARCHAR && !constant.IsNull() && constant.ToString().empty();
	return name || (function.GetReturnType().id() == LogicalTypeId::BIGINT && !constant.IsNull() &&
	                constant.ToString() == "-1");
}

//! SparkPath.urlEncoded of a local path: java.net.URI's quoting of the characters a path cannot hold
void FileUri(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		static const char *HEX = "0123456789ABCDEF";
		string text = input.GetString();
		string uri = StringUtil::StartsWith(text, "/") ? "file://" : "";
		for (auto c : text) {
			auto byte = static_cast<unsigned char>(c);
			if (byte <= 0x20 || byte == 0x7F || strchr("\"#%<>?[\\]^`{|}", c)) {
				uri += '%';
				uri += HEX[byte >> 4];
				uri += HEX[byte & 15];
			} else {
				uri += c;
			}
		}
		return StringVector::AddString(result, uri);
	});
}

void NoInputFile(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(args.data[0]);
}

//! spark_file_text(value): the VARCHAR value as the CHAR / VARCHAR type of its column, without the length check of a write
void FileText(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reinterpret(args.data[0]);
}

} // namespace

unique_ptr<Expression> SparkFileText(unique_ptr<Expression> value, const LogicalType &type) {
	ScalarFunction function(Identifier("spark_file_text"), {LogicalType::VARCHAR}, type, FileText);
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(value));
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(std::move(function)), std::move(arguments), nullptr);
}

void SparkResolveInputFileName(ClientContext &context, LogicalOperator &op) {
	bool exposed = false;
	ColumnBinding binding;
	std::function<void(unique_ptr<Expression> &)> replace = [&](unique_ptr<Expression> &expr) {
		bool name = false;
		if (!IsInputFileCall(*expr, name)) {
			ExpressionIterator::EnumerateChildren(*expr, replace);
			return;
		}
		bool reads = false;
		for (auto &child : op.children) {
			reads = reads || ReadsFiles(*child);
		}
		if (!reads) {
			// no file: the empty string, -1 (now foldable)
			auto &call = expr->Cast<BoundFunctionExpression>();
			auto type = call.GetReturnType();
			ScalarFunction function(Identifier("spark_nondeterministic_value"), {type}, type, NoInputFile);
			auto value = make_uniq<BoundFunctionExpression>(BoundScalarFunction(std::move(function)),
			                                                std::move(call.GetChildrenMutable()), nullptr);
			value->SetAlias(expr->GetAlias());
			expr = std::move(value);
			return;
		}
		if (!name) {
			ThrowUnsupported("input_file_block_start() and input_file_block_length() of files");
		}
		if (!exposed && (op.children.size() != 1 || !ExposeFileName(*op.children[0], binding))) {
			ThrowUnsupported("input_file_name() above a join or an aggregate of files");
		}
		exposed = true;
		auto alias = expr->GetAlias();
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::VARCHAR, binding));
		FunctionBinder binder(context);
		ErrorData error;
		auto uri = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("spark_file_uri"), std::move(arguments), error);
		if (!uri) {
			error.Throw();
		}
		uri->SetAlias(alias);
		expr = std::move(uri);
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { replace(*expr); });
	for (auto &child : op.children) {
		SparkResolveInputFileName(context, *child);
	}
}

void SparkEnableFileQueries(ClientContext &context) {
	auto &scans = ClientConfig::GetConfig(context).replacement_scans;
	for (auto &scan : scans) {
		if (scan->function == DirectQuery) {
			return;
		}
	}
	scans.insert(scans.begin(), make_shared_ptr<ReplacementScan>(DirectQuery));
}

void RegisterSparkFiles(ExtensionLoader &loader) {
	FunctionSignature signature;
	signature.AddPositionalOnly("format", LogicalType::VARCHAR);
	signature.AddPositionalOnly("path", LogicalType::VARCHAR);
	signature.AddPositionalOnly("schema", LogicalType::ANY);
	signature.AddPositionalOnly("options", LogicalType::VARCHAR);
	TableFunction scan("spark_file_scan", signature, nullptr, nullptr);
	scan.bind_replace = FileScanBind;
	loader.RegisterFunction(scan);

	loader.RegisterFunction(ScalarFunction(Identifier("spark_file_text"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, FileText));
	loader.RegisterFunction(ScalarFunction(Identifier("spark_file_uri"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, FileUri));

	ScalarFunctionSet datetime(Identifier("spark_file_datetime"));
	ScalarFunction dates({LogicalType::DATE, LogicalType::VARCHAR}, LogicalType::DATE, FileDatetime<date_t>);
	dates.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	datetime.AddFunction(dates);
	ScalarFunction instants({LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR}, LogicalType::TIMESTAMP_TZ,
	                        FileDatetime<timestamp_t>);
	instants.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
	datetime.AddFunction(instants);
	loader.RegisterFunction(datetime);
}

} // namespace duckdb
