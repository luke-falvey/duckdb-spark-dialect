//===----------------------------------------------------------------------===//
// Relations over files (spark_files.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"
#include "duckdb/parser/tableref.hpp"

namespace duckdb {

class ExtensionLoader;
class Expression;
class LogicalOperator;

//! Whether the files of the data source `format` (lower case) can be read
bool SparkIsFileFormat(const string &format);
//! The query (DuckDB SQL) that reads the files of `path` as Spark's data source `format` (lower case) does. `schema`:
//! the declared columns (a view or table), else the schema is inferred. Throws Spark's errors (PATH_NOT_FOUND, ...)
string SparkFileScanSql(ClientContext &context, const string &format, const string &path,
                        const vector<pair<string, string>> &options,
                        optional_ptr<const child_list_t<LogicalType>> schema);
//! A partition of a table: its values by (lower-case) column, and its directory (empty: below the table's location)
struct SparkFilePartition {
	vector<pair<string, string>> values;
	string location;
};
//! The query that reads a table with a LOCATION: the files of its registered partitions, or of the location itself
string SparkFileTableSql(ClientContext &context, const string &format, const string &path,
                         const vector<pair<string, string>> &options, const child_list_t<LogicalType> &schema,
                         const vector<string> &partition_columns, const vector<SparkFilePartition> &registered);
//! The rows of these files as `schema` (LOAD DATA)
string SparkFilesSql(ClientContext &context, const string &format, vector<string> files,
                     const vector<pair<string, string>> &options, const child_list_t<LogicalType> &schema);
//! The partition directories below a table's location (MSCK REPAIR TABLE)
vector<SparkFilePartition> SparkPartitionDirectories(ClientContext &context, const string &path,
                                                     const vector<string> &partition_columns);
//! The columns (partition columns last) that Spark infers from the files of `path`
//! (Without a path: Spark's fixed schema of the format, else UNABLE_TO_INFER_SCHEMA)
void SparkFileSchema(ClientContext &context, const string &format, const string &path,
                     const vector<pair<string, string>> &options, child_list_t<LogicalType> &columns,
                     vector<string> &partition_columns);
//! A query as a FROM subquery
unique_ptr<TableRef> SparkQueryRef(const string &sql);
//! A path or file: URI as an absolute local path without empty, `.` and `..` components
string SparkLocalPath(const string &text);
//! A partition value in a directory's name (`/` is %2F), and back
string SparkEscapePathName(const string &text);
string SparkUnescapePathName(const string &text);
//! SELECT ... FROM parquet.`/path`: the connection's replacement scan (called for every statement of a Spark dialect)
void SparkEnableFileQueries(ClientContext &context);
//! A text column of a file as the CHAR / VARCHAR type a table declares for it (no length check: Spark checks writes only)
unique_ptr<Expression> SparkFileText(unique_ptr<Expression> value, const LogicalType &type);
//! input_file_name() over a scan of files: the name of the row's file
void SparkResolveInputFileName(ClientContext &context, LogicalOperator &plan);
void RegisterSparkFiles(ExtensionLoader &loader);

} // namespace duckdb
