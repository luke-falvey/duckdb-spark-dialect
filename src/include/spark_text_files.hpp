//===----------------------------------------------------------------------===//
// Spark's readers of CSV, JSON, text and binary files (spark_text_files.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"

namespace duckdb {

class ExtensionLoader;

//! Whether `format` is one of csv, json, text and binaryfile
bool SparkIsRecordFormat(const string &format);
//! The data columns that Spark infers from files (sorted by path)
child_list_t<LogicalType> SparkRecordSchema(ClientContext &context, const string &format, const vector<string> &files,
                                            const vector<pair<string, string>> &options);
//! Raises for a column type that the format does not have (FileFormat.supportDataType)
void SparkCheckRecordTypes(const string &format, const child_list_t<LogicalType> &schema);
//! k=v of a file's directories, unescaped (spark_files.cpp)
bool SparkFilePartitionValue(const string &file, const string &column, string &value);
//! The files a bound spark_read_records scan reads
const vector<string> &SparkRecordScanFiles(const FunctionData &data);
void RegisterSparkTextFiles(ExtensionLoader &loader);

} // namespace duckdb
