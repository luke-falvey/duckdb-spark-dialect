//===----------------------------------------------------------------------===//
// Writing files as Spark's FileFormatWriter does (spark_write.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"

namespace duckdb {

class Binder;
class ExtensionLoader;
class LogicalOperator;

//! INSERT INTO a table over files, CREATE TABLE ... LOCATION ... AS SELECT: the bound plan writes the files (after the
//! store assignment, the last of the dialect's rewrites that look at an INSERT)
void SparkWriteFilesPlan(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> &plan);
//! INSERT OVERWRITE of a table over files: spark_file_overwrite(spec) in the DELETE the tokenizer writes marks
//! it (true); spark_overwrite_probe(spec) in the INSERT it binds first is false. The marks (aliases of the constants):
static constexpr const char *SPARK_OVERWRITE_MARK = "__spark_file_overwrite:";
static constexpr const char *SPARK_OVERWRITE_PROBE = "__spark_overwrite_probe:";
//! LOAD DATA: spark_load_mark(<JSON pairs: copy or move, file>) in its INSERT is true
static constexpr const char *SPARK_LOAD_MARK = "__spark_load:";
//! Raises where Hive refuses an INSERT with dynamic partitions
void SparkCheckHivePartitions(ClientContext &context, const InsertionOrderPreservingMap<string> &tags,
                              const vector<pair<string, string>> &static_values);
//! The text after a mark in the plan's expressions; false: not there
bool SparkFindMark(LogicalOperator &plan, const string &mark, string &text);
//! The query the DELETE becomes: the next INSERT INTO the table in this statement replaces its files
string SparkBeginOverwriteSql(const string &table_id, const string &spec, bool dynamic);
//! Whether an INSERT OVERWRITE with these static partition values replaces only the partitions it writes
//! (spark.sql.sources.partitionOverwriteMode)
bool SparkDynamicOverwrite(ClientContext &context, const CatalogEntry &table, const string &spec);
//! Raises UNSUPPORTED_OVERWRITE where the plan reads files below `path`. `table`: its name, empty for a directory
//! INSERT ... PARTITION (k = v): the static partition columns with their values as text (spark_catalog.cpp)
vector<pair<string, string>> SparkStaticPartitionValues(const LogicalOperator &plan);
void SparkCheckOverwrite(LogicalOperator &plan, const string &path, const string &table);
//! Raises for a column type that the data source cannot write
void SparkCheckWriteTypes(const string &format, const child_list_t<LogicalType> &schema);
void RegisterSparkWrite(ExtensionLoader &loader);

} // namespace duckdb
