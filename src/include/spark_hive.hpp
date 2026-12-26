//===----------------------------------------------------------------------===//
// Hive tables: storage formats, and the text formats of LazySimpleSerDe and OpenCSVSerde (spark_hive.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"

namespace duckdb {

struct CreateInfo;
class CatalogEntry;
class ExtensionLoader;

using SparkOptionList = vector<pair<string, string>>;

//! SET spark_hive_support = true (Spark: SparkSession.builder.enableHiveSupport())
bool SparkHiveSupport(optional_ptr<ClientContext> context);
//! NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT for CREATE TABLE
[[noreturn]] void SparkThrowNoHiveTable();

//! CatalogStorageFormat
struct SparkHiveStorage {
	string serde, input, output;
	SparkOptionList properties;
	//! the format's name in this extension: parquet, hivetext, hivecsv, or another one that no file can be read of
	string Format() const;
};
//! The storage of ROW FORMAT ... STORED AS ... (`clause`: the tokenizer's items), where the clause leaves something
//! out: of hive.default.fileformat. `directory`: INSERT OVERWRITE DIRECTORY
SparkHiveStorage SparkHiveStorageOf(ClientContext &context, const SparkOptionList &clause, bool directory);

//! CREATE TABLE without USING, or USING hive: the table's storage into its tags. Leaves other tables alone
void SparkCreateHiveTable(optional_ptr<ClientContext> context, CreateInfo &info, bool strict);
//! The format (lower case) of a table: of its data source, or of its Hive storage; empty: no provider
string SparkTableFormat(const InsertionOrderPreservingMap<string> &tags);
//! ALTER TABLE ... SET SERDE
void SparkSetHiveSerde(CreateInfo &info, const string &serde);
//! The options of a table's data source, or the SerDe properties of a Hive table (its TBLPROPERTIES count too)
SparkOptionList SparkTableOptions(const InsertionOrderPreservingMap<string> &tags);
bool SparkIsHiveTable(const InsertionOrderPreservingMap<string> &tags);
//! Whether this Hive table is written by Hive's own writer (Spark writes Parquet tables with its data source)
bool SparkIsHiveText(const string &format);
//! Raises for a column type that a Hive table cannot have
void SparkCheckHiveTypes(const string &table, const child_list_t<LogicalType> &schema, bool text);

//! Reads the lines of a text table into typed columns
class SparkHiveRowReader {
public:
	//! `types`: the table's data columns; `required`: the ones that Read fills, in this order
	SparkHiveRowReader(const string &format, const SparkOptionList &options, vector<LogicalType> types,
	                   vector<idx_t> required);
	~SparkHiveRowReader();
	void Read(const char *line, idx_t size, DataChunk &values, idx_t row);

private:
	struct Impl;
	unique_ptr<Impl> impl;
};

//! The text of a row whose columns are c0, c1, ... (DuckDB SQL)
string SparkHiveLineSql(const string &format, const SparkOptionList &options, const vector<LogicalType> &types);
void RegisterSparkHive(ExtensionLoader &loader);

} // namespace duckdb
