//===----------------------------------------------------------------------===//
// Spark catalog metadata (see spark_catalog.cpp for the store)
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"

namespace duckdb {

//! CREATE FUNCTION f AS 'class' is a macro f; with the name of a built-in function, which it must not hide, one with
//! this before its name
static constexpr const char *SPARK_CLASS_FUNCTION_PREFIX = "__spark_class_function_";
//! The stored names of the class functions this process has made: what the parser, which has no catalog, lets a query of
//! spark_strict call besides Spark's own functions
void SparkAddClassFunction(const string &stored_name);
bool SparkIsClassFunction(const string &stored_name);
bool SparkAnyClassFunction();

struct CreateTableInfo;
class Binder;
class LogicalOperator;

//! Tag keys of a catalog entry created in a Spark dialect
static constexpr const char *SPARK_TAG_ID = "spark.id";
static constexpr const char *SPARK_TAG_CREATED = "spark.created";
//! The hidden schema and table of the values that change after CREATE
static constexpr const char *SPARK_META_SCHEMA = "__spark";
static constexpr const char *SPARK_META_TABLE = "meta";

//! The JSON values the tokenizer writes into the SPARK_META clause
vector<string> SparkMetaList(const string &json);
vector<pair<string, string>> SparkMetaPairs(const string &json);
string SparkMetaListJson(const vector<string> &values);
string SparkMetaPairsJson(const vector<pair<string, string>> &values);

//! A string as a SQL literal / an identifier as a quoted SQL identifier
string SparkSqlString(const string &value);
string SparkSqlIdentifier(const string &value);

//! The DuckDB statements of a Spark command the tokenizer hands over as SPARK_COMMAND 'kind' 'arg' ... (one
//! MultiStatement: one query, one transaction)
vector<string> SparkCommandStatements(const vector<string> &args);

//! The pairs of the tokenizer's SPARK_META clause into the CREATE's tags and comments (also gives it a spark.id)
void SparkApplyCreateMeta(CreateInfo &info, const vector<pair<string, string>> &items);
//! spark_strict: raises for a data source (USING x) that Spark does not have
void SparkCheckDataSource(const string &provider);
//! Tables with a LOCATION or path: a bound scan of a Parquet table reads its files; raises for a write, for the other
//! formats, and for a CREATE over existing files that cannot be read
void SparkCheckLocationPlan(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> &plan);
//! CREATE TABLE ... USING p LOCATION '...' without columns: the columns and partition columns the files give
void SparkCreateFromFiles(ClientContext &context, CreateTableInfo &table);

struct SparkFilePartition;
//! The partitions registered for a table over files, as this transaction sees them (spark_files.hpp)
vector<SparkFilePartition> SparkRegisteredPartitions(ClientContext &context, const CatalogEntry &table);
//! Registers partitions ("1", or their own directory) or removes them (NULL), by their key in the side table, in this
//! transaction
void SparkRegisterPartitions(ClientContext &context, const CatalogEntry &table,
                             const vector<pair<string, Value>> &changes);

} // namespace duckdb
