//===----------------------------------------------------------------------===//
// Spark catalog metadata (see spark_catalog.cpp for the store)
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"

namespace duckdb {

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

//! The DuckDB statements of a Spark command the tokenizer hands over as SPARK_COMMAND 'kind' 'arg' ... (one
//! MultiStatement: one query, one transaction)
vector<string> SparkCommandStatements(const vector<string> &args);

//! The pairs of the tokenizer's SPARK_META clause into the CREATE's tags and comments (also gives it a spark.id)
void SparkApplyCreateMeta(CreateInfo &info, const vector<pair<string, string>> &items);
//! spark_strict: raises for a data source (USING x) that Spark does not have
void SparkCheckDataSource(const string &provider);
//! Tables with a LOCATION or path hold their definition only: raises where a bound statement would read or write one,
//! or create one over existing files
void SparkCheckLocationPlan(ClientContext &context, LogicalOperator &plan);

} // namespace duckdb
