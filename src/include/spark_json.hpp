//===----------------------------------------------------------------------===//
// Spark's JSON reader beyond from_json: documents of a file, schema inference (spark_formats.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"

namespace duckdb {

//! The options of JSONOptions.buildJsonFactory: what Jackson accepts besides JSON
struct SparkJsonSyntax {
	SparkJsonSyntax() = default;
	explicit SparkJsonSyntax(const vector<pair<string, string>> &options);

	bool comments = false, unquoted_names = false, single_quotes = true, leading_zeros = false, non_numeric = true,
	     any_escape = false, control_characters = false;
};

//! A BOOLEAN data source option (String.toBoolean: raises for any other text)
bool SparkBooleanOption(const vector<pair<string, string>> &options, const string &key, bool otherwise);

//! The documents of a record that is an array (JacksonParser with allowArrayAsStructs): its elements. false: malformed,
//! or an element that is no object
bool SparkJsonElements(const char *data, idx_t size, const SparkJsonSyntax &syntax, vector<string_t> &elements);

//! JsonInferSchema over the records of a data source
class SparkJsonInference {
public:
	SparkJsonInference(ClientContext &context, const vector<pair<string, string>> &options, const string &mode,
	                   const string &corrupt_name);
	~SparkJsonInference();
	void Add(const char *data, idx_t size);
	//! The columns; names can repeat
	child_list_t<LogicalType> Finish();

private:
	struct State;
	unique_ptr<State> state;
};

//! The schema text (DDL) of columns, as from_json reads it
string SparkSchemaDDL(const child_list_t<LogicalType> &columns);

//! Text in a Java charset; malformed input becomes U+FFFD
string SparkDecodeText(const string &bytes, const string &charset);
//! Text as bytes of a Java charset; `start`: at the start of a file (UTF-16 writes its byte order mark there only)
string SparkEncodeText(const string &text, const string &charset, bool start);

//! [COLUMN_ALREADY_EXISTS] for a name that repeats, at any depth
void SparkCheckColumnNames(ClientContext &context, const child_list_t<LogicalType> &columns);

} // namespace duckdb
