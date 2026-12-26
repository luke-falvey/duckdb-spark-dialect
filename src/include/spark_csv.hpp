//===----------------------------------------------------------------------===//
// Spark's CSV reader: options, record splitting (the univocity parser) and field conversions (spark_csv.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"

namespace duckdb {

//! CSVOptions, as far as reading needs them
struct SparkCsvOptions {
	//! `options`: keys in any case. Raises Spark's errors for values it rejects
	explicit SparkCsvOptions(const vector<pair<string, string>> &options);

	enum class Quotes : uint8_t { STOP_AT_CLOSING_QUOTE, BACK_TO_DELIMITER, STOP_AT_DELIMITER, SKIP_VALUE, RAISE_ERROR };

	//! characters as code points
	vector<uint32_t> delimiter;
	uint32_t quote = '"';
	uint32_t escape = '\\';
	//! 0: none (univocity then uses the quote when it differs from the escape, see Format)
	uint32_t escape_escape = 0;
	uint32_t comment = '#';
	bool comments = false;
	bool trim_leading = false, trim_trailing = false;
	string null_value, empty_value;
	string nan_value = "NaN", positive_inf = "Inf", negative_inf = "-Inf";
	int64_t max_columns = 20480, max_chars = -1;
	Quotes quotes = Quotes::STOP_AT_DELIMITER;
	bool header = false, infer_schema = false, prefer_date = true, multi_line = false, enforce_schema = true;
	double sampling_ratio = 1;
	//! lineSep, or empty
	string line_separator;
	string encoding;
	string mode;
	string date_format, timestamp_format, ntz_format, locale, time_zone;
	//! enableDateTimeParsingFallback, or empty
	string fallback;
	string corrupt_name;

	//! an option by its lower-case key, or nullptr
	static const string *Find(const vector<pair<string, string>> &options, const string &key);
};

//! The values of one record. They point into the parsed text or into `owned`
struct SparkCsvRecord {
	vector<string_t> values;
	//! (values of an escaped or otherwise rewritten text)
	vector<string> owned;
};

//! com.univocity.parsers.csv.CsvParser with the settings of CSVOptions.asParserSettings
class SparkCsvParser {
public:
	explicit SparkCsvParser(const SparkCsvOptions &options);
	~SparkCsvParser();

	//! parseLine: false for an empty text or a comment (no record)
	bool ParseLine(const char *text, idx_t size, SparkCsvRecord &record);

	//! beginParsing / parseNext over a whole text (multiLine). `source`: the record's own text without its line end
	void Begin(const char *text, idx_t size);
	bool Next(SparkCsvRecord &record, string_t &source);

private:
	struct Impl;
	bool ParseSimple(const char *text, idx_t size, SparkCsvRecord &record);

	const SparkCsvOptions options;
	string null_value, empty_value;
	bool simple;
	unique_ptr<Impl> impl;
};

//! The non-NULL text of a CSV field as a number or boolean, like UnivocityParser's converters (Java's parsers)
bool SparkCsvParseInteger(const char *text, idx_t size, int64_t min, int64_t max, int64_t &result);
bool SparkCsvParseBoolean(const char *text, idx_t size, bool &result);
//! java.lang.Double.parseDouble / Float.parseFloat
bool SparkJavaParseDouble(const char *text, idx_t size, double &result);
bool SparkJavaParseFloat(const char *text, idx_t size, float &result);
//! new java.math.BigDecimal(text): its unscaled digits (without leading zeros, at least one) and scale
bool SparkJavaParseDecimal(const char *text, idx_t size, bool &negative, string &digits, int64_t &scale);
//! Decimal(BigDecimal, precision, scale): rounded half up; false when it does not fit
bool SparkDecimalToScale(bool negative, const string &digits, int64_t digits_scale, uint8_t width, uint8_t scale,
                         hugeint_t &result);

//! CSVInferSchema.inferField over the values of a column
class SparkCsvInference {
public:
	SparkCsvInference(ClientContext &context, const SparkCsvOptions &options);
	~SparkCsvInference();
	//! `so_far` starts as SQLNULL (in the end: STRING)
	void Add(LogicalType &so_far, const string_t &field);

private:
	struct State;
	unique_ptr<State> state;
};

//! TIMESTAMP_NTZ as a type of its own
LogicalType SparkTimestampNtzType();

//! The conversion of a CSV field (NULL for the null value) to `type`: NULL where UnivocityParser's converter fails
unique_ptr<Expression> SparkCsvConvert(ClientContext &context, unique_ptr<Expression> field, const LogicalType &type,
                                       bool ntz, const SparkCsvOptions &options);

} // namespace duckdb
