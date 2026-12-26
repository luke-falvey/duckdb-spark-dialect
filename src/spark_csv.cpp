//===----------------------------------------------------------------------===//
// Spark's CSV records: CSVOptions, the univocity parser (com.univocity.parsers.csv.CsvParser 2.9.1) with the settings
// Spark gives it, and the conversions of UnivocityParser that are Java's parsers.
//
// The parser is followed state by state, because its results for unescaped quotes, escapes and text after a closing
// quote are not those of any CSV grammar. Records without such text take a short path (ParseSimple).
//===----------------------------------------------------------------------===//

#include "spark_csv.hpp"
#include "spark_dialect.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "utf8proc_wrapper.hpp"

#include <algorithm>
#include <cstdlib>
#include <cstring>

namespace duckdb {

//===----------------------------------------------------------------------===//
// Options
//===----------------------------------------------------------------------===//

const string *SparkCsvOptions::Find(const vector<pair<string, string>> &options, const string &key) {
	const string *result = nullptr;
	for (auto &option : options) {
		if (StringUtil::CIEquals(option.first, key)) {
			result = &option.second;
		}
	}
	return result;
}

namespace {

vector<uint32_t> CodePoints(const char *text, idx_t size) {
	vector<uint32_t> result;
	for (idx_t pos = 0; pos < size;) {
		int length = 1;
		auto code = Utf8Proc::UTF8ToCodepoint(text + pos, length, size - pos);
		result.push_back(static_cast<uint32_t>(code));
		pos += NumericCast<idx_t>(length);
	}
	return result;
}

vector<uint32_t> CodePoints(const string &text) {
	return CodePoints(text.data(), text.size());
}

void AppendUtf8(string &out, uint32_t code) {
	char bytes[4];
	int length = 0;
	Utf8Proc::CodepointToUtf8(static_cast<int>(code), length, bytes);
	out.append(bytes, NumericCast<idx_t>(length));
}

//! CSVExprUtils.toDelimiterStr
vector<uint32_t> DelimiterOption(const string &text) {
	auto chars = CodePoints(text);
	vector<uint32_t> result;
	for (idx_t i = 0; i < chars.size(); i++) {
		if (chars[i] != '\\') {
			result.push_back(chars[i]);
			continue;
		}
		if (i + 1 == chars.size()) {
			throw InvalidInputException("Single backslash is prohibited. It has special meaning as beginning of an escape "
			                            "sequence. To get the backslash character, pass a string with two backslashes as "
			                            "the delimiter.");
		}
		static const char *CODES = "trbf\"'\\";
		static const char *VALUES = "\t\r\b\f\"'\\";
		auto next = chars[++i];
		auto code = next && next < 0x80 ? strchr(CODES, static_cast<int>(next)) : nullptr;
		if (!code) {
			string shown = "\\";
			AppendUtf8(shown, next);
			throw InvalidInputException("Unsupported special character for delimiter: %s", shown);
		}
		result.push_back(static_cast<uint32_t>(VALUES[code - CODES]));
	}
	if (result.empty()) {
		throw InvalidInputException("Delimiter cannot be empty string");
	}
	return result;
}

} // namespace

SparkCsvOptions::SparkCsvOptions(const vector<pair<string, string>> &options) {
	auto text = [&](const char *key, string &target) {
		auto value = Find(options, key);
		if (value) {
			target = *value;
		}
		return value != nullptr;
	};
	auto character = [&](const char *key, uint32_t &target) {
		string value;
		if (!text(key, value)) {
			return false;
		}
		auto chars = CodePoints(value);
		if (chars.size() > 1 || (chars.size() == 1 && chars[0] > 0xFFFF)) {
			throw InvalidInputException("[_LEGACY_ERROR_TEMP_2145] %s cannot be more than one character.", key);
		}
		target = chars.empty() ? 0 : chars[0];
		return !chars.empty();
	};
	auto flag = [&](const char *key, bool &target) {
		string value;
		if (!text(key, value)) {
			return;
		}
		value = StringUtil::Lower(value);
		if (value != "true" && value != "false") {
			throw InvalidInputException("%s flag can be true or false.", key);
		}
		target = value == "true";
	};
	auto integer = [&](const char *key, int64_t &target) {
		string value;
		if (text(key, value) && !SparkCsvParseInteger(value.data(), value.size(), NumericLimits<int32_t>::Minimum(),
		                                              NumericLimits<int32_t>::Maximum(), target)) {
			throw InvalidInputException("[_LEGACY_ERROR_TEMP_2146] %s should be an integer. Found %s.", key, value);
		}
	};
	string separator = ",";
	if (!text("sep", separator)) {
		text("delimiter", separator);
	}
	delimiter = DelimiterOption(separator);
	character("quote", quote);
	character("escape", escape);
	escape_escape = quote == escape ? 0 : escape;
	uint32_t other;
	if (character("charToEscapeQuoteEscaping", other)) {
		escape_escape = other;
	}
	if (character("comment", other)) {
		comment = other;
		comments = true;
	}
	flag("header", header);
	flag("inferSchema", infer_schema);
	flag("ignoreLeadingWhiteSpace", trim_leading);
	flag("ignoreTrailingWhiteSpace", trim_trailing);
	flag("preferDate", prefer_date);
	flag("enforceSchema", enforce_schema);
	flag("multiLine", multi_line);
	integer("maxColumns", max_columns);
	integer("maxCharsPerColumn", max_chars);
	text("nullValue", null_value);
	text("emptyValue", empty_value);
	text("nanValue", nan_value);
	text("positiveInf", positive_inf);
	text("negativeInf", negative_inf);
	if (text("lineSep", line_separator)) {
		auto size = CodePoints(line_separator).size();
		if (size == 0 || size > 2) {
			throw InvalidInputException(size ? "requirement failed: 'lineSep' can contain only 1 character."
			                                 : "requirement failed: 'lineSep' cannot be an empty string.");
		}
	}
	if (!text("encoding", encoding)) {
		text("charset", encoding);
	}
	text("mode", mode);
	mode = StringUtil::Upper(mode);
	if (mode != "DROPMALFORMED" && mode != "FAILFAST") {
		mode = "PERMISSIVE"; // (ParseMode.fromString: any other value)
	}
	text("dateFormat", date_format);
	text("timestampFormat", timestamp_format);
	text("timestampNTZFormat", ntz_format);
	text("enableDateTimeParsingFallback", fallback);
	text("locale", locale);
	text("timeZone", time_zone);
	text("columnNameOfCorruptRecord", corrupt_name);
	string ratio;
	if (text("samplingRatio", ratio) && !SparkJavaParseDouble(ratio.data(), ratio.size(), sampling_ratio)) {
		throw InvalidInputException("For input string: \"%s\"", ratio);
	}
	string handling;
	if (text("unescapedQuoteHandling", handling)) {
		static const char *NAMES[] = {"STOP_AT_CLOSING_QUOTE", "BACK_TO_DELIMITER", "STOP_AT_DELIMITER", "SKIP_VALUE",
		                              "RAISE_ERROR"};
		auto name = StringUtil::Upper(handling);
		idx_t i = 0;
		while (i < 5 && name != NAMES[i]) {
			i++;
		}
		if (i == 5) {
			throw InvalidInputException(
			    "No enum constant com.univocity.parsers.csv.UnescapedQuoteHandling.%s", name);
		}
		quotes = static_cast<Quotes>(i);
	}
}

//===----------------------------------------------------------------------===//
// The parser
//===----------------------------------------------------------------------===//

namespace {

//! getString trims a value from its end without looking for its start: whitespace alone at the start of the buffer
//! runs out of it
[[noreturn]] void ThrowBlankStart() {
	throw InvalidInputException("com.univocity.parsers.common.TextParsingException: "
	                            "java.lang.ArrayIndexOutOfBoundsException - Index -1 out of bounds for length 1048576 "
	                            "(ignoreTrailingWhiteSpace with a first value of whitespace only)");
}

//! The parser's own code, over the characters `C` (bytes when every special character is ASCII, else code points)
template <class C>
struct Univocity {
	using Text = std::basic_string<C>;
	using Quotes = SparkCsvOptions::Quotes;

	struct EndOfInput {};

	explicit Univocity(const SparkCsvOptions &options) : quotes(options.quotes) {
		for (auto c : options.delimiter) {
			delimiter.push_back(static_cast<C>(c));
		}
		quote = static_cast<C>(options.quote);
		escape = static_cast<C>(options.escape);
		escape_escape = static_cast<C>(options.escape_escape);
		comment = static_cast<C>(options.comment);
		comments = options.comments;
		trim_leading = options.trim_leading;
		trim_trailing = options.trim_trailing;
		max_columns = options.max_columns;
		max_chars = options.max_chars;
		until_delimiter = quotes == Quotes::STOP_AT_DELIMITER || quotes == Quotes::SKIP_VALUE ||
		                  quotes == Quotes::BACK_TO_DELIMITER;
		auto separator = CodePoints(options.line_separator);
		if (separator.empty()) {
			separator.push_back('\n');
		}
		line1 = static_cast<C>(separator[0]);
		line2 = separator.size() > 1 ? static_cast<C>(separator[1]) : 0;
		normalize_in_quotes = options.line_separator.empty() || !options.multi_line;
	}

	// settings
	Quotes quotes;
	Text delimiter;
	C quote, escape, escape_escape, comment, line1, line2;
	bool comments, trim_leading, trim_trailing, until_delimiter, normalize_in_quotes;
	int64_t max_columns, max_chars;
	static constexpr C NEWLINE = '\n';

	// AbstractCharInputReader over one buffer that holds the whole input
	const C *buffer = nullptr;
	idx_t length = 0;
	//! the next character; `length` is the end of the input (then the reader's buffer is gone, its index 0)
	idx_t i = 0;
	idx_t record_start = 0;
	bool normalize = true;

	// ParserOutput: the values of the record; a value is a text, or the null or empty value
	struct Value {
		enum class Kind : uint8_t { TEXT, NULL_VALUE, EMPTY_VALUE } kind;
		Text text;
	};
	vector<Value> values;
	Text appender;
	idx_t trailing = 0; // the appender's count of trailing whitespace
	bool skipping = false; // NoopCharAppender
	bool trim = false;
	vector<vector<Value>> pending;

	// CsvParser
	C ch = 0, prev = 0;
	bool unescaped = false;
	idx_t match = 0;
	Text whitespace;

	bool AtEnd() const {
		return i >= length;
	}
	C NextChar() {
		if (AtEnd()) {
			throw EndOfInput();
		}
		auto c = buffer[i++];
		if (line1 == c && (line2 == 0 || (!AtEnd() && line2 == buffer[i]))) {
			if (normalize) {
				c = NEWLINE;
				if (line2 == 0) {
					return c;
				}
				i++;
			}
		}
		return c;
	}
	C SkipWhitespace(C c, C stop1, C stop2) {
		while (c <= ' ' && c != stop1 && c != NEWLINE && c != stop2) {
			c = NextChar();
		}
		return c;
	}

	idx_t AppenderLength() const {
		return appender.size() - trailing;
	}
	void Append(C c) {
		if (skipping) {
			return;
		}
		if (max_chars >= 0 && appender.size() >= NumericCast<idx_t>(max_chars)) {
			throw InvalidInputException("com.univocity.parsers.common.TextParsingException: "
			                            "java.lang.ArrayIndexOutOfBoundsException - Length of parsed input (%lld) exceeds "
			                            "the maximum number of characters defined in your parser settings (%lld).",
			                            static_cast<long long>(max_chars + 1), static_cast<long long>(max_chars));
		}
		appender.push_back(c);
	}
	void AddValue(Value value) {
		if (values.size() >= NumericCast<idx_t>(max_columns)) {
			throw InvalidInputException("com.univocity.parsers.common.TextParsingException: "
			                            "java.lang.ArrayIndexOutOfBoundsException - Index %lld out of bounds for length "
			                            "%lld",
			                            static_cast<long long>(max_columns), static_cast<long long>(max_columns));
		}
		values.push_back(std::move(value));
		skipping = false;
	}
	void EmptyParsed() {
		AddValue({Value::Kind::NULL_VALUE, Text()});
	}
	void ValueParsed() {
		if (skipping) {
			// (the skipped value's appender returns null)
			AddValue({Value::Kind::NULL_VALUE, Text()});
			return;
		}
		if (trim) {
			trailing = 0;
			while (trailing < appender.size() && appender[appender.size() - 1 - trailing] <= ' ') {
				trailing++;
			}
		}
		Value value {Value::Kind::EMPTY_VALUE, Text()};
		if (AppenderLength() > 0) {
			value.kind = Value::Kind::TEXT;
			value.text.assign(appender, 0, AppenderLength());
		}
		appender.clear();
		trailing = 0;
		AddValue(std::move(value));
	}
	C AppendUntil(C c, C stop1, C stop2) {
		for (; c != stop1 && c != stop2; c = NextChar()) {
			Append(c);
		}
		return c;
	}
	C AppendUntil(C c, C stop1, C stop2, C stop3) {
		for (; c != stop1 && c != stop2 && c != stop3; c = NextChar()) {
			Append(c);
		}
		return c;
	}

	//! getString: an unquoted value that ends before the end of the input
	bool GetString(C first, C stop) {
		if (AtEnd()) {
			return false;
		}
		auto pos = i;
		auto c = first;
		for (; c != stop; c = buffer[pos++]) {
			if (pos >= length) {
				return false;
			}
			if (line1 == c && (line2 == 0 || line2 == buffer[pos])) {
				break;
			}
		}
		auto start = i - 1;
		auto size = pos - i;
		if (max_chars != -1 && NumericCast<int64_t>(size) > max_chars) {
			return false;
		}
		i = pos - 1;
		if (trim_trailing) {
			while (size > 0 && buffer[start + size - 1] <= ' ') {
				size--;
			}
			if (size == 0 && start == 0) {
				ThrowBlankStart();
			}
		}
		if (size == 0) {
			EmptyParsed();
		} else {
			AddValue({Value::Kind::TEXT, Text(buffer + start, size)});
		}
		ch = NextChar();
		return true;
	}

	//! getQuotedString: a quoted value without quotes, escapes or line ends in it, before a delimiter or line end
	bool GetQuotedString(C stop) {
		if (AtEnd()) {
			return false;
		}
		auto pos = i;
		while (true) {
			if (pos >= length) {
				return false;
			}
			ch = buffer[pos];
			if (ch == quote) {
				if (buffer[pos - 1] == escape) {
					return false;
				}
				if (pos + 1 < length && (buffer[pos + 1] == stop || buffer[pos + 1] == NEWLINE)) {
					break;
				}
				return false;
			} else if (ch == escape) {
				if (pos + 1 < length && (buffer[pos + 1] == quote || buffer[pos + 1] == escape_escape)) {
					return false;
				}
			} else if (line1 == ch && normalize && (line2 == 0 || (pos + 1 < length && line2 == buffer[pos + 1]))) {
				return false;
			}
			pos++;
		}
		auto size = pos - i;
		if (max_chars != -1 && NumericCast<int64_t>(size) > max_chars) {
			return false;
		}
		if (size == 0) {
			AddValue({Value::Kind::EMPTY_VALUE, Text()});
		} else {
			AddValue({Value::Kind::TEXT, Text(buffer + i, size)});
		}
		i = pos + 1;
		return true;
	}

	//! parseRecord; true when the input ended inside it (EOFException)
	void ParseRecord() {
		if (delimiter.size() == 1) {
			ParseSingle();
		} else {
			ParseMulti();
		}
	}

	void ParseSingle() {
		auto delim = delimiter[0];
		if (ch <= ' ' && trim_leading) {
			ch = SkipWhitespace(ch, delim, quote);
		}
		while (ch != NEWLINE) {
			if (ch <= ' ' && trim_leading) {
				ch = SkipWhitespace(ch, delim, quote);
			}
			if (ch == delim || ch == NEWLINE) {
				EmptyParsed();
			} else {
				unescaped = false;
				prev = 0;
				if (ch == quote) {
					normalize = normalize_in_quotes;
					if (AppenderLength() == 0 && GetQuotedString(delim)) {
						normalize = true;
						if (AtEnd()) {
							return;
						}
						ch = NextChar();
						if (ch == delim) {
							if (AtEnd()) {
								EmptyParsed();
								return;
							}
							ch = NextChar();
							if (ch == NEWLINE) {
								EmptyParsed();
							}
						}
						continue;
					}
					trim = false;
					ParseQuoted();
					normalize = true;
					if (!(unescaped && quotes == Quotes::BACK_TO_DELIMITER && AppenderLength() == 0)) {
						ValueParsed();
					}
				} else if (AppenderLength() != 0 || !GetString(ch, delim)) {
					trim = trim_trailing;
					ch = AppendUntil(ch, delim, NEWLINE);
					ValueParsed();
				}
			}
			if (ch != NEWLINE) {
				ch = NextChar();
				if (ch == NEWLINE) {
					EmptyParsed();
				}
			}
		}
	}

	void SkipValue() {
		appender.clear();
		trailing = 0;
		skipping = true;
		if (delimiter.size() == 1) {
			ch = AppendUntil(ch, delimiter[0], NEWLINE);
		} else {
			for (; match < delimiter.size() && ch != NEWLINE; ch = NextChar()) {
				if (delimiter[match] == ch) {
					match++;
				} else {
					match = 0;
				}
			}
		}
	}

	void HandleValueSkipping(bool quoted) {
		if (quotes == Quotes::SKIP_VALUE) {
			SkipValue();
		} else if (quotes == Quotes::RAISE_ERROR) {
			throw InvalidInputException("com.univocity.parsers.common.TextParsingException: Unescaped quote character "
			                            "inside %s value of CSV field. To allow unescaped quotes, set "
			                            "'parseUnescapedQuotes' to 'true' in the CSV parser settings. Cannot parse CSV "
			                            "input.",
			                            quoted ? "quoted" : "");
		}
	}

	void HandleUnescapedQuoteInValue() {
		if (quotes == Quotes::SKIP_VALUE || quotes == Quotes::RAISE_ERROR) {
			HandleValueSkipping(false);
			return;
		}
		Append(quote);
		prev = ch;
		ParseValueProcessingEscape();
	}

	idx_t NextDelimiter() const {
		if (delimiter.size() == 1) {
			for (idx_t pos = 0; pos < AppenderLength(); pos++) {
				if (appender[pos] == delimiter[0] || appender[pos] == NEWLINE) {
					return pos;
				}
			}
			return DConstants::INVALID_INDEX;
		}
		auto line_end = appender.find(NEWLINE);
		auto found = appender.find(delimiter);
		// (compared as Java's ints: no delimiter is -1)
		return line_end != Text::npos && found != Text::npos && line_end < found
		           ? line_end
		           : found == Text::npos ? DConstants::INVALID_INDEX : found;
	}

	bool HandleUnescapedQuote() {
		unescaped = true;
		switch (quotes) {
		case Quotes::BACK_TO_DELIMITER: {
			idx_t pos;
			while ((pos = NextDelimiter()) != DConstants::INVALID_INDEX) {
				bool line_end = appender[pos] == NEWLINE;
				AddValue({Value::Kind::TEXT, Text(appender, 0, pos)});
				if (line_end) {
					pending.push_back(std::move(values));
					values.clear();
					appender.erase(0, pos + 1);
					continue;
				}
				appender.erase(0, pos + delimiter.size());
			}
			Append(ch);
			prev = 0;
			break;
		}
		case Quotes::STOP_AT_CLOSING_QUOTE:
		case Quotes::STOP_AT_DELIMITER:
			Append(quote);
			Append(ch);
			prev = ch;
			break;
		default:
			HandleValueSkipping(true);
			return false;
		}
		if (delimiter.size() == 1) {
			ParseQuoted();
		} else {
			ParseQuotedMulti();
		}
		return true;
	}

	void ProcessQuoteEscape() {
		if (ch == escape && prev == escape_escape && escape_escape != 0) {
			Append(escape);
			ch = 0;
		} else if (prev == escape) {
			if (ch == quote) {
				Append(quote);
				ch = 0;
			} else {
				Append(prev);
			}
		} else if (ch == quote && prev == quote) {
			Append(quote);
		} else if (prev == quote) {
			HandleUnescapedQuoteInValue();
		}
	}

	void ParseValueProcessingEscape() {
		// (univocity calls this for a delimiter of several characters too; its single delimiter is then '\0')
		auto delim = delimiter.size() == 1 ? delimiter[0] : C(0);
		while (ch != delim && ch != NEWLINE) {
			if (ch != quote && ch != escape) {
				if (prev == quote) {
					HandleUnescapedQuoteInValue();
					return;
				}
				Append(ch);
			} else {
				ProcessQuoteEscape();
			}
			prev = ch;
			ch = NextChar();
		}
	}

	void ParseQuoted() {
		auto delim = delimiter[0];
		if (prev != 0 && until_delimiter) {
			if (quotes == Quotes::SKIP_VALUE) {
				SkipValue();
				return;
			}
			if (!skipping) {
				appender.insert(appender.begin(), quote);
			}
			ch = NextChar();
			trim = trim_trailing;
			ch = AppendUntil(ch, delim, NEWLINE);
			return;
		}
		ch = NextChar();
		while (true) {
			if (prev == quote && (ch <= ' ' || ch == delim || ch == NEWLINE)) {
				break;
			}
			if (ch != quote && ch != escape) {
				if (prev == quote) {
					if (HandleUnescapedQuote() && quotes == Quotes::SKIP_VALUE) {
						break;
					}
					return;
				}
				if (prev == escape && escape != 0) {
					Append(escape);
				}
				ch = AppendUntil(ch, quote, escape, escape_escape);
				prev = ch;
				ch = NextChar();
			} else {
				ProcessQuoteEscape();
				prev = ch;
				ch = NextChar();
				if (unescaped && (ch == delim || ch == NEWLINE)) {
					return;
				}
			}
		}
		if (ch != delim && ch != NEWLINE && ch <= ' ') {
			whitespace.clear();
			do {
				whitespace.push_back(ch);
				ch = NextChar();
				if (ch == NEWLINE) {
					return;
				}
			} while (ch <= ' ' && ch != delim);
			if (ch != delim && quotes != Quotes::RAISE_ERROR) {
				Append(quote);
				for (auto c : whitespace) {
					Append(c);
				}
				if (until_delimiter || (ch != quote && ch != escape)) {
					Append(ch);
				}
				prev = ch;
				ParseQuoted();
			}
		}
		if (ch != delim && ch != NEWLINE) {
			throw InvalidInputException("com.univocity.parsers.common.TextParsingException: Unexpected character following "
			                            "quoted value of CSV field. Cannot parse CSV input.");
		}
	}

	void SaveMatchingCharacters() {
		if (match > 0) {
			if (match < delimiter.size()) {
				for (idx_t k = 0; k < match; k++) {
					Append(delimiter[k]);
				}
			}
			match = 0;
		}
	}
	bool MatchDelimiterAfterQuote() {
		while (ch == delimiter[match]) {
			match++;
			if (match == delimiter.size()) {
				break;
			}
			ch = NextChar();
		}
		if (delimiter.size() == match) {
			match = 0;
			return true;
		}
		return false;
	}
	bool MatchDelimiter() {
		if (MatchDelimiterAfterQuote()) {
			return true;
		}
		SaveMatchingCharacters();
		return false;
	}
	void SkipWhitespaceMulti() {
		while (ch <= ' ' && match < delimiter.size() && ch != NEWLINE && ch != quote) {
			ch = NextChar();
			if (delimiter[match] == ch && MatchDelimiter()) {
				EmptyParsed();
				ch = NextChar();
			}
		}
		SaveMatchingCharacters();
	}
	void AppendUntilMulti() {
		while (match < delimiter.size() && ch != NEWLINE) {
			if (delimiter[match] == ch) {
				match++;
				if (match == delimiter.size()) {
					break;
				}
			} else {
				if (match > 0) {
					SaveMatchingCharacters();
					continue;
				}
				Append(ch);
			}
			ch = NextChar();
		}
		SaveMatchingCharacters();
	}

	void ParseMulti() {
		if (ch <= ' ' && trim_leading) {
			SkipWhitespaceMulti();
		}
		while (ch != NEWLINE) {
			if (ch <= ' ' && trim_leading) {
				SkipWhitespaceMulti();
			}
			if (ch == NEWLINE || MatchDelimiter()) {
				EmptyParsed();
			} else {
				unescaped = false;
				prev = 0;
				if (ch == quote && AppenderLength() == 0) {
					normalize = normalize_in_quotes;
					trim = false;
					ParseQuotedMulti();
					normalize = true;
					if (!(unescaped && quotes == Quotes::BACK_TO_DELIMITER && AppenderLength() == 0)) {
						ValueParsed();
					}
				} else {
					AppendUntilMulti();
					if (trim_trailing) {
						trim = true; // (updateWhitespace)
					}
					ValueParsed();
				}
			}
			if (ch != NEWLINE) {
				ch = NextChar();
				if (ch == NEWLINE) {
					EmptyParsed();
				}
			}
		}
	}

	void ParseQuotedMulti() {
		if (prev != 0 && until_delimiter) {
			if (quotes == Quotes::SKIP_VALUE) {
				SkipValue();
				return;
			}
			if (!skipping) {
				appender.insert(appender.begin(), quote);
			}
			ch = NextChar();
			trim = trim_trailing;
			AppendUntilMulti();
		} else {
			ch = NextChar();
			while (true) {
				if (prev == quote && (ch <= ' ' || ch == NEWLINE)) {
					break;
				}
				if (prev == quote && MatchDelimiter()) {
					return;
				}
				if (ch != quote && ch != escape) {
					if (prev == quote) {
						if (HandleUnescapedQuote() && quotes == Quotes::SKIP_VALUE) {
							break;
						}
						return;
					}
					if (prev == escape && escape != 0) {
						Append(escape);
					}
					ch = AppendUntil(ch, quote, escape, escape_escape);
					prev = ch;
					ch = NextChar();
				} else {
					ProcessQuoteEscape();
					prev = ch;
					ch = NextChar();
					if (unescaped && (ch == NEWLINE || MatchDelimiter())) {
						return;
					}
				}
			}
		}
		if (ch != NEWLINE && ch <= ' ' && !MatchDelimiterAfterQuote()) {
			whitespace.clear();
			do {
				whitespace.push_back(ch);
				ch = NextChar();
				if (ch == NEWLINE || MatchDelimiterAfterQuote()) {
					return;
				}
			} while (ch <= ' ');
			if (quotes != Quotes::RAISE_ERROR && !MatchDelimiterAfterQuote()) {
				Append(quote);
				for (auto c : whitespace) {
					Append(c);
				}
				if (until_delimiter || (ch != quote && ch != escape)) {
					Append(ch);
				}
				prev = ch;
				// (univocity calls the single-delimiter method here, whose delimiter is then '\0')
				auto saved = delimiter;
				delimiter.assign(1, C(0));
				try {
					ParseQuoted();
				} catch (...) {
					delimiter = saved;
					throw;
				}
				delimiter = saved;
			}
		}
	}

	bool ConsumeValueOnEnd() {
		if (ch == quote) {
			if (prev == quote) {
				return true;
			}
			if (!unescaped) {
				Append(quote);
			}
		}
		bool out = prev != 0 && (delimiter.size() > 1 ? ch != 0 : ch != delimiter[0]) && ch != NEWLINE && ch != comment;
		ch = prev = 0;
		if (match > 0) {
			SaveMatchingCharacters();
			return true;
		}
		return out;
	}

	void Start(const C *text, idx_t size) {
		buffer = text;
		length = size;
		i = 0;
		record_start = 0;
	}
	void Reset() {
		values.clear();
		appender.clear();
		trailing = 0;
		skipping = false;
		normalize = true;
		match = 0;
	}

	//! handleEOF
	bool EndRecord() {
		bool consume = ConsumeValueOnEnd();
		bool content = i > record_start;
		if (!values.empty() || consume) {
			if (AppenderLength() > 0 || consume) {
				ValueParsed();
			} else if (content) {
				EmptyParsed();
			}
		} else if (AppenderLength() > 0) {
			ValueParsed();
		} else if (content) {
			EmptyParsed();
		}
		return !values.empty();
	}

	//! One record of the input; false at its end. A comment is skipped (or ends a single line)
	bool Next(bool line) {
		Reset();
		if (!pending.empty()) {
			values = std::move(pending[0]);
			pending.erase(pending.begin());
			return true;
		}
		try {
			while (true) {
				record_start = i;
				ch = NextChar();
				if (comments && ch == comment) {
					// skipLines(1)
					while (ch != NEWLINE && !AtEnd()) {
						ch = NextChar();
					}
					if (line) {
						return false;
					}
					continue;
				}
				ParseRecord();
				normalize = true;
				if (!pending.empty()) {
					if (!values.empty()) {
						pending.push_back(std::move(values));
					}
					values = std::move(pending[0]);
					pending.erase(pending.begin());
					return true;
				}
				if (!values.empty()) {
					return true;
				}
			}
		} catch (EndOfInput &) {
			normalize = true;
			bool any = EndRecord();
			if (!pending.empty()) {
				if (any) {
					pending.push_back(std::move(values));
				}
				values = std::move(pending[0]);
				pending.erase(pending.begin());
				return true;
			}
			return any;
		}
	}
};

void ToUtf8(const std::basic_string<unsigned char> &text, string &out) {
	out.assign(reinterpret_cast<const char *>(text.data()), text.size());
}
void ToUtf8(const std::basic_string<char32_t> &text, string &out) {
	out.clear();
	for (auto c : text) {
		AppendUtf8(out, static_cast<uint32_t>(c));
	}
}

} // namespace

struct SparkCsvParser::Impl {
	unique_ptr<Univocity<unsigned char>> bytes;
	unique_ptr<Univocity<char32_t>> wide;
	std::u32string wide_text;
	//! the byte position of each code point of `wide_text`, and the end
	vector<idx_t> positions;
	const char *text = nullptr;
	//! the parser of the current text: over bytes when the special characters and the text are ASCII
	bool use_bytes = false;

	template <class P>
	void Emit(P &parser, SparkCsvRecord &record, const string &null_value, const string &empty_value) {
		record.values.clear();
		record.owned.clear();
		record.owned.resize(parser.values.size());
		using Kind = typename P::Value::Kind;
		for (idx_t i = 0; i < parser.values.size(); i++) {
			auto &value = parser.values[i];
			auto &target = record.owned[i];
			if (value.kind == Kind::NULL_VALUE) {
				record.values.emplace_back(null_value.data(), NumericCast<uint32_t>(null_value.size()));
				continue;
			}
			if (value.kind == Kind::EMPTY_VALUE) {
				record.values.emplace_back(empty_value.data(), NumericCast<uint32_t>(empty_value.size()));
				continue;
			}
			ToUtf8(value.text, target);
			record.values.emplace_back(target.data(), NumericCast<uint32_t>(target.size()));
		}
	}
	void Start(const char *text_p, idx_t size) {
		text = text_p;
		use_bytes = bytes && Utf8Proc::Analyze(text, size) == UnicodeType::ASCII;
		if (use_bytes) {
			bytes->pending.clear();
			bytes->Start(reinterpret_cast<const unsigned char *>(text), size);
			return;
		}
		wide_text.clear();
		positions.clear();
		for (idx_t pos = 0; pos < size;) {
			int length = 1;
			auto code = Utf8Proc::UTF8ToCodepoint(text + pos, length, size - pos);
			wide_text.push_back(static_cast<char32_t>(code));
			positions.push_back(pos);
			pos += NumericCast<idx_t>(length);
		}
		positions.push_back(size);
		wide->pending.clear();
		wide->Start(wide_text.data(), wide_text.size());
	}
	bool Next(bool line, SparkCsvRecord &record, const string &null_value, const string &empty_value, string_t &source) {
		idx_t from, to;
		if (use_bytes) {
			if (!bytes->Next(line)) {
				return false;
			}
			Emit(*bytes, record, null_value, empty_value);
			from = bytes->record_start;
			to = bytes->i;
		} else {
			if (!wide->Next(line)) {
				return false;
			}
			Emit(*wide, record, null_value, empty_value);
			from = positions[wide->record_start];
			to = positions[wide->i];
		}
		// getCurrentInput: the content without one line end (Scala's stripLineEnd)
		if (to > from && text[to - 1] == '\n') {
			to--;
			if (to > from && text[to - 1] == '\r') {
				to--;
			}
		} else if (to > from && text[to - 1] == '\f') {
			to--;
		}
		source = string_t(text + from, NumericCast<uint32_t>(to - from));
		return true;
	}
};

SparkCsvParser::SparkCsvParser(const SparkCsvOptions &options_p)
    : options(options_p), null_value(options.null_value), empty_value(options.empty_value), impl(make_uniq<Impl>()) {
	bool ascii = options.quote < 0x80 && options.escape < 0x80 && options.escape_escape < 0x80 && options.comment < 0x80;
	for (auto c : options.delimiter) {
		ascii = ascii && c < 0x80;
	}
	for (auto c : options.line_separator) {
		ascii = ascii && static_cast<unsigned char>(c) < 0x80;
	}
	if (ascii) {
		impl->bytes = make_uniq<Univocity<unsigned char>>(options);
	}
	impl->wide = make_uniq<Univocity<char32_t>>(options);
	simple = ascii && options.delimiter.size() == 1 && options.max_chars < 0 && options.delimiter[0] != options.quote &&
	         options.delimiter[0] != '\n';
}

SparkCsvParser::~SparkCsvParser() {
}

//! A line whose quoted values hold no quote, escape or line end and are followed by a delimiter: the values as the
//! parser reads them. False: the line needs the parser
bool SparkCsvParser::ParseSimple(const char *text, idx_t size, SparkCsvRecord &record) {
	auto delimiter = static_cast<char>(options.delimiter[0]);
	auto quote = static_cast<char>(options.quote), escape = static_cast<char>(options.escape);
	auto line = options.line_separator.empty() ? '\n' : options.line_separator[0];
	if (memchr(text, '\n', size) || (line != '\n' && memchr(text, line, size)) ||
	    (options.comments && text[0] == static_cast<char>(options.comment))) {
		return false;
	}
	record.values.clear();
	record.owned.clear();
	auto null_text = string_t(null_value.data(), NumericCast<uint32_t>(null_value.size()));
	auto empty_text = string_t(empty_value.data(), NumericCast<uint32_t>(empty_value.size()));
	idx_t pos = 0;
	while (true) {
		// at the start of a value
		if (options.trim_leading) {
			while (pos < size && static_cast<unsigned char>(text[pos]) <= ' ' && text[pos] != delimiter &&
			       text[pos] != quote) {
				pos++;
			}
		}
		if (pos == size) {
			record.values.push_back(null_text);
			break;
		}
		if (text[pos] == quote) {
			auto start = pos + 1;
			auto close = static_cast<const char *>(memchr(text + start, quote, size - start));
			if (!close) {
				return false;
			}
			auto end = NumericCast<idx_t>(close - text);
			if ((end + 1 < size && text[end + 1] != delimiter) || (end == start && (quote == escape || (escape == 0 && end + 1 == size))) ||
			    (escape != quote && memchr(text + start, escape, end - start)) || (options.escape_escape != options.quote &&
			    memchr(text + start, static_cast<int>(options.escape_escape), end - start))) {
				return false;
			}
			record.values.push_back(end == start ? empty_text
			                                     : string_t(text + start, NumericCast<uint32_t>(end - start)));
			pos = end + 1;
			if (pos == size) {
				break;
			}
			pos++;
			continue;
		}
		auto found = static_cast<const char *>(memchr(text + pos, delimiter, size - pos));
		auto end = found ? NumericCast<idx_t>(found - text) : size;
		auto last = end;
		if (options.trim_trailing) {
			while (last > pos && static_cast<unsigned char>(text[last - 1]) <= ' ') {
				last--;
			}
			if (found && end > 0 && last == 0) {
				ThrowBlankStart();
			}
		}
		if (last == pos) {
			// (only the last value of a line goes through the appender, whose empty text is the empty value)
			record.values.push_back(found ? null_text : empty_text);
		} else {
			record.values.emplace_back(text + pos, NumericCast<uint32_t>(last - pos));
		}
		if (!found) {
			break;
		}
		pos = end + 1;
	}
	return NumericCast<int64_t>(record.values.size()) <= options.max_columns;
}

bool SparkCsvParser::ParseLine(const char *text, idx_t size, SparkCsvRecord &record) {
	if (size == 0) {
		return false;
	}
	if (simple && ParseSimple(text, size, record)) {
		return true;
	}
	impl->Start(text, size);
	string_t source;
	return impl->Next(true, record, null_value, empty_value, source);
}

void SparkCsvParser::Begin(const char *text, idx_t size) {
	if (options.line_separator.empty()) {
		// LineSeparatorDetector: the first line end of the text
		unsigned char first = 0, second = 0;
		for (idx_t i = 0; i < size; i++) {
			if (text[i] == '\n' || text[i] == '\r') {
				first = static_cast<unsigned char>(text[i]);
				if (first == '\r' && i + 1 < size && text[i + 1] == '\n') {
					second = '\n';
				}
				break;
			}
		}
		if (first) {
			if (impl->bytes) {
				impl->bytes->line1 = first;
				impl->bytes->line2 = second;
			}
			impl->wide->line1 = first;
			impl->wide->line2 = second;
		}
	}
	impl->Start(text, size);
}

bool SparkCsvParser::Next(SparkCsvRecord &record, string_t &source) {
	return impl->Next(false, record, null_value, empty_value, source);
}

//===----------------------------------------------------------------------===//
// Java's number parsers
//===----------------------------------------------------------------------===//

bool SparkCsvParseInteger(const char *text, idx_t size, int64_t min, int64_t max, int64_t &result) {
	idx_t pos = 0;
	bool negative = false;
	if (size > 0 && (text[0] == '-' || text[0] == '+')) {
		negative = text[0] == '-';
		pos++;
	}
	if (pos == size) {
		return false;
	}
	uint64_t value = 0;
	auto limit = negative ? uint64_t(0) - static_cast<uint64_t>(min) : static_cast<uint64_t>(max);
	for (; pos < size; pos++) {
		if (text[pos] < '0' || text[pos] > '9') {
			return false;
		}
		auto digit = static_cast<uint64_t>(text[pos] - '0');
		if (value > (limit - digit) / 10) {
			return false;
		}
		value = value * 10 + digit;
	}
	result = static_cast<int64_t>(negative ? uint64_t(0) - value : value);
	return true;
}

bool SparkCsvParseBoolean(const char *text, idx_t size, bool &result) {
	if (size == 4 && StringUtil::CIEquals(string(text, size), "true")) {
		result = true;
		return true;
	}
	if (size == 5 && StringUtil::CIEquals(string(text, size), "false")) {
		result = false;
		return true;
	}
	return false;
}

namespace {

//! jdk.internal.math.FloatingDecimal.readJavaFormatString: the grammar; the value by DuckDB's correctly rounding parser
template <class T>
bool JavaParseFloating(const char *text, idx_t size, T &result) {
	while (size > 0 && static_cast<unsigned char>(*text) <= ' ') {
		text++;
		size--;
	}
	while (size > 0 && static_cast<unsigned char>(text[size - 1]) <= ' ') {
		size--;
	}
	idx_t pos = 0;
	bool negative = false;
	if (pos < size && (text[pos] == '-' || text[pos] == '+')) {
		negative = text[pos++] == '-';
	}
	auto rest = string_t(text + pos, NumericCast<uint32_t>(size - pos));
	if (rest == string_t("NaN")) {
		result = std::numeric_limits<T>::quiet_NaN();
		return true;
	}
	if (rest == string_t("Infinity")) {
		result = negative ? -std::numeric_limits<T>::infinity() : std::numeric_limits<T>::infinity();
		return true;
	}
	if (pos == size) {
		return false;
	}
	auto last = text[size - 1];
	bool hex = pos + 1 < size && text[pos] == '0' && (text[pos + 1] == 'x' || text[pos + 1] == 'X');
	if (last == 'f' || last == 'F' || last == 'd' || last == 'D') {
		size--;
	}
	auto digits = [&](bool hexadecimal) {
		idx_t count = 0;
		while (pos < size && (hexadecimal ? StringUtil::CharacterIsHex(text[pos]) : StringUtil::CharacterIsDigit(text[pos]))) {
			pos++;
			count++;
		}
		return count;
	};
	auto start = pos;
	if (hex) {
		pos += 2;
	}
	auto count = digits(hex);
	if (pos < size && text[pos] == '.') {
		pos++;
		count += digits(hex);
	}
	if (count == 0) {
		return false;
	}
	bool exponent = pos < size && (hex ? text[pos] == 'p' || text[pos] == 'P' : text[pos] == 'e' || text[pos] == 'E');
	if (exponent) {
		pos++;
		if (pos < size && (text[pos] == '-' || text[pos] == '+')) {
			pos++;
		}
		if (digits(false) == 0) {
			return false;
		}
	}
	if (pos != size || (hex && !exponent)) {
		return false;
	}
	string number(text + start, size - start);
	T value;
	if (hex || !TryCast::Operation<string_t, T>(string_t(number), value, false)) {
		// (hexadecimal, or beyond the type's range: infinity or zero)
		value = std::is_same<T, float>::value ? T(std::strtof(number.c_str(), nullptr))
		                                      : T(std::strtod(number.c_str(), nullptr));
	}
	result = negative ? -value : value;
	return true;
}

} // namespace

bool SparkJavaParseDouble(const char *text, idx_t size, double &result) {
	return JavaParseFloating<double>(text, size, result);
}

bool SparkJavaParseFloat(const char *text, idx_t size, float &result) {
	return JavaParseFloating<float>(text, size, result);
}

bool SparkJavaParseDecimal(const char *text, idx_t size, bool &negative, string &digits, int64_t &scale) {
	idx_t pos = 0;
	negative = false;
	digits.clear();
	scale = 0;
	if (pos < size && (text[pos] == '-' || text[pos] == '+')) {
		negative = text[pos++] == '-';
	}
	bool point = false, any = false;
	for (; pos < size; pos++) {
		if (text[pos] == '.' && !point) {
			point = true;
			continue;
		}
		if (text[pos] < '0' || text[pos] > '9') {
			break;
		}
		any = true;
		scale += point ? 1 : 0;
		if (!digits.empty() || text[pos] != '0') {
			digits += text[pos];
		}
	}
	if (!any) {
		return false;
	}
	if (pos < size) {
		int64_t exponent;
		if ((text[pos] != 'e' && text[pos] != 'E') ||
		    !SparkCsvParseInteger(text + pos + 1, size - pos - 1, -NumericLimits<int32_t>::Maximum(),
		                          NumericLimits<int32_t>::Maximum(), exponent)) {
			return false;
		}
		scale -= exponent;
		if (scale > NumericLimits<int32_t>::Maximum() || scale < NumericLimits<int32_t>::Minimum()) {
			return false;
		}
	}
	if (digits.empty()) {
		digits = "0";
	}
	return true;
}

bool SparkDecimalToScale(bool negative, const string &digits, int64_t digits_scale, uint8_t width, uint8_t scale,
                         hugeint_t &result) {
	result = hugeint_t(0);
	if (digits == "0") {
		return true;
	}
	// the digits kept: those before the target scale
	auto keep = NumericCast<int64_t>(digits.size()) - digits_scale + scale;
	if (keep < 0) {
		return true;
	}
	if (keep > 39) {
		return false;
	}
	for (int64_t i = 0; i < keep; i++) {
		auto digit = i < NumericCast<int64_t>(digits.size()) ? digits[NumericCast<idx_t>(i)] - '0' : 0;
		if (!Hugeint::TryMultiply(result, hugeint_t(10), result) || !Hugeint::TryAddInPlace(result, hugeint_t(digit))) {
			return false;
		}
	}
	if (keep < NumericCast<int64_t>(digits.size()) && digits[NumericCast<idx_t>(keep)] >= '5') {
		result += hugeint_t(1);
	}
	if (result >= Hugeint::POWERS_OF_TEN[width]) {
		return false;
	}
	if (negative) {
		result = -result;
	}
	return true;
}

} // namespace duckdb
