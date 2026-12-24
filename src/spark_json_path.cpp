//===----------------------------------------------------------------------===//
// get_json_object, json_tuple, json_array_length and json_object_keys as Spark 3.5 evaluates them
// (jsonExpressions.scala): one pass over the document with a pull parser that accepts what Spark's shared Jackson factory
// accepts (single quotes and unescaped control characters, no trailing commas, nothing read after the root value), Spark's
// JSON path grammar (JsonPathParser), and the text Jackson's generators write. Checked against live Spark 3.5.10
// (test/cases/json_path.sql).
//===----------------------------------------------------------------------===//
#include "spark_dialect.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <cmath>
#include <cstring>

namespace duckdb {

namespace {

enum class JsonToken : uint8_t {
	NONE,
	START_OBJECT,
	END_OBJECT,
	START_ARRAY,
	END_ARRAY,
	FIELD_NAME,
	STRING,
	INTEGER,
	FLOATING,
	TRUE_VALUE,
	FALSE_VALUE,
	NULL_VALUE,
	//! malformed: every later token is FAILED too, and the result is NULL (Spark catches JsonProcessingException)
	FAILED
};

inline bool IsJsonDigit(char c) {
	return c >= '0' && c <= '9';
}

//! Jackson's ReaderBasedJsonParser, as a pull parser over the document's bytes
class JsonPullParser {
public:
	//! Starts on another document (one parser serves a whole vector: its buffers are kept)
	void Reset(const string_t &document) {
		ptr = document.GetData();
		end = ptr + document.GetSize();
		token = JsonToken::NONE;
		containers.clear();
	}

	JsonToken Token() const {
		return token;
	}
	bool Failed() const {
		return token == JsonToken::FAILED;
	}
	void Fail() {
		token = JsonToken::FAILED;
	}
	//! The bytes of a name or string between its quotes, or of a number
	const char *TextData() const {
		return text;
	}
	idx_t TextSize() const {
		return text_size;
	}
	//! The string has a backslash
	bool Escaped() const {
		return escaped;
	}

	JsonToken Next() {
		if (token == JsonToken::FAILED) {
			return token;
		}
		return token = Read();
	}
	//! Next(), and whether it is an entry of the container that `close` ends
	bool NextEntry(JsonToken close) {
		Next();
		return token != close && token != JsonToken::FAILED;
	}

	//! From a container's start to its end; other tokens stay
	void SkipChildren() {
		if (token != JsonToken::START_OBJECT && token != JsonToken::START_ARRAY) {
			return;
		}
		auto depth = containers.size();
		while (token != JsonToken::FAILED && containers.size() >= depth) {
			Next();
		}
	}

	//! A name or string, unescaped. A surrogate without its partner becomes its own three-byte sequence, which UTF-8
	//! does not have (HasLoneSurrogate finds it)
	string Decoded() const {
		if (!escaped) {
			return string(text, text_size);
		}
		string out;
		out.reserve(text_size);
		for (idx_t i = 0; i < text_size; i++) {
			if (text[i] != '\\') {
				out += text[i];
				continue;
			}
			switch (char c = text[++i]) {
			case 'b':
				out += '\b';
				break;
			case 't':
				out += '\t';
				break;
			case 'n':
				out += '\n';
				break;
			case 'f':
				out += '\f';
				break;
			case 'r':
				out += '\r';
				break;
			case 'u': {
				auto code = Hex4(text + i + 1);
				i += 4;
				if (code >= 0xD800 && code < 0xDC00 && i + 6 < text_size && text[i + 1] == '\\' && text[i + 2] == 'u') {
					auto low = Hex4(text + i + 3);
					if (low >= 0xDC00 && low < 0xE000) {
						code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
						i += 6;
					}
				}
				AppendCodePoint(out, uint32_t(code));
				break;
			}
			default:
				out += c; // " ' / and the backslash
			}
		}
		return out;
	}

private:
	//! Jackson's StreamReadConstraints
	static constexpr idx_t MAX_DEPTH = 1000;
	static constexpr idx_t MAX_INTEGER_DIGITS = 1000;

	struct Container {
		bool object;
		bool has_entries;
	};

	static int32_t Hex4(const char *digits) {
		int32_t value = 0;
		for (idx_t i = 0; i < 4; i++) {
			char c = digits[i];
			int32_t digit;
			if (c >= '0' && c <= '9') {
				digit = c - '0';
			} else if (c >= 'a' && c <= 'f') {
				digit = c - 'a' + 10;
			} else if (c >= 'A' && c <= 'F') {
				digit = c - 'A' + 10;
			} else {
				return -1;
			}
			value = value * 16 + digit;
		}
		return value;
	}

	static void AppendCodePoint(string &out, uint32_t code) {
		if (code < 0x80) {
			out += char(code);
		} else if (code < 0x800) {
			out += char(0xC0 | (code >> 6));
			out += char(0x80 | (code & 0x3F));
		} else if (code < 0x10000) {
			out += char(0xE0 | (code >> 12));
			out += char(0x80 | ((code >> 6) & 0x3F));
			out += char(0x80 | (code & 0x3F));
		} else {
			out += char(0xF0 | (code >> 18));
			out += char(0x80 | ((code >> 12) & 0x3F));
			out += char(0x80 | ((code >> 6) & 0x3F));
			out += char(0x80 | (code & 0x3F));
		}
	}

	void SkipSpace() {
		if (ptr == end || uint8_t(*ptr) > ' ') {
			return;
		}
		while (ptr != end && (*ptr == ' ' || *ptr == '\n' || *ptr == '\t' || *ptr == '\r')) {
			ptr++;
		}
	}

	JsonToken Read() {
		SkipSpace();
		if (token == JsonToken::FIELD_NAME) {
			return ReadValue();
		}
		if (containers.empty()) {
			// the root value; the callers never read past it
			return ptr == end ? JsonToken::NONE : ReadValue();
		}
		if (ptr == end) {
			return JsonToken::FAILED;
		}
		auto &container = containers.back();
		if (*ptr == (container.object ? '}' : ']')) {
			auto object = container.object;
			ptr++;
			containers.pop_back();
			return object ? JsonToken::END_OBJECT : JsonToken::END_ARRAY;
		}
		if (container.has_entries) {
			if (*ptr != ',') {
				return JsonToken::FAILED;
			}
			ptr++;
			SkipSpace();
		}
		container.has_entries = true;
		if (!container.object) {
			return ReadValue();
		}
		if (ptr == end || (*ptr != '"' && *ptr != '\'') || !ReadString()) {
			return JsonToken::FAILED;
		}
		SkipSpace();
		if (ptr == end || *ptr != ':') {
			return JsonToken::FAILED;
		}
		ptr++;
		return JsonToken::FIELD_NAME;
	}

	JsonToken Open(bool object) {
		if (containers.size() >= MAX_DEPTH) {
			return JsonToken::FAILED;
		}
		ptr++;
		containers.push_back({object, false});
		return object ? JsonToken::START_OBJECT : JsonToken::START_ARRAY;
	}

	JsonToken ReadValue() {
		if (ptr == end) {
			return JsonToken::FAILED;
		}
		switch (*ptr) {
		case '{':
			return Open(true);
		case '[':
			return Open(false);
		case '"':
		case '\'':
			return ReadString() ? JsonToken::STRING : JsonToken::FAILED;
		case 't':
			return ReadWord("true", JsonToken::TRUE_VALUE);
		case 'f':
			return ReadWord("false", JsonToken::FALSE_VALUE);
		case 'n':
			return ReadWord("null", JsonToken::NULL_VALUE);
		default:
			return ReadNumber();
		}
	}

	JsonToken ReadWord(const char *word, JsonToken result) {
		auto size = strlen(word);
		if (idx_t(end - ptr) < size || memcmp(ptr, word, size) != 0) {
			return JsonToken::FAILED;
		}
		ptr += size;
		// no letter, digit or underscore may follow; anything else is judged by the next token
		if (ptr != end && (StringUtil::CharacterIsAlphaNumeric(*ptr) || *ptr == '_' || uint8_t(*ptr) >= 0x80)) {
			return JsonToken::FAILED;
		}
		return result;
	}

	//! From the opening quote past the closing one
	bool ReadString() {
		char quote = *ptr++;
		text = ptr;
		escaped = false;
		for (;; ptr++) {
			// (a local position: the compiler keeps it in a register)
			auto at = ptr;
			auto stop = end;
			while (at != stop && *at != quote && *at != '\\') {
				at++;
			}
			ptr = at;
			if (at == stop) {
				return false;
			}
			if (*at == quote) {
				text_size = idx_t(at - text);
				ptr = at + 1;
				return true;
			}
			escaped = true;
			if (++ptr == end) {
				return false;
			}
			switch (*ptr) {
			case 'b':
			case 't':
			case 'n':
			case 'f':
			case 'r':
			case '"':
			case '\'':
			case '/':
			case '\\':
				break;
			case 'u':
				if (end - ptr < 5 || Hex4(ptr + 1) < 0) {
					return false;
				}
				ptr += 4;
				break;
			default:
				return false;
			}
		}
	}

	idx_t SkipDigits() {
		auto at = ptr;
		while (at != end && IsJsonDigit(*at)) {
			at++;
		}
		auto count = idx_t(at - ptr);
		ptr = at;
		return count;
	}

	JsonToken ReadNumber() {
		text = ptr;
		if (*ptr == '-') {
			ptr++;
		}
		auto first = ptr;
		auto digits = SkipDigits();
		if (digits == 0 || (digits > 1 && *first == '0')) {
			return JsonToken::FAILED;
		}
		bool floating = false;
		if (ptr != end && *ptr == '.') {
			floating = true;
			ptr++;
			if (SkipDigits() == 0) {
				return JsonToken::FAILED;
			}
		}
		if (ptr != end && (*ptr == 'e' || *ptr == 'E')) {
			floating = true;
			ptr++;
			if (ptr != end && (*ptr == '+' || *ptr == '-')) {
				ptr++;
			}
			if (SkipDigits() == 0) {
				return JsonToken::FAILED;
			}
		}
		text_size = idx_t(ptr - text);
		if (!floating && digits > MAX_INTEGER_DIGITS) {
			return JsonToken::FAILED;
		}
		if (containers.empty() && ptr != end && *ptr != ' ' && *ptr != '\t' && *ptr != '\r' && *ptr != '\n') {
			return JsonToken::FAILED; // a root number ends at white space
		}
		return floating ? JsonToken::FLOATING : JsonToken::INTEGER;
	}

	const char *ptr = nullptr;
	const char *end = nullptr;
	JsonToken token = JsonToken::NONE;
	const char *text = nullptr;
	idx_t text_size = 0;
	bool escaped = false;
	vector<Container> containers;
};

bool HasLoneSurrogate(const string &text) {
	for (auto at = text.find('\xED'); at != string::npos; at = text.find('\xED', at + 1)) {
		if (at + 1 < text.size() && uint8_t(text[at + 1]) >= 0xA0) {
			return true;
		}
	}
	return false;
}

//! Jackson's JsonGenerator: separators, names and values. The one over bytes (the result) writes a character outside the
//! basic plane as two \u escapes and cannot take a lone surrogate in raw text; the one over a string buffer (the matches
//! below a wildcard) writes both as they are
class JsonTextWriter {
public:
	explicit JsonTextWriter(bool bytes_p) : bytes(bytes_p) {
	}
	void Reset() {
		out.clear();
		after_name = false;
		entries.assign(1, 0);
	}

	void StartArray() {
		Separate();
		out += '[';
		entries.push_back(0);
	}
	void EndArray() {
		entries.pop_back();
		out += ']';
	}
	void RawValue(const string &text, JsonPullParser &parser) {
		Separate();
		Raw(text, parser);
	}
	void Raw(const string &text, JsonPullParser &parser) {
		if (bytes && HasLoneSurrogate(text)) {
			parser.Fail();
			return;
		}
		out += text;
	}

	//! The parser's string, unescaped
	void RawString(JsonPullParser &parser) {
		if (parser.Escaped()) {
			Raw(parser.Decoded(), parser);
		} else {
			out.append(parser.TextData(), parser.TextSize());
		}
	}

	//! copyCurrentStructure: the parser's value, up to its last token
	void Copy(JsonPullParser &parser) {
		if (parser.Token() == JsonToken::NONE) {
			parser.Fail(); // "No current event to copy"
			return;
		}
		idx_t depth = 0;
		do {
			switch (parser.Token()) {
			case JsonToken::START_OBJECT:
			case JsonToken::START_ARRAY:
				Separate();
				out += parser.Token() == JsonToken::START_OBJECT ? '{' : '[';
				entries.push_back(0);
				depth++;
				break;
			case JsonToken::END_OBJECT:
			case JsonToken::END_ARRAY:
				entries.pop_back();
				out += parser.Token() == JsonToken::END_OBJECT ? '}' : ']';
				depth--;
				break;
			case JsonToken::FIELD_NAME:
				Separate();
				Quoted(parser);
				out += ':';
				after_name = true;
				break;
			case JsonToken::STRING:
				Separate();
				Quoted(parser);
				break;
			case JsonToken::INTEGER:
				Separate();
				if (parser.TextSize() == 2 && memcmp(parser.TextData(), "-0", 2) == 0) {
					out += '0'; // written from an int
				} else {
					out.append(parser.TextData(), parser.TextSize());
				}
				break;
			case JsonToken::FLOATING: {
				Separate();
				auto number = std::strtod(string(parser.TextData(), parser.TextSize()).c_str(), nullptr);
				if (std::isinf(number)) {
					out += number > 0 ? "\"Infinity\"" : "\"-Infinity\""; // QUOTE_NON_NUMERIC_NUMBERS
				} else {
					out += SparkJavaDoubleString(number, false);
				}
				break;
			}
			case JsonToken::TRUE_VALUE:
				Separate();
				out += "true";
				break;
			case JsonToken::FALSE_VALUE:
				Separate();
				out += "false";
				break;
			case JsonToken::NULL_VALUE:
				Separate();
				out += "null";
				break;
			default:
				return;
			}
		} while (depth > 0 && parser.Next() != JsonToken::FAILED);
	}

	string out;

private:
	void Separate() {
		if (after_name) {
			after_name = false;
			return;
		}
		if (entries.back()++ > 0) {
			out += entries.size() == 1 ? ' ' : ',';
		}
	}

	void Quoted(const JsonPullParser &parser) {
		static constexpr const char *HEX = "0123456789ABCDEF";
		auto text = parser.Decoded();
		auto escape = [&](uint32_t unit) {
			out += "\\u";
			for (int shift = 12; shift >= 0; shift -= 4) {
				out += HEX[(unit >> shift) & 0xF];
			}
		};
		out += '"';
		for (idx_t i = 0; i < text.size(); i++) {
			auto c = uint8_t(text[i]);
			if (c == '"' || c == '\\') {
				out += '\\';
				out += char(c);
			} else if (c == '\n') {
				out += "\\n";
			} else if (c == '\t') {
				out += "\\t";
			} else if (c == '\r') {
				out += "\\r";
			} else if (c == '\b') {
				out += "\\b";
			} else if (c == '\f') {
				out += "\\f";
			} else if (c < 0x20) {
				escape(c);
			} else if (bytes && c >= 0xF0 && i + 3 < text.size()) {
				auto code = (uint32_t(c & 0x07) << 18) | (uint32_t(text[i + 1] & 0x3F) << 12) |
				            (uint32_t(text[i + 2] & 0x3F) << 6) | uint32_t(text[i + 3] & 0x3F);
				code -= 0x10000;
				escape(0xD800 + (code >> 10));
				escape(0xDC00 + (code & 0x3FF));
				i += 3;
			} else if (bytes && c == 0xED && i + 2 < text.size() && uint8_t(text[i + 1]) >= 0xA0) {
				escape(0xD000 | (uint32_t(text[i + 1] & 0x3F) << 6) | uint32_t(text[i + 2] & 0x3F));
				i += 2;
			} else {
				out += char(c);
			}
		}
		out += '"';
	}

	bool bytes;
	bool after_name = false;
	//! values written so far, at the root and in every open container
	vector<idx_t> entries {0};
};

//===----------------------------------------------------------------------===//
// Paths
//===----------------------------------------------------------------------===//
struct JsonPathInstruction {
	enum class Type : uint8_t { KEY, NAMED, SUBSCRIPT, WILDCARD, INDEX };
	Type type;
	string name;
	int64_t index;
};
using JsonPathType = JsonPathInstruction::Type;

//! Spark's JsonPathParser: '$' then .* | ['*'] | .name | ['name'] | [*] | [n]. Its scanner skips white space before a
//! string or regular expression, not before a single character
class JsonPathReader {
public:
	explicit JsonPathReader(const string_t &path) : ptr(path.GetData()), end(ptr + path.GetSize()) {
	}

	bool Parse(vector<JsonPathInstruction> &path) {
		if (ptr == end || *ptr != '$') {
			return false;
		}
		ptr++;
		while (Node(path)) {
		}
		SkipSpace();
		return ptr == end;
	}

private:
	void SkipSpace() {
		while (ptr != end && (*ptr == ' ' || (*ptr >= '\t' && *ptr <= '\r'))) {
			ptr++;
		}
	}
	bool Literal(const char *text) {
		auto start = ptr;
		SkipSpace();
		auto size = strlen(text);
		if (idx_t(end - ptr) >= size && memcmp(ptr, text, size) == 0) {
			ptr += size;
			return true;
		}
		ptr = start;
		return false;
	}
	bool Name(vector<JsonPathInstruction> &path, char stop_a, char stop_b) {
		SkipSpace();
		auto start = ptr;
		while (ptr != end && *ptr != stop_a && *ptr != stop_b) {
			ptr++;
		}
		if (ptr == start) {
			return false;
		}
		path.push_back({JsonPathType::KEY, string(), 0});
		path.push_back({JsonPathType::NAMED, string(start, idx_t(ptr - start)), 0});
		return true;
	}
	bool Node(vector<JsonPathInstruction> &path) {
		if (Literal(".*") || Literal("['*']")) {
			path.push_back({JsonPathType::WILDCARD, string(), 0});
			return true;
		}
		auto start = ptr;
		if (ptr != end && *ptr == '.') {
			ptr++;
			if (Name(path, '.', '[')) {
				return true;
			}
			ptr = start;
			return false;
		}
		if (Literal("['")) {
			auto size = path.size();
			if (Name(path, '\'', '?') && Literal("']")) {
				return true;
			}
			path.resize(size);
			ptr = start;
			return false;
		}
		if (ptr == end || *ptr != '[') {
			return false;
		}
		ptr++;
		JsonPathInstruction operand {JsonPathType::WILDCARD, string(), 0};
		if (ptr != end && *ptr == '*') {
			ptr++;
		} else {
			SkipSpace();
			auto digits = ptr;
			while (ptr != end && IsJsonDigit(*ptr)) {
				ptr++;
			}
			if (ptr == digits) {
				ptr = start;
				return false;
			}
			string number(digits, idx_t(ptr - digits));
			operand.type = JsonPathType::INDEX;
			if (!TryCast::Operation(string_t(number), operand.index)) {
				throw InvalidInputException("For input string: \"%s\"", number); // Spark's x.toLong
			}
		}
		if (ptr == end || *ptr != ']') {
			ptr = start;
			return false;
		}
		ptr++;
		path.push_back({JsonPathType::SUBSCRIPT, string(), 0});
		path.push_back(std::move(operand));
		return true;
	}

	const char *ptr;
	const char *end;
};

//! GetJsonObject.evaluatePath
class JsonPathEvaluator {
public:
	JsonPathEvaluator(JsonPullParser &parser_p, const vector<JsonPathInstruction> &path_p)
	    : parser(parser_p), path(path_p) {
	}

	enum class Style : uint8_t { RAW, QUOTED, FLATTEN };

	bool Evaluate(JsonTextWriter &writer, Style style, idx_t at) {
		auto token = parser.Token();
		if (token == JsonToken::FAILED) {
			return false;
		}
		if (at == path.size()) {
			if (token == JsonToken::STRING && style == Style::RAW) {
				writer.RawString(parser);
				return true;
			}
			if (token == JsonToken::START_ARRAY && style == Style::FLATTEN) {
				bool dirty = false;
				while (parser.NextEntry(JsonToken::END_ARRAY)) {
					dirty = Evaluate(writer, style, at) || dirty;
				}
				return dirty;
			}
			writer.Copy(parser);
			return true;
		}
		if (token == JsonToken::START_OBJECT && Is(at, JsonPathType::KEY)) {
			bool dirty = false;
			while (parser.NextEntry(JsonToken::END_OBJECT)) {
				if (dirty) {
					// a match was found: the other fields are only read past
					parser.Next();
					parser.SkipChildren();
				} else {
					dirty = Evaluate(writer, style, at + 1);
				}
			}
			return dirty;
		}
		if (token == JsonToken::START_ARRAY && Is(at, JsonPathType::SUBSCRIPT)) {
			if (Is(at + 1, JsonPathType::WILDCARD)) {
				return Wildcard(writer, style, at);
			}
			// one element: quoted when the next step can match several times
			bool several = Is(at + 2, JsonPathType::SUBSCRIPT) && Is(at + 3, JsonPathType::WILDCARD);
			return Element(writer, several ? Style::QUOTED : style, at);
		}
		if (token == JsonToken::FIELD_NAME &&
		    (Is(at, JsonPathType::WILDCARD) || (Is(at, JsonPathType::NAMED) && NameIs(string_t(path[at].name))))) {
			auto value = parser.Next();
			if (path[at].type == JsonPathType::NAMED && value == JsonToken::NULL_VALUE) {
				return false;
			}
			return Evaluate(writer, style, at + 1);
		}
		parser.SkipChildren();
		return false;
	}

	bool NameIs(const string_t &name) const {
		if (!parser.Escaped()) {
			return parser.TextSize() == name.GetSize() && memcmp(parser.TextData(), name.GetData(), name.GetSize()) == 0;
		}
		return parser.Decoded() == name.GetString();
	}

private:
	bool Is(idx_t at, JsonPathType type) const {
		return at < path.size() && path[at].type == type;
	}

	bool Elements(JsonTextWriter &writer, Style style, idx_t at) {
		writer.StartArray();
		bool dirty = false;
		while (parser.NextEntry(JsonToken::END_ARRAY)) {
			dirty = Evaluate(writer, style, at) || dirty;
		}
		writer.EndArray();
		return dirty;
	}

	bool Wildcard(JsonTextWriter &writer, Style style, idx_t at) {
		if (Is(at + 2, JsonPathType::SUBSCRIPT) && Is(at + 3, JsonPathType::WILDCARD)) {
			// Hive's double wildcard, which does not keep the structure
			return Elements(writer, Style::FLATTEN, at + 4);
		}
		if (style == Style::QUOTED) {
			return Elements(writer, Style::QUOTED, at + 2);
		}
		// one match is written without the array around it
		JsonTextWriter matches(false);
		matches.StartArray();
		idx_t count = 0;
		while (parser.NextEntry(JsonToken::END_ARRAY)) {
			count += Evaluate(matches, style == Style::RAW ? Style::QUOTED : style, at + 2);
		}
		matches.EndArray();
		if (count > 1) {
			writer.RawValue(matches.out, parser);
		} else if (count == 1) {
			writer.RawValue(matches.out.substr(1, matches.out.size() - 2), parser);
		}
		return count > 0;
	}

	bool Element(JsonTextWriter &writer, Style style, idx_t at) {
		parser.Next();
		for (int64_t i = path[at + 1].index;; i--) {
			if (parser.Token() == JsonToken::END_ARRAY || parser.Failed()) {
				return false;
			}
			if (i == 0) {
				break;
			}
			parser.SkipChildren();
			parser.Next();
		}
		bool dirty = Evaluate(writer, style, at + 2);
		while (parser.NextEntry(JsonToken::END_ARRAY)) {
			parser.SkipChildren();
		}
		return dirty;
	}

	JsonPullParser &parser;
	const vector<JsonPathInstruction> &path;
};

//===----------------------------------------------------------------------===//
// Kernels
//===----------------------------------------------------------------------===//

//! get_json_object(json, path)
void GetJsonObjectKernel(DataChunk &args, ExpressionState &, Vector &result) {
	// the path is almost always one literal: parsed again only when it changes
	bool have_path = false, valid_path = false;
	string path_text;
	vector<JsonPathInstruction> path;
	JsonPullParser parser;
	JsonTextWriter writer(true);
	JsonPathEvaluator evaluator(parser, path);
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(),
	    [&](string_t document, string_t path_value) -> optional<string_t> {
		    if (!have_path || path_value.GetSize() != path_text.size() ||
		        memcmp(path_value.GetData(), path_text.data(), path_text.size()) != 0) {
			    path.clear();
			    valid_path = JsonPathReader(path_value).Parse(path);
			    path_text = path_value.GetString();
			    have_path = true;
		    }
		    if (!valid_path) {
			    return {};
		    }
		    parser.Reset(document);
		    parser.Next();
		    writer.Reset();
		    bool matched = evaluator.Evaluate(writer, JsonPathEvaluator::Style::RAW, 0);
		    if (!matched || parser.Failed()) {
			    return {};
		    }
		    return StringVector::AddString(result, writer.out);
	    });
}

//! One column of json_tuple(json, key, ...): the last member of that name with a value that is not null
void JsonTupleFieldKernel(DataChunk &args, ExpressionState &, Vector &result) {
	JsonPullParser parser;
	JsonTextWriter writer(true);
	vector<JsonPathInstruction> whole_value;
	JsonPathEvaluator evaluator(parser, whole_value);
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t document, string_t key) -> optional<string_t> {
		    parser.Reset(document);
		    if (parser.Next() != JsonToken::START_OBJECT) {
			    return {};
		    }
		    writer.Reset();
		    bool found = false;
		    while (parser.NextEntry(JsonToken::END_OBJECT)) {
			    bool match = evaluator.NameIs(key);
			    if (parser.Next() != JsonToken::NULL_VALUE && match) {
				    writer.Reset();
				    evaluator.Evaluate(writer, JsonPathEvaluator::Style::RAW, 0);
				    found = true;
			    }
			    parser.SkipChildren();
		    }
		    if (!found || parser.Failed()) {
			    return {};
		    }
		    return StringVector::AddString(result, writer.out);
	    });
}

void JsonArrayLengthKernel(DataChunk &args, ExpressionState &, Vector &result) {
	JsonPullParser parser;
	UnaryExecutor::Execute<string_t, int32_t>(args.data[0], result, args.size(), [&](string_t document) -> optional<int32_t> {
		parser.Reset(document);
		if (parser.Next() != JsonToken::START_ARRAY) {
			return {};
		}
		int32_t length = 0;
		while (parser.NextEntry(JsonToken::END_ARRAY)) {
			parser.SkipChildren();
			length++;
		}
		if (parser.Failed()) {
			return {};
		}
		return length;
	});
}

void JsonObjectKeysKernel(DataChunk &args, ExpressionState &, Vector &result) {
	vector<string> keys;
	JsonPullParser parser;
	UnaryExecutor::Execute<string_t, list_entry_t>(
	    args.data[0], result, args.size(), [&](string_t document) -> optional<list_entry_t> {
		    parser.Reset(document);
		    if (parser.Next() != JsonToken::START_OBJECT) {
			    return {};
		    }
		    keys.clear();
		    while (parser.NextEntry(JsonToken::END_OBJECT)) {
			    keys.push_back(parser.Decoded());
			    parser.Next();
			    parser.SkipChildren();
		    }
		    if (parser.Failed()) {
			    return {};
		    }
		    auto offset = ListVector::GetListSize(result);
		    ListVector::Reserve(result, offset + keys.size());
		    auto &child = ListVector::GetChildMutable(result);
		    auto data = FlatVector::GetDataMutable<string_t>(child);
		    for (idx_t i = 0; i < keys.size(); i++) {
			    auto &key = keys[i];
			    if (HasLoneSurrogate(key)) {
				    // Java's String.getBytes writes a lone surrogate as a question mark
				    string replaced;
				    for (idx_t k = 0; k < key.size(); k++) {
					    if (key[k] == '\xED' && k + 2 < key.size() && uint8_t(key[k + 1]) >= 0xA0) {
						    replaced += '?';
						    k += 2;
					    } else {
						    replaced += key[k];
					    }
				    }
				    key = std::move(replaced);
			    }
			    data[offset + i] = StringVector::AddString(child, key);
		    }
		    ListVector::SetListSize(result, offset + keys.size());
		    return list_entry_t(offset, keys.size());
	    });
}

} // namespace

void RegisterSparkJsonPath(ExtensionLoader &loader) {
	auto text = LogicalType::VARCHAR;
	// an index past BIGINT in the path is an error. SPECIAL_HANDLING (the executor still makes a NULL input NULL): DuckDB's
	// binder would fold a call over a NULL constant document to NULL and drop the path, which Spark's ConstantFolding folds
	ScalarFunction get_json_object(Identifier("get_json_object_impl"), {text, text}, text, GetJsonObjectKernel);
	get_json_object.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	RegisterFallible(loader, std::move(get_json_object));
	loader.RegisterFunction(ScalarFunction(Identifier("json_tuple_field_impl"), {text, text}, text, JsonTupleFieldKernel));
	loader.RegisterFunction(
	    ScalarFunction(Identifier("json_array_length_impl"), {text}, LogicalType::INTEGER, JsonArrayLengthKernel));
	loader.RegisterFunction(
	    ScalarFunction(Identifier("json_object_keys_impl"), {text}, LogicalType::LIST(text), JsonObjectKeysKernel));
}

} // namespace duckdb
