//===----------------------------------------------------------------------===//
// Spark lexical rules and token-stream rewrites.
//
// 1. A pre-scan applies Spark's string rules ('...' and "..." strings, backslash escapes, r'raw'
//    strings, adjacent literals concatenate). Each Spark string is masked to a same-length plain
//    '...' string so DuckDB's tokenizer sees a simple literal at the same offsets; afterwards the
//    token text is replaced by the canonical DuckDB literal of the Spark value. DuckDB's $tag$...$tag$ and
//    E'...' strings are skipped as DuckDB reads them (spark_strict rejects them after tokenizing).
// 2. Token rewrites handle Spark syntax that is pure sugar over DuckDB syntax: typed numeric
//    literals (10L, 1.5BD), '!' for NOT, SORT/CLUSTER/DISTRIBUTE BY, LEFT SEMI/ANTI, MINUS,
//    WITH ROLLUP/CUBE, LATERAL VIEW, table options (USING, TBLPROPERTIES, ...), INSERT OVERWRITE,
//    CACHE/UNCACHE/REFRESH, Spark SET commands, ALTER TABLE ADD COLUMNS, ...
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"
#include "spark_catalog.hpp"
#include "spark_files.hpp"
#include <regex>
#include <cmath>
#include <cstdlib>

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/parser/peg/matcher_token.hpp"

namespace duckdb {

namespace {

bool IsIdentChar(char c) {
	return StringUtil::CharacterIsAlphaNumeric(c) || c == '_';
}

bool IsWordStart(char c) {
	return StringUtil::CharacterIsAlpha(c) || c == '_' || (unsigned char)c >= 0x80;
}

bool IsWordChar(char c) {
	return IsIdentChar(c) || c == '$' || (unsigned char)c >= 0x80;
}

bool IsDollarTagChar(char c) {
	return IsIdentChar(c) || (unsigned char)c >= 0x80;
}

void AppendUTF8(string &out, uint32_t cp) {
	if (cp < 0x80) {
		out += char(cp);
	} else if (cp < 0x800) {
		out += char(0xC0 | (cp >> 6));
		out += char(0x80 | (cp & 0x3F));
	} else if (cp < 0x10000) {
		out += char(0xE0 | (cp >> 12));
		out += char(0x80 | ((cp >> 6) & 0x3F));
		out += char(0x80 | (cp & 0x3F));
	} else {
		out += char(0xF0 | (cp >> 18));
		out += char(0x80 | ((cp >> 12) & 0x3F));
		out += char(0x80 | ((cp >> 6) & 0x3F));
		out += char(0x80 | (cp & 0x3F));
	}
}

bool IsHex(char c) {
	return StringUtil::CharacterIsHex(c);
}

//! Spark's ParserUtils.unescapeSQLString (escapedStringLiterals = false)
string SparkUnescape(const string &s) {
	string out;
	idx_t n = s.size();
	for (idx_t i = 0; i < n; i++) {
		char c = s[i];
		if (c != '\\' || i + 1 >= n) {
			out += c;
			continue;
		}
		char next = s[i + 1];
		if (next == 'u' && i + 5 < n && IsHex(s[i + 2]) && IsHex(s[i + 3]) && IsHex(s[i + 4]) &&
		    IsHex(s[i + 5])) {
			uint32_t cp = std::stoul(s.substr(i + 2, 4), nullptr, 16);
			AppendUTF8(out, cp);
			i += 5;
			continue;
		}
		if (i + 3 < n && next >= '0' && next <= '3' && s[i + 2] >= '0' && s[i + 2] <= '7' && s[i + 3] >= '0' &&
		    s[i + 3] <= '7') {
			out += char((next - '0') * 64 + (s[i + 2] - '0') * 8 + (s[i + 3] - '0'));
			i += 3;
			continue;
		}
		switch (next) {
		case '0':
			out += '\0';
			break;
		case 'b':
			out += '\b';
			break;
		case 'n':
			out += '\n';
			break;
		case 'r':
			out += '\r';
			break;
		case 't':
			out += '\t';
			break;
		case 'Z':
			out += '\x1A';
			break;
		case '%':
			out += "\\%";
			break;
		case '_':
			out += "\\_";
			break;
		default:
			if (next == '{' && !out.empty() && out.back() == '$') {
				out += ESCAPED_BRACE;
			}
			out += next;
			break;
		}
		i++;
	}
	return out;
}

string DuckStringLiteral(const string &value) {
	return "'" + StringUtil::Replace(value, "'", "''") + "'";
}

struct SparkLexResult {
	string masked;
	idx_t unterminated_string = DConstants::INVALID_INDEX;
	//! offset of a masked literal -> its Spark value
	unordered_map<idx_t, string> strings;
};

thread_local int lex_flags = 0;

SparkLexResult PreScan(const string &sql, bool strict) {
	const bool escaped_literals = (lex_flags & SPARK_LEX_ESCAPED_STRING_LITERALS) != 0;
	const bool quoted_identifiers = (lex_flags & SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS) != 0;
	SparkLexResult result;
	result.masked = sql;
	idx_t n = sql.size();
	idx_t i = 0;
	idx_t last_string_start = DConstants::INVALID_INDEX;
	idx_t last_string_end = DConstants::INVALID_INDEX;
	bool first = true, config_assignment = false, first_config_token = false, after_set_time = false;
	idx_t config_key_start = 0;
	while (i < n) {
		char c = sql[i];
		if (c == '-' && i + 1 < n && sql[i + 1] == '-') {
			while (i < n && sql[i] != '\r' && sql[i] != '\n') {
				if (sql[i] == '\\' && i + 1 < n && sql[i + 1] == '\n') {
					// Spark's SIMPLE_COMMENT consumes backslash-LF, so DuckDB must not see that LF.
					result.masked[i + 1] = ' ';
					i += 2;
				} else {
					i++;
				}
			}
			continue;
		}
		if (c == '/' && i + 1 < n && sql[i + 1] == '*') {
			idx_t depth = 0;
			while (i < n) {
				if (sql[i] == '/' && i + 1 < n && sql[i + 1] == '*') {
					depth++;
					i += 2;
				} else if (sql[i] == '*' && i + 1 < n && sql[i + 1] == '/') {
					depth--;
					i += 2;
					if (depth == 0) {
						break;
					}
				} else {
					i++;
				}
			}
			continue;
		}
		if (StringUtil::CharacterIsSpace(c)) {
			i++;
			continue;
		}
		if (c == ';') {
			first = true;
			config_assignment = false;
			i++;
			continue;
		}
		if (first) {
			config_assignment = strict && i + 3 <= n && StringUtil::CIEquals(sql.substr(i, 3), "SET") &&
			                    (i + 3 == n || !IsWordChar(sql[i + 3]));
			first_config_token = config_assignment;
			after_set_time = false;
			first = false;
		} else if (first_config_token || after_set_time) {
			idx_t end = i;
			while (end < n && IsWordChar(sql[end])) {
				end++;
			}
			// current_dialect goes to DuckDB, and SET TIME ZONE takes an expression.
			auto key = sql.substr(i, end - i);
			if (first_config_token) {
				first_config_token = false;
				config_key_start = i;
				config_assignment = !StringUtil::CIEquals(key, "current_dialect");
				after_set_time = StringUtil::CIEquals(key, "TIME");
			} else {
				after_set_time = false;
				config_assignment = !StringUtil::CIEquals(key, "ZONE");
			}
		}
		if (config_assignment && c == '=') {
			// SET key=value stores text, not an expression. In particular a quote in its value cannot
			// escape a statement boundary. Backquoted values can contain ';' and are handled below.
			config_assignment = false;
			idx_t start = i + 1;
			while (start < n && StringUtil::CharacterIsSpace(sql[start])) {
				start++;
			}
			if (start < n && sql[start] != '`' && sql[start] != ';') {
				auto end = sql.find(';', start);
				// a ';' inside a string literal of the value ('a;b', 'a'';', concat('a', ';'), E'a;b'), before the first
				// ';' outside one: literals as Spark's lexer reads them (backslash escapes); a quote inside a word
				// (it's) starts none
				bool semicolon_in_literal = false;
				idx_t close = string::npos;
				for (idx_t k = start; k < n && sql[k] != ';'; k++) {
					auto ch = sql[k];
					if (ch != '\'' && ch != '"') {
						continue;
					}
					bool prefixed = k >= 1 && (sql[k - 1] == 'E' || sql[k - 1] == 'e' || sql[k - 1] == 'r' ||
					                           sql[k - 1] == 'R' || sql[k - 1] == 'X' || sql[k - 1] == 'x');
					auto word_before = [&](idx_t at) { return at >= 1 && IsWordChar(sql[at - 1]); };
					if (word_before(k) && !(prefixed && !word_before(k - 1))) {
						continue;
					}
					idx_t m = k + 1;
					for (; m < n && sql[m] != ch; m++) {
						if (sql[m] == '\\') {
							m++;
						} else if (sql[m] == ';') {
							semicolon_in_literal = true;
						}
					}
					if (m >= n) {
						break;
					}
					close = m;
					k = m;
					if (semicolon_in_literal) {
						break;
					}
				}
				if (semicolon_in_literal && close != string::npos) {
					// a quoted value with a ';' inside ('a;b'): Spark parses the whole input as one SET, whose value
					// may hold a ';' only in backquotes (SparkSqlAstBuilder.visitSetConfiguration)
					auto key = sql.substr(config_key_start, i - config_key_start);
					StringUtil::Trim(key);
					if (!key.empty() && key[0] == '`') {
						auto bare = key.size() >= 2 ? key.substr(1, key.size() - 2) : key;
						auto value = sql.substr(start, close + 1 - start);
						throw ParserException(QueryLocation(start, close + 1 - start),
						                      "[INVALID_PROPERTY_VALUE] \"%s\" is an invalid property value, please use "
						                      "quotes, e.g. SET \"%s\"=\"%s\"",
						                      value, bare, value);
					}
					throw ParserException(
					    QueryLocation(config_key_start, i - config_key_start),
					    "[INVALID_SET_SYNTAX] Expected format is 'SET', 'SET key', or 'SET key=value'. If you want to "
					    "include special characters in key, or include semicolon in value, please use backquotes, e.g., "
					    "SET `key`=`value`.");
				}
				i = end == string::npos ? n : end;
				// RewriteStatement reads from this token's source offset to the semicolon.
				// A single-byte placeholder is never a quoted identifier (not even for SET k="").
				result.masked[start] = 'x';
				std::fill(result.masked.begin() + start + 1, result.masked.begin() + i, ' ');
				continue;
			}
		}
		if (c == '`') {
			i++;
			while (i < n) {
				if (sql[i] == '`') {
					if (i + 1 < n && sql[i + 1] == '`') {
						i += 2;
						continue;
					}
					break;
				}
				i++;
			}
			i++;
			continue;
		}
		if (IsWordStart(c)) {
			// a word (DuckDB allows '$' after the first character): a '$' inside it does not start a dollar quote
			while (i < n && IsWordChar(sql[i])) {
				i++;
			}
			continue;
		}
		if (c == '$') {
			// DuckDB dollar-quoted string $tag$...$tag$ ($1 is a parameter): the body is not Spark-lexed
			idx_t tag_end = i + 1;
			while (tag_end < n && sql[tag_end] != '$' && IsDollarTagChar(sql[tag_end])) {
				tag_end++;
			}
			if (i + 1 >= n || StringUtil::CharacterIsDigit(sql[i + 1]) || tag_end >= n || sql[tag_end] != '$') {
				i++;
				continue;
			}
			auto marker = sql.substr(i, tag_end + 1 - i);
			auto close = sql.find(marker, tag_end + 1);
			if (close == string::npos) {
				// unterminated: leave it to the DuckDB tokenizer to report
				break;
			}
			i = close + marker.size();
			last_string_end = DConstants::INVALID_INDEX;
			continue;
		}
		if (c == '\'' && i >= 1 && (sql[i - 1] == 'E' || sql[i - 1] == 'e') && (i < 2 || !IsWordChar(sql[i - 2]))) {
			// DuckDB E'...' escape string: backslash escapes and '' quotes, kept as DuckDB reads it
			idx_t j = i + 1;
			bool terminated = false;
			while (j < n) {
				if (sql[j] == '\\') {
					j += 2;
					continue;
				}
				if (sql[j] == '\'') {
					if (j + 1 < n && sql[j + 1] == '\'') {
						j += 2;
						continue;
					}
					terminated = true;
					break;
				}
				j++;
			}
			if (!terminated) {
				break;
			}
			i = j + 1;
			last_string_end = DConstants::INVALID_INDEX;
			continue;
		}
		if (c == '\'' || c == '"') {
			bool prefix_ok = i >= 1 && (i < 2 || !IsWordChar(sql[i - 2]));
			bool raw = prefix_ok && (sql[i - 1] == 'r' || sql[i - 1] == 'R');
			bool hex = prefix_ok && c == '\'' && (sql[i - 1] == 'x' || sql[i - 1] == 'X');
			idx_t j = i + 1;
			bool terminated = false;
			while (j < n) {
				if (!raw && !hex && sql[j] == '\\') {
					j += 2;
					continue;
				}
				if (sql[j] == c) {
					terminated = true;
					break;
				}
				j++;
			}
			if (!terminated) {
				if (!raw && !hex) {
					result.unterminated_string = i;
				}
				break;
			}
			if (hex) {
				// X'...' with a character that is not a hex digit: Spark's parser rejects the binary literal
				auto content = sql.substr(i + 1, j - i - 1);
				for (auto ch : content) {
					if (!IsHex(ch)) {
						throw ParserException(QueryLocation(i - 1, j - i + 2),
						                      "[INVALID_TYPED_LITERAL] The value of the typed literal \"X\" is invalid: "
						                      "'%s'.",
						                      content);
					}
				}
			}
			if (!hex && !raw && c == '"' && quoted_identifiers &&
			    sql.find('`', i + 1) > j) {
				// spark.sql.ansi.doubleQuotedIdentifiers: the DuckDB tokenizer reads a backquoted identifier
				result.masked[i] = '`';
				result.masked[j] = '`';
				i = j + 1;
				last_string_end = DConstants::INVALID_INDEX;
				continue;
			}
			if (!hex) {
				idx_t start = raw ? i - 1 : i;
				auto content = sql.substr(i + 1, j - i - 1);
				string value;
				if (escaped_literals) {
					// spark.sql.parser.escapedStringLiterals: Spark takes the token's text without its first and last
					// character, so a raw literal r'x' keeps its opening quote ('x)
					value = raw ? string(1, c) + content : content;
				} else {
					value = raw ? content : SparkUnescape(content);
				}
				if (last_string_end != DConstants::INVALID_INDEX && last_string_end + 1 == start) {
					// directly adjacent to the previous literal: extend that one so the DuckDB tokenizer does not
					// read the quotes in between as an escaped quote
					result.strings[last_string_start] += value;
					for (idx_t k = last_string_end; k < j; k++) {
						result.masked[k] = 'x';
					}
					result.masked[j] = '\'';
				} else {
					result.strings[start] = value;
					result.masked[start] = '\'';
					for (idx_t k = start + 1; k < j; k++) {
						result.masked[k] = 'x';
					}
					result.masked[j] = '\'';
					last_string_start = start;
				}
				last_string_end = j;
			}
			i = j + 1;
			continue;
		}
		i++;
	}
	return result;
}

//! Tokenizes against the masked SQL while every token callback goes to the caller's behavior.
//! The tokenizer appends some tokens to the behavior's vector itself (operators, the terminator) and hands others to
//! PushToken, so both must land in one vector, in order. Since DuckDB v2.0.1 each behavior owns its vector: this one
//! holds the caller's vector while tokenizing and lends it back for every forwarded callback.
class ForwardingBehavior final : public TokenizerBehavior {
public:
	ForwardingBehavior(const SparkLexResult &lex, TokenizerBehavior &inner_p)
	    : TokenizerBehavior(lex.masked), inner(inner_p), unterminated_string(lex.unterminated_string) {
		std::swap(tokens, inner.tokens);
	}
	~ForwardingBehavior() override {
		std::swap(tokens, inner.tokens);
	}
	void PushToken(idx_t start, idx_t end, TokenType type, bool unterminated) override {
		Lend lend(*this);
		if (type == TokenType::IDENTIFIER && end == start + 2 && inner.sql[start] == '`' && inner.sql[start + 1] == '`') {
			// Spark's empty identifier ``: the placeholder name (DuckDB rejects a zero-length quoted identifier)
			inner.TokenizerBehavior::PushToken(start, end, type, unterminated);
			auto &token = inner.tokens.back();
			token.text = string("`") + SPARK_EMPTY_NAME + "`";
			token.length = 2;
			return;
		}
		inner.PushToken(start, end, type, unterminated);
	}
	void OnStatementEnd(idx_t pos) override {
		Lend lend(*this);
		inner.OnStatementEnd(pos);
	}
	void OnLastToken(const Tokenizer &tokenizer, TokenizeState state, string last_word, idx_t last_pos) override {
		Lend lend(*this);
		if (last_pos == unterminated_string &&
		    (state == TokenizeState::STRING_LITERAL || state == TokenizeState::QUOTED_IDENTIFIER)) {
			try {
				inner.OnLastToken(tokenizer, TokenizeState::STRING_LITERAL, inner.sql.substr(last_pos), last_pos);
			} catch (const ParserException &) {
				throw ParserException(QueryLocation(last_pos, 1),
				                      "[PARSE_SYNTAX_ERROR] Unterminated string literal");
			}
			return;
		}
		inner.OnLastToken(tokenizer, state, inner.sql.substr(last_pos), last_pos);
	}
	TokenType GetTerminator() const override {
		return inner.GetTerminator();
	}

private:
	//! Gives the token vector to the caller's behavior for the duration of one callback (also when it throws)
	struct Lend {
		explicit Lend(ForwardingBehavior &owner_p) : owner(owner_p) {
			std::swap(owner.tokens, owner.inner.tokens);
		}
		~Lend() {
			std::swap(owner.tokens, owner.inner.tokens);
		}
		ForwardingBehavior &owner;
	};

	TokenizerBehavior &inner;
	idx_t unterminated_string;
};

} // namespace

//! The keywords Spark 3.5 rejects as an identifier under ANSI mode with spark.sql.ansi.enforceReservedKeywords (the
//! keywords outside its ansiNonReserved list; found by asking Spark which words it rejects as an alias and as a column)
bool SparkAnsiReservedKeyword(const string &upper) {
	static const unordered_set<string> RESERVED = {
	    "ALL", "AND", "ANY", "AS", "AUTHORIZATION", "BOTH", "CASE", "CAST", "CHECK", "COLLATE", "COLUMN", "CONSTRAINT",
	    "CREATE", "CROSS", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER", "DISTINCT", "ELSE",
	    "END", "ESCAPE", "EXCEPT", "FALSE", "FETCH", "FILTER", "FOR", "FOREIGN", "FROM", "FULL", "GRANT", "GROUP",
	    "HAVING", "IN", "INNER", "INTERSECT", "INTO", "IS", "JOIN", "LATERAL", "LEADING", "LEFT", "NATURAL", "NULL",
	    "OFFSET", "ON", "ONLY", "OR", "ORDER", "OUTER", "OVERLAPS", "PERCENTILE_CONT", "PERCENTILE_DISC", "PRIMARY",
	    "REFERENCES", "RIGHT", "SELECT", "SESSION_USER", "SOME", "TABLE", "THEN", "TIME", "TO", "TRAILING", "UNION",
	    "UNIQUE", "UNKNOWN", "USER", "USING", "WHEN", "WHERE", "WITH", "WITHIN"};
	return RESERVED.count(upper) > 0;
}

int SparkCurrentLexFlags() {
	return lex_flags;
}

//! spark_strict: double-quoted texts in name positions of the last tokenized SQL (offset, source text); whether one
//! is an error depends on spark.sql.ansi.doubleQuotedIdentifiers, which the statement's post-step reads
static thread_local vector<pair<idx_t, string>> pending_quoted_names;

//! ${...} references outside string literals of the last tokenized SQL (offset of the `$`, length to the `}`)
static thread_local vector<pair<idx_t, idx_t>> pending_variables;

//! the source spans [start, end) of the statements of the last tokenized SQL
static thread_local vector<pair<idx_t, idx_t>> statement_spans;

//! The pending state of each tokenized SQL text, keyed by the text the tokens index into (the ParseIterator's string,
//! which TokenIterator::Source() returns while its statements are transformed) and its size. A statement that runs
//! while a multi-statement text is transformed can parse other SQL (a PRAGMA's query, a view's definition): it gets
//! its own entry, so the later statements of the outer text keep theirs. Few texts are in flight at once; an entry is
//! replaced when its text is tokenized again and the oldest is dropped past the limit.
struct SparkPendingState {
	const string *source = nullptr;
	//! the text's buffer and size as well: a dead text's address reused by another text that this tokenizer did not
	//! tokenize (a statement after SET current_dialect in the same input) is not mistaken for it
	const char *data = nullptr;
	idx_t size = 0;
	//! the order in which the texts were tokenized (SparkPendingStateGuard drops the ones after its own)
	idx_t sequence = 0;
	vector<pair<idx_t, string>> names;
	vector<pair<idx_t, idx_t>> variables;
	vector<pair<idx_t, idx_t>> spans;
};
static thread_local vector<SparkPendingState> pending_states;
static thread_local idx_t pending_sequence = 0;
static constexpr idx_t MAX_PENDING_STATES = 16;

//! (the entry found moves to the back: the oldest entry, dropped past the limit, is one no text in flight looked up last)
static const SparkPendingState *PendingStateOf(const string *source) {
	if (!source) {
		return nullptr;
	}
	for (idx_t i = 0; i < pending_states.size(); i++) {
		auto &state = pending_states[i];
		if (state.source == source && state.data == source->data() && state.size == source->size()) {
			if (i + 1 < pending_states.size()) {
				std::rotate(pending_states.begin() + NumericCast<int64_t>(i),
				            pending_states.begin() + NumericCast<int64_t>(i + 1), pending_states.end());
			}
			return &pending_states.back();
		}
	}
	return nullptr;
}

static void ForgetPendingState(const string *source) {
	for (idx_t i = 0; i < pending_states.size(); i++) {
		if (pending_states[i].source == source) {
			pending_states.erase(pending_states.begin() + NumericCast<int64_t>(i));
			return;
		}
	}
}

//! file the lists the last tokenize filled under its text (none when it found nothing pending)
static void StorePendingState(const string &source) {
	ForgetPendingState(&source);
	if (pending_quoted_names.empty() && pending_variables.empty() && statement_spans.empty()) {
		return;
	}
	if (pending_states.size() >= MAX_PENDING_STATES) {
		pending_states.erase(pending_states.begin());
	}
	SparkPendingState state;
	state.source = &source;
	state.data = source.data();
	state.size = source.size();
	state.sequence = ++pending_sequence;
	state.names = std::move(pending_quoted_names);
	state.variables = std::move(pending_variables);
	state.spans = std::move(statement_spans);
	pending_states.push_back(std::move(state));
	pending_quoted_names.clear();
	pending_variables.clear();
	statement_spans.clear();
}

//! the statement whose span starts at start (spans are recorded in source order, only for SQL with a `${` and for
//! statements with a star argument, f(*))
bool SparkStatementSpan(const string *source, idx_t start, idx_t &end) {
	auto state = PendingStateOf(source);
	if (!state) {
		return false;
	}
	auto &spans = state->spans;
	auto it = std::lower_bound(spans.begin(), spans.end(), start,
	                           [](const pair<idx_t, idx_t> &span, idx_t offset) { return span.first < offset; });
	if (it == spans.end() || it->first != start) {
		return false;
	}
	end = it->second;
	return true;
}

bool SparkEnclosingStatementSpan(const string *source, idx_t offset, idx_t &start, idx_t &end) {
	auto state = PendingStateOf(source);
	if (!state) {
		return false;
	}
	for (auto &span : state->spans) {
		if (span.first <= offset && offset < span.second) {
			start = span.first;
			end = span.second;
			return true;
		}
	}
	return false;
}

//! the number of non-empty statements in the last tokenized SQL
static thread_local idx_t tokenized_statements = 0;

idx_t SparkTokenizedStatements() {
	return tokenized_statements;
}

vector<pair<idx_t, idx_t>> SparkPendingVariables(const string *source, idx_t start, idx_t end) {
	vector<pair<idx_t, idx_t>> result;
	auto state = PendingStateOf(source);
	if (!state) {
		return result;
	}
	// (recorded in source order)
	auto &variables = state->variables;
	auto it = std::lower_bound(variables.begin(), variables.end(), start,
	                           [](const pair<idx_t, idx_t> &entry, idx_t offset) { return entry.first < offset; });
	for (; it != variables.end() && it->first < end; ++it) {
		result.push_back(*it);
	}
	return result;
}

bool SparkPendingQuotedName(const string *source, idx_t start, idx_t end, string &text) {
	auto state = PendingStateOf(source);
	if (!state) {
		return false;
	}
	for (auto &entry : state->names) {
		if (entry.first >= start && entry.first < end) {
			text = entry.second;
			return true;
		}
	}
	return false;
}

SparkPendingStateGuard::SparkPendingStateGuard() : sequence(pending_sequence) {
}

SparkPendingStateGuard::~SparkPendingStateGuard() {
	// (Parser::ParseQuery tokenizes a copy of its text, so the inner entries are found by their order, not their text)
	pending_states.erase(std::remove_if(pending_states.begin(), pending_states.end(),
	                                    [&](const SparkPendingState &state) { return state.sequence > sequence; }),
	                     pending_states.end());
}

SparkLexFlagsGuard::SparkLexFlagsGuard(int flags) : previous(lex_flags) {
	lex_flags = flags;
}

SparkLexFlagsGuard::~SparkLexFlagsGuard() {
	lex_flags = previous;
}

namespace {
//! The statement text being tokenized: SET keeps the value as typed (comments, quotes, spacing)
thread_local const string *current_sql = nullptr;

struct CurrentSql {
	explicit CurrentSql(const string &sql) {
		current_sql = &sql;
	}
	~CurrentSql() {
		current_sql = nullptr;
	}
};
} // namespace

bool SparkTokenizer::TokenizeInput(TokenizerBehavior &behavior) const {
	auto lex = PreScan(behavior.sql, strict);
	if (lex.unterminated_string != DConstants::INVALID_INDEX) {
		auto pos = lex.unterminated_string;
		if (strict) {
			// Prefer a backtick: neither an adjacent string nor a native literal prefix such as b
			// can absorb it. Forward the original text and STRING_LITERAL state at EOF.
			lex.masked[pos] = pos > 0 && lex.masked[pos - 1] == '`' ? '\'' : '`';
			std::fill(lex.masked.begin() + pos + 1, lex.masked.end(), 'x');
		} else {
			lex.unterminated_string = DConstants::INVALID_INDEX;
		}
	}
	bool result;
	{
		ForwardingBehavior forwarding(lex, behavior);
		result = Tokenizer::TokenizeInput(forwarding);
	}
	{
		// Spark's lexer reads a run of digits, letters and underscores that is not a number literal (with a type
		// suffix) as an identifier: 0x1F, 1_000, 0b101, 1L2, 1e are column names, which DuckDB reads as numbers. Both
		// dialects: such a name can resolve (a PIVOT output 2012_s, a lateral alias, a lambda variable), where DuckDB's
		// number would be another result (spark-35-expert)
		auto &tokens = behavior.tokens;
		auto word_char = [](char c) { return StringUtil::CharacterIsAlphaNumeric(c) || c == '_'; };
		auto word = [&](const string &text) {
			return !text.empty() && std::all_of(text.begin(), text.end(), word_char);
		};
		bool raw_statement = false; // SET / RESET keep the value as typed (SET spark.executor.memory=2g)
		bool statement_start = true;
		for (idx_t i = 0; i < tokens.size(); i++) {
			auto &token = tokens[i];
			if (token.text == ";") {
				statement_start = true;
				raw_statement = false;
				continue;
			}
			if (statement_start) {
				raw_statement = StringUtil::CIEquals(token.text, "SET") || StringUtil::CIEquals(token.text, "RESET");
				statement_start = false;
			}
			if (raw_statement || token.type != TokenType::NUMBER_LITERAL || !word(token.text)) {
				continue;
			}
			string name = token.text;
			bool digits = name.find_first_not_of("0123456789") == string::npos;
			auto e = name.find_first_of("eE");
			bool exponent = e != string::npos && e > 0 && e + 1 < name.size() &&
			                name.find_first_not_of("0123456789") == e &&
			                name.find_first_not_of("0123456789", e + 1) == string::npos;
			bool identifier = !digits && !exponent;
			if ((digits || exponent) && i + 1 < tokens.size() && tokens[i + 1].offset == token.offset + token.length &&
			    word(tokens[i + 1].text)) {
				auto suffix = StringUtil::Upper(tokens[i + 1].text);
				bool whole = digits && (suffix == "L" || suffix == "S" || suffix == "Y");
				if (!whole && suffix != "D" && suffix != "F" && suffix != "BD") {
					identifier = true;
					name += tokens[i + 1].text;
				}
			}
			if (identifier) {
				// an identifier (a column or an alias: SELECT 1 AS 2012_s); an unknown one is UNRESOLVED_COLUMN at bind
				bool merged = name.size() > token.text.size();
				auto offset = token.offset;
				auto length = name.size();
				token = MatcherToken("\"" + name + "\"", offset, TokenType::IDENTIFIER);
				token.length = length;
				if (merged) {
					tokens.erase(tokens.begin() + NumericCast<int64_t>(i + 1));
				}
			}
		}
	}
	if (strict) {
		// Spark has neither E'...' escape strings nor $$...$$ dollar quoting (checked before Spark strings are rewritten)
		for (auto &token : behavior.tokens) {
			if (token.type != TokenType::STRING_LITERAL || token.text.empty() || token.text[0] == '\'') {
				continue;
			}
			if (token.text[0] == '$') {
				throw ParserException(QueryLocation(token.offset, token.text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '$': Spark SQL does not support "
				                      "dollar-quoted strings");
			}
			if (token.text.size() > 1 && (token.text[0] == 'E' || token.text[0] == 'e') && token.text[1] == '\'') {
				// Spark has no '' escape: E'it''s' is the typed literal E 'it' followed by a second literal 's'
				auto quote = token.text.find("''", 2);
				if (quote != string::npos && quote + 2 < token.text.size()) {
					auto second = token.text.substr(quote + 1);
					throw ParserException(QueryLocation(token.offset + quote + 1, second.size()),
					                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", second);
				}
				throw ParserException(QueryLocation(token.offset, token.text.size()),
				                      "[UNSUPPORTED_TYPED_LITERAL] Literals of the type \"E\" are not supported: Spark "
				                      "SQL does not support E'...' escape strings");
			}
		}
	}
	for (auto &token : behavior.tokens) {
		if (token.type != TokenType::STRING_LITERAL) {
			continue;
		}
		auto entry = lex.strings.find(token.offset);
		if (entry == lex.strings.end()) {
			continue;
		}
		auto length = token.length;
		token = MatcherToken(DuckStringLiteral(entry->second), token.offset, TokenType::STRING_LITERAL);
		token.length = length;
	}
	// a token no rewrite may stretch past the end of its statement: a statement's location (the text a reparse reads)
	// is the extent of its tokens, so it would take in the start of the next statement
	// (one right-to-left pass: the next terminator in token order)
	idx_t next_terminator = NumericLimits<idx_t>::Maximum();
	for (idx_t i = behavior.tokens.size(); i-- > 0;) {
		auto &token = behavior.tokens[i];
		if (token.type == TokenType::TERMINATOR && token.length > 0) {
			next_terminator = token.offset;
		} else if (token.offset < next_terminator && token.offset + token.length > next_terminator) {
			token.length = next_terminator - token.offset;
		}
	}
	static const bool debug_tokens = getenv("SPARK_DIALECT_DEBUG_TOKENS") != nullptr;
	if (debug_tokens) {
		for (auto &token : behavior.tokens) {
			fprintf(stderr, "token type=%d offset=%llu length=%llu text=[%s]\n", int(token.type),
			        (unsigned long long)token.offset, (unsigned long long)token.length, token.text.c_str());
		}
	}
	{
		CurrentSql original(behavior.sql);
		pending_quoted_names.clear();
		pending_variables.clear();
		statement_spans.clear();
		tokenized_statements = 0;
		SparkRewriteTokens(behavior.tokens, strict, lex.unterminated_string != DConstants::INVALID_INDEX);
		StorePendingState(behavior.sql);
	}
	// a rewrite that edited a token's text or type in place left the class of the original, which rules are skipped by
	for (auto &token : behavior.tokens) {
		token.token_class = ComputeMatcherTokenClass(token.type, token.text);
		token.ResetLiteralInfo();
	}
	if (debug_tokens) {
		string joined;
		for (auto &token : behavior.tokens) {
			joined += token.text + " ";
		}
		fprintf(stderr, "rewritten: %s\n", joined.c_str());
	}
	return result;
}

//===----------------------------------------------------------------------===//
// Token rewrites
//===----------------------------------------------------------------------===//
namespace {

using Tokens = vector<MatcherToken>;

//! An unquoted word: a keyword or a plain identifier
inline bool IsWord(const MatcherToken &t) {
	if (t.type == TokenType::KEYWORD) {
		return true;
	}
	return t.type == TokenType::IDENTIFIER && !t.text.empty() && t.text[0] != '"' && t.text[0] != '`';
}

inline bool IsWord(const MatcherToken &t, const char *word) {
	// nearly every call fails on the first letter (compared without its case bit)
	if ((t.text[0] ^ word[0]) & ~0x20) {
		return false;
	}
	// compared in place: CIEquals(string, const char *) would build a string for `word` on every call (hot: every
	// statement's token rewrites ask it millions of times over a corpus)
	return IsWord(t) && StringUtil::CIEquals(t.text.c_str(), t.text.size(), word, strlen(word));
}

inline bool IsOp(const MatcherToken &t, const char *op) {
	if (t.text[0] != op[0]) {
		return false;
	}
	// note: DuckDB's tokenizer types a lone '.' as a number
	return (t.type == TokenType::OPERATOR || t.type == TokenType::TERMINATOR ||
	        (t.type == TokenType::NUMBER_LITERAL && t.text == ".")) &&
	       t.text == op;
}

bool IsEnd(const MatcherToken &t) {
	return t.type == TokenType::TERMINATOR || t.type == TokenType::END_OF_INPUT ||
	       t.type == TokenType::END_OF_INPUT_AUTOCOMPLETE;
}

inline bool WordAt(const Tokens &ts, idx_t i, const char *word) {
	return i < ts.size() && IsWord(ts[i], word);
}

inline bool OpAt(const Tokens &ts, idx_t i, const char *op) {
	return i < ts.size() && IsOp(ts[i], op);
}

//! Does an INSERT's column list start at `i` (not a parenthesized query: `((SELECT ...))`, `(TABLE t)`)?
bool InsertColumnListAt(const Tokens &ts, idx_t i) {
	if (!OpAt(ts, i, "(")) {
		return false;
	}
	while (OpAt(ts, i, "(")) {
		i++;
	}
	return !WordAt(ts, i, "SELECT") && !WordAt(ts, i, "WITH") && !WordAt(ts, i, "VALUES") && !WordAt(ts, i, "FROM") &&
	       !WordAt(ts, i, "TABLE");
}

//! Is the '-' at position i a unary minus (no operand before it)?
bool UnaryMinusAt(const Tokens &ts, idx_t i) {
	if (i == 0) {
		return true;
	}
	auto &prev = ts[i - 1];
	if (prev.type == TokenType::OPERATOR || prev.type == TokenType::TERMINATOR) {
		return prev.text != ")" && prev.text != "]";
	}
	if (prev.type == TokenType::KEYWORD) {
		auto upper = StringUtil::Upper(prev.text);
		return upper != "NULL" && upper != "TRUE" && upper != "FALSE" && upper != "END";
	}
	return false; // a number, string or identifier: binary minus
}

//! Tokens for a snippet of DuckDB SQL, all placed at the given offset.
Tokens Lex(const string &snippet, idx_t offset) {
	// split on spaces; quoted strings in snippets never contain spaces we care about
	Tokens result;
	idx_t i = 0;
	while (i < snippet.size()) {
		if (snippet[i] == ' ') {
			i++;
			continue;
		}
		idx_t j = i;
		TokenType type;
		if (snippet[i] == '\'') {
			j++;
			while (j < snippet.size()) {
				if (snippet[j] == '\'' && (j + 1 >= snippet.size() || snippet[j + 1] != '\'')) {
					break;
				}
				if (snippet[j] == '\'') {
					j++;
				}
				j++;
			}
			j++;
			type = TokenType::STRING_LITERAL;
		} else if (snippet[i] == '"') {
			j++;
			while (j < snippet.size() && snippet[j] != '"') {
				j++;
			}
			j++;
			type = TokenType::IDENTIFIER;
		} else if (StringUtil::CharacterIsDigit(snippet[i])) {
			while (j < snippet.size() && (StringUtil::CharacterIsDigit(snippet[j]) || snippet[j] == '.')) {
				j++;
			}
			type = TokenType::NUMBER_LITERAL;
		} else if (IsIdentChar(snippet[i])) {
			while (j < snippet.size() && IsIdentChar(snippet[j])) {
				j++;
			}
			// snippets spell keywords in upper case
			auto word = snippet.substr(i, j - i);
			type = word == StringUtil::Upper(word) ? TokenType::KEYWORD : TokenType::IDENTIFIER;
		} else if (snippet[i] == ';') {
			j++;
			type = TokenType::TERMINATOR;
		} else {
			// single character operator, or '::'
			j++;
			// two-character operators
			static const char *pairs[] = {"::", ":=", "<=", ">=", "<>", "!=", "==", "->", "||"};
			for (auto pair : pairs) {
				if (j < snippet.size() && snippet[i] == pair[0] && snippet[j] == pair[1]) {
					j++;
					break;
				}
			}
			type = TokenType::OPERATOR;
		}
		MatcherToken token(snippet.substr(i, j - i), offset, type);
		token.length = 0;
		result.push_back(std::move(token));
		i = j;
	}
	return result;
}

//! A ';' that a rewrite adds to split one statement into several. It takes no room in the SQL (length 0), like the
//! tokens of Lex: DuckDB (since v2.0.1) starts each statement's text where the last token of the previous one ends,
//! so a length of 1 would cut the first character off the statement that follows ("NSERT OVERWRITE ...").
MatcherToken InjectedTerminator(idx_t offset) {
	MatcherToken token(";", offset, TokenType::TERMINATOR);
	token.length = 0;
	return token;
}

void Replace(Tokens &ts, idx_t start, idx_t end, Tokens replacement) {
	ts.erase(ts.begin() + NumericCast<int64_t>(start), ts.begin() + NumericCast<int64_t>(end));
	ts.insert(ts.begin() + NumericCast<int64_t>(start), replacement.begin(), replacement.end());
}

void Erase(Tokens &ts, idx_t start, idx_t end) {
	ts.erase(ts.begin() + NumericCast<int64_t>(start), ts.begin() + NumericCast<int64_t>(end));
}

//! Index just past the parenthesised group that starts at ts[i] == '('
idx_t SkipParens(const Tokens &ts, idx_t i) {
	if (!OpAt(ts, i, "(")) {
		return i;
	}
	int64_t depth = 0;
	for (; i < ts.size(); i++) {
		if (IsOp(ts[i], "(")) {
			depth++;
		} else if (IsOp(ts[i], ")")) {
			depth--;
			if (depth == 0) {
				return i + 1;
			}
		} else if (IsEnd(ts[i])) {
			return i;
		}
	}
	return i;
}

string Join(const Tokens &ts, idx_t start, idx_t end, const char *sep = "") {
	string result;
	for (idx_t i = start; i < end; i++) {
		if (i > start) {
			result += sep;
		}
		result += ts[i].text;
	}
	return result;
}

bool GlobalTempAllowed(const Tokens &ts, idx_t i);

//! ts[k] can end an operand: a name, a literal, a closing bracket; not a word that an operand follows (SELECT, AND, OVER)
bool EndsOperand(const Tokens &ts, idx_t k) {
	auto &t = ts[k];
	if (t.type == TokenType::OPERATOR || t.type == TokenType::TERMINATOR) {
		return IsOp(t, ")") || IsOp(t, "]");
	}
	if (!IsWord(t)) {
		return !IsEnd(t) && !IsOp(t, ".");
	}
	static const case_insensitive_set_t BEFORE_OPERAND = {
	    "SELECT", "DISTINCT", "ALL",     "DELETE",  "FROM",     "WHERE",  "BY",     "HAVING",    "ON",      "AND",
	    "OR",     "NOT",      "IN",      "IS",      "LIKE",     "ILIKE",  "RLIKE",  "REGEXP",    "BETWEEN", "DIV",
	    "WHEN",   "THEN",     "ELSE",    "CASE",    "AS",       "OVER",   "WINDOW", "BOTH",      "LEADING", "TRAILING",
	    "USING",  "JOIN",     "INTO",    "SET",     "VALUES",   "LIMIT",  "OFFSET", "ESCAPE",    "COLLATE", "TABLE",
	    "VIEW",   "EXISTS",   "LATERAL", "UNION",   "INTERSECT", "EXCEPT", "ANY",   "SOME",      "TO"};
	return !BEFORE_OPERAND.count(t.text);
}

//! ts[i], the word ARRAY, is a column and ts[i + 1] its subscript, Spark's only reading of array[i] (DuckDB's list literal
//! keeps ARRAY[a, b] and ARRAY[]; after a type it is INT ARRAY[3])
bool IsArrayElement(const Tokens &ts, idx_t i) {
	if (!OpAt(ts, i + 1, "[") || OpAt(ts, i + 2, "]") || (i > 0 && (OpAt(ts, i - 1, ".") || EndsOperand(ts, i - 1)))) {
		return false;
	}
	int64_t depth = 0;
	for (idx_t k = i + 1; k < ts.size(); k++) {
		depth += OpAt(ts, k, "[") || OpAt(ts, k, "(") ? 1 : OpAt(ts, k, "]") || OpAt(ts, k, ")") ? -1 : 0;
		if (depth == 0) {
			return true;
		}
		if (depth == 1 && OpAt(ts, k, ",")) {
			return false;
		}
	}
	return false;
}

//! The word ts[k] as a quoted name, which no later step reads as a keyword
void QuoteName(Tokens &ts, idx_t k) {
	if (!IsWord(ts[k])) {
		return;
	}
	MatcherToken name("`" + ts[k].text + "`", ts[k].offset, TokenType::IDENTIFIER);
	name.length = ts[k].length;
	ts[k] = std::move(name);
}

//! ts[i] after INSERT INTO / OVERWRITE is the keyword TABLE and not a table of that name (INSERT INTO table VALUES (1))
bool IsInsertTableKeyword(const Tokens &ts, idx_t i) {
	if (!WordAt(ts, i, "TABLE") || i + 1 >= ts.size()) {
		return false;
	}
	if (OpAt(ts, i + 1, ".") || OpAt(ts, i + 1, "(")) {
		return false;
	}
	auto starts_source = [&](idx_t k) {
		for (auto word : {"SELECT", "FROM", "WITH", "TABLE", "PARTITION"}) {
			if (WordAt(ts, k, word)) {
				return true;
			}
		}
		return WordAt(ts, k, "VALUES") && k + 1 < ts.size() && !OpAt(ts, k + 1, ".") &&
		       (OpAt(ts, k + 1, "(") || !IsWord(ts[k + 1]));
	};
	// (TABLE select SELECT 1 inserts into `select`, TABLE SELECT 1 into `table`)
	return !starts_source(i + 1) || (!WordAt(ts, i + 1, "WITH") && starts_source(i + 2)) || OpAt(ts, i + 2, ".");
}

//! Names that the rewrites below would read as the start of a clause or a join: a window (OVER from, WINDOW join AS (...)),
//! and the relation of LATERAL VIEW, no option in Spark's grammar (explode(a) left AS b)
void QuoteClauseNames(Tokens &ts, bool strict) {
	static const case_insensitive_set_t WORDS = {
	    "FROM",  "JOIN",  "MINUS",     "LEFT",  "RIGHT", "FULL",   "INNER",  "CROSS",   "NATURAL", "SEMI",  "ANTI",
	    "ON",    "USING", "UNION",     "WHERE", "GROUP", "ORDER",  "HAVING", "LIMIT",   "WINDOW",  "PIVOT", "UNPIVOT",
	    "EXCEPT", "SORT", "INTERSECT", "AS",    "CLUSTER", "DISTRIBUTE", "OFFSET", "LATERAL", "QUALIFY",
	    "OVER"};
	auto clause_word = [&](idx_t k) { return k < ts.size() && IsWord(ts[k]) && WORDS.count(ts[k].text) > 0; };
	for (idx_t i = 0; i + 2 < ts.size(); i++) {
		if (IsWord(ts[i], "OVER") && i > 0 && OpAt(ts, i - 1, ")") && clause_word(i + 1)) {
			// (count(1) over FROM t: the alias `over`)
			if (WordAt(ts, i + 2, "FROM") || WordAt(ts, i + 2, "AS") || OpAt(ts, i + 2, ",") || OpAt(ts, i + 2, ")")) {
				QuoteName(ts, i + 1);
			}
		} else if (IsWord(ts[i], "WINDOW") && clause_word(i + 1) && WordAt(ts, i + 2, "AS") && OpAt(ts, i + 3, "(")) {
			QuoteName(ts, i + 1);
		} else if (IsWord(ts[i], "LATERAL") && WordAt(ts, i + 1, "VIEW")) {
			idx_t k = WordAt(ts, i + 2, "OUTER") ? i + 3 : i + 2;
			while (k < ts.size() && !OpAt(ts, k, "(")) {
				k++;
			}
			if (k >= ts.size()) {
				return;
			}
			k = SkipParens(ts, k);
			// (explode(m) AS left, using)
			for (idx_t name = k; name < ts.size() && (WordAt(ts, name, "AS") || (name > k && OpAt(ts, name, ","))); name += 2) {
				if (clause_word(name + 1) && !(WordAt(ts, name + 1, "AS") && name + 2 < ts.size() && IsWord(ts[name + 2]) &&
				                               !clause_word(name + 2))) {
					QuoteName(ts, name + 1);
				}
			}
			bool last = k + 1 >= ts.size() || OpAt(ts, k + 1, ")");
			// (the lenient dialect takes a join here; with no more than a name after it, it is Spark's table name)
			bool named = WordAt(ts, k, "JOIN") && k + 1 < ts.size() && IsWord(ts[k + 1]) && !clause_word(k + 1) &&
			             (k + 2 >= ts.size() || OpAt(ts, k + 2, ")"));
			bool join = WordAt(ts, k + 1, "JOIN") || WordAt(ts, k + 1, "OUTER") || WordAt(ts, k + 1, "SEMI") ||
			            WordAt(ts, k + 1, "ANTI");
			if (clause_word(k) && ((strict && !WordAt(ts, k, "AS")) || named || (!join && (last || clause_word(k + 1))))) {
				QuoteName(ts, k);
			}
		}
	}
}

string LiteralText(const MatcherToken &t);

//! Two windows of a WINDOW clause whose names differ only in case (WINDOW w AS (...), W AS (...)): Spark tells them
//! apart, DuckDB's parser does not. The later one gets a name of its own
void RenameWindows(Tokens &ts) {
	vector<string> renamed;
	auto name = [&](idx_t k) {
		return k < ts.size() && (ts[k].type == TokenType::IDENTIFIER || ts[k].type == TokenType::KEYWORD);
	};
	for (idx_t w = 0; w + 3 < ts.size(); w++) {
		if (!WordAt(ts, w, "WINDOW")) {
			continue;
		}
		vector<string> names;
		for (idx_t k = w + 1; name(k) && WordAt(ts, k + 1, "AS") && k + 2 < ts.size();) {
			auto written = LiteralText(ts[k]);
			for (auto &other : names) {
				if (other != written && StringUtil::CIEquals(other, written)) {
					renamed.push_back(written);
					break;
				}
			}
			names.push_back(written);
			k = OpAt(ts, k + 2, "(") ? SkipParens(ts, k + 2) : k + 3;
			if (!OpAt(ts, k, ",")) {
				break;
			}
			k++;
		}
	}
	if (renamed.empty()) {
		return;
	}
	bool in_clause = false;
	for (idx_t i = 0; i < ts.size(); i++) {
		in_clause = in_clause || WordAt(ts, i, "WINDOW");
		idx_t k = i + 1;
		if (WordAt(ts, i, "OVER") || (in_clause && WordAt(ts, i, "AS"))) {
			k += OpAt(ts, k, "(") ? 1 : 0;
		} else if (!(in_clause && (WordAt(ts, i, "WINDOW") || OpAt(ts, i, ",")) && WordAt(ts, k + 1, "AS"))) {
			continue;
		}
		if (!name(k)) {
			continue;
		}
		auto entry = std::find(renamed.begin(), renamed.end(), LiteralText(ts[k]));
		if (entry != renamed.end()) {
			auto length = ts[k].length;
			ts[k] = MatcherToken("`__spark_window_" + to_string(entry - renamed.begin()) + "`", ts[k].offset,
			                     TokenType::IDENTIFIER);
			ts[k].length = length;
		}
	}
}

//! DEFAULT is a value only where INSERT, UPDATE and MERGE take one for a column; elsewhere in a query it is a name
//! (SELECT default + 1 FROM t)
void QuoteDefaultNames(Tokens &ts) {
	bool any = false;
	for (idx_t i = 0; !any && i < ts.size(); i++) {
		any = IsWord(ts[i], "DEFAULT");
	}
	if (!any) {
		return;
	}
	idx_t start = 0;
	if (WordAt(ts, 0, "EXPLAIN")) {
		for (start = 1; WordAt(ts, start, "EXTENDED") || WordAt(ts, start, "CODEGEN") || WordAt(ts, start, "COST") ||
		                WordAt(ts, start, "FORMATTED") || WordAt(ts, start, "ANALYZE");
		     start++) {
		}
	}
	bool writes = false;
	if (WordAt(ts, start, "CREATE")) {
		// (a column's DEFAULT comes before the query)
		while (start < ts.size() && !(WordAt(ts, start, "AS") && (WordAt(ts, start + 1, "SELECT") ||
		                                                          WordAt(ts, start + 1, "WITH") ||
		                                                          WordAt(ts, start + 1, "FROM")))) {
			start++;
		}
	} else if (WordAt(ts, start, "INSERT") || WordAt(ts, start, "UPDATE") || WordAt(ts, start, "MERGE")) {
		writes = true;
	} else if (!WordAt(ts, start, "SELECT") && !WordAt(ts, start, "WITH") && !WordAt(ts, start, "FROM") &&
	           !WordAt(ts, start, "VALUES") && !OpAt(ts, start, "(")) {
		return;
	} else {
		for (idx_t k = start; k < ts.size() && !writes; k++) {
			writes = WordAt(ts, k, "INSERT"); // (WITH ... INSERT INTO, FROM t INSERT INTO)
		}
	}
	vector<idx_t> open;
	for (idx_t i = start; i < ts.size(); i++) {
		if (IsOp(ts[i], "(")) {
			open.push_back(i);
		} else if (IsOp(ts[i], ")") && !open.empty()) {
			open.pop_back();
		}
		if (!IsWord(ts[i], "DEFAULT") || (i > 0 && OpAt(ts, i - 1, "."))) {
			continue;
		}
		if (OpAt(ts, i + 1, ".")) {
			// `default.c` of an expression is a column; `default.t`, `default.t.c`, `default.f(...)` have the database
			// (RewriteQualifiers)
			if (i > start && i + 2 < ts.size() && !OpAt(ts, i + 3, ".") && !OpAt(ts, i + 3, "(") &&
			    !GlobalTempAllowed(ts, i) && !EndsOperand(ts, i - 1) && !WordAt(ts, i - 1, "USING") &&
			    !WordAt(ts, i - 1, "INTO") && !WordAt(ts, i - 1, "TO") && !WordAt(ts, i - 1, "TABLE")) {
				QuoteName(ts, i);
			}
			continue;
		}
		if (writes) {
			bool alone = i + 1 >= ts.size() || ts[i + 1].type != TokenType::OPERATOR || OpAt(ts, i + 1, ",") ||
			             OpAt(ts, i + 1, ")");
			// the parentheses of a row of VALUES, not of a call or a list of columns, or SET b = DEFAULT (an item of the
			// query's SELECT is a column until the target is known: InsertDefaults)
			bool item = i > 0 && (OpAt(ts, i - 1, "=") ||
			                      (!open.empty() && (OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ","))));
			bool row = open.empty() || open.back() == 0 || OpAt(ts, open.back() - 1, ",") ||
			           WordAt(ts, open.back() - 1, "VALUES");
			if (WordAt(ts, i + 1, "VALUES") || (alone && item && row)) {
				continue;
			}
		}
		QuoteName(ts, i);
	}
}

} // namespace

vector<pair<idx_t, idx_t>> SplitTopLevel(const Tokens &ts, idx_t start, idx_t end);

namespace {

//! One pass over a statement as written that settles what Spark's grammar decides by position, before the rewrites below
//! look for clause words: which words of a FROM clause, of a BY list and before a dot are names (FROM t sort JOIN u limit,
//! GROUP BY window WITH ROLLUP, limit.a), where an inline table's rows end, and the forms DuckDB writes another way:
//! WITH c (SELECT ...), f(x) (a, b) for AS (a, b), t TABLESAMPLE (...) u, VALUES f(1), 2, FROM LATERAL t.
class RelationScan {
public:
	RelationScan(Tokens &ts_p, bool strict_p) : ts(ts_p), strict(strict_p) {
	}

	void Run() {
		// (a, ), SELECT a, : Spark's lists end with an item
		for (idx_t i = 0; strict && i < ts.size(); i++) {
			if (IsWord(ts[i], "LATERAL") && WordAt(ts, i + 1, "VIEW")) {
				NotGenerator(WordAt(ts, i + 2, "OUTER") ? i + 3 : i + 2);
			}
			if (IsWord(ts[i], "FILTER") && i > 0 && OpAt(ts, i - 1, ")") && OpAt(ts, i + 1, "(") && i + 3 < ts.size() &&
			    !WordAt(ts, i + 2, "WHERE") && !IsOp(ts[i + 3], ",") && !IsOp(ts[i + 3], ")")) {
				SyntaxError(i + 1); // (sum(a) FILTER (a > 1), without WHERE)
			}
			if (IsWord(ts[i], "SELECT") && OpAt(ts, i + 1, "(") && OpAt(ts, i + 2, ")")) {
				SyntaxError(i + 2);
			}
			if (IsOp(ts[i], ",") && (AtEnd(i + 1) || IsOp(ts[i + 1], ")") || IsOp(ts[i + 1], "]"))) {
				if (AtEnd(i + 1)) {
					throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near end of input.");
				}
				SyntaxError(i + 1);
			}
		}
		if (WordAt(ts, 0, "ALTER") && WordAt(ts, 1, "TABLE")) {
			AlterTable();
			return;
		}
		bool any = false;
		for (idx_t i = 0; !any && i < ts.size(); i++) {
			any = IsWord(ts[i], "FROM") || IsWord(ts[i], "VALUES") || IsWord(ts[i], "SELECT");
		}
		if (!any) {
			return;
		}
		match.assign(ts.size(), ts.size());
		MatchBrackets(0, ts.size());
		levels.emplace_back();
		StartLevel(0);
		for (idx_t i = 0; i < ts.size(); i++) {
			Step(i);
		}
		std::stable_sort(edits.begin(), edits.end(),
		                 [](const Edit &a, const Edit &b) { return a.start < b.start; });
		if (edits.empty()) {
			return;
		}
		Tokens result;
		result.reserve(ts.size() + 2 * edits.size());
		idx_t next = 0;
		for (idx_t k = 0; k <= ts.size(); k++) {
			bool erased = false;
			for (; next < edits.size() && edits[next].start == k; next++) {
				if (edits[next].text.empty()) {
					erased = true;
					continue;
				}
				auto offset = k < ts.size() ? ts[k].offset : ts.back().offset;
				bool word = IsWordStart(edits[next].text[0]);
				MatcherToken token(edits[next].text, offset, word ? TokenType::KEYWORD : TokenType::OPERATOR);
				token.length = 0;
				result.push_back(std::move(token));
			}
			if (k < ts.size() && !erased) {
				result.push_back(std::move(ts[k]));
			}
		}
		ts = std::move(result);
	}

private:
	enum class Place : uint8_t {
		//! No FROM clause, or past it
		NONE,
		//! A relation comes next
		RELATION,
		//! The relation ended: TABLESAMPLE, an alias, a join or a clause
		AFTER_RELATION,
		//! It has its alias
		AFTER_ALIAS,
		//! In ON
		CONDITION
	};
	struct Level {
		Place place = Place::NONE;
		//! A SELECT whose FROM has not come yet
		bool select = false;
		//! In the list of GROUP BY / ORDER BY / PARTITION BY ...
		bool by_list = false;
		//! The relation is an inline table
		bool rows = false;
		//! ... or a function's: Spark's grammar has no TABLESAMPLE for either
		bool function = false;
	};
	//! `text` before token `start`, or that token removed (no text)
	struct Edit {
		idx_t start;
		string text;
	};

	Tokens &ts;
	bool strict;
	vector<idx_t> match;
	vector<Level> levels;
	vector<Edit> edits;
	//! Tokens before it belong to an inline table's rows or an alias: only their parentheses are looked into
	idx_t skip_until = 0;

	//! LATERAL VIEW f(...) of a built-in function that is no generator
	void NotGenerator(idx_t name) const {
		if ((WordAt(ts, name, "ALL") || WordAt(ts, name, "DISTINCT")) && OpAt(ts, name + 1, "(")) {
			throw BinderException("[ROUTINE_NOT_FOUND] The function `%s` cannot be found.", StringUtil::Lower(ts[name].text));
		}
		static const case_insensitive_set_t GENERATORS = {
		    "EXPLODE", "EXPLODE_OUTER", "POSEXPLODE", "POSEXPLODE_OUTER", "INLINE", "INLINE_OUTER", "JSON_TUPLE", "STACK"};
		if (name < ts.size() && IsWord(ts[name]) && OpAt(ts, name + 1, "(") && !GENERATORS.count(ts[name].text) &&
		    IsSparkFunction(StringUtil::Lower(ts[name].text))) {
			throw BinderException(QueryLocation(ts[name].offset, ts[name].length),
			                      "[UNSUPPORTED_GENERATOR.NOT_GENERATOR] The generator is not supported: `%s` is expected to be a "
			                      "generator.",
			                      StringUtil::Lower(ts[name].text));
		}
	}

	//! ALTER TABLE using ADD COLUMNS (using INT)
	void AlterTable() {
		if (WordAt(ts, 2, "USING")) {
			QuoteName(ts, 2);
		}
		for (idx_t i = 3; i + 1 < ts.size() && (WordAt(ts, 3, "ADD") || WordAt(ts, 3, "REPLACE")); i++) {
			if (IsWord(ts[i], "USING") && (OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ",")) && IsName(i + 1)) {
				QuoteName(ts, i);
			}
		}
	}

	void MatchBrackets(idx_t begin, idx_t end) {
		vector<idx_t> open;
		for (idx_t i = begin; i < end; i++) {
			if (IsOp(ts[i], "(") || IsOp(ts[i], "[")) {
				open.push_back(i);
			} else if ((IsOp(ts[i], ")") || IsOp(ts[i], "]")) && !open.empty()) {
				match[open.back()] = i;
				match[i] = open.back();
				open.pop_back();
			}
		}
	}
	//! Just past the group that starts at ts[i]
	idx_t Past(idx_t i) const {
		return i < ts.size() ? MinValue<idx_t>(match[i] + 1, ts.size()) : ts.size();
	}
	bool AtEnd(idx_t i) const {
		return i >= ts.size() || IsEnd(ts[i]);
	}
	bool IsName(idx_t i) const {
		return i < ts.size() && (IsWord(ts[i]) || ts[i].type == TokenType::IDENTIFIER);
	}
	bool In(idx_t i, const case_insensitive_set_t &words) const {
		return i < ts.size() && IsWord(ts[i]) && words.count(ts[i].text) > 0;
	}
	//! Words that the rewrites or the grammar read as the start of a clause
	static const case_insensitive_set_t &ClauseWords() {
		static const case_insensitive_set_t WORDS = {
		    "SORT",   "CLUSTER", "DISTRIBUTE", "ORDER", "GROUP",   "LIMIT",  "OFFSET", "WINDOW",     "WHERE",
		    "HAVING", "QUALIFY", "PIVOT",      "UNPIVOT", "SELECT", "FROM",  "ASOF",   "POSITIONAL", "TABLESAMPLE",
		    "VALUES"};
		return WORDS;
	}
	//! Spark's strictNonReserved: no table alias
	static const case_insensitive_set_t &JoinWords() {
		static const case_insensitive_set_t WORDS = {
		    "ANTI", "CROSS", "EXCEPT", "FULL",  "INNER", "INTERSECT", "JOIN",  "LATERAL",
		    "LEFT", "NATURAL", "ON",   "RIGHT", "SEMI",  "MINUS",     "UNION", "USING"};
		return WORDS;
	}
	static const case_insensitive_set_t &ByWords() {
		static const case_insensitive_set_t WORDS = {"SORT", "CLUSTER", "DISTRIBUTE", "ORDER", "GROUP"};
		return WORDS;
	}
	static const case_insensitive_set_t &SetOperations() {
		static const case_insensitive_set_t WORDS = {"UNION", "EXCEPT", "INTERSECT", "MINUS"};
		return WORDS;
	}

	//! ts[open] is a parenthesized list of names
	bool NameList(idx_t open) const {
		if (!OpAt(ts, open, "(") || Past(open) <= open + 2) {
			return false;
		}
		for (idx_t k = open + 1; k < match[open]; k += 2) {
			if (!IsName(k) || !(OpAt(ts, k + 1, ",") || k + 1 == match[open])) {
				return false;
			}
		}
		return match[open] < ts.size();
	}
	//! An operand can start at ts[i]
	bool StartsOperand(idx_t i) const {
		return !AtEnd(i) && (ts[i].type != TokenType::OPERATOR || IsOp(ts[i], "(") || IsOp(ts[i], "-") ||
		                     IsOp(ts[i], "+") || IsOp(ts[i], "~") || IsOp(ts[i], "!")) &&
		       !IsOp(ts[i], ".");
	}
	//! ts[i] continues an expression, so the word before it is a column (WHERE limit IS NULL)
	bool Infix(idx_t i) const {
		static const case_insensitive_set_t WORDS = {"AND",   "OR",     "IN",      "IS",  "LIKE",
		                                             "ILIKE", "RLIKE", "REGEXP", "BETWEEN", "DIV", "COLLATE"};
		if (WordAt(ts, i, "NOT")) {
			i++;
		}
		// (and an operand comes after it: in WHERE between > 1 it is a column itself)
		return In(i, WORDS) && StartsOperand(i + 1) && !In(i + 1, WORDS);
	}
	//! SELECT a FROM WHERE b > 1: a whole clause follows FROM, which is the alias of `a`
	bool FromIsAlias(idx_t i) const {
		static const case_insensitive_set_t BEFORE_STAR = {"SELECT", "DISTINCT", "ALL"};
		bool star = i > 1 && OpAt(ts, i - 1, "*") &&
		            (In(i - 2, BEFORE_STAR) || OpAt(ts, i - 2, ",") || OpAt(ts, i - 2, "."));
		// (SELECT a, as FROM ORDER BY a: the column `as`)
		bool column = i > 1 && WordAt(ts, i - 1, "AS") && (OpAt(ts, i - 2, ",") || WordAt(ts, i - 2, "SELECT"));
		if (i == 0 || (!star && !column && !EndsOperand(ts, i - 1))) {
			return false;
		}
		if (i > 1 && IsName(i - 1) && (WordAt(ts, i - 2, "AS") || EndsOperand(ts, i - 2))) {
			return false; // (it has one: SELECT a b FROM from x)
		}
		if (SetOperation(i + 1) || (WordAt(ts, i + 1, "FROM") && (OpAt(ts, i + 2, "(") || (IsName(i + 2) && !Follows(i + 2))))) {
			return true;
		}
		static const case_insensitive_set_t CLAUSES = {"WHERE", "HAVING", "LIMIT", "OFFSET", "WINDOW", "SORT",
		                                               "CLUSTER", "DISTRIBUTE", "ORDER", "GROUP"};
		if (!In(i + 1, CLAUSES) || !StartsClause(i + 1) || AtEnd(i + 2) || OpAt(ts, i + 2, ".")) {
			return false;
		}
		// (FROM where x JOIN b, FROM order BY: a table and its alias)
		bool ends = AtEnd(i + 3) || OpAt(ts, i + 3, ")");
		return !IsName(i + 2) || (ends ? !WordAt(ts, i + 2, "BY") : !Follows(i + 3));
	}
	bool JoinType(idx_t i) const {
		static const case_insensitive_set_t TYPES = {"LEFT", "RIGHT", "FULL", "INNER", "CROSS",
		                                             "NATURAL", "SEMI", "ANTI", "OUTER"};
		while (In(i, TYPES)) {
			i++;
		}
		if (!WordAt(ts, i, "JOIN")) {
			return false;
		}
		if (OpAt(ts, i + 1, "(")) {
			// (join(a, b) = 1: a call)
			idx_t next = Past(i + 1);
			return AtEnd(next) || ts[next].type != TokenType::OPERATOR ? !Infix(next)
			                                                         : IsOp(ts[next], ")") || IsOp(ts[next], ",");
		}
		return IsName(i + 1) && !Infix(i + 1);
	}
	//! The join at ts[i] has ON or USING before the next one
	bool HasCondition(idx_t i) const {
		bool join = false;
		for (; !AtEnd(i) && !IsOp(ts[i], ",") && !IsOp(ts[i], ")"); i = IsOp(ts[i], "(") ? Past(i) : i + 1) {
			if (join && (WordAt(ts, i, "ON") || WordAt(ts, i, "USING"))) {
				return true;
			}
			if (IsWord(ts[i], "JOIN")) {
				if (join) {
					return false;
				}
				join = true;
			}
		}
		return false;
	}
	bool SetOperation(idx_t i) const {
		static const case_insensitive_set_t QUERY = {"SELECT", "ALL", "DISTINCT", "VALUES", "FROM", "TABLE", "WITH", "MAP", "REDUCE"};
		if (!In(i, SetOperations()) || !(In(i + 1, QUERY) || OpAt(ts, i + 1, "("))) {
			return false;
		}
		if (!WordAt(ts, i + 1, "FROM")) {
			return true;
		}
		// (x minus FROM t: the alias of x, unless a query FROM t SELECT ... follows)
		int64_t depth = 0;
		for (idx_t k = i + 1; k < ts.size() && depth >= 0; k++) {
			depth += IsOp(ts[k], "(") ? 1 : IsOp(ts[k], ")") ? -1 : 0;
			if (depth == 0 && WordAt(ts, k, "SELECT")) {
				return true;
			}
			if (k > i + 1 && depth == 0 && In(k, SetOperations())) {
				return false; // (SELECT a minus FROM t MINUS SELECT 2)
			}
		}
		return false;
	}
	//! What follows a relation or its alias starts at ts[i]: the word before it is none of these itself
	bool Follows(idx_t i) const {
		if (AtEnd(i) || IsOp(ts[i], ")") || IsOp(ts[i], ",")) {
			return true;
		}
		if (!IsWord(ts[i])) {
			return false;
		}
		static const case_insensitive_set_t EXPRESSION = {"WHERE", "HAVING", "LIMIT", "OFFSET", "ON", "SELECT"};
		if (In(i, ByWords())) {
			return WordAt(ts, i + 1, "BY");
		}
		if (In(i, EXPRESSION)) {
			return StartsOperand(i + 1) && !Infix(i + 1);
		}
		if (WordAt(ts, i, "USING") || WordAt(ts, i, "TABLESAMPLE") || WordAt(ts, i, "PIVOT") ||
		    WordAt(ts, i, "UNPIVOT")) {
			return OpAt(ts, i + 1, "(") || WordAt(ts, i + 2, "NULLS");
		}
		if (WordAt(ts, i, "WINDOW")) {
			return IsName(i + 1) && WordAt(ts, i + 2, "AS");
		}
		if (WordAt(ts, i, "LATERAL")) {
			return WordAt(ts, i + 1, "VIEW");
		}
		return JoinType(i) || SetOperation(i);
	}
	//! The word ts[i] after a relation starts a clause and is not its alias
	bool StartsClause(idx_t i) const {
		if (In(i, ByWords())) {
			return WordAt(ts, i + 1, "BY");
		}
		if (WordAt(ts, i, "PIVOT") || WordAt(ts, i, "UNPIVOT")) {
			return (OpAt(ts, i + 1, "(") && !NameList(i + 1)) || WordAt(ts, i + 2, "NULLS");
		}
		if (WordAt(ts, i, "WINDOW")) {
			return IsName(i + 1) && (WordAt(ts, i + 2, "AS") || AtEnd(i + 2) || (OpAt(ts, i + 2, "(") && !Follows(i + 1)));
		}
		if (WordAt(ts, i, "TABLESAMPLE")) {
			return OpAt(ts, i + 1, "(") || !Follows(i + 1);
		}
		if (WordAt(ts, i, "FROM") || WordAt(ts, i, "VALUES") || (strict && WordAt(ts, i, "QUALIFY"))) {
			return false;
		}
		if (WordAt(ts, i, "ASOF") || WordAt(ts, i, "POSITIONAL")) {
			// (DuckDB's joins; ASOF needs a condition there)
			return !strict && JoinType(i + 1) && (WordAt(ts, i, "POSITIONAL") || HasCondition(i + 1));
		}
		if (levels.back().rows && NameList(i + 1) && Follows(Past(i + 1)) && !WordAt(ts, i, "SELECT")) {
			// VALUES (1) limit(b), where(b): these rows' columns are col1, col2, ...
			for (idx_t k = i + 2; k < match[i + 1]; k += 2) {
				if (!StringUtil::StartsWith(StringUtil::Lower(ts[k].text), "col")) {
					return false;
				}
			}
		}
		if (NameList(i + 1)) {
			// FROM t WHERE (a) has the alias `where` with a column `a` in Spark, and no filter. The lenient dialect filters
			// there, and reads the alias only where no clause can end before the next word: u where (a) USING (a)
			idx_t next = Past(i + 1);
			// (WHERE (a, b) is no filter, and LIMIT (a) names no column, only a parameter of a macro)
			bool macro = WordAt(ts, 1, "MACRO") || WordAt(ts, 2, "MACRO") || WordAt(ts, 3, "MACRO") || WordAt(ts, 4, "MACRO");
			bool columns = strict || Past(i + 1) > i + 4 || (!macro && (WordAt(ts, i, "LIMIT") || WordAt(ts, i, "OFFSET")));
			if ((columns && Follows(next)) || JoinType(next) || (WordAt(ts, next, "USING") && OpAt(ts, next + 1, "(")) || WordAt(ts, next, "ON") ||
			    (WordAt(ts, i, "LIMIT") && (WordAt(ts, next, "WHERE") || WordAt(ts, next, "GROUP")))) {
				return false;
			}
		}
		return !Follows(i + 1);
	}
	bool StartsQuery(idx_t i) const {
		static const case_insensitive_set_t WORDS = {"SELECT", "WITH", "VALUES", "FROM", "TABLE", "MAP", "REDUCE"};
		if (WordAt(ts, i, "SELECT")) {
			// (SELECT limit x, SELECT intersect FROM t have such a column)
			return !AtEnd(i + 1) && !OpAt(ts, i + 1, ")") && !OpAt(ts, i + 1, ",") && !OpAt(ts, i + 1, ".") &&
			       !JoinType(i + 1) && !(In(i + 1, ByWords()) && WordAt(ts, i + 2, "BY"));
		}
		return In(i, WORDS) && !Follows(i + 1) && !OpAt(ts, i + 1, ".") && !WordAt(ts, i + 1, "AS");
	}
	void StartLevel(idx_t i) {
		if (WordAt(ts, i, "FROM") && StartsQuery(i) && !WordAt(ts, i + 1, "FROM")) {
			levels.back().select = true;
		}
	}
	[[noreturn]] void SyntaxError(idx_t i) const {
		throw ParserException::SyntaxError(string(),
		                                   "[PARSE_SYNTAX_ERROR] Syntax error at or near '" + ts[i].text + "'",
		                                   QueryLocation(ts[i].offset, ts[i].length));
	}

	//! FROM t WHERE limit IN (3): t has no alias, so Spark takes WHERE for it and reads LIMIT in(3), a call that fails
	//! (LIMIT LIKE '5' is a literal of a type LIKE). The lenient dialect filters by the column.
	void ClauseWordOperand(idx_t i) const {
		static const case_insensitive_set_t FILTERS = {"WHERE", "HAVING"};
		static const case_insensitive_set_t WORDS = {"LIMIT", "OFFSET", "HAVING"};
		static const case_insensitive_set_t MATCHES = {"LIKE", "ILIKE", "RLIKE", "REGEXP"};
		static const case_insensitive_set_t QUERY = {"SELECT", "WITH", "FROM", "VALUES", "TABLE", "MAP", "REDUCE"};
		if (!strict || !In(i, FILTERS) || !In(i + 1, WORDS)) {
			return;
		}
		idx_t k = WordAt(ts, i + 2, "NOT") ? i + 3 : i + 2;
		if (WordAt(ts, k, "IN") && OpAt(ts, k + 1, "(") && !In(k + 2, QUERY)) {
			throw BinderException(QueryLocation(ts[k].offset, ts[k].length),
			                      "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `in` requires 0 parameters: `%s` is the alias of the "
			                      "relation before it, and `%s` starts a clause",
			                      ts[i].text, ts[i + 1].text);
		}
		if (In(k, MATCHES) && k + 1 < ts.size() && ts[k + 1].type == TokenType::STRING_LITERAL) {
			throw ParserException::SyntaxError(string(),
			                                   "[UNSUPPORTED_TYPED_LITERAL] Literals of the type \"" +
			                                       StringUtil::Upper(ts[k].text) + "\" are not supported",
			                                   QueryLocation(ts[k].offset, ts[k].length));
		}
	}

	//! Past the alias at ts[i] (AS or not) and its column names, or `i` where there is none
	idx_t Alias(idx_t i) {
		idx_t name = WordAt(ts, i, "AS") ? i + 1 : i;
		if (name > i && ((In(name, ByWords()) && WordAt(ts, name + 1, "BY")) || (In(name, JoinWords()) && JoinType(name)) ||
		                 (WordAt(ts, name, "WHERE") && IsName(name + 1) && !Follows(name + 1) && !AtEnd(name + 2) &&
		                  !OpAt(ts, name + 2, ")") && !Follows(name + 2)))) {
			QuoteName(ts, i); // (FROM t as ORDER BY a: the alias `as`)
			return name;
		}
		if (name > i && NameList(name)) {
			QuoteName(ts, i); // (FROM t as(a, b))
			return Past(name);
		}
		if (!IsName(name)) {
			return i;
		}
		if (WordAt(ts, name, "MINUS") && !SetOperation(name)) {
			SyntaxError(name);
		}
		if (In(name, JoinWords()) || (name == i && In(name, ClauseWords()) && StartsClause(name))) {
			return i;
		}
		if (name == i && !In(name, ClauseWords()) && !Follows(i + 1) && !OpAt(ts, i + 1, "(") && IsWord(ts[i]) &&
		    !WordAt(ts, i + 1, "ASOF") && !WordAt(ts, i + 1, "POSITIONAL") && !In(i + 1, ClauseWords())) {
			return i; // (VERSION AS OF 1 and others the grammar decides)
		}
		if (In(name, ClauseWords()) || (NameList(name + 1) && IsWord(ts[name]))) {
			QuoteName(ts, name); // (t table(a), t row(a) are no calls)
		}
		return NameList(name + 1) ? Past(name + 1) : name + 1;
	}

	//! ts[open] opens (a, b, ...)
	bool IsTuple(idx_t open) const {
		bool list = false;
		for (idx_t k = open + 1; k + 1 < Past(open); k = OpAt(ts, k, "(") || OpAt(ts, k, "[") ? Past(k) : k + 1) {
			list = list || OpAt(ts, k, ",");
		}
		return list && !StartsQuery(open + 1);
	}
	//! VALUES ((1, 2), 3): the cell (1, 2) is a struct of col1 and col2, where DuckDB has a tuple without names (which an
	//! INSERT assigns to a struct column by position)
	void StructCells(idx_t open) {
		if (!OpAt(ts, open, "(") || WordAt(ts, 0, "INSERT") || WordAt(ts, 0, "MERGE") || StartsQuery(open + 1)) {
			return;
		}
		idx_t close = Past(open) - 1;
		for (idx_t k = open + 1; k < close; k = OpAt(ts, k, "(") || OpAt(ts, k, "[") ? Past(k) : k + 1) {
			bool cell = OpAt(ts, k, "(") && (k == open + 1 || OpAt(ts, k - 1, ",")) &&
			            (Past(k) == close || OpAt(ts, Past(k), ","));
			if (cell && IsTuple(k)) {
				edits.push_back({k, "struct"});
				StructCells(k);
			}
		}
	}

	//! VALUES ((1, 2)), VALUES (struct(1, 2)): Spark's parser takes the fields of an unnamed struct as the row's columns,
	//! however many parentheses it has. Drops the outer ones of the row [row, end)
	bool StructRow(idx_t row, idx_t end) {
		idx_t open = row, close = end;
		auto inner_struct = [&](idx_t at, idx_t to) {
			return WordAt(ts, at, "STRUCT") && OpAt(ts, at + 1, "(") && Past(at + 1) == to && to > at + 3;
		};
		while (OpAt(ts, open, "(") && Past(open) == close && close > open + 2 &&
		       ((OpAt(ts, open + 1, "(") && Past(open + 1) == close - 1) || inner_struct(open + 1, close - 1))) {
			open++;
			close--;
		}
		if (open == row) {
			return false;
		}
		bool is_struct = inner_struct(open, close);
		if (!is_struct) {
			if (!IsTuple(open)) {
				return false;
			}
		}
		StructCells(open + is_struct);
		for (idx_t k = row; k < open + is_struct; k++) {
			edits.push_back({k, string()});
		}
		for (idx_t k = close; k < end; k++) {
			edits.push_back({k, string()});
		}
		return true;
	}

	//! VALUES at ts[i] starts rows: those that are no parenthesized list get parentheses; the token past the last row
	idx_t Rows(idx_t i) {
		static const case_insensitive_set_t INFIX = {"AND",  "OR",  "NOT",     "IN",     "IS",      "LIKE",   "ILIKE",
		                                             "RLIKE", "REGEXP", "BETWEEN", "DIV", "ESCAPE", "COLLATE", "OVER",
		                                             "FILTER", "WITHIN", "RESPECT", "IGNORE"};
		static const case_insensitive_set_t UNITS = {
		    "YEAR",  "YEARS",  "MONTH",   "MONTHS",  "WEEK",    "WEEKS",       "DAY",          "DAYS",        "HOUR",        "HOURS", "TO",
		    "MINUTE", "MINUTES", "SECOND", "SECONDS", "MILLISECOND", "MILLISECONDS", "MICROSECOND", "MICROSECONDS"};
		idx_t k = i + 1;
		while (true) {
			idx_t row = k;
			idx_t cases = 0;
			bool interval = false;
			while (!AtEnd(k) && !IsOp(ts[k], ",") && !IsOp(ts[k], ")") && !IsOp(ts[k], "]")) {
				if (IsOp(ts[k], "(") || IsOp(ts[k], "[")) {
					if (strict && k == row && OpAt(ts, k + 1, ")")) {
						if (row == i + 1 && !OpAt(ts, k + 2, ",")) {
							throw BinderException("[UNRESOLVABLE_TABLE_VALUED_FUNCTION] Could not resolve `VALUES` to a table-valued "
							                      "function.");
						}
						SyntaxError(k + 1);
					}
					if (strict && k > row && IsOp(ts[k], "(") && IsOp(ts[k - 1], ")")) {
						SyntaxError(k); // (VALUES (1)(a) has no alias)
					}
					k = Past(k);
					continue;
				}
				// (VALUES (1) between(a): an alias and its column)
				// (but in Spark (1) and(a), (1) like(a) are expressions)
				static const case_insensitive_set_t OPERATORS = {"AND", "OR", "LIKE", "ILIKE", "RLIKE", "REGEXP", "DIV"};
				bool alias = NameList(k + 1) && Follows(Past(k + 1)) && !WordAt(ts, k, "IN") && !(strict && In(k, OPERATORS));
				alias = alias || AtEnd(k + 1) || OpAt(ts, k + 1, ")"); // (FROM VALUES (1) or)
				if (k > row && cases == 0 && IsName(k) && EndsOperand(ts, k - 1) && (alias || !In(k, INFIX)) &&
				    !(interval && In(k, UNITS)) && !WordAt(ts, k - 1, "INTERVAL")) {
					break;
				}
				interval = interval || IsWord(ts[k], "INTERVAL");
				if (IsWord(ts[k], "CASE")) {
					cases++;
				} else if (IsWord(ts[k], "END") && cases > 0) {
					cases--;
				}
				k++;
			}
			if (k == row) {
				return i; // (no row: a syntax error)
			}
			if (StructRow(row, k)) {
				// (its own parentheses are the row's)
			} else if (OpAt(ts, row, "(") && Past(row) == k) {
				StructCells(row);
			} else if (WordAt(ts, row, "STRUCT") && OpAt(ts, row + 1, "(") && Past(row + 1) == k && k > row + 3) {
				edits.push_back({row, string()}); // Spark's CreateNamedStruct, the same row as (a, b)
			} else if (!OpAt(ts, row, "(") || Past(row) != k) {
				edits.push_back({row, "("});
				edits.push_back({k, ")"});
			}
			if (!OpAt(ts, k, ",")) {
				return k;
			}
			k++;
		}
	}

	//! The word VALUES outside FROM starts an inline table (a query, the source of INSERT) and is no name
	bool StartsRows(idx_t i) const {
		if (Follows(i + 1) || !StartsOperand(i + 1) || WordAt(ts, i + 1, "AS") || WordAt(ts, i + 1, "FROM")) {
			return false;
		}
		if (i == 0 || WordAt(ts, i - 1, "AS") || In(i - 1, SetOperations())) {
			return true;
		}
		if (OpAt(ts, i - 1, "(")) {
			// (not a column of a list: (values INT, ...), (values - 1))
			return OpAt(ts, i + 1, "(") || OpAt(ts, i + 2, "(") || !(IsName(i + 1) || ts[i + 1].type == TokenType::OPERATOR);
		}
		if (i > 1 && (WordAt(ts, i - 1, "ALL") || WordAt(ts, i - 1, "DISTINCT"))) {
			return In(i - 2, SetOperations());
		}
		auto &level = levels.back();
		return !level.select && !level.by_list && OpAt(ts, i + 1, "(") && EndsOperand(ts, i - 1);
	}

	//! The queries of WITH: the AS between a name and its query is optional
	void NamedQueries(idx_t i) {
		if (WordAt(ts, i + 1, "RECURSIVE") && IsName(i + 2)) {
			i++;
		}
		while (IsName(i + 1)) {
			idx_t name = i + 1;
			idx_t query = name + 1;
			if (IsWord(ts[name], "WITH") || In(name, ClauseWords()) || In(name, JoinWords())) {
				QuoteName(ts, name);
			}
			if (OpAt(ts, query, "(") && NameList(query)) {
				query = Past(query);
			}
			if (OpAt(ts, query, "(") && (StartsQuery(query + 1) || OpAt(ts, query + 1, "("))) {
				if (query == name + 1) {
					if (IsWord(ts[name], "AS")) {
						QuoteName(ts, name);
					}
					edits.push_back({query, "AS"});
				}
			} else if (WordAt(ts, query, "AS")) {
				while (query < ts.size() && IsWord(ts[query])) {
					query++; // (AS NOT MATERIALIZED)
				}
			}
			if (!OpAt(ts, query, "(") || !OpAt(ts, Past(query), ",")) {
				return;
			}
			i = Past(query);
		}
	}

	void Open(idx_t i) {
		Level inner;
		auto &level = levels.back();
		bool relation = i >= skip_until && level.place == Place::RELATION;
		if (relation) {
			level.place = Place::AFTER_RELATION;
			inner.place = StartsQuery(i + 1) ? Place::NONE : Place::RELATION;
		}
		levels.push_back(inner);
		StartLevel(i + 1);
	}

	//! A word that a BY list has as a column
	void ByItem(idx_t i) {
		if (!In(i, ClauseWords()) && !In(i, JoinWords())) {
			return;
		}
		static const case_insensitive_set_t AFTER = {"ASC", "DESC", "NULLS", "ROWS", "RANGE"};
		if (Follows(i + 1) || OpAt(ts, i + 1, ".") || In(i + 1, AFTER) ||
		    (WordAt(ts, i + 1, "GROUPING") && WordAt(ts, i + 2, "SETS")) ||
		    (WordAt(ts, i + 1, "WITH") && (WordAt(ts, i + 2, "ROLLUP") || WordAt(ts, i + 2, "CUBE")))) {
			QuoteName(ts, i);
		}
	}

	void Step(idx_t i) {
		auto &t = ts[i];
		if (IsOp(t, "(")) {
			Open(i);
			return;
		}
		if (IsOp(t, ")")) {
			if (levels.size() > 1) {
				levels.pop_back();
			}
			// SELECT f(x) (a, b)
			auto &level = levels.back();
			idx_t open = match[i];
			bool name = open > 0 && open < i && WordAt(ts, open - 1, "IDENTIFIER"); // (IDENTIFIER('abs')(a) is a call)
			if (level.select && level.place == Place::NONE && !level.by_list && !name && NameList(i + 1) &&
			    (Follows(Past(i + 1)) || WordAt(ts, Past(i + 1), "FROM"))) {
				edits.push_back({i + 1, "AS"});
			}
			return;
		}
		if (i < skip_until) {
			return;
		}
		auto &level = levels.back();
		if (IsOp(t, ",")) {
			if (level.place != Place::NONE) {
				level.place = Place::RELATION;
			} else if (level.by_list) {
				ByItem(i + 1);
			}
			return;
		}
		if (!IsWord(t)) {
			if (level.place == Place::RELATION && t.type == TokenType::IDENTIFIER) {
				Relation(i);
			} else if (level.place == Place::AFTER_RELATION) {
				AfterRelation(i);
			}
			return;
		}
		if (i > 0 && OpAt(ts, i - 1, ".")) {
			if (!OpAt(ts, i + 1, "(") && (In(i, ClauseWords()) || In(i, JoinWords()))) {
				QuoteName(ts, i); // (INSERT INTO db.from VALUES (1))
			}
			return;
		}
		// SELECT limit BETWEEN 1 AND 2, SELECT from FROM t: where an operand is expected
		static const case_insensitive_set_t BEFORE_ITEM = {"SELECT", "DISTINCT", "ALL", "WHERE", "HAVING", "BY",
		                                                   "ON",     "AND",      "OR",  "NOT",   "BETWEEN", "DIV"};
		auto distinct_from = [&](idx_t k) { // IS [NOT] DISTINCT FROM, one operator
			return k > 2 && WordAt(ts, k, "FROM") && WordAt(ts, k - 1, "DISTINCT") &&
			       (WordAt(ts, k - 2, "IS") || (WordAt(ts, k - 2, "NOT") && WordAt(ts, k - 3, "IS")));
		};
		if (distinct_from(i)) {
			return;
		}
		bool operand = In(i - 1, BEFORE_ITEM) || (i > 0 && distinct_from(i - 1)) || (i > 0 && ts[i - 1].type == TokenType::OPERATOR && !OpAt(ts, i - 1, "*") &&
		                                          !OpAt(ts, i - 1, ")") && !OpAt(ts, i - 1, "]"));
		bool item = level.select && (WordAt(ts, i + 1, "FROM") || OpAt(ts, i + 1, ","));
		bool column = IsWord(t, "FROM") ? item || (level.select && Infix(i + 1)) ||
		                                      (level.select && i + 1 < ts.size() && !StartsOperand(i + 1) && !AtEnd(i + 1))
		                                : !IsWord(t, "SELECT") && ((item && In(i, JoinWords())) ||
		                                                           (In(i, ClauseWords()) && (item || Infix(i + 1))));
		if (level.place != Place::RELATION && operand && OpAt(ts, i + 1, ".") && IsWord(t, "NULL") && IsName(i + 2)) {
			throw BinderException(QueryLocation(t.offset, t.length),
			                      "[INVALID_EXTRACT_BASE_FIELD_TYPE] Can't extract a value from \"NULL\". Need a complex type "
			                      "[STRUCT, ARRAY, MAP] but got \"VOID\".");
		}
		// (SELECT as[0]; array(summarize), SELECT summarize > 1)
		if (IsWord(t, "FROM") && operand && WordAt(ts, i + 1, "AS") && i > 1 &&
		    (WordAt(ts, i - 2, "CAST") || WordAt(ts, i - 2, "TRY_CAST"))) {
			QuoteName(ts, i); // (CAST(from AS INT))
			return;
		}
		if (level.select && i > 0 && (operand || EndsOperand(ts, i - 1)) && In(i, SetOperations()) && WordAt(ts, i + 1, "FROM") && !SetOperation(i)) {
			QuoteName(ts, i); // (SELECT a minus FROM t)
			return;
		}
		// (ORDER BY or DESC: `or` is the column)
		// a subscript of a column named like a word an operand follows (by[0]): Spark has no array literal. The lenient
		// dialect keeps DuckDB's, written apart (SELECT DISTINCT [1])
		static const case_insensitive_set_t SUBSCRIPTED = {"RETURN", "QUALIFY", "OVER", "WINDOW"};
		bool bracket = OpAt(ts, i + 1, "[") && !IsWord(t, "ARRAY") &&
		               (!EndsOperand(ts, i) || In(i, SUBSCRIPTED)) &&
		               (strict || t.offset + t.length == ts[i + 1].offset);
		bool subscript = operand && (bracket || (IsWord(t, "AS") && (OpAt(ts, i + 1, "[") || OpAt(ts, i + 1, "."))));
		bool summarize = (IsWord(t, "SUMMARIZE") || IsWord(t, "DESCRIBE") || (IsWord(t, "SHOW") && operand) ||
		                  (IsWord(t, "DESC") && operand && !WordAt(ts, i - 1, "ALL") && !WordAt(ts, i - 1, "BY") &&
		                   !(i > 1 && (WordAt(ts, i - 2, "BY") || OpAt(ts, i - 2, ",")) &&
		                     (WordAt(ts, i - 1, "OR") || WordAt(ts, i - 1, "AND"))))) &&
		                 i > 0 && !IsName(i + 1) &&
		                 !(i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL);
		if (level.place != Place::RELATION && (subscript || summarize)) {
			QuoteName(ts, i);
			return;
		}
		if (strict && level.select && IsWord(t, "FROM") && i > 0 && OpAt(ts, i - 1, ",")) {
			QuoteName(ts, i); // (SELECT a, FROM t: an item with the alias t)
			return;
		}
		if (operand && column) {
			QuoteName(ts, i);
			return;
		}
		static const case_insensitive_set_t OPERATORS = {"DIV", "RLIKE", "REGEXP"};
		static const case_insensitive_set_t AFTER_ITEMS = {"WHERE", "HAVING", "LIMIT", "OFFSET", "WINDOW", "SORT",
		                                                   "CLUSTER", "DISTRIBUTE", "ORDER", "GROUP"};
		if (strict && level.select && IsWord(t, "FROM") && i > 1 && In(i - 1, OPERATORS) &&
		    (EndsOperand(ts, i - 2) || (i > 2 && In(i - 2, OPERATORS) &&
		                                (In(i - 3, BEFORE_ITEM) || OpAt(ts, i - 3, ",") || OpAt(ts, i - 3, ".")))) &&
		    IsName(i + 1) &&
		    (AtEnd(i + 2) || OpAt(ts, i + 2, ")") || SetOperation(i + 2) || (In(i + 2, AFTER_ITEMS) && StartsClause(i + 2)))) {
			QuoteName(ts, i); // (SELECT a div FROM t: a divided by a column `from`, with the alias t)
			return;
		}
		if (level.place == Place::RELATION) {
			Relation(i);
			return;
		}
		if (OpAt(ts, i + 1, ".") && In(i, ClauseWords()) && IsName(i + 2)) {
			QuoteName(ts, i);
			return;
		}
		if (level.place == Place::AFTER_RELATION || level.place == Place::AFTER_ALIAS) {
			AfterRelation(i);
			return;
		}
		if (level.place == Place::CONDITION && !(EndsOperand(ts, i - 1) && Follows(i))) {
			return;
		}
		if (level.place == Place::CONDITION) {
			AfterRelation(i);
			return;
		}
		if (IsWord(t, "BY") && i > 0) {
			level.by_list = true;
			ByItem(i + 1);
		} else if (IsWord(t, "SELECT")) {
			if (i == 0 || !WordAt(ts, i - 1, "AS") || StartsQuery(i)) {
				level.select = true;
				level.by_list = false;
			}
		} else if (IsWord(t, "WITH")) {
			if (i == 0 || OpAt(ts, i - 1, "(") || (!level.select && (WordAt(ts, i - 1, "AS") || EndsOperand(ts, i - 1)))) {
				NamedQueries(i);
			}
		} else if (IsWord(t, "VALUES")) {
			if (StartsRows(i)) {
				skip_until = Rows(i);
			}
		} else if (IsWord(t, "FROM") && level.select) {
			static const case_insensitive_set_t ALIASES = {"BY", "SET", "USING", "INTO", "TO", "ON", "VIEW", "EXISTS", "VALUES"};
			// (a AS from FROM t, a AND from: this FROM is the name)
			static const case_insensitive_set_t INFIX = {"DISTINCT", "AS",     "AND",     "OR",  "NOT",    "IN",      "IS",
			                                             "LIKE",     "ILIKE",  "RLIKE",   "REGEXP", "BETWEEN", "DIV", "ESCAPE",
			                                             "COLLATE",  "OVER",   "WHEN",    "THEN", "ELSE"};
			bool item = i > 1 && IsWord(ts[i - 1]) &&
			            (IsWord(ts[i - 2], "SELECT") || IsWord(ts[i - 2], "AS") || IsOp(ts[i - 2], ",") || IsOp(ts[i - 2], ".") ||
			             (IsOp(ts[i - 2], ")") && In(i - 1, ALIASES)) || // (SELECT regexp FROM)
			             (EndsOperand(ts, i - 2) && !In(i - 1, INFIX))); // (SELECT a where FROM)
			bool starts = i == 0 || item || EndsOperand(ts, i - 1) || OpAt(ts, i - 1, "*") || OpAt(ts, i - 1, "(");
			bool relation = IsName(i + 1) || OpAt(ts, i + 1, "(");
			if (FromIsAlias(i)) {
				if (OpAt(ts, i - 1, "*") && !SetOperation(i + 1) && !WordAt(ts, i + 1, "FROM")) {
					throw BinderException(QueryLocation(ts[i].offset, ts[i].length),
					                      "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid usage of '*' in expression `alias`: `%s` is its "
					                      "alias where `%s` starts a clause",
					                      ts[i].text, ts[i + 1].text);
				}
				QuoteName(ts, i);
			} else if (starts && relation && !(i > 0 && !item && WordAt(ts, i - 1, "DISTINCT"))) {
				level.place = Place::RELATION;
				level.select = false;
				level.by_list = false;
			}
		}
	}

	void Relation(idx_t i) {
		auto &level = levels.back();
		if (WordAt(ts, i, "LATERAL")) {
			if (OpAt(ts, i + 1, "(") || (IsName(i + 1) && OpAt(ts, i + 2, "(") && !Follows(i + 1))) {
				return;
			}
			bool listed = i > 0 && (IsWord(ts[i - 1], "JOIN") || IsOp(ts[i - 1], ","));
			if (IsName(i + 1) && !WordAt(ts, i + 1, "AS") && !Follows(i + 1) && !listed) {
				edits.push_back({i, string()}); // LATERAL before a table says nothing
				return;
			}
			if (IsName(i + 1) && !WordAt(ts, i + 1, "AS") && !Follows(i + 1)) {
				throw ParserException(QueryLocation(ts[i].offset, ts[i].length),
				                      "[INVALID_SQL_SYNTAX.LATERAL_WITHOUT_SUBQUERY_OR_TABLE_VALUED_FUNC] Invalid SQL "
				                      "syntax: LATERAL can only be used with subquery and table-valued functions.");
			}
		}
		// FROM values v: a table and its alias, not a row (the lenient dialect keeps a row of a constant's name)
		static const case_insensitive_set_t CONSTANTS = {"NULL", "TRUE", "FALSE", "DEFAULT", "CURRENT_DATE", "CURRENT_TIME",
		                                                 "CURRENT_TIMESTAMP", "CURRENT_USER", "USER", "LOCALTIME",
		                                                 "LOCALTIMESTAMP", "NOW", "SESSION_USER", "CURRENT_CATALOG"};
		bool aliased = IsName(i + 1) && !WordAt(ts, i + 1, "FROM") && Follows(i + 2) && (strict || !In(i + 1, CONSTANTS)) &&
		               !(OpAt(ts, i + 2, ",") && !IsName(i + 3) && !OpAt(ts, i + 3, "(")); // (VALUES null, 1: rows)
		if (WordAt(ts, i, "VALUES") && !OpAt(ts, i + 1, ".") && !WordAt(ts, i + 1, "AS") && !Follows(i + 1) && !aliased) {
			skip_until = Rows(i);
			level.place = skip_until > i ? Place::AFTER_RELATION : Place::NONE;
			level.rows = true;
			return;
		}
		idx_t end = i;
		while (OpAt(ts, end + 1, ".") && IsName(end + 2)) {
			end += 2;
		}
		bool call = OpAt(ts, end + 1, "(");
		if (end == i && !call && (In(i, ClauseWords()) || In(i, JoinWords()) || WordAt(ts, i, "NULL"))) {
			QuoteName(ts, i);
		} else if (end > i && (In(i, ClauseWords()) || In(i, JoinWords()))) {
			QuoteName(ts, i);
		}
		if (end > i && !call && (In(end, ClauseWords()) || In(end, JoinWords()))) {
			QuoteName(ts, end);
		}
		skip_until = end + 1;
		level.place = Place::AFTER_RELATION;
		level.rows = false;
		level.function = call && !IsWord(ts[i], "IDENTIFIER");
		if (call) {
			// (its parentheses hold arguments)
			skip_until = MaxValue<idx_t>(skip_until, Past(end + 1));
		}
	}

	void AfterRelation(idx_t i) {
		auto &level = levels.back();
		if (WordAt(ts, i, "TABLESAMPLE") && (level.rows || level.function) && level.place == Place::AFTER_RELATION &&
		    NameList(i + 1)) {
			QuoteName(ts, i); // (VALUES (1) tablesample(a): these relations have no sample, it is the alias)
			skip_until = Past(i + 1);
			level.place = Place::AFTER_ALIAS;
			return;
		}
		if (WordAt(ts, i, "TABLESAMPLE") && OpAt(ts, i + 1, "(")) {
			if (strict && (level.place == Place::AFTER_ALIAS || level.rows || level.function)) {
				SyntaxError(level.place == Place::AFTER_ALIAS ? i : i + 2);
			}
			// t TABLESAMPLE (...) u: DuckDB has the alias first
			idx_t sample = Past(i + 1);
			if (WordAt(ts, sample, "REPEATABLE") && OpAt(ts, sample + 1, "(")) {
				sample = Past(sample + 1);
			}
			idx_t end = level.place == Place::AFTER_RELATION && sample < ts.size() ? Alias(sample) : sample;
			if (end > sample) {
				std::rotate(ts.begin() + NumericCast<int64_t>(i), ts.begin() + NumericCast<int64_t>(sample),
				            ts.begin() + NumericCast<int64_t>(end));
				MatchBrackets(i, end);
			}
			skip_until = end;
			level.place = Place::AFTER_ALIAS;
			return;
		}
		if ((WordAt(ts, i, "PIVOT") || WordAt(ts, i, "UNPIVOT")) && StartsClause(i)) {
			idx_t open = i + 1;
			while (open < ts.size() && !OpAt(ts, open, "(")) {
				open++;
			}
			idx_t end = Past(open);
			skip_until = end;
			level.place = Place::AFTER_ALIAS;
			for (idx_t k = open + 1; k + 2 < end; k++) {
				if (WordAt(ts, k, "FOR") && WordAt(ts, k + 1, "JOIN") && WordAt(ts, k + 2, "IN")) {
					QuoteName(ts, k + 1);
				} else if (WordAt(ts, k, "FOR") && (OpAt(ts, k + 1, ")") || OpAt(ts, k + 1, ","))) {
					QuoteName(ts, k); // (max(for))
				} else if (WordAt(ts, k, "FOR") && WordAt(ts, k + 1, "FOR") && !WordAt(ts, k + 2, "IN")) {
					QuoteName(ts, k); // (max(c) AS for FOR k IN ...)
				}
			}
			bool unpivot = WordAt(ts, i, "UNPIVOT");
			if (strict && unpivot) {
				// (a) FOR n IN ((x), (y)): columns in parentheses for values in parentheses, and only for those
				idx_t in = open + 1;
				while (in < end && !WordAt(ts, in, "IN")) {
					in = OpAt(ts, in, "(") ? Past(in) : in + 1;
				}
				if (OpAt(ts, in + 1, "(")) {
					for (auto &column : SplitTopLevel(ts, in + 2, Past(in + 1) - 1)) {
						if (column.first < column.second && OpAt(ts, open + 1, "(") != OpAt(ts, column.first, "(")) {
							SyntaxError(column.first);
						}
					}
				}
			}
			if (unpivot && WordAt(ts, end, "AS") && IsName(end + 1)) {
				// (any name: the alias of UNPIVOT is no strictIdentifier)
				if (In(end + 1, JoinWords()) || In(end + 1, ClauseWords())) {
					QuoteName(ts, end + 1);
				}
				skip_until = end + 2;
			} else if (strict && !unpivot && IsName(end) && !Follows(end) && !In(end, JoinWords()) &&
			           !(In(end, ClauseWords()) && StartsClause(end))) {
				SyntaxError(end);
			} else if (end < ts.size()) {
				skip_until = MaxValue<idx_t>(end, Alias(end));
			}
			return;
		}
		if (JoinType(i)) {
			while (!WordAt(ts, i, "JOIN")) {
				i++;
			}
			skip_until = i + 1;
			level.place = Place::RELATION;
			return;
		}
		if (WordAt(ts, i, "ON") && level.place != Place::CONDITION) {
			level.place = Place::CONDITION;
			return;
		}
		if (WordAt(ts, i, "ON")) {
			return;
		}
		if (WordAt(ts, i, "USING") && OpAt(ts, i + 1, "(")) {
			level.place = Place::AFTER_ALIAS;
			skip_until = Past(i + 1);
			return;
		}
		if (level.place == Place::AFTER_RELATION) {
			ClauseWordOperand(i);
			idx_t end = Alias(i);
			if (end > i) {
				level.place = Place::AFTER_ALIAS;
				skip_until = end;
				return;
			}
		}
		if (WordAt(ts, i, "USING") || (WordAt(ts, i, "LATERAL") && !Follows(i))) {
			SyntaxError(i);
		}
		if (!strict && (WordAt(ts, i, "ASOF") || WordAt(ts, i, "POSITIONAL")) && JoinType(i + 1)) {
			return;
		}
		// (a clause: SELECT starts the next FROM; FROM t SELECT ..., t1 UNION SELECT ...)
		level.place = Place::NONE;
		if (WordAt(ts, i, "SELECT")) {
			level.select = true;
		} else if (WordAt(ts, i, "WITH")) {
			NamedQueries(i);
		}
	}
};

//! End of the clause starting at `i`: the first token at the same nesting depth that starts another clause.
idx_t ClauseEnd(const Tokens &ts, idx_t i, const vector<const char *> &stop_words) {
	int64_t depth = 0;
	for (; i < ts.size(); i++) {
		auto &t = ts[i];
		if (IsEnd(t)) {
			return i;
		}
		if (IsOp(t, "(")) {
			depth++;
			continue;
		}
		if (IsOp(t, ")")) {
			if (depth == 0) {
				return i;
			}
			depth--;
			continue;
		}
		if (depth == 0 && IsWord(t) && !(i + 1 < ts.size() && IsOp(ts[i + 1], "("))) {
			// a word followed by '(' is a function call (e.g. window(...)), not a clause
			for (auto word : stop_words) {
				if (StringUtil::CIEquals(t.text, word)) {
					return i;
				}
			}
		}
	}
	return i;
}

const vector<const char *> QUERY_CLAUSES = {"SORT",   "LIMIT",     "OFFSET", "ORDER",  "CLUSTER", "DISTRIBUTE",
                                            "WINDOW", "UNION",     "EXCEPT", "MINUS",  "HAVING",  "QUALIFY",
                                            "INTERSECT", "WHERE",  "GROUP",  "LATERAL"};

//===----------------------------------------------------------------------===//
// Literal rewrites
//===----------------------------------------------------------------------===//
//! The type of a decimal literal (1.5BD, 1E2BD, 0.1) as Spark's parser gives it (Literal(java.math.BigDecimal(text))),
//! and its value written without exponent in `plain`: the unscaled value has the mantissa's digits (leading zeros do
//! not count), the scale is the number of fraction digits minus the exponent; a precision below the scale becomes the
//! scale (0.01 is DECIMAL(2,2)), a negative scale becomes 0 with the precision widened (1E2BD is DECIMAL(3,0) 100).
string DecimalTypeForLiteral(const string &number, string &plain) {
	auto e = number.find_first_of("eE");
	auto mantissa = number.substr(0, e);
	int64_t exponent = 0;
	if (e != string::npos) {
		auto text = number.substr(e + 1);
		bool negative = !text.empty() && text[0] == '-';
		if (!text.empty() && (text[0] == '-' || text[0] == '+')) {
			text = text.substr(1);
		}
		auto first = text.find_first_not_of('0');
		text = first == string::npos ? "0" : text.substr(first);
		// beyond any precision Spark accepts (38): keep the exponent small enough not to overflow
		exponent = text.size() > 6 ? 1000000 : std::stoll(text);
		exponent = negative ? -exponent : exponent;
	}
	auto point = mantissa.find('.');
	auto int_part = mantissa.substr(0, point);
	auto frac_part = point == string::npos ? string() : mantissa.substr(point + 1);
	auto unscaled = int_part + frac_part;
	auto first = unscaled.find_first_not_of('0');
	unscaled = first == string::npos ? "0" : unscaled.substr(first);
	int64_t scale = int64_t(frac_part.size()) - exponent;
	int64_t precision = int64_t(unscaled.size());
	if (precision < scale) {
		precision = scale;
	} else if (scale < 0) {
		precision -= scale;
		if (precision <= 38) {
			unscaled += string(idx_t(-scale), '0');
		}
		scale = 0;
	}
	if (precision > 38) {
		throw ParserException("[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision %lld exceeds max "
		                      "precision 38.",
		                      (long long)precision);
	}
	if (int64_t(unscaled.size()) <= scale) {
		unscaled = string(idx_t(scale) - unscaled.size() + 1, '0') + unscaled;
	}
	plain = scale == 0 ? unscaled
	                   : unscaled.substr(0, unscaled.size() - idx_t(scale)) + "." +
	                         unscaled.substr(unscaled.size() - idx_t(scale));
	return "DECIMAL(" + to_string(precision) + "," + to_string(scale) + ")";
}

bool IsSparkOperator(const string &op) {
	static const unordered_set<string> ops = {"<=>", "<=", ">=", "<>", "!=", "==", "||", "->", "=>", "::", "&&"};
	return ops.count(op) > 0;
}

//! Does a timestamp literal's text end with a zone designator (`Z`, `+05:30`, `UTC`, `America/New_York`) after a time?
bool EndsWithZone(const string &literal) {
	static const std::regex zoned(
	    R"(^\s*[+-]?[0-9]{1,7}-[0-9]{1,2}-[0-9]{1,2}[ T][0-9:.]+\s*(?:Z|z|[+-][0-9]{1,2}(?::?[0-9]{2}){0,2}|\s[A-Za-z][A-Za-z0-9_/+-]*)\s*$)");
	// std::regex recurses once per character: match only the trimmed text, and no valid literal is longer than 128
	// characters once trimmed (a zone name is at most a few dozen)
	auto begin = literal.find_first_not_of(" \t\n\r\f\v");
	if (begin == string::npos) {
		return false;
	}
	auto end = literal.find_last_not_of(" \t\n\r\f\v");
	if (end - begin + 1 > 128) {
		return false;
	}
	return std::regex_match(literal.begin() + begin, literal.begin() + end + 1, zoned);
}

string LiteralText(const MatcherToken &t);

//! Spark's special datetime values (DateTimeUtils.specialDate / specialTimestamp): DATE / TIMESTAMP / TIMESTAMP_NTZ
//! 'epoch' | 'now' | 'today' | 'tomorrow' | 'yesterday' [zone] as DuckDB SQL (kind 'D', 'T', 'N'), else empty.
//! current_date() / current_timestamp() as calls, which no column or alias can shadow; a zone after the word is
//! accepted only after epoch / today / tomorrow / yesterday and only if it looks like one (the tokenizer has no
//! session: an approximate check), else the literal stays and is INVALID_TYPED_LITERAL.
string SpecialDatetimeValue(const string &literal, char kind) {
	auto text = StringUtil::Lower(literal);
	StringUtil::Trim(text);
	auto space = text.find_first_of(" \t\n\r\f\v");
	auto word = text.substr(0, space);
	auto zone = space == string::npos ? string() : text.substr(space);
	StringUtil::Trim(zone);
	static const std::regex ZONE(
	    R"(z|(utc|gmt|ut)([+-]\d{1,2}(:?\d{2})?)?|[+-]\d{1,2}(:?\d{2})?|[a-z_]+(/[a-z_+\-0-9]+)+|[a-z]{3,4})");
	// (std::regex recurses once per character: a zone is at most a few dozen characters, and a longer text is none;
	// a 1 MB literal overflowed the stack, mutate seed 1)
	if (!zone.empty() && (word == "now" || zone.size() > 128 || !std::regex_match(zone, ZONE))) {
		return string();
	}
	string day = word == "today" || word == "now" ? "current_date ( )"
	             : word == "tomorrow"             ? "current_date ( ) + 1"
	             : word == "yesterday"            ? "current_date ( ) - 1"
	                                              : string();
	switch (kind) {
	case 'D':
		if (word == "epoch") {
			return "DATE '1970-01-01'";
		}
		return day.empty() ? string() : "( " + day + " )";
	case 'T':
		// TIMESTAMP 'epoch' is the instant 0 (not a wall clock in the session zone)
		if (word == "epoch") {
			return "CAST ( '1970-01-01 00:00:00Z' AS TIMESTAMP )";
		}
		if (word == "now") {
			return "current_timestamp ( )";
		}
		return day.empty() ? string() : "CAST ( " + day + " AS TIMESTAMP )";
	default:
		// TIMESTAMP_NTZ: the session zone's wall clock
		if (word == "epoch") {
			return "CAST ( '1970-01-01 00:00:00' AS TIMESTAMP_NTZ )";
		}
		if (word == "now") {
			return "localtimestamp ( )";
		}
		return day.empty() ? string() : "CAST ( " + day + " AS TIMESTAMP_NTZ )";
	}
}

void RewriteLiterals(Tokens &ts, bool strict) {
	for (idx_t i = 0; i < ts.size(); i++) {
		auto &t = ts[i];
		// X'hex' (one token): an odd number of digits gets a leading 0, as Spark's parser pads it (DuckDB rejects it)
		if (t.type == TokenType::STRING_LITERAL && t.text.size() >= 3 && (t.text[0] | 0x20) == 'x' && t.text[1] == '\'' &&
		    t.text.back() == '\'') {
			auto hex = t.text.substr(2, t.text.size() - 3);
			if (hex.size() % 2 == 1 && hex.find_first_not_of("0123456789abcdefABCDEF") == string::npos) {
				auto length = t.length;
				ts[i] = MatcherToken(t.text.substr(0, 2) + "0" + hex + "'", t.offset, TokenType::STRING_LITERAL);
				ts[i].length = length;
				continue;
			}
		}
		if (IsWord(t, "TIMESTAMP_NTZ") && i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL &&
		    ts[i + 1].text.size() >= 2 && ts[i + 1].text[0] == '\'') {
			// TIMESTAMP_NTZ '...' as a CAST, whose TIMESTAMP_NTZ target keeps the wall clock time out of DST gaps
			auto offset = t.offset;
			auto special = SpecialDatetimeValue(LiteralText(ts[i + 1]), 'N');
			if (!special.empty()) {
				auto tokens = Lex(special, offset);
				Replace(ts, i, i + 2, tokens);
				i += tokens.size() - 1;
				continue;
			}
			Tokens replacement = Lex("CAST (", offset);
			replacement.push_back(ts[i + 1]);
			auto tail = Lex("AS TIMESTAMP_NTZ )", offset);
			replacement.insert(replacement.end(), tail.begin(), tail.end());
			Replace(ts, i, i + 2, replacement);
			i += replacement.size() - 1;
			continue;
		}
		if (IsWord(t, "TIMESTAMP") && i + 1 < ts.size() &&
		    ts[i + 1].type == TokenType::STRING_LITERAL && ts[i + 1].text.size() >= 2 && ts[i + 1].text[0] == '\'' &&
		    EndsWithZone(StringUtil::Replace(ts[i + 1].text.substr(1, ts[i + 1].text.size() - 2), "''", "'"))) {
			// TIMESTAMP '2024-07-01 12:30:00+05:30': a Spark timestamp is an instant, shown in the session zone (also
			// under spark.sql.timestampType=TIMESTAMP_NTZ, where the TIMESTAMP type keyword is TIMESTAMP_NTZ: hence
			// TIMESTAMP_LTZ)
			auto offset = t.offset;
			Tokens replacement = Lex("CAST (", offset);
			replacement.push_back(ts[i + 1]);
			auto tail = Lex("AS TIMESTAMP_LTZ )", offset);
			replacement.insert(replacement.end(), tail.begin(), tail.end());
			Replace(ts, i, i + 2, replacement);
			i += replacement.size() - 1;
			continue;
		}
		if (t.type == TokenType::OPERATOR && !t.text.empty() &&
		    t.text.find_first_not_of('!') == string::npos) {
			// '!' is NOT in Spark
			auto count = t.text.size();
			auto offset = t.offset;
			Tokens nots;
			for (idx_t k = 0; k < count; k++) {
				nots.emplace_back("NOT", offset, TokenType::KEYWORD);
			}
			Replace(ts, i, i + 1, nots);
			i += count - 1;
			continue;
		}
		if (t.type == TokenType::OPERATOR && t.text.size() > 1 && !IsSparkOperator(t.text) &&
		    t.text.find_first_not_of('>') != string::npos) {
			// e.g. '~-' in ~-1: Spark has no such operator, so it is two operators
			auto text = t.text;
			auto offset = t.offset;
			Tokens singles;
			for (idx_t k = 0; k < text.size(); k++) {
				singles.emplace_back(string(1, text[k]), offset + k, TokenType::OPERATOR);
			}
			Replace(ts, i, i + 1, singles);
			i--;
			continue;
		}
		if ((IsWord(t, "ANY") || IsWord(t, "SOME")) && i + 1 < ts.size() && IsOp(ts[i + 1], "(")) {
			// any(DISTINCT v) / some(v) FILTER (...) / any(v) OVER (...): Spark's bool_or under its other names, an
			// aggregate call. ANY and SOME are reserved in DuckDB's grammar (quantified comparisons, LIKE ANY), so the
			// call parses as the backquoted function name
			idx_t depth = 0, close = i + 1;
			for (; close < ts.size(); close++) {
				if (IsOp(ts[close], "(")) {
					depth++;
				} else if (IsOp(ts[close], ")") && --depth == 0) {
					break;
				}
			}
			bool aggregate_call = (i + 2 < ts.size() && IsWord(ts[i + 2], "DISTINCT")) ||
			                      (close + 1 < ts.size() && (IsWord(ts[close + 1], "OVER") || IsWord(ts[close + 1], "FILTER")));
			if (aggregate_call) {
				ts[i].text = "`" + StringUtil::Lower(t.text) + "`";
				ts[i].type = TokenType::IDENTIFIER;
				continue;
			}
		}
		if (t.type == TokenType::OPERATOR && t.text == "<>" && i > 0 && StringUtil::CIEquals(ts[i - 1].text, "STRUCT") &&
		    (i + 1 == ts.size() || ts[i + 1].text == ")" || ts[i + 1].text == "," || ts[i + 1].text == ">" ||
		     ts[i + 1].text == ";" || StringUtil::CIEquals(ts[i + 1].text, "NOT") ||
		     StringUtil::CIEquals(ts[i + 1].text, "COMMENT"))) {
			// STRUCT<> (Spark's complexDataType STRUCT NEQ) where a type ends: the empty field list `<` `>`; a column
			// named struct compared with something (`struct <> 'a'`, `struct <> x`) keeps its operator
			auto offset = t.offset;
			Tokens pair;
			pair.emplace_back("<", offset, TokenType::OPERATOR);
			pair.emplace_back(">", offset + 1, TokenType::OPERATOR);
			Replace(ts, i, i + 1, pair);
			i++;
			continue;
		}
		if (t.type == TokenType::OPERATOR && t.text.size() > 1 && t.text.find_first_not_of('>') == string::npos) {
			// ARRAY<ARRAY<INT>>: '>>' closes two type parameter lists
			auto count = t.text.size();
			auto offset = t.offset;
			Tokens gts;
			for (idx_t k = 0; k < count; k++) {
				gts.emplace_back(">", offset + k, TokenType::OPERATOR);
			}
			Replace(ts, i, i + 1, gts);
			i += count - 1;
			continue;
		}
		if (t.type != TokenType::NUMBER_LITERAL || t.text.find_first_of("0123456789") == string::npos) {
			// note: a lone '.' is tokenized as a number
			continue;
		}
		string number = t.text;
		string suffix;
		idx_t consumed = 1;
		// suffix glued to the number by the tokenizer, or an adjacent word token
		idx_t letters = number.size();
		while (letters > 0 && StringUtil::CharacterIsAlpha(number[letters - 1])) {
			letters--;
		}
		if (letters < number.size() && letters > 0) {
			suffix = number.substr(letters);
			number = number.substr(0, letters);
		} else if (i + 1 < ts.size() && IsWord(ts[i + 1]) && ts[i + 1].offset == t.offset + t.length) {
			suffix = ts[i + 1].text;
			consumed = 2;
		}
		auto upper = StringUtil::Upper(suffix);
		string type;
		if (upper == "L") {
			type = "BIGINT";
		} else if (upper == "S") {
			type = "SMALLINT";
		} else if (upper == "Y") {
			type = "TINYINT";
		} else if (upper == "D") {
			type = "DOUBLE";
		} else if (upper == "F") {
			type = "FLOAT";
		} else if (upper == "BD") {
			try {
				type = DecimalTypeForLiteral(number, number);
			} catch (ParserException &) {
				// AstBuilder.visitBigDecimalLiteral: Literal(BigDecimal) of more than 38 digits
				throw ParserException("[_LEGACY_ERROR_TEMP_0061] decimal can only support precision up to 38.");
			}
		} else if (!suffix.empty() && consumed == 1) {
			// e.g. 1E3 is a single number token - leave alone
			continue;
		} else if (suffix.empty() && number.find('.') != string::npos &&
		           number.find_first_of("eE") == string::npos) {
			// 0.1 is DECIMAL(1,1) in Spark (the leading zero does not count), DuckDB makes it DECIMAL(2,1)
			auto int_part = number.substr(0, number.find('.'));
			if (int_part.find_first_not_of('0') != string::npos) {
				// a decimal literal of more than 38 digits is an error in Spark (DuckDB makes it a DOUBLE)
				string unused;
				DecimalTypeForLiteral(number, unused);
				continue;
			}
			type = DecimalTypeForLiteral(number, number);
		} else if (suffix.empty() && number.find_first_of("eE") != string::npos) {
			// 1E3: a DOUBLE, or a DECIMAL under spark.sql.legacy.exponentLiteralAsDecimal.enabled, which the tokenizer
			// cannot read: the grammar's literal hook decides (and checks the DOUBLE range, 1E400)
			continue;
		} else {
			// plain integer literal larger than BIGINT: Spark makes it a DECIMAL(n, 0)
			bool all_digits = number.find_first_not_of("0123456789") == string::npos;
			if (!all_digits || number.size() < 19) {
				continue;
			}
			auto stripped = number.substr(MinValue(number.find_first_not_of('0'), number.size() - 1));
			if (stripped.size() > 38) {
				// Spark has no integer type wider than DECIMAL(38, 0); DuckDB would make it a BIGNUM
				throw ParserException("[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision %llu exceeds max "
				                      "precision 38.",
				                      (unsigned long long)stripped.size());
			}
			if (stripped.size() < 19 || (stripped.size() == 19 && stripped <= "9223372036854775807")) {
				continue;
			}
			if (number == "9223372036854775808" && i > 0 && IsOp(ts[i - 1], "-") && UnaryMinusAt(ts, i - 1)) {
				// -9223372036854775808 is a BIGINT: the minus belongs to the literal
				type = "BIGINT";
				upper = "L";
			} else {
				type = "DECIMAL(" + to_string(stripped.size()) + ",0)";
			}
			consumed = 1;
		}
		auto offset = t.offset;
		bool as_string = upper == "BD" || StringUtil::StartsWith(type, "DECIMAL");
		// -5L, -128Y, -9223372036854775808L: Spark's grammar reads the minus as part of an integral literal
		// (MINUS? BIGINT_LITERAL), so the result is a literal: it keeps its own digits as its decimal precision
		// (-9223372036854775807L - 0.99BD is DECIMAL(22,2)), and the minimums do not overflow the type
		bool signed_literal = upper == "L" || upper == "S" || upper == "Y";
		if (signed_literal && i > 0 && IsOp(ts[i - 1], "-") && UnaryMinusAt(ts, i - 1)) {
			number = "-" + number;
			as_string = true; // a number token cannot carry the sign
			Erase(ts, i - 1, i);
			i--;
		}
		if (upper == "L" || upper == "S" || upper == "Y") {
			// Spark rejects integral literals outside the type's range at parse time
			auto digits = number[0] == '-' ? number.substr(1) : number;
			auto stripped = digits.substr(MinValue(digits.find_first_not_of('0'), digits.size() - 1));
			string max = upper == "L" ? (number[0] == '-' ? "9223372036854775808" : "9223372036854775807")
			                          : upper == "S" ? (number[0] == '-' ? "32768" : "32767")
			                                         : (number[0] == '-' ? "128" : "127");
			bool integral = !digits.empty() && digits.find_first_not_of("0123456789") == string::npos;
			if (integral && (stripped.size() > max.size() || (stripped.size() == max.size() && stripped > max))) {
				throw ParserException("[INVALID_NUMERIC_LITERAL_RANGE] Numeric literal %s%s does not fit in range for type %s", number, suffix,
				                      StringUtil::Lower(type));
			}
		}
		if (upper == "F" || upper == "D") {
			// Spark rejects a FLOAT / DOUBLE literal beyond the type's range when it parses the query (it compares the
			// literal's decimal value with BigDecimal(Float.MaxValue) = 3.4028235E38, BigDecimal(Double.MaxValue) =
			// 1.7976931348623157E308); DuckDB (since v2.0.1) raises the failing cast only at run time
			char *end = nullptr;
			auto value = std::fabs(std::strtold(number.c_str(), &end));
			static const long double float_max = std::strtold("3.4028235E38", nullptr);
			static const long double double_max = std::strtold("1.7976931348623157E308", nullptr);
			if (end && *end == '\0' && value > (upper == "F" ? float_max : double_max)) {
				throw ParserException("[INVALID_NUMERIC_LITERAL_RANGE] Numeric literal %s does not fit in range for type %s",
				                      number, StringUtil::Lower(type));
			}
		}
		// 1L / 1S / 1Y stay literals for Spark's decimal precision rules (a literal operand counts with its own
		// digits, a CAST(1 AS INT) with the type's ten): typed_literal folds the cast back to a constant
		bool typed_integral = upper == "L" || upper == "S" || upper == "Y";
		bool typed_float = upper == "D" || upper == "F";
		Tokens replacement = Lex(typed_integral ? "system . spark . typed_literal ( CAST (" :
		                         typed_float ? "system . spark . floating_literal ( CAST (" : "CAST (", offset);
		replacement.emplace_back(as_string ? DuckStringLiteral(number) : number, offset,
		                         as_string ? TokenType::STRING_LITERAL : TokenType::NUMBER_LITERAL);
		auto tail = Lex("AS " + type + (typed_integral || typed_float ? " ) )" : " )"), offset);
		replacement.insert(replacement.end(), tail.begin(), tail.end());
		// keep the number token itself so error messages still point at it
		Replace(ts, i, i + consumed, replacement);
		i += replacement.size() - 1;
	}
	// adjacent string literals concatenate, except in a property list (OPTIONS ('key' 'value'), where Spark's
	// propertyKey and propertyValue are single literals)
	vector<bool> in_properties(ts.size(), false);
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		if ((IsWord(ts[i], "OPTIONS") || IsWord(ts[i], "TBLPROPERTIES") || IsWord(ts[i], "DBPROPERTIES") ||
		     IsWord(ts[i], "SERDEPROPERTIES") || IsWord(ts[i], "PROPERTIES")) &&
		    OpAt(ts, i + 1, "(")) {
			auto end = SkipParens(ts, i + 1);
			for (idx_t k = i + 1; k < end; k++) {
				in_properties[k] = true;
			}
		}
	}
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		auto &a = ts[i];
		auto &b = ts[i + 1];
		if (in_properties[i]) {
			continue;
		}
		if (a.type == TokenType::STRING_LITERAL && b.type == TokenType::STRING_LITERAL && !a.text.empty() &&
		    !b.text.empty() && a.text[0] == '\'' && b.text[0] == '\'') {
			if (strict && i > 1 && WordAt(ts, i - 1, "COMMENT") &&
			    (WordAt(ts, 0, "CREATE") || WordAt(ts, 0, "REPLACE") || WordAt(ts, 0, "ALTER"))) {
				// (commentSpec: one string)
				throw ParserException(QueryLocation(b.offset, b.length), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'",
				                      b.text);
			}
			auto merged = a.text.substr(0, a.text.size() - 1) + b.text.substr(1);
			auto offset = a.offset;
			auto length = b.offset + b.length - a.offset;
			ts[i] = MatcherToken(merged, offset, TokenType::STRING_LITERAL);
			ts[i].length = length;
			Erase(ts, i + 1, i + 2);
			in_properties.erase(in_properties.begin() + NumericCast<int64_t>(i + 1));
			i--;
		}
	}
}

//! INTERVAL 'str' FROM_UNIT TO TO_UNIT -> a DuckDB interval string, e.g. '1 2:03:04' DAY TO SECOND
//! Spark keeps microseconds of a seconds value and drops the digits after them (IntervalUtils: 32.99899999 is
//! 32.998999); DuckDB's interval parser rounds them
string TruncateToMicros(const string &number) {
	auto dot = number.find('.');
	if (dot == string::npos || number.size() - dot - 1 <= 6) {
		return number;
	}
	auto end = dot + 7;
	if (number.find_first_not_of("0123456789", dot + 1) < end) {
		return number; // not a plain decimal (an exponent): leave it to the parser
	}
	auto rest = number.find_first_not_of("0123456789", dot + 1);
	return number.substr(0, end) + (rest == string::npos ? string() : number.substr(rest));
}

//! The Spark value of a string literal's DuckDB text (a quote is doubled there), for error messages
string SparkText(const string &duck_text) {
	return StringUtil::Replace(duck_text, "''", "'");
}

//! Java's Character.isWhitespace and the ISO controls UTF8String.trimAll removes around an interval string
bool IntervalSpace(char c) {
	return (unsigned char)c <= 0x20;
}

string TrimIntervalSpace(const string &text) {
	idx_t start = 0, end = text.size();
	while (start < end && IntervalSpace(text[start])) {
		start++;
	}
	while (end > start && IntervalSpace(text[end - 1])) {
		end--;
	}
	return text.substr(start, end - start);
}

//! The (trimmed) text of INTERVAL 'text' <from> TO <to> has Spark's form for the range: [+|-], the first field's digits,
//! then each other field after its separator (y-m, d h:m:s.n, h:m:s.n, m:s.n) with one or two digits (a month: any)
bool MatchesIntervalRangeFormat(const string &v, bool year_month, idx_t begin, idx_t end) {
	idx_t pos = 0;
	if (pos < v.size() && (v[pos] == '+' || v[pos] == '-')) {
		pos++;
	}
	auto digits = [&](idx_t max) {
		idx_t start = pos;
		while (pos < v.size() && StringUtil::CharacterIsDigit(v[pos]) && pos - start < max) {
			pos++;
		}
		return pos > start;
	};
	if (!digits(NumericLimits<idx_t>::Maximum())) {
		return false;
	}
	for (idx_t field = begin + 1; field <= end; field++) {
		char separator = year_month ? '-' : field == 1 ? ' ' : ':';
		if (pos >= v.size() || v[pos] != separator) {
			return false;
		}
		pos++;
		if (!digits(year_month ? NumericLimits<idx_t>::Maximum() : 2)) {
			return false;
		}
	}
	if (!year_month && end == 3 && pos < v.size() && v[pos] == '.') {
		pos++;
		if (!digits(9)) {
			return false;
		}
	}
	return pos == v.size();
}

//! IntervalUtils.parseDayTimeLegacy (spark.sql.legacy.fromDayTimeString.enabled): [+|-][d ][h:]m:s[.n], `from` is
//! ignored, the fields below `to` are dropped, hours 0-23, minutes and seconds 0-59; the result in microseconds
//! (days apart). The text arrives as Spark's visitUnitToUnitInterval passes it (a leading minus of the literal
//! applied to the string). An error is _LEGACY_ERROR_TEMP_0063 like Spark's; untrimmed text fails Spark's assert.
void LegacyDayTimeString(const string &input, const string &from, const string &to, string &out,
                         QueryLocation location) {
	if (input != TrimIntervalSpace(input)) {
		throw ParserException(location, "assertion failed");
	}
	// [+|-][d ][h:]m:s[.n] (Spark's regex, groups numbered as in it), scanned by hand: std::regex recurses once per
	// character and overflows the stack on long input
	struct Group {
		bool matched = false;
		string text;
		string str() const {
			return text;
		}
	};
	Group m[10];
	auto fail = [&](const string &message) {
		throw ParserException(location, "[_LEGACY_ERROR_TEMP_0063] %s", message);
	};
	auto no_match = [&]() {
		fail("requirement failed: Interval string must match day-time format of 'd h:m:s.n': " + input +
		     ", set spark.sql.legacy.fromDayTimeString.enabled to true to restore the behavior before Spark 3.0.");
	};
	idx_t pos = 0;
	if (pos < input.size() && (input[pos] == '+' || input[pos] == '|' || input[pos] == '-')) {
		m[1] = {true, string(1, input[pos])};
		pos++;
	}
	auto run = [&]() {
		auto start = pos;
		while (pos < input.size() && StringUtil::CharacterIsDigit(input[pos])) {
			pos++;
		}
		return input.substr(start, pos - start);
	};
	auto first = run();
	if (first.empty()) {
		no_match();
	}
	vector<string> parts;
	if (pos < input.size() && input[pos] == ' ') {
		m[2] = {true, first + " "};
		m[3] = {true, first};
		pos++;
	} else {
		parts.push_back(first);
	}
	while (pos < input.size() && (input[pos] == ':' || parts.empty())) {
		if (!parts.empty()) {
			pos++;
		}
		auto part = run();
		if (part.empty()) {
			no_match();
		}
		parts.push_back(part);
	}
	if (parts.size() < 2 || parts.size() > 3) {
		no_match();
	}
	if (parts.size() == 3) {
		m[4] = {true, parts[0] + ":"};
		m[5] = {true, parts[0]};
	}
	m[6] = {true, parts[parts.size() - 2]};
	m[7] = {true, parts[parts.size() - 1]};
	if (pos < input.size() && input[pos] == '.') {
		pos++;
		auto nanos = run();
		if (nanos.empty()) {
			no_match();
		}
		m[8] = {true, "." + nanos};
		m[9] = {true, nanos};
	}
	if (pos != input.size()) {
		no_match();
	}
	auto field = [&](int group, const char *name, int64_t max) -> int64_t {
		if (!m[group].matched) {
			return 0;
		}
		auto digits = m[group].str();
		auto first = digits.find_first_not_of('0');
		digits = first == string::npos ? "0" : digits.substr(first);
		if (digits.size() > 18) {
			// java.lang.NumberFormatException of s.toLong
			fail("Error parsing interval day-time string: For input string: \"" + m[group].str() + "\"");
		}
		auto value = std::stoll(digits);
		if (value > max) {
			fail(StringUtil::Format("Error parsing interval day-time string: requirement failed: %s %lld outside "
			                        "range [0, %lld]",
			                        name, (long long)value, (long long)max));
		}
		return value;
	};
	int64_t sign = m[1].matched && m[1].str() == "-" ? -1 : 1;
	int64_t days = m[2].matched ? field(3, "day", 2147483647LL) : 0;
	int64_t hours = 0, minutes = 0, seconds = 0;
	if (m[5].matched || from == "MINUTE") {
		hours = field(5, "hour", 23);
		minutes = field(6, "minute", 59);
		seconds = field(7, "second", 59);
	} else if (m[8].matched) {
		minutes = field(6, "minute", 59);
		seconds = field(7, "second", 59);
	} else {
		hours = field(6, "hour", 23);
		minutes = field(7, "second", 59);
	}
	int64_t micros = 0;
	if (m[9].matched) {
		auto nanos = m[9].str();
		if (nanos.size() < 9) {
			nanos = (nanos + "000000000").substr(0, 9);
		}
		if (nanos.size() > 9) {
			auto first = nanos.find_first_not_of('0');
			auto significant = first == string::npos ? string("0") : nanos.substr(first);
			fail("Error parsing interval day-time string: requirement failed: nanosecond " + significant +
			     " outside range [0, 999999999]");
		}
		micros = std::stoll(nanos) / 1000;
	}
	if (to == "HOUR") {
		minutes = seconds = micros = 0;
	} else if (to == "MINUTE") {
		seconds = micros = 0;
	} else if (to != "SECOND") {
		fail("Error parsing interval day-time string: Cannot support (interval '" + input + "' " +
		     StringUtil::Lower(from) + " to " + StringUtil::Lower(to) + ") expression");
	}
	micros += hours * 3600000000LL + minutes * 60000000LL + seconds * 1000000LL;
	out = to_string(sign * days) + " days " + to_string(sign * micros) + " microseconds";
}

bool ConvertIntervalString(const string &text, const string &from, const string &to, bool negate, string &out,
                           QueryLocation location) {
	static const vector<string> year_units = {"YEAR", "MONTH"};
	static const vector<string> day_units = {"DAY", "HOUR", "MINUTE", "SECOND"};
	const vector<string> *units = nullptr;
	for (auto list : {&year_units, &day_units}) {
		if (std::find(list->begin(), list->end(), from) != list->end() &&
		    std::find(list->begin(), list->end(), to) != list->end()) {
			units = list;
		}
	}
	if (!units) {
		return false;
	}
	auto begin = std::find(units->begin(), units->end(), from) - units->begin();
	auto end = std::find(units->begin(), units->end(), to) - units->begin();
	if (begin > end) {
		return false;
	}
	if (units == &day_units && begin < end && (lex_flags & SPARK_LEX_LEGACY_DAY_TIME)) {
		// Spark applies the literal's minus to the string first (visitUnitToUnitInterval)
		auto value = SparkText(text);
		if (negate) {
			value = !value.empty() && value[0] == '-' ? value.substr(1) : "-" + value;
		}
		LegacyDayTimeString(value, from, to, out, location);
		return true;
	}
	string v = TrimIntervalSpace(text);
	if (!MatchesIntervalRangeFormat(v, units == &year_units, begin, end)) {
		// IntervalUtils.castStringToYMInterval / castStringToDTInterval: [+|-] then the fields, nothing else
		bool ym = units == &year_units;
		string pattern = "[+|-]";
		for (auto field = begin; field <= end; field++) {
			static const char *YM[] = {"y", "m"};
			static const char *DT[] = {"d", "h", "m", "s.n"};
			pattern += string(field == begin ? "" : ym ? "-" : field == 1 ? " " : ":") + (ym ? YM[field] : DT[field]);
		}
		throw ParserException(location,
		                      "[_LEGACY_ERROR_TEMP_0063] Interval string does not match %s format of `%s`, `INTERVAL "
		                      "[+|-]'%s' %s` when cast to interval %s: %s",
		                      ym ? "year-month" : "day-time", pattern, pattern, from + " TO " + to,
		                      StringUtil::Lower(from + " to " + to), SparkText(text));
	}
	bool negative = negate;
	if (!v.empty() && (v[0] == '-' || v[0] == '+')) {
		negative = negative != (v[0] == '-');
		v = v.substr(1);
	}
	vector<string> parts;
	string current;
	for (auto c : v) {
		if (StringUtil::CharacterIsDigit(c) || (c == '.' && units == &day_units)) {
			current += c;
		} else if (!current.empty()) {
			parts.push_back(current);
			current.clear();
		}
	}
	if (!current.empty()) {
		parts.push_back(current);
	}
	if (int64_t(parts.size()) != end - begin + 1) {
		return false;
	}
	for (idx_t i = 0; i < parts.size(); i++) {
		auto &unit = (*units)[begin + i];
		// Compare the integral magnitude as text: invalid literals need not fit a machine integer.
		auto field = parts[i].substr(0, parts[i].find('.'));
		auto first_digit = field.find_first_not_of('0');
		field = first_digit == string::npos ? "0" : field.substr(first_digit);
		string limit;
		if (i > 0) {
			limit = unit == "MONTH" ? "11" : unit == "HOUR" ? "23" : "59";
		} else if (unit == "YEAR") {
			limit = "178956970";
		} else if (unit == "DAY") {
			limit = "106751991";
		} else if (unit == "HOUR") {
			limit = "2562047788";
		} else if (unit == "MINUTE") {
			limit = "153722867280";
		}
		if (!limit.empty() && (field.size() > limit.size() || (field.size() == limit.size() && field > limit))) {
			throw ParserException(location, "[_LEGACY_ERROR_TEMP_0063] %srequirement failed: %s %s outside range [0, %s]",
			                      units == &year_units ? "Error parsing interval year-month string: " : "",
			                      StringUtil::Lower(unit), field, limit);
		}
		if (!out.empty()) {
			out += " ";
		}
		auto part = (*units)[begin + i] == "SECOND" ? TruncateToMicros(parts[i]) : parts[i];
		out += (negative ? "-" : "") + part + " " + StringUtil::Lower((*units)[begin + i]) + "s";
	}
	if (units == &year_units && parts.size() == 2) {
		// the months of YEAR TO MONTH are an Int: 178956970-8 is one month past it
		auto strip = [](const string &digits) {
			auto first = digits.find_first_not_of('0');
			return first == string::npos ? string("0") : digits.substr(first);
		};
		auto years = strip(parts[0]), extra = strip(parts[1]);
		auto months = years.size() > 10 || extra.size() > 10 ? NumericLimits<int64_t>::Maximum()
		                                                     : std::stoll(years) * 12 + std::stoll(extra);
		if (months > (negative ? 2147483648LL : 2147483647LL)) {
			throw ParserException(location, "[_LEGACY_ERROR_TEMP_0063] Error parsing interval year-month string: "
			                                "integer overflow");
		}
	}
	return true;
}

//! The range (e.g. "DAY TO HOUR") of an interval literal written with these units: Spark types the literal by its
//! first and last field (a week counts days, milliseconds and microseconds seconds); empty when it mixes year-month and
//! day-time units (a CalendarInterval) or a unit is not known
string IntervalLiteralRange(const vector<string> &units) {
	static const char *FIELDS[] = {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"};
	int lo = 6, hi = -1;
	for (auto &unit_p : units) {
		auto unit = StringUtil::Lower(unit_p);
		if (unit.size() > 1 && unit.back() == 's') {
			unit.pop_back();
		}
		int field;
		if (unit == "year") {
			field = 0;
		} else if (unit == "month") {
			field = 1;
		} else if (unit == "week" || unit == "day") {
			field = 2;
		} else if (unit == "hour") {
			field = 3;
		} else if (unit == "minute") {
			field = 4;
		} else if (unit == "second" || unit == "millisecond" || unit == "microsecond") {
			field = 5;
		} else {
			return string();
		}
		lo = MinValue(lo, field);
		hi = MaxValue(hi, field);
	}
	if (hi < 0 || (lo < 2) != (hi < 2)) {
		return string();
	}
	return lo == hi ? string(FIELDS[lo]) : string(FIELDS[lo]) + " TO " + FIELDS[hi];
}

//! system.spark.interval_typed(<literal>, '<range>'): the literal typed as Spark's interval of that range
Tokens WrapIntervalLiteral(Tokens literal, const string &range, idx_t offset) {
	auto result = Lex("system . spark . interval_typed (", offset);
	result.insert(result.end(), literal.begin(), literal.end());
	auto tail = Lex(", " + DuckStringLiteral(range) + " )", offset);
	result.insert(result.end(), tail.begin(), tail.end());
	return result;
}

//! `interval` at i names a table, a CTE or a column list's relation, not an expression (it is non-reserved in Spark)
bool IntervalIsName(const Tokens &ts, idx_t i) {
	if (i == 0) {
		return true;
	}
	for (auto word : {"TABLE", "INTO", "VIEW", "AS", "WITH", "FROM", "JOIN", "UPDATE", "EXISTS", "FUNCTION"}) {
		if (WordAt(ts, i - 1, word)) {
			return true;
		}
	}
	return OpAt(ts, i - 1, ".");
}

//! A unit word of Spark's interval strings and multi-unit literals (IntervalUtils.stringToInterval), singular and
//! lower case, or empty
string IntervalUnitWord(const string &word) {
	auto unit = StringUtil::Lower(word);
	if (unit.size() > 1 && unit.back() == 's') {
		unit.pop_back();
	}
	static const unordered_set<string> UNITS = {"year", "month", "week", "day", "hour", "minute", "second",
	                                            "millisecond", "microsecond"};
	return UNITS.count(unit) ? unit : string();
}

//! [+|-] digits [. digits]: a value of a multi-unit interval
bool IsIntervalNumber(const string &text) {
	idx_t pos = !text.empty() && (text[0] == '+' || text[0] == '-') ? 1 : 0;
	idx_t digits = 0, dots = 0;
	for (; pos < text.size(); pos++) {
		if (StringUtil::CharacterIsDigit(text[pos])) {
			digits++;
		} else if (text[pos] == '.' && dots == 0) {
			dots++;
		} else {
			return false;
		}
	}
	return digits > 0;
}

//! INTERVAL 'text' without a unit after it, read like IntervalUtils.stringToInterval: an optional leading `interval`,
//! then pairs of a [+|-] number and a unit, separated by white space (a sign may stand apart from its number; only
//! seconds take a fraction). `normalized` is the text for DuckDB's interval parser ("3 year -1 month"); false when the
//! text is not such a string.
bool ParseIntervalUnitsString(const string &text, string &normalized, vector<string> &units) {
	vector<string> words;
	string word;
	for (idx_t k = 0; k <= text.size(); k++) {
		if (k == text.size() || IntervalSpace(text[k])) {
			if (!word.empty()) {
				words.push_back(std::move(word));
				word.clear();
			}
		} else {
			word += text[k];
		}
	}
	idx_t i = !words.empty() && StringUtil::Lower(words[0]) == "interval" ? 1 : 0;
	if (i == words.size()) {
		return false;
	}
	while (i < words.size()) {
		string number = words[i++];
		if ((number == "+" || number == "-") && i < words.size()) {
			number += words[i++];
		}
		if (!IsIntervalNumber(number) || i == words.size()) {
			return false;
		}
		auto unit = IntervalUnitWord(words[i++]);
		if (unit.empty() || (number.find('.') != string::npos && unit != "second")) {
			return false;
		}
		normalized += (normalized.empty() ? "" : " ") + number + " " + unit;
		units.push_back(unit);
	}
	return true;
}

//! Spark's multi-unit interval literal (INTERVAL 2 DAYS 3 HOURS, INTERVAL '5' DAY): the units are added up into a
//! CalendarInterval and converted to the literal's ANSI type with exact arithmetic, so a sum past an Int of months or a
//! Long of microseconds is an error when the statement is parsed
void CheckIntervalLiteralOverflow(const vector<pair<string, string>> &values) {
	hugeint_t months = 0, micros = 0;
	for (auto &value : values) {
		auto unit = IntervalUnitWord(value.second);
		if (unit.empty() || value.first.find('.') != string::npos) {
			return;
		}
		auto text = value.first[0] == '+' || value.first[0] == '-' ? value.first.substr(1) : value.first;
		auto first_digit = text.find_first_not_of('0');
		text = first_digit == string::npos ? "0" : text.substr(first_digit);
		if (value.first[0] == '-') {
			text = "-" + text;
		}
		hugeint_t amount;
		if (text.size() > 21) {
			// AstBuilder.visitMultiUnitsInterval: IntervalUtils' overflow, wrapped as _LEGACY_ERROR_TEMP_0062
			throw ParserException("[_LEGACY_ERROR_TEMP_0062] Error parsing interval, %s.",
			                      unit == "year" || unit == "month" ? "integer overflow" : "long overflow");
		}
		if (!TryCast::Operation(string_t(text), amount)) {
			return;
		}
		if (unit == "year") {
			months += amount * hugeint_t(12);
		} else if (unit == "month") {
			months += amount;
		} else {
			static const unordered_map<string, int64_t> FACTORS = {
			    {"week", 7 * Interval::MICROS_PER_DAY}, {"day", Interval::MICROS_PER_DAY},
			    {"hour", Interval::MICROS_PER_HOUR},     {"minute", Interval::MICROS_PER_MINUTE},
			    {"second", Interval::MICROS_PER_SEC},    {"millisecond", Interval::MICROS_PER_MSEC},
			    {"microsecond", 1}};
			micros += amount * hugeint_t(FACTORS.at(unit));
		}
	}
	if (months > hugeint_t(NumericLimits<int32_t>::Maximum()) || months < hugeint_t(NumericLimits<int32_t>::Minimum())) {
		throw ParserException("[_LEGACY_ERROR_TEMP_0062] Error parsing interval, integer overflow.");
	}
	if (micros > hugeint_t(NumericLimits<int64_t>::Maximum()) || micros < hugeint_t(NumericLimits<int64_t>::Minimum())) {
		throw ParserException("long overflow");
	}
}

//===----------------------------------------------------------------------===//
// Query clause rewrites
//===----------------------------------------------------------------------===//
bool IsGenerator(const string &name) {
	auto lower = StringUtil::Lower(name);
	return lower == "explode" || lower == "explode_outer" || lower == "posexplode" || lower == "posexplode_outer" ||
	       lower == "inline" || lower == "inline_outer" || lower == "stack" || lower == "json_tuple";
}

//! A window specification's Hive clauses (OVER (DISTRIBUTE BY a SORT BY b), OVER (CLUSTER BY a), also in a named
//! WINDOW): PARTITION BY / ORDER BY (CLUSTER BY: PARTITION BY). `open`: its parenthesis.
static void RewriteWindowSpec(Tokens &ts, idx_t open) {
	auto close = SkipParens(ts, open);
	for (idx_t k = open + 1; k + 1 < close; k++) {
		if (IsOp(ts[k], "(")) {
			k = SkipParens(ts, k) - 1;
			continue;
		}
		if (WordAt(ts, k, "DISTRIBUTE") && WordAt(ts, k + 1, "BY")) {
			ts[k] = MatcherToken("PARTITION", ts[k].offset, TokenType::KEYWORD);
		} else if (WordAt(ts, k, "SORT") && WordAt(ts, k + 1, "BY")) {
			ts[k] = MatcherToken("ORDER", ts[k].offset, TokenType::KEYWORD);
		} else if (WordAt(ts, k, "CLUSTER") && WordAt(ts, k + 1, "BY")) {
			// CLUSTER BY x: PARTITION BY x only (AstBuilder.visitWindowDef: no order, so a ranking or offset
			// function over it is not ordered)
			ts[k] = MatcherToken("PARTITION", ts[k].offset, TokenType::KEYWORD);
		}
	}
}

static bool IsNameToken(const MatcherToken &t);

//! The WINDOW clause at ts[w]. A definition that names another window (w2 AS w, w2 AS (w)), defined before or after it,
//! becomes that one's specification: AstBuilder.withWindowClause, which looks a name up as written (the lenient dialect
//! also in another case) and refuses one that is itself such a reference (the lenient dialect follows it).
static void RewriteWindowDefinitions(Tokens &ts, idx_t w, bool strict) {
	struct Definition {
		string name;
		idx_t start, end; // the tokens after AS
		optional_idx reference;
	};
	vector<Definition> definitions;
	bool references = false;
	idx_t k = w + 1;
	while (k + 2 < ts.size() && IsNameToken(ts[k]) && WordAt(ts, k + 1, "AS")) {
		Definition definition;
		definition.name = LiteralText(ts[k]);
		definition.start = k + 2;
		if (OpAt(ts, k + 2, "(")) {
			RewriteWindowSpec(ts, k + 2);
			definition.end = SkipParens(ts, k + 2);
			if (definition.end == k + 5 && IsNameToken(ts[k + 3])) {
				definition.reference = k + 3;
			}
		} else if (IsNameToken(ts[k + 2])) {
			definition.end = k + 3;
			definition.reference = k + 2;
		} else {
			return;
		}
		references = references || definition.reference.IsValid();
		k = definition.end;
		definitions.push_back(std::move(definition));
		if (!OpAt(ts, k, ",")) {
			break;
		}
		k++;
	}
	if (!references) {
		return;
	}
	auto find = [&](const string &name) -> optional_idx {
		for (idx_t pass = 0; pass < (strict ? 1 : 2); pass++) {
			for (idx_t d = 0; d < definitions.size(); d++) {
				if (pass == 0 ? definitions[d].name == name : StringUtil::CIEquals(definitions[d].name, name)) {
					return d;
				}
			}
		}
		return optional_idx();
	};
	vector<Tokens> specs;
	for (auto &definition : definitions) {
		auto target = &definition;
		for (idx_t steps = 0; target->reference.IsValid(); steps++) {
			auto &token = ts[target->reference.GetIndex()];
			auto found = find(LiteralText(token));
			if (!found.IsValid()) {
				throw ParserException(QueryLocation(token.offset, token.text.size()),
				                      "[INVALID_SQL_SYNTAX.UNRESOLVED_WINDOW_REFERENCE] Invalid SQL syntax: Cannot "
				                      "resolve window reference `%s`.",
				                      LiteralText(token));
			}
			target = &definitions[found.GetIndex()];
			if (target->reference.IsValid() && (strict || steps > definitions.size())) {
				throw ParserException(QueryLocation(token.offset, token.text.size()),
				                      "[INVALID_SQL_SYNTAX.INVALID_WINDOW_REFERENCE] Invalid SQL syntax: Window "
				                      "reference `%s` is not a window specification.",
				                      LiteralText(token));
			}
		}
		specs.emplace_back(ts.begin() + NumericCast<int64_t>(target->start), ts.begin() + NumericCast<int64_t>(target->end));
	}
	for (idx_t d = definitions.size(); d-- > 0;) {
		if (definitions[d].reference.IsValid()) {
			Replace(ts, definitions[d].start, definitions[d].end, std::move(specs[d]));
		}
	}
}

//! Window specifications, before the query-level SORT / CLUSTER / DISTRIBUTE BY rewrites, which mean something else
//! outside a window
void RewriteWindowSpecs(Tokens &ts, bool strict) {
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		if (WordAt(ts, i, "OVER") && OpAt(ts, i + 1, "(")) {
			RewriteWindowSpec(ts, i + 1);
		} else if (WordAt(ts, i, "WINDOW") && !OpAt(ts, i + 1, "(")) {
			RewriteWindowDefinitions(ts, i, strict);
		}
	}
}

//! ts[i] (a comma) separates the items of a FROM clause: going back at its parenthesis depth, a FROM comes before
//! any other clause keyword
static bool InFromList(const Tokens &ts, idx_t i) {
	int64_t depth = 0;
	for (idx_t k = i; k-- > 0;) {
		if (OpAt(ts, k, ")")) {
			depth++;
		} else if (OpAt(ts, k, "(")) {
			if (depth == 0) {
				return false;
			}
			depth--;
		} else if (depth == 0) {
			if (WordAt(ts, k, "FROM")) {
				return true;
			}
			for (auto word : {"SELECT", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "WINDOW", "QUALIFY",
			                  "SET", "BY", "ON", "USING"}) {
				if (WordAt(ts, k, word)) {
					return false;
				}
			}
		}
	}
	return false;
}


//! The name of Spark's range (a column id) for the call range(...) at ts[i], by its number of arguments; empty for
//! none it takes
Tokens RangeFunctionName(const Tokens &ts, idx_t i) {
	auto close = SkipParens(ts, i + 1);
	idx_t args = 0, depth = 0;
	for (idx_t k = i + 2; k + 1 < close; k++) {
		if (OpAt(ts, k, "(")) {
			depth++;
		} else if (OpAt(ts, k, ")")) {
			depth--;
		} else if (depth == 0 && OpAt(ts, k, ",")) {
			args++;
		}
	}
	args = close > i + 3 ? args + 1 : 0;
	if (args < 1 || args > 4) {
		return {};
	}
	return Lex("system . spark . spark_range_" + to_string(args), ts[i].offset);
}

void RewriteRangeCalls(Tokens &ts);

void RewriteQueryClauses(Tokens &ts, bool strict) {
	RewriteWindowSpecs(ts, strict);
	RewriteRangeCalls(ts);
	for (idx_t i = 0; i < ts.size(); i++) {
		// the INTERVAL rewrites below leave ts[i] unchanged unless they replace it and continue
		const bool is_interval = WordAt(ts, i, "INTERVAL");
		// INTERVAL 5 DAYS 3 HOURS ... / INTERVAL -'100' YEAR -> INTERVAL '5 days 3 hours'
		if (is_interval) {
			idx_t j = i + 1;
			string text;
			idx_t units = 0;
			vector<string> unit_names;
			vector<pair<string, string>> values;
			bool fractional = false;
			while (j + 1 < ts.size()) {
				bool negative = false;
				idx_t k = j;
				if (OpAt(ts, k, "-")) {
					negative = true;
					k++;
				}
				if (k + 1 >= ts.size() || !IsWord(ts[k + 1])) {
					break;
				}
				string number;
				if (ts[k].type == TokenType::NUMBER_LITERAL) {
					number = ts[k].text;
				} else if (ts[k].type == TokenType::STRING_LITERAL && ts[k].text.size() >= 2) {
					// INTERVAL '-\t 1' DAY: Spark reads the value with the unit appended ("-\t 1 day"), white space
					// around the number and after its sign is allowed; anything but a number is an error
					auto raw = ts[k].text.substr(1, ts[k].text.size() - 2);
					number = TrimIntervalSpace(raw);
					if (!number.empty() && (number[0] == '+' || number[0] == '-')) {
						number = number.substr(0, 1) + TrimIntervalSpace(number.substr(1));
					}
					if (!IsIntervalNumber(number)) {
						if (!IntervalUnitWord(ts[k + 1].text).empty() && !WordAt(ts, k + 2, "TO")) {
							throw ParserException(QueryLocation(ts[k].offset, ts[k].text.size()),
							                      "[_LEGACY_ERROR_TEMP_0026] Can only use numbers in the interval value "
							                      "part for multiple unit value pairs interval form, but got invalid "
							                      "value: %s",
							                      SparkText(raw));
						}
						break;
					}
					if (number != raw) {
						ts[k].text = "'" + number + "'";
					}
				} else {
					break;
				}
				auto unit = StringUtil::Lower(ts[k + 1].text);
				if ((unit == "second" || unit == "seconds") && TruncateToMicros(number) != number) {
					number = TruncateToMicros(number);
					ts[k].text = ts[k].type == TokenType::NUMBER_LITERAL ? number : "'" + number + "'";
				}
				static const unordered_set<string> known = {
				    "year", "years", "month", "months", "week", "weeks", "day", "days", "hour", "hours", "minute",
				    "minutes", "second", "seconds", "millisecond", "milliseconds", "microsecond", "microseconds"};
				if (!known.count(unit) || WordAt(ts, k + 2, "TO")) {
					break;
				}
				if (negative && !number.empty() && number[0] == '-') {
					number = number.substr(1);
				} else if (negative) {
					number = "-" + number;
				}
				text += (text.empty() ? "" : " ") + number + " " + unit;
				unit_names.push_back(unit);
				values.emplace_back(number, unit);
				fractional = fractional || (number.find('.') != string::npos && IntervalLiteralRange({unit}) != "SECOND");
				units++;
				j = k + 2;
			}
			string mixed;
			if (strict && units > 1) {
				// Spark's interval literal has either year-month or day-time fields (a CalendarInterval mixing them
				// does not exist since Spark 3.2)
				bool year_month = false, day_time = false;
				for (auto &word : StringUtil::Split(text, ' ')) {
					auto unit = StringUtil::Lower(word);
					if (unit.rfind("year", 0) == 0 || unit.rfind("month", 0) == 0) {
						year_month = true;
					} else if (!unit.empty() && isalpha((unsigned char)unit[0])) {
						day_time = true;
					}
				}
				if (year_month && day_time) {
					// a CalendarInterval only under spark.sql.legacy.interval.enabled, which the tokenizer cannot read:
					// the grammar raises the error or takes the literal (ApplyLegacyIntervalToCall)
					mixed = "MIXED [_LEGACY_ERROR_TEMP_0029] Cannot mix year-month and day-time fields: interval " + text;
				}
			}
			CheckIntervalLiteralOverflow(values);
			if (strict && units == 0) {
				// INTERVAL 10 NANOSECONDS / INTERVAL 1 fake_unit: Spark's grammar has no such unit
				// (only a number right after INTERVAL: `interval - 1 FROM t` subtracts from a column named interval)
				idx_t k = i + 1;
				if (k + 1 < ts.size() && ts[k].type == TokenType::NUMBER_LITERAL && IsWord(ts[k + 1]) &&
				    IntervalUnitWord(ts[k + 1].text).empty()) {
					auto &word = ts[k + 1].text;
					auto location = QueryLocation(ts[k + 1].offset, word.size());
					if (StringUtil::CIEquals(word, "nanosecond") || StringUtil::CIEquals(word, "nanoseconds")) {
						throw ParserException(location,
						                      "[_LEGACY_ERROR_TEMP_0062] Error parsing ' %s %s' to interval, invalid unit "
						                      "'%s'",
						                      ts[k].text, word, word);
					}
					throw ParserException(location, "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", word);
				}
			}
			// INTERVAL 30 DAY day: a unit word after the literal is the column alias
			if (units > 0 && j < ts.size() && IsWord(ts[j]) && !IntervalUnitWord(ts[j].text).empty() &&
			    !WordAt(ts, j + 1, "TO")) {
				auto as = Lex("AS", ts[j].offset);
				ts.insert(ts.begin() + NumericCast<int64_t>(j), as.begin(), as.end());
			}
			// a fraction is only typed for seconds (Spark rejects INTERVAL 1.5 HOURS; DuckDB's value stays untyped)
			auto range = fractional ? string() : IntervalLiteralRange(unit_names);
			if (units > 1 || (units == 1 && OpAt(ts, i + 1, "-"))) {
				Tokens replacement;
				replacement.emplace_back("INTERVAL", ts[i].offset, TokenType::KEYWORD);
				replacement.emplace_back(DuckStringLiteral(text), ts[i].offset, TokenType::STRING_LITERAL);
				replacement = WrapIntervalLiteral(std::move(replacement),
				                                  !mixed.empty() ? mixed : range.empty() ? "CALENDAR" : range,
				                                  ts[i].offset);
				auto size = replacement.size();
				Replace(ts, i, j, std::move(replacement));
				i += size - 1;
				continue;
			}
			if (units == 1 && !range.empty()) {
				Tokens literal(ts.begin() + NumericCast<int64_t>(i), ts.begin() + NumericCast<int64_t>(j));
				auto replacement = WrapIntervalLiteral(std::move(literal), range, ts[i].offset);
				auto size = replacement.size();
				Replace(ts, i, j, std::move(replacement));
				i += size - 1;
				continue;
			}
		}
		// interval(...) is a function call in Spark's grammar, and Spark has no such function
		if (strict && is_interval && OpAt(ts, i + 1, "(") && !IntervalIsName(ts, i)) {
			throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
			                      "[UNRESOLVED_ROUTINE] Cannot resolve function `interval` on search path "
			                      "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`].");
		}
		// INTERVAL [-]'str' UNIT TO UNIT
		if (is_interval) {
			idx_t j = i + 1;
			bool negate = false;
			if (OpAt(ts, j, "-") || OpAt(ts, j, "+")) {
				negate = OpAt(ts, j, "-");
				j++;
			}
			if (j + 3 < ts.size() && (ts[j].type == TokenType::STRING_LITERAL || ts[j].type == TokenType::NUMBER_LITERAL) &&
			    IsWord(ts[j + 1]) && WordAt(ts, j + 2, "TO") && IsWord(ts[j + 3])) {
				// AstBuilder.visitUnitToUnitInterval: the value must be a string, the pair one Spark has, and the
				// literal a single from-to unit (unitInUnitToUnit: singular units only, a plural one is a syntax error)
				auto from = StringUtil::Upper(ts[j + 1].text), to = StringUtil::Upper(ts[j + 3].text);
				static const char *const UNITS[] = {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"};
				bool from_unit = false, to_unit = false, plural = false;
				for (auto unit : UNITS) {
					from_unit = from_unit || from == unit;
					to_unit = to_unit || to == unit;
					plural = plural || from == string(unit) + "S" || to == string(unit) + "S";
				}
				if (plural && (from_unit || from.back() == 'S') && (to_unit || to.back() == 'S')) {
					// '1' MONTHS TO DAYS: Spark reads '1' MONTHS as a unit interval and fails at the second unit
					throw ParserException(QueryLocation(ts[j + 3].offset, ts[j + 3].text.size()),
					                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s': extra input '%s'.",
					                      ts[j + 3].text, ts[j + 3].text);
				}
				if (from_unit && to_unit) {
					if (ts[j].type == TokenType::NUMBER_LITERAL) {
						throw ParserException("[_LEGACY_ERROR_TEMP_0027] The value of from-to unit must be a string.");
					}
					static const vector<pair<string, string>> PAIRS = {
					    {"YEAR", "MONTH"}, {"DAY", "HOUR"},   {"DAY", "MINUTE"},   {"DAY", "SECOND"},
					    {"HOUR", "MINUTE"}, {"HOUR", "SECOND"}, {"MINUTE", "SECOND"}};
					bool supported = false;
					for (auto &pair : PAIRS) {
						supported = supported || (pair.first == from && pair.second == to);
					}
					if (!supported) {
						throw ParserException("[_LEGACY_ERROR_TEMP_0028] Intervals FROM %s TO %s are not supported.",
						                      StringUtil::Lower(ts[j + 1].text), StringUtil::Lower(ts[j + 3].text));
					}
					if (j + 4 < ts.size() &&
					    (ts[j + 4].type == TokenType::STRING_LITERAL || ts[j + 4].type == TokenType::NUMBER_LITERAL)) {
						throw ParserException("[_LEGACY_ERROR_TEMP_0024] Can only have a single from-to unit in the "
						                      "interval literal syntax.");
					}
				}
			}
			if (j + 3 < ts.size() && ts[j].type == TokenType::STRING_LITERAL && IsWord(ts[j + 1]) &&
			    WordAt(ts, j + 2, "TO") && IsWord(ts[j + 3])) {
				auto text = ts[j].text.substr(1, ts[j].text.size() - 2);
				string converted;
				auto from_unit = StringUtil::Upper(ts[j + 1].text), to_unit = StringUtil::Upper(ts[j + 3].text);
				bool day_time = from_unit != "YEAR" && from_unit != "MONTH";
				bool converts;
				try {
					converts = ConvertIntervalString(text, from_unit, to_unit, negate, converted,
					                                 QueryLocation(ts[j].offset, ts[j].text.size()));
				} catch (ParserException &e) {
					if (!day_time || (lex_flags & SPARK_LEX_REPARSE)) {
						throw;
					}
					// a day-time literal the strict pattern rejects may be what spark.sql.legacy.fromDayTimeString.enabled
					// (a setting the tokenizer cannot read) accepts: the error is raised when the statement is bound,
					// unless the grammar parses the statement again with the legacy pattern (ReparseWithLexSettings)
					ErrorData error(e);
					auto replacement = Lex("system . spark . interval_literal_error (", ts[i].offset);
					replacement.emplace_back(DuckStringLiteral(error.RawMessage()), ts[j].offset,
					                         TokenType::STRING_LITERAL);
					// the message token keeps the literal's extent: the statement's location (the text a reparse
					// reads) is computed from the tokens' extents
					replacement.back().length = ts[j].length;
					replacement.emplace_back(")", ts[j + 3].offset, TokenType::OPERATOR);
					replacement.back().length = ts[j + 3].length;
					auto size = replacement.size();
					Replace(ts, i, j + 4, std::move(replacement));
					i += size - 1;
					continue;
				}
				if (converts) {
					Tokens replacement;
					replacement.emplace_back("INTERVAL", ts[i].offset, TokenType::KEYWORD);
					replacement.emplace_back(DuckStringLiteral(converted), ts[j].offset, TokenType::STRING_LITERAL);
					replacement = WrapIntervalLiteral(std::move(replacement),
					                                  StringUtil::Upper(ts[j + 1].text) + " TO " +
					                                      StringUtil::Upper(ts[j + 3].text),
					                                  ts[i].offset);
					// no token reaches past the text it replaces (the converted string is longer than the literal):
					// the statement's location, the text a reparse reads, is computed from the tokens' extents
					auto end = ts[j + 3].offset + ts[j + 3].length;
					for (auto &token : replacement) {
						if (token.offset + token.length > end) {
							token.length = end > token.offset ? end - token.offset : 0;
						}
					}
					auto size = replacement.size();
					Replace(ts, i, j + 4, std::move(replacement));
					i += size - 1;
					continue;
				}
			}
		}
		// INTERVAL 'n unit n unit ...': typed by the units in the string ('1 year 2 days' is a CalendarInterval)
		if (is_interval && i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL &&
		    !(i + 2 < ts.size() && IsWord(ts[i + 2]) && !IntervalLiteralRange({ts[i + 2].text}).empty()) &&
		    // Leave an unrecognized trailing qualifier for the grammar to diagnose.
		    !WordAt(ts, i + 3, "TO")) {
			auto text = ts[i + 1].text.substr(1, ts[i + 1].text.size() - 2);
			string normalized;
			vector<string> unit_names;
			if (!ParseIntervalUnitsString(text, normalized, unit_names)) {
				throw ParserException(QueryLocation(ts[i].offset, ts[i + 1].offset + ts[i + 1].text.size() - ts[i].offset),
				                      "[INVALID_TYPED_LITERAL] The value of the typed literal \"INTERVAL\" is invalid: "
				                      "'%s'.",
				                      SparkText(text));
			}
			auto range = IntervalLiteralRange(unit_names);
			string mixed;
			if (strict && range.empty()) {
				// year-month and day-time units together: a CalendarInterval only with legacy.interval.enabled (the
				// grammar raises the error or takes the literal, ApplyLegacyIntervalToCall)
				mixed = "MIXED [_LEGACY_ERROR_TEMP_0029] Cannot mix year-month and day-time fields: interval '" +
				        SparkText(text) + "'";
			}
			ts[i + 1].text = DuckStringLiteral(normalized);
			{
				Tokens literal(ts.begin() + NumericCast<int64_t>(i), ts.begin() + NumericCast<int64_t>(i + 2));
				auto replacement = WrapIntervalLiteral(std::move(literal),
				                                       !mixed.empty() ? mixed : range.empty() ? "CALENDAR" : range, ts[i].offset);
				auto size = replacement.size();
				Replace(ts, i, i + 2, std::move(replacement));
				i += size - 1;
				continue;
			}
		}
		// lambda parameters named like keywords: (left, right) -> ... (array_sort comparators), all -> all * all
		{
			static const char *KEYWORD_PARAMS[] = {"LEFT", "RIGHT", "ALL", "ANY", "SOME", "ORDER", "GROUP", "TABLE", "DEFAULT"};
			auto keyword = [&](idx_t k) {
				if (k >= ts.size() || !IsWord(ts[k])) {
					return false;
				}
				for (auto word : KEYWORD_PARAMS) {
					if (IsWord(ts[k], word)) {
						return true;
					}
				}
				return false;
			};
			vector<string> params;
			idx_t body = 0;
			if (OpAt(ts, i, "(") && i + 5 < ts.size() && IsWord(ts[i + 1]) && OpAt(ts, i + 2, ",") &&
			    IsWord(ts[i + 3]) && OpAt(ts, i + 4, ")") && OpAt(ts, i + 5, "->") && (keyword(i + 1) || keyword(i + 3))) {
				params = {ts[i + 1].text, ts[i + 3].text};
				body = i + 6;
			} else if (keyword(i) && OpAt(ts, i + 1, "->") && !(i > 0 && OpAt(ts, i - 1, "."))) {
				params = {ts[i].text};
				body = i + 2;
			}
			if (!params.empty()) {
				auto end = ClauseEnd(ts, body, {});
				for (idx_t k = i; k < end; k++) {
					bool param = false;
					for (auto &name : params) {
						param = param || StringUtil::CIEquals(ts[k].text, name);
					}
					if (param && IsWord(ts[k]) && !OpAt(ts, k + 1, "(") && !(k > 0 && OpAt(ts, k - 1, "."))) {
						ts[k] = MatcherToken("__lambda_" + StringUtil::Lower(ts[k].text), ts[k].offset, TokenType::IDENTIFIER);
					}
				}
			}
		}
		// X 'hex' with a space: a binary literal (an odd number of digits gets a leading 0)
		if (i + 1 < ts.size() && IsWord(ts[i], "X") && ts[i + 1].type == TokenType::STRING_LITERAL &&
		    ts[i + 1].text.size() >= 2 && ts[i + 1].text[0] == '\'') {
			auto hex = ts[i + 1].text.substr(1, ts[i + 1].text.size() - 2);
			if (hex.find_first_not_of("0123456789abcdefABCDEF") == string::npos) {
				if (hex.size() % 2 == 1) {
					hex = "0" + hex;
				}
				auto offset = ts[i].offset;
				Tokens replacement = Lex("unhex (", offset);
				replacement.emplace_back(DuckStringLiteral(hex), offset, TokenType::STRING_LITERAL);
				replacement.emplace_back(")", offset, TokenType::OPERATOR);
				Replace(ts, i, i + 2, replacement);
				continue;
			}
		}
		// FROM `range`(...), and IDENTIFIER('range')(...) (RewriteGrammarForms): a quoted name of a table-valued function
		if (i + 2 < ts.size() && ts[i + 1].type == TokenType::IDENTIFIER && !IsWord(ts[i + 1]) && OpAt(ts, i + 2, "(") &&
		    (WordAt(ts, i, "FROM") || WordAt(ts, i, "JOIN") || WordAt(ts, i, "LATERAL"))) {
			auto name = LiteralText(ts[i + 1]);
			if (StringUtil::CIEquals(name, "range") || IsGenerator(name)) {
				ts[i + 1].text = name;
			}
		}
		// FROM range(...) / JOIN range(...) / a FROM-list `, range(...)` / LATERAL range(...): Spark's range has a
		// column named id
		// (the cheap tests first: InFromList walks back through the statement)
		if (WordAt(ts, i + 1, "range") && OpAt(ts, i + 2, "(") &&
		    (WordAt(ts, i, "FROM") || WordAt(ts, i, "JOIN") || WordAt(ts, i, "LATERAL") ||
		     (OpAt(ts, i, ",") && InFromList(ts, i)))) {
			auto name = RangeFunctionName(ts, i + 1);
			if (!name.empty()) {
				Replace(ts, i + 1, i + 2, std::move(name));
			}
			continue;
		}
		// FROM sql_keywords()
		if (WordAt(ts, i, "FROM") && WordAt(ts, i + 1, "sql_keywords") && OpAt(ts, i + 2, "(")) {
			auto offset = ts[i + 1].offset;
			Replace(ts, i + 1, i + 2, Lex("system . spark . sql_keywords", offset));
			continue;
		}
		// FROM generator(...)  ->  FROM (SELECT generator(...)) AS __generator
		if (WordAt(ts, i, "FROM") && i + 2 < ts.size() && IsWord(ts[i + 1]) && IsGenerator(ts[i + 1].text) &&
		    OpAt(ts, i + 2, "(")) {
			auto end = SkipParens(ts, i + 2);
			auto offset = ts[i + 1].offset;
			Tokens replacement = Lex("( SELECT", offset);
			replacement.insert(replacement.end(), ts.begin() + NumericCast<int64_t>(i + 1), ts.begin() + NumericCast<int64_t>(end));
			// an alias of its own (explode(...) AS e(v)) names the derived table
			bool aliased = (WordAt(ts, end, "AS") && end + 1 < ts.size() && ts[end + 1].type == TokenType::IDENTIFIER) ||
			               (end < ts.size() && ts[end].type == TokenType::IDENTIFIER);
			auto tail = Lex(aliased ? ")" : ") AS __generator", offset);
			replacement.insert(replacement.end(), tail.begin(), tail.end());
			Replace(ts, i + 1, end, replacement);
			continue;
		}
		// a query that is a VALUES list (`VALUES (1, 2) AS t(a, b)`, a view or CTAS AS VALUES ...): the same as
		// SELECT * FROM VALUES ..., which takes Spark's alias and column names (col1, col2, ...)
		if (WordAt(ts, i, "VALUES") && OpAt(ts, i + 1, "(") &&
		    (i == 0 || WordAt(ts, i - 1, "AS") || OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ";") || WordAt(ts, i - 1, "UNION") ||
		     WordAt(ts, i - 1, "DESCRIBE") ||
		     WordAt(ts, i - 1, "INTERSECT") || WordAt(ts, i - 1, "EXCEPT") || WordAt(ts, i - 1, "MINUS") ||
		     ((WordAt(ts, i - 1, "ALL") || WordAt(ts, i - 1, "DISTINCT")) && i >= 2 &&
		      (WordAt(ts, i - 2, "UNION") || WordAt(ts, i - 2, "INTERSECT") || WordAt(ts, i - 2, "EXCEPT") ||
		       WordAt(ts, i - 2, "MINUS"))))) {
			// only rows in parentheses (VALUES 1, 2 is a different form, left to the grammar)
			bool parenthesized = true;
			for (idx_t end = SkipParens(ts, i + 1); OpAt(ts, end, ","); end = SkipParens(ts, end + 1)) {
				if (!OpAt(ts, end + 1, "(")) {
					parenthesized = false;
					break;
				}
			}
			if (parenthesized) {
				auto tokens = Lex("SELECT * FROM", ts[i].offset);
				ts.insert(ts.begin() + NumericCast<int64_t>(i), tokens.begin(), tokens.end());
				continue;
			}
		}
		// FROM VALUES (...), (...) without an alias: Spark names the columns col1, col2, ...
		if (WordAt(ts, i, "FROM") && WordAt(ts, i + 1, "VALUES") && OpAt(ts, i + 2, "(")) {
			idx_t first_end = SkipParens(ts, i + 2);
			idx_t columns = 1;
			int64_t depth = 0;
			for (idx_t k = i + 3; k + 1 < first_end; k++) {
				if (IsOp(ts[k], "(")) {
					depth++;
				} else if (IsOp(ts[k], ")")) {
					depth--;
				} else if (depth == 0 && IsOp(ts[k], ",")) {
					columns++;
				}
			}
			idx_t end = first_end;
			while (OpAt(ts, end, ",") && OpAt(ts, end + 1, "(")) {
				end = SkipParens(ts, end + 1);
			}
			bool has_alias = end < ts.size() && (WordAt(ts, end, "AS") || ts[end].type == TokenType::IDENTIFIER);
			if (end < ts.size() && IsWord(ts[end]) && !has_alias) {
				// an unquoted word that is not a clause keyword is a table alias
				has_alias = true;
				for (auto w : QUERY_CLAUSES) {
					if (IsWord(ts[end], w)) {
						has_alias = false;
					}
				}
				for (auto w : {"JOIN", "INNER", "CROSS", "LEFT", "RIGHT", "FULL", "NATURAL", "ON", "USING", "PIVOT",
				               "UNPIVOT"}) {
					if (IsWord(ts[end], w)) {
						has_alias = false;
					}
				}
			}
			if (!has_alias) {
				string alias = "AS __values (";
				for (idx_t c = 0; c < columns; c++) {
					alias += (c > 0 ? " , col" : " col") + to_string(c + 1);
				}
				alias += " )";
				auto tokens = Lex(alias, end < ts.size() ? ts[end].offset : 0);
				ts.insert(ts.begin() + NumericCast<int64_t>(end), tokens.begin(), tokens.end());
			}
			continue;
		}
		// LEFT SEMI / LEFT ANTI
		if (WordAt(ts, i, "LEFT") && (WordAt(ts, i + 1, "SEMI") || WordAt(ts, i + 1, "ANTI"))) {
			Erase(ts, i, i + 1);
			continue;
		}
		// MINUS is EXCEPT (x minus FROM t: the alias of x, unless a query FROM t SELECT ... follows)
		auto from_query = [&](idx_t from) {
			int64_t depth = 0;
			for (idx_t k = from; k < ts.size() && depth >= 0; k++) {
				depth += IsOp(ts[k], "(") ? 1 : IsOp(ts[k], ")") ? -1 : 0;
				if (depth == 0 && WordAt(ts, k, "SELECT")) {
					return EndsOperand(ts, from - 2);
				}
				if (depth == 0 && (WordAt(ts, k, "UNION") || WordAt(ts, k, "EXCEPT") || WordAt(ts, k, "INTERSECT") ||
				                   WordAt(ts, k, "MINUS"))) {
					return false; // (SELECT a minus FROM t MINUS SELECT 2)
				}
			}
			return false;
		};
		if (WordAt(ts, i, "MINUS") && i > 0 && (!WordAt(ts, i + 1, "FROM") || from_query(i + 1)) &&
		    (WordAt(ts, i + 1, "SELECT") || OpAt(ts, i + 1, "(") || WordAt(ts, i + 1, "ALL") ||
		     WordAt(ts, i + 1, "DISTINCT") || WordAt(ts, i + 1, "FROM") || WordAt(ts, i + 1, "VALUES") ||
		     WordAt(ts, i + 1, "TABLE") || WordAt(ts, i + 1, "WITH"))) {
			ts[i] = MatcherToken("EXCEPT", ts[i].offset, TokenType::KEYWORD);
			continue;
		}
		// SORT BY / CLUSTER BY -> ORDER BY ; DISTRIBUTE BY x -> ORDER BY distribute_key(x), which only resolves x
		if ((WordAt(ts, i, "ORDER") || (strict && WordAt(ts, i, "CLUSTER"))) && WordAt(ts, i + 1, "BY")) {
			auto end = ClauseEnd(ts, i + 2, QUERY_CLAUSES);
			if (!strict && WordAt(ts, end, "DISTRIBUTE") && WordAt(ts, end + 1, "BY")) {
				Erase(ts, end, ClauseEnd(ts, end + 2, QUERY_CLAUSES)); // (Spark refuses it)
			}
			for (auto word : {"CLUSTER", "DISTRIBUTE", "SORT"}) {
				if (strict && WordAt(ts, end, word) && WordAt(ts, end + 1, "BY")) {
					throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
					                      "[UNSUPPORTED_FEATURE.COMBINATION_QUERY_RESULT_CLAUSES] The feature is not "
					                      "supported: Combination of ORDER BY/SORT BY/DISTRIBUTE BY/CLUSTER BY.");
				}
			}
		}
		if (strict && WordAt(ts, i, "CLUSTER") && WordAt(ts, i + 1, "BY")) {
			// a list of expressions, no sort items
			auto end = ClauseEnd(ts, i + 2, QUERY_CLAUSES);
			for (auto word : {"ASC", "DESC"}) {
				if (end > i + 3 && WordAt(ts, end - 1, word)) {
					throw ParserException(QueryLocation(ts[end - 1].offset, ts[end - 1].text.size()),
					                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '" + ts[end - 1].text + "'.");
				}
			}
		}
		if (strict && WordAt(ts, i, "CLUSTER") && WordAt(ts, i + 1, "BY") &&
		    ClauseEnd(ts, i + 2, QUERY_CLAUSES) > i + 2) {
			// DISTRIBUTE BY x SORT BY x: x is resolved for both (an aggregate function only in SORT BY)
			auto end = ClauseEnd(ts, i + 2, QUERY_CLAUSES);
			auto offset = ts[i].offset;
			Tokens keys(ts.begin() + NumericCast<int64_t>(i + 2), ts.begin() + NumericCast<int64_t>(end));
			auto clause = Lex("ORDER BY system . spark . distribute_key (", offset);
			clause.insert(clause.end(), keys.begin(), keys.end());
			auto comma = Lex(") ,", offset);
			clause.insert(clause.end(), comma.begin(), comma.end());
			Replace(ts, i, i + 2, std::move(clause));
			i++;
			continue;
		}
		if ((WordAt(ts, i, "SORT") || WordAt(ts, i, "CLUSTER")) && WordAt(ts, i + 1, "BY")) {
			ts[i] = MatcherToken("ORDER", ts[i].offset, TokenType::KEYWORD);
			continue;
		}
		if (WordAt(ts, i, "DISTRIBUTE") && WordAt(ts, i + 1, "BY")) {
			auto end = ClauseEnd(ts, i + 2, QUERY_CLAUSES);
			auto offset = ts[i].offset;
			if (end == i + 2) {
				continue;
			}
			// (a SORT BY that follows goes on with the list)
			bool sorted = WordAt(ts, end, "SORT") && WordAt(ts, end + 1, "BY");
			Replace(ts, end, sorted ? end + 2 : end, Lex(sorted ? ") ," : ")", offset));
			Replace(ts, i, i + 2, Lex("ORDER BY system . spark . distribute_key (", offset));
			i++;
			continue;
		}
		// GROUP BY a, b WITH ROLLUP|CUBE  ->  GROUP BY ROLLUP (a, b)
		// GROUP BY a GROUPING SETS (...)   ->  GROUP BY GROUPING SETS (...)
		if (WordAt(ts, i, "GROUP") && WordAt(ts, i + 1, "BY")) {
			auto list_start = i + 2;
			auto stops = QUERY_CLAUSES;
			stops.push_back("WITH");
			stops.push_back("GROUPING");
			auto end = ClauseEnd(ts, list_start, stops);
			if (WordAt(ts, end, "WITH") && (WordAt(ts, end + 1, "ROLLUP") || WordAt(ts, end + 1, "CUBE"))) {
				auto kind = StringUtil::Upper(ts[end + 1].text);
				auto offset = ts[end].offset;
				Erase(ts, end, end + 2);
				ts.insert(ts.begin() + NumericCast<int64_t>(end), MatcherToken(")", offset, TokenType::OPERATOR));
				auto open = Lex(kind + " (", ts[list_start].offset);
				ts.insert(ts.begin() + NumericCast<int64_t>(list_start), open.begin(), open.end());
			} else if (WordAt(ts, end, "GROUPING") && WordAt(ts, end + 1, "SETS") && end > list_start &&
			           !OpAt(ts, end - 1, ",")) {
				// the legacy form only: `GROUP BY a, GROUPING SETS (...)` (a comma) crosses a with the sets. Spark's
				// GroupingSets(sets, a, b): a and b are the grouping columns (NULL in a set without them, and the
				// order of grouping__id); SimpleSelectPost takes them from the marker
				// GROUP BY GROUPING SETS (...), __spark_grouping_list(a, b)
				if (OpAt(ts, end + 2, "(")) {
					auto sets_end = SkipParens(ts, end + 2);
					Tokens list(ts.begin() + NumericCast<int64_t>(list_start), ts.begin() + NumericCast<int64_t>(end));
					auto marker = Lex(", __spark_grouping_list (", ts[sets_end - 1].offset);
					marker.insert(marker.end(), list.begin(), list.end());
					auto close = Lex(")", ts[sets_end - 1].offset);
					marker.insert(marker.end(), close.begin(), close.end());
					ts.insert(ts.begin() + NumericCast<int64_t>(sets_end), marker.begin(), marker.end());
				}
				Erase(ts, list_start, end);
			}
			continue;
		}
		// TABLESAMPLE (BUCKET x OUT OF y) -> TABLESAMPLE (x/y*100 PERCENT)
		if (WordAt(ts, i, "TABLESAMPLE") && OpAt(ts, i + 1, "(") && WordAt(ts, i + 2, "BUCKET") &&
		    i + 7 < ts.size() && WordAt(ts, i + 4, "OUT") && WordAt(ts, i + 5, "OF")) {
			double x = std::stod(ts[i + 3].text);
			double y = std::stod(ts[i + 6].text);
			auto pct = to_string(x * 100.0 / y);
			Replace(ts, i + 2, i + 7, Lex(pct + " PERCENT", ts[i + 2].offset));
			continue;
		}
		// LATERAL VIEW [OUTER] gen(args) tbl [AS] c1, c2  ->  CROSS JOIN LATERAL (SELECT gen(args)) tbl(c1, c2)
		if (WordAt(ts, i, "LATERAL") && WordAt(ts, i + 1, "VIEW")) {
			auto offset = ts[i].offset;
			idx_t j = i + 2;
			bool outer = false;
			if (WordAt(ts, j, "OUTER")) {
				outer = true;
				j++;
			}
			idx_t name_start = j;
			while (j + 1 < ts.size() && IsWord(ts[j]) && OpAt(ts, j + 1, ".")) {
				j += 2;
			}
			if (j >= ts.size() || !IsWord(ts[j]) || !OpAt(ts, j + 1, "(")) {
				continue;
			}
			string generator = ts[j].text;
			idx_t call_end = SkipParens(ts, j + 1);
			Tokens call(ts.begin() + NumericCast<int64_t>(name_start), ts.begin() + NumericCast<int64_t>(call_end));
			if (outer && !StringUtil::EndsWith(StringUtil::Lower(generator), "_outer")) {
				call[j - name_start] = MatcherToken(generator + "_outer", ts[j].offset, TokenType::KEYWORD);
			}
			idx_t k = call_end;
			Tokens table_alias;
			vector<const char *> stop_words = QUERY_CLAUSES;
			static const case_insensitive_set_t JOIN_WORDS = {"JOIN", "INNER",   "CROSS", "LEFT", "RIGHT",
			                                                  "FULL", "NATURAL", "SEMI",  "ANTI"};
			for (auto w : {"ON", "USING", "PIVOT", "UNPIVOT", "AS"}) {
				stop_words.push_back(w);
			}
			if (!strict) {
				// (Spark's grammar has no join after a LATERAL VIEW: there these are names)
				for (auto w : {"JOIN", "INNER", "CROSS", "LEFT", "RIGHT", "FULL", "NATURAL", "SEMI", "ANTI"}) {
					stop_words.push_back(w);
				}
			}
			auto is_stop = [&](idx_t idx) {
				if (idx >= ts.size() || IsEnd(ts[idx]) || (!IsWord(ts[idx]) && ts[idx].type != TokenType::IDENTIFIER)) {
					return true;
				}
				if (!strict && JOIN_WORDS.count(ts[idx].text) &&
				    (idx + 1 >= ts.size() || WordAt(ts, idx + 1, "WHERE") || WordAt(ts, idx + 1, "GROUP") ||
				     WordAt(ts, idx + 1, "ORDER") || WordAt(ts, idx + 1, "LIMIT"))) {
					return false; // (a name: a relation follows a join word)
				}
				for (auto w : stop_words) {
					if (IsWord(ts[idx], w)) {
						return true;
					}
				}
				return false;
			};
			// (a clause word that is the relation's name is quoted, QuoteClauseNames)
			// tblName is not optional: a clause word followed by one column name is the name too (explode(r) distribute e)
			auto clause_name = [&]() {
				if (!is_stop(k) || k + 1 >= ts.size() || !IsWord(ts[k]) || WordAt(ts, k, "AS") || is_stop(k + 1)) {
					return false;
				}
				for (auto w : {"BY", "SELECT", "VIEW", "ALL", "DISTINCT", "OUTER"}) {
					if (WordAt(ts, k + 1, w)) {
						return false;
					}
				}
				return (is_stop(k + 2) && !WordAt(ts, k + 2, "AS") && !WordAt(ts, k + 2, "ON") &&
				        !WordAt(ts, k + 2, "USING") && (k + 2 >= ts.size() || IsEnd(ts[k + 2]) || IsWord(ts[k + 2]) ||
				                                         OpAt(ts, k + 2, ")") || OpAt(ts, k + 2, ",")));
			};
			if (!is_stop(k) || clause_name()) {
				if (is_stop(k)) {
					ts[k] = MatcherToken("\"" + ts[k].text + "\"", ts[k].offset, TokenType::IDENTIFIER);
				}
				QuoteName(ts, k);
				table_alias.push_back(ts[k]);
				k++;
			} else if (strict && !WordAt(ts, k, "AS")) {
				// (the table's name is not optional; AS alone is read as one)
				throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error: LATERAL VIEW needs a table name");
			}
			Tokens columns;
			bool has_as = WordAt(ts, k, "AS");
			if (has_as || !is_stop(k)) {
				if (has_as) {
					k++;
				}
				while (k < ts.size() && (IsWord(ts[k]) || ts[k].type == TokenType::IDENTIFIER)) {
					if (!columns.empty()) {
						columns.emplace_back(",", offset, TokenType::OPERATOR);
					}
					QuoteName(ts, k);
					columns.push_back(ts[k]);
					k++;
					if (OpAt(ts, k, ",") && k + 1 < ts.size() &&
					    (IsWord(ts[k + 1]) || ts[k + 1].type == TokenType::IDENTIFIER) && !is_stop(k + 1)) {
						k++;
						continue;
					}
					break;
				}
			}
			if (strict && k < ts.size() && IsWord(ts[k]) && JOIN_WORDS.count(ts[k].text)) {
				throw ParserException(QueryLocation(ts[k].offset, ts[k].text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[k].text);
			}
			Tokens replacement = Lex("CROSS JOIN LATERAL ( SELECT", offset);
			replacement.insert(replacement.end(), call.begin(), call.end());
			replacement.emplace_back(")", offset, TokenType::OPERATOR);
			replacement.emplace_back("AS", offset, TokenType::KEYWORD);
			if (table_alias.empty()) {
				table_alias.emplace_back("__lateral_view", offset, TokenType::KEYWORD);
			}
			replacement.insert(replacement.end(), table_alias.begin(), table_alias.end());
			if (!columns.empty()) {
				replacement.emplace_back("(", offset, TokenType::OPERATOR);
				replacement.insert(replacement.end(), columns.begin(), columns.end());
				replacement.emplace_back(")", offset, TokenType::OPERATOR);
			}
			Replace(ts, i, k, replacement);
			i += replacement.size() - 1;
			continue;
		}
	}
}

//===----------------------------------------------------------------------===//
// Statement rewrites. `ts` holds one statement (without terminator).
//===----------------------------------------------------------------------===//

//! The value of a string literal token (DuckDB spelling after RewriteLiterals), or the token's text
string LiteralText(const MatcherToken &t) {
	if (t.type == TokenType::STRING_LITERAL && t.text.size() >= 2 && t.text[0] == '\'') {
		return StringUtil::Replace(t.text.substr(1, t.text.size() - 2), "''", "'");
	}
	if (t.text.size() >= 2 && t.text[0] == '`' && t.text.back() == '`') {
		return StringUtil::Replace(t.text.substr(1, t.text.size() - 2), "``", "`");
	}
	if (t.text.size() >= 2 && t.text[0] == '"' && t.text.back() == '"') {
		return StringUtil::Replace(t.text.substr(1, t.text.size() - 2), "\"\"", "\"");
	}
	return t.text;
}

//! The statement text as written from the start of ts[from] to the end of ts[to - 1] (tokens joined by spaces when
//! the text is not known)
string SourceText(const Tokens &ts, idx_t from, idx_t to) {
	if (from >= to) {
		return string();
	}
	if (current_sql) {
		auto &sql = *current_sql;
		auto begin = ts[from].offset;
		auto end = ts[to - 1].offset + ts[to - 1].length;
		bool written = true;
		for (idx_t k = from; k < to; k++) {
			written = written && ts[k].length > 0;
		}
		if (written && begin <= end && end <= sql.size()) {
			return sql.substr(begin, end - begin);
		}
	}
	return Join(ts, from, to, " ");
}

//! The end of the DEFAULT expression of a column definition that starts at ts[k]
idx_t DefaultEnd(const Tokens &ts, idx_t k) {
	int64_t inner = 0;
	for (; k < ts.size() && !IsEnd(ts[k]); k++) {
		if (IsOp(ts[k], "(")) {
			inner++;
		} else if (IsOp(ts[k], ")")) {
			if (inner == 0) {
				break;
			}
			inner--;
		} else if (inner == 0 && (IsOp(ts[k], ",") || IsWord(ts[k], "COMMENT") || IsWord(ts[k], "FIRST") ||
		                          IsWord(ts[k], "AFTER") || IsWord(ts[k], "DEFAULT") ||
		                          (IsWord(ts[k], "NOT") && WordAt(ts, k + 1, "NULL") && !WordAt(ts, k - 1, "IS")) ||
		                          IsWord(ts[k], "PRIMARY") || IsWord(ts[k], "GENERATED"))) {
			break;
		}
	}
	return k;
}

//! ALTER TABLE: the DEFAULT expression at ts[start] becomes system.spark.column_default('<text as written>', expression),
//! which DESCRIBE and SHOW CREATE TABLE read (CREATE TABLE keeps the texts in the table's tags). Returns its end
idx_t KeepDefaultText(Tokens &ts, idx_t start) {
	auto end = DefaultEnd(ts, start);
	if (end == start) {
		return end;
	}
	auto offset = ts[start].offset;
	auto open = Lex("system . spark . column_default ( " + DuckStringLiteral(SourceText(ts, start, end)) + " ,", offset);
	auto close = Lex(")", offset);
	for (auto tokens : {&open, &close}) {
		for (auto &token : *tokens) {
			token.length = 0;
		}
	}
	ts.insert(ts.begin() + NumericCast<int64_t>(end), close.begin(), close.end());
	ts.insert(ts.begin() + NumericCast<int64_t>(start), open.begin(), open.end());
	return end + open.size() + close.size();
}

string JsonQuote(const string &value) {
	string out = "\"";
	for (auto c : value) {
		switch (c) {
		case '"':
			out += "\\\"";
			break;
		case '\\':
			out += "\\\\";
			break;
		case '\n':
			out += "\\n";
			break;
		case '\r':
			out += "\\r";
			break;
		case '\t':
			out += "\\t";
			break;
		default:
			if (static_cast<unsigned char>(c) < 0x20) {
				char buffer[8];
				snprintf(buffer, sizeof(buffer), "\\u%04x", static_cast<unsigned char>(c));
				out += buffer;
			} else {
				out += c;
			}
		}
	}
	return out + "\"";
}

string JsonList(const vector<string> &values) {
	string out = "[";
	for (idx_t i = 0; i < values.size(); i++) {
		out += (i ? "," : "") + JsonQuote(values[i]);
	}
	return out + "]";
}

string JsonPairs(const vector<pair<string, string>> &values) {
	string out = "[";
	for (idx_t i = 0; i < values.size(); i++) {
		out += string(i ? "," : "") + "[" + JsonQuote(values[i].first) + "," + JsonQuote(values[i].second) + "]";
	}
	return out + "]";
}

//! Spark's propertyList `(key [=] value, ...)` (OPTIONS, TBLPROPERTIES, DBPROPERTIES; values are optional, as in
//! UNSET TBLPROPERTIES and partition specs) between ts[open] == '(' and its closing parenthesis. A value is
//! unquoted, a boolean lower-cased (Spark's visitPropertyValue); a missing value is a NULL `has_value`.
struct SparkProperty {
	string key;
	string value;
	bool has_value = false;
	//! the value was a string literal (a partition value: Spark keeps other literals' text)
	bool string_value = false;
	//! the value's tokens as written, without white space (ParserRuleContext.getText)
	string raw;
	//! the value is the NULL literal
	bool null_literal = false;
};

vector<SparkProperty> PropertyList(const Tokens &ts, idx_t open) {
	vector<SparkProperty> result;
	auto close = SkipParens(ts, open);
	if (close <= open + 1) {
		return result;
	}
	idx_t item = open + 1;
	auto finish_item = [&](idx_t end) {
		if (end <= item) {
			return;
		}
		SparkProperty property;
		idx_t key_end = end;
		for (idx_t k = item; k < end; k++) {
			if (IsOp(ts[k], "=")) {
				key_end = k;
				break;
			}
		}
		idx_t value_start = key_end + 1;
		if (key_end == end && end - item >= 2) {
			auto &last = ts[end - 1];
			bool literal = last.type == TokenType::STRING_LITERAL || last.type == TokenType::NUMBER_LITERAL ||
			               IsWord(last, "TRUE") || IsWord(last, "FALSE") || IsOp(last, "-");
			if (literal && !OpAt(ts, end - 2, ".")) {
				key_end = end - 1;
				value_start = end - 1;
				if (OpAt(ts, end - 2, "-") || OpAt(ts, end - 2, "+")) {
					key_end = end - 2;
					value_start = end - 2;
				}
			}
		}
		if (key_end - item == 1) {
			property.key = LiteralText(ts[item]);
		} else {
			for (idx_t k = item; k < key_end; k++) {
				property.key += IsOp(ts[k], ".") ? "." : LiteralText(ts[k]);
			}
		}
		if (value_start < end) {
			property.has_value = true;
			for (idx_t k = value_start; k < end; k++) {
				property.raw += ts[k].text;
			}
			property.null_literal = end - value_start == 1 && IsWord(ts[value_start], "NULL");
			if (end - value_start == 1) {
				auto &value = ts[value_start];
				property.string_value = value.type == TokenType::STRING_LITERAL;
				property.value = LiteralText(value);
				if (IsWord(value, "TRUE") || IsWord(value, "FALSE")) {
					property.value = StringUtil::Lower(property.value);
				}
			} else {
				// a typed literal (TIMESTAMP '...', rewritten into a cast of its string): the string is the value
				idx_t strings = 0;
				string text;
				for (idx_t k = value_start; k < end; k++) {
					if (ts[k].type == TokenType::STRING_LITERAL) {
						strings++;
						text = LiteralText(ts[k]);
					}
					property.value += ts[k].text;
				}
				if (strings == 1 && ts[value_start].type != TokenType::STRING_LITERAL) {
					property.value = text;
					property.string_value = true;
				}
			}
		}
		result.push_back(std::move(property));
	};
	int64_t depth = 0;
	for (idx_t k = open + 1; k + 1 < close; k++) {
		if (IsOp(ts[k], "(")) {
			depth++;
		} else if (IsOp(ts[k], ")")) {
			depth--;
		} else if (depth == 0 && IsOp(ts[k], ",")) {
			finish_item(k);
			item = k + 1;
		}
	}
	finish_item(close - 1);
	return result;
}

vector<pair<string, string>> PropertyPairs(const vector<SparkProperty> &properties) {
	vector<pair<string, string>> result;
	for (auto &property : properties) {
		result.emplace_back(property.key, property.value);
	}
	return result;
}

//! The column names of a parenthesized list at ts[open] (`(a, b)`, `(a ASC, b)`, Hive's `(a STRING, b INT)`): the first
//! word of each item
vector<string> ColumnNameList(const Tokens &ts, idx_t open, bool *has_transform = nullptr) {
	vector<string> result;
	auto close = SkipParens(ts, open);
	int64_t depth = 0;
	bool first = true;
	for (idx_t k = open + 1; k + 1 < close; k++) {
		if (IsOp(ts[k], "(")) {
			depth++;
			if (depth == 1 && has_transform) {
				*has_transform = true;
			}
			continue;
		}
		if (IsOp(ts[k], ")")) {
			depth--;
			continue;
		}
		if (depth == 0 && IsOp(ts[k], ",")) {
			first = true;
			continue;
		}
		if (depth == 0 && first) {
			string name = LiteralText(ts[k]);
			// a.b: a nested field reference
			while (OpAt(ts, k + 1, ".") && k + 2 + 1 < close) {
				name += "." + LiteralText(ts[k + 2]);
				k += 2;
			}
			result.push_back(name);
			first = false;
		}
	}
	return result;
}

//! Spark metadata of a CREATE TABLE / VIEW / DATABASE statement that DuckDB's catalog has no field for, collected
//! from the options the tokenizer removes (see docs/plans/spark-parity: the metadata store). Handed to the grammar as
//! one clause `SPARK_META ( 'key' 'value' , ... )`; the CREATE hook moves it into the entry's tags and comments.
struct SparkCreateMeta {
	vector<pair<string, string>> items;
	void Add(const string &key, const string &value) {
		items.emplace_back(key, value);
	}
	Tokens Clause(idx_t offset) const {
		Tokens result;
		if (items.empty()) {
			return result;
		}
		result.emplace_back("SPARK_META", offset, TokenType::KEYWORD);
		result.emplace_back("(", offset, TokenType::OPERATOR);
		for (idx_t i = 0; i < items.size(); i++) {
			if (i > 0) {
				result.emplace_back(",", offset, TokenType::OPERATOR);
			}
			result.emplace_back(DuckStringLiteral(items[i].first), offset, TokenType::STRING_LITERAL);
			result.emplace_back(DuckStringLiteral(items[i].second), offset, TokenType::STRING_LITERAL);
		}
		result.emplace_back(")", offset, TokenType::OPERATOR);
		for (auto &token : result) {
			token.length = 0;
		}
		return result;
	}
};

//! ROW FORMAT ... and STORED AS ... of CREATE TABLE and INSERT OVERWRITE DIRECTORY: the items SparkHiveStorageOf reads
struct HiveClauses {
	vector<pair<string, string>> items;
	bool row_format = false, delimited = false, stored = false;
	string stored_as;

	bool Any() const {
		return row_format || stored;
	}

	//! The clause at ts[i], if there is one: `end` is the token after it
	bool Read(const Tokens &ts, idx_t i, idx_t &end) {
		auto literal = [&](idx_t at) {
			if (at >= ts.size() || ts[at].type != TokenType::STRING_LITERAL) {
				auto &found = ts[MinValue<idx_t>(at, ts.size() - 1)];
				throw ParserException(QueryLocation(found.offset, found.text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", found.text);
			}
			return LiteralText(ts[at]);
		};
		auto check_once = [&](bool &seen, const char *clause) {
			if (seen) {
				throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
				                      "[DUPLICATE_CLAUSES] Found duplicate clauses: %s. Please, remove one of them.", clause);
			}
			seen = true;
		};
		if (WordAt(ts, i, "STORED") && WordAt(ts, i + 1, "BY")) {
			throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
			                      "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: STORED BY.");
		}
		if (WordAt(ts, i, "STORED") && WordAt(ts, i + 1, "AS")) {
			check_once(stored, "STORED AS/BY");
			if (WordAt(ts, i + 2, "INPUTFORMAT") && i + 3 < ts.size() && ts[i + 3].type == TokenType::STRING_LITERAL) {
				items.emplace_back("input", literal(i + 3));
				if (!WordAt(ts, i + 4, "OUTPUTFORMAT")) {
					literal(ts.size());
				}
				items.emplace_back("output", literal(i + 5));
				end = i + 6;
				return true;
			}
			if (i + 2 >= ts.size() || !IsWord(ts[i + 2])) {
				literal(i + 2);
			}
			stored_as = LiteralText(ts[i + 2]);
			items.emplace_back("stored_as", stored_as);
			end = i + 3;
			return true;
		}
		if (!WordAt(ts, i, "ROW") || !WordAt(ts, i + 1, "FORMAT")) {
			return false;
		}
		check_once(row_format, "ROW FORMAT");
		if (WordAt(ts, i + 2, "SERDE")) {
			items.emplace_back("serde", literal(i + 3));
			end = i + 4;
			if (WordAt(ts, end, "WITH") && WordAt(ts, end + 1, "SERDEPROPERTIES")) {
				for (auto &item : PropertyPairs(PropertyList(ts, end + 2))) {
					items.emplace_back("p:" + item.first, item.second);
				}
				end = SkipParens(ts, end + 2);
			}
			return true;
		}
		if (!WordAt(ts, i + 2, "DELIMITED")) {
			literal(i + 2);
		}
		delimited = true;
		end = i + 3;
		if (WordAt(ts, end, "FIELDS") && WordAt(ts, end + 1, "TERMINATED") && WordAt(ts, end + 2, "BY")) {
			auto value = literal(end + 3);
			items.emplace_back("p:field.delim", value);
			items.emplace_back("p:serialization.format", value);
			end += 4;
			if (WordAt(ts, end, "ESCAPED") && WordAt(ts, end + 1, "BY")) {
				items.emplace_back("p:escape.delim", literal(end + 2));
				end += 3;
			}
		}
		if (WordAt(ts, end, "COLLECTION") && WordAt(ts, end + 1, "ITEMS") && WordAt(ts, end + 2, "TERMINATED") &&
		    WordAt(ts, end + 3, "BY")) {
			items.emplace_back("p:colelction.delim", literal(end + 4)); // (Hive's spelling)
			end += 5;
		}
		if (WordAt(ts, end, "MAP") && WordAt(ts, end + 1, "KEYS") && WordAt(ts, end + 2, "TERMINATED") &&
		    WordAt(ts, end + 3, "BY")) {
			items.emplace_back("p:mapkey.delim", literal(end + 4));
			end += 5;
		}
		if (WordAt(ts, end, "LINES") && WordAt(ts, end + 1, "TERMINATED") && WordAt(ts, end + 2, "BY")) {
			auto value = literal(end + 3);
			if (value != "\n") {
				throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
				                      "LINES TERMINATED BY only supports newline '\\n' right now: %s.", value);
			}
			items.emplace_back("p:line.delim", value);
			end += 4;
		}
		if (WordAt(ts, end, "NULL") && WordAt(ts, end + 1, "DEFINED") && WordAt(ts, end + 2, "AS")) {
			literal(end + 3); // (Spark ignores it)
			end += 4;
		}
		return true;
	}

	//! AstBuilder.validateRowFormatFileFormat; `using_text`: of a statement with a USING clause too
	void Check(const char *using_text) const {
		if (row_format && !stored_as.empty()) {
			auto format = StringUtil::Lower(stored_as);
			if (delimited && format != "textfile") {
				throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: ROW FORMAT DELIMITED is only "
				                      "compatible with 'textfile', not '%s'.",
				                      format);
			}
			if (!delimited && format != "textfile" && format != "sequencefile" && format != "rcfile") {
				throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: ROW FORMAT SERDE is incompatible with "
				                      "format '%s', which also specifies a serde.",
				                      format);
			}
		}
		if (using_text && Any()) {
			// SerdeInfo.describe
			string text = stored_as.empty() ? string() : "STORED AS " + stored_as;
			for (auto &item : items) {
				if (item.first == "input") {
					text = "INPUTFORMAT " + item.second;
				} else if (item.first == "output") {
					text += " OUTPUTFORMAT " + item.second;
				}
			}
			text += " ";
			for (auto &item : items) {
				if (item.first == "serde") {
					text += "SERDE " + item.second;
				}
			}
			throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: %s ... USING ... %s.", using_text, text);
		}
	}
};

//! Removes Spark table/view/database options that have no DuckDB meaning, recording them in `meta` (when given).
//! USING provider of CREATE TABLE stays: the grammar parses it (SpUsingClause) and spark_strict decides from it.
//! Returns the index of the top-level AS (the query of CREATE ... AS), or ts.size().
string RelationName(const Tokens &ts, idx_t &i);
string SparkTableText(const string &name);

idx_t StripTableOptions(Tokens &ts, idx_t start, bool keep_using = false, SparkCreateMeta *meta = nullptr) {
	string create_table_text;
	if (keep_using && meta) {
		idx_t k = start;
		if (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "EXISTS")) {
			k += 3;
		}
		create_table_text = SparkTableText(RelationName(ts, k));
	}
	int64_t depth = 0;
	// the brackets of a nested type: a COMMENT inside belongs to a struct field
	int64_t angle = 0;
	string column;
	bool column_next = false;
	vector<pair<string, string>> column_comments;
	vector<pair<string, string>> column_defaults;
	vector<pair<string, string>> options, properties, db_properties;
	HiveClauses hive;
	bool typed_partition = false, has_columns = false;
	auto finish = [&](idx_t as_position) {
		if (!meta) {
			return as_position;
		}
		if (keep_using) {
			bool like = false, has_provider = false;
			for (auto &item : meta->items) {
				like = like || item.first == "like";
				has_provider = has_provider || item.first == "provider";
			}
			hive.Check(!has_provider ? nullptr : like ? "CREATE TABLE LIKE" : "CREATE TABLE");
			if (like && hive.row_format && !hive.stored && !hive.delimited) {
				throw ParserException("[_LEGACY_ERROR_TEMP_0047] 'ROW FORMAT' must be used with 'STORED AS'.");
			}
			if (hive.Any()) {
				meta->Add("hive_clause", JsonPairs(hive.items));
			}
			if ((typed_partition || (hive.Any() && WordAt(ts, as_position, "AS") && OpAt(ts, as_position - 1, ")"))) &&
			    as_position < ts.size()) {
				if (has_columns || !typed_partition) {
					throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: Schema may not be specified in a "
					                      "Create Table As Select (CTAS) statement.");
				}
				throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: Partition column types may not be "
				                      "specified in Create Table As Select (CTAS).");
			}
		}
		if (!options.empty()) {
			meta->Add("options", JsonPairs(options));
		}
		if (!properties.empty()) {
			meta->Add("tblproperties", JsonPairs(properties));
		}
		if (!db_properties.empty()) {
			meta->Add("dbproperties", JsonPairs(db_properties));
		}
		if (!column_comments.empty()) {
			meta->Add("column_comments", JsonPairs(column_comments));
		}
		if (!column_defaults.empty()) {
			meta->Add("column_defaults", JsonPairs(column_defaults));
		}
		return as_position;
	};
	auto first = start;
	if (start > 0) {
		// (the name may be a clause's word: CREATE TABLE options, CREATE DATABASE location)
		if (WordAt(ts, first, "IF") && WordAt(ts, first + 1, "NOT") && WordAt(ts, first + 2, "EXISTS")) {
			first += 3;
		}
		RelationName(ts, first);
	}
	for (idx_t i = first; i < ts.size();) {
		auto &t = ts[i];
		if (IsOp(t, "(")) {
			depth++;
			if (depth == 1 && angle == 0) {
				column_next = true;
			}
			i++;
			continue;
		}
		if (IsOp(t, ")")) {
			depth--;
			i++;
			continue;
		}
		if (depth == 1 && IsOp(t, "<") && i > start &&
		    (IsWord(ts[i - 1], "ARRAY") || IsWord(ts[i - 1], "MAP") || IsWord(ts[i - 1], "STRUCT"))) {
			angle++;
		} else if (depth == 1 && angle > 0 && IsOp(t, ">")) {
			angle--;
		} else if (depth == 1 && angle > 0 && IsOp(t, ">>")) {
			angle = MaxValue<int64_t>(angle - 2, 0);
		}
		if (depth == 1 && angle == 0 && IsOp(t, ",")) {
			column_next = true;
			i++;
			continue;
		}
		if (depth == 1 && column_next) {
			column = LiteralText(t);
			column_next = false;
			i++;
			continue;
		}
		if (depth == 0 && (IsWord(t, "AS") || (keep_using && (IsWord(t, "SELECT") || IsWord(t, "WITH") ||
		                                                      IsWord(t, "VALUES") || IsWord(t, "FROM"))))) {
			// the query of CREATE ... AS SELECT starts here (CREATE TABLE: AS is optional)
			return finish(i);
		}
		if (depth <= 1 && IsWord(t, "COMMENT") && i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL) {
			if (meta && depth == 0) {
				meta->Add("comment", LiteralText(ts[i + 1]));
			} else if (meta && depth == 1 && angle == 0 && !column.empty()) {
				column_comments.emplace_back(column, LiteralText(ts[i + 1]));
			}
			Erase(ts, i, i + 2);
			continue;
		}
		if (meta && keep_using && depth == 1 && angle == 0 && IsWord(t, "GENERATED") && WordAt(ts, i + 1, "ALWAYS") &&
		    WordAt(ts, i + 2, "AS")) {
			throw BinderException("[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table %s does not "
			                      "support generated columns. Please check the current catalog and namespace to make "
			                      "sure the qualified table name is expected, and also check the catalog implementation "
			                      "which is configured by \"spark.sql.catalog\".",
			                      create_table_text);
		}
		if (meta && depth == 1 && angle == 0 && IsWord(t, "DEFAULT") && !column.empty()) {
			// the default's text as written (Spark's DESCRIBE prints it)
			idx_t k = i + 1;
			k = DefaultEnd(ts, k);
			column_defaults.emplace_back(column, SourceText(ts, i + 1, k));
			i = k;
			continue;
		}
		if (depth != 0) {
			i++;
			continue;
		}
		if (keep_using && IsWord(t, "USING")) {
			if (meta && i + 1 < ts.size()) {
				string provider;
				for (idx_t k = i + 1; k < ts.size() && (k == i + 1 || OpAt(ts, k, ".") || OpAt(ts, k - 1, ".")); k++) {
					provider += IsOp(ts[k], ".") ? "." : LiteralText(ts[k]);
				}
				meta->Add("provider", provider);
			}
			i++;
			continue;
		}
		if (meta && keep_using && IsWord(t, "SKEWED") && WordAt(ts, i + 1, "BY")) {
			// a Hive skew spec: SparkSqlParser's visitCreateTable rejects it
			throw ParserException(QueryLocation(t.offset, t.text.size()),
			                      "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: CREATE TABLE ... SKEWED BY.");
		}
		idx_t hive_end;
		if (meta && keep_using && hive.Read(ts, i, hive_end)) {
			Erase(ts, i, hive_end);
			continue;
		}
		if ((IsWord(t, "USING") || IsWord(t, "STORED")) && i + 1 < ts.size()) {
			auto skip = IsWord(t, "STORED") ? 3 : 2;
			if (meta) {
				meta->Add(IsWord(t, "STORED") ? "stored_as" : "provider",
				          LiteralText(ts[MinValue<idx_t>(i + skip - 1, ts.size() - 1)]));
			}
			Erase(ts, i, MinValue<idx_t>(i + skip, ts.size()));
			continue;
		}
		if (IsWord(t, "LOCATION") && i + 1 < ts.size()) {
			if (meta) {
				meta->Add("location", LiteralText(ts[i + 1]));
			}
			Erase(ts, i, i + 2);
			continue;
		}
		if ((IsWord(t, "PARTITIONED") || IsWord(t, "SORTED")) && WordAt(ts, i + 1, "BY")) {
			auto end = SkipParens(ts, i + 2);
			// Hive's typed form PARTITIONED BY (p STRING, ...): the columns are added to the table's columns
			Tokens typed_columns;
			if (meta && IsWord(t, "PARTITIONED")) {
				bool transform = false;
				auto columns = ColumnNameList(ts, i + 2, &transform);
				if (transform) {
					// years(ts), bucket(4, a), ...: v2 tables only
					auto text = SourceText(ts, i + 3, end - 1);
					throw BinderException("[_LEGACY_ERROR_TEMP_2067] Unsupported partition transform: %s.", text);
				}
				meta->Add("partition_columns", JsonList(columns));
				int64_t inner = 0;
				idx_t item = i + 3;
				for (idx_t k = i + 3; k < end && !transform; k++) {
					if (IsOp(ts[k], "(") || IsOp(ts[k], "<")) {
						inner++;
					} else if (IsOp(ts[k], ")") || IsOp(ts[k], ">")) {
						if (inner == 0) {
							if (k > item + 1) {
								typed_columns.emplace_back(",", ts[k].offset, TokenType::OPERATOR);
								typed_columns.insert(typed_columns.end(), ts.begin() + NumericCast<int64_t>(item),
								                     ts.begin() + NumericCast<int64_t>(k));
							}
							break;
						}
						inner--;
					} else if (inner == 0 && IsOp(ts[k], ",")) {
						if (k > item + 1) {
							typed_columns.emplace_back(",", ts[k].offset, TokenType::OPERATOR);
							typed_columns.insert(typed_columns.end(), ts.begin() + NumericCast<int64_t>(item),
							                     ts.begin() + NumericCast<int64_t>(k));
						}
						item = k + 1;
					}
				}
			}
			typed_partition = typed_partition || !typed_columns.empty();
			has_columns = has_columns || OpAt(ts, i - 1, ")"); // (the clauses before it are taken out)
			Erase(ts, i, end);
			idx_t list = start;
			if (WordAt(ts, list, "IF") && WordAt(ts, list + 1, "NOT") && WordAt(ts, list + 2, "EXISTS")) {
				list += 3;
			}
			while (list + 1 < ts.size() && OpAt(ts, list + 1, ".")) {
				list += 2;
			}
			list++;
			if (!typed_columns.empty() && OpAt(ts, list, "(") && !WordAt(ts, list + 1, "SELECT")) {
				// after the table name: its column list
				auto close = SkipParens(ts, list);
				ts.insert(ts.begin() + NumericCast<int64_t>(close - 1), typed_columns.begin(), typed_columns.end());
				i += typed_columns.size();
			}
			continue;
		}
		if (IsWord(t, "CLUSTERED") && WordAt(ts, i + 1, "BY")) {
			auto end = SkipParens(ts, i + 2);
			if (meta) {
				meta->Add("bucket_columns", JsonList(ColumnNameList(ts, i + 2)));
			}
			if (WordAt(ts, end, "SORTED") && WordAt(ts, end + 1, "BY")) {
				if (meta) {
					meta->Add("sort_columns", JsonList(ColumnNameList(ts, end + 2)));
				}
				end = SkipParens(ts, end + 2);
			}
			if (WordAt(ts, end, "INTO") && WordAt(ts, end + 2, "BUCKETS")) {
				if (meta) {
					meta->Add("num_buckets", ts[end + 1].text);
				}
				end += 3;
			}
			Erase(ts, i, end);
			continue;
		}
		if (IsWord(t, "TBLPROPERTIES") || IsWord(t, "OPTIONS") || IsWord(t, "DBPROPERTIES")) {
			auto begin = (i > start && IsWord(ts[i - 1], "WITH")) ? i - 1 : i;
			if (meta) {
				auto pairs = PropertyPairs(PropertyList(ts, i + 1));
				auto &target = IsWord(t, "OPTIONS") ? options : IsWord(t, "DBPROPERTIES") ? db_properties : properties;
				target.insert(target.end(), pairs.begin(), pairs.end());
			}
			Erase(ts, begin, SkipParens(ts, i + 1));
			i = begin;
			continue;
		}
		i++;
	}
	return finish(ts.size());
}

Tokens EmptyResult(idx_t offset) {
	return Lex("SELECT 1 WHERE false", offset);
}

//! Returns true if the statement was replaced completely.
//! Splits the arguments of the call whose '(' is at ts[open] (top-level commas)
vector<Tokens> CallArguments(const Tokens &ts, idx_t open, idx_t close) {
	vector<Tokens> args;
	Tokens current;
	int64_t depth = 0;
	for (idx_t k = open + 1; k + 1 < close; k++) {
		if (IsOp(ts[k], "(")) {
			depth++;
		} else if (IsOp(ts[k], ")")) {
			depth--;
		}
		if (depth == 0 && IsOp(ts[k], ",")) {
			args.push_back(current);
			current.clear();
			continue;
		}
		current.push_back(ts[k]);
	}
	args.push_back(current);
	return args;
}

void Append(Tokens &target, const Tokens &source) {
	target.insert(target.end(), source.begin(), source.end());
}

//! A table name of 1 to 3 parts at ts[i] (`t`, `db.t`, `cat.db.t`, backquoted parts) as a DuckDB qualified name
//! string (each part double-quoted); `i` moves past it. Empty when there is none.
string RelationName(const Tokens &ts, idx_t &i) {
	vector<string> parts;
	idx_t k = i;
	while (k < ts.size() && (ts[k].type == TokenType::IDENTIFIER || ts[k].type == TokenType::KEYWORD)) {
		parts.push_back(LiteralText(ts[k]));
		k++;
		if (!OpAt(ts, k, ".") || parts.size() == 3) {
			break;
		}
		k++;
	}
	if (parts.empty()) {
		return string();
	}
	// spark_catalog is the session catalog: the current DuckDB database
	if (parts.size() == 3 && StringUtil::CIEquals(parts[0], "spark_catalog")) {
		parts.erase(parts.begin());
	}
	string result;
	for (auto &part : parts) {
		result += (result.empty() ? "" : ".") + string("\"") + StringUtil::Replace(part, "\"", "\"\"") + "\"";
	}
	i = k;
	return result;
}

//! The string a number literal of a partition spec becomes by default: CAST(literal AS STRING) of the literal Spark's
//! parser builds (05 -> 5, 1.50 -> 1.50, 10L -> 10, 1e2 -> 100.0); empty when the text is no number literal
string PartitionNumberText(const string &raw) {
	// [+-] digits [. digits] [e [+-] digits] [L | S | Y | D | F | BD], scanned by hand (no std::regex: it recurses per
	// character, and a partition value can be long)
	idx_t i = 0, n = raw.size();
	string sign;
	if (i < n && (raw[i] == '+' || raw[i] == '-')) {
		sign = raw[i] == '-' ? "-" : "";
		i++;
	}
	idx_t int_start = i;
	while (i < n && StringUtil::CharacterIsDigit(raw[i])) {
		i++;
	}
	auto integer = raw.substr(int_start, i - int_start);
	bool fraction = false;
	string digits;
	if (i < n && raw[i] == '.') {
		fraction = true;
		idx_t start = ++i;
		while (i < n && StringUtil::CharacterIsDigit(raw[i])) {
			i++;
		}
		digits = raw.substr(start, i - start);
	}
	if (integer.empty() && digits.empty()) {
		return string();
	}
	bool exponent = false;
	if (i < n && (raw[i] == 'e' || raw[i] == 'E')) {
		idx_t j = i + 1;
		if (j < n && (raw[j] == '+' || raw[j] == '-')) {
			j++;
		}
		if (j >= n || !StringUtil::CharacterIsDigit(raw[j])) {
			return string();
		}
		while (j < n && StringUtil::CharacterIsDigit(raw[j])) {
			j++;
		}
		exponent = true;
		i = j;
	}
	auto suffix = StringUtil::Upper(raw.substr(i));
	if (!suffix.empty() && suffix != "L" && suffix != "S" && suffix != "Y" && suffix != "D" && suffix != "F" &&
	    suffix != "BD") {
		return string();
	}
	if (suffix == "D" || suffix == "F" || (exponent && suffix != "BD")) {
		auto number = Value(raw.substr(0, i)).DefaultTryCastAs(LogicalType::DOUBLE);
		if (!number || number->IsNull()) {
			return string();
		}
		return SparkJavaDoubleString(number->GetValue<double>(), suffix == "F");
	}
	if (exponent) {
		return string(); // a BigDecimal with an exponent: not worked out here
	}
	auto first = integer.find_first_not_of('0');
	integer = first == string::npos ? "0" : integer.substr(first);
	if (fraction && (suffix.empty() || suffix == "BD")) {
		// a decimal literal: BigDecimal's text keeps the fraction digits as written
		auto text = integer + (digits.empty() ? "" : "." + digits);
		return text.find_first_not_of("0.") == string::npos ? text : sign + text;
	}
	if (fraction) {
		return string();
	}
	return integer == "0" ? integer : sign + integer;
}

//! A suffixed number literal (10L, 1.5D) as the tokenizer's earlier pass wrote it:
//! system.spark.typed_literal(CAST(<n>AS<TYPE>)) / floating_literal(...), back to its text; empty when it is not one
string SuffixedNumberText(const string &raw) {
	for (auto prefix : {"system.spark.typed_literal(CAST(", "system.spark.floating_literal(CAST("}) {
		if (!StringUtil::StartsWith(raw, prefix) || !StringUtil::EndsWith(raw, "))")) {
			continue;
		}
		auto body = raw.substr(strlen(prefix), raw.size() - strlen(prefix) - 2);
		auto as = body.rfind("AS");
		if (as == string::npos) {
			return string();
		}
		auto type = body.substr(as + 2);
		auto number = body.substr(0, as);
		string suffix = type == "BIGINT"     ? "L"
		                : type == "SMALLINT" ? "S"
		                : type == "TINYINT"  ? "Y"
		                : type == "DOUBLE"   ? "D"
		                : type == "FLOAT"    ? "F"
		                                     : "";
		return suffix.empty() || number.empty() ? string() : number + suffix;
	}
	return string();
}

//! A partition spec's values as Spark's parser reads them (AstBuilder.visitStringConstant): a string literal is its
//! text; the NULL literal is NULL, or the string 'null' under spark.sql.legacy.parseNullPartitionSpecAsStringLiteral;
//! another literal is CAST(literal AS STRING), or its text as written under
//! spark.sql.legacy.keepPartitionSpecAsStringLiteral. Both settings are read when the statement is parsed: the
//! tokenizer has no connection, so the grammar parses a statement with a partition spec again with them in effect
//! (ReparseWithLexSettings). A NULL value is "\x01null".
vector<SparkProperty> PartitionSpecList(const Tokens &ts, idx_t open) {
	auto properties = PropertyList(ts, open);
	for (auto &property : properties) {
		if (property.key.empty()) {
			// `PARTITION (= 'v')`: Spark's partitionSpec needs a column name (PARSE_SYNTAX_ERROR, live 3.5.10); an empty
			// key would become a zero-length column reference in the rewritten statement (TRUNCATE ... PARTITION's
			// DELETE: an INTERNAL "BindingAlias is not set", nightly fuzz)
			throw ParserException(QueryLocation(ts[open].offset, 1), "[PARSE_SYNTAX_ERROR] Syntax error at or near '='.");
		}
		if (!property.has_value) {
			continue;
		}
		auto &raw = property.raw;
		if (!(lex_flags & SPARK_LEX_KEEP_PARTITION_SPEC) && raw.size() >= 3 && (raw[0] == 'X' || raw[0] == 'x') && raw[1] == '\'' && raw.back() == '\'') {
			// X'41': the binary value cast to a string
			auto digits = raw.substr(2, raw.size() - 3);
			digits = digits.size() % 2 ? "0" + digits : digits;
			string bytes;
			for (idx_t k = 0; k < digits.size(); k += 2) {
				bytes += static_cast<char>(StringUtil::GetHexValue(digits[k]) * 16 + StringUtil::GetHexValue(digits[k + 1]));
			}
			if (Value::StringIsValid(bytes)) {
				property.value = bytes;
				property.string_value = true;
				continue;
			}
		}
		if (property.string_value) {
			continue;
		}
		// a suffixed number literal (10L, 1.5D) arrives as the typed literal an earlier pass wrote for it
		auto suffixed = SuffixedNumberText(property.raw);
		if (!suffixed.empty()) {
			property.raw = suffixed;
		}
		if (property.null_literal) {
			if (lex_flags & SPARK_LEX_NULL_PARTITION_SPEC_STRING) {
				property.value = "null";
				property.string_value = true;
			} else {
				property.value = string("\x01null", 5);
			}
			continue;
		}
		if (lex_flags & SPARK_LEX_KEEP_PARTITION_SPEC) {
			property.value = property.raw;
			continue;
		}
		auto text = PartitionNumberText(property.raw);
		if (!text.empty()) {
			property.value = text;
		}
	}
	return properties;
}

//! A partition spec `(k = v, k2 = v2, k3)` as JSON pairs (a key without a value has the value NULL, written as
//! the JSON string "\u0000null")
string PartitionSpecJson(const Tokens &ts, idx_t open) {
	vector<pair<string, string>> pairs;
	for (auto &property : PartitionSpecList(ts, open)) {
		pairs.emplace_back(property.key, property.has_value ? property.value : string("\x01null", 5));
	}
	return JsonPairs(pairs);
}

//! SELECT * FROM system.spark.<function>(<arguments>): a catalog command (spark_catalog.cpp)
Tokens CatalogCall(const string &function, const vector<string> &arguments, idx_t offset) {
	Tokens result = Lex("SELECT * FROM system . spark . " + function + " (", offset);
	for (idx_t i = 0; i < arguments.size(); i++) {
		if (i > 0) {
			result.emplace_back(",", offset, TokenType::OPERATOR);
		}
		auto &argument = arguments[i];
		if (!argument.empty() && argument[0] == '\'') {
			MatcherToken token(argument, offset, TokenType::STRING_LITERAL);
			token.length = 0;
			result.push_back(std::move(token));
		} else {
			auto lexed = Lex(argument, offset);
			Append(result, lexed);
		}
	}
	result.emplace_back(")", offset, TokenType::OPERATOR);
	for (auto &token : result) {
		token.length = 0;
	}
	return result;
}

//! `[LIKE] 'pattern'` at ts[i] (SHOW ... LIKE): the pattern as a string literal, or NULL; `i` moves past it
string ShowPattern(const Tokens &ts, idx_t &i) {
	idx_t k = i;
	if (WordAt(ts, k, "LIKE")) {
		k++;
	}
	if (k < ts.size() && ts[k].type == TokenType::STRING_LITERAL) {
		i = k + 1;
		return DuckStringLiteral(LiteralText(ts[k]));
	}
	return "NULL";
}

//! SHOW commands of Spark's catalog (spark_catalog.cpp); false: not one of them (or not in a form handled here)
bool RewriteShow(Tokens &ts, idx_t offset) {
	idx_t i = 1;
	if (WordAt(ts, 1, "TABLES") || WordAt(ts, 1, "VIEWS")) {
		bool views = WordAt(ts, 1, "VIEWS");
		i = 2;
		string database = "NULL";
		if ((WordAt(ts, i, "IN") || WordAt(ts, i, "FROM")) && i + 1 < ts.size()) {
			database = DuckStringLiteral(LiteralText(ts[i + 1]));
			i += 2;
		}
		auto pattern = ShowPattern(ts, i);
		if (i != ts.size()) {
			return false;
		}
		ts = CatalogCall("spark_show_tables", {database, pattern, views ? "true" : "false"}, offset);
		return true;
	}
	if (WordAt(ts, 1, "DATABASES") || WordAt(ts, 1, "NAMESPACES") || WordAt(ts, 1, "SCHEMAS")) {
		i = 2;
		auto pattern = ShowPattern(ts, i);
		if (i != ts.size()) {
			return false;
		}
		ts = CatalogCall("spark_show_databases", {pattern}, offset);
		return true;
	}
	if (WordAt(ts, 1, "CURRENT") && (WordAt(ts, 2, "NAMESPACE") || WordAt(ts, 2, "DATABASE") ||
	                                  WordAt(ts, 2, "SCHEMA")) && ts.size() == 3) {
		ts = Lex("SELECT 'spark_catalog' AS catalog , CASE WHEN current_schema ( ) = 'main' THEN 'default' ELSE "
		         "current_schema ( ) END AS namespace",
		         offset);
		return true;
	}
	if (WordAt(ts, 1, "CATALOGS")) {
		i = 2;
		auto pattern = ShowPattern(ts, i);
		if (i != ts.size()) {
			return false;
		}
		auto filter = pattern == "NULL" ? string() : " WHERE system . spark . spark_name_matches ( 'spark_catalog' , " + pattern + " )";
		ts = Lex("SELECT 'spark_catalog' AS catalog" + filter, offset);
		return true;
	}
	if (WordAt(ts, 1, "TABLE") && WordAt(ts, 2, "EXTENDED")) {
		i = 3;
		string database = "NULL";
		if ((WordAt(ts, i, "IN") || WordAt(ts, i, "FROM")) && i + 1 < ts.size()) {
			database = DuckStringLiteral(LiteralText(ts[i + 1]));
			i += 2;
		}
		auto pattern = ShowPattern(ts, i);
		string spec = "NULL";
		if (WordAt(ts, i, "PARTITION") && OpAt(ts, i + 1, "(")) {
			spec = DuckStringLiteral(PartitionSpecJson(ts, i + 1));
			i = SkipParens(ts, i + 1);
		}
		if (pattern == "NULL" || i != ts.size()) {
			return false;
		}
		ts = CatalogCall("spark_show_table_extended", {database, pattern, spec}, offset);
		return true;
	}
	if (WordAt(ts, 1, "PARTITIONS")) {
		i = 2;
		auto name = RelationName(ts, i);
		string spec = "NULL";
		if (WordAt(ts, i, "PARTITION") && OpAt(ts, i + 1, "(")) {
			spec = DuckStringLiteral(PartitionSpecJson(ts, i + 1));
			i = SkipParens(ts, i + 1);
		}
		if (name.empty() || i != ts.size()) {
			return false;
		}
		ts = CatalogCall("spark_show_partitions", {DuckStringLiteral(name), spec}, offset);
		return true;
	}
	if (WordAt(ts, 1, "CREATE") && WordAt(ts, 2, "TABLE")) {
		i = 3;
		auto name = RelationName(ts, i);
		bool serde = WordAt(ts, i, "AS") && WordAt(ts, i + 1, "SERDE");
		if (serde) {
			i += 2;
		}
		if (name.empty() || i != ts.size()) {
			return false;
		}
		ts = CatalogCall("spark_show_create_table", {DuckStringLiteral(name), serde ? "true" : "false"}, offset);
		return true;
	}
	if (WordAt(ts, 1, "COLUMNS") && (WordAt(ts, 2, "IN") || WordAt(ts, 2, "FROM"))) {
		i = 3;
		auto name = RelationName(ts, i);
		if (name.empty()) {
			return false;
		}
		if ((WordAt(ts, i, "IN") || WordAt(ts, i, "FROM")) && i + 2 == ts.size()) {
			auto database = LiteralText(ts[i + 1]);
			if (StringUtil::CIEquals(database, "global_temp") && name.find("\".\"") == string::npos) {
				// a global temporary view (see RewriteQualifiers)
				auto view = name.substr(1, name.size() - 2);
				ts = CatalogCall("spark_show_columns", {DuckStringLiteral("\"temp\".\"main\".\"__spark_global_temp." + view + "\"")},
				                 offset);
				return true;
			}
			auto quoted = "\"" + StringUtil::Replace(StringUtil::CIEquals(database, "default") ? string("main") : database,
			                                         "\"", "\"\"") + "\"";
			auto dot = name.find("\".\"");
			if (dot != string::npos) {
				// SHOW COLUMNS IN db.t FROM db2: the two must name the same database
				auto written = name.substr(0, dot + 1);
				if (!StringUtil::CIEquals(written, quoted)) {
					auto plain = [](const string &q) {
						auto text = StringUtil::Replace(q.substr(1, q.size() - 2), "\"\"", "\"");
						return StringUtil::CIEquals(text, "main") ? string("default") : text;
					};
					// (Spark 3.5's class; SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE is 4.0's)
					throw ParserException("[_LEGACY_ERROR_TEMP_1057] SHOW COLUMNS with conflicting databases: '%s' != "
					                      "'%s'.",
					                      StringUtil::Lower(database), plain(written));
				}
			} else {
				name = quoted + "." + name;
			}
			i += 2;
		}
		if (i != ts.size()) {
			return false;
		}
		ts = CatalogCall("spark_show_columns", {DuckStringLiteral(name)}, offset);
		return true;
	}
	// SHOW [USER | SYSTEM | ALL] FUNCTIONS [LIKE] [pattern | name]
	string kind = "all";
	if ((WordAt(ts, 1, "USER") || WordAt(ts, 1, "SYSTEM") || WordAt(ts, 1, "ALL")) && WordAt(ts, 2, "FUNCTIONS")) {
		kind = StringUtil::Lower(ts[1].text);
		i = 3;
	} else if (WordAt(ts, 1, "FUNCTIONS")) {
		i = 2;
	} else {
		return false;
	}
	string database = "NULL";
	if ((WordAt(ts, i, "IN") || WordAt(ts, i, "FROM")) && i + 1 < ts.size() && IsWord(ts[i + 1])) {
		database = DuckStringLiteral(LiteralText(ts[i + 1]));
		i += 2;
		if (StringUtil::CIEquals(database, "'spark_catalog'") && OpAt(ts, i, ".") && i + 1 < ts.size()) {
			database = DuckStringLiteral(LiteralText(ts[i + 1]));
			i += 2;
		}
	}
	auto pattern = ShowPattern(ts, i);
	if (pattern == "NULL" && i < ts.size()) {
		// a function name (SHOW FUNCTIONS LIKE abs, SHOW FUNCTIONS abs)
		if (WordAt(ts, i, "LIKE")) {
			i++;
		}
		string name;
		for (; i < ts.size(); i++) {
			name += OpAt(ts, i, ".") ? "" : LiteralText(ts[i]);
		}
		pattern = DuckStringLiteral(name);
	}
	if (i != ts.size()) {
		return false;
	}
	ts = CatalogCall("spark_show_functions", {DuckStringLiteral(kind), pattern, database}, offset);
	return true;
}

//! SPARK_COMMAND 'kind' 'argument' ...: a command the grammar's SpCommand turns into DuckDB statements
Tokens SparkCommand(const vector<string> &arguments, idx_t offset, const Tokens *original = nullptr) {
	Tokens result;
	result.emplace_back("SPARK_COMMAND", offset, TokenType::KEYWORD);
	for (auto &argument : arguments) {
		result.emplace_back(DuckStringLiteral(argument), offset, TokenType::STRING_LITERAL);
	}
	for (auto &token : result) {
		token.length = 0;
	}
	if (original && !original->empty() && result.size() > 1) {
		// the statement keeps the extent of the text it was written as, so that the grammar can parse that text again
		// under a lexical setting (ReparseWithLexSettings: a partition spec under the partition spec settings)
		auto &last = original->back();
		result.back().offset = MaxValue<idx_t>(offset, last.offset + last.length);
	}
	return result;
}

//! INSERT OVERWRITE [LOCAL] DIRECTORY ['path'] USING format [OPTIONS (...)] query as DuckDB's COPY (query) TO 'path' with
//! the format spark_files (spark_write.cpp)
bool OverwriteDirectory(Tokens &ts, idx_t offset) {
	idx_t i = WordAt(ts, 2, "LOCAL") ? 4 : 3;
	string path;
	bool has_path = i < ts.size() && ts[i].type == TokenType::STRING_LITERAL;
	if (has_path) {
		path = LiteralText(ts[i++]);
	}
	bool hive = !WordAt(ts, i, "USING");
	string format = hive ? "hive" : "";
	vector<pair<string, string>> options;
	if (hive) {
		// [ROW FORMAT ...] [STORED AS ...]
		HiveClauses clauses;
		idx_t end;
		while (clauses.Read(ts, i, end)) {
			i = end;
		}
		clauses.Check(nullptr);
		if (!has_path || path.empty()) {
			throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: INSERT OVERWRITE DIRECTORY must be "
			                      "accompanied by path.");
		}
		options = clauses.items;
	} else {
		i++;
	}
	while (!hive && i < ts.size() && IsWord(ts[i])) {
		format += LiteralText(ts[i++]);
		if (!OpAt(ts, i, ".")) {
			break;
		}
		format += ".";
		i++;
	}
	if (!hive && WordAt(ts, i, "OPTIONS") && OpAt(ts, i + 1, "(")) {
		for (auto &option : PropertyPairs(PropertyList(ts, i + 1))) {
			if (!StringUtil::CIEquals(option.first, "path")) {
				options.push_back(option);
				continue;
			}
			if (has_path) {
				has_path = false;
				break;
			}
			has_path = true;
			path = option.second;
		}
		i = SkipParens(ts, i + 1);
	}
	if (!has_path) {
		throw ParserException("[_LEGACY_ERROR_TEMP_0049] Directory path and 'path' in OPTIONS should be specified one, but "
		                      "not both.");
	}
	auto end = i;
	while (end < ts.size() && !IsEnd(ts[end])) {
		end++;
	}
	if (end == i) {
		return false;
	}
	Tokens result;
	result.emplace_back("~~SPARK_WRITE_DIRECTORY~~", offset, TokenType::OPERATOR);
	result.back().length = 0;
	Append(result, Lex("COPY (", offset));
	result.insert(result.end(), ts.begin() + NumericCast<int64_t>(i), ts.begin() + NumericCast<int64_t>(end));
	Append(result, Lex(") TO", offset));
	auto literal = [&](const string &text) {
		result.emplace_back(DuckStringLiteral(text), offset, TokenType::STRING_LITERAL);
	};
	literal(path);
	Append(result, Lex("( FORMAT spark_files , SPARK_FORMAT", offset));
	literal(format);
	Append(result, Lex(", SPARK_OPTIONS", offset));
	literal(JsonPairs(options));
	result.emplace_back(")", offset, TokenType::OPERATOR);
	result.insert(result.end(), ts.begin() + NumericCast<int64_t>(end), ts.end());
	ts = std::move(result);
	return true;
}

//! LOAD DATA [LOCAL] INPATH 'path' [OVERWRITE] INTO TABLE t [PARTITION (...)] as an INSERT of the files' rows
//! (spark_load_data); for a table over files the plan copies or moves the files (spark_write.cpp)
void LoadData(Tokens &ts, idx_t offset) {
	idx_t i = 2;
	bool local = WordAt(ts, i, "LOCAL");
	i += local ? 1 : 0;
	if (!WordAt(ts, i, "INPATH") || i + 1 >= ts.size() || ts[i + 1].type != TokenType::STRING_LITERAL) {
		return;
	}
	auto path = LiteralText(ts[i + 1]);
	i += 2;
	bool overwrite = WordAt(ts, i, "OVERWRITE");
	i += overwrite ? 1 : 0;
	if (!WordAt(ts, i, "INTO") || !WordAt(ts, i + 1, "TABLE")) {
		return;
	}
	i += 2;
	auto name_start = i;
	auto name = RelationName(ts, i);
	if (name.empty()) {
		return;
	}
	bool partition = WordAt(ts, i, "PARTITION") && OpAt(ts, i + 1, "(");
	auto end = partition ? SkipParens(ts, i + 1) : i;
	if (end != ts.size()) {
		return;
	}
	auto spec = partition ? DuckStringLiteral(PartitionSpecJson(ts, i + 1)) : string("NULL");
	auto result = Lex(overwrite ? "INSERT OVERWRITE TABLE" : "INSERT INTO TABLE", offset);
	result.insert(result.end(), ts.begin() + NumericCast<int64_t>(name_start), ts.end());
	Append(result, CatalogCall("spark_load_data",
	                           {DuckStringLiteral(name), DuckStringLiteral(path), local ? "true" : "false", spec}, offset));
	ts = std::move(result);
}

//! ALTER TABLE / VIEW / DATABASE and COMMENT ON commands that change Spark metadata; false: not one of them
//! `spark_catalog`.`db`.`t` of a relation name of RelationName (for Spark's error messages)
string SparkTableText(const string &name) {
	vector<string> parts;
	string part;
	bool quoted = false;
	for (idx_t i = 0; i < name.size(); i++) {
		char c = name[i];
		if (c == '"') {
			if (quoted && i + 1 < name.size() && name[i + 1] == '"') {
				part += '"';
				i++;
			} else {
				quoted = !quoted;
			}
		} else if (c == '.' && !quoted) {
			parts.push_back(part);
			part.clear();
		} else {
			part += c;
		}
	}
	parts.push_back(part);
	auto table = parts.back();
	auto database = parts.size() > 1 ? parts[parts.size() - 2] : string("default");
	if (StringUtil::CIEquals(database, "main")) {
		database = "default";
	}
	return "`spark_catalog`.`" + database + "`.`" + table + "`";
}

bool RewriteMetadataCommand(Tokens &ts, idx_t offset) {
	if (WordAt(ts, 0, "COMMENT") && WordAt(ts, 1, "ON") && ts.size() >= 5) {
		bool database = WordAt(ts, 2, "DATABASE") || WordAt(ts, 2, "SCHEMA") || WordAt(ts, 2, "NAMESPACE");
		auto is = ts.size() - 2;
		if (!WordAt(ts, is, "IS")) {
			return false;
		}
		bool null_value = WordAt(ts, is + 1, "NULL");
		if (WordAt(ts, 2, "TABLE") || WordAt(ts, 2, "VIEW")) {
			// the session catalog's namespaces have one part: a name of more than two parts not under spark_catalog
			// is REQUIRES_SINGLE_PART_NAMESPACE (V2SessionCatalog.TableIdentifierHelper)
			vector<string> parts;
			for (idx_t k = 3; k < is && (ts[k].type == TokenType::IDENTIFIER || ts[k].type == TokenType::KEYWORD); k += 2) {
				parts.push_back(LiteralText(ts[k]));
				if (!OpAt(ts, k + 1, ".")) {
					break;
				}
			}
			if (!parts.empty() && StringUtil::CIEquals(parts[0], "spark_catalog")) {
				parts.erase(parts.begin());
			}
			if (parts.size() > 2) {
				vector<string> quoted;
				for (idx_t k = 0; k + 1 < parts.size(); k++) {
					// (USE default / default.x reach here as DuckDB's main)
					auto part = k == 0 && StringUtil::CIEquals(parts[k], "main") ? string("default") : parts[k];
					quoted.push_back("`" + StringUtil::Replace(part, "`", "``") + "`");
				}
				throw BinderException("[REQUIRES_SINGLE_PART_NAMESPACE] spark_catalog requires a single-part namespace, "
				                      "but got %s.",
				                      StringUtil::Join(quoted, "."));
			}
		}
		if (database && is == 4) {
			ts = SparkCommand({"comment_database", LiteralText(ts[3]), null_value ? string() : LiteralText(ts[is + 1])},
			                  offset);
			return true;
		}
		if (null_value && (WordAt(ts, 2, "TABLE") || WordAt(ts, 2, "VIEW") || WordAt(ts, 2, "COLUMN"))) {
			// Spark stores an empty comment
			ts[is + 1] = MatcherToken("''", ts[is + 1].offset, TokenType::STRING_LITERAL);
		}
		return false;
	}
	if (!WordAt(ts, 0, "ALTER")) {
		return false;
	}
	if ((WordAt(ts, 1, "DATABASE") || WordAt(ts, 1, "SCHEMA") || WordAt(ts, 1, "NAMESPACE")) && ts.size() > 4 &&
	    WordAt(ts, 3, "SET") && (WordAt(ts, 4, "DBPROPERTIES") || WordAt(ts, 4, "PROPERTIES")) && OpAt(ts, 5, "(") &&
	    SkipParens(ts, 5) == ts.size()) {
		ts = SparkCommand({"set_dbproperties", LiteralText(ts[2]), JsonPairs(PropertyPairs(PropertyList(ts, 5)))},
		                  offset);
		return true;
	}
	if ((WordAt(ts, 1, "DATABASE") || WordAt(ts, 1, "SCHEMA") || WordAt(ts, 1, "NAMESPACE")) && ts.size() == 6 &&
	    WordAt(ts, 3, "SET") && WordAt(ts, 4, "LOCATION") && ts[5].type == TokenType::STRING_LITERAL) {
		// (metadata only, as in Spark: what is in the database stays where it is)
		auto location = LiteralText(ts[5]);
		if (location.empty()) {
			throw BinderException("[INVALID_EMPTY_LOCATION] The location name cannot be empty string, but `` was given.");
		}
		ts = SparkCommand({"set_dblocation", LiteralText(ts[2]), location}, offset);
		return true;
	}
	if (!WordAt(ts, 1, "TABLE") && !WordAt(ts, 1, "VIEW")) {
		return false;
	}
	idx_t i = 2;
	auto name = RelationName(ts, i);
	if (name.empty()) {
		return false;
	}
	if (WordAt(ts, 1, "TABLE") && WordAt(ts, i, "DROP") && (WordAt(ts, i + 1, "COLUMN") || WordAt(ts, i + 1, "COLUMNS"))) {
		throw BinderException("[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table %s does not "
		                      "support DROP COLUMN. Please check the current catalog and namespace to make sure the "
		                      "qualified table name is expected, and also check the catalog implementation which is "
		                      "configured by \"spark.sql.catalog\".",
		                      SparkTableText(name));
	}
	if (WordAt(ts, i, "RENAME") && WordAt(ts, i + 1, "TO") && i + 5 == ts.size() && OpAt(ts, i + 3, ".")) {
		// RENAME TO db.t: DuckDB takes a name without its database
		auto database = LiteralText(ts[i + 2]);
		if (OpAt(ts, 3, ".")) {
			auto source = LiteralText(ts[i - 3]);
			if (!StringUtil::CIEquals(source, database)) {
				auto shown = [](const string &text) { return StringUtil::CIEquals(text, "main") ? string("default") : text; };
				throw BinderException("[_LEGACY_ERROR_TEMP_1073] RENAME TABLE source and destination databases do not match: "
				                      "'%s' != '%s'.",
				                      shown(source), shown(database));
			}
		} else {
			// (the current database is not known here: a table of another one is not found)
			ts.insert(ts.begin() + 2, ts.begin() + NumericCast<int64_t>(i) + 2, ts.begin() + NumericCast<int64_t>(i) + 4);
			i += 2;
		}
		Erase(ts, i + 2, i + 4);
		return false;
	}
	if (WordAt(ts, 1, "TABLE") && WordAt(ts, i, "PARTITION") && OpAt(ts, i + 1, "(")) {
		// ALTER TABLE t PARTITION (spec) RENAME TO PARTITION (spec2)
		auto from_end = SkipParens(ts, i + 1);
		if (WordAt(ts, from_end, "RENAME") && WordAt(ts, from_end + 1, "TO") && WordAt(ts, from_end + 2, "PARTITION") &&
		    OpAt(ts, from_end + 3, "(") && SkipParens(ts, from_end + 3) == ts.size()) {
			ts = SparkCommand({"rename_partition", name, PartitionSpecJson(ts, i + 1), PartitionSpecJson(ts, from_end + 3)},
			                  offset, &ts);
			return true;
		}
	}
	if (WordAt(ts, 1, "TABLE")) {
		// ALTER TABLE t [PARTITION (spec)] SET LOCATION 'path'
		bool partition = WordAt(ts, i, "PARTITION") && OpAt(ts, i + 1, "(");
		auto set = partition ? SkipParens(ts, i + 1) : i;
		if (WordAt(ts, set, "SET") && WordAt(ts, set + 1, "LOCATION") && set + 3 == ts.size() &&
		    ts[set + 2].type == TokenType::STRING_LITERAL) {
			auto location = LiteralText(ts[set + 2]);
			ts = partition ? SparkCommand({"set_partition_location", name, PartitionSpecJson(ts, i + 1), location}, offset, &ts)
			               : SparkCommand({"set_location", name, location}, offset);
			return true;
		}
	}
	if (WordAt(ts, 1, "TABLE") && WordAt(ts, i, "SET") && (WordAt(ts, i + 1, "SERDE") || WordAt(ts, i + 1, "SERDEPROPERTIES"))) {
		// ALTER TABLE t SET SERDE 'class' [WITH SERDEPROPERTIES (...)] | SET SERDEPROPERTIES (...)
		string serde;
		auto k = i + 2;
		if (WordAt(ts, i + 1, "SERDE") && k < ts.size() && ts[k].type == TokenType::STRING_LITERAL) {
			serde = LiteralText(ts[k++]);
			if (WordAt(ts, k, "WITH") && WordAt(ts, k + 1, "SERDEPROPERTIES")) {
				k += 2;
			}
		}
		vector<pair<string, string>> properties;
		if (OpAt(ts, k, "(")) {
			properties = PropertyPairs(PropertyList(ts, k));
			k = SkipParens(ts, k);
		}
		if (k == ts.size() && (!serde.empty() || !properties.empty())) {
			ts = SparkCommand({"set_serde", name, serde, JsonPairs(properties)}, offset);
			return true;
		}
	}
	if (WordAt(ts, 1, "TABLE") && WordAt(ts, i, "RENAME") && WordAt(ts, i + 1, "COLUMN")) {
		throw BinderException("[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table %s does not "
		                      "support RENAME COLUMN. Please check the current catalog and namespace to make sure the "
		                      "qualified table name is expected, and also check the catalog implementation which is "
		                      "configured by \"spark.sql.catalog\".",
		                      SparkTableText(name));
	}
	if (WordAt(ts, i, "SET") && WordAt(ts, i + 1, "TBLPROPERTIES") && OpAt(ts, i + 2, "(") &&
	    SkipParens(ts, i + 2) == ts.size()) {
		ts = SparkCommand({"set_tblproperties", name, JsonPairs(PropertyPairs(PropertyList(ts, i + 2))),
		                   WordAt(ts, 1, "VIEW") ? "view" : "table"},
		                  offset);
		return true;
	}
	if (WordAt(ts, i, "UNSET") && WordAt(ts, i + 1, "TBLPROPERTIES")) {
		idx_t k = i + 2;
		bool if_exists = WordAt(ts, k, "IF") && WordAt(ts, k + 1, "EXISTS");
		if (if_exists) {
			k += 2;
		}
		if (OpAt(ts, k, "(") && SkipParens(ts, k) == ts.size()) {
			vector<string> keys;
			for (auto &property : PropertyList(ts, k)) {
				keys.push_back(property.key);
			}
			ts = SparkCommand({"unset_tblproperties", name, if_exists ? "1" : "0", JsonList(keys),
			                   WordAt(ts, 1, "VIEW") ? "view" : "table"},
			                  offset);
			return true;
		}
		return false;
	}
	if ((WordAt(ts, i, "ALTER") || WordAt(ts, i, "CHANGE")) && WordAt(ts, 1, "TABLE")) {
		// ALTER TABLE t (ALTER | CHANGE) [COLUMN] c action, and Hive's CHANGE [COLUMN] c new_name type [COMMENT 'x']
		// [FIRST | AFTER x]: a v1 table only takes a comment (and the type it has)
		bool change = WordAt(ts, i, "CHANGE");
		idx_t k = i + 1;
		if (WordAt(ts, k, "COLUMN")) {
			k++;
		}
		if (k >= ts.size()) {
			return false;
		}
		string column = LiteralText(ts[k]);
		bool nested = OpAt(ts, k + 1, ".");
		k++;
		if (nested) {
			return false;
		}
		string new_name = column;
		string type;
		bool has_comment = false;
		string comment;
		string position;
		if (WordAt(ts, k, "SET") && WordAt(ts, k + 1, "DEFAULT")) {
			KeepDefaultText(ts, k + 2);
			if (change) {
				ts[i] = MatcherToken("ALTER", ts[i].offset, TokenType::KEYWORD);
			}
			return false;
		}
		if (WordAt(ts, k, "DROP") && WordAt(ts, k + 1, "DEFAULT")) {
			if (change) {
				ts[i] = MatcherToken("ALTER", ts[i].offset, TokenType::KEYWORD);
			}
			return false;
		}
		if ((WordAt(ts, k, "SET") || WordAt(ts, k, "DROP")) && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "NULL")) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1053] ALTER COLUMN with v1 tables cannot specify NOT NULL.");
		}
		if (WordAt(ts, k, "TYPE")) {
			k++;
			auto type_start = k;
			while (k < ts.size() && !WordAt(ts, k, "COMMENT") && !WordAt(ts, k, "FIRST") && !WordAt(ts, k, "AFTER")) {
				k++;
			}
			type = SourceText(ts, type_start, k);
		} else if (change && k < ts.size() && !WordAt(ts, k, "COMMENT") && !WordAt(ts, k, "FIRST") &&
		           !WordAt(ts, k, "AFTER")) {
			// Hive's form: the new name and type
			new_name = LiteralText(ts[k]);
			k++;
			auto type_start = k;
			while (k < ts.size() && !WordAt(ts, k, "COMMENT") && !WordAt(ts, k, "FIRST") && !WordAt(ts, k, "AFTER")) {
				k++;
			}
			type = SourceText(ts, type_start, k);
		}
		if (WordAt(ts, k, "COMMENT") && k + 1 < ts.size()) {
			has_comment = true;
			comment = LiteralText(ts[k + 1]);
			k += 2;
		}
		if (WordAt(ts, k, "FIRST")) {
			position = "FIRST";
			k++;
		} else if (WordAt(ts, k, "AFTER") && k + 1 < ts.size()) {
			position = "AFTER";
			k += 2;
		}
		if (k != ts.size()) {
			return false;
		}
		if (type.empty() && !has_comment && position.empty()) {
			throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: ALTER TABLE table CHANGE COLUMN "
			                      "requires a TYPE, a SET/DROP, a COMMENT, or a FIRST/AFTER.");
		}
		ts = SparkCommand({"change_column", name, column, new_name, type, has_comment ? "1" : "0", comment, position},
		                  offset);
		return true;
	}
	bool add = WordAt(ts, i, "ADD");
	if ((add || WordAt(ts, i, "DROP")) && WordAt(ts, 1, "TABLE")) {
		idx_t k = i + 1;
		bool if_flag = add ? (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "EXISTS"))
		                   : (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "EXISTS"));
		if (if_flag) {
			k += add ? 3 : 2;
		}
		if (!WordAt(ts, k, "PARTITION")) {
			return false;
		}
		vector<string> arguments = {add ? "add_partitions" : "drop_partitions", name, if_flag ? "1" : "0"};
		while (WordAt(ts, k, "PARTITION") && OpAt(ts, k + 1, "(")) {
			arguments.push_back(PartitionSpecJson(ts, k + 1));
			k = SkipParens(ts, k + 1);
			if (add) {
				// (each partition of ADD: its spec, then its LOCATION or '')
				bool location = WordAt(ts, k, "LOCATION") && k + 1 < ts.size();
				arguments.push_back(location ? LiteralText(ts[k + 1]) : string());
				k += location ? 2 : 0;
			}
			if (!add && OpAt(ts, k, ",")) {
				k++;
			}
		}
		if (!add && WordAt(ts, k, "PURGE")) {
			k++;
		}
		if (k != ts.size()) {
			return false;
		}
		ts = SparkCommand(arguments, offset, &ts);
		return true;
	}
	return false;
}

//! A column name as a DuckDB identifier token text ("name")
string QuoteIdentifierText(const string &name) {
	return "\"" + StringUtil::Replace(name, "\"", "\"\"") + "\"";
}

//! Whether a column or relation of the statement is named default (default.a.b can then be fields of a column)
static bool NamesDefault(const Tokens &ts) {
	for (idx_t i = 1; i < ts.size(); i++) {
		if ((ts[i].type == TokenType::IDENTIFIER || ts[i].type == TokenType::KEYWORD) && !OpAt(ts, i + 1, ".") &&
		    !OpAt(ts, i - 1, ".") && StringUtil::CIEquals(LiteralText(ts[i]), "default") &&
		    (WordAt(ts, i - 1, "AS") || OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ",") || EndsOperand(ts, i - 1))) {
			return true;
		}
	}
	return false;
}

//! Spark's catalog qualifiers: `spark_catalog.db.t` is `db.t` of the current DuckDB database, and the global
//! temporary views of `global_temp.v` live in the schema `global_temp` of DuckDB's temporary catalog
//! Whether `global_temp . x` at ts[i] names a relation: after FROM / JOIN / TABLE / VIEW / INTO / UPDATE, a comma of
//! a FROM list, or a command keyword (DESCRIBE, SHOW ... IN); not in a select list or a condition
bool GlobalTempAllowed(const Tokens &ts, idx_t i) {
	if (i == 0) {
		return false;
	}
	auto &previous = ts[i - 1];
	static const char *WORDS[] = {"FROM", "JOIN", "TABLE", "VIEW", "INTO", "UPDATE", "DESCRIBE", "DESC", "EXISTS",
	                              "EXTENDED", "FORMATTED", "TBLPROPERTIES", "COLUMNS", "IN", "CREATE", "OVERWRITE"};
	for (auto word : WORDS) {
		if (IsWord(previous, word)) {
			return true;
		}
	}
	if (IsOp(previous, ",")) {
		// a FROM list: a FROM before the comma at the same depth, with no SELECT list in between
		int64_t depth = 0;
		for (idx_t k = i - 1; k-- > 0;) {
			if (IsOp(ts[k], ")")) {
				depth++;
			} else if (IsOp(ts[k], "(")) {
				if (depth == 0) {
					return false;
				}
				depth--;
			} else if (depth == 0 && (IsWord(ts[k], "FROM") || IsWord(ts[k], "JOIN"))) {
				return true;
			} else if (depth == 0 && (IsWord(ts[k], "SELECT") || IsWord(ts[k], "WHERE") || IsWord(ts[k], "ON"))) {
				return false;
			}
		}
	}
	return false;
}

//! `global_temp . v` at ts[i] is a relation of a FROM clause (after FROM, JOIN or a FROM list's comma) that has no
//! alias: the next token ends the relation (a clause keyword, a join, a set operator, `)`, `,` or the end)
bool GlobalTempNeedsAlias(const Tokens &ts, idx_t i) {
	if (i == 0 || !(IsWord(ts[i - 1], "FROM") || IsWord(ts[i - 1], "JOIN") || IsOp(ts[i - 1], ","))) {
		return false;
	}
	// a query's relation only (not SHOW COLUMNS FROM v, DESCRIBE, ... whose rewrites read the name to the end)
	if (WordAt(ts, 0, "SHOW") || WordAt(ts, 0, "DESCRIBE") || WordAt(ts, 0, "DESC") || WordAt(ts, 0, "ANALYZE") ||
	    WordAt(ts, 0, "CACHE") || WordAt(ts, 0, "UNCACHE") || WordAt(ts, 0, "REFRESH")) {
		return false;
	}
	idx_t next = i + 3;
	if (next >= ts.size() || IsOp(ts[next], ")") || IsOp(ts[next], ",") || IsOp(ts[next], ";")) {
		return true;
	}
	static const char *ENDS[] = {"WHERE",  "GROUP",  "ORDER",   "HAVING", "LIMIT",  "OFFSET",    "JOIN",
	                             "INNER",  "LEFT",   "RIGHT",   "FULL",   "CROSS",  "NATURAL",   "ON",
	                             "USING",  "UNION",  "EXCEPT",  "INTERSECT", "MINUS", "WINDOW", "CLUSTER",
	                             "DISTRIBUTE", "SORT", "QUALIFY", "SEMI",  "ANTI",   "LATERAL", "TABLESAMPLE",
	                             "SELECT", "INSERT", "PIVOT", "UNPIVOT"};
	for (auto word : ENDS) {
		if (IsWord(ts[next], word)) {
			return true;
		}
	}
	return false;
}

//! IDENTIFIER('...') where Spark's grammar has no identifierReference (a struct field `.IDENTIFIER(...)`, a window
//! name after OVER or WINDOW, a CTE name, a USING column), or whose text is no multipart identifier (Spark parses it
//! with parseMultipartIdentifier: `c 1` has extra input): PARSE_SYNTAX_ERROR
//! The parts of a multipart identifier: dots split it except inside backquotes (`a.b`.c is two parts)
vector<string> SplitIdentifierParts(const string &text) {
	vector<string> parts(1);
	bool quoted = false;
	for (auto c : text) {
		if (c == '`') {
			quoted = !quoted;
		}
		if (c == '.' && !quoted) {
			parts.emplace_back();
			continue;
		}
		parts.back() += c;
	}
	return parts;
}

void IdentifierClauseSyntax(const Tokens &ts, idx_t i, const string &text) {
	auto location = QueryLocation(ts[i].offset, ts[i].text.size());
	bool misplaced = false;
	if (i > 0) {
		misplaced = OpAt(ts, i - 1, ".") || WordAt(ts, i - 1, "OVER") || WordAt(ts, i - 1, "WINDOW") ||
		            WordAt(ts, i - 1, "WITH") || WordAt(ts, i - 1, "RECURSIVE");
		if (!misplaced && (OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ","))) {
			// a column of USING (a, b, ...)
			idx_t k = i - 1;
			while (k > 0 && !OpAt(ts, k, "(")) {
				// (names only: a keyword such as SELECT ends the walk, MERGE ... USING (SELECT IDENTIFIER(...) ...))
				bool column = OpAt(ts, k, ",") || ts[k].type == TokenType::IDENTIFIER;
				if (!column) {
					break;
				}
				k--;
			}
			misplaced = OpAt(ts, k, "(") && k > 0 && WordAt(ts, k - 1, "USING");
		}
	}
	if (misplaced) {
		throw ParserException(location, "[PARSE_SYNTAX_ERROR] Syntax error at or near '('.");
	}
	if (text.empty()) {
		return; // (PARSE_EMPTY_STATEMENT in Spark: the binder's error stands)
	}
	for (auto &part : SplitIdentifierParts(text)) {
		auto trimmed = part;
		StringUtil::Trim(trimmed);
		if (trimmed.size() >= 2 && trimmed.front() == '`' && trimmed.back() == '`') {
			continue;
		}
		bool valid = !trimmed.empty();
		for (auto c : trimmed) {
			valid = valid && (StringUtil::CharacterIsAlphaNumeric(c) || c == '_' || static_cast<unsigned char>(c) >= 0x80);
		}
		if (!valid) {
			throw ParserException(location, "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", text);
		}
	}
}

void RewriteQualifiers(Tokens &ts) {
	for (idx_t i = 0; i + 2 < ts.size(); i++) {
		if (i > 0 && OpAt(ts, i - 1, ".")) {
			continue;
		}
		bool is_identifier = ts[i].type == TokenType::IDENTIFIER || ts[i].type == TokenType::KEYWORD;
		if (is_identifier && StringUtil::CIEquals(LiteralText(ts[i]), "spark_catalog") && OpAt(ts, i + 1, ".") &&
		    i + 3 < ts.size() && OpAt(ts, i + 3, ".")) {
			Erase(ts, i, i + 2);
			i--; // the database part is read next
			continue;
		}
		// `default.t`, `default.t.c`, `default.f(...)`: the database default is DuckDB's schema main. Not `default.c`
		// of an expression (the field of a column or the column of a relation of that name)
		if (is_identifier && IsWord(ts[i], "default") && OpAt(ts, i + 1, ".") && !(i > 0 && OpAt(ts, i - 1, ".")) &&
		    !GlobalTempAllowed(ts, i) && NamesDefault(ts)) {
			QuoteName(ts, i);
			continue;
		}
		if (is_identifier && StringUtil::CIEquals(LiteralText(ts[i]), "default") && OpAt(ts, i + 1, ".") &&
		    (ts[i + 2].type == TokenType::IDENTIFIER || ts[i + 2].type == TokenType::KEYWORD) &&
		    ((OpAt(ts, i + 3, ".") && (GlobalTempAllowed(ts, i) || !NamesDefault(ts))) || OpAt(ts, i + 3, "(") ||
		     GlobalTempAllowed(ts, i) || (i > 0 && (IsWord(ts[i - 1], "USING") ||
		    IsWord(ts[i - 1], "LIKE") || IsWord(ts[i - 1], "TO") || IsWord(ts[i - 1], "FUNCTION") || IsWord(ts[i - 1], "REFRESH"))))) {
			auto length = ts[i].length;
			ts[i] = MatcherToken("\"main\"", ts[i].offset, TokenType::IDENTIFIER);
			ts[i].length = length;
			continue;
		}
		// `global_temp.v.c` in an expression: the column c of the global temporary view v, which a FROM clause reads
		// under the alias v (GlobalTempNeedsAlias)
		if (is_identifier && StringUtil::CIEquals(LiteralText(ts[i]), "global_temp") && OpAt(ts, i + 1, ".") &&
		    OpAt(ts, i + 3, ".") && !GlobalTempAllowed(ts, i) &&
		    (ts[i + 2].type == TokenType::IDENTIFIER || ts[i + 2].type == TokenType::KEYWORD)) {
			Erase(ts, i, i + 2);
			i--;
			continue;
		}
		// `global_temp.v`, not a column `global_temp.c` of a relation aliased global_temp (Spark's global_temp is
		// a reserved database name; an alias of that name is not followed by a relation clause here)
		if (is_identifier && StringUtil::CIEquals(LiteralText(ts[i]), "global_temp") && OpAt(ts, i + 1, ".") &&
		    !OpAt(ts, i + 3, ".") && GlobalTempAllowed(ts, i) &&
		    (ts[i + 2].type == TokenType::IDENTIFIER || ts[i + 2].type == TokenType::KEYWORD)) {
			// a global temporary view is the temporary view `__spark_global_temp.v` (see GlobalTempView in the grammar)
			auto name = "\"__spark_global_temp." + StringUtil::Replace(LiteralText(ts[i + 2]), "\"", "\"\"") + "\"";
			Tokens replacement = Lex("temp . main .", ts[i].offset);
			MatcherToken view(name, ts[i + 2].offset, TokenType::IDENTIFIER);
			view.length = ts[i + 2].length;
			replacement.push_back(view);
			if (GlobalTempNeedsAlias(ts, i)) {
				// a relation of a FROM clause without an alias: Spark qualifies its columns with the view's name
				// (`view1.c`, also `global_temp.view1.c`, see GlobalTempColumns); DuckDB would use the stored name
				auto as = Lex("AS", ts[i + 2].offset);
				replacement.insert(replacement.end(), as.begin(), as.end());
				MatcherToken alias(QuoteIdentifierText(LiteralText(ts[i + 2])), ts[i + 2].offset, TokenType::IDENTIFIER);
				alias.length = ts[i + 2].length;
				replacement.push_back(alias);
			}
			Replace(ts, i, i + 3, replacement);
			i += replacement.size() - 1;
		}
	}
}

//! CREATE TEMPORARY VIEW v (c TYPE, ...) USING format [OPTIONS (...)]: a data source view. Without a path it is an
//! empty relation of that schema (what Spark reads); a view over files is not supported (plan section 2, D1)
bool RewriteDataSourceView(Tokens &ts, idx_t view, idx_t offset, bool global_view, bool strict) {
	idx_t i = view + 1;
	if (WordAt(ts, i, "IF") && WordAt(ts, i + 1, "NOT") && WordAt(ts, i + 2, "EXISTS")) {
		i += 3;
	}
	auto name_start = i;
	auto name = RelationName(ts, i);
	if (name.empty()) {
		return false;
	}
	auto name_end = i;
	idx_t columns_open = DConstants::INVALID_INDEX;
	if (OpAt(ts, i, "(")) {
		columns_open = i;
		i = SkipParens(ts, i);
	}
	if (!WordAt(ts, i, "USING") || i + 1 >= ts.size()) {
		return false;
	}
	auto provider = LiteralText(ts[i + 1]);
	i += 2;
	while (OpAt(ts, i, ".") && i + 1 < ts.size()) {
		provider += "." + LiteralText(ts[i + 1]);
		i += 2;
	}
	if (StringUtil::CIEquals(provider, "hive")) {
		throw ParserException("[_LEGACY_ERROR_TEMP_1293] Hive data source can only be used with tables, you can't use it "
		                      "with CREATE TEMP VIEW USING.");
	}
	if (strict) {
		SparkCheckDataSource(provider);
	}
	string path, options_json = "[]";
	bool has_path = false;
	if (WordAt(ts, i, "OPTIONS") && OpAt(ts, i + 1, "(")) {
		vector<pair<string, string>> options;
		for (auto &option : PropertyList(ts, i + 1)) {
			if (StringUtil::CIEquals(option.key, "path")) {
				path = option.value;
				has_path = true;
			}
			options.emplace_back(option.key, option.value);
		}
		options_json = JsonPairs(options);
		i = SkipParens(ts, i + 1);
	}
	if (i != ts.size()) {
		return false;
	}
	if (columns_open == DConstants::INVALID_INDEX && !has_path) {
		throw ParserException("[UNSUPPORTED_FEATURE] The feature is not supported: a data source view without a schema "
		                      "or a path: file-based data sources are not emulated by the Spark dialects.");
	}
	// the column list `c TYPE [COMMENT 'x'], ...` as SELECT CAST(NULL AS TYPE) AS c, ... WHERE false; over files as the
	// schema CAST(NULL AS STRUCT<c: TYPE, ...>) of spark_file_scan (without columns: a direct query, format.`path`)
	auto format = StringUtil::Lower(provider);
	if (format == "org.apache.spark.sql.parquet") {
		format = "parquet";
	}
	auto scan = "AS SELECT * FROM system . spark . spark_file_scan ( " + DuckStringLiteral(format) + " , " +
	            DuckStringLiteral(path) + " , CAST ( NULL AS ";
	Tokens query = Lex(has_path ? scan : "AS SELECT", offset);
	auto close = columns_open == DConstants::INVALID_INDEX ? 0 : SkipParens(ts, columns_open);
	if (has_path) {
		Append(query, Lex(close == 0 ? "INT" : "STRUCT <", offset));
	}
	idx_t item = columns_open + 1;
	int64_t depth = 0;
	bool first = true;
	auto emit = [&](idx_t end) {
		if (end <= item + 1) {
			return;
		}
		idx_t type_end = end;
		for (idx_t k = item + 1; k < end; k++) {
			if (WordAt(ts, k, "COMMENT") || WordAt(ts, k, "NOT")) {
				type_end = k;
				break;
			}
		}
		if (!first) {
			query.emplace_back(",", offset, TokenType::OPERATOR);
		}
		first = false;
		if (has_path) {
			query.push_back(ts[item]);
			query.emplace_back(":", offset, TokenType::OPERATOR);
			query.insert(query.end(), ts.begin() + NumericCast<int64_t>(item + 1),
			             ts.begin() + NumericCast<int64_t>(type_end));
			return;
		}
		Append(query, Lex("CAST ( NULL AS", offset));
		query.insert(query.end(), ts.begin() + NumericCast<int64_t>(item + 1), ts.begin() + NumericCast<int64_t>(type_end));
		Append(query, Lex(") AS", offset));
		query.push_back(ts[item]);
	};
	for (idx_t k = columns_open + 1; k + 1 < close; k++) {
		if (IsOp(ts[k], "(") || IsOp(ts[k], "<")) {
			depth++;
		} else if (IsOp(ts[k], ")") || IsOp(ts[k], ">")) {
			depth--;
		} else if (depth == 0 && IsOp(ts[k], ",")) {
			emit(k);
			item = k + 1;
		}
	}
	if (close > 0) {
		emit(close - 1);
	}
	string tail = close == 0 ? ") , " : "> ) , ";
	Append(query, Lex(has_path ? tail + DuckStringLiteral(options_json) + " )" : string("WHERE false"), offset));
	// marked for the CREATE branch: a data source view has no view text (SPARK_META datasource_view)
	for (auto &token : query) {
		if (token.offset == offset) {
			token.length = 0;
		}
	}
	Tokens rewritten(ts.begin(), ts.begin() + NumericCast<int64_t>(view));
	SparkCreateMeta meta;
	meta.Add("datasource_view", "1");
	if (global_view) {
		meta.Add("global_temp", "1");
	}
	Append(rewritten, meta.Clause(offset));
	rewritten.insert(rewritten.end(), ts.begin() + NumericCast<int64_t>(view), ts.begin() + NumericCast<int64_t>(name_end));
	(void)name_start;
	Append(rewritten, query);
	ts = rewritten;
	return true;
}

//! RewriteStatement is rewriting the statement of an EXPLAIN
thread_local bool explaining = false;

//! (e1 AS a, e2 AS b): Spark's row constructor with field names is a named struct (an unnamed item is named by its
//! column, else colN); in the rows of VALUES the names are dropped (the table alias names the columns). One pass
//! finds the rewritten parentheses (a stack of open groups), a second one writes the result.
void RewriteRowConstructors(Tokens &ts) {
	struct Item {
		//! `as`: the AS, or the name of an item without one
		idx_t start, end, as;
	};
	struct Group {
		idx_t open;
		bool eligible;
		bool aliased = false;
		vector<Item> items;
		idx_t item_start;
		idx_t item_as = DConstants::INVALID_INDEX;
		//! Whether `->` follows the group (once an item asks): its items are the parameters of a lambda
		optional_idx lambda;
	};
	struct Rewrite {
		//! A row of VALUES, or one compared with rows: without names
		bool values_row;
		vector<Item> items;
	};
	// the rewritten groups by the index of their opening parenthesis; the VALUES rows by their closing one
	unordered_map<idx_t, Rewrite> rewrites;
	unordered_set<idx_t> values_rows;
	// the rows compared with rows, by their opening parenthesis
	unordered_set<idx_t> compared_rows;
	// every row inside a row: the opening parentheses of both
	unordered_map<idx_t, idx_t> outer_row;
	// `e name`, an item without AS: its name's index ([start, end) is the item)
	auto bare_name = [&](idx_t start, idx_t end) {
		if (end < start + 2 || (!IsWord(ts[end - 1]) && ts[end - 1].type != TokenType::IDENTIFIER) ||
		    !EndsOperand(ts, end - 2)) {
			return DConstants::INVALID_INDEX;
		}
		static const case_insensitive_set_t UNITS = {
		    "YEAR",   "YEARS",   "MONTH",  "MONTHS",  "WEEK",        "WEEKS",        "DAY",         "DAYS",        "HOUR",
		    "HOURS",  "MINUTE",  "MINUTES", "SECOND", "SECONDS",     "MILLISECOND",  "MILLISECONDS", "MICROSECOND", "MICROSECONDS"};
		int64_t open_cases = 0;
		bool interval = false;
		for (idx_t k = start; k + 1 < end; k++) {
			open_cases += IsWord(ts[k], "CASE") ? 1 : IsWord(ts[k], "END") ? -1 : 0;
			interval = interval || (IsWord(ts[k], "INTERVAL") && k + 2 < end);
		}
		if ((open_cases > 0 && IsWord(ts[end - 1], "END")) || (interval && UNITS.count(ts[end - 1].text))) {
			return DConstants::INVALID_INDEX;
		}
		return end - 1;
	};
	// ts[in], the word IN, has a row on its left and only rows in its list: (a, b) IN ((1, 2), (3, 4)); with a struct
	// column or a query on either side the names of the fields count
	auto compares_rows = [&](idx_t in) {
		idx_t k = in > 0 && WordAt(ts, in - 1, "NOT") ? in - 1 : in;
		if (k == 0 || !OpAt(ts, k - 1, ")") || !OpAt(ts, in + 1, "(")) {
			return false;
		}
		int64_t depth = 0;
		while (k-- > 0) {
			depth += IsOp(ts[k], ")") ? 1 : IsOp(ts[k], "(") ? -1 : 0;
			if (depth == 0) {
				break;
			}
		}
		if (depth != 0 || (k > 0 && EndsOperand(ts, k - 1))) {
			return false;
		}
		auto end = SkipParens(ts, in + 1);
		if (WordAt(ts, in + 2, "SELECT")) {
			// a query of several columns, each of them compared with an item of the row
			depth = 0;
			for (k = in + 3; k + 1 < end && !(depth == 0 && WordAt(ts, k, "FROM")); k++) {
				depth += OpAt(ts, k, "(") || OpAt(ts, k, "[") ? 1 : OpAt(ts, k, ")") || OpAt(ts, k, "]") ? -1 : 0;
				if (depth == 0 && OpAt(ts, k, ",")) {
					return true;
				}
			}
			return false;
		}
		for (k = in + 2; k < end; k++) {
			if (!OpAt(ts, k, "(") || WordAt(ts, k + 1, "SELECT") || WordAt(ts, k + 1, "WITH")) {
				return false;
			}
			k = SkipParens(ts, k);
			if (k < end && !OpAt(ts, k, ",") && !OpAt(ts, k, ")")) {
				return false;
			}
		}
		return true;
	};
	unordered_map<idx_t, bool> comparisons; // (by the index of IN: each row of a long list asks)
	auto rows_compared = [&](idx_t in) {
		auto known = comparisons.find(in);
		if (known == comparisons.end()) {
			known = comparisons.emplace(in, compares_rows(in)).first;
		}
		return known->second;
	};
	// none without an item `e AS name` or `e name` before `,` / `)` (most statements): nothing to do
	bool alias_item = false;
	for (idx_t k = 0; !alias_item && k + 2 < ts.size(); k++) {
		alias_item = (OpAt(ts, k + 2, ",") || OpAt(ts, k + 2, ")")) &&
		             (IsWord(ts[k + 1]) || ts[k + 1].type == TokenType::IDENTIFIER) &&
		             (IsWord(ts[k], "AS") || EndsOperand(ts, k));
	}
	if (!alias_item) {
		return;
	}
	auto name_item = [&](Group &group, idx_t end) {
		if (group.item_as != DConstants::INVALID_INDEX) {
			return;
		}
		auto name = bare_name(group.item_start, end);
		if (name == DConstants::INVALID_INDEX) {
			return;
		}
		if (!group.lambda.IsValid()) {
			group.lambda = OpAt(ts, SkipParens(ts, group.open), "->") ? 1 : 0;
		}
		if (group.lambda.GetIndex() == 0) {
			group.item_as = name;
			group.aliased = true;
		}
	};
	vector<Group> stack;
	for (idx_t i = 0; i < ts.size(); i++) {
		if (IsOp(ts[i], "(")) {
			Group group;
			group.open = i;
			group.item_start = i + 1;
			group.eligible =
			    i > 0 && !WordAt(ts, i + 1, "SELECT") && !WordAt(ts, i + 1, "WITH") && !WordAt(ts, i + 1, "VALUES") &&
			    !WordAt(ts, i + 1, "FROM") &&
			    ((ts[i - 1].type == TokenType::OPERATOR && !IsOp(ts[i - 1], ")") && !IsOp(ts[i - 1], ".")) ||
			     WordAt(ts, i - 1, "SELECT") || WordAt(ts, i - 1, "VALUES") || WordAt(ts, i - 1, "WHEN") ||
			     WordAt(ts, i - 1, "THEN") || WordAt(ts, i - 1, "ELSE") || WordAt(ts, i - 1, "AND") ||
			     WordAt(ts, i - 1, "OR") || WordAt(ts, i - 1, "NOT") || WordAt(ts, i - 1, "WHERE") ||
			     WordAt(ts, i - 1, "ON") || WordAt(ts, i - 1, "HAVING"));
			// (CREATE TABLE or (a INT, b INT), INSERT INTO db.on (a, b): the columns of a table of that name)
			group.eligible = group.eligible && !(i > 1 && (WordAt(ts, i - 2, "TABLE") || WordAt(ts, i - 2, "EXISTS") ||
			                                               WordAt(ts, i - 2, "INTO") || WordAt(ts, i - 2, "VIEW") ||
			                                               (IsWord(ts[i - 1]) && OpAt(ts, i - 2, "."))));
			stack.push_back(std::move(group));
			continue;
		}
		if (stack.empty()) {
			continue;
		}
		auto &top = stack.back();
		if (IsOp(ts[i], ",")) {
			if (top.eligible) {
				name_item(top, i);
				top.items.push_back({top.item_start, i, top.item_as});
			}
			top.item_start = i + 1;
			top.item_as = DConstants::INVALID_INDEX;
		} else if (WordAt(ts, i, "AS") && i + 2 < ts.size() && (OpAt(ts, i + 2, ",") || OpAt(ts, i + 2, ")")) &&
		           (ts[i + 1].type == TokenType::IDENTIFIER || ts[i + 1].type == TokenType::KEYWORD)) {
			top.item_as = i;
			top.aliased = true;
		} else if (IsOp(ts[i], ")")) {
			if (top.eligible) {
				name_item(top, i);
				top.items.push_back({top.item_start, i, top.item_as});
			}
			auto open = top.open;
			// a row of VALUES: after VALUES, or after `,` following a row of the same VALUES
			// (as in row IN (row, ...), which compares the rows by position)
			idx_t parent = stack.size() >= 2 ? stack[stack.size() - 2].open : DConstants::INVALID_INDEX;
			if (top.eligible && top.items.size() >= 2) {
				idx_t in = WordAt(ts, i + 1, "NOT") ? i + 2 : i + 1;
				bool compared = WordAt(ts, in, "IN") && rows_compared(in);
				if (!compared && parent != DConstants::INVALID_INDEX && parent > 0 &&
				    (OpAt(ts, open - 1, "(") || OpAt(ts, open - 1, ","))) {
					compared = WordAt(ts, parent - 1, "IN") && !WordAt(ts, parent + 1, "SELECT") && rows_compared(parent - 1);
				}
				if (compared) {
					compared_rows.insert(open);
				} else if (parent != DConstants::INVALID_INDEX && stack[stack.size() - 2].eligible) {
					outer_row[open] = parent;
				}
			}
			bool values_row = WordAt(ts, open - 1, "VALUES") ||
			                  (open >= 2 && OpAt(ts, open - 1, ",") && OpAt(ts, open - 2, ")") &&
			                   values_rows.count(open - 2));
			if (values_row) {
				values_rows.insert(i);
			}
			if (top.eligible && top.aliased && top.items.size() >= 2) {
				rewrites[open] = Rewrite {values_row, std::move(top.items)};
			}
			stack.pop_back();
		}
		if (IsEnd(ts[i])) {
			stack.clear();
		}
	}
	if (rewrites.empty()) {
		return;
	}
	// what to write at an index: the AS name of an item is skipped, a name is written before an item
	unordered_map<idx_t, string> names_before;
	unordered_set<idx_t> skip;
	for (auto &entry : rewrites) {
		auto &rewrite = entry.second;
		// (a row inside a compared row is compared by position too)
		auto row = entry.first;
		for (auto outer = outer_row.find(row); !compared_rows.count(row) && outer != outer_row.end();
		     outer = outer_row.find(row)) {
			row = outer->second;
		}
		rewrite.values_row = rewrite.values_row || compared_rows.count(row) > 0;
		for (idx_t n = 0; n < rewrite.items.size(); n++) {
			auto &item = rewrite.items[n];
			idx_t expr_end = item.as == DConstants::INVALID_INDEX ? item.end : item.as;
			if (item.as != DConstants::INVALID_INDEX) {
				skip.insert(item.as);
				skip.insert(item.end - 1);
			}
			if (rewrite.values_row) {
				continue;
			}
			string name;
			auto named_token = [&](idx_t k) {
				return ts[k].type == TokenType::IDENTIFIER ||
				       (ts[k].type == TokenType::KEYWORD && !WordAt(ts, k, "TRUE") && !WordAt(ts, k, "FALSE") &&
				        !WordAt(ts, k, "NULL"));
			};
			if (item.as != DConstants::INVALID_INDEX) {
				name = LiteralText(ts[item.end - 1]);
			} else if (expr_end > item.start && named_token(expr_end - 1) &&
			           (expr_end - 1 == item.start || OpAt(ts, expr_end - 2, "."))) {
				name = LiteralText(ts[expr_end - 1]);
			} else {
				name = "col" + to_string(n + 1);
			}
			names_before[item.start] = name;
		}
	}
	Tokens out;
	out.reserve(ts.size() + 4 * names_before.size());
	for (idx_t i = 0; i < ts.size(); i++) {
		// an item's name first (the item itself may be a rewritten row), then the row's head
		auto name = names_before.find(i);
		if (name != names_before.end()) {
			auto key = Lex(DuckStringLiteral(name->second) + " ,", ts[i].offset);
			out.insert(out.end(), key.begin(), key.end());
		}
		auto rewrite = rewrites.find(i);
		if (rewrite != rewrites.end() && !rewrite->second.values_row) {
			auto head = Lex("named_struct", ts[i].offset);
			out.insert(out.end(), head.begin(), head.end());
		}
		if (!skip.count(i)) {
			out.push_back(ts[i]);
		}
	}
	ts = std::move(out);
}

//! A generator as a relation (FROM explode(x) t(c), JOIN LATERAL posexplode(x), FROM t, LATERAL stack(...)): Spark's
//! table-valued generator functions; DuckDB's are scalar here, so the relation is [LATERAL] (SELECT gen(...)) with
//! the alias and its column names. Only in a FROM clause (a FROM-list comma, JOIN, LATERAL), tracked per parenthesis.
void RewriteFromGenerators(Tokens &ts) {
	static const char *GENERATORS[] = {"EXPLODE",    "EXPLODE_OUTER", "POSEXPLODE", "POSEXPLODE_OUTER",
	                                   "INLINE",     "INLINE_OUTER",  "JSON_TUPLE", "STACK"};
	auto generator_at = [&](idx_t k) {
		if (k >= ts.size() || !OpAt(ts, k + 1, "(") || !IsWord(ts[k])) {
			return false;
		}
		for (auto word : GENERATORS) {
			if (IsWord(ts[k], word)) {
				return true;
			}
		}
		return false;
	};
	// cheap test first: no generator call at all
	bool any = false;
	for (idx_t k = 0; !any && k + 1 < ts.size(); k++) {
		any = generator_at(k);
	}
	if (!any) {
		return;
	}
	static const char *CLAUSE_ENDS[] = {"SELECT", "WHERE",  "GROUP", "HAVING", "ORDER",  "LIMIT",   "WINDOW", "UNION",
	                                    "EXCEPT", "INTERSECT", "QUALIFY", "SORT", "CLUSTER", "DISTRIBUTE", "OFFSET", "MINUS"};
	vector<bool> in_from {false};
	Tokens out;
	out.reserve(ts.size() + 8);
	for (idx_t i = 0; i < ts.size(); i++) {
		auto &t = ts[i];
		if (IsOp(t, "(")) {
			in_from.push_back(false);
		} else if (IsOp(t, ")")) {
			if (in_from.size() > 1) {
				in_from.pop_back();
			}
		} else if (IsEnd(t)) {
			in_from.assign(1, false);
		} else if ((IsWord(t, "FROM") && !(i > 0 && WordAt(ts, i - 1, "DISTINCT"))) || IsWord(t, "VALUES")) {
			// (not IS [NOT] DISTINCT FROM; FROM VALUES (..) AS t(a), LATERAL gen(a) stays a FROM list)
			in_from.back() = true;
		} else if (IsWord(t)) {
			for (auto word : CLAUSE_ENDS) {
				if (IsWord(t, word)) {
					in_from.back() = false;
					break;
				}
			}
		}
		// [LATERAL] gen ( ... ) right after FROM / JOIN / a FROM-list comma / LATERAL
		idx_t gen = WordAt(ts, i, "LATERAL") ? i + 1 : i;
		bool relation_start = i > 0 && in_from.back() &&
		                      (WordAt(ts, i - 1, "FROM") || WordAt(ts, i - 1, "JOIN") || OpAt(ts, i - 1, ","));
		if (!relation_start || !generator_at(gen)) {
			out.push_back(t);
			continue;
		}
		idx_t close = SkipParens(ts, gen + 1);
		// LATERAL only when written (the transformer keeps it as a mark): without it, Spark resolves the generator's
		// arguments against the enclosing query only, not the relations before it; DuckDB binds the subquery
		// laterally either way
		auto head = Lex(gen != i ? "LATERAL ( SELECT" : "( SELECT", t.offset);
		out.insert(out.end(), head.begin(), head.end());
		out.insert(out.end(), ts.begin() + NumericCast<int64_t>(gen), ts.begin() + NumericCast<int64_t>(close));
		auto tail = Lex(")", ts[close - 1].offset);
		out.insert(out.end(), tail.begin(), tail.end());
		i = close - 1;
	}
	ts = std::move(out);
}

//! Forms of Spark's grammar the DuckDB grammar has no rule for, rewritten into ones it has
//! ts[i] is a parameter of a lambda's parenthesized list ((all, i) -> ...): the lambda pass renames those
bool InLambdaParameters(const Tokens &ts, idx_t i) {
	if (!OpAt(ts, i - 1, "(") && !OpAt(ts, i - 1, ",")) {
		return false;
	}
	int64_t depth = 0;
	for (idx_t k = i; k-- > 0;) {
		if (IsOp(ts[k], ")")) {
			depth++;
		} else if (IsOp(ts[k], "(")) {
			if (depth == 0) {
				return OpAt(ts, SkipParens(ts, k), "->");
			}
			depth--;
		}
	}
	return false;
}

//! ts[i], the word JOIN, is a name (Spark reserves none: SELECT join FROM t): no relation ends before it, or none starts
//! after it
bool JoinIsName(const Tokens &ts, idx_t i) {
	// (FROM by JOIN t: the word before it is the relation)
	bool after_relation = i >= 2 && (WordAt(ts, i - 2, "FROM") || WordAt(ts, i - 2, "JOIN")) && IsWord(ts[i - 1]) &&
	                      !(i >= 3 && WordAt(ts, i - 3, "AS"));
	if (!after_relation && i > 0 &&
	    (WordAt(ts, i - 1, "OVER") || (WordAt(ts, i - 1, "WINDOW") && WordAt(ts, i + 1, "AS")))) {
		return true;
	}
	for (auto word : {"SELECT", "FROM", "AS", "BY", "WHERE", "AND", "OR", "NOT", "TABLE", "VIEW", "INTO", "UPDATE", "COLUMN",
	                  "HAVING", "ON", "WHEN", "THEN", "ELSE", "BETWEEN", "DISTINCT", "WITH"}) {
		if (i > 0 && !after_relation && WordAt(ts, i - 1, word)) {
			return true;
		}
	}
	if (i == 0 || (ts[i - 1].type == TokenType::OPERATOR && !IsOp(ts[i - 1], ")"))) {
		return true;
	}
	return i + 1 >= ts.size() || IsEnd(ts[i + 1]) || WordAt(ts, i + 1, "FROM") ||
	       (ts[i + 1].type == TokenType::OPERATOR && !IsOp(ts[i + 1], "("));
}

void RewriteGrammarForms(Tokens &ts, bool strict) {
	bool seen_with = false;
	RewriteRowConstructors(ts);
	RewriteFromGenerators(ts);
	for (idx_t i = 0; i < ts.size(); i++) {
		if (WordAt(ts, i, "ARRAY") && IsArrayElement(ts, i)) {
			QuoteName(ts, i);
		}
		// IDENTIFIER('name'): the identifier the constant string names
		// LATERAL (SELECT *) without FROM: a marked star; the grammar drops the item (DropLateralStars)
		// (only as a later item of a comma list, without an alias: the grammar drops such an item)
		if (WordAt(ts, i, "LATERAL") && i > 0 && OpAt(ts, i - 1, ",") && OpAt(ts, i + 1, "(") &&
		    WordAt(ts, i + 2, "SELECT") && OpAt(ts, i + 3, "*") && OpAt(ts, i + 4, ")") &&
		    (i + 5 >= ts.size() || IsEnd(ts[i + 5]) || OpAt(ts, i + 5, ",") || OpAt(ts, i + 5, ")") ||
		     WordAt(ts, i + 5, "WHERE") || WordAt(ts, i + 5, "GROUP") || WordAt(ts, i + 5, "ORDER") ||
		     WordAt(ts, i + 5, "HAVING") || WordAt(ts, i + 5, "LIMIT") || WordAt(ts, i + 5, "UNION") ||
		     WordAt(ts, i + 5, "INTERSECT") || WordAt(ts, i + 5, "EXCEPT") || WordAt(ts, i + 5, "WINDOW"))) {
			auto marker = Lex(string(SPARK_LATERAL_STAR) + " . *", ts[i + 3].offset);
			Replace(ts, i + 3, i + 4, marker);
			continue;
		}
		// ALL is not reserved in Spark: in an identifier position (after AS, a list item before or after a comma,
		// T(all)) and as the lone item of GROUP BY / ORDER BY, it is the column `all`. DuckDB's binder, in its Spark
		// compatibility mode, reads a lone GROUP BY / ORDER BY column `all` that names no column in scope as GROUP BY
		// ALL / ORDER BY ALL (bind_select_node.cpp), after a FROM column and a select alias of that name, as Spark's
		// ResolveReferencesInAggregate / ResolveReferencesInSort do. UNION ALL, SELECT ALL x, x > ALL (...) and
		// LIKE ALL (...) keep the keyword.
		if (ts[i].type == TokenType::KEYWORD && i > 0 && WordAt(ts, i, "ALL") && !OpAt(ts, i + 1, "(") &&
		    !OpAt(ts, i + 1, "->") && !InLambdaParameters(ts, i)) {
			bool lone_by = WordAt(ts, i - 1, "BY") && i >= 2 && (WordAt(ts, i - 2, "GROUP") || WordAt(ts, i - 2, "ORDER")) &&
			               !OpAt(ts, i + 1, ",");
			if (WordAt(ts, i - 1, "AS") || OpAt(ts, i + 1, ",") || OpAt(ts, i - 1, ",") ||
			    (OpAt(ts, i - 1, "(") && OpAt(ts, i + 1, ")")) || lone_by) {
				ts[i].text = "\"all\"";
				ts[i].type = TokenType::IDENTIFIER;
				continue;
			}
		}
		// name => value with a reserved word as the name (count_min_sketch(column => c)): a quoted identifier
		if (ts[i].type == TokenType::KEYWORD && OpAt(ts, i + 1, "=>") && i > 0 &&
		    (OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ","))) {
			ts[i].text = "\"" + StringUtil::Lower(ts[i].text) + "\"";
			ts[i].type = TokenType::IDENTIFIER;
			continue;
		}
		// db.t.* / catalog.db.t.*: DuckDB qualifies a star by the table only
		if (OpAt(ts, i, "*") && i >= 4 && OpAt(ts, i - 1, ".") && OpAt(ts, i - 3, ".") &&
		    ts[i - 2].type == TokenType::IDENTIFIER &&
		    (ts[i - 4].type == TokenType::IDENTIFIER || ts[i - 4].type == TokenType::KEYWORD)) {
			idx_t first = i - 4;
			while (first >= 2 && OpAt(ts, first - 1, ".") && (ts[first - 2].type == TokenType::IDENTIFIER ||
			                                                  ts[first - 2].type == TokenType::KEYWORD)) {
				first -= 2;
			}
			// only when the qualifier is a relation of this statement (FROM / JOIN / `,` db.t): `alias.struct_col.*`
			// is a struct's fields, left to DuckDB
			bool relation = false;
			for (idx_t k = 1; !relation && k + (i - 2 - first) < ts.size(); k++) {
				if (!WordAt(ts, k - 1, "FROM") && !WordAt(ts, k - 1, "JOIN") && !OpAt(ts, k - 1, ",")) {
					continue;
				}
				relation = true;
				for (idx_t m = 0; relation && m <= i - 2 - first; m++) {
					auto &a = ts[k + m];
					auto &b = ts[first + m];
					relation = a.type == b.type && (IsOp(b, ".") ? IsOp(a, ".") : StringUtil::CIEquals(LiteralText(a), LiteralText(b)));
				}
			}
			bool global_temp = first + 2 == i - 2 && StringUtil::CIEquals(LiteralText(ts[first]), "global_temp");
			if (!relation && !global_temp) {
				// alias.struct_col.* as a select item: the fields of a struct column (Spark expands it in place);
				// DuckDB's unnest of a struct gives them as columns with their names
				bool item_start = first > 0 && (WordAt(ts, first - 1, "SELECT") || OpAt(ts, first - 1, ",") ||
				                                WordAt(ts, first - 1, "DISTINCT"));
				bool item_end = i + 1 >= ts.size() || IsEnd(ts[i + 1]) || OpAt(ts, i + 1, ",") ||
				                WordAt(ts, i + 1, "FROM");
				// a select item, not an argument (f(x, a.s.*) and struct(a.s.*) expand the star in the call): the
				// nearest SELECT before it at the same parenthesis depth
				if (item_start && item_end && !WordAt(ts, first - 1, "SELECT")) {
					int64_t depth = 0;
					bool in_select = false;
					for (idx_t m = first - 1; m-- > 0;) {
						if (IsOp(ts[m], ")")) {
							depth++;
						} else if (IsOp(ts[m], "(")) {
							if (--depth < 0) {
								break;
							}
						} else if (depth == 0 && (WordAt(ts, m, "SELECT") || WordAt(ts, m, "FROM") || IsEnd(ts[m]))) {
							in_select = WordAt(ts, m, "SELECT");
							break;
						}
					}
					item_start = in_select;
				}
				if (item_start && item_end) {
					Tokens unnest = Lex("system . main . unnest (", ts[first].offset);
					unnest.insert(unnest.end(), ts.begin() + NumericCast<int64_t>(first),
					              ts.begin() + NumericCast<int64_t>(i - 1));
					auto close = Lex(")", ts[i].offset);
					unnest.insert(unnest.end(), close.begin(), close.end());
					Replace(ts, first, i + 1, unnest);
					i = first + unnest.size() - 1;
				}
				continue;
			}
			if (global_temp) {
				// global_temp.v.*: the star of the temporary view `__spark_global_temp.v` (see RewriteQualifiers)
				ts[i - 2].text = "\"__spark_global_temp." + StringUtil::Replace(LiteralText(ts[i - 2]), "\"", "\"\"") + "\"";
			}
			Erase(ts, first, i - 2);
			i = first + 2;
			continue;
		}
		// (...) AS (c1, c2): a relation alias of column names only gets a name; AS t (c1, all): reserved words as
		// column names are quoted
		if (WordAt(ts, i, "AS") && i > 0 && OpAt(ts, i - 1, ")")) {
			idx_t list = OpAt(ts, i + 1, "(") ? i + 1 : (OpAt(ts, i + 2, "(") && ts[i + 1].type == TokenType::IDENTIFIER ? i + 2 : 0);
			bool names = list != 0;
			idx_t k = list + 1;
			for (; names && k < ts.size() && !OpAt(ts, k, ")"); k += 2) {
				names = (ts[k].type == TokenType::IDENTIFIER || ts[k].type == TokenType::KEYWORD) &&
				        (OpAt(ts, k + 1, ",") || OpAt(ts, k + 1, ")"));
			}
			// only the alias of a relation: the parenthesis before AS closes one that follows FROM / JOIN / a comma /
			// VALUES / LATERAL, not a function call (posexplode(x) AS (p, v) is a generator's column names)
			if (names && list == i + 1) {
				int64_t depth = 0;
				idx_t open = i - 1;
				for (idx_t m = i; m-- > 0;) {
					if (IsOp(ts[m], ")")) {
						depth++;
					} else if (IsOp(ts[m], "(") && --depth == 0) {
						open = m;
						break;
					}
				}
				names = depth == 0 && open > 0 &&
				        (WordAt(ts, open - 1, "FROM") || WordAt(ts, open - 1, "JOIN") || OpAt(ts, open - 1, ",") ||
				         WordAt(ts, open - 1, "VALUES") || WordAt(ts, open - 1, "LATERAL"));
			}
			if (names && k > list + 1) {
				for (idx_t m = list + 1; m < k; m += 2) {
					if (ts[m].type == TokenType::KEYWORD) {
						ts[m].text = "\"" + ts[m].text + "\"";
						ts[m].type = TokenType::IDENTIFIER;
					}
				}
				if (list == i + 1) {
					MatcherToken alias("__spark_relation", ts[i].offset, TokenType::IDENTIFIER);
					alias.length = 0;
					ts.insert(ts.begin() + NumericCast<int64_t>(i + 1), alias);
				}
			}
		}
		// DATE / TIMESTAMP / TIMESTAMP_LTZ 'epoch' | 'now' | 'today' | 'tomorrow' | 'yesterday' [zone] (SpecialDatetimeValue;
		// TIMESTAMP_NTZ in RewriteLiterals)
		if ((WordAt(ts, i, "DATE") || WordAt(ts, i, "TIMESTAMP") || WordAt(ts, i, "TIMESTAMP_LTZ")) &&
		    i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL && !(i > 0 && OpAt(ts, i - 1, "."))) {
			auto replacement = SpecialDatetimeValue(LiteralText(ts[i + 1]), WordAt(ts, i, "DATE") ? 'D' : 'T');
			if (!replacement.empty()) {
				auto tokens = Lex(replacement, ts[i].offset);
				Replace(ts, i, i + 2, tokens);
				i += tokens.size() - 1;
				continue;
			}
		}
		// x FROM FROM t: Spark's FROM is not reserved (spark.sql.ansi.enforceReservedKeywords=false), so the first is
		// an implicit alias of x (sql-compatibility-functions.sql: count(*) FROM from tempView1)
		// (after an expression's last token: an identifier, a literal or `)`; not `*`, SELECT, DISTINCT, ALL, DELETE)
		// and only where a relation follows: in SELECT a FROM from it is the table
		if (WordAt(ts, i, "FROM") && WordAt(ts, i + 1, "FROM") && i > 0 && i + 2 < ts.size() && !IsEnd(ts[i + 2]) &&
		    (IsWord(ts[i + 2]) || ts[i + 2].type == TokenType::IDENTIFIER || IsOp(ts[i + 2], "(")) &&
		    (EndsOperand(ts, i - 1) ||
		     (WordAt(ts, i - 1, "FROM") && i >= 2 && !WordAt(ts, i - 2, "AS") && !EndsOperand(ts, i - 2)))) {
			Tokens alias = Lex("AS", ts[i].offset);
			alias.emplace_back("\"" + ts[i].text + "\"", ts[i].offset, TokenType::IDENTIFIER);
			alias.back().length = ts[i].length;
			Replace(ts, i, i + 1, alias);
			i++;
			continue;
		}
		// VALUES 1, 2 AS t(c): rows of one literal each, without parentheses
		if (WordAt(ts, i, "VALUES") && i + 1 < ts.size() && !OpAt(ts, i + 1, "(")) {
			auto literal_at = [&](idx_t k) {
				return k < ts.size() && (ts[k].type == TokenType::NUMBER_LITERAL ||
				                         ts[k].type == TokenType::STRING_LITERAL || WordAt(ts, k, "NULL") ||
				                         WordAt(ts, k, "TRUE") || WordAt(ts, k, "FALSE"));
			};
			vector<pair<idx_t, idx_t>> rows;
			idx_t k = i + 1;
			while (true) {
				idx_t row_start = k;
				if (OpAt(ts, k, "-")) {
					k++;
				}
				if (!literal_at(k)) {
					rows.clear();
					break;
				}
				rows.emplace_back(row_start, k + 1);
				k++;
				if (!OpAt(ts, k, ",")) {
					break;
				}
				k++;
			}
			// the rows end at an alias, a clause or the end of the statement, not inside an expression
			static const char *CLAUSES[] = {"AS",    "WHERE", "GROUP",  "ORDER",     "LIMIT", "UNION", "EXCEPT",
			                                "INTERSECT", "MINUS", "ON",    "USING", "JOIN",  "INNER", "LEFT",
			                                "RIGHT", "FULL",  "CROSS", "NATURAL", "SEMI",  "ANTI",  "WINDOW",
			                                "HAVING", "SORT", "CLUSTER", "DISTRIBUTE", "OFFSET", "LATERAL"};
			bool clean = k >= ts.size() || IsEnd(ts[k]) || OpAt(ts, k, ")") || ts[k].type == TokenType::IDENTIFIER;
			for (auto word : CLAUSES) {
				clean = clean || WordAt(ts, k, word);
			}
			if (!rows.empty() && clean) {
				Tokens wrapped;
				for (auto &row : rows) {
					if (!wrapped.empty()) {
						wrapped.push_back(ts[row.first - 1]);
					}
					auto open = Lex("(", ts[row.first].offset);
					wrapped.insert(wrapped.end(), open.begin(), open.end());
					wrapped.insert(wrapped.end(), ts.begin() + NumericCast<int64_t>(row.first),
					               ts.begin() + NumericCast<int64_t>(row.second));
					auto close = Lex(")", ts[row.second - 1].offset);
					wrapped.insert(wrapped.end(), close.begin(), close.end());
				}
				Replace(ts, i + 1, rows.back().second, wrapped);
			}
			continue;
		}
		// (a constant string: literals joined by ||)
		idx_t literal_end = i + 2;
		string text;
		bool identifier_call = WordAt(ts, i, "IDENTIFIER") && OpAt(ts, i + 1, "(");
		while (identifier_call && literal_end < ts.size() && ts[literal_end].type == TokenType::STRING_LITERAL) {
			text += LiteralText(ts[literal_end]);
			literal_end++;
			if (!OpAt(ts, literal_end, "||") || literal_end + 1 >= ts.size() ||
			    ts[literal_end + 1].type != TokenType::STRING_LITERAL) {
				break;
			}
			literal_end++;
		}
		bool after_dot = i > 0 && OpAt(ts, i - 1, ".");
		if (identifier_call && after_dot && i >= 2) {
			// db.IDENTIFIER(...) in FROM is a table-valued function with a qualified name (AstBuilder); only a FROM /
			// JOIN of the statement's own level (not EXTRACT(x FROM ...) inside parentheses)
			idx_t k = i - 1;
			while (k >= 2 && OpAt(ts, k, ".") && (ts[k - 1].type == TokenType::IDENTIFIER || ts[k - 1].type == TokenType::KEYWORD)) {
				k -= 2;
			}
			int64_t depth = 0;
			for (idx_t p = 0; p < k; p++) {
				depth += OpAt(ts, p, "(") ? 1 : OpAt(ts, p, ")") ? -1 : 0;
			}
			if (depth == 0 && (WordAt(ts, k, "FROM") || WordAt(ts, k, "JOIN"))) {
				vector<string> parts;
				for (idx_t p = k + 1; p <= i; p += 2) {
					parts.push_back("`" + StringUtil::Replace(LiteralText(ts[p]), "`", "``") + "`");
				}
				throw ParserException("[INVALID_SQL_SYNTAX.INVALID_TABLE_VALUED_FUNC_NAME] Invalid SQL syntax: Table "
				                      "valued function cannot specify database name: %s.",
				                      StringUtil::Join(parts, "."));
			}
		}
		if (identifier_call && literal_end > i + 2 && OpAt(ts, literal_end, ")")) {
			// the name's parts: split at the dots outside backquotes, trimmed, unquoted
			vector<string> parts;
			string part;
			bool quoted = false;
			for (idx_t c = 0; c < text.size(); c++) {
				if (text[c] == '`') {
					quoted = !quoted;
				}
				if (text[c] == '.' && !quoted) {
					parts.push_back(part);
					part.clear();
				} else {
					part += text[c];
				}
			}
			parts.push_back(part);
			for (auto &p : parts) {
				StringUtil::Trim(p);
				if (p.size() >= 2 && p.front() == '`' && p.back() == '`') {
					p = StringUtil::Replace(p.substr(1, p.size() - 2), "``", "`");
				}
			}
			// FROM IDENTIFIER('s').tab, expr.IDENTIFIER('a'), OVER IDENTIFIER('x.win'): Spark's grammar has none of them
			if (strict && OpAt(ts, literal_end + 1, ".") && i > 0 && (WordAt(ts, i - 1, "FROM") || WordAt(ts, i - 1, "JOIN"))) {
				throw ParserException(QueryLocation(ts[literal_end + 1].offset, 1),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '.'.");
			}
			if (strict && after_dot && i >= 2 && OpAt(ts, i - 2, ")")) {
				throw ParserException(QueryLocation(ts[i - 1].offset, 1), "[PARSE_SYNTAX_ERROR] Syntax error at or near '.'.");
			}
			if (strict && i > 0 && WordAt(ts, i - 1, "OVER") && parts.size() > 1) {
				throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[i].text);
			}
			if (!after_dot && parts.size() == 1 && parts[0].empty() && text.find('`') == string::npos) {
				// parseMultipartIdentifier of an empty text (ParseException.withCommand)
				throw ParserException("[PARSE_EMPTY_STATEMENT] Syntax error, unexpected empty statement.");
			}
			IdentifierClauseSyntax(ts, i, text);
			if (!after_dot && OpAt(ts, literal_end + 1, "(") &&
			    parts.size() - (StringUtil::CIEquals(parts[0], "spark_catalog") ? 1 : 0) > 2) {
				// a function name has at most two parts (CatalogV2Implicits.asFunctionIdentifier)
				vector<string> quoted_parts;
				for (auto &p : parts) {
					quoted_parts.push_back("`" + StringUtil::Replace(p, "`", "``") + "`");
				}
				throw BinderException("[IDENTIFIER_TOO_MANY_NAME_PARTS] %s is not a valid identifier as it has more "
				                      "than 2 name parts.",
				                      StringUtil::Join(quoted_parts, "."));
			}
			if (!after_dot && parts.size() == 3 && StringUtil::CIEquals(parts[0], "spark_catalog")) {
				parts.erase(parts.begin()); // (as RewriteQualifiers does for a name written out)
			}
			if (!after_dot && parts.size() == 2 && StringUtil::CIEquals(parts[0], "default")) {
				parts[0] = "main";
			}
			Tokens name;
			for (auto &p : parts) {
				if (!name.empty()) {
					name.emplace_back(".", ts[i].offset, TokenType::OPERATOR);
				}
				// an empty part is Spark's empty identifier (IDENTIFIER('``')): the placeholder name
				auto part = p.empty() ? string(SPARK_EMPTY_NAME) : p;
				name.emplace_back("\"" + StringUtil::Replace(part, "\"", "\"\"") + "\"", ts[i].offset,
				                  TokenType::IDENTIFIER);
			}
			// IDENTIFIER('t').c1: Spark's column t and its field c1 (an expression, not the column c1 of a relation t):
			// __spark_identifier_ref(t).c1, which the transformer makes identifier_field(t, 'c1')
			if (OpAt(ts, literal_end + 1, ".") && literal_end + 2 < ts.size() &&
			    (ts[literal_end + 2].type == TokenType::IDENTIFIER || ts[literal_end + 2].type == TokenType::KEYWORD)) {
				auto call = Lex("__spark_identifier_ref (", ts[i].offset);
				name.insert(name.begin(), call.begin(), call.end());
				auto close = Lex(")", ts[i].offset);
				name.insert(name.end(), close.begin(), close.end());
			}
			Replace(ts, i, literal_end + 1, name);
			i += name.size() - 1;
			continue;
		}
		if (identifier_call && !after_dot) {
			// IDENTIFIER(<expr>) of another expression: its checks are made when it is bound. Only in an expression:
			// `identifier` is also a plain name (an alias with columns, a CTE, a table: AS identifier(a, b),
			// WITH identifier(a) AS ..., CREATE TABLE identifier(...))
			static const char *NAME_BEFORE[] = {"AS",    "WITH",  "TABLE", "VIEW",   "INTO",    "FROM",
			                                    "JOIN",  "UPDATE", "EXISTS", "LATERAL", "FUNCTION"};
			// (a word that starts an expression is not an operand, whatever type the lexer gave it)
			static const char *EXPRESSION_BEFORE[] = {"SELECT", "WHERE", "AND", "OR",   "NOT",  "BY",       "HAVING",
			                                          "WHEN",   "THEN",  "ELSE", "CASE", "ON",   "IN",       "IS",
			                                          "VALUES", "DISTINCT", "ALL", "SET", "LIKE", "BETWEEN", "QUALIFY"};
			bool expression_word = false;
			for (auto word : EXPRESSION_BEFORE) {
				expression_word = expression_word || (i > 0 && WordAt(ts, i - 1, word));
			}
			bool name_position = i > 0 && !expression_word && (ts[i - 1].type == TokenType::IDENTIFIER ||
			                               ts[i - 1].type == TokenType::STRING_LITERAL ||
			                               ts[i - 1].type == TokenType::NUMBER_LITERAL || OpAt(ts, i - 1, ")") ||
			                               OpAt(ts, i - 1, "]"));
			for (auto word : NAME_BEFORE) {
				name_position = name_position || (i > 0 && WordAt(ts, i - 1, word));
			}
			auto close = SkipParens(ts, i + 1);
			name_position = name_position || (WordAt(ts, close, "AS") && OpAt(ts, close + 1, "("));
			if (!name_position) {
				if (strict && OpAt(ts, close, "(")) {
					// IDENTIFIER(<expr>)(args): the name is checked first; the call's arguments do not matter
					Erase(ts, close, SkipParens(ts, close));
				}
				auto call = Lex("system.spark.__spark_identifier", ts[i].offset);
				Replace(ts, i, i + 1, call);
				i += call.size() - 1;
				continue;
			}
		}
		// first(x IGNORE NULLS) / last / any_value / first_value / last_value: the ignoreNulls argument
		if ((WordAt(ts, i, "FIRST") || WordAt(ts, i, "LAST") || WordAt(ts, i, "ANY_VALUE")) && OpAt(ts, i + 1, "(") &&
		    !(i > 0 && OpAt(ts, i - 1, "."))) {
			auto close = SkipParens(ts, i + 1);
			if (close >= 4 && OpAt(ts, close - 1, ")") && WordAt(ts, close - 2, "NULLS") &&
			    (WordAt(ts, close - 3, "IGNORE") || WordAt(ts, close - 3, "RESPECT"))) {
				bool ignore = WordAt(ts, close - 3, "IGNORE");
				Tokens flag = Lex(ignore ? ", true" : ", false", ts[close - 3].offset);
				Replace(ts, close - 3, close - 1, flag);
			}
			continue;
		}
		// f(x) IGNORE | RESPECT NULLS [OVER (...)]: the NULL treatment inside the call (DuckDB's postfix form is for
		// lag / lead only); without OVER, the aggregates' ignoreNulls argument (first(a) IGNORE NULLS)
		if ((WordAt(ts, i, "IGNORE") || WordAt(ts, i, "RESPECT")) && WordAt(ts, i + 1, "NULLS") && i > 0 &&
		    OpAt(ts, i - 1, ")")) {
			bool over = WordAt(ts, i + 2, "OVER");
			// the call's opening parenthesis and name
			int64_t depth = 0;
			idx_t open = i - 1;
			for (idx_t k = i; k-- > 0;) {
				if (IsOp(ts[k], ")")) {
					depth++;
				} else if (IsOp(ts[k], "(")) {
					depth--;
					if (depth == 0) {
						open = k;
						break;
					}
				}
			}
			bool aggregate = open > 0 && (WordAt(ts, open - 1, "first") || WordAt(ts, open - 1, "last") ||
			                              WordAt(ts, open - 1, "any_value") ||
			                              (!over && (WordAt(ts, open - 1, "first_value") || WordAt(ts, open - 1, "last_value"))));
			if (open > 0 && (aggregate || (over && (WordAt(ts, open - 1, "first_value") ||
			                                        WordAt(ts, open - 1, "last_value") ||
			                                        WordAt(ts, open - 1, "nth_value"))))) {
				bool ignore = WordAt(ts, i, "IGNORE");
				Tokens treatment(ts.begin() + NumericCast<int64_t>(i), ts.begin() + NumericCast<int64_t>(i + 2));
				if (aggregate) {
					// the aggregates' own ignoreNulls argument
					treatment = Lex(ignore ? ", true" : ", false", ts[i].offset);
				}
				Erase(ts, i, i + 2);
				ts.insert(ts.begin() + NumericCast<int64_t>(i - 1), treatment.begin(), treatment.end());
				i += treatment.size() - 1;
			}
			continue;
		}
		// WITH c (x, y) (SELECT ...): the AS of a named query is optional
		if (WordAt(ts, i, "WITH")) {
			seen_with = true;
		}
		if (seen_with && (WordAt(ts, i, "WITH") || (OpAt(ts, i, ",") && i > 0)) && i + 2 < ts.size() &&
		    (ts[i + 1].type == TokenType::IDENTIFIER || ts[i + 1].type == TokenType::KEYWORD) && OpAt(ts, i + 2, "(")) {
			auto columns_end = SkipParens(ts, i + 2);
			if (OpAt(ts, columns_end, "(") && (WordAt(ts, columns_end + 1, "SELECT") || WordAt(ts, columns_end + 1, "WITH") ||
			                                   WordAt(ts, columns_end + 1, "FROM") || WordAt(ts, columns_end + 1, "VALUES"))) {
				bool column_list = true;
				for (idx_t k = i + 3; k + 1 < columns_end; k++) {
					column_list = column_list && (IsOp(ts[k], ",") || ts[k].type == TokenType::IDENTIFIER ||
					                              ts[k].type == TokenType::KEYWORD);
				}
				if (column_list) {
					MatcherToken as("AS", ts[columns_end].offset, TokenType::KEYWORD);
					as.length = 0;
					ts.insert(ts.begin() + NumericCast<int64_t>(columns_end), as);
				}
			}
		}
	}
	// t JOIN u without ON / USING: Spark's joinCriteria is optional (every pair of rows matches)
	// what goes where (in order of position): ON true for a JOIN without a condition, an alias for a relation that
	// is joined to itself without one; the tokens are rebuilt once at the end
	vector<pair<idx_t, string>> inserts;
	idx_t self_aliases = 0;
	for (idx_t i = 1; i < ts.size(); i++) {
		if (!WordAt(ts, i, "JOIN") || JoinIsName(ts, i)) {
			continue;
		}
		// not NATURAL / POSITIONAL / ASOF joins (with only join-type words between): they take no condition, or
		// reject its absence themselves
		idx_t kind = i - 1;
		while (kind > 0 && (WordAt(ts, kind, "LEFT") || WordAt(ts, kind, "RIGHT") || WordAt(ts, kind, "FULL") ||
		                    WordAt(ts, kind, "OUTER") || WordAt(ts, kind, "INNER") || WordAt(ts, kind, "SEMI") ||
		                    WordAt(ts, kind, "ANTI"))) {
			kind--;
		}
		if (WordAt(ts, kind, "NATURAL") || WordAt(ts, kind, "POSITIONAL") || WordAt(ts, kind, "ASOF")) {
			continue;
		}
		// CROSS JOIN u ON c is Spark's inner join; CROSS JOIN u alone needs nothing
		bool cross = WordAt(ts, i - 1, "CROSS");
		static const char *STOPS[] = {"JOIN",   "INNER",  "LEFT",      "RIGHT", "FULL",   "CROSS",  "NATURAL", "WHERE",
		                              "GROUP",  "HAVING", "ORDER",     "LIMIT", "UNION",  "EXCEPT", "INTERSECT",
		                              "MINUS",  "WINDOW", "QUALIFY",   "SORT",  "CLUSTER", "DISTRIBUTE", "LATERAL",
		                              "PIVOT",  "UNPIVOT", "OFFSET",   "SEMI",  "ANTI",   "POSITIONAL", "ASOF"};
		int64_t depth = 0;
		// JOIN LATERAL (subquery) / JOIN LATERAL f(...): the relation starts after LATERAL
		idx_t begin = WordAt(ts, i + 1, "LATERAL") ? i + 2 : i + 1;
		idx_t k = begin;
		bool condition = false;
		// JOIN VALUES (..), (..) AS t ON ...: the commas between the rows do not end the join
		bool values = WordAt(ts, i + 1, "VALUES");
		for (; k < ts.size(); k++) {
			if (IsOp(ts[k], "(")) {
				depth++;
				continue;
			}
			if (IsOp(ts[k], ")")) {
				if (depth == 0) {
					break;
				}
				depth--;
				continue;
			}
			if (depth > 0) {
				continue;
			}
			if (WordAt(ts, k, "ON") || WordAt(ts, k, "USING")) {
				condition = true;
				break;
			}
			if (values && IsOp(ts[k], ",") && k + 1 < ts.size() && IsOp(ts[k + 1], "(")) {
				continue;
			}
			if (IsOp(ts[k], ",") || IsEnd(ts[k])) {
				break;
			}
			bool stop = false;
			for (auto word : STOPS) {
				stop = stop || WordAt(ts, k, word);
			}
			if (stop) {
				break;
			}
		}
		if (cross && condition) {
			ts[i - 1].text = "INNER";
		}
		// t JOIN t without an alias (Spark: two relations of one name; DuckDB: a duplicate alias): the second gets one
		idx_t name_end = begin;
		while (name_end < ts.size() && (IsWord(ts[name_end]) || ts[name_end].type == TokenType::IDENTIFIER) &&
		       !WordAt(ts, name_end, "ON") &&
		       !WordAt(ts, name_end, "USING")) {
			name_end++;
			if (!OpAt(ts, name_end, ".")) {
				break;
			}
			name_end++;
		}
		if (name_end > begin && !WordAt(ts, begin, "LATERAL") && !OpAt(ts, name_end, "(") &&
		    (name_end >= ts.size() || IsEnd(ts[name_end]) || WordAt(ts, name_end, "ON") ||
		     WordAt(ts, name_end, "USING") || name_end == k)) {
			// the same name as a relation earlier in the same FROM clause (after its FROM, a JOIN or a comma, at the
			// same parenthesis level: not one inside a subquery)
			bool repeated = false;
			idx_t length = name_end - begin;
			auto name_at = [&](idx_t m) {
				if (m + length > ts.size() || (m + length < ts.size() && OpAt(ts, m + length, "."))) {
					return false;
				}
				for (idx_t n = 0; n < length; n++) {
					bool same = IsOp(ts[begin + n], ".")
					                ? IsOp(ts[m + n], ".")
					                : ((IsWord(ts[m + n]) || ts[m + n].type == TokenType::IDENTIFIER) &&
					                   StringUtil::CIEquals(LiteralText(ts[m + n]), LiteralText(ts[begin + n])));
					if (!same) {
						return false;
					}
				}
				// an occurrence with an alias of its own (t a, t AS a) does not collide with this one
				auto next = m + length;
				if (next < ts.size() && (IsWord(ts[next]) || ts[next].type == TokenType::IDENTIFIER) &&
				    !WordAt(ts, next, "ON") && !WordAt(ts, next, "USING") && !WordAt(ts, next, "OUTER")) {
					bool clause = false;
					for (auto word : STOPS) {
						clause = clause || WordAt(ts, next, word);
					}
					if (!clause) {
						return false;
					}
				}
				return true;
			};
			int64_t level = 0;
			for (idx_t m = i; !repeated && m-- > 0;) {
				if (IsOp(ts[m], ")")) {
					level++;
					continue;
				}
				if (IsOp(ts[m], "(")) {
					if (--level < 0) {
						break;
					}
					continue;
				}
				if (level > 0) {
					continue;
				}
				if (WordAt(ts, m, "FROM") || WordAt(ts, m, "JOIN") || OpAt(ts, m, ",")) {
					repeated = name_at(m + 1);
				}
				if (WordAt(ts, m, "FROM") || IsEnd(ts[m])) {
					break;
				}
			}
			if (repeated) {
				inserts.emplace_back(name_end, "AS __spark_self_" + to_string(++self_aliases));
			}
		}
		if (!cross && !condition && k > begin) {
			inserts.emplace_back(k, "ON true");
		}
	}
	if (!inserts.empty()) {
		std::stable_sort(inserts.begin(), inserts.end(),
		                 [](const pair<idx_t, string> &a, const pair<idx_t, string> &b) { return a.first < b.first; });
		Tokens out;
		out.reserve(ts.size() + 3 * inserts.size());
		idx_t next = 0;
		for (idx_t k = 0; k < ts.size(); k++) {
			while (next < inserts.size() && inserts[next].first == k) {
				auto tokens = Lex(inserts[next].second, ts[k > 0 ? k - 1 : 0].offset);
				out.insert(out.end(), tokens.begin(), tokens.end());
				next++;
			}
			out.push_back(ts[k]);
		}
		for (; next < inserts.size(); next++) {
			auto tokens = Lex(inserts[next].second, ts.back().offset);
			out.insert(out.end(), tokens.begin(), tokens.end());
		}
		ts = std::move(out);
	}
	// FROM t SELECT a ... SELECT b ...: the bodies of one FROM, UNION ALL of each (also in parentheses)
	for (idx_t start = 0; start < ts.size(); start++) {
		if (!WordAt(ts, start, "FROM") || !(start == 0 || OpAt(ts, start - 1, "("))) {
			continue;
		}
		idx_t stop = start == 0 ? ts.size() : SkipParens(ts, start - 1) - 1;
		int64_t depth = 0;
		vector<idx_t> selects;
		for (idx_t k = start + 1; k < stop; k++) {
			if (IsOp(ts[k], "(")) {
				depth++;
			} else if (IsOp(ts[k], ")")) {
				depth--;
			} else if (depth == 0 && WordAt(ts, k, "SELECT")) {
				selects.push_back(k);
			} else if (depth == 0 && (WordAt(ts, k, "UNION") || WordAt(ts, k, "INSERT") || WordAt(ts, k, "EXCEPT") ||
			                          WordAt(ts, k, "INTERSECT"))) {
				selects.clear();
				break;
			}
		}
		if (selects.size() < 2) {
			continue;
		}
		Tokens from(ts.begin() + NumericCast<int64_t>(start), ts.begin() + NumericCast<int64_t>(selects[0]));
		Tokens rewritten;
		for (idx_t b = 0; b < selects.size(); b++) {
			auto end = b + 1 < selects.size() ? selects[b + 1] : stop;
			// each body keeps its own ORDER BY / LIMIT
			if (b > 0) {
				Append(rewritten, Lex("UNION ALL", ts[selects[b]].offset));
			}
			rewritten.emplace_back("(", ts[selects[b]].offset, TokenType::OPERATOR);
			Append(rewritten, from);
			rewritten.insert(rewritten.end(), ts.begin() + NumericCast<int64_t>(selects[b]),
			                 ts.begin() + NumericCast<int64_t>(end));
			rewritten.emplace_back(")", ts[selects[b]].offset, TokenType::OPERATOR);
		}
		if (start > 0) {
			// a subquery: the union is one query of its own
			auto head = Lex("SELECT * FROM (", ts[start].offset);
			rewritten.insert(rewritten.begin(), head.begin(), head.end());
			rewritten.emplace_back(")", ts[start].offset, TokenType::OPERATOR);
		}
		Replace(ts, start, stop, rewritten);
		start += rewritten.size() - 1;
	}
	(void)strict;
}

//! spark_strict: a Hive statement Spark's grammar parses only to reject (SqlBaseParser unsupportedHiveNativeCommands,
//! SparkSqlParser's SET ROLE and EXPLAIN LOGICAL) is _LEGACY_ERROR_TEMP_0035 with the leading keywords as written
//! (visitFailNativeCommand joins the tokens' text; SET ROLE and EXPLAIN LOGICAL are fixed text), where the dialect
//! would raise a syntax error or run DuckDB's statement of the same name (COMMIT, EXPORT, ...). CREATE / DROP INDEX
//! and ALTER TABLE REPLACE COLUMNS are left out: Spark's own statements of those names take them first.
//! spark_strict: syntax Spark's parser (AstBuilder) rejects and the DuckDB grammar takes, on the statement's tokens
//! before any rewrite (Spark expert rulings, live 3.5.10)
//! The window names the WINDOW clauses of a statement define (StrictWindowAndLateral)
struct WindowNames {
	bool built = false;
	bool opaque = false;
	unordered_set<string> names;
};

static bool IsNameToken(const MatcherToken &t) {
	return t.type == TokenType::IDENTIFIER || t.type == TokenType::KEYWORD;
}

//! The definitions of the WINDOW clause at `w`: calls `on_name(k)` for each defined name; false when the clause is not
//! a list of `name AS (...)` / `name AS other`
template <class F>
static bool ForEachWindowDefinition(const Tokens &ts, idx_t w, F &&on_name) {
	idx_t k = w + 1;
	if (!(k + 2 < ts.size() && IsNameToken(ts[k]) && WordAt(ts, k + 1, "AS"))) {
		return false;
	}
	while (k + 2 < ts.size() && IsNameToken(ts[k]) && WordAt(ts, k + 1, "AS")) {
		on_name(k);
		k = OpAt(ts, k + 2, "(") ? SkipParens(ts, k + 2) : k + 3;
		if (!OpAt(ts, k, ",")) {
			break;
		}
		k++;
	}
	return true;
}

//! spark_strict, at a WINDOW / OVER / LATERAL token `i` (StrictSparkSyntax):
//! - WINDOW w AS (...), w AS (...): AstBuilder.withWindowClause rejects a name defined twice (its text, as written)
//! - f(...) OVER w that no WINDOW clause of the statement defines: Spark's analyzer (WindowsSubstitution,
//!   CheckAnalysis) reports _LEGACY_ERROR_TEMP_1004 (DuckDB's parser: "window w does not exist"). Raised here, before
//!   analysis errors Spark would find first without a WINDOW clause (a missing relation, an unknown column).
//! - JOIN LATERAL: AstBuilder.withJoinRelation rejects NATURAL with it, and USING
template <class ENCLOSING>
static void StrictWindowAndLateral(const Tokens &ts, idx_t i, bool window_word, bool over_word, ENCLOSING &enclosing,
                                   WindowNames &window_names) {
	if (window_word) {
		if (OpAt(ts, i + 1, "(")) {
			return; // window(...), a function
		}
		vector<string> names;
		ForEachWindowDefinition(ts, i, [&](idx_t k) {
			for (auto &defined : names) {
				if (defined == ts[k].text) {
					throw ParserException(QueryLocation(ts[k].offset, ts[k].text.size()),
					                      "[INVALID_SQL_SYNTAX.REPETITIVE_WINDOW_DEFINITION] Invalid SQL syntax: The "
					                      "definition of window `%s` is repetitive.",
					                      LiteralText(ts[k]));
				}
			}
			names.push_back(ts[k].text);
		});
		return;
	}
	if (over_word) {
		// after a call: f(...) OVER, f(...) FILTER (...) OVER, f(...) IGNORE / RESPECT NULLS OVER
		bool after_call = WordAt(ts, i - 1, "NULLS");
		if (!after_call && i > 0 && OpAt(ts, i - 1, ")")) {
			auto open = enclosing(i - 1);
			after_call = open != DConstants::INVALID_INDEX && open > 0 && IsNameToken(ts[open - 1]);
		}
		if (OpAt(ts, i + 1, "(") && OpAt(ts, i + 3, ")")) {
			i++; // OVER (w)
		}
		if (!after_call || i + 1 >= ts.size() || !IsNameToken(ts[i + 1]) || OpAt(ts, i + 2, "(")) {
			return;
		}
		if (WordAt(ts, i + 1, "FROM")) {
			return; // (count(1) over FROM t: an alias)
		}
		if (!window_names.built) {
			window_names.built = true;
			for (idx_t w = 0; w < ts.size(); w++) {
				if (WordAt(ts, w, "WINDOW") && !OpAt(ts, w + 1, "(") &&
				    !ForEachWindowDefinition(ts, w, [&](idx_t k) { window_names.names.insert(LiteralText(ts[k])); })) {
					window_names.opaque = true;
				}
			}
		}
		if (!window_names.opaque && !window_names.names.count(LiteralText(ts[i + 1]))) {
			throw ParserException(QueryLocation(ts[i + 1].offset, ts[i + 1].text.size()),
			                      "[_LEGACY_ERROR_TEMP_1004] Window specification %s is not defined in the WINDOW clause.",
			                      LiteralText(ts[i + 1]));
		}
		return;
	}
	if (i == 0 || !WordAt(ts, i - 1, "JOIN")) {
		return;
	}
	for (idx_t m = i - 1; m-- > 0 && IsWord(ts[m]);) {
		if (WordAt(ts, m, "NATURAL")) {
			throw ParserException(QueryLocation(ts[m].offset, ts[m].text.size()),
			                      "[INCOMPATIBLE_JOIN_TYPES] The join types NATURAL and LATERAL are incompatible.");
		}
		static const char *JOIN_TYPES[] = {"LEFT", "RIGHT", "FULL", "OUTER", "INNER", "CROSS", "SEMI", "ANTI"};
		bool join_type = false;
		for (auto word : JOIN_TYPES) {
			join_type = join_type || WordAt(ts, m, word);
		}
		if (!join_type) {
			break;
		}
	}
	idx_t k = i + 1;
	if (!OpAt(ts, k, "(") && k < ts.size() && IsNameToken(ts[k])) {
		k++; // a table-valued function
	}
	k = SkipParens(ts, k);
	// an alias: after AS, or an identifier (not a keyword such as the next JOIN)
	if (WordAt(ts, k, "AS")) {
		k++;
		if (k < ts.size() && IsNameToken(ts[k])) {
			k = SkipParens(ts, k + 1);
		}
	} else if (k < ts.size() && ts[k].type == TokenType::IDENTIFIER) {
		k = SkipParens(ts, k + 1);
	}
	if (WordAt(ts, k, "USING")) {
		throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
		                      "[UNSUPPORTED_FEATURE.LATERAL_JOIN_USING] The feature is not supported: JOIN USING with "
		                      "LATERAL correlation.");
	}
}

//! A statement DuckDB's Python relation API generated: it names a relation `"__duckdb_s<n>"` / `"__duckdb_in<n>"` (the
//! CTEs of set_alias / join / select) or `"__duckdb_source_..."` (from_df), and its double-quoted texts are DuckDB's
//! identifiers (AS "x" for set_alias('x'), "df_<hash>"), not Spark strings. Only these exact names: user SQL that
//! writes one of them loses Spark's string reading of its double-quoted texts (known_differences.md).
bool GeneratedRelationStatement(const Tokens &ts) {
	if (!current_sql) {
		return false;
	}
	auto &sql = *current_sql;
	auto digits = [&](idx_t from, idx_t to) {
		if (from >= to) {
			return false;
		}
		for (idx_t k = from; k < to; k++) {
			if (!isdigit((unsigned char)sql[k])) {
				return false;
			}
		}
		return true;
	};
	for (auto &token : ts) {
		if (token.type != TokenType::STRING_LITERAL || token.length < 3 || token.offset + token.length > sql.size() ||
		    sql[token.offset] != '"' || sql.compare(token.offset + 1, 9, "__duckdb_") != 0) {
			continue;
		}
		idx_t name = token.offset + 1, end = token.offset + token.length - 1;
		if ((sql.compare(name, 10, "__duckdb_s") == 0 && digits(name + 10, end)) ||
		    (sql.compare(name, 11, "__duckdb_in") == 0 && digits(name + 11, end)) ||
		    (sql.compare(name, 16, "__duckdb_source_") == 0 && end > name + 16)) {
			return true;
		}
	}
	return false;
}

//! Does the statement have a star among a call's arguments: f(*), f(x, *), f(t.*), f(DISTINCT *)? (not count(*), nor a
//! multiplication, whose next token is an operand)
bool HasStarArgument(const Tokens &ts) {
	for (idx_t i = 2; i + 1 < ts.size(); i++) {
		if (!OpAt(ts, i, "*") || !(OpAt(ts, i + 1, ",") || OpAt(ts, i + 1, ")"))) {
			continue;
		}
		if (OpAt(ts, i - 1, "(") && WordAt(ts, i - 2, "COUNT") && OpAt(ts, i + 1, ")")) {
			continue;
		}
		// (a select list's own star: SELECT *, a or SELECT a, * ... never ends in `)` outside a subquery; recording a
		// span too many costs nothing but its entry)
		return true;
	}
	return false;
}

//! A generated statement (GeneratedRelationStatement): every double-quoted text becomes the quoted identifier it is
//! to DuckDB (both dialects; the client writes names with quote(), so the text as written is the identifier's)
void GeneratedQuotedIdentifiers(Tokens &ts) {
	if (!GeneratedRelationStatement(ts)) {
		return;
	}
	auto &sql = *current_sql;
	for (auto &token : ts) {
		if (token.type != TokenType::STRING_LITERAL || token.length < 2 || token.offset + token.length > sql.size() ||
		    sql[token.offset] != '"') {
			continue;
		}
		auto length = token.length;
		token = MatcherToken(sql.substr(token.offset, length), token.offset, TokenType::IDENTIFIER);
		token.length = length;
	}
}

//! ${name} / ${prefix:name} outside a string literal: Spark substitutes the statement's text before parsing it
//! (spark.sql.variable.substitute), which the tokenizer cannot do (no connection). The reference becomes one placeholder
//! identifier, so that the statement parses, and is marked pending: the statement's post-step substitutes the text and
//! parses it again (ReparseWithLexSettings), or raises the syntax error Spark's parser gives the unsubstituted text.
void PendingVariables(Tokens &ts) {
	if (!current_sql) {
		return;
	}
	auto &sql = *current_sql;
	for (auto &token : ts) {
		// `a${name}`: the name as written, until the text is parsed again
		if (token.offset + token.length > sql.size() || token.length < 2 || sql[token.offset] != '`') {
			continue;
		}
		auto end = token.offset + token.length;
		auto open = sql.find("${", token.offset);
		auto close = open < end ? sql.find('}', open) : string::npos;
		if (close < end && close > open + 2) {
			pending_variables.emplace_back(open, close + 1 - open);
		}
	}
	// the word that a reference is a part of (a${name}, ${name}b)
	auto part = [&](idx_t k) {
		return k < ts.size() && ts[k].offset < sql.size() && ts[k].length > 0 &&
		       (StringUtil::CharacterIsAlphaNumeric(sql[ts[k].offset]) || sql[ts[k].offset] == '_');
	};
	auto word_end = [&](idx_t k) {
		auto end = ts[k].offset;
		while (end < sql.size() && (StringUtil::CharacterIsAlphaNumeric(sql[end]) || sql[end] == '_')) {
			end++;
		}
		return end;
	};
	for (idx_t i = 0; i + 2 < ts.size(); i++) {
		// (`$` is a character of DuckDB's identifiers: a$ {)
		auto dollar = ts[i].offset;
		if (OpAt(ts, i, "$")) {
			if (i > 0 && part(i - 1) && word_end(i - 1) == dollar) {
				i--;
			}
		} else if (part(i) && word_end(i) < sql.size() && sql[word_end(i)] == '$') {
			dollar = word_end(i);
		} else {
			continue;
		}
		idx_t open = OpAt(ts, i + 1, "$") ? i + 2 : i + 1;
		if (dollar + 1 >= sql.size() || sql[dollar] != '$' || sql[dollar + 1] != '{' || !OpAt(ts, open, "{")) {
			i = open - 1;
			continue;
		}
		idx_t close = open + 1;
		while (close < ts.size() && !OpAt(ts, close, "}") && !OpAt(ts, close, "{") && !OpAt(ts, close, ";")) {
			close++;
		}
		if (close >= ts.size() || !OpAt(ts, close, "}") || close == open + 1) {
			i = open - 1;
			continue;
		}
		pending_variables.emplace_back(dollar, ts[close].offset + 1 - dollar);
		// the rest of the word, with the references in it
		auto end = ts[close].offset + 1;
		while (end < sql.size()) {
			auto next = end;
			if (sql[next] == '.' && next + 1 < sql.size() && StringUtil::CharacterIsDigit(sql[next + 1])) {
				next++; // ${name}.5
			}
			while (next < sql.size() && (StringUtil::CharacterIsAlphaNumeric(sql[next]) || sql[next] == '_')) {
				next++;
			}
			if (next + 1 < sql.size() && sql[next] == '$' && sql[next + 1] == '{') {
				auto brace = sql.find('}', next);
				if (brace != string::npos && brace > next + 2) {
					pending_variables.emplace_back(next, brace + 1 - next);
					next = brace + 1;
				}
			}
			if (next == end) {
				break;
			}
			end = next;
		}
		while (close + 1 < ts.size() && ts[close + 1].offset < end) {
			close++;
		}
		auto length = end - ts[i].offset;
		// in IDENTIFIER(...), which takes a constant string expression, a string; elsewhere a name
		bool in_identifier = false;
		for (idx_t depth = 0, k = i; k-- > 0;) {
			if (OpAt(ts, k, ")")) {
				depth++;
			} else if (OpAt(ts, k, "(")) {
				if (depth == 0) {
					in_identifier = k > 0 && WordAt(ts, k - 1, "IDENTIFIER");
					break;
				}
				depth--;
			}
		}
		auto placeholder = in_identifier ? MatcherToken("'__spark_variable'", ts[i].offset, TokenType::STRING_LITERAL)
		                                 : MatcherToken("__spark_variable", ts[i].offset, TokenType::IDENTIFIER);
		placeholder.length = length;
		Tokens replacement {placeholder};
		Replace(ts, i, close + 1, std::move(replacement));
	}
	std::sort(pending_variables.begin(), pending_variables.end());
}

//! "t"."a", t."a", "t".*: a double-quoted text in a qualified name is part of it to Spark's grammar only under
//! spark.sql.ansi.doubleQuotedIdentifiers (with ANSI mode), otherwise a string where a name must be: a syntax error.
//! The tokenizer cannot read the setting, and DuckDB's grammar takes no string there, so the statement would not parse
//! and never reach ReparseWithLexSettings: the part becomes a quoted identifier, marked pending, and the statement's
//! post-step parses it again with the setting or raises the syntax error (both dialects)
void QuotedNameChains(Tokens &ts) {
	if (!current_sql) {
		return;
	}
	auto &sql = *current_sql;
	for (idx_t i = 0; i < ts.size(); i++) {
		auto &token = ts[i];
		if (token.type != TokenType::STRING_LITERAL || token.length < 2 || token.offset + token.length > sql.size() ||
		    sql[token.offset] != '"') {
			continue;
		}
		// after a '.' (t."a", "t"."a"), or before '.' and a double-quoted part or '*' ("t"."a", "t".*): a parse error
		// to Spark when it is a string. "t".a stays a string: Spark dereferences it (an analysis error).
		auto quoted_at = [&](idx_t k) {
			return k < ts.size() && ts[k].type == TokenType::STRING_LITERAL && ts[k].offset < sql.size() &&
			       sql[ts[k].offset] == '"';
		};
		bool after_dot = i > 0 && OpAt(ts, i - 1, ".");
		bool before_part = OpAt(ts, i + 1, ".") && (quoted_at(i + 2) || OpAt(ts, i + 2, "*"));
		if (!after_dot && !before_part) {
			continue;
		}
		// (not the names DuckDB and its clients generate: "__duckdb_source_...", the Python relation API's
		// "unnamed_relation_..." and "arrow_object_...")
		if (sql.compare(token.offset + 1, 9, "__duckdb_") == 0 || sql.compare(token.offset + 1, 8, "__spark_") == 0 ||
		    sql.compare(token.offset + 1, 17, "unnamed_relation_") == 0 ||
		    sql.compare(token.offset + 1, 13, "arrow_object_") == 0) {
			continue;
		}
		pending_quoted_names.emplace_back(token.offset, sql.substr(token.offset, token.length));
		// (the text as written: a "" inside is the escaped quote of both Spark's quoted identifier and DuckDB's)
		auto length = token.length;
		ts[i] = MatcherToken(sql.substr(token.offset, length), token.offset, TokenType::IDENTIFIER);
		ts[i].length = length;
	}
}

//! A replacement of ts[start, end) that StrictSparkSyntax applies after its scan, all in one pass: replacing each in
//! place would move every token after it, quadratic in a statement of many (`FROM range(TABLE(t)), range(...), ...`)
struct DeferredTokenEdit {
	idx_t start;
	idx_t end;
	Tokens tokens;
};

//! Apply `edits` (ascending and not overlapping: StrictTableArgument drops the edits a new one encloses) in one pass
static void ApplyDeferredTokenEdits(Tokens &ts, vector<DeferredTokenEdit> &edits) {
	if (edits.empty()) {
		return;
	}
	Tokens result;
	result.reserve(ts.size());
	idx_t k = 0;
	for (auto &edit : edits) {
		for (; k < edit.start; k++) {
			result.push_back(std::move(ts[k]));
		}
		for (auto &token : edit.tokens) {
			result.push_back(std::move(token));
		}
		k = edit.end;
	}
	for (; k < ts.size(); k++) {
		result.push_back(std::move(ts[k]));
	}
	ts = std::move(result);
	edits.clear();
}

//! Whether the call whose '(' is `open` is an item of a FROM clause. `comma_from` caches, per ',' already looked at,
//! whether the item after it is one (the walk back stops at such a comma: linear in a list of many)
static bool IsFromItemCall(const Tokens &ts, idx_t open, unordered_map<idx_t, bool> &comma_from) {
	if (open < 2) {
		return false;
	}
	bool from_item = WordAt(ts, open - 2, "FROM") || WordAt(ts, open - 2, "JOIN") || WordAt(ts, open - 2, "LATERAL");
	if (OpAt(ts, open - 2, "(")) {
		// FROM (range(2)) r
		idx_t before = open - 2;
		while (before > 0 && OpAt(ts, before, "(")) {
			before--;
		}
		from_item = WordAt(ts, before, "FROM") || WordAt(ts, before, "JOIN");
	}
	if (!from_item && OpAt(ts, open - 2, ",")) {
		// `FROM a, range(...)`: the nearest clause word before it at the same parenthesis depth is FROM
		int64_t depth = 0;
		for (idx_t m = open - 2; m-- > 0;) {
			if (depth == 0 && OpAt(ts, m, ",")) {
				auto cached = comma_from.find(m);
				if (cached != comma_from.end()) {
					from_item = cached->second;
					break;
				}
			}
			if (OpAt(ts, m, ")")) {
				depth++;
			} else if (OpAt(ts, m, "(")) {
				if (--depth < 0) {
					break;
				}
			} else if (depth == 0 && IsWord(ts[m])) {
				if (WordAt(ts, m, "FROM") || WordAt(ts, m, "JOIN")) {
					from_item = true;
					break;
				}
				if (WordAt(ts, m, "SELECT") || WordAt(ts, m, "WHERE") || WordAt(ts, m, "GROUP") || WordAt(ts, m, "BY") ||
				    WordAt(ts, m, "ORDER") || WordAt(ts, m, "HAVING") || WordAt(ts, m, "VALUES") || WordAt(ts, m, "ON")) {
					break;
				}
			}
		}
		comma_from[open - 2] = from_item;
	}
	return from_item;
}

//! The range(...) calls of FROM clauses in one pass (RewriteQueryClauses takes those left, one at a time)
void RewriteRangeCalls(Tokens &ts) {
	unordered_map<idx_t, bool> comma_from;
	vector<DeferredTokenEdit> edits;
	for (idx_t i = 1; i + 1 < ts.size(); i++) {
		if (IsWord(ts[i], "range") && OpAt(ts, i + 1, "(") && IsFromItemCall(ts, i + 1, comma_from)) {
			auto name = RangeFunctionName(ts, i);
			if (!name.empty()) {
				edits.push_back({i, i + 1, std::move(name)});
			}
		}
	}
	ApplyDeferredTokenEdits(ts, edits);
}

//! spark_strict: TABLE t / TABLE(t) as an argument of a table-valued function in FROM (`range(TABLE(t))`,
//! `explode(collection => TABLE(v))`). Spark 3.5 passes the relation's rows as a struct, which range and the
//! generators reject once the relation resolves (Spark expert, live 3.5.10): range's UNEXPECTED_INPUT_TYPE, a
//! generator's DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE; a relation no catalog has is TABLE_OR_VIEW_NOT_FOUND first.
//! The call becomes spark_table_command_error(relation, message), which resolves the relation and raises: an edit in
//! `edits`, applied after the scan (ts is unchanged here). `end` is the index of the call's ')'. Not for TABLE(query)
//! (no relation to resolve) of these. Another function is UNRESOLVABLE_TABLE_VALUED_FUNCTION.
template <class ENCLOSING>
static bool StrictTableArgument(const Tokens &ts, idx_t i, ENCLOSING &enclosing, idx_t &end,
                                vector<DeferredTokenEdit> &edits, unordered_map<idx_t, bool> &comma_from) {
	auto open = enclosing(i);
	if (open == DConstants::INVALID_INDEX || open < 2 || !IsNameToken(ts[open - 1])) {
		return false;
	}
	if (!IsFromItemCall(ts, open, comma_from)) {
		return false;
	}
	auto function = StringUtil::Lower(LiteralText(ts[open - 1]));
	static const unordered_set<string> GENERATORS {"explode", "explode_outer", "posexplode", "posexplode_outer",
	                                               "inline",  "inline_outer",  "stack",      "json_tuple"};
	bool range = function == "range";
	if (!range && !GENERATORS.count(function)) {
		if (OpAt(ts, open - 2, ".")) {
			return false;
		}
		throw BinderException("[UNRESOLVABLE_TABLE_VALUED_FUNCTION] Could not resolve `%s` to a table-valued function. "
		                      "Please make sure that `%s` is defined as a table-valued function and that all required "
		                      "parameters are provided correctly.",
		                      function, function);
	}
	// the relation: TABLE name or TABLE(name) (RelationName: quoted parts, spark_catalog dropped)
	idx_t k = i + 1;
	bool parenthesized = OpAt(ts, k, "(");
	if (parenthesized) {
		k++;
	}
	if (WordAt(ts, k, "SELECT") || WordAt(ts, k, "WITH") || WordAt(ts, k, "VALUES") || WordAt(ts, k, "FROM")) {
		return false; // TABLE(query)
	}
	auto relation = RelationName(ts, k);
	if (relation.empty() || OpAt(ts, k, ".") || (parenthesized && !OpAt(ts, k, ")"))) {
		return false;
	}
	if (!parenthesized) {
		throw ParserException("[INVALID_SQL_SYNTAX.INVALID_TABLE_FUNCTION_IDENTIFIER_ARGUMENT_MISSING_PARENTHESES] Invalid "
		                      "SQL syntax: Syntax error: call to table-valued function is invalid because parentheses are "
		                      "missing around the provided TABLE argument `%s`; please surround this with parentheses and "
		                      "try again.",
		                      relation);
	}
	if (!OpAt(ts, open, "(")) {
		return false;
	}
	auto close = SkipParens(ts, open);
	auto message = range ? "[UNEXPECTED_INPUT_TYPE] Parameter 2 of function `range` requires the \"BIGINT\" type, "
	                       "however the table argument {table} has the type \"STRUCT\"."
	                     : "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"" + function +
	                           "\" due to data type mismatch: the table argument {table} has the type \"STRUCT\".";
	auto offset = ts[open - 1].offset;
	Tokens call = Lex("system . spark . spark_table_command_error (", offset);
	MatcherToken name(DuckStringLiteral(relation), offset, TokenType::STRING_LITERAL);
	call.push_back(std::move(name));
	call.emplace_back(",", offset, TokenType::OPERATOR);
	MatcherToken text(DuckStringLiteral(message), offset, TokenType::STRING_LITERAL);
	call.push_back(std::move(text));
	call.emplace_back(")", offset, TokenType::OPERATOR);
	for (auto &token : call) {
		token.length = 0; // (no text of the statement: error positions point at the call's start)
	}
	// (a call that encloses earlier ones, `explode((SELECT * FROM range(TABLE(t))), TABLE(u))`, replaces them too: the
	// scan resumes after each call, so a later one either encloses earlier ones or follows them)
	while (!edits.empty() && edits.back().start >= open - 1) {
		edits.pop_back();
	}
	edits.push_back(DeferredTokenEdit {open - 1, close, std::move(call)});
	end = close - 1;
	return true;
}

void StrictSparkSyntax(Tokens &ts) {
	auto syntax_error = [&](idx_t i) {
		auto text = i < ts.size() && !IsEnd(ts[i]) ? ts[i].text : string();
		if (i < ts.size() && ts[i].type == TokenType::STRING_LITERAL && current_sql && ts[i].offset < current_sql->size() &&
		    ts[i].length > 0 && ts[i].offset + ts[i].length <= current_sql->size()) {
			text = current_sql->substr(ts[i].offset, ts[i].length);
		}
		if (text.empty()) {
			throw ParserException("[PARSE_SYNTAX_ERROR] Syntax error at or near end of input.");
		}
		throw ParserException(QueryLocation(ts[i].offset, text.size()), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.",
		                      text);
	};
	unordered_map<idx_t, bool> table_comma_from;
	for (idx_t i = 1; i + 1 < ts.size(); i++) {
		// table(t) in an expression is a call of a function `table` (TABLE is no reserved word in Spark); a table-valued
		// function's argument (FROM f(TABLE(t))) is not
		if (IsWord(ts[i], "TABLE") && OpAt(ts, i + 1, "(") &&
		    (WordAt(ts, i - 1, "SELECT") || WordAt(ts, i - 1, "WHERE") || ts[i - 1].type == TokenType::OPERATOR) &&
		    !OpAt(ts, i - 1, ";") && !OpAt(ts, i - 1, ".")) {
			idx_t open = i;
			for (idx_t depth = 0; open > 0; open--) {
				if (OpAt(ts, open - 1, ")")) {
					depth++;
				} else if (OpAt(ts, open - 1, "(") && depth-- == 0) {
					break;
				}
			}
			if (open >= 3 && (IsFromItemCall(ts, open - 1, table_comma_from) || WordAt(ts, open - 3, "VIEW"))) {
				continue;
			}
			throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
			                      "[UNRESOLVED_ROUTINE] Cannot resolve function `TABLE` on search path "
			                      "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`].");
		}
	}
	// (a statement DuckDB's relation API generated has no double-quoted texts left: GeneratedQuotedIdentifiers)
	auto double_quoted = [&](idx_t i) {
		// (not the names in statements DuckDB and its clients generate: "__duckdb_source_...", the Python relation
		// API's "unnamed_relation_..." and "arrow_object_...", which a replacement scan resolves)
		return ts[i].type == TokenType::STRING_LITERAL && current_sql && ts[i].offset < current_sql->size() &&
		       (*current_sql)[ts[i].offset] == '"' &&
		       current_sql->compare(ts[i].offset + 1, 9, "__duckdb_") != 0 &&
		       current_sql->compare(ts[i].offset + 1, 8, "__spark_") != 0 &&
		       current_sql->compare(ts[i].offset + 1, 17, "unnamed_relation_") != 0 &&
		       current_sql->compare(ts[i].offset + 1, 13, "arrow_object_") != 0;
	};
	if (ts.empty() || WordAt(ts, 0, "SET") || WordAt(ts, 0, "RESET")) {
		return; // (Spark reads their values as text)
	}
	bool create_function = false;
	for (idx_t k = 1; WordAt(ts, 0, "CREATE") && k < ts.size() && k < 6; k++) {
		create_function = create_function || WordAt(ts, k, "FUNCTION");
	}
	// the '(' that encloses each token (DConstants::INVALID_INDEX at the top level), built when a rule first needs it
	vector<idx_t> enclosing_table;
	auto enclosing = [&](idx_t token) {
		if (enclosing_table.empty()) {
			enclosing_table.resize(ts.size(), DConstants::INVALID_INDEX);
			vector<idx_t> open;
			for (idx_t k = 0; k < ts.size(); k++) {
				enclosing_table[k] = open.empty() ? DConstants::INVALID_INDEX : open.back();
				if (OpAt(ts, k, "(")) {
					open.push_back(k);
				} else if (OpAt(ts, k, ")") && !open.empty()) {
					open.pop_back();
				}
			}
		}
		return enclosing_table[token];
	};
	// a token inside the parentheses of a call (f(...), EXTRACT(... FROM ...)), not of a clause
	auto in_call = [&](idx_t k) {
		auto open = enclosing(k);
		return open != DConstants::INVALID_INDEX && open > 0 && IsWord(ts[open - 1]) &&
		       !WordAt(ts, open - 1, "AS") && !WordAt(ts, open - 1, "IN") && !WordAt(ts, open - 1, "EXISTS");
	};
	auto parse_number = [&](idx_t k, double &value) {
		if (k >= ts.size() || ts[k].type != TokenType::NUMBER_LITERAL) {
			return false;
		}
		char *end = nullptr;
		value = strtod(ts[k].text.c_str(), &end);
		return end && *end == '\0' && !ts[k].text.empty() && ts[k].text != ".";
	};
	// SHOW TABLE EXTENDED [IN db]: LIKE is required
	if (WordAt(ts, 0, "SHOW") && WordAt(ts, 1, "TABLE") && WordAt(ts, 2, "EXTENDED")) {
		idx_t k = 3;
		if (WordAt(ts, k, "IN") || WordAt(ts, k, "FROM")) {
			k += 2;
		}
		if (k >= ts.size() || IsEnd(ts[k])) {
			syntax_error(k);
		}
	}
	static const char *UNITS[] = {"YEAR",    "YEARS",   "MONTH",       "MONTHS",       "WEEK",        "WEEKS",
	                              "DAY",     "DAYS",    "HOUR",        "HOURS",        "MINUTE",      "MINUTES",
	                              "SECOND",  "SECONDS", "MILLISECOND", "MILLISECONDS", "MICROSECOND", "MICROSECONDS"};
	auto unit_at = [&](idx_t k) {
		for (auto unit : UNITS) {
			if (WordAt(ts, k, unit)) {
				return true;
			}
		}
		return false;
	};
	//! a word after which an expression starts (not an operand)
	auto expression_start = [&](idx_t k) {
		static const char *WORDS[] = {"SELECT", "WHERE", "AND",  "OR",     "NOT",   "WHEN",     "THEN", "ELSE",
		                              "HAVING", "ON",    "IN",   "IS",     "BY",    "VALUES",   "CASE", "ARRAY",
		                              "RETURN", "DISTINCT", "ALL", "LIKE", "ILIKE", "RLIKE",    "AS",   "BETWEEN",
		                              "QUALIFY", "LIMIT", "OFFSET", "EXISTS", "ESCAPE"};
		for (auto word : WORDS) {
			if (WordAt(ts, k, word)) {
				return true;
			}
		}
		return false;
	};
	// (no typed literal in commands, whose patterns and names precede strings: SHOW TABLES IN db 'pattern')
	// the names each WINDOW clause defines, raw (Spark compares the names' text), built when OVER first needs them;
	// `opaque` when a WINDOW clause is not a list of `name AS ...` (WINDOW IDENTIFIER('w') AS ...: a syntax error)
	WindowNames window_names;
	// the table-argument calls to replace, applied after the scan (StrictTableArgument)
	vector<DeferredTokenEdit> deferred_edits;
	unordered_map<idx_t, bool> comma_from;
	bool command = WordAt(ts, 0, "SHOW") || WordAt(ts, 0, "DESC") || WordAt(ts, 0, "DESCRIBE") || WordAt(ts, 0, "USE") ||
	               WordAt(ts, 0, "ADD") || WordAt(ts, 0, "LIST");
	for (idx_t i = 0; i < ts.size(); i++) {
		// the rules below start at a word with one of these letters, a string or an operator: other tokens (numbers,
		// most words) skip them all
		auto type = ts[i].type;
		char letter = 0;
		if (type == TokenType::KEYWORD || type == TokenType::IDENTIFIER) {
			letter = ts[i].text.empty() ? 0 : char(toupper((unsigned char)ts[i].text[0]));
			bool before_string = i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL;
			// WINDOW / OVER / LATERAL: their own rules below (no other rule starts at them)
			auto size = ts[i].text.size();
			bool window_word = letter == 'W' && size == 6 && IsWord(ts[i], "WINDOW");
			bool over_word = letter == 'O' && size == 4 && IsWord(ts[i], "OVER");
			bool lateral_word = letter == 'L' && size == 7 && IsWord(ts[i], "LATERAL");
			if (window_word || over_word || lateral_word) {
				StrictWindowAndLateral(ts, i, window_word, over_word, enclosing, window_names);
				continue;
			}
			if (letter == 'T' && size == 5 && IsWord(ts[i], "TABLE") && i > 0 &&
			    (OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ",") || OpAt(ts, i - 1, "=>"))) {
				idx_t end;
				if (StrictTableArgument(ts, i, enclosing, end, deferred_edits, comma_from)) {
					// (the call is replaced after the scan: its arguments are not looked at)
					i = end;
					continue;
				}
			}
			if (!before_string && (letter == 0 || !strchr("GRCTIPFJ`", letter))) {
				continue;
			}
			// `IDENTIFIER`('abs')(c1): backquoted, IDENTIFIER is an ordinary function name and Spark reports it
			// unresolved whatever follows its call (Spark expert, live 3.5.10): the second argument list goes
			if (letter == '`' && StringUtil::CIEquals(ts[i].text, "`IDENTIFIER`") && OpAt(ts, i + 1, "(")) {
				auto close = SkipParens(ts, i + 1);
				if (OpAt(ts, close, "(")) {
					// (the deferred edits, all before i, first: positions after them move)
					idx_t shift_from = ts.size();
					ApplyDeferredTokenEdits(ts, deferred_edits);
					i += ts.size() - shift_from;
					close += ts.size() - shift_from;
					comma_from.clear();
					Erase(ts, close, SkipParens(ts, close));
					enclosing_table.clear();
				}
				continue;
			}
		} else if (type != TokenType::STRING_LITERAL && type != TokenType::OPERATOR) {
			continue;
		}
		// :name, Spark's named parameter marker, where an operand starts (not after a name, a literal or a closing
		// bracket: STRUCT<a: INT>): DuckDB's $name, so that a statement run without its value raises
		// UNBOUND_SQL_PARAMETER (SparkErrorClassState::QueryEnd) instead of a syntax error
		// (a word before it only if it starts an expression and is not a struct field name: STRUCT<values:INT>)
		if (type == TokenType::OPERATOR && ts[i].text == ":" && i > 0 && i + 1 < ts.size() && !command &&
		    (ts[i + 1].type == TokenType::IDENTIFIER || ts[i + 1].type == TokenType::KEYWORD) &&
		    ts[i + 1].offset == ts[i].offset + 1 && ts[i - 1].type != TokenType::IDENTIFIER &&
		    (ts[i - 1].type != TokenType::KEYWORD ||
		     (expression_start(i - 1) && !(i >= 2 && (OpAt(ts, i - 2, "<") || OpAt(ts, i - 2, ","))))) &&
		    ts[i - 1].type != TokenType::NUMBER_LITERAL && ts[i - 1].type != TokenType::STRING_LITERAL &&
		    !OpAt(ts, i - 1, ")") && !OpAt(ts, i - 1, "]")) {
			// DuckDB's $name is the operator '$' and the name (ColLabelParameter): only the ':' changes
			auto length = ts[i].length;
			ts[i] = MatcherToken("$", ts[i].offset, TokenType::OPERATOR);
			ts[i].length = length;
			continue;
		}
		// a double-quoted string (spark.sql.ansi.doubleQuotedIdentifiers off) where Spark wants a name
		if (double_quoted(i) && i > 0) {
			// (not a relation name after FROM / JOIN / INTO / TABLE: DuckDB's clients generate `FROM "name"` statements,
			// a replacement scan's name, that pass through the dialect)
			bool name = WordAt(ts, i - 1, "WITH") || (WordAt(ts, i - 1, "AS") && !create_function);
			// a column alias list: AS x("a", ...)
			if (!name && (OpAt(ts, i - 1, "(") || OpAt(ts, i - 1, ","))) {
				auto k = enclosing(i);
				if (k != DConstants::INVALID_INDEX && k >= 2 &&
				    (IsWord(ts[k - 1]) || ts[k - 1].type == TokenType::IDENTIFIER)) {
					// (or (...) x("a", ...))
					name = WordAt(ts, k - 2, "AS") || (OpAt(ts, k - 2, ")") && EndsOperand(ts, k - 1) &&
					                                   (OpAt(ts, i + 1, ",") || OpAt(ts, i + 1, ")")));
				}
			}
			// a function name: "f"(...)
			// a function name, "f"(...) or "db".f(...): a quoted name for the first parse, so that the statement parses
			// and its post-step decides (DuckDB's grammar takes no string there)
			bool function = (OpAt(ts, i + 1, "(") || (OpAt(ts, i + 1, ".") && i + 3 < ts.size() && IsWord(ts[i + 2]) &&
			                                           OpAt(ts, i + 3, "("))) &&
			                !OpAt(ts, i - 1, ")") && ts[i - 1].type != TokenType::STRING_LITERAL;
			if ((name || function) && ts[i].length > 0 && ts[i].offset + ts[i].length <= current_sql->size()) {
				// raised by the statement's post-step unless spark.sql.ansi.doubleQuotedIdentifiers makes it a name
				pending_quoted_names.emplace_back(ts[i].offset, current_sql->substr(ts[i].offset, ts[i].length));
				if (function) {
					auto value = current_sql->substr(ts[i].offset + 1, ts[i].length - 2);
					auto length = ts[i].length;
					ts[i] = MatcherToken("\"" + StringUtil::Replace(value, "\"", "\"\"") + "\"", ts[i].offset,
					                     TokenType::IDENTIFIER);
					ts[i].length = length;
				}
			}
		}
		// PARTITION BY a, ORDER BY b: after the comma ORDER is a column, BY the stray token
		if (OpAt(ts, i, ",") && (WordAt(ts, i + 1, "ORDER") || WordAt(ts, i + 1, "SORT")) && WordAt(ts, i + 2, "BY")) {
			syntax_error(i + 2);
		}
		// GROUP BY WITH ROLLUP: WITH is read as a grouping expression
		if (WordAt(ts, i, "GROUP") && WordAt(ts, i + 1, "BY") && WordAt(ts, i + 2, "WITH") &&
		    (WordAt(ts, i + 3, "ROLLUP") || WordAt(ts, i + 3, "CUBE"))) {
			syntax_error(i + 3);
		}
		// ROLLUP / CUBE with an empty grouping set
		if ((WordAt(ts, i, "ROLLUP") || WordAt(ts, i, "CUBE")) && OpAt(ts, i + 1, "(") && !(i > 0 && OpAt(ts, i - 1, "."))) {
			auto end = SkipParens(ts, i + 1);
			for (idx_t k = i + 2; k + 1 < end; k++) {
				if (OpAt(ts, k, "(") && OpAt(ts, k + 1, ")") && (OpAt(ts, k - 1, "(") || OpAt(ts, k - 1, ","))) {
					throw ParserException("[_LEGACY_ERROR_TEMP_0051] Empty set in %s grouping sets is not supported.",
					                      StringUtil::Upper(ts[i].text));
				}
				if (OpAt(ts, k, "(") && k > i + 2) {
					k = SkipParens(ts, k) - 1;
				}
			}
		}
		// TABLESAMPLE (...): Spark's forms and the fraction's range (AstBuilder.withSample)
		if (WordAt(ts, i, "TABLESAMPLE") && OpAt(ts, i + 1, "(")) {
			auto end = SkipParens(ts, i + 1);
			idx_t k = i + 2;
			double numerator, denominator;
			if (WordAt(ts, k, "BUCKET") && WordAt(ts, k + 2, "OUT") && WordAt(ts, k + 3, "OF") && k + 4 < ts.size()) {
				if (WordAt(ts, k + 5, "ON")) {
					bool function = OpAt(ts, k + 7, "(");
					throw ParserException("[_LEGACY_ERROR_TEMP_0015] TABLESAMPLE(BUCKET x OUT OF y ON %s) is not supported.",
					                      function ? "function" : "colname");
				}
				if (parse_number(k + 1, numerator) && parse_number(k + 4, denominator)) {
					double fraction = numerator / denominator;
					if (!(fraction >= -1e-6 && fraction <= 1 + 1e-6)) {
						throw ParserException("[_LEGACY_ERROR_TEMP_0064] Sampling fraction (%s) must be on interval [0, 1].",
						                      SparkJavaDoubleString(fraction, false));
					}
				}
			} else {
				bool negative = OpAt(ts, k, "-");
				idx_t number = negative || OpAt(ts, k, "+") ? k + 1 : k;
				double percent;
				if (parse_number(number, percent)) {
					if (WordAt(ts, number + 1, "PERCENT") && number + 2 + 1 == end) {
						double fraction = (negative ? -1 : 1) * percent / 100.0;
						if (!(fraction >= -1e-6 && fraction <= 1 + 1e-6)) {
							throw ParserException("[_LEGACY_ERROR_TEMP_0064] Sampling fraction (%s) must be on interval "
							                      "[0, 1].",
							                      SparkJavaDoubleString(fraction, false));
						}
					}
				}
				// a byte length: 100M (digits and one of bBkKmMgG, one token, which the lexer quotes as a name)
				auto text = k < ts.size() ? ts[k].text : string();
				if (text.size() >= 2 && text.front() == '"' && text.back() == '"') {
					text = text.substr(1, text.size() - 2);
				}
				if (k + 2 == end && text.size() > 1 && string("bBkKmMgG").find(text.back()) != string::npos &&
				    text.find_first_not_of("0123456789") == text.size() - 1) {
					throw ParserException("[_LEGACY_ERROR_TEMP_0015] TABLESAMPLE(byteLengthLiteral) is not supported.");
				}
			}
		}
		// an INTERVAL literal of several units with a from-to unit among them
		if (WordAt(ts, i, "INTERVAL")) {
			idx_t k = i + 1, parts = 0;
			bool from_to = false;
			while (k < ts.size()) {
				idx_t value = OpAt(ts, k, "-") || OpAt(ts, k, "+") ? k + 1 : k;
				if (value >= ts.size() ||
				    (ts[value].type != TokenType::NUMBER_LITERAL && ts[value].type != TokenType::STRING_LITERAL) ||
				    !unit_at(value + 1)) {
					break;
				}
				k = value + 2;
				parts++;
				if (WordAt(ts, k, "TO") && unit_at(k + 1)) {
					from_to = true;
					k += 2;
				}
			}
			if (from_to && parts > 1) {
				throw ParserException("[_LEGACY_ERROR_TEMP_0024] Can only have a single from-to unit in the interval "
				                      "literal syntax.");
			}
		}
		// a window frame bound must be a literal when the statement is parsed (visitFrameBound)
		if ((WordAt(ts, i, "PRECEDING") || WordAt(ts, i, "FOLLOWING")) && i > 0 &&
		    (WordAt(ts, i + 1, "AND") || OpAt(ts, i + 1, ")"))) {
			// the bound's tokens back to BETWEEN / AND / ROWS / RANGE (none: not a frame; a ',' or a '(' first: no
			// bound), a CAST(...) of a literal is one
			idx_t stop = DConstants::INVALID_INDEX;
			for (idx_t k = i; k-- > 0;) {
				if (WordAt(ts, k, "BETWEEN") || WordAt(ts, k, "AND") || WordAt(ts, k, "ROWS") || WordAt(ts, k, "RANGE")) {
					stop = k;
					break;
				}
				if (OpAt(ts, k, ",") || (OpAt(ts, k, "(") && !(k > 0 && WordAt(ts, k - 1, "CAST")))) {
					break;
				}
			}
			for (idx_t k = stop == DConstants::INVALID_INDEX ? i : stop + 1; k < i; k++) {
				if (WordAt(ts, k, "CAST") && OpAt(ts, k + 1, "(")) {
					k = SkipParens(ts, k + 1) - 1;
					continue;
				}
				// (a number's suffix, 1L / 2.5BD, is a separate word right after it)
				bool suffix = k > 0 && ts[k - 1].type == TokenType::NUMBER_LITERAL &&
				              ts[k - 1].offset + ts[k - 1].text.size() == ts[k].offset && ts[k].text.size() <= 2;
				if (IsWord(ts[k]) && !suffix && !WordAt(ts, k, "UNBOUNDED") && !WordAt(ts, k, "INTERVAL") &&
				    !WordAt(ts, k, "TO") && !WordAt(ts, k, "TRUE") && !WordAt(ts, k, "FALSE") && !WordAt(ts, k, "NULL") &&
				    !unit_at(k)) {
					throw ParserException("[_LEGACY_ERROR_TEMP_0064] Frame bound value must be a literal.");
				}
			}
		}
		// position(...) that is not position(a IN b) is the function locate: no arguments, a lambda argument
		if (WordAt(ts, i, "POSITION") && OpAt(ts, i + 1, "(") && !(i > 0 && OpAt(ts, i - 1, "."))) {
			auto end = SkipParens(ts, i + 1);
			if (OpAt(ts, i + 2, ")")) {
				throw ParserException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `position` requires [2, 3] parameters but "
				                      "the actual number is 0. Please, refer to "
				                      "'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.");
			}
			for (idx_t k = i + 2; k + 1 < end; k++) {
				if (OpAt(ts, k, "(")) {
					k = SkipParens(ts, k) - 1;
				} else if (OpAt(ts, k, "->")) {
					throw ParserException("[INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION] Invalid lambda function "
					                      "call. A lambda function should only be used in a higher order function. However, "
					                      "its class is org.apache.spark.sql.catalyst.expressions.StringLocate, which is not a "
					                      "higher order function.");
				}
			}
		}
		// `test-table` in FROM: an identifier with a '-' in it (errorCapturingIdentifier)
		if ((WordAt(ts, i, "FROM") || WordAt(ts, i, "JOIN")) && !in_call(i) && i + 3 < ts.size() && IsWord(ts[i + 1]) &&
		    OpAt(ts, i + 2, "-") && IsWord(ts[i + 3]) && ts[i + 1].offset + ts[i + 1].text.size() == ts[i + 2].offset &&
		    ts[i + 2].offset + 1 == ts[i + 3].offset) {
			auto name = ts[i + 1].text + "-" + ts[i + 3].text;
			throw ParserException("[INVALID_IDENTIFIER] The identifier %s is invalid. Please, consider quoting it with "
			                      "back-quotes as `%s`.",
			                      name, name);
		}
		// `[`: Spark has no array literal (a subscript follows an operand)
		if (OpAt(ts, i, "[") && !(i > 0 && WordAt(ts, i - 1, "ARRAY") && IsArrayElement(ts, i - 1)) &&
		    !(i > 0 && (OpAt(ts, i - 1, ")") || OpAt(ts, i - 1, "]") ||
		                                    ts[i - 1].type == TokenType::STRING_LITERAL ||
		                                    (ts[i - 1].type == TokenType::IDENTIFIER && !expression_start(i - 1)) ||
		                                    (ts[i - 1].type == TokenType::KEYWORD && !expression_start(i - 1))))) {
			syntax_error(i);
		}
		// <name> '<text>' where an expression starts: a typed literal of a type Spark has none of
		// (visitTypeConstructor); DATE / TIMESTAMP / INTERVAL / X'..' are literals, a property list is not an
		// expression
		bool before_string = !command && i > 0 && i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL &&
		                     IsWord(ts[i]);
		bool type_word = false;
		if (before_string && ts[i].type != TokenType::IDENTIFIER) {
			static const char *TYPE_WORDS[] = {"INT",     "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "STRING",
			                                   "BINARY",  "BOOLEAN", "DOUBLE", "FLOAT",    "DECIMAL", "VARCHAR",
			                                   "CHAR",    "REAL",    "LONG",   "SHORT",    "BYTE",    "NUMERIC",
			                                   "DEC",     "TIMESTAMP_LTZ"};
			for (auto word : TYPE_WORDS) {
				type_word = type_word || WordAt(ts, i, word);
			}
		}
		if (before_string && (ts[i].type == TokenType::IDENTIFIER || type_word) &&
		    ((ts[i - 1].type == TokenType::OPERATOR && !OpAt(ts, i - 1, ")") && !OpAt(ts, i - 1, "]") &&
		      !OpAt(ts, i - 1, ".")) ||
		     (expression_start(i - 1) && !WordAt(ts, i - 1, "BY") && !WordAt(ts, i - 1, "AS")))) {
			static const char *SUPPORTED[] = {"DATE", "TIMESTAMP", "TIMESTAMP_LTZ", "TIMESTAMP_NTZ", "INTERVAL", "X"};
			bool supported = false;
			for (auto type : SUPPORTED) {
				supported = supported || WordAt(ts, i, type);
			}
			auto k = enclosing(i);
			bool properties = k != DConstants::INVALID_INDEX && k > 0 &&
			                  (WordAt(ts, k - 1, "OPTIONS") || WordAt(ts, k - 1, "TBLPROPERTIES") ||
			                   WordAt(ts, k - 1, "DBPROPERTIES") || WordAt(ts, k - 1, "SERDEPROPERTIES") ||
			                   WordAt(ts, k - 1, "PROPERTIES"));
			if (!supported && !properties && !create_function) {
				throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
				                      "[UNSUPPORTED_TYPED_LITERAL] Literals of the type \"%s\" are not supported. Supported "
				                      "types are \"DATE\", \"TIMESTAMP_NTZ\", \"TIMESTAMP_LTZ\", \"TIMESTAMP\", "
				                      "\"INTERVAL\", \"X\".",
				                      StringUtil::Upper(ts[i].text));
			}
		}
	}
	ApplyDeferredTokenEdits(ts, deferred_edits);
}

void RejectHiveNativeCommand(const Tokens &ts) {
	struct HiveCommand {
		vector<const char *> words;
		//! the words after the table name of ALTER TABLE (index 2 on), with an optional partition spec before them
		bool after_table = false;
		bool partition_spec = false;
	};
	static const vector<HiveCommand> COMMANDS = {
	    {{"CREATE", "ROLE"}},           {{"DROP", "ROLE"}},           {{"GRANT", "ROLE"}},
	    {{"GRANT"}},                    {{"REVOKE", "ROLE"}},         {{"REVOKE"}},
	    {{"SHOW", "GRANT"}},            {{"SHOW", "ROLE", "GRANT"}},  {{"SHOW", "ROLE"}},
	    {{"SHOW", "PRINCIPALS"}},       {{"SHOW", "ROLES"}},          {{"SHOW", "CURRENT", "ROLES"}},
	    {{"EXPORT", "TABLE"}},          {{"IMPORT", "TABLE"}},        {{"SHOW", "COMPACTIONS"}},
	    {{"SHOW", "TRANSACTIONS"}},     {{"SHOW", "INDEXES"}},        {{"SHOW", "LOCKS"}},
	    {{"ALTER", "INDEX"}},
	    {{"LOCK", "TABLE"}},            {{"LOCK", "DATABASE"}},       {{"UNLOCK", "TABLE"}},
	    {{"UNLOCK", "DATABASE"}},       {{"CREATE", "TEMPORARY", "MACRO"}}, {{"DROP", "TEMPORARY", "MACRO"}},
	    {{"START", "TRANSACTION"}},     {{"COMMIT"}},                 {{"ROLLBACK"}},
	    {{"DFS"}},                      {{"SET", "ROLE"}},            {{"EXPLAIN", "LOGICAL"}},
	    {{"ALTER", "TABLE", "NOT", "CLUSTERED"}, true},
	    {{"ALTER", "TABLE", "CLUSTERED", "BY"}, true},
	    {{"ALTER", "TABLE", "NOT", "SORTED"}, true},
	    {{"ALTER", "TABLE", "SKEWED", "BY"}, true},
	    {{"ALTER", "TABLE", "NOT", "SKEWED"}, true},
	    {{"ALTER", "TABLE", "NOT", "STORED", "AS", "DIRECTORIES"}, true},
	    {{"ALTER", "TABLE", "SET", "SKEWED", "LOCATION"}, true},
	    {{"ALTER", "TABLE", "EXCHANGE", "PARTITION"}, true},
	    {{"ALTER", "TABLE", "ARCHIVE", "PARTITION"}, true},
	    {{"ALTER", "TABLE", "UNARCHIVE", "PARTITION"}, true},
	    {{"ALTER", "TABLE", "TOUCH"}, true},
	    {{"ALTER", "TABLE", "COMPACT"}, true, true},
	    {{"ALTER", "TABLE", "CONCATENATE"}, true, true},
	    {{"ALTER", "TABLE", "SET", "FILEFORMAT"}, true, true}};
	if (ts.empty() || (ts[0].type != TokenType::KEYWORD && ts[0].type != TokenType::IDENTIFIER)) {
		return;
	}
	for (auto &command : COMMANDS) {
		if (!WordAt(ts, 0, command.words[0])) {
			continue;
		}
		idx_t k = 1;
		idx_t w = 1;
		bool matched = true;
		string text = ts[0].text;
		for (; w < command.words.size(); w++) {
			if (command.after_table && w == 2) {
				idx_t table = k;
				if (RelationName(ts, table).empty()) {
					matched = false;
					break;
				}
				k = table;
				if (command.partition_spec && WordAt(ts, k, "PARTITION")) {
					k = SkipParens(ts, k + 1);
				}
			}
			if (!WordAt(ts, k, command.words[w])) {
				matched = false;
				break;
			}
			text += " " + ts[k].text;
			k++;
		}
		if (matched) {
			if (WordAt(ts, 0, "SET") || WordAt(ts, 0, "EXPLAIN")) {
				text = WordAt(ts, 0, "SET") ? "SET ROLE" : "EXPLAIN LOGICAL";
			}
			throw ParserException(QueryLocation(ts[0].offset, ts[0].text.size()),
			                      "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: %s.", text);
		}
	}
}

void RewriteScriptTransforms(Tokens &ts);

//! CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS] name AS 'class' [USING JAR | FILE | ARCHIVE 'path', ...]:
//! the function is known by its name and class; a query that calls it fails, as in a Spark whose class path does not
//! have the class
static bool CreateClassFunction(Tokens &ts, idx_t offset) {
	idx_t i = 1;
	bool replace = WordAt(ts, i, "OR") && WordAt(ts, i + 1, "REPLACE");
	i += replace ? 2 : 0;
	bool temporary = WordAt(ts, i, "TEMPORARY");
	i += temporary ? 1 : 0;
	if (!WordAt(ts, i, "FUNCTION")) {
		return false;
	}
	i++;
	bool if_not_exists = WordAt(ts, i, "IF") && WordAt(ts, i + 1, "NOT") && WordAt(ts, i + 2, "EXISTS");
	i += if_not_exists ? 3 : 0;
	vector<string> parts;
	while (i < ts.size() && (ts[i].type == TokenType::IDENTIFIER || ts[i].type == TokenType::KEYWORD)) {
		parts.push_back(LiteralText(ts[i++]));
		if (!OpAt(ts, i, ".")) {
			break;
		}
		i++;
	}
	if (parts.empty() || !WordAt(ts, i, "AS") || i + 1 >= ts.size() || ts[i + 1].type != TokenType::STRING_LITERAL) {
		return false;
	}
	auto class_name = LiteralText(ts[i + 1]);
	i += 2;
	if (WordAt(ts, i, "USING")) {
		do {
			i++;
			auto type = i < ts.size() ? StringUtil::Lower(LiteralText(ts[i])) : string();
			if (i + 1 >= ts.size() || !IsWord(ts[i]) || ts[i + 1].type != TokenType::STRING_LITERAL) {
				return false;
			}
			if (type != "jar" && type != "file" && type != "archive") {
				throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: CREATE FUNCTION with resource type "
				                      "'%s'.",
				                      type);
			}
			i += 2;
		} while (OpAt(ts, i, ","));
	}
	if (i < ts.size()) {
		throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.",
		                      ts[i].text);
	}
	if (replace && if_not_exists) {
		throw ParserException("[INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_IF_NOT_EXISTS_AND_REPLACE] Invalid SQL syntax: CREATE "
		                      "FUNCTION with both IF NOT EXISTS and REPLACE is not allowed.");
	}
	auto name = parts.back();
	if (temporary) {
		if (if_not_exists) {
			throw ParserException("[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_IF_NOT_EXISTS] Invalid SQL syntax: CREATE TEMPORARY "
			                      "FUNCTION with IF NOT EXISTS is not allowed.");
		}
		if (parts.size() > 1) {
			throw ParserException("[INVALID_SQL_SYNTAX.CREATE_TEMP_FUNC_WITH_DATABASE] Invalid SQL syntax: CREATE TEMPORARY "
			                      "FUNCTION with specifying a database(`%s`) is not allowed.",
			                      parts[parts.size() - 2]);
		}
		// (a temporary function's class is loaded at once)
		throw BinderException("[CANNOT_LOAD_FUNCTION_CLASS] Cannot load class %s when registering the function `%s`, please "
		                      "make sure it is on the classpath.",
		                      class_name, name);
	}
	if (parts.size() > 2 && StringUtil::CIEquals(parts[0], "spark_catalog")) {
		parts.erase(parts.begin());
	}
	if (parts.size() > 2) {
		return false;
	}
	ts = SparkCommand({"create_class_function", parts.size() > 1 ? parts[0] : string(), name, class_name,
	                   replace         ? "replace"
	                   : if_not_exists ? "ignore"
	                                   : "error"},
	                  offset);
	return true;
}

//! EXPLAIN [mode] SET / RESET ...: the text Spark prints of the command, which it does not run (SparkSqlParser
//! visitSetConfiguration ..., SetCommand's string)
static bool ExplainSetting(Tokens &ts, idx_t offset) {
	string mode;
	idx_t i = 1;
	if (WordAt(ts, i, "EXTENDED") || WordAt(ts, i, "FORMATTED") || WordAt(ts, i, "COST") || WordAt(ts, i, "CODEGEN")) {
		mode = StringUtil::Upper(ts[i++].text);
	}
	bool set = WordAt(ts, i, "SET");
	if (!set && !WordAt(ts, i, "RESET")) {
		return false;
	}
	i++;
	string argument, output = set ? "key: string, value: string\n" : "";
	auto key_text = [](string text) {
		StringUtil::Trim(text);
		if (text.size() >= 2 && text[0] == '`' && text.back() == '`') {
			text = StringUtil::Replace(text.substr(1, text.size() - 2), "``", "`");
		}
		return text;
	};
	auto text = SourceText(ts, i, ts.size());
	if (set && WordAt(ts, i, "TIME") && WordAt(ts, i + 1, "ZONE") && i + 3 == ts.size()) {
		if (ts[i + 2].type != TokenType::STRING_LITERAL) {
			return false; // (LOCAL: Spark prints the zone of its JVM)
		}
		argument = "spark.sql.session.timeZone,Some(" + LiteralText(ts[i + 2]) + ")";
	} else if (set && i < ts.size()) {
		auto equals = text.find('=');
		argument = equals == string::npos ? key_text(text) + ",None"
		                                  : key_text(text.substr(0, equals)) + ",Some(" + key_text(text.substr(equals + 1)) + ")";
		if (text == "-v") {
			output = "key: string, value: string, meaning: string, Since version: string\n";
		}
	} else if (i < ts.size()) {
		argument = key_text(text);
	}
	string command = set ? "SetCommand" : "ResetCommand";
	auto full = command + (argument.empty() ? "" : set ? " (" + argument + ")" : " " + argument);
	auto physical = "== Physical Plan ==\nExecute " + command + "\n   +- " + full + "\n";
	string plan;
	if (mode == "EXTENDED") {
		plan = "== Parsed Logical Plan ==\n" + full + "\n\n== Analyzed Logical Plan ==\n" + output + full +
		       "\n\n== Optimized Logical Plan ==\n" + full + "\n\n" + physical;
	} else if (mode == "COST") {
		plan = "== Optimized Logical Plan ==\n" + full + "\n\n" + physical + "\n";
	} else if (mode == "CODEGEN") {
		plan = "Found 0 WholeStageCodegen subtrees.\n";
	} else if (mode == "FORMATTED") {
		plan = "== Physical Plan ==\nExecute " + command + " (1)\n   +- " + command + " (2)\n\n\n(1) Execute " + command +
		       "\nOutput" + (set ? " [2]: [key#1, value#2]" : ": []") + "\n\n(2) " + command +
		       (argument.empty() ? "" : "\nArguments: " + (set ? "(" + argument + ")" : argument)) + "\n\n";
	} else {
		plan = physical + "\n";
	}
	Tokens result = Lex("SELECT", offset);
	result.emplace_back(DuckStringLiteral(plan), offset, TokenType::STRING_LITERAL);
	Append(result, Lex("AS plan", offset));
	for (auto &token : result) {
		token.length = 0;
	}
	ts = std::move(result);
	return true;
}

//! ADD / LIST FILE[S] | JAR[S] | ARCHIVE[S] [paths] (SparkSqlParser.visitManageResource): the paths are the words and
//! strings of the text after the kind
static Tokens ResourceCommand(const Tokens &ts, idx_t offset) {
	bool add = WordAt(ts, 0, "ADD");
	auto word = StringUtil::Lower(LiteralText(ts[1]));
	auto kind = word == "file" || word == "files"         ? "file"
	            : word == "jar" || word == "jars"         ? "jar"
	            : word == "archive" || word == "archives" ? "archive"
	                                                      : "";
	if (!*kind) {
		throw ParserException("[_LEGACY_ERROR_TEMP_0035] Operation not allowed: %s with resource type '%s'.",
		                      add ? "ADD" : "LIST", word);
	}
	vector<string> paths;
	auto text = SourceText(ts, 2, ts.size());
	for (idx_t i = 0; i < text.size();) {
		if (StringUtil::CharacterIsSpace(text[i])) {
			i++;
			continue;
		}
		auto quote = text[i] == '\'' || text[i] == '"' ? text[i] : char(0);
		auto end = quote ? text.find(quote, i + 1) : text.find_first_of(" \t\r\n\f\v'\"", i);
		end = end == string::npos ? text.size() : end;
		auto begin = quote ? i + 1 : i;
		paths.push_back(text.substr(begin, end - begin));
		i = end + (quote ? 1 : 0);
	}
	if (add) {
		if (paths.empty()) {
			return EmptyResult(offset);
		}
		vector<string> arguments = {"add_resources", kind};
		arguments.insert(arguments.end(), paths.begin(), paths.end());
		return SparkCommand(arguments, offset);
	}
	string list = "NULL";
	if (!paths.empty()) {
		for (auto &path : paths) {
			path = DuckStringLiteral(path);
		}
		list = "array ( " + StringUtil::Join(paths, " , ") + " )";
	}
	return CatalogCall("spark_list_resources", {DuckStringLiteral(kind), list}, offset);
}

bool RewriteStatement(Tokens &ts, bool strict) {
	if (ts.empty()) {
		return false;
	}
	auto offset = ts[0].offset;
	// the rewrites' own clauses (zero-length tokens); one the user typed is a syntax error
	if ((WordAt(ts, 0, "SPARK_COMMAND") && ts[0].length != 0)) {
		throw ParserException(QueryLocation(ts[0].offset, ts[0].text.size()),
		                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[0].text);
	}
	if (strict) {
		RejectHiveNativeCommand(ts);
	}
	if (!WordAt(ts, 0, "SET") && !WordAt(ts, 0, "RESET")) {
		RewriteQualifiers(ts);
		RewriteGrammarForms(ts, strict);
	}
	if (strict) {
		// UPDATE / DELETE / MERGE: Spark's session catalog tables (v1) take none of them (the lenient dialect keeps
		// DuckDB's, plan D1)
		if (WordAt(ts, 0, "DELETE") && WordAt(ts, 1, "FROM")) {
			idx_t k = 2;
			auto name = RelationName(ts, k);
			throw BinderException("[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table %s does not "
			                      "support DELETE. Please check the current catalog and namespace to make sure the "
			                      "qualified table name is expected, and also check the catalog implementation which is "
			                      "configured by \"spark.sql.catalog\".",
			                      SparkTableText(name));
		}
		if (WordAt(ts, 0, "UPDATE") && ts.size() > 2) {
			throw BinderException("[_LEGACY_ERROR_TEMP_2096] UPDATE TABLE is not supported temporarily.");
		}
		// commands Spark rejects for a session-catalog (datasource) table once the table resolves: the table is
		// resolved first (TABLE_OR_VIEW_NOT_FOUND), then the command's error (Spark expert, live 3.5.10)
		auto table_error = [&](idx_t name_at, const string &message) {
			idx_t k = name_at;
			auto name = RelationName(ts, k);
			if (name.empty()) {
				return false;
			}
			ts = CatalogCall("spark_table_command_error", {DuckStringLiteral(name), DuckStringLiteral(message)}, offset);
			return true;
		};
		static const string TABLE_OPERATION = "[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: "
		                                      "Table {table} does not support %s. Please check the current catalog and "
		                                      "namespace to make sure the qualified table name is expected, and also check "
		                                      "the catalog implementation which is configured by \"spark.sql.catalog\".";
		if (WordAt(ts, 0, "REPLACE") && WordAt(ts, 1, "TABLE")) {
			// (no table needed: the session catalog cannot replace a table)
			idx_t k = 2;
			auto name = RelationName(ts, k);
			if (!name.empty()) {
				throw BinderException(StringUtil::Replace(StringUtil::Format(TABLE_OPERATION, "REPLACE TABLE"), "{table}",
				                                          SparkTableText(name)));
			}
		}
		if (WordAt(ts, 0, "INSERT") && (WordAt(ts, 1, "INTO") || WordAt(ts, 1, "OVERWRITE"))) {
			idx_t k = IsInsertTableKeyword(ts, 2) ? 3 : 2;
			idx_t after = k;
			bool named = !RelationName(ts, after).empty();
			if (OpAt(ts, after, "(")) {
				after = SkipParens(ts, after); // a column list
			}
			if (named && WordAt(ts, after, "REPLACE") && WordAt(ts, after + 1, "WHERE") &&
			    table_error(k, "[_LEGACY_ERROR_TEMP_1012] Cannot write into v1 table: {table}.")) {
				return true;
			}
		}
		if (WordAt(ts, 0, "ALTER") && WordAt(ts, 1, "TABLE")) {
			idx_t after = 2;
			if (!RelationName(ts, after).empty()) {
				if (WordAt(ts, after, "PARTITION")) {
					after = SkipParens(ts, after + 1);
				}
				if (WordAt(ts, after, "REPLACE") && WordAt(ts, after + 1, "COLUMNS") &&
				    table_error(2, StringUtil::Format(TABLE_OPERATION, "REPLACE COLUMNS"))) {
					return true;
				}
			}
		}
		if ((WordAt(ts, 0, "CREATE") || WordAt(ts, 0, "DROP")) && WordAt(ts, 1, "INDEX")) {
			bool create = WordAt(ts, 0, "CREATE");
			for (idx_t k = 2; k + 1 < ts.size(); k++) {
				if (WordAt(ts, k, "ON")) {
					idx_t name_at = WordAt(ts, k + 1, "TABLE") ? k + 2 : k + 1;
					if (table_error(name_at, string("[_LEGACY_ERROR_TEMP_1332] ") + (create ? "Create" : "Drop") +
					                             "Index is not supported in this table {db.table}.")) {
						return true;
					}
					break;
				}
			}
		}
		// TABLESAMPLE (-n ROWS) is a LIMIT -n: INVALID_LIMIT_LIKE_EXPRESSION once the table resolves
		for (idx_t k = 2; k + 5 < ts.size(); k++) {
			if (WordAt(ts, k, "TABLESAMPLE") && OpAt(ts, k + 1, "(") && OpAt(ts, k + 2, "-") &&
			    ts[k + 3].type == TokenType::NUMBER_LITERAL && WordAt(ts, k + 4, "ROWS") && OpAt(ts, k + 5, ")")) {
				idx_t start = k - 1;
				while (start >= 2 && OpAt(ts, start - 1, ".") && IsWord(ts[start - 2])) {
					start -= 2;
				}
				auto value = "-" + ts[k + 3].text;
				if (start > 0 && (WordAt(ts, start - 1, "FROM") || WordAt(ts, start - 1, "JOIN")) &&
				    table_error(start, "[INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE] The limit like expression \"" + value +
				                           "\" is invalid. The limit expression must be equal to or greater than 0, but "
				                           "got " + value + ".")) {
					return true;
				}
			}
		}
		// time travel on a session-catalog table: FROM t VERSION | TIMESTAMP AS OF ...
		for (idx_t k = 1; k + 3 < ts.size(); k++) {
			if ((WordAt(ts, k, "VERSION") || WordAt(ts, k, "TIMESTAMP")) && WordAt(ts, k + 1, "AS") &&
			    WordAt(ts, k + 2, "OF") && IsWord(ts[k - 1])) {
				idx_t start = k - 1;
				while (start >= 2 && OpAt(ts, start - 1, ".") && IsWord(ts[start - 2])) {
					start -= 2;
				}
				if (start > 0 && (WordAt(ts, start - 1, "FROM") || WordAt(ts, start - 1, "JOIN")) &&
				    table_error(start, "[UNSUPPORTED_FEATURE.TIME_TRAVEL] The feature is not supported: Time travel on "
				                       "the relation: {table}.")) {
					return true;
				}
			}
		}
		if (WordAt(ts, 0, "MERGE") && WordAt(ts, 1, "INTO")) {
			throw BinderException("[_LEGACY_ERROR_TEMP_2096] MERGE INTO TABLE is not supported temporarily.");
		}
	}
	// ---- out of scope (plan section 2, D1): JVM functions and resources, file locations, script transforms ----
	{
		const char *feature = nullptr;
		if (WordAt(ts, 0, "CREATE") && (WordAt(ts, 1, "FUNCTION") || (WordAt(ts, 1, "TEMPORARY") && WordAt(ts, 2, "FUNCTION")) ||
		                                (WordAt(ts, 1, "OR") && WordAt(ts, 2, "REPLACE") && (WordAt(ts, 3, "FUNCTION") ||
		                                                                                     WordAt(ts, 4, "FUNCTION"))))) {
			// Spark's form names a class: `AS 'class'` right after the (unparenthesized) name; DuckDB's CREATE
			// FUNCTION f(x) AS expr (a macro) stays
			if (CreateClassFunction(ts, offset)) {
				return true;
			}
		} else if ((WordAt(ts, 0, "ADD") || WordAt(ts, 0, "LIST")) && ts.size() >= 2 && IsWord(ts[1])) {
			ts = ResourceCommand(ts, offset);
			return true;
		} else if (WordAt(ts, 0, "ALTER") && ts.size() >= 4) {
			for (idx_t k = 2; k + 1 < ts.size(); k++) {
				if (WordAt(ts, k, "SET") && WordAt(ts, k + 1, "LOCATION") && WordAt(ts, 1, "VIEW")) {
					throw ParserException(QueryLocation(ts[k + 1].offset, ts[k + 1].text.size()),
					                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[k + 1].text);
				}
				if (WordAt(ts, k, "SET") && ( (k > 2 && OpAt(ts, k - 1, ")") && (WordAt(ts, k + 1, "SERDE") ||
				                             WordAt(ts, k + 1, "SERDEPROPERTIES"))) || WordAt(ts, k + 1, "FILEFORMAT"))) {
					feature = "ALTER ... SET SERDE of a partition, SET FILEFORMAT";
					break;
				}
			}
		} else if (WordAt(ts, 0, "INSERT") && WordAt(ts, 1, "OVERWRITE") &&
		           (WordAt(ts, 2, "DIRECTORY") || (WordAt(ts, 2, "LOCAL") && WordAt(ts, 3, "DIRECTORY")))) {
			if (OverwriteDirectory(ts, offset)) {
				return false;
			}
		} else if (WordAt(ts, 0, "LOAD") && WordAt(ts, 1, "DATA")) {
			LoadData(ts, offset);
		}
		if (feature) {
			throw ParserException(QueryLocation(ts[0].offset, ts[0].text.size()),
			                      "[UNSUPPORTED_FEATURE] The feature is not supported: %s; out of scope of the Spark "
			                      "dialects (docs/plans/full-parity-then-performance.md, section 2).",
			                      feature);
		}
	}
	// The SET / RESET rules take the strings this rewrite produces; a SET inside PREPARE / EXPLAIN never goes through it
	if (WordAt(ts, 0, "EXPLAIN") && ExplainSetting(ts, offset)) {
		return true;
	}
	if (WordAt(ts, 0, "PREPARE") || WordAt(ts, 0, "EXPLAIN")) {
		// the statement EXPLAIN [mode] / PREPARE name AS wraps: its first token
		idx_t start = 1;
		if (WordAt(ts, 0, "EXPLAIN")) {
			while (WordAt(ts, start, "EXTENDED") || WordAt(ts, start, "FORMATTED") || WordAt(ts, start, "COST") ||
			       WordAt(ts, start, "CODEGEN")) {
				start++;
			}
		} else {
			start = WordAt(ts, 2, "AS") ? 3 : ts.size();
		}
		// INSERT INTO TABLE t of the explained statement (the INSERT rewrite below sees only
		// statements that start with INSERT)
		if (WordAt(ts, start, "INSERT") && WordAt(ts, start + 1, "INTO") && IsInsertTableKeyword(ts, start + 2)) {
			Erase(ts, start + 2, start + 3);
		}
		auto reject = [&](idx_t i) {
			throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
			                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s': %s of a Spark setting is not a "
			                      "preparable or explainable statement",
			                      ts[i].text, StringUtil::Upper(ts[i].text));
		};
		for (idx_t i = 1; i + 1 < ts.size(); i++) {
			if ((WordAt(ts, i, "SET") || WordAt(ts, i, "RESET")) && ts[i + 1].type == TokenType::STRING_LITERAL) {
				reject(i);
			}
		}
		if ((WordAt(ts, start, "SET") || WordAt(ts, start, "RESET")) && start + 1 < ts.size()) {
			bool dotted = false;
			for (idx_t k = start + 1; k < ts.size() && !OpAt(ts, k, "="); k++) {
				dotted = dotted || OpAt(ts, k, ".") || OpAt(ts, k, "-");
			}
			if (dotted || strict) {
				reject(start);
			}
		}
	}
	// ---- CREATE ----
	if (WordAt(ts, 0, "CREATE")) {
		idx_t i = 1;
		if (WordAt(ts, i, "OR") && WordAt(ts, i + 1, "REPLACE")) {
			i += 2;
		}
		bool global_view = WordAt(ts, i, "GLOBAL");
		if (global_view) {
			Erase(ts, i, i + 1);
		}
		if (WordAt(ts, i, "EXTERNAL")) {
			bool location = false;
			for (idx_t k = i + 1; k < ts.size() && (!WordAt(ts, k, "AS") || WordAt(ts, k - 1, "STORED") ||
			                                        WordAt(ts, k - 1, "DEFINED"));
			     k++) {
				location = location || WordAt(ts, k, "LOCATION");
			}
			if (!location) {
				throw BinderException("[_LEGACY_ERROR_TEMP_1069] CREATE EXTERNAL TABLE must be accompanied by LOCATION.");
			}
			Erase(ts, i, i + 1);
		}
		if (WordAt(ts, i, "TEMPORARY") || WordAt(ts, i, "TEMP")) {
			i++;
		}
		if (WordAt(ts, i, "DATABASE") || WordAt(ts, i, "NAMESPACE")) {
			ts[i] = MatcherToken("SCHEMA", ts[i].offset, TokenType::KEYWORD);
		}
		if (WordAt(ts, i, "TABLE") || WordAt(ts, i, "VIEW") || WordAt(ts, i, "SCHEMA")) {
			// CREATE TABLE default.t: DEFAULT is a reserved word of DuckDB, the session database's name in Spark
			idx_t k = i + 1;
			if (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "EXISTS")) {
				k += 3;
			}
			for (idx_t part = 0; part < 3; part++, k += 2) {
				if (WordAt(ts, k, "DEFAULT")) {
					auto length = ts[k].length;
					auto name = WordAt(ts, i, "SCHEMA") ? string("main") : ts[k].text;
					ts[k] = MatcherToken("\"" + name + "\"", ts[k].offset, TokenType::IDENTIFIER);
					ts[k].length = length;
				}
				if (!OpAt(ts, k + 1, ".")) {
					break;
				}
			}
		}
		// DuckDB parses type strings (json_transform, CAST to a type name, ...) with `CREATE TABLE tbl (dummy <type>)`
		bool type_probe = WordAt(ts, i + 1, "tbl") && OpAt(ts, i + 2, "(") && WordAt(ts, i + 3, "dummy");
		// a clause an earlier rewrite of this statement injected (zero length): its items are kept; one the user
		// typed is a syntax error
		vector<pair<string, string>> injected_meta;
		if (WordAt(ts, i, "SPARK_META") && ts[i].length == 0 && OpAt(ts, i + 1, "(")) {
			auto end = SkipParens(ts, i + 1);
			for (idx_t k = i + 2; k + 1 < end; k += 3) {
				injected_meta.emplace_back(LiteralText(ts[k]), LiteralText(ts[k + 1]));
			}
			Erase(ts, i, end);
		}
		if (WordAt(ts, i, "SPARK_META")) {
			throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
			                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[i].text);
		}
		if (WordAt(ts, i, "VIEW") && RewriteDataSourceView(ts, i, offset, global_view, strict)) {
			return RewriteStatement(ts, strict);
		}
		if (WordAt(ts, i, "VIEW") && current_sql) {
			// CREATE VIEW v("c1", ...): a double-quoted column name parses here (a marked identifier) so the grammar's
			// StatementPost can parse the statement again under spark.sql.ansi.doubleQuotedIdentifiers, or else raise
			// Spark's syntax error for it (SparkCheckQuotedViewColumns)
			idx_t k = i + 1;
			if (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "EXISTS")) {
				k += 3;
			}
			if (k < ts.size() && ts[k].type == TokenType::STRING_LITERAL) {
				k++; // a double-quoted view name (DuckDB takes a string as the name)
			} else {
				RelationName(ts, k);
			}
			if (OpAt(ts, k, "(")) {
				auto end = SkipParens(ts, k);
				for (idx_t j = k + 1; j < end; j++) {
					bool item_start = OpAt(ts, j - 1, "(") || OpAt(ts, j - 1, ",");
					if (item_start && ts[j].type == TokenType::STRING_LITERAL && ts[j].offset < current_sql->size() &&
					    (*current_sql)[ts[j].offset] == '"') {
						auto length = ts[j].length;
						ts[j] = MatcherToken("\"" + string(SPARK_QUOTED_VIEW_COLUMN) +
						                         StringUtil::Replace(LiteralText(ts[j]), "\"", "\"\"") + "\"",
						                     ts[j].offset, TokenType::IDENTIFIER);
						ts[j].length = length; // the source's extent (error locations)
					} else if (OpAt(ts, j, "(")) {
						j = SkipParens(ts, j) - 1;
					}
				}
			}
		}
		// CREATE TABLE t2 LIKE t1 [USING p] [TBLPROPERTIES ...] [LOCATION ...]: a placeholder column list; the pre-bind
		// pass copies t1's columns and storage facts (SparkCreateLike, spark_semantics.cpp)
		if (WordAt(ts, i, "TABLE") && !type_probe) {
			idx_t k = i + 1;
			if (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "EXISTS")) {
				k += 3;
			}
			RelationName(ts, k);
			if (WordAt(ts, k, "LIKE")) {
				idx_t source_end = k + 1;
				auto source = RelationName(ts, source_end);
				if (source.empty()) {
					throw ParserException(QueryLocation(ts[k].offset, ts[k].text.size()),
					                      "[PARSE_SYNTAX_ERROR] Syntax error at or near 'LIKE'.");
				}
				injected_meta.emplace_back("like", source);
				auto placeholder = Lex("( __spark_like INT )", ts[k].offset);
				Replace(ts, k, source_end, placeholder);
			}
		}
		if (type_probe) {
			StripTableOptions(ts, i + 1, true);
		} else if (WordAt(ts, i, "TABLE") || WordAt(ts, i, "VIEW") || WordAt(ts, i, "SCHEMA")) {
			SparkCreateMeta meta;
			meta.items = injected_meta;
			auto as_position = StripTableOptions(ts, i + 1, WordAt(ts, i, "TABLE"), &meta);
			if (WordAt(ts, i, "TABLE")) {
				// CREATE TABLE t USING parquet [LOCATION '...'] without columns: Spark reads the schema from the files
				idx_t k = i + 1;
				if (WordAt(ts, k, "IF") && WordAt(ts, k + 1, "NOT") && WordAt(ts, k + 2, "EXISTS")) {
					k += 3;
				}
				RelationName(ts, k);
				if (WordAt(ts, k, "USING") && as_position >= ts.size()) {
					// (the columns are filled in when the statement is bound: SparkCreateFromFiles)
					auto placeholder = Lex("( __spark_files INT )", ts[k].offset);
					for (auto &token : placeholder) {
						token.length = 0;
					}
					ts.insert(ts.begin() + NumericCast<int64_t>(k), placeholder.begin(), placeholder.end());
					as_position += placeholder.size();
					meta.Add("infer_schema", "1");
				}
			}
			if (WordAt(ts, i, "TABLE") && as_position < ts.size() && !WordAt(ts, as_position, "AS")) {
				// CREATE TABLE t USING parquet SELECT ...: Spark's AS is optional before the query
				MatcherToken as("AS", ts[as_position].offset, TokenType::KEYWORD);
				as.length = 0;
				ts.insert(ts.begin() + NumericCast<int64_t>(as_position), as);
			}
			if (WordAt(ts, i, "VIEW") && as_position + 1 < ts.size()) {
				meta.Add("view_text", SourceText(ts, as_position + 1, ts.size()));
			}
			if (global_view && WordAt(ts, i, "VIEW")) {
				// a global temporary view lives in the schema global_temp of the temporary catalog (ApplyCreateMeta)
				meta.Add("global_temp", "1");
			}
			// right before TABLE / VIEW / SCHEMA: the grammar's SpMetaCreate (CREATE [OR REPLACE] [TEMPORARY] SPARK_META
			// (...) <the CREATE statement>)
			auto clause = meta.Clause(ts[i].offset);
			ts.insert(ts.begin() + NumericCast<int64_t>(i), clause.begin(), clause.end());
			i += clause.size();
		}
		if (WordAt(ts, i, "TABLE")) {
			// CHAR(n) columns are blank-padded in Spark
			int64_t depth = 0;
			for (idx_t k = i + 1; k < ts.size(); k++) {
				if (IsOp(ts[k], "(")) {
					depth++;
				} else if (IsOp(ts[k], ")")) {
					depth--;
				} else if (depth == 0 && WordAt(ts, k, "AS")) {
					break;
				}
				if (depth == 1 && (IsWord(ts[k], "CHAR") || IsWord(ts[k], "CHARACTER")) && OpAt(ts, k + 1, "(") &&
				    k + 3 < ts.size() && ts[k + 2].type == TokenType::NUMBER_LITERAL && OpAt(ts, k + 3, ")")) {
					Replace(ts, k, k + 4, Lex("system . spark . spark_char ( " + ts[k + 2].text + " )", ts[k].offset));
				}
				// TIMESTAMP_NTZ columns keep their type (a TIMESTAMP alias) so unix_timestamp reads them as UTC (the
				// type probe gets the alias from the grammar's TIMESTAMP_NTZ type, TransformTypeAlias, as well)
				if (!type_probe && depth == 1 && IsWord(ts[k], "TIMESTAMP_NTZ") && !OpAt(ts, k - 1, "(") &&
				    !OpAt(ts, k - 1, ",")) {
					Replace(ts, k, k + 1, Lex("system . spark . spark_timestamp_ntz", ts[k].offset));
				}
				// VARCHAR(n) columns: values longer than n (after trimming trailing spaces) are EXCEED_LIMIT_LENGTH
				// (not in DuckDB's type-string probe: a cast or a from_json schema to VARCHAR(n) is a plain STRING)
				if (!type_probe && depth == 1 && IsWord(ts[k], "VARCHAR") && OpAt(ts, k + 1, "(") && k + 3 < ts.size() &&
				    ts[k + 2].type == TokenType::NUMBER_LITERAL && OpAt(ts, k + 3, ")")) {
					Replace(ts, k, k + 4, Lex("system . spark . spark_varchar ( " + ts[k + 2].text + " )", ts[k].offset));
				}
			}
		}
		return false;
	}
	if (WordAt(ts, 0, "REFRESH") && WordAt(ts, 1, "FUNCTION") && ts.size() >= 3) {
		auto name = LiteralText(ts.back());
		bool qualified = OpAt(ts, ts.size() - 2, ".");
		if (!qualified && IsSparkFunction(StringUtil::Lower(name))) {
			throw BinderException("[_LEGACY_ERROR_TEMP_1017] %s is a built-in/temporary function. 'REFRESH FUNCTION' expects "
			                      "a persistent function.",
			                      name);
		}
		ts = CatalogCall("spark_refresh_function",
		                 {DuckStringLiteral(name), qualified ? DuckStringLiteral(LiteralText(ts[ts.size() - 3])) : "NULL"},
		                 offset);
		return true;
	}
	// ---- [MSCK] REPAIR TABLE t [ADD | DROP | SYNC PARTITIONS]: spark_repair_table(name) checks the table ----
	{
		idx_t i = WordAt(ts, 0, "MSCK") ? 1 : 0;
		if (WordAt(ts, i, "REPAIR") && WordAt(ts, i + 1, "TABLE")) {
			i += 2;
			auto name = RelationName(ts, i);
			string mode = "ADD";
			if ((WordAt(ts, i, "ADD") || WordAt(ts, i, "DROP") || WordAt(ts, i, "SYNC")) && WordAt(ts, i + 1, "PARTITIONS")) {
				mode = StringUtil::Upper(ts[i].text);
				i += 2;
			}
			if (!name.empty() && i == ts.size()) {
				ts = SparkCommand({"repair_partitions", name, mode}, offset);
				return true;
			}
			if (!name.empty() && i < ts.size()) {
				throw ParserException(QueryLocation(ts[i].offset, ts[i].text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[i].text);
			}
		}
	}
	// ---- commands without an effect here (file-based partition discovery, statistics, resources) ----
	if (WordAt(ts, 0, "ALTER") && WordAt(ts, 1, "TABLE")) {
		idx_t k = 2;
		auto name = RelationName(ts, k);
		if (!name.empty() && k + 2 == ts.size() && WordAt(ts, k, "RECOVER") && WordAt(ts, k + 1, "PARTITIONS")) {
			ts = SparkCommand({"repair_partitions", name, "ADD"}, offset);
			return true;
		}
	}
	if ((WordAt(ts, 0, "ALTER") && WordAt(ts, 1, "TABLE") && ts.size() >= 5 && WordAt(ts, ts.size() - 2, "RECOVER") &&
	     WordAt(ts, ts.size() - 1, "PARTITIONS")) ||
	    (WordAt(ts, 0, "REPAIR") && WordAt(ts, 1, "TABLE")) ||
	    (WordAt(ts, 0, "ANALYZE") && WordAt(ts, 1, "TABLES")) ||
	    (WordAt(ts, 0, "REFRESH") && ts.size() == 2 && ts[1].type == TokenType::STRING_LITERAL)) {
		ts = EmptyResult(offset);
		return true;
	}
	// ---- DROP TABLE ... PURGE (no trash here) ----
	if (WordAt(ts, 0, "DROP") && WordAt(ts, 1, "TABLE") && WordAt(ts, ts.size() - 1, "PURGE") &&
	    ts.size() > (WordAt(ts, 2, "IF") && WordAt(ts, 3, "EXISTS") ? 5 : 3) && !OpAt(ts, ts.size() - 2, ".")) {
		ts.pop_back();
	}
	// ---- USE DATABASE | NAMESPACE db ----
	if (WordAt(ts, 0, "USE") && (WordAt(ts, 1, "DATABASE") || WordAt(ts, 1, "NAMESPACE") || WordAt(ts, 1, "SCHEMA")) &&
	    ts.size() == 3) {
		Erase(ts, 1, 2);
	}
	// USE default: Spark's default database is DuckDB's main schema
	if (WordAt(ts, 0, "USE") && ts.size() == 2 && StringUtil::CIEquals(LiteralText(ts[1]), "default")) {
		ts[1] = MatcherToken("main", ts[1].offset, TokenType::IDENTIFIER);
	}
	// ---- SET CATALOG spark_catalog: the only catalog ----
	if (WordAt(ts, 0, "SET") && WordAt(ts, 1, "CATALOG") && ts.size() == 3) {
		auto name = LiteralText(ts[2]);
		if (!StringUtil::CIEquals(name, "spark_catalog")) {
			throw ParserException("[CATALOG_NOT_FOUND] The catalog `%s` not found. Consider to set the SQL config "
			                      "`spark.sql.catalog.%s` to a catalog plugin.",
			                      name, name);
		}
		ts = EmptyResult(offset);
		return true;
	}
	// ---- db.abs(...): such a function called ----
	for (idx_t i = 1; SparkAnyClassFunction() && i + 2 < ts.size(); i++) {
		if (OpAt(ts, i, ".") && OpAt(ts, i + 2, "(") && IsNameToken(ts[i + 1])) {
			auto stored = SPARK_CLASS_FUNCTION_PREFIX + StringUtil::Lower(LiteralText(ts[i + 1]));
			if (SparkIsClassFunction(stored)) {
				ts[i + 1].text = stored;
			}
		}
	}
	// ---- DROP FUNCTION db.abs: a function with the name of a built-in one (CreateClassFunction) ----
	if (WordAt(ts, 0, "DROP") && WordAt(ts, 1, "FUNCTION") && ts.size() > 4 && OpAt(ts, ts.size() - 2, ".") &&
	    IsWord(ts.back()) && IsSparkFunction(StringUtil::Lower(LiteralText(ts.back())))) {
		ts.back() = MatcherToken("`" + string(SPARK_CLASS_FUNCTION_PREFIX) + StringUtil::Lower(LiteralText(ts.back())) + "`",
		                         ts.back().offset, TokenType::IDENTIFIER);
	}
	// ---- DROP TEMPORARY FUNCTION: there are no temporary functions here ----
	if (WordAt(ts, 0, "DROP") && WordAt(ts, 1, "TEMPORARY") && WordAt(ts, 2, "FUNCTION")) {
		if (WordAt(ts, 3, "IF") && WordAt(ts, 4, "EXISTS")) {
			ts = EmptyResult(offset);
			return true;
		}
		if (ts.size() == 4) {
			if (IsSparkFunction(StringUtil::Lower(LiteralText(ts[3])))) {
				throw BinderException("[_LEGACY_ERROR_TEMP_1255] Cannot drop built-in function '%s'.", LiteralText(ts[3]));
			}
			throw BinderException("[ROUTINE_NOT_FOUND] The function `%s` cannot be found. Verify the spelling and "
			                      "correctness of the schema and catalog.",
			                      LiteralText(ts[3]));
		}
	}
	// ---- ALTER VIEW v [(columns)] AS query: the view's new query ----
	if (WordAt(ts, 0, "ALTER") && WordAt(ts, 1, "VIEW")) {
		idx_t i = 2;
		auto name = RelationName(ts, i);
		if (!name.empty() && WordAt(ts, i, "AS") && i + 1 < ts.size()) {
			Tokens head = Lex("CREATE OR REPLACE VIEW", offset);
			ts.erase(ts.begin(), ts.begin() + 2);
			ts.insert(ts.begin(), head.begin(), head.end());
			return RewriteStatement(ts, strict);
		}
	}
	// ---- TRUNCATE TABLE t PARTITION (spec): the partition's rows ----
	if (WordAt(ts, 0, "TRUNCATE") && WordAt(ts, 1, "TABLE")) {
		idx_t i = 2;
		auto name = RelationName(ts, i);
		if (!name.empty() && WordAt(ts, i, "PARTITION") && OpAt(ts, i + 1, "(") && SkipParens(ts, i + 1) == ts.size()) {
			vector<string> conditions;
			for (auto &property : PartitionSpecList(ts, i + 1)) {
				bool null_value = !property.has_value || property.value == string("\x01null", 5);
				conditions.push_back("CAST ( " + QuoteIdentifierText(property.key) + " AS STRING ) IS NOT DISTINCT FROM " +
				                     (null_value ? string("NULL") : DuckStringLiteral(property.value)));
			}
			Tokens rewritten = Lex("DELETE FROM", offset);
			rewritten.insert(rewritten.end(), ts.begin() + 2, ts.begin() + NumericCast<int64_t>(i));
			Append(rewritten, Lex("WHERE " + StringUtil::Join(conditions, " AND "), offset));
			ts = rewritten;
			return true;
		}
	}
	// ---- DROP DATABASE ----
	if (WordAt(ts, 0, "DROP") && (WordAt(ts, 1, "DATABASE") || WordAt(ts, 1, "NAMESPACE"))) {
		ts[1] = MatcherToken("SCHEMA", ts[1].offset, TokenType::KEYWORD);
	}
	if (WordAt(ts, 0, "DROP") && WordAt(ts, 1, "SCHEMA")) {
		idx_t name = WordAt(ts, 2, "IF") && WordAt(ts, 3, "EXISTS") ? 4 : 2;
		if (name < ts.size() && !OpAt(ts, name + 1, ".") && StringUtil::CIEquals(LiteralText(ts[name]), "default")) {
			throw BinderException("[UNSUPPORTED_FEATURE.DROP_DATABASE] The feature is not supported: Drop the default database "
			                      "`default`.");
		}
		return false;
	}
	// ---- USE default ----
	for (idx_t i = 0; i < ts.size(); i++) {
		if (IsWord(ts[i], "default") &&
		    ((i == 1 && WordAt(ts, 0, "USE")) || (OpAt(ts, i + 1, ".") && (i == 0 || !OpAt(ts, i - 1, ".")) &&
		      (GlobalTempAllowed(ts, i) || !NamesDefault(ts))))) {
			ts[i] = MatcherToken("main", ts[i].offset, TokenType::IDENTIFIER);
		}
	}
	// ---- DESCRIBE / EXPLAIN ----
	if (RewriteMetadataCommand(ts, offset)) {
		return true;
	}
	if (WordAt(ts, 0, "SHOW") && RewriteShow(ts, offset)) {
		return true;
	}
	if ((WordAt(ts, 0, "DESCRIBE") || WordAt(ts, 0, "DESC")) && ts.size() >= 3) {
		// DESC FUNCTION [EXTENDED] name / DESC DATABASE | SCHEMA | NAMESPACE [EXTENDED] name
		bool function = WordAt(ts, 1, "FUNCTION");
		bool database = WordAt(ts, 1, "DATABASE") || WordAt(ts, 1, "SCHEMA") || WordAt(ts, 1, "NAMESPACE");
		if (function || database) {
			idx_t i = 2;
			bool extended = false;
			if (WordAt(ts, i, "EXTENDED") && i + 1 < ts.size()) {
				extended = true;
				i++;
			}
			string name;
			string function_database = "NULL";
			if (function) {
				// a name, a string literal or an operator (DESC FUNCTION +); a qualified name keeps its last part
				for (idx_t k = i; k < ts.size(); k++) {
					if (OpAt(ts, k, ".") && k + 1 < ts.size()) {
						function_database = DuckStringLiteral(name);
						name.clear();
						continue;
					}
					name += LiteralText(ts[k]);
				}
			} else if (i + 1 == ts.size()) {
				name = LiteralText(ts[i]);
			}
			if (!name.empty()) {
				vector<string> arguments = {DuckStringLiteral(name), extended ? "true" : "false"};
				if (function) {
					arguments.push_back(function_database);
				}
				ts = CatalogCall(function ? "spark_describe_function" : "spark_describe_database", arguments, offset);
				return true;
			}
		}
	}
	if (WordAt(ts, 0, "SHOW") && WordAt(ts, 1, "TBLPROPERTIES") && ts.size() >= 3) {
		idx_t end = 2;
		auto name = RelationName(ts, end);
		if (!name.empty()) {
			string key = "NULL";
			if (OpAt(ts, end, "(")) {
				auto keys = PropertyList(ts, end);
				if (keys.size() == 1) {
					key = DuckStringLiteral(keys[0].key);
				}
				end = SkipParens(ts, end);
			}
			if (end == ts.size()) {
				ts = CatalogCall("spark_show_tblproperties", {DuckStringLiteral(name), key}, offset);
				return true;
			}
		}
	}
	if ((WordAt(ts, 0, "DESCRIBE") || WordAt(ts, 0, "DESC")) && !WordAt(ts, 1, "FUNCTION") &&
	    !WordAt(ts, 1, "DATABASE") && !WordAt(ts, 1, "SCHEMA") && !WordAt(ts, 1, "NAMESPACE") &&
	    !WordAt(ts, 1, "QUERY")) {
		// DESCRIBE [TABLE] [EXTENDED | FORMATTED] name [PARTITION (...)] [column]
		idx_t i = 1;
		if (WordAt(ts, i, "TABLE")) {
			i++;
		}
		bool extended = false;
		if ((WordAt(ts, i, "EXTENDED") || WordAt(ts, i, "FORMATTED")) && i + 1 < ts.size() && !OpAt(ts, i + 1, ".")) {
			extended = true;
			i++;
		}
		bool query = WordAt(ts, i, "SELECT") || WordAt(ts, i, "WITH") || WordAt(ts, i, "VALUES") ||
		             WordAt(ts, i, "FROM") || WordAt(ts, i, "TABLE") || OpAt(ts, i, "(") || WordAt(ts, i, "MAP") ||
		             WordAt(ts, i, "REDUCE");
		idx_t end = i;
		auto name = query ? string() : RelationName(ts, end);
		if (!name.empty()) {
			string partition = "NULL";
			if (WordAt(ts, end, "PARTITION") && OpAt(ts, end + 1, "(")) {
				for (auto &property : PropertyList(ts, end + 1)) {
					if (!property.has_value) {
						throw ParserException("[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] Invalid SQL syntax: Partition "
						                      "key `%s` must set value.",
						                      property.key);
					}
				}
				// under EXPLAIN the partition need not exist (the command does not run)
				partition = DuckStringLiteral((explaining ? "\x02" : "") + PartitionSpecJson(ts, end + 1));
				end = SkipParens(ts, end + 1);
			}
			string column = "NULL";
			if (end < ts.size()) {
				idx_t column_end = end;
				string column_name;
				while (column_end < ts.size()) {
					column_name += (column_name.empty() ? "" : ".") + LiteralText(ts[column_end]);
					column_end++;
					if (!OpAt(ts, column_end, ".")) {
						break;
					}
					column_end++;
				}
				if (column_end == ts.size()) {
					column = DuckStringLiteral(column_name);
					end = column_end;
				}
			}
			if (end == ts.size()) {
				ts = CatalogCall("spark_describe_table",
				                 {DuckStringLiteral(name), extended ? "true" : "false", column, partition}, offset);
				return true;
			}
		}
	}
	if (WordAt(ts, 0, "DESCRIBE") || WordAt(ts, 0, "DESC")) {
		ts[0] = MatcherToken("DESCRIBE", offset, TokenType::KEYWORD);
		idx_t i = 1;
		if (WordAt(ts, i, "TABLE") || WordAt(ts, i, "QUERY")) {
			Erase(ts, i, i + 1);
		}
		if (WordAt(ts, i, "EXTENDED") || WordAt(ts, i, "FORMATTED")) {
			Erase(ts, i, i + 1);
		}
		return false;
	}
	if (WordAt(ts, 0, "EXPLAIN")) {
		if (WordAt(ts, 1, "EXTENDED") || WordAt(ts, 1, "CODEGEN") || WordAt(ts, 1, "COST") ||
		    WordAt(ts, 1, "FORMATTED")) {
			Erase(ts, 1, 2);
		}
		if (WordAt(ts, 1, "DESC") || WordAt(ts, 1, "DESCRIBE") || WordAt(ts, 1, "SHOW")) {
			// EXPLAIN of a catalog command: the plan of its rewrite (which Spark does not run: a missing partition
			// is no error there)
			Tokens inner(ts.begin() + 1, ts.end());
			struct ExplainingGuard {
				bool previous = explaining;
				ExplainingGuard() {
					explaining = true;
				}
				~ExplainingGuard() {
					explaining = previous;
				}
			} guard;
			bool replaced = RewriteStatement(inner, strict);
			ts.erase(ts.begin() + 1, ts.end());
			Append(ts, inner);
			return replaced;
		}
		return false;
	}
	// ---- FROM t INSERT INTO a SELECT ... INSERT INTO b SELECT ...: one INSERT per body, each reading the FROM ----
	if (WordAt(ts, 0, "FROM")) {
		int64_t depth = 0;
		vector<idx_t> inserts;
		for (idx_t k = 1; k < ts.size(); k++) {
			if (IsOp(ts[k], "(")) {
				depth++;
			} else if (IsOp(ts[k], ")")) {
				depth--;
			} else if (depth == 0 && WordAt(ts, k, "INSERT")) {
				inserts.push_back(k);
			}
		}
		if (!inserts.empty()) {
			Tokens from(ts.begin(), ts.begin() + NumericCast<int64_t>(inserts[0]));
			Tokens result;
			for (idx_t b = 0; b < inserts.size(); b++) {
				auto end = b + 1 < inserts.size() ? inserts[b + 1] : ts.size();
				// INSERT ... [PARTITION (...)] [IF NOT EXISTS] SELECT ...: the FROM goes before the body's SELECT
				idx_t select = inserts[b];
				auto script = [&](idx_t k) {
					return (WordAt(ts, k, "MAP") || WordAt(ts, k, "REDUCE")) && !WordAt(ts, k - 1, "INTO") &&
					       !WordAt(ts, k - 1, "TABLE") && !OpAt(ts, k - 1, ".");
				};
				while (select < end && !WordAt(ts, select, "SELECT") && !script(select)) {
					select = OpAt(ts, select, "(") ? SkipParens(ts, select) : select + 1;
				}
				if (select == end) {
					return false;
				}
				Tokens body(ts.begin() + NumericCast<int64_t>(inserts[b]), ts.begin() + NumericCast<int64_t>(select));
				Append(body, from);
				body.insert(body.end(), ts.begin() + NumericCast<int64_t>(select), ts.begin() + NumericCast<int64_t>(end));
				RewriteScriptTransforms(body);
				RewriteStatement(body, strict);
				if (!result.empty()) {
					result.push_back(InjectedTerminator(offset));
				}
				Append(result, body);
			}
			// ONE statement, like Spark's: each INSERT (and the DELETE of an INSERT OVERWRITE) after a zero-length
			// ~~SPARK_MULTI_INSERT~~, which the grammar's SpMultiInsert makes one MultiStatement (one query, one
			// transaction). A body rewritten into another kind of statement keeps the statements as they are.
			Tokens marked;
			bool piece_start = true;
			bool all_dml = true;
			for (auto &token : result) {
				if (token.type == TokenType::TERMINATOR) {
					piece_start = true;
					continue;
				}
				if (piece_start) {
					all_dml = all_dml && (IsWord(token, "INSERT") || IsWord(token, "DELETE"));
					// a text no identifier matcher takes (an alias position precedes it) and no user can type as one token
					MatcherToken marker("~~SPARK_MULTI_INSERT~~", token.offset, TokenType::OPERATOR);
					marker.length = 0;
					marked.push_back(marker);
					piece_start = false;
				}
				marked.push_back(token);
			}
			ts = all_dml ? marked : result;
			return true;
		}
	}
	// ---- INSERT ----
	if (WordAt(ts, 0, "INSERT")) {
		bool overwrite = WordAt(ts, 1, "OVERWRITE");
		if (!overwrite && !WordAt(ts, 1, "INTO")) {
			return false;
		}
		idx_t i = 2;
		if (IsInsertTableKeyword(ts, i)) {
			Erase(ts, i, i + 1);
		}
		if (WordAt(ts, i, "FROM") || WordAt(ts, i, "TABLE") || WordAt(ts, i, "SELECT") || WordAt(ts, i, "VALUES")) {
			QuoteName(ts, i);
		}
		idx_t name_start = i;
		while (i + 1 < ts.size() && OpAt(ts, i + 1, ".")) {
			i += 2;
		}
		idx_t name_end = i + 1;
		if (name_end > ts.size()) {
			return false; // no table name (truncated statement): let the parser report it
		}
		// PARTITION (p = 'v', q): static partition values go into the rows at their columns' positions
		// (spark_static_partition); a spec of dynamic columns only changes nothing
		vector<SparkProperty> partition_spec;
		bool static_partition = false;
		if (WordAt(ts, name_end, "PARTITION") && OpAt(ts, name_end + 1, "(")) {
			partition_spec = PartitionSpecList(ts, name_end + 1);
			for (auto &property : partition_spec) {
				static_partition = static_partition || property.has_value;
			}
			Erase(ts, name_end, SkipParens(ts, name_end + 1));
			// (the static values are written around the query: a SELECT without a list is refused here)
			auto query = name_end + (WordAt(ts, name_end, "BY") && WordAt(ts, name_end + 1, "NAME") ? 2 : 0);
			if (static_partition && WordAt(ts, query, "SELECT") && (query + 1 >= ts.size() || IsEnd(ts[query + 1]))) {
				throw ParserException(QueryLocation(ts[query].offset, ts[query].text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near end of input.");
			}
		}
		bool if_not_exists = false;
		if (!overwrite && WordAt(ts, name_end, "IF") && WordAt(ts, name_end + 1, "NOT") &&
		    WordAt(ts, name_end + 2, "EXISTS")) {
			throw ParserException(QueryLocation(ts[0].offset, ts[0].text.size()),
			                      "[_LEGACY_ERROR_TEMP_0035] Operation not allowed: INSERT INTO ... IF NOT EXISTS.");
		}
		if (WordAt(ts, name_end, "IF") && WordAt(ts, name_end + 1, "NOT") && WordAt(ts, name_end + 2, "EXISTS")) {
			if_not_exists = overwrite && static_partition;
			Erase(ts, name_end, name_end + 3);
		}
		// the end of a column list or of BY NAME; the names listed
		idx_t list_end = name_end;
		vector<string> listed;
		bool by_name = WordAt(ts, name_end, "BY") && WordAt(ts, name_end + 1, "NAME");
		if (by_name) {
			list_end = name_end + 2;
		} else if (InsertColumnListAt(ts, name_end)) {
			list_end = SkipParens(ts, name_end);
			for (idx_t k = name_end + 1; k + 1 < list_end; k++) {
				if (ts[k].type != TokenType::OPERATOR) {
					listed.push_back(LiteralText(ts[k]));
				}
			}
		}
		if (strict && WordAt(ts, name_end, "DEFAULT") && WordAt(ts, name_end + 1, "VALUES")) {
			throw ParserException(QueryLocation(ts[name_end].offset, ts[name_end].text.size()),
			                      "[PARSE_SYNTAX_ERROR] Syntax error at or near 'DEFAULT'.");
		}
		string static_condition;
		vector<pair<string, string>> static_values;
		if (static_partition) {
			vector<pair<string, string>> spec;
			vector<string> conditions;
			for (auto &property : partition_spec) {
				spec.emplace_back(property.key, property.has_value ? property.value : string("\x01dynamic", 8));
				if (property.has_value) {
					static_values.emplace_back(property.key, property.value);
					bool null_value = property.value == string("\x01null", 5);
					conditions.push_back("CAST ( " + QuoteIdentifierText(property.key) + " AS STRING ) IS NOT DISTINCT FROM " +
					                     (null_value ? string("NULL") : DuckStringLiteral(property.value)));
				}
			}
			static_condition = StringUtil::Join(conditions, " AND ");
			if (by_name) {
				spec.emplace_back("\x01" "byname", "");
			}
			for (auto &name : listed) {
				spec.emplace_back("\x01" "column", name);
			}
			if (!listed.empty()) {
				// the static columns follow the ones listed, as spark_static_partition writes them; one that is listed too
				// is that function's error
				Tokens more;
				for (auto &value : static_values) {
					bool twice = false;
					for (auto &name : listed) {
						twice = twice || StringUtil::CIEquals(name, value.first);
					}
					if (!twice) {
						more.emplace_back(",", offset, TokenType::OPERATOR);
						Append(more, Lex(QuoteIdentifierText(value.first), offset));
					}
				}
				for (auto &token : more) {
					token.length = 0;
				}
				ts.insert(ts.begin() + NumericCast<int64_t>(list_end - 1), more.begin(), more.end());
				list_end += more.size();
			}
			idx_t query_start = list_end;
			if (OpAt(ts, query_start, "(") && query_start + 1 < ts.size() &&
			    (ts[query_start + 1].type == TokenType::NUMBER_LITERAL ||
			     ts[query_start + 1].type == TokenType::STRING_LITERAL)) {
				// (no query: INSERT INTO t PARTITION (p = 1) (a) (5))
				throw ParserException(QueryLocation(ts[query_start + 1].offset, ts[query_start + 1].text.size()),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.", ts[query_start + 1].text);
			}
			if (query_start < ts.size() && (WordAt(ts, query_start, "SELECT") || WordAt(ts, query_start, "WITH") ||
			                                WordAt(ts, query_start, "VALUES") || WordAt(ts, query_start, "FROM") ||
			                                WordAt(ts, query_start, "TABLE") || OpAt(ts, query_start, "("))) {
				string table_name = Join(ts, name_start, name_end);
				Tokens wrapped = Lex("SELECT * FROM system . spark . spark_static_partition (", offset);
				wrapped.emplace_back(DuckStringLiteral(table_name), offset, TokenType::STRING_LITERAL);
				wrapped.emplace_back(",", offset, TokenType::OPERATOR);
				wrapped.emplace_back(DuckStringLiteral(JsonPairs(spec)), offset, TokenType::STRING_LITERAL);
				wrapped.emplace_back(",", offset, TokenType::OPERATOR);
				wrapped.emplace_back("(", offset, TokenType::OPERATOR);
				wrapped.insert(wrapped.end(), ts.begin() + NumericCast<int64_t>(query_start), ts.end());
				wrapped.emplace_back(")", offset, TokenType::OPERATOR);
				wrapped.emplace_back(")", offset, TokenType::OPERATOR);
				if (if_not_exists) {
					// INSERT OVERWRITE ... PARTITION (...) IF NOT EXISTS: nothing when the partition has rows
					Append(wrapped, Lex("WHERE NOT EXISTS ( SELECT 1 FROM", offset));
					wrapped.insert(wrapped.end(), ts.begin() + NumericCast<int64_t>(name_start),
					               ts.begin() + NumericCast<int64_t>(name_end));
					Append(wrapped, Lex("WHERE " + static_condition + " )", offset));
				}
				for (auto &token : wrapped) {
					if (token.offset == offset) {
						token.length = 0;
					}
				}
				ts.erase(ts.begin() + NumericCast<int64_t>(query_start), ts.end());
				ts.insert(ts.end(), wrapped.begin(), wrapped.end());
			}
		}
		// INSERT INTO t (c1, c2) SELECT ... and INSERT INTO t BY NAME: Spark matches nested struct fields by name (spark_semantics.cpp,
		// InsertByName), so the values keep their field names
		bool column_list = InsertColumnListAt(ts, name_end) ||
		                   (WordAt(ts, name_end, "BY") && WordAt(ts, name_end + 1, "NAME"));
		for (idx_t k = name_end; k + 1 < ts.size() && !column_list; k++) {
			if (IsWord(ts[k], "named_struct") && OpAt(ts, k + 1, "(")) {
				// Spark stores struct values by position: named_struct('x', 1, 'y', 2) is ROW(1, 2) here
				auto close = SkipParens(ts, k + 1);
				auto fields = CallArguments(ts, k + 1, close);
				if (!fields.empty() && fields.size() % 2 == 0) {
					Tokens row = Lex("ROW (", ts[k].offset);
					for (idx_t f = 1; f < fields.size(); f += 2) {
						if (f > 1) {
							row.emplace_back(",", ts[k].offset, TokenType::OPERATOR);
						}
						Append(row, fields[f]);
					}
					row.emplace_back(")", ts[k].offset, TokenType::OPERATOR);
					Replace(ts, k, close, row);
					continue;
				}
			}
			if (IsWord(ts[k], "STRUCT") && OpAt(ts, k + 1, "(")) {
				auto close = SkipParens(ts, k + 1);
				bool named = false;
				for (idx_t m = k + 2; m < close; m++) {
					named = named || IsWord(ts[m], "AS");
				}
				if (!named) {
					ts[k] = MatcherToken("ROW", ts[k].offset, TokenType::KEYWORD);
				}
			}
		}
		if (overwrite) {
			ts[1] = MatcherToken("INTO", ts[1].offset, TokenType::KEYWORD);
			// the query starts after an optional column list
			idx_t query_start = list_end;
			idx_t query_end = query_start;
			while (query_end < ts.size() && !IsEnd(ts[query_end])) {
				query_end++;
			}
			Tokens prefix;
			bool has_query = query_start < query_end && (WordAt(ts, query_start, "SELECT") || WordAt(ts, query_start, "WITH") ||
			                                             WordAt(ts, query_start, "VALUES") || WordAt(ts, query_start, "FROM") ||
			                                             WordAt(ts, query_start, "TABLE") || OpAt(ts, query_start, "("));
			if (has_query) {
				// the INSERT is bound (and inserts nothing) before the DELETE: a statement Spark rejects when it is
				// analyzed leaves the table as it was
				prefix.insert(prefix.end(), ts.begin(), ts.begin() + NumericCast<int64_t>(query_start));
				auto open = Lex("SELECT * FROM (", offset);
				prefix.insert(prefix.end(), open.begin(), open.end());
				prefix.insert(prefix.end(), ts.begin() + NumericCast<int64_t>(query_start),
				              ts.begin() + NumericCast<int64_t>(query_end));
				// (false: nothing is inserted; spark_write.cpp finds the mark)
				Append(prefix, Lex(") WHERE system . spark . spark_overwrite_probe (", offset));
				prefix.emplace_back(DuckStringLiteral(if_not_exists ? string("exists") : JsonPairs(static_values)), offset,
				                    TokenType::STRING_LITERAL);
				prefix.emplace_back(")", offset, TokenType::OPERATOR);
				prefix.push_back(InjectedTerminator(offset));
			}
			if (!if_not_exists) {
				auto del = Lex("DELETE FROM", offset);
				prefix.insert(prefix.end(), del.begin(), del.end());
				prefix.insert(prefix.end(), ts.begin() + NumericCast<int64_t>(name_start),
				              ts.begin() + NumericCast<int64_t>(name_end));
				if (!static_condition.empty()) {
					// a static partition: only its rows are replaced
					Append(prefix, Lex("WHERE " + static_condition, offset));
				}
				if (has_query) {
					// spark.sql.sources.partitionOverwriteMode (or the table's partitionOverwriteMode option) DYNAMIC
					// replaces only the partitions the query writes: the pre-bind pass (spark_semantics.cpp) decides,
					// knowing the table's partition columns, from the query's rows (columns in the table's order)
					Append(prefix, Lex(static_condition.empty() ? "WHERE" : "AND", offset));
					Append(prefix, Lex("system . spark . overwrite_scope ( EXISTS (", offset));
					prefix.insert(prefix.end(), ts.begin() + NumericCast<int64_t>(query_start),
					              ts.begin() + NumericCast<int64_t>(query_end));
					Append(prefix, Lex(") ,", offset));
					if (!listed.empty()) {
						for (auto &value : static_values) {
							listed.push_back(value.first);
						}
					}
					prefix.emplace_back(DuckStringLiteral(by_name ? string("BY NAME") : JsonList(listed)), offset,
					                    TokenType::STRING_LITERAL);
					prefix.emplace_back(",", offset, TokenType::OPERATOR);
					prefix.emplace_back(DuckStringLiteral(JsonPairs(static_values)), offset, TokenType::STRING_LITERAL);
					prefix.emplace_back(")", offset, TokenType::OPERATOR);
				}
				prefix.push_back(InjectedTerminator(offset));
			}
			ts.insert(ts.begin(), prefix.begin(), prefix.end());
		}
		return false;
	}
	// ---- CACHE / UNCACHE / REFRESH / CLEAR CACHE / ADD / MSCK / ANALYZE ----
	if (WordAt(ts, 0, "CACHE")) {
		idx_t i = 1;
		if (WordAt(ts, i, "LAZY")) {
			i++;
		}
		if (!WordAt(ts, i, "TABLE")) {
			return false;
		}
		i++;
		idx_t name_start = i;
		while (i + 1 < ts.size() && OpAt(ts, i + 1, ".")) {
			i += 2;
		}
		idx_t name_end = i + 1;
		if (name_end > ts.size()) {
			return false; // no table name (truncated statement): let the parser report it
		}
		Tokens name(ts.begin() + NumericCast<int64_t>(name_start), ts.begin() + NumericCast<int64_t>(name_end));
		idx_t k = name_end;
		if (WordAt(ts, k, "OPTIONS")) {
			k = SkipParens(ts, k + 1);
		}
		if (WordAt(ts, k, "AS")) {
			k++;
		}
		Tokens replacement;
		if (k < ts.size()) {
			replacement = Lex("CREATE OR REPLACE TEMPORARY VIEW", offset);
			replacement.insert(replacement.end(), name.begin(), name.end());
			replacement.emplace_back("AS", offset, TokenType::KEYWORD);
			replacement.insert(replacement.end(), ts.begin() + NumericCast<int64_t>(k), ts.end());
			ts = replacement;
			return false; // the query still gets the clause rewrites (interval literals, ...) like CREATE VIEW AS
		} else {
			replacement = Lex("SELECT 1 FROM", offset);
			replacement.insert(replacement.end(), name.begin(), name.end());
			auto tail = Lex("WHERE false", offset);
			replacement.insert(replacement.end(), tail.begin(), tail.end());
		}
		ts = replacement;
		return true;
	}
	if (WordAt(ts, 0, "UNCACHE") || (WordAt(ts, 0, "REFRESH") && (WordAt(ts, 1, "TABLE") || ts.size() == 2))) {
		idx_t i = 1;
		if (WordAt(ts, i, "TABLE")) {
			i++;
		}
		bool if_exists = WordAt(ts, i, "IF") && WordAt(ts, i + 1, "EXISTS");
		if (if_exists) {
			ts = EmptyResult(offset);
			return true;
		}
		Tokens replacement = Lex("SELECT 1 FROM", offset);
		replacement.insert(replacement.end(), ts.begin() + NumericCast<int64_t>(i), ts.end());
		auto tail = Lex("WHERE false", offset);
		replacement.insert(replacement.end(), tail.begin(), tail.end());
		ts = replacement;
		return true;
	}
	if ((WordAt(ts, 0, "CLEAR") && WordAt(ts, 1, "CACHE")) || WordAt(ts, 0, "REFRESH") ||
	    WordAt(ts, 0, "MSCK") || (WordAt(ts, 0, "ANALYZE") && WordAt(ts, 1, "TABLE"))) {
		ts = EmptyResult(offset);
		return true;
	}
	// ---- SET / RESET ----
	// SET / RESET current_dialect always go to DuckDB: they are how a connection leaves the Spark dialects.
	// Selecting a Spark dialect also set dialect_compatibility_mode = 'spark', which DuckDB's RESET current_dialect
	// leaves in place (it changes DuckDB SQL, e.g. list comprehension indexes become 0-based), so reset it first;
	// SET current_dialect = 'x' then applies x's own mode, if it has one.
	if ((WordAt(ts, 0, "RESET") || WordAt(ts, 0, "SET")) && WordAt(ts, 1, "current_dialect")) {
		Tokens prefix = Lex("RESET dialect_compatibility_mode", offset);
		prefix.push_back(InjectedTerminator(offset));
		ts.insert(ts.begin(), prefix.begin(), prefix.end());
		return false;
	}
	// SET / RESET of a Spark setting become `SET '<key>' [= '<value>']` / `RESET '<key>'` (the value is the rest of
	// the statement as typed, in one string token); the grammar rules SpSetConf / SpResetConf build the statements
	auto unquote_key = [](string key) {
		if (key.size() >= 2 && key.front() == '`' && key.back() == '`') {
			key = StringUtil::Replace(key.substr(1, key.size() - 2), "``", "`");
		}
		return key;
	};
	if (WordAt(ts, 0, "RESET")) {
		string key = ts.size() == 1 ? "" : unquote_key(Join(ts, 1, ts.size()));
		if (key.find("${") != string::npos && current_sql) {
			// a key written with ${...} is substituted before Spark matches it, so its text is taken as written (the
			// tokens joined would run `x ${k}` together into one key)
			auto begin = ts[1].offset, end = ts.back().offset + ts.back().length;
			if (end <= current_sql->size() && begin < end) {
				key = current_sql->substr(begin, end - begin);
			}
		}
		if (key.empty() || key.find('.') != string::npos || key.find(':') != string::npos ||
		    key.find("${") != string::npos || strict) {
			ts = Lex("RESET " + DuckStringLiteral(key), offset);
			return true;
		}
		return false;
	}
	if (WordAt(ts, 0, "SET")) {
		if (WordAt(ts, 1, "TIME") && WordAt(ts, 2, "ZONE") && ts.size() > 3) {
			// SET TIME ZONE 'id' | LOCAL | INTERVAL <offset>: the session time zone (stored like SET of the setting)
			string id;
			bool local = false;
			if (ts[3].type == TokenType::STRING_LITERAL) {
				id = StringUtil::Replace(ts[3].text.substr(1, ts[3].text.size() - 2), "''", "'");
			} else if (WordAt(ts, 3, "LOCAL")) {
				local = true;
			} else if (WordAt(ts, 3, "INTERVAL")) {
				idx_t i = 4;
				bool negative = false;
				if (OpAt(ts, i, "-") || OpAt(ts, i, "+")) {
					negative = OpAt(ts, i, "-");
					i++;
				}
				if (i >= ts.size()) {
					throw ParserException("Invalid time zone displacement value");
				}
				int64_t seconds = 0;
				auto unit_seconds = [&](const string &unit) -> int64_t {
					auto u = StringUtil::Upper(unit);
					return u == "HOUR" || u == "HOURS" ? 3600 : u == "MINUTE" || u == "MINUTES" ? 60 : u == "SECOND" || u == "SECONDS" ? 1 : 0;
				};
				if (ts[i].type == TokenType::STRING_LITERAL) {
					auto text = ts[i].text.substr(1, ts[i].text.size() - 2);
					if (!text.empty() && (text[0] == '-' || text[0] == '+')) {
						negative = negative != (text[0] == '-');
						text = text.substr(1);
					}
					auto parts = StringUtil::Split(text, ':');
					int64_t scale[3] = {3600, 60, 1};
					for (idx_t k = 0; k < parts.size() && k < 3; k++) {
						seconds += int64_t(std::stoll(parts[k])) * scale[k];
					}
				} else {
					seconds = int64_t(std::stoll(ts[i].text)) * (i + 1 < ts.size() ? unit_seconds(ts[i + 1].text) : 0);
				}
				if (negative) {
					seconds = -seconds;
				}
				if (seconds > 18 * 3600 || seconds < -18 * 3600) {
					throw ParserException("[_LEGACY_ERROR_TEMP_0044] The interval value must be in the range of [-18, +18] hours "
					                      "with second precision.");
				}
				char buffer[24];
				int64_t magnitude = seconds < 0 ? -seconds : seconds;
				if (magnitude % 60 != 0) {
					snprintf(buffer, sizeof(buffer), "%c%02d:%02d:%02d", seconds < 0 ? '-' : '+', int(magnitude / 3600),
					         int(magnitude / 60 % 60), int(magnitude % 60));
				} else {
					snprintf(buffer, sizeof(buffer), "%c%02d:%02d", seconds < 0 ? '-' : '+', int(magnitude / 3600),
					         int(magnitude / 60 % 60));
				}
				id = buffer;
			} else {
				throw ParserException("Invalid time zone displacement value"); // Spark: _LEGACY_ERROR_TEMP_0045
			}
			if (local) {
				return false; // SET TIME ZONE LOCAL is a grammar rule (SpSetTimeZoneLocal)
			}
			ts = Lex("SET " + DuckStringLiteral("spark.sql.session.timeZone") + " = " + DuckStringLiteral(id), offset);
			return true;
		}
		idx_t eq = 1;
		while (eq < ts.size() && !OpAt(ts, eq, "=")) {
			eq++;
		}
		if (ts.size() == 1) {
			ts = Lex("SET ''", offset);
			return true;
		}
		const string empty_sql;
		const string &sql = current_sql ? *current_sql : empty_sql;
		auto text_between = [&](idx_t from, idx_t to) {
			// the statement text from the start of token `from` to the end of token `to - 1`
			if (sql.empty() || from >= to) {
				return Join(ts, from, to);
			}
			auto begin = ts[from].offset;
			auto end = ts[to - 1].offset + ts[to - 1].length;
			return end <= sql.size() ? sql.substr(begin, end - begin) : Join(ts, from, to);
		};
		auto raw_key = eq > 1 ? text_between(1, eq) : string();
		bool backquoted_key = eq == 2 && raw_key.size() >= 2 && raw_key.front() == '`' && raw_key.back() == '`';
		auto key = backquoted_key ? unquote_key(raw_key) : raw_key;
		if (key == "-v") {
			ts = Lex("SET '-v'", offset);
			return true;
		}
		// Spark stores any key=value; spark_strict never passes a setting on to DuckDB
		bool quoted_key = !raw_key.empty() && (raw_key[0] == '\'' || (strict && raw_key[0] == '"'));
		// a key with '.' or ':' (Spark's variable namespaces, SET hivevar:x = ...) is never a DuckDB setting
		// (a key written with ${...} is substituted when the setting is stored: SET ${k} = v)
		bool variable_key = !backquoted_key && raw_key.find("${") != string::npos;
		bool spark_key = strict || quoted_key || variable_key || key.find('.') != string::npos ||
		                 key.find(':') != string::npos || StringUtil::StartsWith(key, "-");
		if (key.empty() || !spark_key) {
			return false;
		}
		if (!backquoted_key && !variable_key) {
			// an unquoted key is letters, digits, '_', '.', ':' and '\'; a double quoted one is a syntax error
			if (raw_key[0] == '"') {
				throw ParserException(QueryLocation(ts[1].offset, ts[1].length),
				                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'", raw_key);
			}
			for (auto c : raw_key) {
				if (!isalnum(static_cast<unsigned char>(c)) && c != '_' && c != '.' && c != ':' && c != '\\') {
					throw ParserException(
					    QueryLocation(ts[0].offset, ts[0].text.size()),
					    "[INVALID_SET_SYNTAX] Expected format is 'SET', 'SET key', or 'SET key=value'. If you want to "
					    "include special characters in key, or include semicolon in value, please use backquotes, e.g., "
					    "SET `key`=`value`.");
				}
			}
		}
		if (eq >= ts.size()) {
			ts = Lex("SET " + DuckStringLiteral(key), offset);
			return true;
		}
		// Spark keeps the remainder of the statement as typed (quotes and comments included, a backquoted value unquoted)
		string value;
		if (eq + 1 < ts.size()) {
			value = text_between(eq + 1, ts.size());
			if (!sql.empty()) {
				auto end = ts.back().offset + ts.back().length;
				auto stop = sql.find(';', end);
				if (end <= sql.size()) {
					value += sql.substr(end, (stop == string::npos ? sql.size() : stop) - end);
				}
			}
			StringUtil::Trim(value);
		}
		bool backquoted_value = value.size() >= 2 && value.front() == '`' && value.back() == '`';
		if (!backquoted_value && value.find(';') != string::npos) {
			// a ';' in the value ('a;b'): Spark parses the whole input as one SET, whose value may hold a ';' only in
			// backquotes (SparkSqlAstBuilder.visitSetConfiguration; spark_strict's lexer stops at it first)
			if (backquoted_key) {
				throw ParserException(QueryLocation(ts[0].offset, ts[0].text.size()),
				                      "[INVALID_PROPERTY_VALUE] \"%s\" is an invalid property value, please use quotes, "
				                      "e.g. SET \"%s\"=\"%s\"",
				                      value, key, value);
			}
			throw ParserException(
			    QueryLocation(ts[0].offset, ts[0].text.size()),
			    "[INVALID_SET_SYNTAX] Expected format is 'SET', 'SET key', or 'SET key=value'. If you want to include "
			    "special characters in key, or include semicolon in value, please use backquotes, e.g., SET "
			    "`key`=`value`.");
		}
		if (backquoted_value) {
			value = StringUtil::Replace(value.substr(1, value.size() - 2), "``", "`");
		}
		ts = Lex("SET " + DuckStringLiteral(key) + " = " + DuckStringLiteral(value), offset);
		return true;
	}
	// ---- ALTER TABLE ----
	if (WordAt(ts, 0, "ALTER") && WordAt(ts, 1, "TABLE")) {
		idx_t i = 2;
		while (i + 1 < ts.size() && OpAt(ts, i + 1, ".")) {
			i += 2;
		}
		idx_t name_end = i + 1;
		if (name_end > ts.size()) {
			return false; // no table name (truncated statement): let the parser report it
		}
		Tokens head(ts.begin(), ts.begin() + NumericCast<int64_t>(name_end));
		if (WordAt(ts, name_end, "ADD")) {
			int64_t nested = 0;
			for (idx_t k = name_end + 3; k < ts.size(); k++) {
				nested += IsOp(ts[k], "<") ? 1 : IsOp(ts[k], ">") ? -1 : IsOp(ts[k], ">>") ? -2 : 0;
				if (nested <= 0 && IsWord(ts[k], "DEFAULT") && !OpAt(ts, k - 1, "(") && !OpAt(ts, k - 1, ",") &&
				    !WordAt(ts, k - 1, "COLUMN") && !WordAt(ts, k - 1, "COLUMNS")) {
					k = KeepDefaultText(ts, k + 1) - 1;
					nested = 0;
				}
			}
			// an added CHAR(n) / VARCHAR(n) column keeps its type, as CREATE TABLE's columns do
			for (idx_t k = name_end + 1; k + 3 < ts.size(); k++) {
				if (!OpAt(ts, k + 1, "(") || ts[k + 2].type != TokenType::NUMBER_LITERAL || !OpAt(ts, k + 3, ")")) {
					continue;
				}
				// only in a type position: after the column name, or `<` / `:` of a nested type (not Spark's char()
				// function in a DEFAULT or CHECK expression)
				auto &previous = ts[k - 1];
				bool type_position = OpAt(ts, k - 1, "<") || OpAt(ts, k - 1, ":") ||
				                     ((IsWord(previous) || previous.type == TokenType::IDENTIFIER) &&
				                      !WordAt(ts, k - 1, "DEFAULT") && !WordAt(ts, k - 1, "CHECK") &&
				                      !WordAt(ts, k - 1, "AS") && !WordAt(ts, k - 1, "COLUMN") &&
				                      !WordAt(ts, k - 1, "COLUMNS"));
				if (!type_position) {
					continue;
				}
				if (IsWord(ts[k], "CHAR") || IsWord(ts[k], "CHARACTER")) {
					Replace(ts, k, k + 4, Lex("system . spark . spark_char ( " + ts[k + 2].text + " )", ts[k].offset));
				} else if (IsWord(ts[k], "VARCHAR")) {
					Replace(ts, k, k + 4, Lex("system . spark . spark_varchar ( " + ts[k + 2].text + " )", ts[k].offset));
				}
			}
		}
		if (WordAt(ts, name_end, "ADD") && (WordAt(ts, name_end + 1, "COLUMNS") || WordAt(ts, name_end + 1, "COLUMN"))) {
			int64_t nested = 0;
			for (idx_t k = name_end + 2; k + 1 < ts.size(); k++) {
				nested += IsOp(ts[k], "<") ? 1 : IsOp(ts[k], ">") ? -1 : IsOp(ts[k], ">>") ? -2 : 0;
				if (nested <= 0 && WordAt(ts, k, "NOT") && WordAt(ts, k + 1, "NULL") && !WordAt(ts, k - 1, "IS")) {
					throw BinderException("[_LEGACY_ERROR_TEMP_1052] ADD COLUMN with v1 tables cannot specify NOT NULL.");
				}
			}
		}
		if (WordAt(ts, name_end, "ADD") && !OpAt(ts, name_end + 2, "(") && ts.size() > name_end + 2) {
			// ADD [COLUMN] c TYPE ... FIRST | AFTER x: a v1 table appends the column whatever the position says
			if (WordAt(ts, ts.size() - 1, "FIRST")) {
				ts.pop_back();
			} else if (ts.size() >= name_end + (WordAt(ts, name_end + 1, "COLUMN") ? 6 : 5) &&
			           WordAt(ts, ts.size() - 2, "AFTER")) {
				ts.erase(ts.end() - 2, ts.end());
			}
		}
		if (WordAt(ts, name_end, "ADD") && (WordAt(ts, name_end + 1, "COLUMNS") || WordAt(ts, name_end + 1, "COLUMN")) &&
		    !OpAt(ts, name_end + 2, "(") && !WordAt(ts, name_end + 2, "IF") && ts.size() > name_end + 2) {
			// ADD COLUMN a INT COMMENT 'x', b INT: as in parentheses
			bool list = false;
			for (idx_t k = name_end + 3; k + 1 < ts.size(); k++) {
				list = list || OpAt(ts, k, ",") ||
				       (WordAt(ts, k, "COMMENT") && ts[k + 1].type == TokenType::STRING_LITERAL);
			}
			if (list) {
				ts.insert(ts.begin() + NumericCast<int64_t>(name_end + 2), MatcherToken("(", offset, TokenType::OPERATOR));
				ts.emplace_back(")", offset, TokenType::OPERATOR);
			}
		}
		if (WordAt(ts, name_end, "ADD") && (WordAt(ts, name_end + 1, "COLUMNS") || WordAt(ts, name_end + 1, "COLUMN")) &&
		    OpAt(ts, name_end + 2, "(")) {
			Tokens comments;
			idx_t end = SkipParens(ts, name_end + 2);
			Tokens result;
			idx_t col_start = name_end + 3;
			int64_t depth = 0;
			// the brackets of a nested type (ARRAY<...>, MAP<K, V>, STRUCT<a: T, ...>): a comma inside is no column
			// separator
			int64_t angle = 0;
			for (idx_t k = col_start; k < end; k++) {
				bool last = k + 1 == end;
				if (IsOp(ts[k], "(")) {
					depth++;
				} else if (IsOp(ts[k], ")") && !last) {
					depth--;
				} else if (IsOp(ts[k], "<") && k > col_start &&
				           (WordAt(ts, k - 1, "ARRAY") || WordAt(ts, k - 1, "MAP") || WordAt(ts, k - 1, "STRUCT"))) {
					angle++;
				} else if (angle > 0 && IsOp(ts[k], ">")) {
					angle--;
				} else if (angle > 0 && IsOp(ts[k], ">>")) {
					angle = MaxValue<int64_t>(angle - 2, 0);
				}
				if ((depth == 0 && angle == 0 && IsOp(ts[k], ",")) || last) {
					// one statement, `ALTER TABLE t ADD COLUMN a INT, ADD COLUMN b INT`: the grammar's SpAlterAddColumns
					// makes it one query, so the columns are added together or not at all
					if (result.empty()) {
						result.insert(result.end(), head.begin(), head.end());
					} else {
						result.emplace_back(",", offset, TokenType::OPERATOR);
					}
					auto add = Lex("ADD COLUMN", offset);
					result.insert(result.end(), add.begin(), add.end());
					Tokens column(ts.begin() + NumericCast<int64_t>(col_start), ts.begin() + NumericCast<int64_t>(k));
					int64_t type_depth = 0;
					for (idx_t c = 1; c + 1 < column.size(); c++) {
						type_depth += IsOp(column[c], "<") || IsOp(column[c], "(")   ? 1
						              : IsOp(column[c], ">") || IsOp(column[c], ")") ? -1
						              : IsOp(column[c], ">>")                        ? -2
						                                                             : 0;
						if (type_depth <= 0 && WordAt(column, c, "COMMENT") && column[c + 1].type == TokenType::STRING_LITERAL) {
							comments.emplace_back("~~SPARK_ADDED_COMMENT~~", offset, TokenType::KEYWORD);
							auto text = Lex(DuckStringLiteral(LiteralText(column[0])) + " " +
							                    DuckStringLiteral(LiteralText(column[c + 1])),
							                offset);
							comments.insert(comments.end(), text.begin(), text.end());
						}
					}
					StripTableOptions(column, 0);
					// a position (FIRST / AFTER c): a v1 table appends the column whatever it says
					if (!column.empty() && WordAt(column, column.size() - 1, "FIRST")) {
						column.pop_back();
					} else if (column.size() >= 4 && WordAt(column, column.size() - 2, "AFTER")) {
						column.erase(column.end() - 2, column.end());
					}
					result.insert(result.end(), column.begin(), column.end());
					col_start = k + 1;
				}
			}
			result.insert(result.end(), comments.begin(), comments.end());
			ts = result;
			return true;
		}
		if (WordAt(ts, name_end, "SET") && WordAt(ts, name_end + 1, "TBLPROPERTIES")) {
			ts = EmptyResult(offset);
			return true;
		}
		return false;
	}
	// ---- TRUNCATE TABLE t ----
	if (WordAt(ts, 0, "TRUNCATE") && WordAt(ts, 1, "TABLE")) {
		Erase(ts, 1, 2);
		return false;
	}
	return false;
}

} // namespace



Tokens Parenthesized(const Tokens &tokens, idx_t offset) {
	Tokens result;
	result.emplace_back("(", offset, TokenType::OPERATOR);
	Append(result, tokens);
	result.emplace_back(")", offset, TokenType::OPERATOR);
	return result;
}

//! The alias a single table or subquery source is visible under (`ev`, `ev e`, `ev AS e`, `(...) AS e`, `s.ev`), or
//! empty for joins and anything else.
string SourceAlias(const Tokens &source) {
	if (source.empty()) {
		return "";
	}
	int64_t depth = 0;
	for (idx_t k = 0; k < source.size(); k++) {
		if (IsOp(source[k], "(")) {
			depth++;
		} else if (IsOp(source[k], ")")) {
			depth--;
		} else if (depth == 0 && (IsOp(source[k], ",") || WordAt(source, k, "JOIN") || WordAt(source, k, "LATERAL") ||
		                          WordAt(source, k, "TABLESAMPLE") || WordAt(source, k, "PIVOT") ||
		                          WordAt(source, k, "UNPIVOT"))) {
			return "";
		}
	}
	auto &last = source.back();
	bool name = IsWord(last) || (last.type == TokenType::IDENTIFIER && !last.text.empty());
	if (!name || source.size() == 1) {
		return source.size() == 1 && name ? last.text : "";
	}
	return last.text;
}

//! The name a table of a join is visible under (`t`, `s.t`, `t a`, `t AS a`, `(...) AS a`, `VALUES ... v(x, y)`,
//! `range(3) r`), or empty
MatcherToken *TableBindingName(Tokens &factor) {
	if (factor.empty()) {
		return nullptr;
	}
	auto is_name = [](const MatcherToken &t) {
		return (IsWord(t) || (t.type == TokenType::IDENTIFIER && !t.text.empty())) && !IsWord(t, "VALUES");
	};
	auto &last = factor.back();
	if (!IsOp(last, ")")) {
		return is_name(last) ? &last : nullptr;
	}
	// a column alias list or a table function call: the name before the parentheses
	int64_t depth = 0;
	for (idx_t k = factor.size(); k > 0; k--) {
		if (IsOp(factor[k - 1], ")")) {
			depth++;
		} else if (IsOp(factor[k - 1], "(") && --depth == 0) {
			return k >= 2 && is_name(factor[k - 2]) ? &factor[k - 2] : nullptr;
		}
	}
	return nullptr;
}

//! The names of the tables of a join source (`a JOIN b ON ...`, `a, b`), or empty when the source is not such a join,
//! a table has no name, or the join merges columns (USING, NATURAL)
Tokens JoinBindings(const Tokens &source) {
	static const char *JOIN_WORDS[] = {"JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "SEMI", "ANTI"};
	Tokens names;
	idx_t start = 0;
	bool in_condition = false;
	auto close = [&](idx_t end) {
		if (in_condition) {
			return true;
		}
		Tokens factor(source.begin() + NumericCast<int64_t>(start), source.begin() + NumericCast<int64_t>(end));
		while (!factor.empty() && IsWord(factor[0], "LATERAL")) {
			factor.erase(factor.begin());
		}
		auto name = TableBindingName(factor);
		if (!name) {
			return false;
		}
		names.push_back(*name);
		return true;
	};
	int64_t depth = 0;
	for (idx_t k = 0; k < source.size(); k++) {
		if (IsOp(source[k], "(")) {
			depth++;
			continue;
		}
		if (IsOp(source[k], ")")) {
			depth--;
			continue;
		}
		if (depth != 0) {
			continue;
		}
		if (WordAt(source, k, "NATURAL") || WordAt(source, k, "TABLESAMPLE") ||
		    WordAt(source, k, "PIVOT") || WordAt(source, k, "UNPIVOT") || WordAt(source, k, "POSITIONAL") ||
		    WordAt(source, k, "ASOF")) {
			return {};
		}
		if (WordAt(source, k, "ON") || WordAt(source, k, "USING")) {
			// the join condition (USING (k) like ON: each table keeps its own k)
			if (!close(k)) {
				return {};
			}
			in_condition = true;
			continue;
		}
		bool join_word = false;
		for (auto word : JOIN_WORDS) {
			// left(...) / right(...) in a join condition are functions
			join_word = join_word || (WordAt(source, k, word) &&
			                          !(OpAt(source, k + 1, "(") && (IsWord(source[k], "LEFT") || IsWord(source[k], "RIGHT"))));
		}
		if (IsOp(source[k], ",") || join_word) {
			if (!close(k)) {
				return {};
			}
			in_condition = false;
			while (k < source.size() && !IsOp(source[k], ",") && !WordAt(source, k, "JOIN")) {
				k++;
			}
			start = k + 1;
		}
	}
	if (!close(source.size()) || names.size() < 2) {
		return {};
	}
	return names;
}

void NameWindowField(Tokens &ts, idx_t begin, idx_t end, const string &column);

//! The parenthesis at ts[i] is closed before the statement ends
bool ParensClose(const Tokens &ts, idx_t i) {
	int64_t depth = 0;
	auto end = SkipParens(ts, i);
	for (idx_t k = i; k < end; k++) {
		depth += IsOp(ts[k], "(") ? 1 : IsOp(ts[k], ")") ? -1 : 0;
	}
	return depth == 0;
}

//! SELECT x window(t, '1 hour'): the comma is missing, and the column that replaces the call would be the alias of x
void RejectAfterOperand(const Tokens &ts, idx_t call) {
	if (call > 0 && EndsOperand(ts, call - 1) && !WordAt(ts, call - 1, "QUALIFY")) {
		throw ParserException::SyntaxError(string(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '('",
		                                   QueryLocation(ts[call + 1].offset, ts[call + 1].length));
	}
}

//! the same window(...) call in this block's select list, also inside another expression, is the grouping column too (a
//! nested query block has its own windows; Spark does not resolve the call's columns in HAVING and ORDER BY)
bool RewriteSameCalls(Tokens &ts, idx_t from, const Tokens &call_tokens, const Tokens &column) {
	auto same_call = [&](idx_t at, idx_t end) {
		if (at + call_tokens.size() > end || (at > 0 && OpAt(ts, at - 1, "."))) {
			return false;
		}
		for (idx_t m = 0; m < call_tokens.size(); m++) {
			if (!StringUtil::CIEquals(ts[at + m].text, call_tokens[m].text)) {
				return false;
			}
		}
		return true;
	};
	auto collect = [&](idx_t begin, idx_t end) {
		vector<idx_t> calls;
		for (idx_t k = begin; k < end; k++) {
			if (OpAt(ts, k, "(") && (WordAt(ts, k + 1, "SELECT") || WordAt(ts, k + 1, "WITH") || WordAt(ts, k + 1, "FROM"))) {
				k = SkipParens(ts, k) - 1;
			} else if (same_call(k, end)) {
				RejectAfterOperand(ts, k);
				calls.push_back(k);
				k += call_tokens.size() - 1;
			}
		}
		return calls;
	};
	// the select list
	idx_t list_start = 0;
	int64_t level = 0;
	for (idx_t k = from; k > 0; k--) {
		idx_t i = k - 1;
		if (IsOp(ts[i], ")")) {
			level++;
		} else if (IsOp(ts[i], "(")) {
			if (level == 0) {
				list_start = k;
				break;
			}
			level--;
		} else if (level == 0 && WordAt(ts, i, "SELECT")) {
			list_start = k;
			break;
		}
	}
	auto calls = collect(list_start, from);
	for (idx_t k = calls.size(); k-- > 0;) {
		NameWindowField(ts, calls[k], calls[k] + call_tokens.size(), column.back().text);
		Replace(ts, calls[k], calls[k] + call_tokens.size(), column);
	}
	return true;
}

//! The time of an event of session_window(t, gap): a TIMESTAMP_NTZ as it is, another value cast to TIMESTAMP
Tokens SessionEvent(const Tokens &time, idx_t offset) {
	Tokens event = Lex("system . spark . session_event ( system . spark . window_input (", offset);
	Append(event, time);
	Append(event, Lex(", 'session_window' ) , CAST ( system . spark . window_input (", offset));
	Append(event, time);
	Append(event, Lex(", 'session_window' ) AS TIMESTAMP ) )", offset));
	return event;
}

void RenameTumblingWindowCalls(Tokens &ts);

//! The window column of window(t, d[, s[, startTime]]): __spark_window for a tumbling window, the unnested
//! sliding_windows (one row per window) otherwise; durations that are not string / INT / LONG literals are checked
Tokens WindowColumnCall(const vector<Tokens> &args, idx_t offset, bool session = false) {
	if (session) {
		Tokens fn = Lex("__spark_struct_pack ( start :=", offset);
		auto event = SessionEvent(args[0], offset);
		Append(fn, event);
		Append(fn, Lex(", \"end\" := ", offset));
		Append(fn, event);
		Append(fn, Lex("+ CAST ( system . spark . session_gap (", offset));
		Append(fn, args[1]);
		Append(fn, Lex(") AS INTERVAL ) )", offset));
		return fn;
	}
	Tokens fn = Lex(args.size() <= 2 ? "system . spark . __spark_window (" : "__spark_unnest ( system . spark . sliding_windows (", offset);
	for (idx_t a = 0; a < args.size(); a++) {
		if (a > 0) {
			fn.emplace_back(",", offset, TokenType::OPERATOR);
		}
		// TimeWindow.parseExpression takes a duration that is a string, INT or LONG literal: NULL, an INTERVAL
		// literal, a CAST or a fractional number is _LEGACY_ERROR_TEMP_1207 (live 3.5.10), raised by
		// window_duration_check in spark_strict
		auto &arg = args[a];
		bool invalid = a > 0 && !arg.empty() &&
		               (IsWord(arg[0], "NULL") || IsWord(arg[0], "INTERVAL") || IsWord(arg[0], "CAST") ||
		                (arg.size() == 1 && arg[0].type == TokenType::NUMBER_LITERAL &&
		                 arg[0].text.find_first_of(".eE") != string::npos));
		bool typed = false;
		for (idx_t k = 0; a > 0 && k < arg.size() && !invalid; k++) {
			// literals the earlier rewrites turned into calls: an INTERVAL literal, 1.5D / 5F, and a SMALLINT or
			// TINYINT literal (5S, 5Y: IntegerLiteral matches INT only)
			typed = typed || IsWord(arg[k], "typed_literal");
			invalid = IsWord(arg[k], "interval_typed") || IsWord(arg[k], "floating_literal") ||
			          (typed && (IsWord(arg[k], "SMALLINT") || IsWord(arg[k], "TINYINT")));
		}
		if (invalid) {
			Append(fn, Lex("system . spark . window_duration_check (", offset));
		}
		if (a == 0) {
			// window(window(t, '1 hour'), '2 hours'): the inner window is a function of its row
			Tokens time = arg;
			RenameTumblingWindowCalls(time);
			Append(fn, time);
		} else {
			Append(fn, arg);
		}
		if (invalid) {
			fn.emplace_back(")", offset, TokenType::OPERATOR);
		}
	}
	fn.emplace_back(")", offset, TokenType::OPERATOR);
	if (args.size() > 2) {
		fn.emplace_back(")", offset, TokenType::OPERATOR);
	}
	return fn;
}

//! window(...).start as a whole select item is named window.start (a field of the column `window`)
void NameWindowField(Tokens &ts, idx_t begin, idx_t end, const string &column) {
	bool item = begin > 0 && (OpAt(ts, begin - 1, ",") || WordAt(ts, begin - 1, "SELECT") || WordAt(ts, begin - 1, "DISTINCT")) &&
	            OpAt(ts, end, ".") && end + 1 < ts.size() &&
	            (end + 2 >= ts.size() || IsEnd(ts[end + 2]) || OpAt(ts, end + 2, ",") || OpAt(ts, end + 2, ")") ||
	             WordAt(ts, end + 2, "FROM"));
	if (item) {
		auto offset = ts[begin].offset;
		auto field = ts[end + 1].text;
		if (!field.empty() && (field[0] == '"' || field[0] == '`')) {
			field = field.substr(1, field.size() - 2);
		}
		auto name = column.substr(0, column.size() - 1) + "." + field + "\"";
		Replace(ts, end + 2, end + 2, {MatcherToken("AS", offset, TokenType::KEYWORD), MatcherToken(name, offset, TokenType::IDENTIFIER)});
	}
}

[[noreturn]] void ThrowMultipleTimeWindows() {
	throw BinderException("[_LEGACY_ERROR_TEMP_1039] Multiple time/session window expressions would result in a "
	                      "cartesian product of rows, therefore they are currently not supported.");
}

//! The added window column where the query uses its call: qualified when the call's own time is a column `window`
Tokens WindowColumnReference(const string &column, const Tokens &time, idx_t offset) {
	Tokens result;
	for (auto &token : time) {
		if (IsWord(token, "window") || IsWord(token, "session_window")) {
			result = Lex("__spark_w .", offset);
			break;
		}
	}
	result.emplace_back(column, offset, TokenType::IDENTIFIER);
	return result;
}

//! GROUP BY ..., window(ts, ...) / session_window(ts, gap): Spark adds a struct column named `window` /
//! `session_window`. The FROM source of that query block becomes a subquery computing the column (sliding
//! windows emit one row per window, sessions merge overlapping gaps per group), and the call in GROUP BY
//! becomes a reference to the column.
bool RewriteGroupingWindow(Tokens &ts) {
	for (idx_t g = 0; g + 1 < ts.size(); g++) {
		if (!WordAt(ts, g, "GROUP") || !WordAt(ts, g + 1, "BY")) {
			continue;
		}
		auto group_end = ClauseEnd(ts, g + 2, QUERY_CLAUSES);
		// the grouping items
		vector<pair<idx_t, idx_t>> items;
		idx_t item_start = g + 2;
		int64_t depth = 0;
		for (idx_t k = g + 2; k <= group_end; k++) {
			if (k < group_end && IsOp(ts[k], "(")) {
				depth++;
			} else if (k < group_end && IsOp(ts[k], ")")) {
				depth--;
			}
			if (k == group_end || (depth == 0 && IsOp(ts[k], ","))) {
				items.emplace_back(item_start, k);
				item_start = k + 1;
			}
		}
		idx_t call = DConstants::INVALID_INDEX;
		string kind;
		for (auto &item : items) {
			if (item.second - item.first >= 3 && (IsWord(ts[item.first], "window") || IsWord(ts[item.first], "session_window")) &&
			    OpAt(ts, item.first + 1, "(") && SkipParens(ts, item.first + 1) == item.second) {
				auto same = call != DConstants::INVALID_INDEX && item.second - item.first == SkipParens(ts, call + 1) - call;
				for (idx_t k = item.first; same && k < item.second; k++) {
					same = StringUtil::CIEquals(ts[k].text, ts[call + k - item.first].text);
				}
				if (call != DConstants::INVALID_INDEX && !same) {
					ThrowMultipleTimeWindows();
				}
				call = item.first;
				kind = StringUtil::Lower(ts[item.first].text);
			}
		}
		if (call == DConstants::INVALID_INDEX || !ParensClose(ts, call + 1)) {
			continue; // (an unclosed call is left to the parser's syntax error)
		}
		auto offset = ts[call].offset;
		auto call_end = SkipParens(ts, call + 1);
		auto args = CallArguments(ts, call + 1, call_end);
		Tokens call_tokens(ts.begin() + NumericCast<int64_t>(call), ts.begin() + NumericCast<int64_t>(call_end));
		// the FROM / WHERE of this block: the nearest FROM before GROUP BY at the same depth
		idx_t from = DConstants::INVALID_INDEX, where = DConstants::INVALID_INDEX;
		depth = 0;
		for (idx_t k = g; k > 0; k--) {
			idx_t i = k - 1;
			if (IsOp(ts[i], ")")) {
				depth++;
			} else if (IsOp(ts[i], "(")) {
				if (depth == 0) {
					break;
				}
				depth--;
			} else if (depth == 0 && WordAt(ts, i, "WHERE") && where == DConstants::INVALID_INDEX) {
				where = i;
			} else if (depth == 0 && WordAt(ts, i, "FROM")) {
				from = i;
				break;
			}
		}
		if (from == DConstants::INVALID_INDEX) {
			return false;
		}
		idx_t source_end = where != DConstants::INVALID_INDEX ? where : g;
		Tokens source(ts.begin() + NumericCast<int64_t>(from + 1), ts.begin() + NumericCast<int64_t>(source_end));
		Tokens condition;
		if (where != DConstants::INVALID_INDEX) {
			condition.assign(ts.begin() + NumericCast<int64_t>(where), ts.begin() + NumericCast<int64_t>(g));
		}
		auto column = string("\"") + kind + "\"";
		auto alias = SourceAlias(source);
		auto bindings = alias.empty() && kind == "session_window" ? JoinBindings(source) : Tokens();
		bool using_join = false;
		for (auto &token : source) {
			using_join = using_join || IsWord(token, "USING");
		}
		if (using_join && !bindings.empty()) {
			// JOIN ... USING: the joined tables are kept only when the query qualifies a column with one of them
			// (b.s); else the source stays one derived table, where the USING column is not ambiguous (k)
			bool qualified = false;
			for (idx_t k = 0; k + 1 < ts.size() && !qualified; k++) {
				if (k > from && k < source_end) {
					continue;
				}
				for (auto &binding : bindings) {
					qualified = qualified || (StringUtil::CIEquals(ts[k].text, binding.text) && OpAt(ts, k + 1, "."));
				}
			}
			if (!qualified) {
				bindings.clear();
			}
		}
		Tokens subquery = Lex("( SELECT * ,", offset);
		if (kind == "window") {
			// tumbling and sliding windows: the window column comes from a lateral join, so the source (and its
			// aliases) stays as it is; rows without a window are dropped by the WHERE
			Tokens fn = WindowColumnCall(args, offset);
			auto reference = WindowColumnReference(column, args.empty() ? Tokens() : args[0], offset);
			Tokens replacement = source;
			Append(replacement, Lex(", LATERAL ( SELECT", offset));
			Append(replacement, fn);
			replacement.emplace_back("AS", offset, TokenType::KEYWORD);
			replacement.emplace_back(column, offset, TokenType::IDENTIFIER);
			Append(replacement, Lex(") AS __spark_w WHERE", offset));
			if (where != DConstants::INVALID_INDEX) {
				Tokens user_condition(ts.begin() + NumericCast<int64_t>(where + 1), ts.begin() + NumericCast<int64_t>(g));
				Append(replacement, Parenthesized(user_condition, offset));
				Append(replacement, Lex("AND", offset));
			}
			Append(replacement, reference);
			Append(replacement, Lex(". start IS NOT NULL AND", offset));
			Append(replacement, reference);
			Append(replacement, Lex(". \"end\" IS NOT NULL", offset));
			Replace(ts, call, call_end, reference);
			Replace(ts, from + 1, g, replacement);
			return RewriteSameCalls(ts, from, call_tokens, reference);
		} else {
			if (args.size() != 2) {
				return false;
			}
			// partition by the other grouping keys
			Tokens partition;
			for (auto &item : items) {
				if (item.first == call) {
					continue;
				}
				if (!partition.empty()) {
					partition.emplace_back(",", offset, TokenType::OPERATOR);
				}
				partition.insert(partition.end(), ts.begin() + NumericCast<int64_t>(item.first),
				                 ts.begin() + NumericCast<int64_t>(item.second));
			}
			auto over = [&](const char *rest) {
				Tokens t = Lex("OVER (", offset);
				if (!partition.empty()) {
					Append(t, Lex("PARTITION BY", offset));
					Append(t, partition);
				}
				Append(t, Lex(rest, offset));
				t.emplace_back(")", offset, TokenType::OPERATOR);
				return t;
			};
			Tokens event = SessionEvent(args[0], offset);
			Tokens event_end = Parenthesized(event, offset);
			event_end.emplace_back("+", offset, TokenType::OPERATOR);
			Tokens gap = Lex("CAST ( system . spark . session_gap (", offset);
			Append(gap, args[1]);
			Append(gap, Lex(") AS INTERVAL )", offset));
			Append(event_end, gap);
			if (!bindings.empty()) {
				// a join: the levels below cannot keep the joined tables' names, so level 0 computes the user's
				// expressions once and carries each table's row (re-exposed under its name after the last level)
				Tokens level0 = Lex("( SELECT", offset);
				for (idx_t b = 0; b < bindings.size(); b++) {
					// the row as a struct (a bare name could be a column of the same name)
					Append(level0, Lex("__spark_struct_pack (", offset));
					level0.push_back(bindings[b]);
					Append(level0, Lex(". * ) AS __spark_t" + to_string(b) + " ,", offset));
				}
				Append(level0, event);
				Append(level0, Lex("AS __spark_event ,", offset));
				Append(level0, gap);
				Append(level0, Lex("AS __spark_gap", offset));
				Tokens keys;
				idx_t key = 0;
				for (auto &item : items) {
					if (item.first == call) {
						continue;
					}
					auto key_name = "__spark_p" + to_string(key++);
					level0.emplace_back(",", offset, TokenType::OPERATOR);
					level0.insert(level0.end(), ts.begin() + NumericCast<int64_t>(item.first),
					              ts.begin() + NumericCast<int64_t>(item.second));
					Append(level0, Lex("AS " + key_name, offset));
					if (!keys.empty()) {
						keys.emplace_back(",", offset, TokenType::OPERATOR);
					}
					Append(keys, Lex(key_name, offset));
				}
				level0.emplace_back("FROM", offset, TokenType::KEYWORD);
				Append(level0, source);
				Append(level0, condition);
				Append(level0, Lex(") AS __spark_source", offset));
				source = level0;
				condition.clear();
				partition = keys;
				event = Lex("__spark_event", offset);
				event_end = Parenthesized(event, offset);
				Append(event_end, Lex("+ __spark_gap", offset));
			}
			// (SessionWindowing drops an event whose own window is empty: a gap of 0 or less)
			Tokens nonempty = Parenthesized(event_end, offset);
			nonempty.emplace_back(">", offset, TokenType::OPERATOR);
			Append(nonempty, event);
			if (condition.empty()) {
				condition = Lex("WHERE", offset);
			} else {
				Tokens user_condition(condition.begin() + 1, condition.end());
				condition = Lex("WHERE", offset);
				Append(condition, Parenthesized(user_condition, offset));
				Append(condition, Lex("AND", offset));
			}
			Append(condition, nonempty);
			// level 1: does this event start a new session?
			Tokens level1 = Lex("( SELECT * , __spark_event AS __spark_ts , CASE WHEN __spark_event < max (", offset);
			level1 = Lex("( SELECT * , CASE WHEN", offset);
			Append(level1, event);
			Append(level1, Lex("<= max (", offset));
			Append(level1, event_end);
			level1.emplace_back(")", offset, TokenType::OPERATOR);
			Tokens order_by = Lex("ORDER BY", offset);
			Append(order_by, event);
			auto prev = over("");
			prev.pop_back();
			Append(prev, order_by);
			Append(prev, Lex("ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING )", offset));
			Append(level1, prev);
			Append(level1, Lex("THEN 0 ELSE 1 END AS __spark_new_session FROM", offset));
			Append(level1, source);
			Append(level1, condition);
			level1.emplace_back(")", offset, TokenType::OPERATOR);
			if (!alias.empty()) {
				// every level keeps the source's alias, so the user's expressions (e.ts) resolve at each one
				Append(level1, Lex("AS", offset));
				level1.emplace_back(alias, offset, TokenType::IDENTIFIER);
			}
			// level 2: session numbers
			Tokens level2 = Lex("( SELECT * , sum ( __spark_new_session )", offset);
			auto running = over("");
			running.pop_back();
			Append(running, order_by);
			Append(running, Lex("ROWS UNBOUNDED PRECEDING )", offset));
			Append(level2, running);
			Append(level2, Lex("AS __spark_session FROM", offset));
			Append(level2, level1);
			level2.emplace_back(")", offset, TokenType::OPERATOR);
			if (!alias.empty()) {
				Append(level2, Lex("AS", offset));
				level2.emplace_back(alias, offset, TokenType::IDENTIFIER);
			}
			// level 3: the session window struct
			if (!partition.empty()) {
				partition.emplace_back(",", offset, TokenType::OPERATOR);
			}
			partition.emplace_back("__spark_session", offset, TokenType::IDENTIFIER);
			Append(subquery, Lex("__spark_struct_pack ( start := min (", offset));
			Append(subquery, event);
			subquery.emplace_back(")", offset, TokenType::OPERATOR);
			Append(subquery, over(""));
			Append(subquery, Lex(", \"end\" := max (", offset));
			Append(subquery, event_end);
			subquery.emplace_back(")", offset, TokenType::OPERATOR);
			Append(subquery, over(""));
			Append(subquery, Lex(") AS", offset));
			subquery.emplace_back(column, offset, TokenType::IDENTIFIER);
			subquery.emplace_back("FROM", offset, TokenType::KEYWORD);
			Append(subquery, level2);
		}
		subquery.emplace_back(")", offset, TokenType::OPERATOR);
		// Spark drops rows whose window is NULL (a NULL / unparsable time, an invalid gap duration)
		Tokens filtered = Lex("( SELECT * FROM", offset);
		Append(filtered, subquery);
		Append(filtered, Lex("AS __spark_unfiltered WHERE", offset));
		filtered.emplace_back(column, offset, TokenType::IDENTIFIER);
		Append(filtered, Lex(". start IS NOT NULL AND", offset));
		filtered.emplace_back(column, offset, TokenType::IDENTIFIER);
		Append(filtered, Lex(". \"end\" IS NOT NULL )", offset));
		subquery = filtered;
		// the subquery takes the source's alias, so references like tab.a keep working
		Append(subquery, Lex("AS", offset));
		subquery.emplace_back(alias.empty() ? "__spark_windowed" : alias, offset, TokenType::IDENTIFIER);
		for (idx_t b = 0; b < bindings.size(); b++) {
			// a joined table again under its name, from the row carried through the levels
			Append(subquery, Lex(", LATERAL ( SELECT __spark_unnest ( __spark_windowed . __spark_t" + to_string(b) +
			                         " ) ) AS",
			                     offset));
			subquery.push_back(bindings[b]);
		}
		// GROUP BY ..., "window" ; FROM (subquery) ; WHERE moved into the subquery
		Replace(ts, call, call_end, {MatcherToken(column, offset, TokenType::IDENTIFIER)});
		if (where != DConstants::INVALID_INDEX) {
			Erase(ts, where, g);
		}
		Replace(ts, from + 1, source_end, subquery);
		return RewriteSameCalls(ts, from, call_tokens, {MatcherToken(column, offset, TokenType::IDENTIFIER)});
	}
	return false;
}

//! SELECT ..., window(t, d, s[, startTime]) ... FROM src [WHERE c] without GROUP BY: Spark's TimeWindowing expands each
//! row into one row per sliding window that contains t (Expand + Filter), so the FROM source gets the same lateral
//! window column as the grouping rewrite and the call becomes a reference to it. One window() call per block (Spark
//! rejects several); a tumbling window (two arguments) stays a function of its row.
bool RewriteSelectWindow(Tokens &ts) {
	for (idx_t sel = 0; sel < ts.size(); sel++) {
		if (!WordAt(ts, sel, "SELECT")) {
			continue;
		}
		// the select list ends at this block's FROM
		idx_t from = DConstants::INVALID_INDEX, list_end = ts.size();
		bool nested_select = false;
		int64_t depth = 0;
		for (idx_t k = sel + 1; k < ts.size(); k++) {
			if (IsOp(ts[k], "(")) {
				depth++;
			} else if (IsOp(ts[k], ")")) {
				if (depth == 0) {
					list_end = k;
					break;
				}
				depth--;
			} else if (depth == 0 && WordAt(ts, k, "FROM")) {
				from = k;
				break;
			} else if (depth == 0 && WordAt(ts, k, "SELECT")) {
				nested_select = true;
				break;
			} else if (IsEnd(ts[k])) {
				list_end = k;
				break;
			} else if (depth == 0 && ts[k].type == TokenType::KEYWORD && !OpAt(ts, k + 1, "(")) {
				// (a clause keyword; window( is the call)
				bool clause = false;
				for (auto word : QUERY_CLAUSES) {
					clause = clause || WordAt(ts, k, word);
				}
				// (... AS window, ...: the name of a column)
				clause = clause && !(WordAt(ts, k, "WINDOW") && !WordAt(ts, k + 2, "AS"));
				if (clause) {
					list_end = k;
					break;
				}
			}
		}
		if (nested_select) {
			continue;
		}
		bool one_row = from == DConstants::INVALID_INDEX;
		if (one_row) {
			// no FROM: Spark's one-row relation
			from = list_end;
		}
		auto source_end = one_row ? from : ClauseEnd(ts, from + 1, QUERY_CLAUSES);
		idx_t where = DConstants::INVALID_INDEX, block_end = source_end;
		if (source_end < ts.size() && WordAt(ts, source_end, "WHERE")) {
			where = source_end;
			block_end = ClauseEnd(ts, where + 1, QUERY_CLAUSES);
		}
		vector<idx_t> calls;
		vector<string> distinct_calls;
		auto collect = [&](idx_t begin, idx_t end) {
			for (idx_t k = begin; k + 1 < end; k++) {
				if (OpAt(ts, k, "(") && (WordAt(ts, k + 1, "SELECT") || WordAt(ts, k + 1, "WITH") || WordAt(ts, k + 1, "FROM"))) {
					// a nested query block is rewritten on its own
					k = SkipParens(ts, k) - 1;
					continue;
				}
				if ((IsWord(ts[k], "window") || IsWord(ts[k], "session_window")) && OpAt(ts, k + 1, "(") &&
				    ParensClose(ts, k + 1) && !(k > 0 && OpAt(ts, k - 1, "."))) {
					RejectAfterOperand(ts, k);
					string text;
					for (idx_t m = k; m < SkipParens(ts, k + 1); m++) {
						text += StringUtil::Lower(ts[m].text) + " ";
					}
					if (std::find(distinct_calls.begin(), distinct_calls.end(), text) == distinct_calls.end()) {
						distinct_calls.push_back(text);
					}
					calls.push_back(k);
					k = SkipParens(ts, k + 1) - 1;
				}
			}
		};
		collect(sel + 1, from);
		if (where != DConstants::INVALID_INDEX) {
			collect(where + 1, block_end);
		}
		// ORDER BY and the other clauses after WHERE, up to the block's end
		idx_t tail_end = block_end;
		while (!one_row && tail_end < ts.size() && !IsEnd(ts[tail_end]) && !OpAt(ts, tail_end, ")") &&
		       !WordAt(ts, tail_end, "UNION") && !WordAt(ts, tail_end, "INTERSECT") && !WordAt(ts, tail_end, "EXCEPT") &&
		       !WordAt(ts, tail_end, "MINUS")) {
			tail_end = OpAt(ts, tail_end, "(") ? SkipParens(ts, tail_end) : tail_end + 1;
		}
		collect(block_end, tail_end);
		if (distinct_calls.size() > 1) {
			// TimeWindowing: one window expression per query block
			ThrowMultipleTimeWindows();
		}
		if (distinct_calls.size() != 1) {
			continue;
		}
		auto call = calls[0];
		bool session = IsWord(ts[call], "session_window");
		auto call_size = SkipParens(ts, call + 1) - call;
		auto args = CallArguments(ts, call + 1, call + call_size);
		if (session ? args.size() != 2 : args.size() < 2 || args.size() > 4) {
			continue;
		}
		if (block_end < ts.size() && (WordAt(ts, block_end, "GROUP") || WordAt(ts, block_end, "LATERAL"))) {
			continue;
		}
		auto offset = ts[call].offset;
		const string column = session ? "\"session_window\"" : "\"window\"";
		auto reference = WindowColumnReference(column, args[0], offset);
		Tokens replacement = one_row ? Lex("FROM ( SELECT 1 ) AS __spark_one", offset)
		                             : Tokens(ts.begin() + NumericCast<int64_t>(from + 1),
		                                      ts.begin() + NumericCast<int64_t>(source_end));
		Append(replacement, Lex(", LATERAL ( SELECT", offset));
		Append(replacement, WindowColumnCall(args, offset, session));
		replacement.emplace_back("AS", offset, TokenType::KEYWORD);
		replacement.emplace_back(column, offset, TokenType::IDENTIFIER);
		Append(replacement, Lex(") AS __spark_w WHERE", offset));
		if (where != DConstants::INVALID_INDEX) {
			Tokens condition;
			for (idx_t k = where + 1; k < block_end; k++) {
				if (std::find(calls.begin(), calls.end(), k) != calls.end()) {
					Append(condition, reference);
					k += call_size - 1;
				} else {
					condition.push_back(ts[k]);
				}
			}
			Append(replacement, Parenthesized(condition, offset));
			Append(replacement, Lex("AND", offset));
		}
		Append(replacement, reference);
		if (session) {
			// (a gap of 0 or less has no window)
			Append(replacement, Lex(". \"end\" >", offset));
			Append(replacement, reference);
			Append(replacement, Lex(". start", offset));
		} else {
			Append(replacement, Lex(". start IS NOT NULL AND", offset));
			Append(replacement, reference);
			Append(replacement, Lex(". \"end\" IS NOT NULL", offset));
		}
		for (idx_t k = calls.size(); k-- > 0;) {
			if (calls[k] >= block_end) {
				Replace(ts, calls[k], calls[k] + call_size, reference);
			}
		}
		// the source (after the calls) first, so that the calls' indexes stay valid
		Replace(ts, one_row ? from : from + 1, block_end, replacement);
		for (idx_t k = calls.size(); k-- > 0;) {
			if (calls[k] < from) {
				NameWindowField(ts, calls[k], calls[k] + call_size, column);
				Replace(ts, calls[k], calls[k] + call_size, reference);
			}
		}
		return true;
	}
	return false;
}

//! References to the `window` / `session_window` column: quote the name (a keyword in DuckDB), and name
//! SELECT window.start columns after the field like Spark does
void RewriteWindowColumn(Tokens &ts) {
	while (RewriteGroupingWindow(ts)) {
	}
	while (RewriteSelectWindow(ts)) {
	}
	for (idx_t i = 0; i < ts.size(); i++) {
		if (!(IsWord(ts[i], "window") || IsWord(ts[i], "session_window")) || OpAt(ts, i + 1, "(") ||
		    (i > 0 && OpAt(ts, i - 1, "."))) {
			continue;
		}
		// WINDOW w AS (...) is the window clause, not the column
		bool column_like = OpAt(ts, i + 1, ".") || OpAt(ts, i + 1, ",") || OpAt(ts, i + 1, ")") ||
		                   WordAt(ts, i + 1, "FROM") || i + 1 >= ts.size() || IsEnd(ts[i + 1]);
		if (!column_like) {
			continue;
		}
		auto offset = ts[i].offset;
		auto column = string("\"") + StringUtil::Lower(ts[i].text) + "\"";
		bool field_projection = i > 0 && (OpAt(ts, i - 1, ",") || WordAt(ts, i - 1, "SELECT")) && OpAt(ts, i + 1, ".") &&
		                        i + 2 < ts.size() && IsWord(ts[i + 2]) &&
		                        (OpAt(ts, i + 3, ",") || WordAt(ts, i + 3, "FROM"));
		if (field_projection) {
			auto field = ts[i + 2];
			Replace(ts, i + 3, i + 3, {MatcherToken("AS", offset, TokenType::KEYWORD), field});
		}
		if (i + 2 < ts.size() && OpAt(ts, i + 1, ".") && IsWord(ts[i + 2], "end")) {
			ts[i + 2] = MatcherToken("\"end\"", ts[i + 2].offset, TokenType::IDENTIFIER);
		}
		ts[i] = MatcherToken(column, offset, TokenType::IDENTIFIER);
	}
}

//! The items of a comma-separated list between tokens [start, end) at parenthesis depth 0, as [begin, end) ranges
vector<pair<idx_t, idx_t>> SplitTopLevel(const Tokens &ts, idx_t start, idx_t end) {
	vector<pair<idx_t, idx_t>> items;
	idx_t item = start;
	for (idx_t k = start; k < end; k++) {
		if (OpAt(ts, k, "(")) {
			k = SkipParens(ts, k) - 1;
		} else if (OpAt(ts, k, ",")) {
			items.emplace_back(item, k);
			item = k + 1;
		}
	}
	if (item < end) {
		items.emplace_back(item, end);
	}
	return items;
}

Tokens PivotKey(const Tokens &ts, idx_t begin, idx_t end) {
	auto offset = ts[begin].offset;
	Tokens result = Lex("system . spark . pivot_key (", offset);
	result.insert(result.end(), ts.begin() + NumericCast<int64_t>(begin), ts.begin() + NumericCast<int64_t>(end));
	result.emplace_back(")", offset, TokenType::OPERATOR);
	return result;
}

//! The key of a pivot value; a tuple value of a struct pivot column ((1, 'a')) is Spark's struct of its fields
//! (DuckDB's PIVOT would read the tuple as the values of several pivot columns)
Tokens PivotValueKey(const Tokens &ts, idx_t begin, idx_t end) {
	if (OpAt(ts, begin, "(") && SkipParens(ts, begin) == end && SplitTopLevel(ts, begin + 1, end - 1).size() > 1) {
		Tokens tuple = Lex("struct", ts[begin].offset);
		tuple.insert(tuple.end(), ts.begin() + NumericCast<int64_t>(begin), ts.begin() + NumericCast<int64_t>(end));
		return PivotKey(tuple, 0, tuple.size());
	}
	return PivotKey(ts, begin, end);
}

//! PIVOT (... FOR col IN (v AS a, ...)): Spark casts each value to the column's type and compares values; DuckDB
//! compares their texts (1.00 is not 1). Both sides are compared through pivot_key, a canonical text of the value.
//! `ts[for_idx]` is FOR; returns the new end of the PIVOT clause.
idx_t RewritePivotValues(Tokens &ts, idx_t for_idx, idx_t end) {
	idx_t in_idx = for_idx + 1;
	while (in_idx < end && !WordAt(ts, in_idx, "IN")) {
		in_idx = OpAt(ts, in_idx, "(") ? SkipParens(ts, in_idx) : in_idx + 1;
	}
	if (in_idx >= end || !OpAt(ts, in_idx + 1, "(")) {
		return end;
	}
	auto list_end = SkipParens(ts, in_idx + 1); // after ')'
	for (idx_t k = for_idx + 1; k < in_idx; k++) {
		if (WordAt(ts, k, "TRUE") || WordAt(ts, k, "FALSE") || WordAt(ts, k, "NULL")) {
			QuoteName(ts, k); // (the pivot column is a name)
		}
	}
	bool multi = OpAt(ts, for_idx + 1, "(") && SkipParens(ts, for_idx + 1) == in_idx;
	// the values, last first so earlier positions stay valid
	auto values = SplitTopLevel(ts, in_idx + 2, list_end - 1);
	for (auto it = values.rbegin(); it != values.rend(); ++it) {
		idx_t vbegin = it->first, vend = it->second;
		// the alias: `AS name`, or a bare name after a single literal token
		idx_t expr_end = vend;
		for (idx_t k = vbegin; k < vend; k++) {
			if (OpAt(ts, k, "(")) {
				k = SkipParens(ts, k) - 1;
			} else if (WordAt(ts, k, "AS")) {
				expr_end = k;
				break;
			}
		}
		if (expr_end == vend && vend - vbegin == 2 &&
		    (IsWord(ts[vend - 1]) || StringUtil::StartsWith(ts[vend - 1].text, "`")) &&
		    (ts[vbegin].type == TokenType::NUMBER_LITERAL || ts[vbegin].type == TokenType::STRING_LITERAL)) {
			expr_end = vend - 1;
		}
		if (expr_end == vbegin) {
			continue;
		}
		Tokens replacement;
		if (multi && OpAt(ts, vbegin, "(") && SkipParens(ts, vbegin) == expr_end) {
			auto parts = SplitTopLevel(ts, vbegin + 1, expr_end - 1);
			replacement.emplace_back("(", ts[vbegin].offset, TokenType::OPERATOR);
			for (idx_t p = 0; p < parts.size(); p++) {
				if (p) {
					replacement.emplace_back(",", ts[vbegin].offset, TokenType::OPERATOR);
				}
				Append(replacement, PivotValueKey(ts, parts[p].first, parts[p].second));
			}
			replacement.emplace_back(")", ts[vbegin].offset, TokenType::OPERATOR);
		} else {
			replacement = PivotValueKey(ts, vbegin, expr_end);
		}
		auto old_size = expr_end - vbegin;
		Replace(ts, vbegin, expr_end, replacement);
		end = end + replacement.size() - old_size;
	}
	// the pivot column(s)
	if (multi) {
		auto close = SkipParens(ts, for_idx + 1);
		auto parts = SplitTopLevel(ts, for_idx + 2, close - 1);
		for (auto it = parts.rbegin(); it != parts.rend(); ++it) {
			auto replacement = PivotKey(ts, it->first, it->second);
			auto old_size = it->second - it->first;
			Replace(ts, it->first, it->second, replacement);
			end = end + replacement.size() - old_size;
		}
	} else {
		auto replacement = PivotKey(ts, for_idx + 1, in_idx);
		auto old_size = in_idx - (for_idx + 1);
		Replace(ts, for_idx + 1, in_idx, replacement);
		end = end + replacement.size() - old_size;
	}
	return end;
}

void RewritePivotClauses(Tokens &ts, bool strict) {
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		if (!WordAt(ts, i, "PIVOT") || !OpAt(ts, i + 1, "(")) {
			continue;
		}
		auto end = SkipParens(ts, i + 1);
		for (idx_t k = i + 2; k < end; k++) {
			if (WordAt(ts, k, "FOR")) {
				for (idx_t dot = k + 1; strict && dot < end && !WordAt(ts, dot, "IN"); dot++) {
					if (OpAt(ts, dot, ".")) {
						throw ParserException(QueryLocation(ts[dot].offset, 1),
						                      "[PARSE_SYNTAX_ERROR] Syntax error at or near '.'."); // (plain names only)
					}
				}
				end = RewritePivotValues(ts, k, end);
				break;
			}
		}
	}
}

void RenameTumblingWindowCalls(Tokens &ts) {
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		if (IsWord(ts[i], "window") && OpAt(ts, i + 1, "(") && !(i > 0 && OpAt(ts, i - 1, ".")) &&
		    CallArguments(ts, i + 1, SkipParens(ts, i + 1)).size() == 2) {
			Replace(ts, i, i + 1, Lex("system . spark . __spark_window", ts[i].offset));
			i += 4;
		}
	}
}

//! window(...) is a function in Spark but a reserved word in DuckDB's grammar
void RenameWindowCalls(Tokens &ts) {
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		if (IsWord(ts[i], "window") && OpAt(ts, i + 1, "(") && !(i > 0 && OpAt(ts, i - 1, "."))) {
			// qualified: a window() the grouping rewrite did not handle (e.g. in a subquery) still resolves
			auto replacement = Lex("system . spark . __spark_window", ts[i].offset);
			Replace(ts, i, i + 1, replacement);
			i += replacement.size() - 1;
		}
	}
}

//! The value of a partition spec at [begin, end) as Spark's grammar has it: a constant. A date or timestamp literal is
//! replaced by the text of its value
void CheckPartitionValue(Tokens &ts, idx_t &begin, idx_t &end) {
	auto syntax_error = [&](idx_t k) {
		throw ParserException::SyntaxError(string(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '" + ts[k].text + "'",
		                                   QueryLocation(ts[k].offset, ts[k].length));
	};
	auto is_string = [&](idx_t k) {
		return ts[k].type == TokenType::STRING_LITERAL || (!ts[k].text.empty() && ts[k].text[0] == '"');
	};
	if (begin == end) {
		syntax_error(end);
	}
	auto &first = ts[begin];
	if (IsWord(first, "DEFAULT") && end == begin + 1) {
		throw ParserException(QueryLocation(first.offset, first.length),
		                      "[REF_DEFAULT_VALUE_IS_NOT_ALLOWED_IN_PARTITION] References to DEFAULT column values are not "
		                      "allowed within the PARTITION clause.");
	}
	if (is_string(begin)) {
		bool empty = true;
		for (idx_t k = begin; k < end; k++) {
			if (!is_string(k)) {
				syntax_error(k);
			}
			empty = empty && (ts[k].text.size() == 2 || StringUtil::CIEquals(ts[k].text, "x''"));
		}
		if (empty) {
			throw BinderException(QueryLocation(first.offset, first.length),
			                      "[_LEGACY_ERROR_TEMP_1076] Partition spec is invalid. The spec contains an empty partition "
			                      "column value.");
		}
		return;
	}
	if (IsOp(first, "?") || IsOp(first, ":") || IsOp(first, "$") || first.text[0] == '$' || first.text[0] == ':' || first.text[0] == '?') {
		return; // (a parameter)
	}
	idx_t number = IsOp(first, "-") ? begin + 1 : begin;
	if (number < end && ts[number].type == TokenType::NUMBER_LITERAL) {
		// (a suffix may be its own token: 1 L is none)
		for (idx_t k = number + 1; k < end; k++) {
			if (ts[k].offset != ts[k - 1].offset + ts[k - 1].length || IsOp(ts[k], "+") || IsOp(ts[k], "-") || IsOp(ts[k], "(")) {
				syntax_error(k);
			}
		}
		return;
	}
	if (!IsWord(first)) {
		syntax_error(begin);
	}
	if (IsWord(first, "INTERVAL") && end > begin + 1) {
		throw NotImplementedException("[UNSUPPORTED_FEATURE] An interval literal as the value of a partition column");
	}
	if (end == begin + 1) {
		if (!IsWord(first, "NULL") && !IsWord(first, "TRUE") && !IsWord(first, "FALSE") &&
		    !(first.text.size() > 2 && first.text.back() == '\'')) { // (X'41' as one token)
			syntax_error(end);
		}
		return;
	}
	if (!is_string(begin + 1) || end > begin + 2) {
		syntax_error(is_string(begin + 1) ? begin + 2 : begin + 1);
	}
	bool date = IsWord(first, "DATE");
	static const case_insensitive_set_t TYPED = {"DATE", "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "X", "R"};
	if (!TYPED.count(first.text)) {
		throw ParserException(QueryLocation(first.offset, first.length),
		                      "[UNSUPPORTED_TYPED_LITERAL] Literals of the type \"" + StringUtil::Upper(first.text) +
		                          "\" are not supported. Supported types are \"DATE\", \"TIMESTAMP_NTZ\", "
		                          "\"TIMESTAMP_LTZ\", \"TIMESTAMP\", \"INTERVAL\", \"X\".");
	}
	if ((!date && !IsWord(first, "TIMESTAMP") && !IsWord(first, "TIMESTAMP_NTZ") && !IsWord(first, "TIMESTAMP_LTZ")) ||
	    (lex_flags & SPARK_LEX_KEEP_PARTITION_SPEC)) {
		return;
	}
	auto text = LiteralText(ts[begin + 1]);
	auto invalid = [&]() {
		throw ParserException(QueryLocation(first.offset, first.length),
		                      "[INVALID_TYPED_LITERAL] The value of the typed literal \"" + StringUtil::Upper(first.text) +
		                          "\" is invalid: '" + text + "'.");
	};
	if (text.find_first_not_of("0123456789-:. ") != string::npos) {
		static const case_insensitive_set_t SPECIAL = {"epoch", "now", "today", "tomorrow", "yesterday"};
		auto word = text;
		StringUtil::Trim(word);
		if (word.find_first_of("0123456789") == string::npos && !SPECIAL.count(word)) {
			invalid();
		}
		return;
	}
	auto value = Value(text).DefaultTryCastAs(date ? LogicalType::DATE : LogicalType::TIMESTAMP);
	if (value && !value->IsNull()) {
		MatcherToken plain(DuckStringLiteral(value->ToString()), first.offset, TokenType::STRING_LITERAL);
		Replace(ts, begin, end, {plain});
		end = begin + 1;
	} else {
		invalid();
	}
}

//! PARTITION (p = 1, q): Spark's partitionSpec, checked on the tokens as written: a malformed one must not name a
//! partition (p = 1 2 is no partition 12). `p == 1` is `p = 1`
void CheckPartitionSpecs(Tokens &ts) {
	static const case_insensitive_set_t COMMANDS = {"ALTER", "TRUNCATE", "ANALYZE", "DESCRIBE", "DESC",
	                                                "SHOW",  "LOAD",     "MSCK",    "REFRESH"};
	static const case_insensitive_set_t TARGETS = {"INTO", "TABLE", "OVERWRITE"};
	auto syntax_error = [&](idx_t k) {
		throw ParserException::SyntaxError(string(), "[PARSE_SYNTAX_ERROR] Syntax error at or near '" + ts[k].text + "'",
		                                   QueryLocation(ts[k].offset, ts[k].length));
	};
	bool command = !ts.empty() && IsWord(ts[0]) && COMMANDS.count(ts[0].text);
	int64_t depth = 0;
	for (idx_t i = 0; i + 1 < ts.size(); i++) {
		depth += IsOp(ts[i], "(") ? 1 : IsOp(ts[i], ")") ? -1 : 0;
		if (!IsWord(ts[i], "PARTITION") || !OpAt(ts, i + 1, "(") || i < 2 || !ParensClose(ts, i + 1)) {
			continue;
		}
		idx_t name = i - 1;
		while (name > 1 && OpAt(ts, name - 1, ".")) {
			name -= 2;
		}
		if (!(command && depth == 0) && !(name > 0 && IsWord(ts[name - 1]) && TARGETS.count(ts[name - 1].text))) {
			continue;
		}
		idx_t k = i + 2;
		unordered_set<string> keys;
		while (true) {
			if (!(IsWord(ts[k]) || (!ts[k].text.empty() && (ts[k].text[0] == '`' || ts[k].text[0] == '"')))) {
				syntax_error(k);
			}
			auto key = LiteralText(ts[k]);
			if (!keys.insert(key).second) {
				throw ParserException(QueryLocation(ts[k].offset, ts[k].length),
				                      "[DUPLICATE_KEY] Found duplicate keys `" + key + "`.");
			}
			k++;
			if (OpAt(ts, k, "=") || OpAt(ts, k, "==")) {
				idx_t equals = k;
				idx_t begin = k + 1;
				if (OpAt(ts, k, "=") && OpAt(ts, begin, "=") && ts[begin].offset == ts[k].offset + 1) {
					ts.erase(ts.begin() + NumericCast<int64_t>(begin));
				}
				ts[equals].text = "=";
				idx_t end = begin;
				int64_t nested = 0;
				while (nested > 0 || (!OpAt(ts, end, ",") && !OpAt(ts, end, ")"))) {
					nested += OpAt(ts, end, "(") ? 1 : OpAt(ts, end, ")") ? -1 : 0;
					end++;
				}
				CheckPartitionValue(ts, begin, end);
				k = end;
			}
			if (OpAt(ts, k, ")")) {
				break;
			}
			if (!OpAt(ts, k, ",")) {
				syntax_error(k);
			}
			k++;
		}
		i = k;
	}
}

//===----------------------------------------------------------------------===//
// SELECT TRANSFORM (inputs) [ROW FORMAT ...] USING 'command' [AS (columns)] [ROW FORMAT ...], and its older spellings
// MAP inputs USING ... / REDUCE inputs USING ... (SqlBaseParser transformClause), as a query over
// spark_script_transform (spark_script.cpp)
//===----------------------------------------------------------------------===//

namespace {

class ScriptTransforms {
public:
	explicit ScriptTransforms(Tokens &ts_p) : ts(ts_p) {
	}

	void Run() {
		bool any = false;
		for (idx_t k = 0; !any && k + 1 < ts.size(); k++) {
			any = WordAt(ts, k, "USING") && ts[k + 1].type == TokenType::STRING_LITERAL;
		}
		// (a transform within a rewritten one's FROM comes after it)
		bool multi_insert = false;
		int64_t depth = 0;
		for (idx_t k = 0; any && k + 1 < ts.size(); k++) {
			// FROM ... INSERT ... SELECT TRANSFORM: when RewriteStatement has given each INSERT its FROM
			depth += OpAt(ts, k, "(") ? 1 : OpAt(ts, k, ")") ? -1 : 0;
			multi_insert = multi_insert || (depth == 0 && WordAt(ts, 0, "FROM") && WordAt(ts, k, "INSERT"));
			if (multi_insert && depth == 0) {
				continue;
			}
			idx_t list, list_end, next;
			if (StartsAt(k, list, list_end, next)) {
				k = Rewrite(k, list, list_end, next);
			}
		}
	}

private:
	struct RowFormat {
		string field = "\x01";
		string null_text = "\\N";
		bool serde = false;
	};
	struct Column {
		string name;
		Tokens type;
	};

	[[noreturn]] void SyntaxError(idx_t i) {
		auto &t = ts[MinValue<idx_t>(i, ts.size() - 1)];
		throw ParserException(QueryLocation(t.offset, t.text.size()), "[PARSE_SYNTAX_ERROR] Syntax error at or near '%s'.",
		                      i < ts.size() ? t.text : "end of input");
	}

	bool FollowsInputs(idx_t i) {
		return (WordAt(ts, i, "ROW") && WordAt(ts, i + 1, "FORMAT")) || WordAt(ts, i, "RECORDWRITER") ||
		       (WordAt(ts, i, "USING") && i + 1 < ts.size() && ts[i + 1].type == TokenType::STRING_LITERAL);
	}

	//! Whether a transform starts at `k`: its SELECT, MAP or REDUCE. The inputs are [list, list_end)
	bool StartsAt(idx_t k, idx_t &list, idx_t &list_end, idx_t &next) {
		if (WordAt(ts, k, "SELECT")) {
			if (!WordAt(ts, k + 1, "TRANSFORM") || !OpAt(ts, k + 2, "(")) {
				return false;
			}
			next = SkipParens(ts, k + 2);
			list = k + 3;
			list_end = next - 1;
			return FollowsInputs(next);
		}
		if (!(WordAt(ts, k, "MAP") || WordAt(ts, k, "REDUCE")) || (k > 0 && OpAt(ts, k - 1, "."))) {
			return false;
		}
		list = k + 1;
		for (next = list; next < ts.size(); next++) {
			if (OpAt(ts, next, "(")) {
				next = SkipParens(ts, next) - 1;
				continue;
			}
			if (next > list && FollowsInputs(next)) {
				list_end = next;
				return true;
			}
			if (OpAt(ts, next, ")") || WordAt(ts, next, "SELECT") || WordAt(ts, next, "MAP") || WordAt(ts, next, "REDUCE") ||
			    (WordAt(ts, next, "FROM") && !WordAt(ts, next - 1, "DISTINCT"))) {
				return false;
			}
		}
		return false;
	}

	//! The inputs are expressions: no name follows one (Spark's grammar has no alias there)
	void CheckInputs(idx_t list, idx_t list_end) {
		if ((WordAt(ts, list, "DISTINCT") || WordAt(ts, list, "ALL")) && list + 1 < list_end && !OpAt(ts, list + 1, ",") &&
		    !OpAt(ts, list + 1, ".")) {
			throw ParserException("[UNSUPPORTED_FEATURE.TRANSFORM_DISTINCT_ALL] The feature is not supported: TRANSFORM with "
			                      "the DISTINCT/ALL clause.");
		}
		if (list == list_end) {
			SyntaxError(list);
		}
		static const unordered_set<string> OPERATORS = {"NOT", "IS", "AND", "OR", "LIKE", "ILIKE", "RLIKE", "REGEXP", "BETWEEN",
		                                                "WHEN", "THEN", "ELSE", "IN", "CASE", "DIV", "DISTINCT", "FROM", "ESCAPE",
		                                                "END", "OVER", "FILTER", "WITHIN", "IGNORE", "RESPECT", "NULLS",
		                                                "COLLATE", "INTERVAL", "TO", "ANY", "SOME", "ALL", "EXISTS"};
		for (idx_t j = list; j < list_end; j++) {
			if (OpAt(ts, j, "(")) {
				j = SkipParens(ts, j) - 1;
				continue;
			}
			bool name = (ts[j].type == TokenType::IDENTIFIER ||
			             (j > list && ts[j].type == TokenType::KEYWORD && ts[j - 1].type == TokenType::IDENTIFIER)) &&
			            !OPERATORS.count(StringUtil::Upper(ts[j].text));
			bool after = j > list && (OpAt(ts, j - 1, ")") || OpAt(ts, j - 1, "]") ||
			                          ts[j - 1].type == TokenType::NUMBER_LITERAL ||
			                          ts[j - 1].type == TokenType::STRING_LITERAL ||
			                          (IsWord(ts[j - 1]) && (WordAt(ts, j - 1, "END") ||
			                                                 !OPERATORS.count(StringUtil::Upper(ts[j - 1].text)))));
			bool in_interval = false;
			for (idx_t b = j; b > list && b + 6 > j && !OpAt(ts, b, ","); b--) {
				in_interval = in_interval || WordAt(ts, b - 1, "INTERVAL");
			}
			if (WordAt(ts, j, "AS") || (name && after && !in_interval)) {
				SyntaxError(j);
			}
		}
	}

	bool ReadRowFormat(idx_t &i, RowFormat &format) {
		if (!WordAt(ts, i, "ROW") || !WordAt(ts, i + 1, "FORMAT")) {
			return false;
		}
		i += 2;
		auto literal = [&]() {
			if (i >= ts.size() || ts[i].type != TokenType::STRING_LITERAL) {
				SyntaxError(i);
			}
			return LiteralText(ts[i++]);
		};
		if (WordAt(ts, i, "SERDE")) {
			i++;
			literal();
			format.serde = true;
			if (WordAt(ts, i, "WITH") && WordAt(ts, i + 1, "SERDEPROPERTIES") && OpAt(ts, i + 2, "(")) {
				i = SkipParens(ts, i + 2);
			}
			return true;
		}
		if (!WordAt(ts, i, "DELIMITED")) {
			SyntaxError(i);
		}
		i++;
		auto words = [&](std::initializer_list<const char *> list) {
			idx_t k = i;
			for (auto word : list) {
				if (!WordAt(ts, k++, word)) {
					return false;
				}
			}
			i = k;
			return true;
		};
		if (words({"FIELDS", "TERMINATED", "BY"})) {
			format.field = literal();
			if (words({"ESCAPED", "BY"})) {
				literal();
			}
		}
		if (words({"COLLECTION", "ITEMS", "TERMINATED", "BY"})) {
			literal();
		}
		if (words({"MAP", "KEYS", "TERMINATED", "BY"})) {
			literal();
		}
		if (words({"LINES", "TERMINATED", "BY"})) {
			auto lines = literal();
			if (lines != "\n") {
				throw ParserException("[_LEGACY_ERROR_TEMP_0064] LINES TERMINATED BY only supports newline '\\n' right now: "
				                      "%s.",
				                      lines);
			}
		}
		if (words({"NULL", "DEFINED", "AS"})) {
			format.null_text = literal();
		}
		return true;
	}

	bool ClauseAt(idx_t i) {
		static const unordered_set<string> CLAUSES = {"FROM",  "LATERAL", "WHERE",      "GROUP", "HAVING", "WINDOW",
		                                              "ORDER", "CLUSTER", "DISTRIBUTE", "SORT",  "LIMIT",  "OFFSET",
		                                              "UNION", "EXCEPT",  "MINUS",      "INTERSECT", "SELECT", "MAP",
		                                              "REDUCE", "RECORDREADER"};
		return i >= ts.size() || OpAt(ts, i, ")") || (WordAt(ts, i, "ROW") && WordAt(ts, i + 1, "FORMAT")) ||
		       (IsWord(ts[i]) && CLAUSES.count(StringUtil::Upper(ts[i].text)));
	}

	//! identifierSeq | colTypeList
	vector<Column> ReadColumns(idx_t &i, bool parens) {
		vector<Column> columns;
		auto ends = [&](idx_t k) { return OpAt(ts, k, ",") || (parens ? OpAt(ts, k, ")") : ClauseAt(k)); };
		while (true) {
			if (i >= ts.size() || !IsNameToken(ts[i])) {
				SyntaxError(i);
			}
			Column column;
			column.name = LiteralText(ts[i++]);
			idx_t angle = 0;
			while (i < ts.size() && (angle > 0 || column.type.empty() || !ends(i))) {
				if (column.type.empty() && ends(i)) {
					break;
				}
				if (angle == 0 && !column.type.empty() && WordAt(ts, i, "NOT") && WordAt(ts, i + 1, "NULL")) {
					i += 2;
					continue;
				}
				if (angle == 0 && !column.type.empty() && WordAt(ts, i, "COMMENT") && i + 1 < ts.size() &&
				    ts[i + 1].type == TokenType::STRING_LITERAL) {
					i += 2;
					continue;
				}
				if (!IsNameToken(ts[i]) && !IsOp(ts[i], "<") && !IsOp(ts[i], ">") && !IsOp(ts[i], ">>") && !IsOp(ts[i], "<>") &&
				    !(angle > 0 && (IsOp(ts[i], ",") || IsOp(ts[i], ":") || ts[i].type == TokenType::STRING_LITERAL)) &&
				    !IsOp(ts[i], "(")) {
					SyntaxError(i);
				}
				auto end = IsOp(ts[i], "(") ? SkipParens(ts, i) : i + 1;
				for (auto c : ts[i].text) {
					if (ts[i].type != TokenType::OPERATOR) {
						break;
					}
					angle += c == '<' ? 1 : 0;
					angle -= c == '>' && angle > 0 ? 1 : 0;
				}
				column.type.insert(column.type.end(), ts.begin() + NumericCast<int64_t>(i),
				                   ts.begin() + NumericCast<int64_t>(end));
				i = end;
			}
			if (!columns.empty() && columns[0].type.empty() != column.type.empty()) {
				SyntaxError(i);
			}
			columns.push_back(std::move(column));
			if (!OpAt(ts, i, ",")) {
				break;
			}
			i++;
		}
		return columns;
	}

	//! The value of a column of the output (outputFieldWriters): NULL where the text is not one of the type
	void AppendValue(Tokens &out, idx_t index, const Column &column, const RowFormat &format, bool schemaless,
	                 idx_t offset) {
		Tokens value;
		auto snippet = [&](const string &text) { Append(value, Lex(text, offset)); };
		auto literal = [&](Tokens &target, const string &text) {
			target.emplace_back(DuckStringLiteral(text), offset, TokenType::STRING_LITERAL);
			target.back().length = 0;
		};
		if (!schemaless) {
			snippet("nullif (");
		}
		snippet("get ( __spark_fields , " + to_string(index) + " )");
		if (!schemaless) {
			snippet(",");
			literal(value, format.null_text);
			snippet(")");
		}
		auto type = column.type.empty() ? string("STRING") : StringUtil::Upper(column.type[0].text);
		auto add = [&](const string &text) { Append(out, Lex(text, offset)); };
		auto add_value = [&]() { Append(out, value); };
		auto add_cast = [&]() {
			add("try_cast (");
			add_value();
			add("AS");
			Append(out, column.type);
			add(")");
		};
		auto guarded = [&](const char *pattern) {
			add("CASE WHEN");
			add_value();
			add("RLIKE");
			literal(out, pattern);
			add("THEN");
			add_cast();
			add("END");
		};
		if (type == "STRING" || type == "CHAR" || type == "CHARACTER" || type == "VARCHAR") {
			// (CHAR(n) and VARCHAR(n) are STRING here: neither padded nor cut)
			add_value();
		} else if (type == "BOOLEAN") {
			add("CASE lower (");
			add_value();
			add(") WHEN 'true' THEN true WHEN 'false' THEN false END");
		} else if (type == "BINARY") {
			add("CAST (");
			add_value();
			add("AS BINARY )");
		} else if (type == "TINYINT" || type == "BYTE" || type == "SMALLINT" || type == "SHORT" || type == "INT" ||
		           type == "INTEGER" || type == "BIGINT" || type == "LONG") {
			guarded("^[+-]?[0-9]+$"); // Integer.parseInt
		} else if (type == "FLOAT" || type == "REAL" || type == "DOUBLE") {
			// Double.parseDouble: 'NaN' and 'Infinity' are written so, and spaces are trimmed
			guarded("^[\\x00-\\x20]*[+-]?(NaN|Infinity|[0-9.].*)$");
		} else if (type == "DECIMAL" || type == "DEC" || type == "NUMERIC") {
			guarded("^[+-]?([0-9]+[.]?[0-9]*|[.][0-9]+)([eE][+-]?[0-9]+)?$"); // BigDecimal
		} else if (type == "ARRAY" || type == "MAP" || type == "STRUCT") {
			add("from_json (");
			add_value();
			add(",");
			// (the schema as it is written)
			literal(out, SourceText(column.type, 0, column.type.size()));
			add(")");
		} else if (type == "VOID") {
			// (outputFieldWriters, when the script runs)
			add("system . main . error (");
			literal(out, "SparkScriptTransformation without serde does not support NullType$ as output data type.");
			add(")");
		} else {
			add_cast();
		}
		add("AS");
		out.emplace_back("`" + StringUtil::Replace(column.name, "`", "``") + "`", offset, TokenType::IDENTIFIER);
	}

	//! Replaces the transform at `start`; the position to go on from
	idx_t Rewrite(idx_t start, idx_t list, idx_t list_end, idx_t i) {
		auto offset = ts[start].offset;
		if (WordAt(ts, start, "SELECT") && current_sql) {
			// (no hint before TRANSFORM)
			auto between = ts[start].offset + ts[start].length;
			if (current_sql->substr(between, ts[start + 1].offset - between).find("/*+") != string::npos) {
				SyntaxError(start + 1);
			}
		}
		CheckInputs(list, list_end);
		RowFormat in, out;
		ReadRowFormat(i, in);
		bool record_class = false;
		if (WordAt(ts, i, "RECORDWRITER")) {
			record_class = true;
			i += 2;
		}
		if (!WordAt(ts, i, "USING") || i + 1 >= ts.size() || ts[i + 1].type != TokenType::STRING_LITERAL) {
			SyntaxError(i);
		}
		auto command = ts[i + 1];
		i += 2;
		vector<Column> columns;
		bool schemaless = !WordAt(ts, i, "AS");
		if (schemaless) {
			columns = {{"key", {}}, {"value", {}}};
		} else {
			i++;
			bool parens = OpAt(ts, i, "(");
			i += parens ? 1 : 0;
			columns = ReadColumns(i, parens);
			if (parens && !OpAt(ts, i, ")")) {
				SyntaxError(i);
			}
			i += parens ? 1 : 0;
		}
		ReadRowFormat(i, out);
		if (WordAt(ts, i, "RECORDREADER")) {
			record_class = true;
			i += 2;
		}
		if (!ClauseAt(i)) {
			SyntaxError(i);
		}
		if (record_class) {
			throw ParserException("[_LEGACY_ERROR_TEMP_0048] Unsupported operation: Used defined record reader/writer "
			                      "classes.");
		}
		if (in.serde || out.serde) {
			throw ParserException("[UNSUPPORTED_FEATURE.TRANSFORM_NON_HIVE] The feature is not supported: TRANSFORM with SERDE "
			                      "is only supported in hive mode.");
		}
		// the rest of the query block: FROM ... WINDOW; ORDER BY, LIMIT, UNION ... are about the script's output
		auto tail = i;
		auto starts_body = [&](idx_t k) {
			idx_t a, b, c;
			return WordAt(ts, k, "SELECT") || StartsAt(k, a, b, c);
		};
		for (; i < ts.size() && !OpAt(ts, i, ")"); i++) {
			if (OpAt(ts, i, "(")) {
				i = SkipParens(ts, i) - 1;
			} else if (WordAt(ts, i, "ORDER") || WordAt(ts, i, "CLUSTER") || WordAt(ts, i, "DISTRIBUTE") ||
			           WordAt(ts, i, "SORT") || WordAt(ts, i, "LIMIT") || WordAt(ts, i, "OFFSET") || WordAt(ts, i, "UNION") ||
			           WordAt(ts, i, "EXCEPT") || WordAt(ts, i, "MINUS") || WordAt(ts, i, "INTERSECT") || starts_body(i)) {
				break;
			}
		}
		for (idx_t k = tail; k < i; k++) {
			// (a clause without its body, which DuckDB's parser reads as none)
			if ((WordAt(ts, k, "FROM") || WordAt(ts, k, "WHERE")) &&
			    (k + 1 == i || (WordAt(ts, k, "FROM") && WordAt(ts, k + 1, "WHERE")))) {
				SyntaxError(k + 1);
			}
			if (OpAt(ts, k, "(")) {
				k = SkipParens(ts, k) - 1;
			}
		}
		// FROM ... SELECT TRANSFORM ...: the FROM before it, after which other bodies can come
		idx_t from = start, from_end = start;
		int64_t depth = 0;
		for (idx_t k = start; k > 0; k--) {
			auto &t = ts[k - 1];
			depth += IsOp(t, ")") ? 1 : IsOp(t, "(") ? -1 : 0;
			if (depth < 0) {
				break;
			}
			if (depth > 0) {
				continue;
			}
			if (IsWord(t, "UNION") || IsWord(t, "EXCEPT") || IsWord(t, "INTERSECT") || IsWord(t, "MINUS")) {
				break;
			}
			if (IsWord(t, "INSERT")) {
				break;
			}
			if (IsWord(t, "SELECT")) {
				from_end = k - 1;
			}
			if (IsWord(t, "FROM") && !(k > 1 && WordAt(ts, k - 2, "DISTINCT"))) {
				from = k - 1;
				break;
			}
		}
		bool leading_from = from < start;
		bool later_body = leading_from && from_end < start;
		Tokens from_clause;
		if (leading_from) {
			from_clause.assign(ts.begin() + NumericCast<int64_t>(from), ts.begin() + NumericCast<int64_t>(from_end));
		}
		Tokens result;
		auto add = [&](const string &text) { Append(result, Lex(text, offset)); };
		auto literal = [&](const string &text) {
			result.emplace_back(DuckStringLiteral(text), offset, TokenType::STRING_LITERAL);
			result.back().length = 0;
		};
		if (later_body) {
			add("UNION ALL");
		}
		add("SELECT");
		for (idx_t c = 0; c < columns.size(); c++) {
			if (c > 0) {
				add(",");
			}
			AppendValue(result, c, columns[c], out, schemaless, offset);
		}
		add("FROM ( SELECT split ( line ,");
		// (Java's String.split by an empty pattern; the function split has a rule of its own for it)
		literal(out.field.empty() ? "(?:)" : out.field);
		add(", - 1 ) AS __spark_fields FROM system . spark . spark_script_transform (");
		result.push_back(command);
		add(", ( SELECT system . spark . spark_script_line (");
		literal(in.field);
		add(",");
		literal(in.null_text);
		add(", * ) AS __spark_line FROM ( SELECT");
		result.insert(result.end(), ts.begin() + NumericCast<int64_t>(list), ts.begin() + NumericCast<int64_t>(list_end));
		Append(result, from_clause);
		result.insert(result.end(), ts.begin() + NumericCast<int64_t>(tail), ts.begin() + NumericCast<int64_t>(i));
		add(") AS __spark_inputs ) ) ) AS __spark_script");
		if (leading_from && i < ts.size() && starts_body(i)) {
			add("UNION ALL");
			Append(result, from_clause);
		}
		auto first = leading_from && !later_body ? from : start;
		Replace(ts, first, i, result);
		return first;
	}

	Tokens &ts;
};

void RewriteScriptTransforms(Tokens &ts) {
	ScriptTransforms(ts).Run();
}

} // namespace

void SparkRewriteTokens(Tokens &tokens, bool strict, bool incomplete_tail) {
	if (strict) {
		// ROW(...) is DuckDB's; the rewrites below generate it themselves for positional struct inserts
		auto word_char = [](char c) { return StringUtil::CharacterIsAlphaNumeric(c) || c == '_'; };
		bool raw_statement = false;
		for (idx_t i = 0; i < tokens.size(); i++) {
			auto &number = tokens[i];
			if (i == 0 || IsEnd(tokens[i - 1])) {
				raw_statement = IsWord(number, "SET") || IsWord(number, "RESET");
			}
			auto dot = number.type == TokenType::NUMBER_LITERAL ? number.text.find('.') : string::npos;
			auto next = i + 1 < tokens.size() ? tokens[i + 1].text : string();
			bool field = !next.empty() && word_char(next[0]) && number.offset + number.length == tokens[i + 1].offset &&
			             !StringUtil::CIEquals(next, "D") && !StringUtil::CIEquals(next, "F") &&
			             !StringUtil::CIEquals(next, "BD");
			// (9.e, 1.5e: an exponent without digits)
			bool exponent = !field && !number.text.empty() && StringUtil::CharacterToLower(number.text.back()) == 'e';
			if (dot != string::npos && number.text != "." && !raw_statement && (field || exponent)) {
				// 9.unset, 1.5AS b: Spark's lexer reads a number that a letter follows up to the dot, then a field of it
				if (dot == 0) {
					throw ParserException(QueryLocation(number.offset, 1), "[PARSE_SYNTAX_ERROR] Syntax error at or near '.'.");
				}
				// (raised when the statement is bound: a syntax error after it comes first)
				auto error = Lex("system . spark . analysis_error ( '[INVALID_EXTRACT_BASE_FIELD_TYPE] Can''t extract a value "
				                 "from \"" + number.text.substr(0, dot) +
				                 "\". Need a complex type [STRUCT, ARRAY, MAP] but got \"INT\".' )",
				                 number.offset);
				auto size = error.size();
				Replace(tokens, i, field ? i + 2 : i + 1, std::move(error));
				i += size - 1;
				continue;
			}
			if (i + 1 >= tokens.size()) {
				break;
			}
			// (VALUES (1) row(a): an alias)
			if (IsWord(tokens[i], "ROW") && OpAt(tokens, i + 1, "(") &&
			    !(i > 0 && (EndsOperand(tokens, i - 1) || WordAt(tokens, i - 1, "AS")))) {
				throw ParserException(QueryLocation(tokens[i].offset, tokens[i].text.size()),
				                      "[UNRESOLVED_ROUTINE] Cannot resolve function `row`: Spark SQL does not support "
				                      "ROW(...); use struct(...)");
			}
		}
	}
	Tokens result;
	result.reserve(tokens.size());
	idx_t start = 0;
	// the pending-variable and quoted-name passes only where the text has a `${` / a double quote (once per input)
	const bool any_variable = current_sql && current_sql->find("${") != string::npos;
	const bool any_double_quote = current_sql && current_sql->find('"') != string::npos;
	for (idx_t i = 0; i <= tokens.size(); i++) {
		if (i < tokens.size() && !IsEnd(tokens[i])) {
			continue;
		}
		Tokens statement(tokens.begin() + NumericCast<int64_t>(start), tokens.begin() + NumericCast<int64_t>(i));
		// A highlight/completion client needs the original incomplete token, including its span.
		bool at_eof = i == tokens.size() || tokens[i].type != TokenType::TERMINATOR;
		tokenized_statements += statement.empty() ? 0 : 1;
		if (!(incomplete_tail && at_eof) && (statement.empty() || !statement.back().unterminated)) {
			if (current_sql && !statement.empty() && (any_variable || HasStarArgument(statement))) {
				statement_spans.emplace_back(statement.front().offset,
				                             i < tokens.size() ? tokens[i].offset : current_sql->size());
			}
			// (not in SET / RESET, whose value is kept as written and substituted when it is stored)
			bool set_statement = WordAt(statement, 0, "SET") || WordAt(statement, 0, "RESET");
			if (any_variable && !set_statement) {
				PendingVariables(statement);
			}
			if (any_double_quote) {
				GeneratedQuotedIdentifiers(statement);
				if (!set_statement) {
					QuotedNameChains(statement);
				}
			}
			RewriteScriptTransforms(statement);
			CheckPartitionSpecs(statement);
			RenameWindows(statement);
			QuoteClauseNames(statement, strict);
			QuoteDefaultNames(statement);
			RelationScan(statement, strict).Run();
			if (strict) {
				// once per statement, on the tokens as written (before literals and grammar forms are rewritten)
				StrictSparkSyntax(statement);
			}
			RewriteLiterals(statement, strict);
			if (!RewriteStatement(statement, strict)) {
				RewriteQueryClauses(statement, strict);
				RewritePivotClauses(statement, strict);
				RewriteWindowColumn(statement);
				RenameWindowCalls(statement);
			}
		}
		result.insert(result.end(), statement.begin(), statement.end());
		if (i < tokens.size()) {
			result.push_back(tokens[i]);
		}
		start = i + 1;
	}
	tokens = std::move(result);
}

string SparkDecimalLiteralType(const string &number, string &plain) {
	return DecimalTypeForLiteral(number, plain);
}

} // namespace duckdb
