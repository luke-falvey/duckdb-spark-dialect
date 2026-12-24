// Tokenizer contract test: no database, connection, binder, or executor.
// With DUCKDB_SRC at v2.0.1 and LIBDIR containing its libduckdb.so:
// c++ -std=c++17 -Isrc/include -I"$DUCKDB_SRC/src/include" test/lexer/string_eof.cpp src/spark_tokenizer.cpp \
//     -L"$LIBDIR" -Wl,-rpath,"$LIBDIR" -lduckdb -o /tmp/string_eof && /tmp/string_eof
#include "spark_dialect.hpp"
#include "duckdb/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "duckdb/parser/peg/tokenizer/parser_tokenizer.hpp"
#include "duckdb/parser/peg/tokenizer/highlight_tokenizer.hpp"
#include <iostream>
#include <stdexcept>

namespace {
using namespace duckdb;

struct Completion : TokenizerBehavior {
	using TokenizerBehavior::TokenizerBehavior;
	string partial_word;
	idx_t partial_offset = DConstants::INVALID_INDEX;
	void OnLastToken(const Tokenizer &, TokenizeState state, string word, idx_t pos) override {
		if (state == TokenizeState::STRING_LITERAL) {
			partial_word = std::move(word);
			partial_offset = pos;
		}
	}
	void OnStatementEnd(idx_t) override {
		tokens.clear();
	}
	TokenType GetTerminator() const override {
		return TokenType::END_OF_INPUT_AUTOCOMPLETE;
	}
};

void Require(bool ok, const string &message) {
	if (!ok) {
		throw std::runtime_error(message);
	}
}

template <class Behavior>
void Incomplete(const SparkTokenizer &lexer, const string &text, idx_t offset) {
	Behavior behavior(text);
	lexer.TokenizeInput(behavior);
	for (const auto &token : behavior.tokens) {
		if (token.unterminated) {
			Require(token.offset == offset && token.type == TokenType::STRING_LITERAL &&
			        token.length == text.size() - offset && token.text == text.substr(offset), text);
			return;
		}
	}
	throw std::runtime_error("missing incomplete token: " + text);
}

void Reject(const SparkTokenizer &lexer, const string &text, idx_t offset) {
	ParserTokenizerBehavior parser(text);
	try {
		lexer.TokenizeInput(parser);
		throw std::runtime_error("expected syntax error: " + text);
	} catch (const ParserException &e) {
		ErrorData error(e);
		Require(error.Message().find("[PARSE_SYNTAX_ERROR]") != string::npos &&
		        error.ExtraInfo().at("position") == std::to_string(offset), text);
	}
	Incomplete<HighlightTokenizerBehavior>(lexer, text, offset);
	Completion completion(text);
	lexer.TokenizeInput(completion);
	Require(completion.partial_offset == offset && completion.partial_word == text.substr(offset), text);
}

void Accept(const SparkTokenizer &lexer, const string &text, const string &expected_token = "") {
	ParserTokenizerBehavior parser(text);
	lexer.TokenizeInput(parser);
	bool found = expected_token.empty();
	for (const auto &token : parser.tokens) {
		Require(!token.unterminated, text);
		found |= token.text == expected_token;
	}
	Require(found, "missing expected token in: " + text);
}
} // namespace

int main() {
	try {
		const auto &keywords = duckdb::DuckDBKeywordHelper::Instance();
		const duckdb::SparkTokenizer strict(keywords, true), lenient(keywords, false);
		for (int flags : {0, int(duckdb::SPARK_LEX_ESCAPED_STRING_LITERALS),
		                  int(duckdb::SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS),
		                  duckdb::SPARK_LEX_ESCAPED_STRING_LITERALS | duckdb::SPARK_LEX_DOUBLE_QUOTED_IDENTIFIERS}) {
			duckdb::SparkLexFlagsGuard guard(flags);
			Reject(strict, R"(select 'abc' like 'abc\')", 18);
			Reject(strict, R"(select 'ok''abc\')", 11);
			Reject(strict, R"(select "abc\")", 7);
			Reject(strict, R"(select b"abc\")", 8);
			string batch = "set my.k=\"x\\\";\nselect 'abc' like 'abc\\'";
			Reject(strict, batch, batch.rfind("'abc"));
			Reject(strict, "-- ignored\rselect 'x\\'", 18);
			Reject(strict, "select ';'; select 'x\\'", 19);
			Reject(strict, "set time zone 'x\\'", 14);
			Accept(strict, "select 1 -- comment \\\n 'x\\'");
			Accept(strict, R"(select 'a\';b')");
			Accept(strict, R"(select r'abc\')");
			Accept(strict, R"(select 'abc\\')");
			Accept(strict, R"(set my.k='abc\')", R"('''abc\''')");
			Accept(strict, R"(set my.k=prefix 'abc\')", R"('prefix ''abc\''')");
			Accept(strict, R"(set time.k=prefix 'abc\')", R"('prefix ''abc\''')");
			Accept(strict, R"(set time='abc\')", R"('''abc\''')");
			Accept(strict, R"(set my.k="";)", R"('""')");
			Accept(strict, "set current_dialect = 'spark' /* switch */;", "'spark'");
			Accept(strict, "set my.k = `a;b`;", "'a;b'");
			Accept(lenient, R"(select 'abc\')");
		}
	} catch (const std::exception &error) {
		std::cerr << error.what() << '\n';
		return 1;
	}
}
