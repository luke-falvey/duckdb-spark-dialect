// java.util.regex as Java 17 implements it: see spark_java_regex.hpp. An independent implementation (own syntax tree,
// own matcher); what it has to agree on was measured on Java 17, and test/fuzz/java_regex.py compares the two.

#include "spark_java_regex.hpp"

#include "utf8proc.hpp"

#include <algorithm>
#include <climits>
#include <cstring>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {

namespace {

struct JavaNamedScript {
	const char *name;
	uint32_t script;
};
struct JavaNamedBlock {
	const char *name;
	uint32_t first, last;
};

#include "spark_java_regex_tables.inc"

using std::string;
using std::vector;
using Set = JavaRegex::Set;
using Node = JavaRegex::Node;

constexpr uint32_t LAST_CODE_POINT = 0x10FFFF;
constexpr int32_t MAX_REPEAT = 0x7FFFFFFF;

//===--------------------------------------------------------------------===//
// Sets of code points
//===--------------------------------------------------------------------===//

using Ranges = vector<uint32_t>;

void Normalize(Ranges &ranges) {
	vector<std::pair<uint32_t, uint32_t>> pairs;
	for (size_t i = 0; i + 1 < ranges.size(); i += 2) {
		pairs.emplace_back(ranges[i], ranges[i + 1]);
	}
	std::sort(pairs.begin(), pairs.end());
	ranges.clear();
	for (auto &pair : pairs) {
		if (!ranges.empty() && pair.first <= ranges.back() + 1) {
			ranges.back() = std::max(ranges.back(), pair.second);
		} else {
			ranges.push_back(pair.first);
			ranges.push_back(pair.second);
		}
	}
}

Ranges Union(const Ranges &a, const Ranges &b) {
	Ranges result = a;
	result.insert(result.end(), b.begin(), b.end());
	Normalize(result);
	return result;
}

Ranges Negate(const Ranges &a) {
	Ranges result;
	uint32_t from = 0;
	for (size_t i = 0; i < a.size(); i += 2) {
		if (a[i] > from) {
			result.push_back(from);
			result.push_back(a[i] - 1);
		}
		from = a[i + 1] + 1;
	}
	if (from <= LAST_CODE_POINT) {
		result.push_back(from);
		result.push_back(LAST_CODE_POINT);
	}
	return result;
}

Ranges Intersect(const Ranges &a, const Ranges &b) {
	return Negate(Union(Negate(a), Negate(b)));
}

bool Contains(const Ranges &ranges, uint32_t cp) {
	size_t low = 0, high = ranges.size() / 2;
	while (low < high) {
		auto middle = (low + high) / 2;
		if (cp > ranges[2 * middle + 1]) {
			low = middle + 1;
		} else {
			high = middle;
		}
	}
	return low < ranges.size() / 2 && cp >= ranges[2 * low];
}

template <size_t N>
Ranges Table(const uint32_t (&table)[N]) {
	return Ranges(table, table + N);
}

//! The code points whose Character.getType is in `mask`
Ranges Categories(uint32_t mask) {
	Ranges result;
	constexpr size_t COUNT = sizeof(JAVA_CATEGORY_RUNS) / sizeof(uint32_t);
	for (size_t i = 0; i < COUNT; i++) {
		if (mask >> (JAVA_CATEGORY_RUNS[i] & 0xFF) & 1) {
			result.push_back(JAVA_CATEGORY_RUNS[i] >> 8);
			result.push_back(i + 1 < COUNT ? (JAVA_CATEGORY_RUNS[i + 1] >> 8) - 1 : LAST_CODE_POINT);
		}
	}
	Normalize(result);
	return result;
}

constexpr uint32_t Bit(int category) {
	return uint32_t(1) << category;
}
constexpr uint32_t CN = Bit(0), LU = Bit(1), LL = Bit(2), LT = Bit(3), LM = Bit(4), LO = Bit(5), MN = Bit(6),
                   ME = Bit(7), MC = Bit(8), ND = Bit(9), NL = Bit(10), NO = Bit(11), ZS = Bit(12), ZL = Bit(13),
                   ZP = Bit(14), CC = Bit(15), CF = Bit(16), CO = Bit(18), CS = Bit(19), PD = Bit(20), PS = Bit(21),
                   PE = Bit(22), PC = Bit(23), PO = Bit(24), SM = Bit(25), SC = Bit(26), SK = Bit(27), SO = Bit(28),
                   PI = Bit(29), PF = Bit(30);
constexpr uint32_t LETTER = LU | LL | LT | LM | LO, PUNCTUATION = PC | PD | PS | PE | PO | PI | PF;

uint32_t CategoryOf(uint32_t cp) {
	auto begin = std::begin(JAVA_CATEGORY_RUNS), end = std::end(JAVA_CATEGORY_RUNS);
	auto it = std::upper_bound(begin, end, cp << 8 | 0xFF);
	return *(it - 1) & 0xFF;
}

struct CaseMapping {
	uint32_t upper, lower;
};

const std::unordered_map<uint32_t, CaseMapping> &CaseMappings() {
	static const auto mappings = [] {
		std::unordered_map<uint32_t, CaseMapping> result;
		for (auto &entry : JAVA_CASE_MAPPINGS) {
			result[entry[0]] = {entry[1], entry[2]};
		}
		return result;
	}();
	return mappings;
}

uint32_t ToUpper(uint32_t cp) {
	auto &mappings = CaseMappings();
	auto it = mappings.find(cp);
	return it == mappings.end() ? cp : it->second.upper;
}

uint32_t ToLower(uint32_t cp) {
	auto &mappings = CaseMappings();
	auto it = mappings.find(cp);
	return it == mappings.end() ? cp : it->second.lower;
}

bool AsciiUpper(uint32_t c) {
	return c >= 'A' && c <= 'Z';
}
bool AsciiLetter(uint32_t c) {
	return AsciiUpper(c) || (c >= 'a' && c <= 'z');
}
bool AsciiDigit(uint32_t c) {
	return c >= '0' && c <= '9';
}
uint32_t AsciiToLower(uint32_t c) {
	return AsciiUpper(c) ? c + 32 : c;
}
int HexDigit(uint32_t c) {
	return AsciiDigit(c) ? int(c - '0') : c >= 'a' && c <= 'f' ? int(c - 'a' + 10) : c >= 'A' && c <= 'F' ? int(c - 'A' + 10) : -1;
}
bool OctalDigit(uint32_t c) {
	return c >= '0' && c <= '7';
}
bool HighSurrogate(uint32_t c) {
	return c >= 0xD800 && c <= 0xDBFF;
}
bool LowSurrogate(uint32_t c) {
	return c >= 0xDC00 && c <= 0xDFFF;
}
bool Supplementary(uint32_t c) {
	return c > 0xFFFF || (c >= 0xD800 && c <= 0xDFFF);
}

string AsciiUpperCase(string text) {
	for (auto &c : text) {
		c = c >= 'a' && c <= 'z' ? char(c - 32) : c;
	}
	return text;
}

//===--------------------------------------------------------------------===//
// Syntax tree
//===--------------------------------------------------------------------===//

enum class Syntax : uint8_t {
	SEQUENCE,
	ALTERNATION,
	CHARACTER, // a = set
	NOTHING,   // an empty literal: what a quantifier without an atom repeats
	GROUP,     // a = number, 0 for (?:...)
	ATOMIC,
	LOOK_AHEAD, // a = negated
	LOOK_BEHIND,
	REFERENCE, // a = group, b = case insensitive, c = Unicode case
	ASSERTION, // a = Assertion
	LINE_BREAK,
	GRAPHEME,
	REPEAT // a = min, b = max, type = Repeat, c = written as '?', d = greedy without an upper bound, of one character
};

enum Repeat : uint8_t { GREEDY, LAZY, POSSESSIVE };

enum Assertion : int32_t {
	BEGIN,           // \A, ^
	END,             // \z
	LAST_MATCH,      // \G
	DOLLAR,          // $, \Z
	UNIX_DOLLAR,     // ... under (?d)
	MULTI_DOLLAR,    // $ under (?m)
	MULTI_UNIX_DOLLAR,
	MULTI_CARET,
	MULTI_UNIX_CARET,
	BOUNDARY,
	NOT_BOUNDARY,
	UNICODE_BOUNDARY, // under (?U)
	NOT_UNICODE_BOUNDARY,
	GRAPHEME_BOUNDARY
};

struct Tree {
	Syntax kind = Syntax::SEQUENCE;
	Repeat type = GREEDY;
	int32_t a = 0, b = 0, c = 0, d = 0;
	vector<int32_t> children;
	int32_t minimum = 0, maximum = 0; // of a LOOK_BEHIND, in characters
	bool by_code_point = false;       // LOOK_BEHIND
};

enum Flag : uint32_t {
	UNIX_LINES = 1,
	CASE_INSENSITIVE = 2,
	COMMENTS = 4,
	MULTILINE = 8,
	DOTALL = 32,
	UNICODE_CASE = 64,
	UNICODE_CLASS = 256
};

//! What Java derives from a part of a pattern: its length, and whether it matches in one way only (a group that does
//! is repeated without going back into an iteration)
struct Study {
	int32_t minimum = 0;
	int32_t maximum = 0; // wraps around, as Java's
	bool bounded = true;
	bool single = true;
};

int32_t Wrap(int64_t value) {
	return int32_t(uint32_t(uint64_t(value)));
}

class Parser {
public:
	Parser(const string &pattern, JavaRegex &regex_p) : regex(regex_p) {
		Decode(pattern);
		RemoveQuotes();
	}

	vector<Tree> trees;
	vector<Ranges> sets;
	//! By set: the characters java.util.regex throws a NullPointerException for ([\wa&&])
	std::unordered_map<size_t, Ranges> failures;

	int32_t Parse() {
		auto root = Alternation();
		if (cursor != length) {
			Fail(Peek() == ')' ? "Unmatched closing ')'" : "Unexpected internal error");
		}
		regex.groups = group_count;
		return root;
	}

	Study Examine(int32_t index) const {
		vector<Study> parts(1);
		Examine(index, parts);
		auto result = parts.back();
		for (size_t i = parts.size() - 1; i-- > 0;) {
			Add(result, parts[i]);
		}
		return result;
	}

private:
	static void Add(Study &result, const Study &next) {
		result.minimum = Wrap(int64_t(result.minimum) + next.minimum);
		result.maximum = Wrap(int64_t(result.maximum) + next.maximum);
		result.bounded = result.bounded && next.bounded;
		result.single = result.single && next.single;
	}

	void Inside(int32_t index, Study &result) const {
		vector<Study> parts {result};
		Examine(index, parts);
		result = parts.back();
		for (size_t i = parts.size() - 1; i-- > 0;) {
			Add(result, parts[i]);
		}
	}

	//! Adds a part to the last of `parts`, the text since the last alternation (Java checks some lengths against the
	//! sum so far, and starts a new sum after an alternation)
	void Examine(int32_t index, vector<Study> &parts) const {
		auto &tree = trees[size_t(index)];
		auto &result = parts.back();
		auto add = [&](const Study &next) {
			Add(result, next);
		};
		switch (tree.kind) {
		case Syntax::SEQUENCE:
			for (auto child : tree.children) {
				Examine(child, parts);
			}
			break;
		case Syntax::ALTERNATION: {
			Study all {INT_MAX, -1, true, false};
			for (size_t i = 0; i < tree.children.size(); i++) {
				auto next = Examine(tree.children[i]);
				all.minimum = std::min(all.minimum, next.minimum);
				all.maximum = std::max(all.maximum, next.maximum);
				all.bounded = all.bounded && next.bounded;
			}
			add(all);
			parts.emplace_back();
			break;
		}
		case Syntax::CHARACTER:
			add({1, 1, true, true});
			break;
		case Syntax::GRAPHEME:
			add({1, 0, true, false}); // (Java leaves the maximum alone: a lookbehind over \X never matches)
			break;
		case Syntax::LINE_BREAK:
			add({1, 2, true, true});
			break;
		case Syntax::GROUP:
			Examine(tree.children[0], parts);
			break;
		case Syntax::ATOMIC:
			Inside(tree.children[0], result);
			break;
		case Syntax::REFERENCE:
			result.bounded = false;
			break;
		case Syntax::REPEAT: {
			if (tree.d) { // an unlimited length that still counts as bounded
				add({tree.a, MAX_REPEAT, true, false});
				break;
			}
			auto body = Examine(tree.children[0]);
			if (tree.c) { // '?'
				if (trees[size_t(tree.children[0])].kind == Syntax::GROUP && tree.type != POSSESSIVE) {
					add({0, std::max(body.maximum, 0), body.bounded, false});
					parts.emplace_back();
					break;
				}
				auto minimum = result.minimum;
				Inside(tree.children[0], result);
				result.minimum = minimum;
				result.single = false;
				break;
			}
			auto group = trees[size_t(tree.children[0])].kind == Syntax::GROUP && tree.type != POSSESSIVE;
			if (group && !body.single) {
				result.bounded = false;
				result.single = false;
				break;
			}
			auto minimum = Wrap(int64_t(body.minimum) * tree.a + result.minimum);
			result.minimum = minimum < result.minimum ? 0xFFFFFFF : minimum;
			auto maximum = Wrap(int64_t(body.maximum) * tree.b + result.maximum);
			result.bounded = result.bounded && body.bounded && maximum >= result.maximum;
			result.maximum = maximum;
			result.single = result.single && body.single && tree.a == tree.b;
			break;
		}
		default:
			break;
		}
	}

	JavaRegex &regex;
	vector<uint32_t> text;
	size_t length = 0;
	size_t cursor = 0;
	uint32_t flags = 0;
	int32_t group_count = 0;
	int depth = 0;
	Ranges failing;

	[[noreturn]] static void Fail(const string &message) {
		throw JavaRegexSyntaxError {message};
	}
	bool Is(uint32_t flag) const {
		return (flags & flag) != 0;
	}

	void Decode(const string &pattern) {
		for (size_t i = 0; i < pattern.size();) {
			auto lead = static_cast<unsigned char>(pattern[i]);
			size_t width = lead < 0x80 ? 1 : lead < 0xE0 ? 2 : lead < 0xF0 ? 3 : 4;
			uint32_t cp = width == 1 ? lead : lead & (0x7F >> width);
			for (size_t k = 1; k < width && i + k < pattern.size(); k++) {
				cp = cp << 6 | (static_cast<unsigned char>(pattern[i + k]) & 0x3F);
			}
			text.push_back(cp);
			regex.supplementary = regex.supplementary || Supplementary(cp);
			i += width;
		}
		length = text.size();
	}

	//! \Q...\E becomes the escaped characters
	void RemoveQuotes() {
		size_t i = 0;
		while (i + 1 < length && !(text[i] == '\\' && text[i + 1] == 'Q')) {
			i += text[i] == '\\' ? 2 : 1;
		}
		if (i + 1 >= length) {
			return;
		}
		vector<uint32_t> result(text.begin(), text.begin() + int64_t(i));
		i += 2;
		bool quoted = true, first = true;
		while (i < length) {
			auto c = text[i++];
			if (c > 0x7F || AsciiLetter(c)) {
				result.push_back(c);
			} else if (AsciiDigit(c)) {
				if (first && quoted) { // a digit must not continue an escape before the quote
					result.insert(result.end(), {'\\', 'x', '3'});
				}
				result.push_back(c);
			} else if (c != '\\') {
				if (quoted) {
					result.push_back('\\');
				}
				result.push_back(c);
			} else if (quoted) {
				if (i < length && text[i] == 'E') {
					i++;
					quoted = false;
				} else {
					result.push_back('\\');
					result.push_back('\\');
				}
			} else if (i < length && text[i] == 'Q') {
				i++;
				quoted = true;
				first = true;
				continue;
			} else {
				result.push_back(c);
				if (i < length) {
					result.push_back(text[i++]);
				}
			}
			first = false;
		}
		text = std::move(result);
		length = text.size();
	}

	//===--------------------------------------------------------------------===//
	// Reading: under (?x) white space and comments are skipped wherever Java skips them
	//===--------------------------------------------------------------------===//

	uint32_t At(size_t index) const {
		return index < length ? text[index] : 0;
	}
	static bool Blank(uint32_t c) {
		return c == ' ' || (c >= 9 && c <= 13);
	}
	bool LineSeparator(uint32_t c) const {
		return c == '\n' || (!Is(UNIX_LINES) && (c == '\r' || (c | 1) == 0x2029 || c == 0x85));
	}
	//! The character at the cursor, past what (?x) ignores
	uint32_t Peek() {
		auto c = At(cursor);
		while (Is(COMMENTS)) {
			if (Blank(c)) {
				c = At(++cursor);
			} else if (c == '#') {
				c = At(++cursor);
				while (c != 0 && !LineSeparator(c)) {
					c = At(++cursor);
				}
			} else {
				break;
			}
		}
		return c;
	}
	uint32_t Next() {
		cursor++;
		return Peek();
	}
	uint32_t Read() {
		auto c = Peek();
		cursor++;
		return c;
	}
	//! The character after the next one, and the cursor past both
	uint32_t Skip() {
		cursor += 2;
		return At(cursor - 1);
	}
	void Accept(uint32_t c, const char *message) {
		if (Read() != c) {
			Fail(message);
		}
	}
	bool AtEnd() const {
		return cursor >= length;
	}

	int32_t Add(Tree tree) {
		trees.push_back(std::move(tree));
		return int32_t(trees.size() - 1);
	}
	int32_t Leaf(Syntax kind, int32_t a = 0, int32_t b = 0, int32_t c = 0) {
		Tree tree;
		tree.kind = kind;
		tree.a = a;
		tree.b = b;
		tree.c = c;
		return Add(std::move(tree));
	}
	int32_t Character(Ranges ranges, bool looks_beyond = true) {
		for (size_t i = 0; looks_beyond && i < ranges.size(); i += 2) {
			// (a class that can match beyond the BMP or a lone surrogate; Java does not count `.`)
			regex.supplementary = regex.supplementary || ranges[i + 1] > 0xFFFF ||
			                      (ranges[i] <= 0xDFFF && ranges[i + 1] >= 0xD800);
		}
		sets.push_back(std::move(ranges));
		return Leaf(Syntax::CHARACTER, int32_t(sets.size() - 1));
	}

	//===--------------------------------------------------------------------===//
	// Expressions
	//===--------------------------------------------------------------------===//

	int32_t Alternation() {
		if (++depth > JavaRegex::MAX_NESTING) {
			Fail("too many nested groups");
		}
		vector<int32_t> alternatives {Sequence()};
		while (Peek() == '|') {
			Next();
			alternatives.push_back(Sequence());
		}
		depth--;
		if (alternatives.size() == 1) {
			return alternatives[0];
		}
		Tree tree;
		tree.kind = Syntax::ALTERNATION;
		tree.children = std::move(alternatives);
		return Add(std::move(tree));
	}

	int32_t Sequence() {
		vector<int32_t> items;
		while (true) {
			auto c = Peek();
			int32_t item;
			switch (c) {
			case '(':
				item = Group();
				if (item < 0) {
					continue; // (?i): flags only
				}
				items.push_back(item);
				continue;
			case '[':
				Next();
				failing.clear();
				item = Character(Class(true));
				if (!failing.empty()) {
					failures[sets.size() - 1] = failing;
				}
				break;
			case '\\':
				if (At(cursor + 1) == 'p' || At(cursor + 1) == 'P') {
					item = Character(Property());
				} else {
					item = Escaped();
				}
				break;
			case '^':
				Next();
				item = Leaf(Syntax::ASSERTION,
				            !Is(MULTILINE) ? BEGIN : Is(UNIX_LINES) ? MULTI_UNIX_CARET : MULTI_CARET);
				break;
			case '$':
				Next();
				item = Leaf(Syntax::ASSERTION, Is(UNIX_LINES) ? (Is(MULTILINE) ? MULTI_UNIX_DOLLAR : UNIX_DOLLAR)
				                                              : (Is(MULTILINE) ? MULTI_DOLLAR : DOLLAR));
				break;
			case '.':
				Next();
				item = Character(Is(DOTALL)       ? Ranges {0, LAST_CODE_POINT}
				                 : Is(UNIX_LINES) ? Negate({'\n', '\n'})
				                                  : Negate({'\n', '\n', '\r', '\r', 0x85, 0x85, 0x2028, 0x2029}),
				                 false);
				break;
			case '|':
			case ')':
				return Finish(std::move(items));
			case '*':
			case '+':
			case '?':
				Fail(string("Dangling meta character '") + char(c) + "'");
			default:
				if (c == 0 && AtEnd()) {
					return Finish(std::move(items));
				}
				if (c == '{') {
					item = Leaf(Syntax::NOTHING); // the quantifier of an empty literal
					break;
				}
				Next();
				item = Character(Single(c));
				break;
			}
			items.push_back(Quantified(item));
		}
	}

	int32_t Finish(vector<int32_t> items) {
		if (items.size() == 1) {
			return items[0];
		}
		Tree tree;
		tree.kind = Syntax::SEQUENCE;
		tree.children = std::move(items);
		return Add(std::move(tree));
	}

	//! An escape outside a class
	int32_t Escaped() {
		cursor++; // the backslash
		escaped_node = -1;
		Ranges set;
		auto c = Escape(false, false, set);
		if (escaped_node >= 0) {
			return escaped_node;
		}
		return Character(c >= 0 ? Single(uint32_t(c)) : std::move(set));
	}
	int32_t escaped_node = -1;

	int32_t Quantified(int32_t atom) {
		auto c = Peek();
		int32_t minimum, maximum;
		bool question = false, open = false;
		switch (c) {
		case '?':
			question = true;
			minimum = 0;
			maximum = 1;
			c = Next();
			break;
		case '*':
		case '+':
			open = true;
			minimum = c == '+';
			maximum = MAX_REPEAT;
			c = Next();
			break;
		case '{': {
			if (!AsciiDigit(At(cursor + 1))) {
				Fail("Illegal repetition");
			}
			cursor++;
			int64_t low = 0, high;
			c = Read();
			auto number = [&](int64_t &value) {
				while (AsciiDigit(c)) {
					value = value * 10 + int64_t(c - '0');
					if (value > INT_MAX) {
						Fail("Illegal repetition range");
					}
					c = Read();
				}
			};
			number(low);
			high = low;
			if (c == ',') {
				c = Read();
				high = MAX_REPEAT;
				open = c == '}';
				if (!open) {
					high = 0;
					number(high);
				}
			}
			if (c != '}') {
				Fail("Unclosed counted closure");
			}
			if (high < low) {
				Fail("Illegal repetition range");
			}
			minimum = int32_t(low);
			maximum = int32_t(high);
			c = Peek();
			break;
		}
		default:
			return atom;
		}
		Tree tree;
		tree.kind = Syntax::REPEAT;
		if (c == '?' || c == '+') {
			Next();
			tree.type = c == '?' ? LAZY : POSSESSIVE;
		}
		tree.a = minimum;
		tree.b = maximum;
		tree.c = question;
		tree.d = open && tree.type == GREEDY && trees[size_t(atom)].kind == Syntax::CHARACTER;
		tree.children.push_back(atom);
		return Add(std::move(tree));
	}

	string GroupName(uint32_t c) {
		if (!AsciiLetter(c)) {
			Fail("capturing group name does not start with a Latin letter");
		}
		string name;
		do {
			name += char(c);
			c = Read();
		} while (AsciiLetter(c) || AsciiDigit(c));
		if (c != '>') {
			Fail("named capturing group is missing trailing '>'");
		}
		return name;
	}

	int32_t Group() {
		auto saved = flags;
		Tree tree;
		tree.kind = Syntax::GROUP;
		size_t begin = 0;
		auto c = Next();
		if (c == '?') {
			c = Skip();
			switch (c) {
			case ':':
				break;
			case '=':
			case '!':
				tree.kind = Syntax::LOOK_AHEAD;
				tree.a = c == '!';
				break;
			case '>':
				tree.kind = Syntax::ATOMIC;
				break;
			case '<':
				c = Read();
				if (c != '=' && c != '!') {
					auto name = GroupName(c);
					if (regex.names.count(name)) {
						Fail("Named capturing group <" + name + "> is already defined");
					}
					tree.a = ++group_count;
					regex.names[name] = group_count;
					break;
				}
				tree.kind = Syntax::LOOK_BEHIND;
				tree.a = c == '!';
				begin = cursor;
				break;
			case '$':
			case '@':
				Fail("Unknown group type");
			default:
				cursor--;
				Flags();
				c = Read();
				if (c == ')') {
					return -1;
				}
				if (c != ':') {
					Fail("Unknown inline modifier");
				}
				break;
			}
		} else {
			tree.a = ++group_count;
		}
		auto body = Alternation();
		if (tree.kind == Syntax::LOOK_BEHIND) {
			auto study = Examine(body);
			if (!study.bounded) {
				Fail("Look-behind group does not have an obvious maximum length");
			}
			tree.minimum = study.minimum;
			tree.maximum = study.maximum;
			tree.by_code_point = std::any_of(text.begin() + int64_t(std::min(begin, length)), text.end(), Supplementary);
		}
		tree.children.push_back(body);
		Accept(')', "Unclosed group");
		flags = saved;
		return Quantified(Add(std::move(tree)));
	}

	void Flags() {
		bool on = true;
		for (auto c = Peek();; c = Next()) {
			uint32_t flag;
			switch (c) {
			case 'i':
				flag = CASE_INSENSITIVE;
				break;
			case 'm':
				flag = MULTILINE;
				break;
			case 's':
				flag = DOTALL;
				break;
			case 'd':
				flag = UNIX_LINES;
				break;
			case 'u':
				flag = UNICODE_CASE;
				break;
			case 'c':
				flag = 0; // canonical equivalence: accepted, without an effect here
				break;
			case 'x':
				flag = COMMENTS;
				break;
			case 'U':
				flag = UNICODE_CLASS | UNICODE_CASE;
				break;
			case '-':
				if (!on) {
					return;
				}
				on = false;
				continue;
			default:
				return;
			}
			flags = on ? flags | flag : flags & ~flag;
		}
	}

	//===--------------------------------------------------------------------===//
	// Characters
	//===--------------------------------------------------------------------===//

	//! The code points Character.toLowerCase(Character.toUpperCase(x)) takes to `folded`
	static void AddFolded(Ranges &result, uint32_t folded) {
		static const auto classes = [] {
			std::unordered_map<uint32_t, vector<uint32_t>> map;
			for (auto &entry : CaseMappings()) {
				map[ToLower(entry.second.upper)].push_back(entry.first);
			}
			return map;
		}();
		auto it = classes.find(folded);
		if (it != classes.end()) {
			for (auto cp : it->second) {
				result.push_back(cp);
				result.push_back(cp);
			}
		}
	}

	Ranges Single(uint32_t c) const {
		Ranges result {c, c};
		if (Is(CASE_INSENSITIVE)) {
			if (Is(UNICODE_CASE)) {
				auto upper = ToUpper(c), lower = ToLower(upper);
				if (upper != lower) {
					result = {lower, lower};
					AddFolded(result, lower);
				}
			} else if (AsciiLetter(c)) {
				result.push_back(c ^ 32);
				result.push_back(c ^ 32);
			}
			Normalize(result);
		}
		return result;
	}

	//! A character of a class: those below 256 fold within Latin-1, but for the ones with partners elsewhere
	Ranges ClassSingle(uint32_t c) const {
		Beyond(Is(CASE_INSENSITIVE) && Is(UNICODE_CASE));
		if (c < 256 && Is(CASE_INSENSITIVE) && Is(UNICODE_CASE)) {
			switch (c) {
			case 0xFF:
			case 0xB5:
			case 'I':
			case 'i':
			case 'S':
			case 's':
			case 'K':
			case 'k':
			case 0xC5:
			case 0xE5:
				break;
			default: {
				Ranges result {c, c};
				for (auto other : {ToUpper(c), ToLower(c)}) {
					if (other < 256) {
						result.push_back(other);
						result.push_back(other);
					}
				}
				Normalize(result);
				return result;
			}
			}
		}
		return Single(c);
	}

	Ranges ClassRange(uint32_t first, uint32_t last) const {
		Ranges result {first, last};
		if (Is(CASE_INSENSITIVE)) {
			Beyond(true);
			auto in = [&](uint32_t c) {
				return c >= first && c <= last;
			};
			if (Is(UNICODE_CASE)) {
				for (auto &entry : CaseMappings()) {
					auto upper = entry.second.upper;
					if (in(upper) || in(ToLower(upper))) {
						result.push_back(entry.first);
						result.push_back(entry.first);
					}
				}
			} else {
				for (uint32_t c = 'A'; c <= 'Z'; c++) {
					if (in(c) || in(c + 32)) {
						result.insert(result.end(), {c, c, c + 32, c + 32});
					}
				}
			}
			Normalize(result);
		}
		return result;
	}

	Ranges Digits() const {
		Beyond(Is(UNICODE_CLASS));
		return Is(UNICODE_CLASS) ? Categories(ND) : Ranges {'0', '9'};
	}
	static Ranges UnicodeWord() {
		return Union(Union(Table(JAVA_ALPHABETIC), Categories(MN | ME | MC | ND | PC)), {0x200C, 0x200D});
	}
	//! Java's search steps over whole characters when a class is of a kind that can reach beyond the BMP
	void Beyond(bool can) const {
		regex.supplementary = regex.supplementary || can;
	}
	Ranges Word() const {
		Beyond(Is(UNICODE_CLASS));
		return Is(UNICODE_CLASS) ? UnicodeWord() : Ranges {'0', '9', 'A', 'Z', '_', '_', 'a', 'z'};
	}
	Ranges Space() const {
		Beyond(Is(UNICODE_CLASS));
		return Is(UNICODE_CLASS) ? Table(JAVA_WHITE_SPACE_PROPERTY) : Ranges {9, 13, ' ', ' '};
	}

	int32_t Octal() {
		auto n = Read();
		if (OctalDigit(n)) {
			auto m = Read();
			if (OctalDigit(m)) {
				auto o = Read();
				if (OctalDigit(o) && n <= '3') {
					return int32_t((n - '0') * 64 + (m - '0') * 8 + (o - '0'));
				}
				cursor--;
				return int32_t((n - '0') * 8 + (m - '0'));
			}
			cursor--;
			return int32_t(n - '0');
		}
		Fail("Illegal octal escape sequence");
	}

	int32_t Hexadecimal() {
		auto n = Read();
		if (HexDigit(n) >= 0) {
			auto m = Read();
			if (HexDigit(m) >= 0) {
				return HexDigit(n) * 16 + HexDigit(m);
			}
		} else if (n == '{' && HexDigit(Peek()) >= 0) {
			int32_t value = 0;
			while (HexDigit(n = Read()) >= 0) {
				value = value * 16 + HexDigit(n);
				if (value > int32_t(LAST_CODE_POINT)) {
					Fail("Hexadecimal codepoint is too big");
				}
			}
			if (n != '}') {
				Fail("Unclosed hexadecimal escape sequence");
			}
			return value;
		}
		Fail("Illegal hexadecimal escape sequence");
	}

	int32_t Utf16Unit() {
		int32_t value = 0;
		for (int i = 0; i < 4; i++) {
			auto digit = HexDigit(Read());
			if (digit < 0) {
				Fail("Illegal Unicode escape sequence");
			}
			value = value * 16 + digit;
		}
		return value;
	}

	int32_t Unicode() {
		auto value = Utf16Unit();
		if (HighSurrogate(uint32_t(value))) {
			auto saved = cursor;
			if (Read() == '\\' && Read() == 'u') {
				auto low = Utf16Unit();
				if (LowSurrogate(uint32_t(low))) {
					return 0x10000 + ((value - 0xD800) << 10) + (low - 0xDC00);
				}
			}
			cursor = saved;
		}
		return value;
	}

	//! The escape after a backslash: a character, or -1 with `set` or (outside a class) escaped_node
	int32_t Escape(bool in_class, bool range, Ranges &set) {
		auto c = At(cursor);
		cursor++;
		auto node = [&](int32_t made) {
			if (in_class) {
				Fail("Illegal/unsupported escape sequence");
			}
			escaped_node = made;
			return -1;
		};
		auto give = [&](Ranges ranges) {
			set = std::move(ranges);
			return -1;
		};
		if (AsciiDigit(c) && c != '0') {
			if (in_class) {
				Fail("Illegal/unsupported escape sequence");
			}
			// more digits while such a group exists
			auto group = int64_t(c - '0');
			while (AsciiDigit(Peek()) && group * 10 + int64_t(Peek() - '0') <= group_count) {
				group = group * 10 + int64_t(Read() - '0');
			}
			return node(Leaf(Syntax::REFERENCE, int32_t(group), Is(CASE_INSENSITIVE), Is(UNICODE_CASE)));
		}
		if (!AsciiLetter(c) && c != '0') {
			if (c == 0 && cursor > length) {
				Fail("Unexpected internal error");
			}
			return int32_t(c);
		}
		static const Ranges HORIZONTAL {9,      9,      ' ',    ' ',    0xA0,   0xA0,   0x1680, 0x1680, 0x180E,
		                                0x180E, 0x2000, 0x200A, 0x202F, 0x202F, 0x205F, 0x205F, 0x3000, 0x3000};
		static const Ranges VERTICAL {10, 13, 0x85, 0x85, 0x2028, 0x2029};
		switch (c) {
		case '0':
			return Octal();
		case 'A':
			return node(in_class ? 0 : Leaf(Syntax::ASSERTION, BEGIN));
		case 'B':
			return node(in_class ? 0 : Leaf(Syntax::ASSERTION, Is(UNICODE_CLASS) ? NOT_UNICODE_BOUNDARY : NOT_BOUNDARY));
		case 'D':
			return give(Negate(Digits()));
		case 'G':
			return node(in_class ? 0 : Leaf(Syntax::ASSERTION, LAST_MATCH));
		case 'H':
			return give(Negate(HORIZONTAL));
		case 'N':
			Fail("\\N{...} character names are not supported by the dialect");
		case 'R':
			return node(in_class ? 0 : Leaf(Syntax::LINE_BREAK));
		case 'S':
			return give(Negate(Space()));
		case 'V':
			return give(Negate(VERTICAL));
		case 'W':
			return give(Negate(Word()));
		case 'X':
			return node(in_class ? 0 : Leaf(Syntax::GRAPHEME));
		case 'Z':
			return node(in_class ? 0 : Leaf(Syntax::ASSERTION, Is(UNIX_LINES) ? UNIX_DOLLAR : DOLLAR));
		case 'a':
			return 7;
		case 'b':
			if (!in_class && Peek() == '{' && At(cursor + 1) == 'g') {
				Skip();
				if (Read() == '}') {
					return node(Leaf(Syntax::ASSERTION, GRAPHEME_BOUNDARY));
				}
				Fail("Illegal/unsupported escape sequence");
			}
			return node(in_class ? 0 : Leaf(Syntax::ASSERTION, Is(UNICODE_CLASS) ? UNICODE_BOUNDARY : BOUNDARY));
		case 'c':
			if (cursor < length) {
				return int32_t(Read() ^ 64);
			}
			Fail("Illegal control escape sequence");
		case 'd':
			return give(Digits());
		case 'e':
			return 27;
		case 'f':
			return 12;
		case 'h':
			return give(HORIZONTAL);
		case 'k': {
			if (in_class) {
				break;
			}
			if (Read() != '<') {
				Fail("\\k is not followed by '<' for named capturing group");
			}
			auto name = GroupName(Read());
			auto found = regex.names.find(name);
			if (found == regex.names.end()) {
				Fail("named capturing group <" + name + "> does not exist");
			}
			return node(Leaf(Syntax::REFERENCE, found->second, Is(CASE_INSENSITIVE), Is(UNICODE_CASE)));
		}
		case 'n':
			return 10;
		case 'r':
			return 13;
		case 's':
			return give(Space());
		case 't':
			return 9;
		case 'u':
			return Unicode();
		case 'v':
			return range ? 11 : give(VERTICAL);
		case 'w':
			return give(Word());
		case 'x':
			return Hexadecimal();
		case 'z':
			return node(in_class ? 0 : Leaf(Syntax::ASSERTION, END));
		default:
			break;
		}
		Fail("Illegal/unsupported escape sequence");
	}

	//===--------------------------------------------------------------------===//
	// Classes: `[` is read; unions, intersections, and what Java makes of an incomplete one
	//===--------------------------------------------------------------------===//

	Ranges Class(bool consume) {
		if (++depth > JavaRegex::MAX_NESTING) {
			Fail("too many nested groups");
		}
		Ranges result = ClassBody(consume);
		depth--;
		return result;
	}

	Ranges ClassBody(bool consume) {
		bool negated = false;
		bool has_all = false, has_last = false, has_plain = false;
		Ranges all, last, plain; // everything so far, the last part, single characters not yet in `all`
		auto add = [&](const Ranges &part) {
			all = has_all ? Union(all, part) : part;
			has_all = true;
		};
		auto c = Peek();
		if (c == '^' && cursor > 0 && At(cursor - 1) == '[') {
			c = Next();
			negated = true;
		}
		while (true) {
			if (c == '[') {
				Next();
				last = Class(true);
				has_last = true;
				add(last);
				c = Peek();
				continue;
			}
			if (c == '&') {
				c = Next();
				if (c == '&') {
					c = Next();
					bool has_right = false;
					Ranges right;
					while (c != ']' && c != '&') {
						if (c == '[') {
							Next();
							auto part = Class(true);
							right = has_right ? Union(right, part) : part;
						} else {
							auto part = Class(false);
							right = has_right ? Union(right, part) : part;
						}
						has_right = true;
						c = Peek();
					}
					if (has_plain) {
						if (!has_all) {
							last = plain;
							has_last = true;
						}
						add(plain);
						plain.clear();
						has_plain = false;
					}
					if (has_right) {
						last = right;
						has_last = true;
					}
					if (!has_all) {
						if (!has_right) {
							Fail("Bad class syntax");
						}
						all = right;
						has_all = true;
					} else if (has_last) {
						all = Intersect(all, last);
					} else {
						// Java forgets the part before && here, and fails once a character is in all the others
						failing = Union(failing, all);
						all.clear();
					}
					continue;
				}
				cursor--; // a literal &
			} else if (c == 0 && AtEnd()) {
				Fail("Unclosed character class");
			} else if (c == ']' && (has_all || has_plain)) {
				if (consume) {
					Next();
				}
				if (has_plain) {
					add(plain);
				}
				return negated ? Negate(all) : all;
			}
			Ranges part;
			if (ClassPart(part)) {
				plain = Union(plain, part);
				has_plain = true;
				has_last = false;
			} else {
				last = part;
				has_last = true;
				add(part);
			}
			c = Peek();
		}
	}

	//! A character, a range, an escape or a property; true for a single character below 256
	bool ClassPart(Ranges &part) {
		int64_t c = Peek();
		if (c == '\\') {
			auto escape = At(cursor + 1);
			if (escape == 'p' || escape == 'P') {
				part = Property();
				return false;
			}
			auto range = At(cursor + 2) == '-';
			cursor++;
			c = Escape(true, range, part);
			if (c < 0) {
				return false;
			}
		} else {
			Next();
		}
		auto single = [&]() {
			part = ClassSingle(uint32_t(c));
			if (c >= 256) {
				return false;
			}
			if (!Is(CASE_INSENSITIVE) || !Is(UNICODE_CASE)) {
				return true;
			}
			return !(c == 0xFF || c == 0xB5 || c == 'I' || c == 'i' || c == 'S' || c == 's' || c == 'K' || c == 'k' ||
			         c == 0xC5 || c == 0xE5);
		};
		if (Peek() == '-') {
			auto end = At(cursor + 1);
			if (end == '[') {
				return single();
			}
			if (end != ']') {
				Next();
				int64_t last = Peek();
				if (last == '\\') {
					Ranges ignored;
					cursor++;
					last = Escape(true, true, ignored);
				} else {
					Next();
				}
				if (last < c) {
					Fail("Illegal character range");
				}
				part = ClassRange(uint32_t(c), uint32_t(last));
				return false;
			}
		}
		return single();
	}

	//===--------------------------------------------------------------------===//
	// \p{...}
	//===--------------------------------------------------------------------===//

	static bool Block(const string &name, Ranges &out) {
		auto key = AsciiUpperCase(name);
		for (auto &block : JAVA_BLOCK_NAMES) {
			if (key == block.name) {
				if (block.first <= block.last) {
					out = {block.first, block.last};
				}
				return true;
			}
		}
		return false;
	}

	static bool Script(const string &name, Ranges &out) {
		auto key = AsciiUpperCase(name);
		for (auto &script : JAVA_SCRIPT_NAMES) {
			if (key == script.name) {
				constexpr size_t COUNT = sizeof(JAVA_SCRIPT_RUNS) / sizeof(uint32_t);
				for (size_t i = 0; i < COUNT; i++) {
					if ((JAVA_SCRIPT_RUNS[i] & 0xFF) == script.script) {
						out.push_back(JAVA_SCRIPT_RUNS[i] >> 8);
						out.push_back(i + 1 < COUNT ? (JAVA_SCRIPT_RUNS[i + 1] >> 8) - 1 : LAST_CODE_POINT);
					}
				}
				Normalize(out);
				return true;
			}
		}
		return false;
	}

	static Ranges AnyCase() {
		return Union(Union(Table(JAVA_LOWER_CASE), Table(JAVA_UPPER_CASE)), Categories(LT));
	}
	static Ranges Graph() {
		return Negate(Categories(ZS | ZL | ZP | CC | CS | CN));
	}

	//! The binary properties of \p{Is...}; the POSIX names under (?U) are some of them
	bool Binary(const string &name, Ranges &out) const {
		auto key = AsciiUpperCase(name);
		auto fold = Is(CASE_INSENSITIVE);
		Beyond(true);
		if (key == "ALPHABETIC") {
			out = Table(JAVA_ALPHABETIC);
		} else if (key == "LETTER") {
			out = Categories(LETTER);
		} else if (key == "IDEOGRAPHIC") {
			out = Table(JAVA_IDEOGRAPHIC);
		} else if (key == "LOWERCASE") {
			out = fold ? AnyCase() : Table(JAVA_LOWER_CASE);
		} else if (key == "UPPERCASE") {
			out = fold ? AnyCase() : Table(JAVA_UPPER_CASE);
		} else if (key == "TITLECASE") {
			out = fold ? AnyCase() : Categories(LT);
		} else if (key == "WHITE_SPACE" || key == "WHITESPACE") {
			out = Table(JAVA_WHITE_SPACE_PROPERTY);
		} else if (key == "CONTROL") {
			out = Categories(CC);
		} else if (key == "PUNCTUATION") {
			out = Categories(PUNCTUATION);
		} else if (key == "HEX_DIGIT" || key == "HEXDIGIT") {
			out = Table(JAVA_HEX_DIGIT);
		} else if (key == "ASSIGNED") {
			out = Negate(Categories(CN));
		} else if (key == "NONCHARACTER_CODE_POINT" || key == "NONCHARACTERCODEPOINT") {
			out = Table(JAVA_NONCHARACTER);
		} else if (key == "DIGIT") {
			out = Categories(ND);
		} else if (key == "ALNUM") {
			out = Union(Table(JAVA_ALPHABETIC), Categories(ND));
		} else if (key == "BLANK") {
			out = Union(Categories(ZS), {9, 9});
		} else if (key == "GRAPH") {
			out = Graph();
		} else if (key == "PRINT") {
			out = Intersect(Union(Graph(), Union(Categories(ZS), {9, 9})), Negate(Categories(CC)));
		} else if (key == "WORD") {
			out = UnicodeWord();
		} else if (key == "JOIN_CONTROL" || key == "JOINCONTROL") {
			out = {0x200C, 0x200D};
		} else {
			return false;
		}
		return true;
	}

	bool Posix(const string &name, Ranges &out, bool any_case = false) const {
		static const std::pair<const char *, const char *> NAMES[] = {
		    {"Alpha", "ALPHABETIC"}, {"Lower", "LOWERCASE"}, {"Upper", "UPPERCASE"}, {"Space", "WHITE_SPACE"},
		    {"Punct", "PUNCTUATION"}, {"XDigit", "HEX_DIGIT"}, {"Alnum", "ALNUM"},    {"Cntrl", "CONTROL"},
		    {"Digit", "DIGIT"},      {"Blank", "BLANK"},     {"Graph", "GRAPH"},     {"Print", "PRINT"}};
		for (auto &entry : NAMES) {
			if (name == entry.first || (any_case && AsciiUpperCase(name) == AsciiUpperCase(entry.first))) {
				return Binary(entry.second, out);
			}
		}
		return false;
	}

	//! General categories, the ASCII classes and java.lang.Character's methods
	bool Named(const string &name, Ranges &out) const {
		auto fold = Is(CASE_INSENSITIVE);
		static const std::pair<const char *, uint32_t> CATEGORIES[] = {
		    {"Cn", CN}, {"Lu", LU}, {"Ll", LL}, {"Lt", LT}, {"Lm", LM}, {"Lo", LO}, {"Mn", MN}, {"Me", ME},
		    {"Mc", MC}, {"Nd", ND}, {"Nl", NL}, {"No", NO}, {"Zs", ZS}, {"Zl", ZL}, {"Zp", ZP}, {"Cc", CC},
		    {"Cf", CF}, {"Co", CO}, {"Cs", CS}, {"Pd", PD}, {"Ps", PS}, {"Pe", PE}, {"Pc", PC}, {"Po", PO},
		    {"Sm", SM}, {"Sc", SC}, {"Sk", SK}, {"So", SO}, {"Pi", PI}, {"Pf", PF}, {"L", LETTER},
		    {"M", MN | ME | MC}, {"N", ND | NL | NO}, {"Z", ZS | ZL | ZP}, {"C", CC | CF | CO | CS | CN},
		    {"P", PUNCTUATION}, {"S", SM | SC | SK | SO}, {"LC", LU | LL | LT}, {"LD", LETTER | ND}};
		for (auto &entry : CATEGORIES) {
			if (name == entry.first) {
				Beyond(true);
				auto cased = entry.second == LU || entry.second == LL || entry.second == LT;
				out = Categories(cased && fold ? LU | LL | LT : entry.second);
				return true;
			}
		}
		static const std::pair<const char *, Ranges> ASCII[] = {
		    {"L1", {0, 255}},
		    {"all", {0, LAST_CODE_POINT}},
		    {"ASCII", {0, 127}},
		    {"Alnum", {'0', '9', 'A', 'Z', 'a', 'z'}},
		    {"Alpha", {'A', 'Z', 'a', 'z'}},
		    {"Blank", {9, 9, ' ', ' '}},
		    {"Cntrl", {0, 31, 127, 127}},
		    {"Digit", {'0', '9'}},
		    {"Graph", {'!', '~'}},
		    {"Lower", {'a', 'z'}},
		    {"Print", {' ', '~'}},
		    {"Punct", {'!', '/', ':', '@', '[', '`', '{', '~'}},
		    {"Space", {9, 13, ' ', ' '}},
		    {"Upper", {'A', 'Z'}},
		    {"XDigit", {'0', '9', 'A', 'F', 'a', 'f'}}};
		for (auto &entry : ASCII) {
			if (name == entry.first) {
				out = entry.second;
				if (fold && (name == "Lower" || name == "Upper")) {
					out = {'A', 'Z', 'a', 'z'};
				}
				Beyond(name == "all");
				return true;
			}
		}
		if (name.compare(0, 4, "java") != 0) {
			return false;
		}
		auto method = name.substr(4);
		Beyond(true);
		if (method == "LowerCase") {
			out = fold ? AnyCase() : Table(JAVA_LOWER_CASE);
		} else if (method == "UpperCase") {
			out = fold ? AnyCase() : Table(JAVA_UPPER_CASE);
		} else if (method == "TitleCase") {
			out = fold ? AnyCase() : Categories(LT);
		} else if (method == "Alphabetic") {
			out = Table(JAVA_ALPHABETIC);
		} else if (method == "Ideographic") {
			out = Table(JAVA_IDEOGRAPHIC);
		} else if (method == "Digit") {
			out = Categories(ND);
		} else if (method == "Defined") {
			out = Negate(Categories(CN));
		} else if (method == "Letter") {
			out = Categories(LETTER);
		} else if (method == "LetterOrDigit") {
			out = Categories(LETTER | ND);
		} else if (method == "JavaIdentifierStart") {
			out = Table(JAVA_IDENTIFIER_START);
		} else if (method == "JavaIdentifierPart") {
			out = Table(JAVA_IDENTIFIER_PART);
		} else if (method == "UnicodeIdentifierStart") {
			out = Table(JAVA_UNICODE_IDENTIFIER_START);
		} else if (method == "UnicodeIdentifierPart") {
			out = Table(JAVA_UNICODE_IDENTIFIER_PART);
		} else if (method == "IdentifierIgnorable") {
			out = Table(JAVA_IDENTIFIER_IGNORABLE);
		} else if (method == "SpaceChar") {
			out = Categories(ZS | ZL | ZP);
		} else if (method == "Whitespace") {
			out = Table(JAVA_WHITESPACE);
		} else if (method == "ISOControl") {
			out = {0, 0x1F, 0x7F, 0x9F};
		} else if (method == "Mirrored") {
			out = Table(JAVA_MIRRORED);
		} else {
			return false;
		}
		return true;
	}

	//! \p or \P at the cursor
	Ranges Property() {
		cursor++;
		auto complement = At(cursor) == 'P';
		auto c = Next();
		string name;
		auto append = [&](uint32_t cp) {
			name += cp < 0x80 ? char(cp) : '?'; // (no name has another character)
		};
		if (c != '{') {
			append(At(cursor));
			Read();
		} else {
			cursor++;
			auto begin = cursor;
			while (cursor < length && text[cursor] != '}') {
				append(text[cursor++]);
			}
			if (cursor >= length) {
				Fail("Unclosed character family");
			}
			if (begin == cursor) {
				Fail("Empty character family");
			}
			cursor++;
		}
		Ranges set;
		bool known = false;
		auto equals = name.find('=');
		if (equals != string::npos) {
			auto value = name.substr(equals + 1);
			auto key = AsciiUpperCase(name.substr(0, equals));
			if (key == "SC" || key == "SCRIPT") {
				known = Script(value, set);
			} else if (key == "BLK" || key == "BLOCK") {
				known = Block(value, set);
			} else if (key == "GC" || key == "GENERAL_CATEGORY") {
				known = Named(value, set);
			}
			if (!known) {
				Fail("Unknown Unicode property {name=<" + name.substr(0, equals) + ">, value=<" + value + ">}");
			}
		} else {
			if (name.compare(0, 2, "In") == 0) {
				known = Block(name.substr(2), set);
				Beyond(true);
			} else if (name.compare(0, 2, "Is") == 0) {
				auto rest = name.substr(2);
				known = Binary(rest, set) || Posix(rest, set, true) || Named(rest, set) || Script(rest, set);
			} else {
				known = (Is(UNICODE_CLASS) && Posix(name, set)) || Named(name, set);
			}
			if (!known) {
				Fail("Unknown character property name {" + name + "}");
			}
		}
		if (complement) {
			regex.supplementary = true;
			set = Negate(set);
		}
		return set;
	}
};

//===--------------------------------------------------------------------===//
// The same pattern in RE2's syntax
//===--------------------------------------------------------------------===//

class Re2Writer {
public:
	Re2Writer(const Parser &parser_p, JavaRegex &regex_p) : parser(parser_p), regex(regex_p) {
	}

	bool ok = true;
	bool groups = true;
	string out;

	void Write(int32_t index, bool repeated) {
		auto &tree = parser.trees[size_t(index)];
		if (!ok) {
			return;
		}
		switch (tree.kind) {
		case Syntax::SEQUENCE:
			for (auto child : tree.children) {
				auto alternation = parser.trees[size_t(child)].kind == Syntax::ALTERNATION;
				out += alternation ? "(?:" : "";
				Write(child, repeated);
				out += alternation ? ")" : "";
			}
			break;
		case Syntax::ALTERNATION:
			for (size_t i = 0; i < tree.children.size(); i++) {
				out += i ? "|" : "";
				Write(tree.children[i], repeated);
			}
			break;
		case Syntax::CHARACTER:
			WriteSet(parser.sets[size_t(tree.a)]);
			ok = ok && parser.failures.empty();
			break;
		case Syntax::GROUP:
			// a group inside a loop: Java can keep what an abandoned iteration matched, and restores an outer one
			groups = groups && !(tree.a && repeated);
			out += tree.a ? "(" : "(?:";
			Write(tree.children[0], repeated);
			out += ")";
			break;
		case Syntax::ASSERTION:
			switch (tree.a) {
			case BEGIN:
				out += "^";
				break;
			case END:
				out += "\\z";
				break;
			case DOLLAR:
			case UNIX_DOLLAR:
				regex.end_anchor = true;
				out += "$";
				break;
			case BOUNDARY:
			case NOT_BOUNDARY:
				regex.word_boundary = true;
				out += tree.a == BOUNDARY ? "\\b" : "\\B";
				break;
			default:
				ok = false;
			}
			break;
		case Syntax::REPEAT: {
			auto &child = parser.trees[size_t(tree.children[0])];
			auto many = tree.b > 1;
			if (tree.type == POSSESSIVE || (child.kind != Syntax::CHARACTER && child.kind != Syntax::GROUP) ||
			    (tree.b != MAX_REPEAT && tree.b > 1000) || tree.a > 1000 ||
			    (child.kind == Syntax::GROUP && many && parser.Examine(tree.children[0]).minimum == 0)) {
				ok = false; // (an iteration that matches nothing ends Java's loop)
				break;
			}
			if (child.kind == Syntax::GROUP) {
				// the group itself, when no other loop is around it, is its last iteration in both
				groups = groups && !(child.a && repeated);
				out += child.a ? "(" : "(?:";
				Write(child.children[0], repeated || many);
				out += ")";
			} else {
				Write(tree.children[0], repeated);
			}
			if (tree.c) {
				out += "?";
			} else if (tree.b == MAX_REPEAT && tree.a <= 1) {
				out += tree.a ? "+" : "*";
			} else {
				out += "{" + std::to_string(tree.a);
				if (tree.b == MAX_REPEAT) {
					out += ",";
				} else if (tree.b != tree.a) {
					out += "," + std::to_string(tree.b);
				}
				out += "}";
			}
			out += tree.type == LAZY ? "?" : "";
			break;
		}
		default:
			ok = false;
		}
	}

private:
	const Parser &parser;
	JavaRegex &regex;

	void WriteCharacter(uint32_t c, bool in_class) {
		if (c < 0x20 || c == 0x7F || c > 0x7E) {
			char buffer[16];
			snprintf(buffer, sizeof(buffer), "\\x{%X}", c);
			out += buffer;
			return;
		}
		if (strchr(in_class ? "\\[]^-&:" : "\\^$.|?*+()[]{}", int(c))) {
			out += '\\';
		}
		out += char(c);
	}
	void WriteRanges(const Ranges &ranges, const char *open) {
		out += open;
		for (size_t i = 0; i < ranges.size(); i += 2) {
			WriteCharacter(ranges[i], true);
			if (ranges[i + 1] > ranges[i]) {
				if (ranges[i + 1] > ranges[i] + 1) {
					out += '-';
				}
				WriteCharacter(ranges[i + 1], true);
			}
		}
		out += ']';
	}
	void WriteSet(const Ranges &full) {
		// a subject from UTF-8 has no lone surrogate
		auto ranges = Intersect(full, {0, 0xD7FF, 0xE000, LAST_CODE_POINT});
		if (ranges.empty()) {
			ok = false;
			return;
		}
		if (ranges.size() == 2 && ranges[0] == ranges[1]) {
			WriteCharacter(ranges[0], false);
			return;
		}
		if (ranges == Ranges {'0', '9'}) {
			out += "\\d";
			return;
		}
		if (ranges == Ranges {'0', '9', 'A', 'Z', '_', '_', 'a', 'z'}) {
			out += "\\w";
			return;
		}
		auto others = Negate(Union(ranges, {0xD800, 0xDFFF}));
		if (others.empty()) {
			out += "(?s:.)";
		} else if (others.size() < ranges.size()) {
			WriteRanges(others, "[^");
		} else {
			WriteRanges(ranges, "[");
		}
	}
};

//===--------------------------------------------------------------------===//
// Matcher program
//===--------------------------------------------------------------------===//

enum Code : uint8_t {
	ACCEPT,
	CHAR,        // a = set
	SPLIT,       // alternatives
	GROUP_HEAD,  // a = local of the start
	GROUP_TAIL,  // a = local, b = group (0: none)
	LOOP_INIT,   // a = the LOOP
	LOOP,        // alternatives[0] = body, a = local of the count, b = local of the start, c = min, d = max; type
	REPEAT_CHAR, // a = set, b = iterations count for `last`, c = min, d = max; type
	REPEAT_ONE,  // alternatives[0] = body (ends with ACCEPT), b = group or 0, c = min, d = max; type
	SUB_ATOMIC,  // alternatives[0]
	SUB_AHEAD,   // alternatives[0], a = negated
	SUB_BEHIND,  // alternatives[0], a = negated, c = min, d = max, b = by code point
	BACK_REFERENCE,
	ASSERT,
	LINE_BREAK_NODE,
	GRAPHEME_NODE
};

class Builder {
public:
	Builder(const Parser &parser_p, JavaRegex &regex_p) : parser(parser_p), regex(regex_p) {
	}

	int32_t Add(Code kind, int32_t next, int32_t a = 0, int32_t b = 0, int32_t c = 0, int32_t d = 0) {
		Node node;
		node.kind = kind;
		node.next = next;
		node.a = a;
		node.b = b;
		node.c = c;
		node.d = d;
		regex.nodes.push_back(std::move(node));
		return int32_t(regex.nodes.size() - 1);
	}

	//! The program of a tree, going on at `next`. top: no loop and no assertion around it
	int32_t Build(int32_t index, int32_t next, bool top) {
		auto &tree = parser.trees[size_t(index)];
		switch (tree.kind) {
		case Syntax::SEQUENCE:
			for (size_t i = tree.children.size(); i-- > 0;) {
				next = Build(tree.children[i], next, top);
			}
			return next;
		case Syntax::ALTERNATION: {
			vector<int32_t> targets;
			for (auto child : tree.children) {
				targets.push_back(Build(child, next, top));
			}
			return Split(std::move(targets));
		}
		case Syntax::CHARACTER:
			return Add(CHAR, next, tree.a);
		case Syntax::NOTHING:
			return next;
		case Syntax::GROUP:
			return tree.a ? Group(tree, next, top) : Build(tree.children[0], next, top);
		case Syntax::ATOMIC:
			return Sub(SUB_ATOMIC, tree, next);
		case Syntax::LOOK_AHEAD:
			return Sub(SUB_AHEAD, tree, next);
		case Syntax::LOOK_BEHIND:
			return Sub(SUB_BEHIND, tree, next);
		case Syntax::REFERENCE:
			references = true;
			return Add(BACK_REFERENCE, next, tree.a, tree.b, tree.c);
		case Syntax::ASSERTION:
			return Add(ASSERT, next, tree.a);
		case Syntax::LINE_BREAK:
			return Add(LINE_BREAK_NODE, next);
		case Syntax::GRAPHEME:
			return Add(GRAPHEME_NODE, next);
		default:
			return Repeated(tree, next, top);
		}
	}

	bool references = false;

private:
	const Parser &parser;
	JavaRegex &regex;

	int32_t Split(vector<int32_t> targets) {
		auto node = Add(SPLIT, -1);
		regex.nodes[size_t(node)].alternatives = std::move(targets);
		return node;
	}

	int32_t Group(const Tree &tree, int32_t next, bool top) {
		auto local = regex.locals++;
		auto tail = Add(GROUP_TAIL, next, local, tree.a);
		return Add(GROUP_HEAD, Build(tree.children[0], tail, top), local);
	}

	int32_t Sub(Code kind, const Tree &tree, int32_t next) {
		auto body = Build(tree.children[0], Add(ACCEPT, -1), false);
		auto node = Add(kind, next, tree.a, tree.by_code_point, tree.minimum, tree.maximum);
		regex.nodes[size_t(node)].alternatives = {body};
		return node;
	}

	int32_t Repeated(const Tree &tree, int32_t next, bool top) {
		auto &child = parser.trees[size_t(tree.children[0])];
		if (child.kind == Syntax::CHARACTER) {
			auto node = Add(REPEAT_CHAR, next, child.a, !tree.d, tree.a, tree.b);
			regex.nodes[size_t(node)].type = tree.type;
			return node;
		}
		auto group = child.kind == Syntax::GROUP;
		if (!group || tree.type == POSSESSIVE) {
			// each iteration as a whole; a group sets itself
			auto body = Build(tree.children[0], Add(ACCEPT, -1), false);
			auto node = Add(REPEAT_ONE, next, 0, 0, tree.a, tree.b);
			regex.nodes[size_t(node)].alternatives = {body};
			regex.nodes[size_t(node)].type = tree.type;
			return node;
		}
		if (tree.c) {
			auto body = Build(tree.children[0], next, top);
			return tree.type == GREEDY ? Split({body, next}) : Split({next, body});
		}
		if (parser.Examine(child.children[0]).single) {
			auto body = Build(child.children[0], Add(ACCEPT, -1), false);
			auto node = Add(REPEAT_ONE, next, 0, child.a, tree.a, tree.b);
			regex.nodes[size_t(node)].alternatives = {body};
			regex.nodes[size_t(node)].type = tree.type;
			return node;
		}
		auto count = regex.locals++, begin = regex.locals++;
		auto loop = Add(LOOP, next, count, begin, tree.a, tree.b);
		regex.nodes[size_t(loop)].type = tree.type;
		// a position from which an iteration of an outermost loop failed fails again
		auto memo = top && tree.type == GREEDY && tree.b == MAX_REPEAT ? regex.memos++ : -1;
		auto tail = Add(GROUP_TAIL, loop, begin, child.a);
		auto body = Add(GROUP_HEAD, Build(child.children[0], tail, false), begin);
		regex.nodes[size_t(loop)].alternatives = {body, memo};
		return Add(LOOP_INIT, next, loop);
	}
};

//===--------------------------------------------------------------------===//
// Matcher
//===--------------------------------------------------------------------===//

enum FrameKind : int32_t {
	TRY,        // node a, position b
	ALTERNATIVE, // the alternative c of SPLIT a, position b
	GROUP_VALUE, // group a was [b, c)
	LOCAL,       // local a was b
	GIVE_BACK_LATER, // GIVE_BACK below a run of iterations of another length of the same REPEAT
	GIVE_BACK,   // REPEAT a: position b, c iterations to give back, d long each (0: a character); group [e, f)
	ONE_MORE,    // lazy REPEAT a: position b, c iterations done
	LEAVE_LOOP,  // LOOP a at b, whose iteration failed
	ENTER_LOOP   // lazy LOOP a at b: one more iteration
};

struct Frame {
	int32_t kind, a, b, c, d, e, f;
};

constexpr size_t MAX_FRAMES = size_t(1) << 26;

class Matcher {
public:
	Matcher(const JavaRegex &regex_p, const char16_t *subject_p, int32_t size_p, int32_t last_end_p,
	        vector<int32_t> &groups_p, const std::function<void()> &interrupted_p)
	    : regex(regex_p), subject(subject_p), size(size_p), last_end(last_end_p), groups(groups_p),
	      interrupted(interrupted_p), locals(size_t(regex_p.locals), -1), memos(size_t(regex_p.memos)), last(std::max(last_end_p, 0)) {
	}

	//! Matches from `node` at `position`; behind: the position a lookbehind has to end at. end takes the end.
	//! What a match leaves in the groups stays, and so does what an assertion set in a match that fails later.
	bool Run(int32_t node, int32_t position, int32_t behind, int32_t &end) {
		const auto base = frames.size();
		while (true) {
			if (++steps % 65536 == 0 && interrupted) {
				interrupted();
			}
			if (Step(node, position, behind)) {
				if (node < 0) {
					end = position;
					Keep(base);
					return true;
				}
				continue;
			}
			if (!Back(base, node, position)) {
				return false;
			}
		}
	}

private:
	const JavaRegex &regex;
	const char16_t *subject;
	const int32_t size;
	const int32_t last_end;
	vector<int32_t> &groups;
	const std::function<void()> &interrupted;
	vector<int32_t> locals;
	vector<std::unordered_set<int32_t>> memos;
	vector<Frame> frames;
	uint64_t steps = 0;
	int32_t last; // the end of the last match of anything Java matches as a whole

	void Push(int32_t kind, int32_t a, int32_t b, int32_t c = 0, int32_t d = 0, int32_t e = 0, int32_t f = 0) {
		if (frames.size() >= MAX_FRAMES) {
			throw JavaRegexTooDeep();
		}
		frames.push_back({kind, a, b, c, d, e, f});
	}
	void SetLocal(int32_t local, int32_t value) {
		Push(LOCAL, local, locals[size_t(local)]);
		locals[size_t(local)] = value;
	}
	void SetGroup(int32_t group, int32_t from, int32_t to) {
		groups[size_t(group) * 2] = from;
		groups[size_t(group) * 2 + 1] = to;
	}
	void SaveGroup(int32_t group) {
		Push(GROUP_VALUE, group, groups[size_t(group) * 2], groups[size_t(group) * 2 + 1]);
	}

	uint32_t At(int32_t i) const {
		uint32_t c = subject[i];
		if (HighSurrogate(c) && i + 1 < size && LowSurrogate(subject[i + 1])) {
			return 0x10000 + ((c - 0xD800) << 10) + (subject[i + 1] - 0xDC00);
		}
		return c;
	}
	uint32_t Before(int32_t i) const {
		uint32_t c = subject[i - 1];
		if (LowSurrogate(c) && i > 1 && HighSurrogate(subject[i - 2])) {
			return 0x10000 + ((uint32_t(subject[i - 2]) - 0xD800) << 10) + (c - 0xDC00);
		}
		return c;
	}
	static int32_t Width(uint32_t c) {
		return c > 0xFFFF ? 2 : 1;
	}
	bool Char(int32_t set, int32_t &position) const {
		if (position >= size) {
			return false;
		}
		auto c = At(position);
		if (!regex.sets[size_t(set)].Has(c)) {
			return false;
		}
		position += Width(c);
		return true;
	}

	//! A finished (part of a) match: its choices are dropped, the last iterations of its repeated groups set again
	//! (innermost first, as Java's calls return)
	void Keep(size_t base) {
		for (size_t i = frames.size(); i-- > base;) {
			auto &frame = frames[i];
			if (frame.kind == GIVE_BACK && frame.c > 0) {
				auto &node = regex.nodes[size_t(frame.a)];
				if (node.kind == REPEAT_ONE && node.b) {
					SetGroup(node.b, frame.b - frame.d, frame.b);
				}
			}
		}
		frames.resize(base);
	}

	//! Goes on from the last choice; false when there is none
	bool Back(size_t base, int32_t &node, int32_t &position) {
		while (frames.size() > base) {
			auto &frame = frames.back();
			switch (frame.kind) {
			case TRY:
				node = frame.a;
				position = frame.b;
				frames.pop_back();
				return true;
			case ALTERNATIVE: {
				auto &targets = regex.nodes[size_t(frame.a)].alternatives;
				node = targets[size_t(frame.c)];
				position = frame.b;
				if (size_t(++frame.c) == targets.size()) {
					frames.pop_back();
				}
				return true;
			}
			case GROUP_VALUE:
				SetGroup(frame.a, frame.b, frame.c);
				frames.pop_back();
				break;
			case LOCAL:
				locals[size_t(frame.a)] = frame.b;
				frames.pop_back();
				break;
			case GIVE_BACK_LATER:
				frame.kind = GIVE_BACK;
				break;
			case GIVE_BACK: {
				auto &repeat = regex.nodes[size_t(frame.a)];
				if (frame.c == 0) {
					frames.pop_back();
					break;
				}
				if (repeat.kind == REPEAT_CHAR) {
					frame.b -= frame.d ? frame.d : Width(Before(frame.b));
					frame.c--;
				} else {
					frame.b -= frame.d;
					frame.c--;
					if (repeat.b) {
						if (frame.c > 0) {
							SetGroup(repeat.b, frame.b - frame.d, frame.b);
						} else {
							SetGroup(repeat.b, frame.e, frame.f);
						}
					}
				}
				node = repeat.next;
				position = frame.b;
				if (frame.c == 0) {
					frames.pop_back();
				}
				return true;
			}
			case ONE_MORE: {
				auto &repeat = regex.nodes[size_t(frame.a)];
				auto from = frame.b, to = from;
				auto count = frame.c;
				auto self = frame.a;
				if (count >= repeat.d) {
					frames.pop_back();
					break;
				}
				bool matched;
				if (repeat.kind == REPEAT_CHAR) {
					matched = Char(repeat.a, to);
					last = matched ? to : last;
				} else {
					matched = Run(repeat.alternatives[0], from, -1, to);
				}
				if (!matched || to == from) {
					frames.pop_back();
					break;
				}
				if (repeat.kind == REPEAT_ONE && repeat.b) {
					SetGroup(repeat.b, from, to);
				}
				auto &same = frames.back(); // (Run may have moved the frames)
				same.b = to;
				same.c = count + 1;
				node = regex.nodes[size_t(self)].next;
				position = to;
				return true;
			}
			case LEAVE_LOOP: {
				auto &loop = regex.nodes[size_t(frame.a)];
				if (frame.c && loop.alternatives[1] >= 0 && !has_reference) {
					memos[size_t(loop.alternatives[1])].insert(frame.b);
				}
				node = loop.next;
				position = frame.b;
				frames.pop_back();
				return true;
			}
			default: { // ENTER_LOOP
				auto &loop = regex.nodes[size_t(frame.a)];
				position = frame.b;
				auto first = frame.c;
				frames.pop_back();
				SetLocal(loop.a, first ? 1 : locals[size_t(loop.a)] + 1);
				node = loop.alternatives[0];
				return true;
			}
			}
		}
		return false;
	}

	bool WordAt(uint32_t c, int32_t position, bool unicode) {
		if (unicode) {
			static const Ranges word = Union(
			    Union(Table(JAVA_ALPHABETIC), Categories(MN | ME | MC | ND | PC)), {0x200C, 0x200D});
			return Contains(word, c);
		}
		auto category = CategoryOf(c);
		if (c == '_' || (Bit(int(category)) & (LETTER | ND))) {
			return true;
		}
		if (category != 6) {
			return false;
		}
		// a combining mark belongs to the letter or digit before it
		for (auto i = position; i >= 0; i--) {
			auto base = At(i);
			auto kind = Bit(int(CategoryOf(base)));
			if (kind & (LETTER | ND)) {
				return true;
			}
			if (!(kind & MN)) {
				return false;
			}
		}
		return false;
	}
	bool WordBoundary(int32_t i, bool unicode) {
		auto left = i > 0 && WordAt(Before(i), i - 1, unicode);
		auto right = i < size && WordAt(At(i), i, unicode);
		return left != right;
	}

	static bool Terminator(uint32_t c) {
		return c == '\n' || c == '\r' || c == 0x85 || (c | 1) == 0x2029;
	}

	//! The end of the grapheme cluster that starts at `position`
	int32_t GraphemeEnd(int32_t position) const {
		utf8proc_int32_t state = 0;
		auto c = At(position);
		position += Width(c);
		while (position < size) {
			auto d = At(position);
			if (utf8proc_grapheme_break_stateful(utf8proc_int32_t(c), utf8proc_int32_t(d), &state)) {
				break;
			}
			position += Width(d);
			c = d;
		}
		return position;
	}

	bool Check(int32_t assertion, int32_t i) {
		switch (assertion) {
		case BEGIN:
			return i == 0;
		case END:
			return i == size;
		case LAST_MATCH:
			return i == last_end;
		case DOLLAR:
			if (i == size) {
				return true;
			}
			if (i == size - 2) {
				return subject[i] == '\r' && subject[i + 1] == '\n';
			}
			return i == size - 1 && Terminator(subject[i]) &&
			       !(subject[i] == '\n' && i > 0 && subject[i - 1] == '\r');
		case UNIX_DOLLAR:
			return i == size || (i == size - 1 && subject[i] == '\n');
		case MULTI_DOLLAR:
			return i == size ||
			       (Terminator(subject[i]) && !(subject[i] == '\n' && i > 0 && subject[i - 1] == '\r'));
		case MULTI_UNIX_DOLLAR:
			return i == size || subject[i] == '\n';
		case MULTI_CARET:
			if (i == size) {
				return false;
			}
			return i == 0 || (Terminator(subject[i - 1]) && !(subject[i - 1] == '\r' && subject[i] == '\n'));
		case MULTI_UNIX_CARET:
			return i != size && (i == 0 || subject[i - 1] == '\n');
		case BOUNDARY:
		case UNICODE_BOUNDARY:
			return WordBoundary(i, assertion == UNICODE_BOUNDARY);
		case NOT_BOUNDARY:
		case NOT_UNICODE_BOUNDARY:
			return !WordBoundary(i, assertion == NOT_UNICODE_BOUNDARY);
		default: // GRAPHEME_BOUNDARY
			if (i == 0 || i == size) {
				return true;
			}
			if (HighSurrogate(subject[i - 1]) && LowSurrogate(subject[i])) {
				return false;
			}
			// (Java asks for the next boundary after the end of what matched last, whatever that was)
			if (last >= size) {
				throw JavaRegexSyntaxError {"java.lang.StringIndexOutOfBoundsException"};
			}
			return GraphemeEnd(last) <= i;
		}
	}

	bool Reference(const Node &node, int32_t &position) {
		if (size_t(node.a) * 2 + 1 >= groups.size() || groups[size_t(node.a) * 2] < 0) {
			return false;
		}
		auto from = groups[size_t(node.a) * 2];
		auto count = groups[size_t(node.a) * 2 + 1] - from;
		if (count > size - position) {
			return false;
		}
		for (int32_t k = 0; k < count;) {
			if (!node.b) {
				if (subject[from + k] != subject[position + k]) {
					return false;
				}
				k++;
				continue;
			}
			auto x = At(from + k), y = At(position + k);
			if (x != y) {
				if (node.c) {
					auto ux = ToUpper(x), uy = ToUpper(y);
					if (ux != uy && ToLower(ux) != ToLower(uy)) {
						return false;
					}
				} else if (AsciiToLower(x) != AsciiToLower(y)) {
					return false;
				}
			}
			k += Width(x);
		}
		position += count;
		return true;
	}

	int32_t CodePointsBack(int32_t position, int32_t count) const {
		while (position > 0 && count-- > 0) {
			position -= Width(Before(position));
		}
		return position;
	}

	bool Behind(const Node &node, int32_t position) {
		int32_t low, high; // the first and the last start to try
		if (node.b) {
			if (node.d >= 0) {
				low = CodePointsBack(position, node.d);
			} else { // (a length that overflowed: Java counts forward)
				low = position;
				for (int64_t k = node.d == INT_MIN ? 0 : node.d; k < 0 && low < size; k++) {
					low += Width(At(low));
				}
				low = std::max(position - (low - position), 0);
			}
			high = CodePointsBack(position, node.c);
		} else {
			low = std::max(Wrap(int64_t(position) - node.d), 0);
			high = position - node.c;
		}
		int32_t end;
		for (auto j = high; j >= low; j -= node.b && j > low ? Width(Before(j)) : 1) {
			if (Run(node.alternatives[0], j, position, end)) {
				return true;
			}
		}
		return false;
	}

	//! One node at `position`; node becomes the next one (-1: accepted). False: no match here
	bool Step(int32_t &at, int32_t &position, int32_t behind) {
		auto &node = regex.nodes[size_t(at)];
		switch (node.kind) {
		case ACCEPT:
			if (behind >= 0 && position != behind) {
				return false;
			}
			if (behind < 0) {
				last = position;
			}
			at = -1;
			return true;
		case CHAR:
			if (!Char(node.a, position)) {
				return false;
			}
			break;
		case SPLIT:
			Push(ALTERNATIVE, at, position, 1);
			at = node.alternatives[0];
			return true;
		case GROUP_HEAD:
			SetLocal(node.a, position);
			break;
		case GROUP_TAIL:
			if (node.b) {
				SaveGroup(node.b);
				SetGroup(node.b, locals[size_t(node.a)], position);
			}
			break;
		case LOOP_INIT: {
			auto &loop = regex.nodes[size_t(node.a)];
			if (loop.c == 0) {
				if (loop.d == 0) {
					break;
				}
				if (loop.type == LAZY) {
					Push(ENTER_LOOP, node.a, position, 1);
					break;
				}
				Push(LEAVE_LOOP, node.a, position, 0);
			}
			SetLocal(loop.a, 1);
			at = loop.alternatives[0];
			return true;
		}
		case LOOP: {
			if (position <= locals[size_t(node.b)]) {
				break; // the iteration matched nothing
			}
			auto count = locals[size_t(node.a)];
			if (count >= node.c) {
				if (count >= node.d) {
					break;
				}
				if (node.type == LAZY) {
					Push(ENTER_LOOP, at, position, 0);
					break;
				}
				auto memo = node.alternatives[1];
				if (memo >= 0 && memos[size_t(memo)].count(position)) {
					break;
				}
				Push(LEAVE_LOOP, at, position, 1);
			}
			SetLocal(node.a, count + 1);
			at = node.alternatives[0];
			return true;
		}
		case REPEAT_CHAR: {
			int32_t count = 0;
			for (; count < node.c; count++) {
				if (!Char(node.a, position)) {
					return false;
				}
				last = node.b ? position : last;
			}
			if (node.type == LAZY) {
				Push(ONE_MORE, at, position, count);
				break;
			}
			int32_t more = 0, width = 0;
			while (count < node.d) {
				auto from = position;
				if (!Char(node.a, position)) {
					break;
				}
				if (node.b && node.type == GREEDY && more && position - from != width) {
					Push(GIVE_BACK, at, from, more, width);
					more = 0;
				}
				width = position - from;
				count++;
				more++;
			}
			if (node.b && count) {
				last = position;
			}
			if (more && node.type == GREEDY) {
				Push(GIVE_BACK, at, position, more, node.b ? width : 0);
			}
			break;
		}
		case REPEAT_ONE:
			if (!RepeatOne(at, node, position)) {
				return false;
			}
			break;
		case SUB_ATOMIC:
			if (!Run(node.alternatives[0], position, -1, position)) {
				return false;
			}
			break;
		case SUB_AHEAD: {
			int32_t end;
			if (Run(node.alternatives[0], position, -1, end) == bool(node.a)) {
				return false;
			}
			break;
		}
		case SUB_BEHIND:
			if (Behind(node, position) == bool(node.a)) {
				return false;
			}
			break;
		case BACK_REFERENCE:
			if (!Reference(node, position)) {
				return false;
			}
			break;
		case ASSERT:
			if (!Check(node.a, position)) {
				return false;
			}
			break;
		case LINE_BREAK_NODE: {
			if (position >= size) {
				return false;
			}
			auto c = subject[position];
			if (c == '\r') {
				if (position + 1 < size && subject[position + 1] == '\n') {
					Push(TRY, node.next, position + 1);
					position++;
				}
				position++;
			} else if ((c >= 10 && c <= 12) || c == 0x85 || (c | 1) == 0x2029) {
				position++;
			} else {
				return false;
			}
			break;
		}
		case GRAPHEME_NODE:
			if (position >= size) {
				return false;
			}
			position = GraphemeEnd(position);
			break;
		default:
			break;
		}
		at = node.next;
		return true;
	}

	//! A repeated part whose iterations match in one way
	bool RepeatOne(int32_t at, const Node &node, int32_t &position) {
		const auto body = node.alternatives[0];
		if (node.b) {
			SaveGroup(node.b); // back to it when the whole repetition fails
		}
		int32_t count = 0;
		for (; count < node.c; count++) {
			auto from = position;
			if (!Run(body, from, -1, position)) {
				return false;
			}
			if (node.b) {
				SetGroup(node.b, from, position);
			}
			if (position == from && count) {
				count = node.c; // the same every time
				break;
			}
		}
		if (node.type == LAZY) {
			Push(ONE_MORE, at, position, count);
			return true;
		}
		if (node.type == POSSESSIVE) {
			for (; count < node.d; count++) {
				auto from = position;
				if (!Run(body, from, -1, position)) {
					position = from;
					break;
				}
				if (position == from) {
					break;
				}
			}
			return true;
		}
		// greedy: runs of iterations of one length, given back one by one
		auto before_from = node.b ? groups[size_t(node.b) * 2] : -1;
		auto before_to = node.b ? groups[size_t(node.b) * 2 + 1] : -1;
		int32_t run = 0, width = 0;
		auto flush = [&](FrameKind kind) {
			if (run) {
				Push(kind, at, position, run, width, before_from, before_to);
			}
		};
		while (count < node.d) {
			int32_t to;
			if (!Run(body, position, -1, to) || to == position) {
				break;
			}
			if (run && to - position != width) {
				flush(GIVE_BACK_LATER);
				run = 0;
				before_from = node.b ? position - width : -1;
				before_to = position;
			}
			width = to - position;
			position = to;
			run++;
			count++;
			if (node.b) {
				SetGroup(node.b, position - width, position);
			}
		}
		flush(GIVE_BACK);
		return true;
	}

public:
	bool has_reference = false;
};

} // namespace

bool JavaRegex::Set::Has(uint32_t cp) const {
	if (!failing.empty() && Contains(failing, cp)) {
		throw JavaRegexSyntaxError {"java.lang.NullPointerException"};
	}
	return cp < 256 ? (low[cp >> 6] >> (cp & 63) & 1) != 0 : Contains(ranges, cp);
}

std::shared_ptr<const JavaRegex> JavaRegex::Compile(const string &pattern) {
	auto result = std::make_shared<JavaRegex>();
	Parser parser(pattern, *result);
	auto root = parser.Parse();
	Re2Writer writer(parser, *result);
	writer.Write(root, false);
	result->has_re2 = writer.ok;
	result->re2_groups = writer.groups;
	if (writer.ok) {
		result->re2 = std::move(writer.out);
	}
	result->minimum = std::max(parser.Examine(root).minimum, 0);
	result->nullable = result->minimum == 0;
	for (auto &ranges : parser.sets) {
		Set set;
		for (uint32_t c = 0; c < 256; c++) {
			if (Contains(ranges, c)) {
				set.low[c >> 6] |= uint64_t(1) << (c & 63);
			}
		}
		set.ranges = std::move(ranges);
		auto failing = parser.failures.find(result->sets.size());
		if (failing != parser.failures.end()) {
			set.failing = std::move(failing->second);
		}
		result->sets.push_back(std::move(set));
	}
	Builder builder(parser, *result);
	result->start = builder.Build(root, builder.Add(ACCEPT, -1), true);
	result->has_reference = builder.references;
	auto &first = result->nodes[size_t(result->start)];
	result->begins = first.kind == ASSERT && first.a == BEGIN;
	return result;
}

bool JavaRegex::Find(const char16_t *subject, int32_t size, int32_t from, int32_t last_end, vector<int32_t> &bounds,
                     const std::function<void()> &interrupted) const {
	bounds.assign(size_t(groups + 1) * 2, -1);
	Matcher matcher(*this, subject, size, last_end < 0 ? from : last_end, bounds, interrupted);
	matcher.has_reference = has_reference;
	for (auto i = from; i <= size - minimum; i++) {
		int32_t end;
		if (matcher.Run(start, i, -1, end)) {
			bounds[0] = i;
			bounds[1] = end;
			return true;
		}
		if (begins) {
			return false;
		}
		if (supplementary && i + 1 < size && HighSurrogate(subject[i]) && LowSurrogate(subject[i + 1])) {
			i++;
		}
	}
	return false;
}

} // namespace duckdb
