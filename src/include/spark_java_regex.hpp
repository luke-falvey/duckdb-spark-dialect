#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace duckdb {

//! What java.util.regex.PatternSyntaxException says about a pattern
struct JavaRegexSyntaxError {
	std::string message;
};

//! A match needed more backtracking state than the matcher keeps (Java: StackOverflowError)
struct JavaRegexTooDeep {};

//! A java.util.regex pattern (Java 17, no flags but the inline ones): the syntax, the meaning and the group contents
//! Spark's regular expressions have. Subjects are UTF-16, as in Java: a match can start or end inside a surrogate
//! pair. Matching backtracks with its state on the heap (no recursion over the subject).
//!
//! Most patterns mean the same in RE2 once written in its syntax: `re2` is that text, and the flags say for which
//! subjects it holds. The caller uses RE2 there and Find elsewhere.
class JavaRegex {
public:
	struct Node {
		uint8_t kind = 0;
		uint8_t type = 0;
		int32_t next = -1;
		int32_t a = 0, b = 0, c = 0, d = 0;
		std::vector<int32_t> alternatives;
	};
	//! Sorted, disjoint code point ranges [2i, 2i + 1]
	struct Set {
		std::vector<uint32_t> ranges;
		std::vector<uint32_t> failing; // Java throws for these
		uint64_t low[4] = {0, 0, 0, 0};
		bool Has(uint32_t cp) const;
	};

	//! Throws JavaRegexSyntaxError (Find too, where Java fails while it matches). A pattern nests at most MAX_NESTING groups (Java's parser recurses too)
	static std::shared_ptr<const JavaRegex> Compile(const std::string &pattern_utf8);
	static constexpr int MAX_NESTING = 1000;

	int groups = 0;
	std::map<std::string, int> names;

	//! RE2 finds the same matches with this pattern; empty with has_re2 false: only Find does
	bool has_re2 = false;
	std::string re2;
	//! RE2's groups are Java's too (not after some loops: Java keeps a group of an abandoned iteration)
	bool re2_groups = false;
	//! `$` / \Z: not for a subject that ends with a line terminator
	bool end_anchor = false;
	//! \b / \B: only for an ASCII subject
	bool word_boundary = false;
	//! The pattern matches the empty string: successive matches of a subject beyond the BMP stop inside its characters
	bool nullable = false;

	//! Matcher.find from `from`; `last_end` is the end of the previous match, -1 for none (\G). bounds takes the start
	//! and end of each group (-1 for a group without a match). interrupted is asked now and then.
	bool Find(const char16_t *subject, int32_t size, int32_t from, int32_t last_end, std::vector<int32_t> &bounds,
	          const std::function<void()> &interrupted) const;

	std::vector<Node> nodes;
	std::vector<Set> sets;
	int32_t start = -1;
	int32_t locals = 0;
	int32_t memos = 0;
	int32_t minimum = 0; // no match is shorter
	bool supplementary = false;
	bool has_reference = false;
	bool begins = false; // starts with \A: only the search position itself can match when it is 0
};

} // namespace duckdb
