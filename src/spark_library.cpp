//===----------------------------------------------------------------------===//
// Spark functions implemented in C++: string utilities, hashes, bit shifts, base conversion,
// URL parsing, regex split with limit, number formatting, JSON / CSV schemas, ...
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"
#include "spark_json.hpp"
#include "mbedtls_wrapper.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_context.hpp"

#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <cmath>
#include <map>
#include <regex>
#include "re2/re2.h"

#include "utf8proc.hpp"
#include "utf8proc_wrapper.hpp"
#include "spark_fdlibm_math.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"

namespace duckdb {

const duckdb_re2::RE2 &CompiledSparkPattern(string_t pattern, const string &name);

namespace {

//===----------------------------------------------------------------------===//
// Strings
//===----------------------------------------------------------------------===//
//! Unicode code points of a UTF-8 string (invalid bytes are kept as single code points)
vector<int32_t> CodePoints(const string &s) {
	vector<int32_t> out;
	auto data = reinterpret_cast<const utf8proc_uint8_t *>(s.data());
	utf8proc_ssize_t pos = 0, len = utf8proc_ssize_t(s.size());
	while (pos < len) {
		utf8proc_int32_t cp;
		auto n = utf8proc_iterate(data + pos, len - pos, &cp);
		if (n <= 0) {
			cp = data[pos];
			n = 1;
		}
		out.push_back(cp);
		pos += n;
	}
	return out;
}

void AppendCodePoint(string &out, int32_t cp) {
	utf8proc_uint8_t buf[4];
	auto n = utf8proc_encode_char(cp, buf);
	out.append(reinterpret_cast<const char *>(buf), size_t(n));
}

//===--------------------------------------------------------------------===//
// upper / lower / initcap as Spark computes them: an ASCII string byte by byte, any other through Java 17's
// String.toUpperCase / toLowerCase (en_US: full SpecialCasing, Final_Sigma; Unicode 13) and, for initcap,
// Character.toTitleCase of the UTF-16 unit at the start or after an ASCII space of the lowercased string
//===--------------------------------------------------------------------===//
struct SparkCaseRange {
	int32_t first;
	int32_t last;
	int32_t delta;
};
struct SparkCaseExpansion {
	int32_t cp;
	const char *utf8;
};
struct SparkCaseClassRange {
	int32_t first;
	int32_t last;
	uint8_t classes;
};
#include "spark_jdk17_case.inc"

enum SparkCaseClass : uint8_t { CASED = 1, LETTER = 2, DIGIT = 4, MARK = 8 };

template <size_t RANGES, size_t EXPANSIONS>
void AppendCaseMapped(string &out, int32_t cp, const SparkCaseRange (&ranges)[RANGES],
                      const SparkCaseExpansion (&expansions)[EXPANSIONS]) {
	auto expansion = std::lower_bound(std::begin(expansions), std::end(expansions), cp,
	                                  [](const SparkCaseExpansion &e, int32_t v) { return e.cp < v; });
	if (expansion != std::end(expansions) && expansion->cp == cp) {
		out += expansion->utf8;
		return;
	}
	auto range = std::upper_bound(std::begin(ranges), std::end(ranges), cp,
	                              [](int32_t v, const SparkCaseRange &r) { return v < r.first; });
	if (range != std::begin(ranges) && cp <= (range - 1)->last) {
		cp += (range - 1)->delta;
	}
	AppendCodePoint(out, cp);
}

//! the same for a table without expansions (SPARK_TITLE has none: Character.toTitleCase maps a char to a char)
template <size_t RANGES>
int32_t CaseMappedPoint(int32_t cp, const SparkCaseRange (&ranges)[RANGES]) {
	auto range = std::upper_bound(std::begin(ranges), std::end(ranges), cp,
	                              [](int32_t v, const SparkCaseRange &r) { return v < r.first; });
	return range != std::begin(ranges) && cp <= (range - 1)->last ? cp + (range - 1)->delta : cp;
}

//! A case table flattened for the BMP: the mapped code point, or -(1 + index) of an expansion
struct SparkBmpCaseTable {
	template <size_t RANGES, size_t EXPANSIONS>
	SparkBmpCaseTable(const SparkCaseRange (&ranges)[RANGES], const SparkCaseExpansion (&expansions)[EXPANSIONS])
	    : map(0x10000) {
		for (int32_t cp = 0; cp < 0x10000; cp++) {
			map[idx_t(cp)] = cp;
		}
		for (auto &range : ranges) {
			for (int32_t cp = range.first; cp <= range.last && cp < 0x10000; cp++) {
				map[idx_t(cp)] = cp + range.delta;
			}
		}
		for (idx_t i = 0; i < EXPANSIONS; i++) {
			if (expansions[i].cp < 0x10000) {
				map[idx_t(expansions[i].cp)] = -int32_t(i + 1);
			}
		}
	}
	vector<int32_t> map;
};

const SparkBmpCaseTable &SparkUpperTable() {
	static const SparkBmpCaseTable table(SPARK_UPPER_RANGES, SPARK_UPPER_EXPANSIONS);
	return table;
}

const SparkBmpCaseTable &SparkLowerTable() {
	static const SparkBmpCaseTable table(SPARK_LOWER_RANGES, SPARK_LOWER_EXPANSIONS);
	return table;
}

template <size_t RANGES, size_t EXPANSIONS>
inline void AppendCaseMappedFast(string &out, int32_t cp, const SparkBmpCaseTable &table,
                                 const SparkCaseRange (&ranges)[RANGES],
                                 const SparkCaseExpansion (&expansions)[EXPANSIONS]) {
	if (cp >= 0x10000) {
		AppendCaseMapped(out, cp, ranges, expansions);
		return;
	}
	auto mapped = table.map[idx_t(cp)];
	if (mapped < 0) {
		out += expansions[idx_t(-mapped - 1)].utf8;
	} else {
		AppendCodePoint(out, mapped);
	}
}

uint8_t SparkCaseClasses(int32_t cp) {
	auto range = std::upper_bound(std::begin(SPARK_CASE_CLASSES), std::end(SPARK_CASE_CLASSES), cp,
	                              [](int32_t v, const SparkCaseClassRange &r) { return v < r.first; });
	return range != std::begin(SPARK_CASE_CLASSES) && cp <= (range - 1)->last ? (range - 1)->classes : 0;
}

bool IsAsciiBytes(const char *data, idx_t size) {
	for (idx_t i = 0; i < size; i++) {
		if (data[i] & 0x80) {
			return false;
		}
	}
	return true;
}

//! java.text.BreakIterator's word instance as ConditionalSpecialCasing.isFinalCased consults it: is there a word
//! boundary between cps[i - 1] and cps[i]? Marks and format characters attach to what precedes them; letters and
//! digits form words, which a mid-word character between letters and a mid-number character between digits do not
//! break.
bool FinalSigmaBoundary(const vector<int32_t> &cps, const vector<uint8_t> &classes, idx_t i) {
	if (i == 0 || i >= cps.size()) {
		return true;
	}
	if (classes[i] & MARK) {
		return false;
	}
	// the character a run of marks is attached to
	auto base = [&](idx_t at) -> int64_t {
		int64_t k = int64_t(at);
		while (k >= 0 && (classes[idx_t(k)] & MARK)) {
			k--;
		}
		return k;
	};
	auto word = [&](int64_t k) {
		return k >= 0 && (classes[idx_t(k)] & (LETTER | DIGIT));
	};
	auto next_base = [&](idx_t at) -> idx_t {
		idx_t k = at;
		while (k < cps.size() && (classes[k] & MARK)) {
			k++;
		}
		return k;
	};
	auto before = base(i - 1);
	if (word(before) && (classes[i] & (LETTER | DIGIT))) {
		return false;
	}
	// the JDK's legacy word rules: $mid_word = [[:Pd:] \u00AD \u2027 \" \' \.], $mid_num = [\" \' \, \u066B \.]
	auto mid_letter = [](int32_t cp) {
		switch (cp) {
		case '-':
		case 0x058A:
		case 0x05BE:
		case 0x1400:
		case 0x1806:
		case 0x2E17:
		case 0x2E1A:
		case 0x2E3A:
		case 0x2E3B:
		case 0x2E40:
		case 0x301C:
		case 0x3030:
		case 0x30A0:
		case 0xFE31:
		case 0xFE32:
		case 0xFE58:
		case 0xFE63:
		case 0xFF0D:
		case 0x10EAD:
		case 0x2027:
		case '"':
		case '\'':
		case '.':
			return true;
		default:
			return cp >= 0x2010 && cp <= 0x2015;
		}
	};
	auto mid_num = [](int32_t cp) {
		return cp == '"' || cp == '\'' || cp == ',' || cp == 0x066B || cp == '.';
	};
	// letter MidLetter | letter and letter | MidLetter letter (and the same with digits and MidNum)
	if (before >= 0 && word(before)) {
		auto after = next_base(i + 1);
		if (after < cps.size()) {
			bool letters = (classes[idx_t(before)] & LETTER) && (classes[after] & LETTER) && mid_letter(cps[i]);
			bool digits = (classes[idx_t(before)] & DIGIT) && (classes[after] & DIGIT) && mid_num(cps[i]);
			if (letters || digits) {
				return false;
			}
		}
	}
	auto middle = before;
	if (middle >= 1 && (classes[i] & (LETTER | DIGIT))) {
		auto outer = base(idx_t(middle) - 1);
		if (outer >= 0) {
			bool letters = (classes[idx_t(outer)] & LETTER) && (classes[i] & LETTER) && mid_letter(cps[idx_t(middle)]);
			bool digits = (classes[idx_t(outer)] & DIGIT) && (classes[i] & DIGIT) && mid_num(cps[idx_t(middle)]);
			if (letters || digits) {
				return false;
			}
		}
	}
	return true;
}

//! ConditionalSpecialCasing.isFinalCased for the capital sigma at cps[at]
bool IsFinalSigma(const vector<int32_t> &cps, const vector<uint8_t> &classes, idx_t at) {
	for (idx_t i = at; !FinalSigmaBoundary(cps, classes, i);) {
		i--;
		if (classes[i] & CASED) {
			for (idx_t j = at + 1; j < cps.size() && !FinalSigmaBoundary(cps, classes, j); j++) {
				if (classes[j] & CASED) {
					return false;
				}
			}
			return true;
		}
	}
	return false;
}

//! Decode s (valid UTF-8, as DuckDB's strings are) and append each code point's mapping to out
template <class F>
inline void ForEachCodePoint(const char *data, idx_t size, F &&f) {
	auto bytes = reinterpret_cast<const utf8proc_uint8_t *>(data);
	utf8proc_ssize_t pos = 0, len = utf8proc_ssize_t(size);
	while (pos < len) {
		utf8proc_int32_t cp = bytes[pos];
		utf8proc_ssize_t n = 1;
		if (cp >= 0x80) {
			n = utf8proc_iterate(bytes + pos, len - pos, &cp);
			if (n <= 0) {
				cp = bytes[pos];
				n = 1;
			}
		}
		f(int32_t(cp));
		pos += n;
	}
}

void SparkUpperInto(const char *data, idx_t size, string &out) {
	auto &table = SparkUpperTable();
	ForEachCodePoint(data, size, [&](int32_t cp) {
		if (cp < 0x80) {
			out += char(cp >= 'a' && cp <= 'z' ? cp - 32 : cp);
		} else {
			AppendCaseMappedFast(out, cp, table, SPARK_UPPER_RANGES, SPARK_UPPER_EXPANSIONS);
		}
	});
}

void SparkLowerInto(const char *data, idx_t size, string &out) {
	// a capital sigma (CE A3) needs its context (Final_Sigma): decode everything first
	bool sigma = false;
	for (idx_t i = 0; i + 1 < size; i++) {
		if (uint8_t(data[i]) == 0xCE && uint8_t(data[i + 1]) == 0xA3) {
			sigma = true;
			break;
		}
	}
	auto &table = SparkLowerTable();
	if (!sigma) {
		ForEachCodePoint(data, size, [&](int32_t cp) {
			if (cp < 0x80) {
				out += char(cp >= 'A' && cp <= 'Z' ? cp + 32 : cp);
			} else {
				AppendCaseMappedFast(out, cp, table, SPARK_LOWER_RANGES, SPARK_LOWER_EXPANSIONS);
			}
		});
		return;
	}
	auto cps = CodePoints(string(data, size));
	vector<uint8_t> classes;
	classes.reserve(cps.size());
	for (auto c : cps) {
		classes.push_back(SparkCaseClasses(c));
	}
	for (idx_t i = 0; i < cps.size(); i++) {
		auto cp = cps[i];
		if (cp < 0x80) {
			out += char(cp >= 'A' && cp <= 'Z' ? cp + 32 : cp);
		} else if (cp == 0x3A3) {
			AppendCodePoint(out, IsFinalSigma(cps, classes, i) ? 0x3C2 : 0x3C3);
		} else {
			AppendCaseMappedFast(out, cp, table, SPARK_LOWER_RANGES, SPARK_LOWER_EXPANSIONS);
		}
	}
}

string SparkLower(const string &s) {
	string out;
	out.reserve(s.size());
	SparkLowerInto(s.data(), s.size(), out);
	return out;
}

//! Spark's initcap: toLowerCase, then Character.toTitleCase of the first UTF-16 unit and of every unit after an
//! ASCII space (a supplementary character's surrogates are left as they are; tabs and NBSP do not start a word)
string InitCap(const string &s) {
	auto lower = SparkLower(s);
	string out;
	out.reserve(lower.size());
	bool start = true;
	for (auto cp : CodePoints(lower)) {
		if (start && cp <= 0xFFFF) {
			cp = cp < 0x80 ? (cp >= 'a' && cp <= 'z' ? cp - 32 : cp) : CaseMappedPoint(cp, SPARK_TITLE_RANGES);
		}
		if (cp < 0x80) {
			out += char(cp);
		} else {
			AppendCodePoint(out, cp);
		}
		start = cp == ' ';
	}
	return out;
}

inline idx_t EncodeUtf8(int32_t cp, uint8_t *out) {
	if (cp < 0x80) {
		out[0] = uint8_t(cp);
		return 1;
	}
	if (cp < 0x800) {
		out[0] = uint8_t(0xC0 | (cp >> 6));
		out[1] = uint8_t(0x80 | (cp & 0x3F));
		return 2;
	}
	if (cp < 0x10000) {
		out[0] = uint8_t(0xE0 | (cp >> 12));
		out[1] = uint8_t(0x80 | ((cp >> 6) & 0x3F));
		out[2] = uint8_t(0x80 | (cp & 0x3F));
		return 3;
	}
	out[0] = uint8_t(0xF0 | (cp >> 18));
	out[1] = uint8_t(0x80 | ((cp >> 12) & 0x3F));
	out[2] = uint8_t(0x80 | ((cp >> 6) & 0x3F));
	out[3] = uint8_t(0x80 | (cp & 0x3F));
	return 4;
}

//! Case-map valid UTF-8 into out (at least 4 bytes per input byte): the number of bytes written, or
//! DConstants::INVALID_INDEX for a lower-cased capital sigma, which needs the slow path's context
template <bool UPPER>
idx_t CaseMapUtf8(const uint8_t *in, idx_t size, uint8_t *out) {
	auto &table = UPPER ? SparkUpperTable() : SparkLowerTable();
	idx_t written = 0;
	for (idx_t i = 0; i < size;) {
		uint8_t c = in[i];
		if (c < 0x80) {
			out[written++] = UPPER ? uint8_t(c ^ (uint8_t(uint8_t(c - 'a') < 26) << 5))
			                       : uint8_t(c ^ (uint8_t(uint8_t(c - 'A') < 26) << 5));
			i++;
			continue;
		}
		int32_t cp;
		if (c < 0xE0) {
			cp = ((c & 0x1F) << 6) | (in[i + 1] & 0x3F);
			i += 2;
		} else if (c < 0xF0) {
			cp = ((c & 0x0F) << 12) | ((in[i + 1] & 0x3F) << 6) | (in[i + 2] & 0x3F);
			i += 3;
		} else {
			cp = ((c & 0x07) << 18) | ((in[i + 1] & 0x3F) << 12) | ((in[i + 2] & 0x3F) << 6) | (in[i + 3] & 0x3F);
			i += 4;
		}
		if (!UPPER && cp == 0x3A3) {
			return DConstants::INVALID_INDEX;
		}
		int32_t mapped;
		const char *expansion = nullptr;
		if (cp < 0x10000) {
			mapped = table.map[idx_t(cp)];
			if (mapped < 0) {
				expansion = UPPER ? SPARK_UPPER_EXPANSIONS[idx_t(-mapped - 1)].utf8
				                  : SPARK_LOWER_EXPANSIONS[idx_t(-mapped - 1)].utf8;
			}
		} else {
			mapped = UPPER ? CaseMappedPoint(cp, SPARK_UPPER_RANGES) : CaseMappedPoint(cp, SPARK_LOWER_RANGES);
		}
		if (expansion) {
			for (; *expansion; expansion++) {
				out[written++] = uint8_t(*expansion);
			}
		} else {
			written += EncodeUtf8(mapped, out + written);
		}
	}
	return written;
}

//! ASCII case mapping of size bytes into out, branch free; false (out partly written) when a byte is not ASCII
template <bool UPPER>
inline bool AsciiCaseInto(const char *__restrict data_p, idx_t size, char *__restrict out_p) {
	auto data = reinterpret_cast<const uint8_t *__restrict>(data_p);
	auto out = reinterpret_cast<uint8_t *__restrict>(out_p);
	uint8_t high = 0;
	for (idx_t i = 0; i < size; i++) {
		uint8_t c = data[i];
		high |= c;
		uint8_t in_range = UPPER ? uint8_t(uint8_t(c - 'a') < 26) : uint8_t(uint8_t(c - 'A') < 26);
		out[i] = uint8_t(c ^ uint8_t(in_range << 5));
	}
	return !(high & 0x80);
}

//! A column whose statistics rule out non-ASCII strings: the byte mapping alone (as DuckDB's own upper / lower)
template <bool UPPER>
struct SparkAsciiCaseOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, StringHeap &heap) {
		auto size = input.GetSize();
		if (size <= string_t::INLINE_LENGTH) {
			// the 12 inlined bytes (zero past the end) as two words
			auto result = input;
			auto out = result.GetDataWriteable();
			uint64_t head;
			uint32_t tail;
			memcpy(&head, out, sizeof(head));
			memcpy(&tail, out + sizeof(head), sizeof(tail));
			head = Map(head);
			tail = uint32_t(Map(tail));
			memcpy(out, &head, sizeof(head));
			memcpy(out + sizeof(head), &tail, sizeof(tail));
			return result;
		}
		auto data = input.GetData();
		auto target = heap.EmptyString(size);
		auto out = target.GetDataWriteable();
		idx_t i = 0;
		for (; i + sizeof(uint64_t) <= size; i += sizeof(uint64_t)) {
			uint64_t word;
			memcpy(&word, data + i, sizeof(word));
			word = Map(word);
			memcpy(out + i, &word, sizeof(word));
		}
		for (; i < size; i++) {
			out[i] = char(Map(uint8_t(data[i])));
		}
		target.Finalize();
		return target;
	}

	//! Flips the case bit of each letter among eight ASCII bytes (no byte's sum carries into the next)
	static uint64_t Map(uint64_t word) {
		static constexpr uint64_t ONES = 0x0101010101010101ULL;
		auto from_first = word + ONES * uint64_t(0x80 - (UPPER ? 'a' : 'A'));
		auto past_last = word + ONES * uint64_t(0x80 - (UPPER ? 'z' : 'Z') - 1);
		return word ^ ((from_first & ~past_last & (ONES * 0x80)) >> 2);
	}
};

template <bool UPPER>
void SparkAsciiCaseKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::ExecuteString<string_t, string_t, SparkAsciiCaseOperator<UPPER>>(args.data[0], result);
}

template <bool UPPER>
unique_ptr<BaseStatistics> SparkCaseStatistics(ClientContext &, FunctionStatisticsInput &input) {
	auto &child = input.child_stats[0];
	if (!StringStats::CanContainUnicode(child)) {
		input.expr.FunctionMutable().SetFunctionCallback(SparkAsciiCaseKernel<UPPER>);
	}
	auto result = StringStats::CreateUnknown(input.expr.GetReturnType());
	result.CopyValidity(child);
	return result.ToUnique();
}

template <bool UPPER>
void SparkCaseKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		auto data = s.GetData();
		auto size = s.GetSize();
		if (size <= string_t::INLINE_LENGTH) {
			char buffer[string_t::INLINE_LENGTH];
			if (AsciiCaseInto<UPPER>(data, size, buffer)) {
				return string_t(buffer, UnsafeNumericCast<uint32_t>(size));
			}
		} else {
			auto target = StringVector::EmptyString(result, size);
			if (AsciiCaseInto<UPPER>(data, size, target.GetDataWriteable())) {
				target.Finalize();
				return target;
			}
		}
		static thread_local vector<uint8_t> buffer;
		if (buffer.size() < size * 4) {
			buffer.resize(size * 4);
		}
		auto written = CaseMapUtf8<UPPER>(const_data_ptr_cast(data), size, buffer.data());
		string_t mapped;
		if (written != DConstants::INVALID_INDEX) {
			mapped = StringVector::AddString(result, const_char_ptr_cast(buffer.data()), written);
		} else {
			string text;
			SparkLowerInto(data, size, text);
			mapped = StringVector::AddString(result, text);
		}
		if (buffer.size() > (idx_t(1) << 20)) {
			// one long string does not keep its buffer for the life of the thread
			vector<uint8_t>().swap(buffer);
		}
		return mapped;
	});
}

//! list_range(a, from, to): the elements from..to (1-based, from >= 1, to < from: none) of each array, as entries into
//! the array's own elements (DuckDB's list_slice copies the vector first)
void ListRangeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	auto &input = args.data[0];
	UnifiedVectorFormat list, from, to;
	input.ToUnifiedFormat(list);
	args.data[1].ToUnifiedFormat(from);
	args.data[2].ToUnifiedFormat(to);
	auto lists = UnifiedVectorFormat::GetData<list_entry_t>(list);
	auto froms = UnifiedVectorFormat::GetData<int64_t>(from);
	auto tos = UnifiedVectorFormat::GetData<int64_t>(to);
	bool constant = args.AllConstant();
	auto size = ListVector::GetListSize(input);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto list_index = list.sel->get_index(i);
		auto from_index = from.sel->get_index(i);
		auto to_index = to.sel->get_index(i);
		if (!list.validity.RowIsValid(list_index) || !from.validity.RowIsValid(from_index) ||
		    !to.validity.RowIsValid(to_index)) {
			validity.SetInvalid(i);
			entries[i] = list_entry_t(0, 0);
			continue;
		}
		auto &entry = lists[list_index];
		auto begin = MaxValue<int64_t>(froms[from_index], 1) - 1;
		auto end = MinValue<int64_t>(tos[to_index], int64_t(entry.length));
		entries[i] = begin < end ? list_entry_t(entry.offset + idx_t(begin), idx_t(end - begin)) : list_entry_t(0, 0);
	}
	if (size > 0) {
		ListVector::Reserve(result, size);
		ListVector::GetChildMutable(result).Reference(ListVector::GetChild(input));
	}
	ListVector::SetListSize(result, size);
	if (constant) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! levenshtein over code points, like Spark (DuckDB's counts bytes)
int64_t Levenshtein(const string &a_str, const string &b_str) {
	auto a = CodePoints(a_str), b = CodePoints(b_str);
	vector<int64_t> prev(b.size() + 1), cur(b.size() + 1);
	for (idx_t j = 0; j <= b.size(); j++) {
		prev[j] = int64_t(j);
	}
	for (idx_t i = 1; i <= a.size(); i++) {
		cur[0] = int64_t(i);
		for (idx_t j = 1; j <= b.size(); j++) {
			auto cost = a[i - 1] == b[j - 1] ? 0 : 1;
			cur[j] = MinValue(MinValue(prev[j] + 1, cur[j - 1] + 1), prev[j - 1] + cost);
		}
		std::swap(prev, cur);
	}
	return prev[b.size()];
}

//! locate_impl(sub, s): DuckDB's instr(s, sub) (the 1-based character position of the first sub in s, 0 if none), with
//! Spark's argument order: StringLocate evaluates its substring before its string, and the per-row guard of the
//! optimizer (Spark's evaluation order: a later argument only where the earlier ones are not NULL) reads the
//! arguments in order
void LocateKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, int64_t>(args.data[0], args.data[1], result, args.size(),
	                                                     [](string_t sub, string_t s) {
		                                                     auto location = FindStrInStr(s, sub);
		                                                     if (location == DConstants::INVALID_INDEX) {
			                                                     return int64_t(0);
		                                                     }
		                                                     auto data = s.GetData();
		                                                     int64_t position = 1;
		                                                     for (idx_t i = 0; i < location; i++) {
			                                                     // count the bytes that start a character
			                                                     position += (data[i] & 0xC0) != 0x80;
		                                                     }
		                                                     return position;
	                                                     });
}

//! Spark's StringTranslate: buildDict maps each character of `from` (the first occurrence wins) to the character of
//! `to` at its position, or to U+0000 past the end of `to`; UTF8String.translate deletes a character whose replacement
//! is U+0000, so a U+0000 written in `to` deletes too (translate('abc', 'a', chr(0)) is 'bc', local tables conf-fuzz
//! seed 9176, live 3.5.10). Characters are code points; one dictionary while `from` and `to` stay the same
struct TranslateDictionary {
	string from, to;
	bool built = false;
	//! per code point: the replacement code point, DELETE, or (ASCII table) NONE
	static constexpr int32_t NONE = -2;
	static constexpr int32_t DELETE = -1;
	int32_t ascii[128];
	unordered_map<int32_t, int32_t> other;

	static bool Same(const string &cached, string_t value) {
		return cached.size() == value.GetSize() && memcmp(cached.data(), value.GetData(), cached.size()) == 0;
	}
	void Build(string_t from_value, string_t to_value) {
		from = from_value.GetString();
		to = to_value.GetString();
		std::fill(ascii, ascii + 128, NONE);
		other.clear();
		idx_t j = 0;
		for (idx_t i = 0; i < from.size();) {
			int size;
			auto key = Utf8Proc::UTF8ToCodepoint(from.data() + i, size, from.size() - i);
			i += size;
			int32_t replacement = DELETE;
			if (j < to.size()) {
				int to_size;
				replacement = Utf8Proc::UTF8ToCodepoint(to.data() + j, to_size, to.size() - j);
				j += to_size;
				if (replacement == 0) {
					replacement = DELETE;
				}
			}
			// (the first occurrence of a character of `from` wins)
			if (key >= 0 && key < 128) {
				if (ascii[key] == NONE) {
					ascii[key] = replacement;
				}
			} else {
				other.emplace(key, replacement);
			}
		}
		built = true;
	}
};

void TranslateKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TranslateDictionary dict;
	string out;
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t input, string_t from, string_t to) {
		    if (!dict.built || !TranslateDictionary::Same(dict.from, from) || !TranslateDictionary::Same(dict.to, to)) {
			    dict.Build(from, to);
		    }
		    auto data = input.GetData();
		    auto size = input.GetSize();
		    out.clear();
		    for (idx_t i = 0; i < size;) {
			    auto byte = static_cast<unsigned char>(data[i]);
			    int32_t replacement;
			    int length = 1;
			    if (byte < 0x80) {
				    replacement = dict.ascii[byte];
			    } else {
				    auto codepoint = Utf8Proc::UTF8ToCodepoint(data + i, length, size - i);
				    auto entry = dict.other.find(codepoint);
				    replacement = entry == dict.other.end() ? TranslateDictionary::NONE : entry->second;
			    }
			    if (replacement == TranslateDictionary::NONE) {
				    out.append(data + i, length);
			    } else if (replacement != TranslateDictionary::DELETE) {
				    char encoded[4];
				    int encoded_size;
				    Utf8Proc::CodepointToUtf8(replacement, encoded_size, encoded);
				    out.append(encoded, encoded_size);
			    }
			    i += length;
		    }
		    if (out.size() > string_t::MAX_STRING_SIZE) {
			    throw OutOfRangeException(
			        "String of size %u is too large to be stored. The maximum supported string size is %u",
			        out.size(), string_t::MAX_STRING_SIZE);
		    }
		    return StringVector::AddString(result, out);
	    });
}

void LevenshteinKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, int32_t>(
	    args.data[0], args.data[1], result, args.size(),
	    [](string_t a, string_t b) { return int32_t(Levenshtein(a.GetString(), b.GetString())); });
}

//! levenshtein(a, b, threshold): -1 when the distance is above the threshold
void LevenshteinThresholdKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, int32_t, int32_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [](string_t a, string_t b, int32_t threshold) {
		    auto distance = int32_t(Levenshtein(a.GetString(), b.GetString()));
		    return distance > threshold ? -1 : distance;
	    });
}

string Soundex(const string &s) {
	if (s.empty()) {
		return s;
	}
	char first = char(toupper((unsigned char)s[0]));
	if (first < 'A' || first > 'Z') {
		return s;
	}
	//                    ABCDEFGHIJKLMNOPQRSTUVWXYZ
	static const char *codes = "01230120022455012623010202";
	string out(1, first);
	char last = codes[first - 'A'];
	for (idx_t i = 1; i < s.size() && out.size() < 4; i++) {
		char c = char(toupper((unsigned char)s[i]));
		if (c < 'A' || c > 'Z') {
			last = '0';
			continue;
		}
		char code = codes[c - 'A'];
		if (c == 'H' || c == 'W') {
			continue;
		}
		if (code != '0' && code != last) {
			out += code;
		}
		last = code;
	}
	while (out.size() < 4) {
		out += '0';
	}
	return out;
}

bool LuhnCheck(const string &s) {
	if (s.empty()) {
		return false;
	}
	int sum = 0;
	bool alternate = false;
	for (idx_t i = s.size(); i > 0; i--) {
		char c = s[i - 1];
		if (c < '0' || c > '9') {
			return false;
		}
		int digit = c - '0';
		if (alternate) {
			digit *= 2;
			if (digit > 9) {
				digit -= 9;
			}
		}
		sum += digit;
		alternate = !alternate;
	}
	return sum % 10 == 0;
}

void InitCapKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		auto data = s.GetData();
		auto size = s.GetSize();
		if (IsAsciiBytes(data, size)) {
			// lower-case everything, title-case (= upper-case, for ASCII) the first byte and each one after a space
			auto target = StringVector::EmptyString(result, size);
			auto out = target.GetDataWriteable();
			for (idx_t i = 0; i < size; i++) {
				auto c = uint8_t(data[i]);
				bool start = i == 0 || data[i - 1] == ' ';
				if (start) {
					out[i] = char(uint8_t(c - 'a') < 26 ? c - 32 : c);
				} else {
					out[i] = char(uint8_t(c - 'A') < 26 ? c + 32 : c);
				}
			}
			target.Finalize();
			return target;
		}
		return StringVector::AddString(result, InitCap(s.GetString()));
	});
}

void SoundexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		return StringVector::AddString(result, Soundex(s.GetString()));
	});
}

void LuhnKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, bool>(args.data[0], result, args.size(),
	                                        [&](string_t s) { return LuhnCheck(s.GetString()); });
}

//! mask(input, upper, lower, digit, other): NULL replacement chars keep the original character
void MaskKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat formats[5];
	for (idx_t a = 0; a < 5; a++) {
		args.data[a].ToUnifiedFormat(formats[a]);
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto idx0 = formats[0].sel->get_index(i);
		if (!formats[0].validity.RowIsValid(idx0)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		auto input = UnifiedVectorFormat::GetData<string_t>(formats[0])[idx0].GetString();
		string replacement[4];
		bool has[4];
		for (idx_t a = 1; a < 5; a++) {
			auto idx = formats[a].sel->get_index(i);
			has[a - 1] = formats[a].validity.RowIsValid(idx);
			if (has[a - 1]) {
				replacement[a - 1] = UnifiedVectorFormat::GetData<string_t>(formats[a])[idx].GetString();
			}
		}
		// Mask.transformChar works on UTF-16 chars (Character.getType of each): a supplementary character is two
		// surrogates, "other" twice; a supplementary replacement is its high surrogate, which UTF-8 encodes as '?'
		for (idx_t a = 0; a < 4; a++) {
			if (has[a] && !replacement[a].empty() && static_cast<unsigned char>(replacement[a][0]) >= 0xF0) {
				replacement[a] = "?";
			}
		}
		string masked;
		// per UTF-16 char, by Character.getType: UPPERCASE_LETTER, LOWERCASE_LETTER, DECIMAL_DIGIT_NUMBER, other
		for (idx_t k = 0; k < input.size();) {
			auto c = static_cast<unsigned char>(input[k]);
			idx_t width = 1;
			int kind;
			if (c < 0x80) {
				kind = (c >= 'A' && c <= 'Z') ? 0 : (c >= 'a' && c <= 'z') ? 1 : (c >= '0' && c <= '9') ? 2 : 3;
			} else {
				utf8proc_int32_t cp;
				auto n = utf8proc_iterate(reinterpret_cast<const utf8proc_uint8_t *>(input.data() + k),
				                          utf8proc_ssize_t(input.size() - k), &cp);
				width = n > 0 ? idx_t(n) : 1;
				auto category = n > 0 && cp < 0x10000 ? utf8proc_category(cp) : UTF8PROC_CATEGORY_CS;
				kind = category == UTF8PROC_CATEGORY_LU ? 0
				       : category == UTF8PROC_CATEGORY_LL ? 1
				       : category == UTF8PROC_CATEGORY_ND ? 2
				                                          : 3;
			}
			if (has[kind] && !replacement[kind].empty()) {
				masked += replacement[kind];
				if (width == 4) {
					masked += replacement[kind]; // the low surrogate
				}
			} else {
				masked.append(input, k, width);
			}
			k += width;
		}
		out[i] = StringVector::AddString(result, masked);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! A compiled pattern, cached per thread for the last pattern seen (split's pattern is almost always constant).
//! RE2 (bundled with DuckDB: linear time, no stack recursion) where it accepts the pattern; std::regex for the
//! Java syntax RE2 lacks (backreferences, lookaround).
struct CachedRegex {
	string pattern;
	unique_ptr<duckdb_re2::RE2> re2;
	unique_ptr<std::regex> fallback;
};

//! libstdc++'s std::regex compiles and matches by recursion, one stack frame per pattern element, so a long pattern
//! overflows the thread's stack (a 200 KB lookahead pattern in split() or parse_url's key was a SIGSEGV). RE2 takes
//! every pattern it can; the std::regex fallback (lookaround, backreferences) is limited to patterns this short.
constexpr idx_t MAX_FALLBACK_REGEX_LENGTH = 4096;

unique_ptr<std::regex> MakeFallbackRegex(const string &pattern) {
	if (pattern.size() > MAX_FALLBACK_REGEX_LENGTH) {
		throw InvalidInputException("java.util.regex.PatternSyntaxException: a pattern with lookaround or a "
		                            "backreference is limited to %llu characters by the dialect's regex engine (%llu "
		                            "given)",
		                            (unsigned long long)MAX_FALLBACK_REGEX_LENGTH, (unsigned long long)pattern.size());
	}
	try {
		return make_uniq<std::regex>(pattern);
	} catch (std::regex_error &e) {
		throw InvalidInputException("java.util.regex.PatternSyntaxException: %s in the regular expression '%s'",
		                            e.what(), pattern);
	}
}

//! Java regex syntax RE2 lacks (lookaround, atomic groups, backreferences): such a pattern goes to std::regex
bool JavaOnlyRegex(const string &pattern) {
	bool java_only = pattern.find("(?=") != string::npos || pattern.find("(?!") != string::npos ||
	                 pattern.find("(?<=") != string::npos || pattern.find("(?<!") != string::npos ||
	                 pattern.find("(?>") != string::npos;
	for (size_t i = 0; i + 1 < pattern.size() && !java_only; i++) {
		if (pattern[i] == '\\') {
			java_only = pattern[i + 1] >= '1' && pattern[i + 1] <= '9';
			i++;
		}
	}
	return java_only;
}

} // namespace

//! The std::regex fallback recurses for every subject character one match attempt consumes (about 0.3-2 KB per
//! character, more for nested groups; a 100 KB subject crashed an 8 MB stack). A short subject is matched in place,
//! a longer one on a thread whose stack (mapped lazily: only the depth reached is committed) allows 4 KB per
//! character of the subject, at least 64 MB and at most 4 GB.
constexpr idx_t INLINE_FALLBACK_SUBJECT_LENGTH = 256;

void SparkRunRegexFallback(idx_t subject_size, const std::function<void()> &fn) {
	if (subject_size <= INLINE_FALLBACK_SUBJECT_LENGTH) {
		fn();
		return;
	}
	constexpr idx_t MIN_STACK = idx_t(64) << 20, MAX_STACK = idx_t(4) << 30;
	auto stack = MinValue(MaxValue(subject_size * 4096, MIN_STACK), MAX_STACK);
	if (!SparkRunOnLargeStack(fn, stack)) {
		throw InvalidInputException("the Spark dialect's backtracking regex engine (std::regex: a pattern with "
		                            "lookaround or a backreference, a SHOW ... LIKE pattern) could not get a stack "
		                            "for a match over %llu characters",
		                            (unsigned long long)subject_size);
	}
}

namespace {

CachedRegex &CompileRegex(const string &pattern) {
	static thread_local CachedRegex cached;
	if (cached.pattern != pattern || (!cached.re2 && !cached.fallback)) {
		cached.pattern = pattern;
		duckdb_re2::RE2::Options options;
		options.set_log_errors(false);
		cached.re2 = make_uniq<duckdb_re2::RE2>(pattern, options);
		cached.fallback.reset();
		if (!cached.re2->ok()) {
			// std::regex only for the Java syntax RE2 lacks (lookaround, backreferences); a pattern RE2 rejects
			// for any other reason is invalid in Java too, and Spark raises
			bool java_only = JavaOnlyRegex(pattern);
			auto message = cached.re2->error();
			auto failed = cached.re2->error_arg();
			cached.pattern.clear();
			cached.re2.reset();
			if (!java_only) {
				// StringSplit compiles the pattern without Spark's error class: the bare PatternSyntaxException
				throw InvalidInputException("java.util.regex.PatternSyntaxException: %s near `%s` in the regular "
				                            "expression '%s'",
				                            message, failed, pattern);
			}
			cached.pattern = pattern;
			cached.fallback = MakeFallbackRegex(pattern);
		}
		// Java rejects a '{' that does not start a quantifier ("Illegal repetition"); RE2 takes it literally
		if (cached.re2) {
			bool in_class = false;
			for (size_t i = 0; i < pattern.size(); i++) {
				char c = pattern[i];
				if (c == '\\') {
					i++;
				} else if (in_class) {
					in_class = c != ']';
				} else if (c == '[') {
					in_class = true;
				} else if (c == '{') {
					size_t j = i + 1;
					while (j < pattern.size() && isdigit(static_cast<unsigned char>(pattern[j]))) {
						j++;
					}
					bool ok = j > i + 1;
					if (ok && j < pattern.size() && pattern[j] == ',') {
						j++;
						while (j < pattern.size() && isdigit(static_cast<unsigned char>(pattern[j]))) {
							j++;
						}
					}
					if (!ok || j >= pattern.size() || pattern[j] != '}') {
						cached.pattern.clear();
						cached.re2.reset();
						throw InvalidInputException("Illegal repetition near index %llu in the regular expression '%s'",
						                            (unsigned long long)i, pattern);
					}
				}
			}
		}
	}
	return cached;
}

//! Calls on_match(position, length) for successive matches, like java.util.regex.Matcher.find(): after an empty
//! match the search resumes one code point later. Stops when on_match returns false.
template <class ON_MATCH>
void FindRegexMatches(const string &pattern, const char *data, size_t size, ON_MATCH on_match) {
	// a pattern without regex metacharacters (split(s, ','), the common case) is a plain substring search
	if (!pattern.empty() && pattern.find_first_of("\\^$.|?*+()[]{}") == string::npos) {
		const size_t plen = pattern.size();
		size_t pos = 0;
		if (plen == 1) {
			const char c = pattern[0];
			while (pos < size) {
				auto hit = static_cast<const char *>(memchr(data + pos, c, size - pos));
				if (!hit) {
					return;
				}
				pos = size_t(hit - data);
				if (!on_match(idx_t(pos), idx_t(1))) {
					return;
				}
				pos++;
			}
			return;
		}
		while (pos + plen <= size) {
			auto hit = static_cast<const char *>(memmem(data + pos, size - pos, pattern.data(), plen));
			if (!hit) {
				return;
			}
			pos = size_t(hit - data);
			if (!on_match(idx_t(pos), idx_t(plen))) {
				return;
			}
			pos += plen;
		}
		return;
	}
	auto &regex = CompileRegex(pattern);
	if (regex.re2) {
		duckdb_re2::StringPiece input(data, size);
		duckdb_re2::StringPiece match;
		size_t pos = 0;
		while (pos <= size) {
			if (!regex.re2->Match(input, pos, size, duckdb_re2::RE2::UNANCHORED, &match, 1)) {
				return;
			}
			auto start = size_t(match.data() - data);
			if (!on_match(idx_t(start), idx_t(match.size()))) {
				return;
			}
			if (match.empty()) {
				pos = start + 1;
				while (pos < size && (static_cast<unsigned char>(data[pos]) & 0xC0) == 0x80) {
					pos++;
				}
			} else {
				pos = start + match.size();
			}
		}
		return;
	}
	SparkRunRegexFallback(size, [&]() {
		for (auto it = std::cregex_iterator(data, data + size, *regex.fallback); it != std::cregex_iterator(); ++it) {
			if (!on_match(idx_t(it->position()), idx_t(it->length()))) {
				return;
			}
		}
	});
}

//! A java.util.regex replacement string read once for a pattern with `groups` groups (Matcher.appendReplacement):
//! literal runs and group references. Java raises its errors only when a match is replaced, so a malformed replacement
//! keeps its error for the first match.
struct JavaReplacement {
	struct Part {
		string text;     // a literal run, when group < 0
		int64_t group;   // a group number (named groups are resolved to their number)
	};
	vector<Part> parts;
	string error;

	void Parse(const string &rep, int groups, const std::map<string, int> &names) {
		parts.clear();
		error.clear();
		string literal;
		auto flush = [&]() {
			if (!literal.empty()) {
				parts.push_back({std::move(literal), -1});
				literal.clear();
			}
		};
		for (size_t i = 0; i < rep.size();) {
			char c = rep[i];
			if (c == '\\') {
				i++;
				if (i == rep.size()) {
					error = "java.lang.IllegalArgumentException: character to be escaped is missing";
					return;
				}
				// the next character (a whole code point) as it is
				size_t width = 1;
				auto lead = static_cast<unsigned char>(rep[i]);
				if (lead >= 0xF0) {
					width = 4;
				} else if (lead >= 0xE0) {
					width = 3;
				} else if (lead >= 0xC0) {
					width = 2;
				}
				literal.append(rep, i, width);
				i += width;
			} else if (c == '$') {
				i++;
				if (i == rep.size()) {
					error = "java.lang.IllegalArgumentException: Illegal group reference: group index is missing";
					return;
				}
				int64_t number;
				if (rep[i] == '{') {
					i++;
					size_t begin = i;
					while (i < rep.size() && isalnum(static_cast<unsigned char>(rep[i]))) {
						i++;
					}
					string name = rep.substr(begin, i - begin);
					if (name.empty()) {
						error = "java.lang.IllegalArgumentException: named capturing group has 0 length name";
						return;
					}
					if (i == rep.size() || rep[i] != '}') {
						error = "java.lang.IllegalArgumentException: named capturing group is missing trailing '}'";
						return;
					}
					i++;
					auto found = names.find(name);
					if (found == names.end()) {
						error = "java.lang.IllegalArgumentException: No group with name {" + name + "}";
						return;
					}
					number = found->second;
				} else {
					if (!isdigit(static_cast<unsigned char>(rep[i]))) {
						error = "java.lang.IllegalArgumentException: Illegal group reference";
						return;
					}
					// the first digit is always a group; more digits while the number is still a group
					number = rep[i] - '0';
					i++;
					while (i < rep.size() && isdigit(static_cast<unsigned char>(rep[i]))) {
						int64_t longer = number * 10 + (rep[i] - '0');
						if (longer > groups) {
							break;
						}
						number = longer;
						i++;
					}
					if (number > groups) {
						error = "java.lang.IndexOutOfBoundsException: No group " + std::to_string(number);
						return;
					}
				}
				flush();
				parts.push_back({string(), number});
			} else {
				literal += c;
				i++;
			}
		}
		flush();
	}
};

//! regexp_replace(str, regexp, rep) like Spark's RegExpReplace: Matcher.find() (after an empty match the search
//! resumes one character later, so '.*' also matches the empty end: 'numnum') with Java's replacement syntax
//! ($n, ${name}, \x). DuckDB's regexp_replace skips the empty match after a match and reads RE2's \n syntax.
void JavaRegexpReplaceKernel(DataChunk &args, ExpressionState &, Vector &result) {
	struct State {
		string pattern;
		string replacement;
		JavaReplacement parsed;
		int submatches = 1; // group 0 and the groups the replacement refers to
		bool ready = false;
	};
	static thread_local State state;
	string out;
	// the compiled pattern: CompileRegex's thread-local cache, looked up again for each chunk (another kernel on this
	// thread may have replaced it in between) and when the pattern changes
	CachedRegex *regex = nullptr;
	auto same = [](const string &a, string_t b) {
		return a.size() == b.GetSize() && memcmp(a.data(), b.GetData(), a.size()) == 0;
	};
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t s, string_t p, string_t r) {
		    if (!regex || !state.ready || !same(state.pattern, p)) {
			    state.ready = false;
			    state.pattern = p.GetString();
			    if (!JavaOnlyRegex(state.pattern)) {
				    // Spark's message for a pattern that does not compile (raised for a row with a subject only)
				    CompiledSparkPattern(p, "regexp_replace");
			    }
			    regex = &CompileRegex(state.pattern);
		    }
		    int groups = regex->re2 ? regex->re2->NumberOfCapturingGroups() : int(regex->fallback->mark_count());
		    if (!state.ready || !same(state.replacement, r)) {
			    state.replacement = r.GetString();
			    std::map<string, int> names;
			    if (regex->re2) {
				    names = regex->re2->NamedCapturingGroups();
			    }
			    state.parsed.Parse(state.replacement, groups, names);
			    state.submatches = 1;
			    for (auto &part : state.parsed.parts) {
				    state.submatches = MaxValue<int>(state.submatches, int(part.group) + 1);
			    }
			    state.ready = true;
		    }
		    auto &parsed = state.parsed;
		    auto data = s.GetData();
		    auto size = s.GetSize();
		    out.clear();
		    size_t last = 0;
		    bool matched = false;
		    // appends the replacement of one match; group(g, from, length) is false for a group without a match
		    auto append = [&](auto &&group) {
			    if (!parsed.error.empty()) {
				    throw InvalidInputException(parsed.error);
			    }
			    for (auto &part : parsed.parts) {
				    if (part.group < 0) {
					    out += part.text;
					    continue;
				    }
				    size_t from, length;
				    if (group(part.group, from, length)) {
					    out.append(data + from, length);
				    }
			    }
		    };
		    // Matcher.find: after an empty match the next search starts one character later
		    auto next_start = [&](size_t start, size_t end) {
			    if (end > start) {
				    return end;
			    }
			    size_t pos = start + 1;
			    while (pos < size && (static_cast<unsigned char>(data[pos]) & 0xC0) == 0x80) {
				    pos++;
			    }
			    return pos;
		    };
		    if (regex->re2) {
			    auto submatches = state.submatches;
			    vector<duckdb_re2::StringPiece> match(static_cast<size_t>(submatches));
			    duckdb_re2::StringPiece input(data, size);
			    size_t pos = 0;
			    while (pos <= size) {
				    if (!regex->re2->Match(input, pos, size, duckdb_re2::RE2::UNANCHORED, match.data(), submatches)) {
					    break;
				    }
				    matched = true;
				    auto start = size_t(match[0].data() - data);
				    out.append(data + last, start - last);
				    append([&](int64_t g, size_t &from, size_t &length) {
					    if (!match[size_t(g)].data()) {
						    return false; // a group that took no part in the match appends nothing
					    }
					    from = size_t(match[size_t(g)].data() - data);
					    length = match[size_t(g)].size();
					    return true;
				    });
				    last = start + match[0].size();
				    pos = next_start(start, last);
			    }
		    } else {
			    // std::regex from an explicit position, so that a search resumes on a character boundary
			    std::cmatch m;
			    size_t pos = 0;
			    while (pos <= size) {
				    auto flags = pos > 0 ? std::regex_constants::match_prev_avail : std::regex_constants::match_default;
				    if (!std::regex_search(data + pos, data + size, m, *regex->fallback, flags)) {
					    break;
				    }
				    matched = true;
				    auto start = pos + size_t(m.position(0));
				    out.append(data + last, start - last);
				    append([&](int64_t g, size_t &from, size_t &length) {
					    if (!m[size_t(g)].matched) {
						    return false;
					    }
					    from = pos + size_t(m.position(size_t(g)));
					    length = size_t(m.length(size_t(g)));
					    return true;
				    });
				    last = start + size_t(m.length(0));
				    pos = next_start(start, last);
			    }
		    }
		    if (!matched) {
			    return StringVector::AddString(result, s);
		    }
		    out.append(data + last, size - last);
		    return StringVector::AddString(result, out);
	    });
}

//! split(str, regex, limit) with java.lang.String.split semantics (limit <= 0: no limit, trailing empty kept).
//! Parts are written straight into the list child (no per-row allocations); the list child grows geometrically.
void SplitKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat f0, f1, f2;
	args.data[0].ToUnifiedFormat(f0);
	args.data[1].ToUnifiedFormat(f1);
	args.data[2].ToUnifiedFormat(f2);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &child = ListVector::GetChildMutable(result);
	idx_t capacity = ListVector::GetListCapacity(result);
	idx_t offset = 0;
	string_t *child_data = nullptr;
	auto push = [&](const char *ptr, idx_t len) {
		if (offset >= capacity || !child_data) {
			ListVector::Reserve(result, MaxValue<idx_t>(offset + 1, capacity * 2 + 64));
			capacity = ListVector::GetListCapacity(result);
			child_data = FlatVector::GetDataMutable<string_t>(child);
		}
		child_data[offset++] = StringVector::AddString(child, ptr, len);
	};
	for (idx_t i = 0; i < count; i++) {
		auto i0 = f0.sel->get_index(i), i1 = f1.sel->get_index(i), i2 = f2.sel->get_index(i);
		if (!f0.validity.RowIsValid(i0) || !f1.validity.RowIsValid(i1) || !f2.validity.RowIsValid(i2)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			entries[i] = list_entry_t(offset, 0);
			continue;
		}
		auto &sv = UnifiedVectorFormat::GetData<string_t>(f0)[i0];
		const char *str = sv.GetData();
		const idx_t size = sv.GetSize();
		auto pattern = UnifiedVectorFormat::GetData<string_t>(f1)[i1].GetString();
		auto limit = UnifiedVectorFormat::GetData<int32_t>(f2)[i2];
		const idx_t start_offset = offset;
		if (pattern.empty()) {
			// split into characters (code points, not bytes)
			for (idx_t k = 0; k < size;) {
				if (limit > 0 && offset - start_offset == idx_t(limit)) {
					// Spark keeps only the first `limit` characters for an empty pattern (no remainder)
					break;
				}
				idx_t next = k + 1;
				while (next < size && (static_cast<unsigned char>(str[next]) & 0xC0) == 0x80) {
					next++;
				}
				push(str + k, next - k);
				k = next;
			}
			if (size == 0) {
				push("", 0);
			}
		} else {
			idx_t last = 0;
			FindRegexMatches(pattern, str, size, [&](idx_t pos, idx_t len) {
				if (limit > 0 && offset - start_offset + 1 == idx_t(limit)) {
					return false;
				}
				if (!(len == 0 && pos == 0)) {
					push(str + last, pos - last);
					last = pos + len;
				}
				return true;
			});
			push(str + last, size - last);
		}
		entries[i] = list_entry_t(start_offset, offset - start_offset);
	}
	ListVector::SetListSize(result, offset);
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! Java charsets Spark's encode / decode accept in practice
enum class Charset { UTF8, ASCII, LATIN1, UTF16, UTF16BE, UTF16LE, UTF32, UTF32BE, UTF32LE };

Charset ParseCharset(const string &name_p, const char *function) {
	auto name = StringUtil::Upper(name_p);
	if (name == "UTF-8" || name == "UTF8") {
		return Charset::UTF8;
	}
	if (name == "US-ASCII" || name == "ASCII") {
		return Charset::ASCII;
	}
	if (name == "ISO-8859-1" || name == "ISO_8859_1" || name == "LATIN1") {
		return Charset::LATIN1;
	}
	if (name == "UTF-16") {
		return Charset::UTF16;
	}
	if (name == "UTF-16BE") {
		return Charset::UTF16BE;
	}
	if (name == "UTF-16LE") {
		return Charset::UTF16LE;
	}
	if (name == "UTF-32") {
		return Charset::UTF32;
	}
	if (name == "UTF-32BE") {
		return Charset::UTF32BE;
	}
	if (name == "UTF-32LE") {
		return Charset::UTF32LE;
	}
	// Spark 3.5 raises java.io.UnsupportedEncodingException here, an error without a class
	// (INVALID_PARAMETER_VALUE.CHARSET is Spark 4's): the message names the charset
	throw InvalidInputException("%s (unsupported charset in `%s`: expects one of 'US-ASCII', 'ISO-8859-1', 'UTF-8', "
	                            "'UTF-16BE', 'UTF-16LE', 'UTF-16', 'UTF-32')",
	                            name_p, function);
}

void AppendUnits(string &out, uint32_t value, int width, bool big_endian) {
	for (int i = 0; i < width; i++) {
		int shift = 8 * (big_endian ? width - 1 - i : i);
		out.push_back(char((value >> shift) & 0xFF));
	}
}

//! encode(str, charset): unmappable characters become '?' like java.lang.String.getBytes
string EncodeCharset(const string &str, Charset charset) {
	if (charset == Charset::UTF8) {
		return str;
	}
	string out;
	if (charset == Charset::UTF16) {
		out += "\xFE\xFF";
	}
	for (auto cp : CodePoints(str)) {
		switch (charset) {
		case Charset::ASCII:
			out.push_back(cp < 0x80 ? char(cp) : '?');
			break;
		case Charset::LATIN1:
			out.push_back(cp < 0x100 ? char(cp) : '?');
			break;
		case Charset::UTF16:
		case Charset::UTF16BE:
		case Charset::UTF16LE: {
			bool big = charset != Charset::UTF16LE;
			if (cp >= 0x10000) {
				auto v = uint32_t(cp) - 0x10000;
				AppendUnits(out, 0xD800 + (v >> 10), 2, big);
				AppendUnits(out, 0xDC00 + (v & 0x3FF), 2, big);
			} else {
				AppendUnits(out, uint32_t(cp), 2, big);
			}
			break;
		}
		default:
			AppendUnits(out, uint32_t(cp), 4, charset != Charset::UTF32LE);
			break;
		}
	}
	return out;
}

//! decode(bin, charset): malformed input becomes U+FFFD like java.lang.String(byte[], charset)
string DecodeCharset(const string &bytes, Charset charset) {
	string out;
	auto data = reinterpret_cast<const unsigned char *>(bytes.data());
	size_t n = bytes.size();
	switch (charset) {
	case Charset::UTF8: {
		size_t pos = 0;
		while (pos < n) {
			utf8proc_int32_t cp;
			auto len = utf8proc_iterate(reinterpret_cast<const utf8proc_uint8_t *>(data) + pos, utf8proc_ssize_t(n - pos), &cp);
			if (len <= 0) {
				AppendCodePoint(out, 0xFFFD);
				pos++;
			} else {
				out.append(bytes, pos, size_t(len));
				pos += size_t(len);
			}
		}
		return out;
	}
	case Charset::ASCII:
		for (size_t i = 0; i < n; i++) {
			if (data[i] < 0x80) {
				out.push_back(char(data[i]));
			} else {
				AppendCodePoint(out, 0xFFFD);
			}
		}
		return out;
	case Charset::LATIN1:
		for (size_t i = 0; i < n; i++) {
			AppendCodePoint(out, data[i]);
		}
		return out;
	case Charset::UTF16:
	case Charset::UTF16BE:
	case Charset::UTF16LE: {
		bool big = charset != Charset::UTF16LE;
		size_t pos = 0;
		if (charset == Charset::UTF16 && n >= 2) {
			if (data[0] == 0xFE && data[1] == 0xFF) {
				pos = 2;
			} else if (data[0] == 0xFF && data[1] == 0xFE) {
				pos = 2;
				big = false;
			}
		}
		auto unit = [&](size_t at) { return uint32_t(big ? (data[at] << 8) | data[at + 1] : (data[at + 1] << 8) | data[at]); };
		while (pos + 1 < n) {
			auto u = unit(pos);
			pos += 2;
			if (u >= 0xD800 && u < 0xDC00 && pos + 1 < n && unit(pos) >= 0xDC00 && unit(pos) < 0xE000) {
				u = 0x10000 + ((u - 0xD800) << 10) + (unit(pos) - 0xDC00);
				pos += 2;
			} else if (u >= 0xD800 && u < 0xE000) {
				u = 0xFFFD;
			}
			AppendCodePoint(out, int32_t(u));
		}
		if (pos < n) {
			AppendCodePoint(out, 0xFFFD);
		}
		return out;
	}
	default: {
		bool big = charset != Charset::UTF32LE;
		size_t pos = 0;
		for (; pos + 3 < n; pos += 4) {
			uint32_t u = big ? (uint32_t(data[pos]) << 24) | (data[pos + 1] << 16) | (data[pos + 2] << 8) | data[pos + 3]
			                 : (uint32_t(data[pos + 3]) << 24) | (data[pos + 2] << 16) | (data[pos + 1] << 8) | data[pos];
			AppendCodePoint(out, (u > 0x10FFFF || (u >= 0xD800 && u < 0xE000)) ? 0xFFFD : int32_t(u));
		}
		if (pos < n) {
			AppendCodePoint(out, 0xFFFD);
		}
		return out;
	}
	}
}

void EncodeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t s, string_t c) {
		    return StringVector::AddStringOrBlob(result, EncodeCharset(s.GetString(), ParseCharset(c.GetString(), "encode")));
	    });
}

void DecodeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t b, string_t c) {
		    return StringVector::AddString(result, DecodeCharset(b.GetString(), ParseCharset(c.GetString(), "decode")));
	    });
}

//! from_unixtime(long): seconds * 1,000,000 with Java's wrapping long arithmetic
void EpochSecondsWrapKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, timestamp_t>(args.data[0], result, args.size(), [](int64_t seconds) {
		return timestamp_t(int64_t(uint64_t(seconds) * uint64_t(1000000)));
	});
}

//! Does a list contain a NULL element? (array_contains's NULL result when the value is not found)
void ListHasNullKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &input = args.data[0];
	UnifiedVectorFormat format;
	input.ToUnifiedFormat(format);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
	auto &child = ListVector::GetChild(input);
	UnifiedVectorFormat child_format;
	child.ToUnifiedFormat(child_format);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<bool>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		auto idx = format.sel->get_index(i);
		if (!format.validity.RowIsValid(idx)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		bool has_null = false;
		if (!child_format.validity.CanHaveNull()) {
			out[i] = false;
			continue;
		}
		for (idx_t k = entries[idx].offset; k < entries[idx].offset + entries[idx].length && !has_null; k++) {
			has_null = !child_format.validity.RowIsValid(child_format.sel->get_index(k));
		}
		out[i] = has_null;
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! conv(num, from_base, to_base) following Spark's NumberConverter (unsigned 64-bit arithmetic)
string Conv(const string &input, int from_base, int to_base, bool &valid, bool ansi = false) {
	valid = true;
	// no std::abs: abs(INT_MIN) overflows
	if (from_base < 2 || from_base > 36 || to_base < -36 || to_base > 36 || (to_base > -2 && to_base < 2)) {
		valid = false;
		return "";
	}
	string s = input;
	while (!s.empty() && s[0] == ' ') {
		s = s.substr(1);
	}
	if (s.empty()) {
		valid = false; // Spark: NULL for an empty / blank number
		return "";
	}
	bool negative = !s.empty() && s[0] == '-';
	if (negative) {
		s = s.substr(1);
	}
	uint64_t value = 0;
	bool any = false;
	for (auto c : s) {
		int digit;
		if (c >= '0' && c <= '9') {
			digit = c - '0';
		} else if (c >= 'a' && c <= 'z') {
			digit = c - 'a' + 10;
		} else if (c >= 'A' && c <= 'Z') {
			digit = c - 'A' + 10;
		} else {
			break;
		}
		if (digit >= from_base) {
			break;
		}
		any = true;
		// overflow saturates to all ones like Spark (ARITHMETIC_OVERFLOW under ANSI)
		if (value > (std::numeric_limits<uint64_t>::max() - digit) / uint64_t(from_base)) {
			if (ansi) {
				throw InvalidInputException("[ARITHMETIC_OVERFLOW] Overflow in function conv(). If necessary set "
				                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.");
			}
			value = std::numeric_limits<uint64_t>::max();
		} else {
			value = value * from_base + digit;
		}
	}
	if (!any) {
		return "0";
	}
	// Spark's sign handling, on the 64 bits read as a signed long v:
	//   if (negative && toBase > 0) v = v < 0 ? -1 : -v
	//   if (toBase < 0 && v < 0) { v = -v; negative = true }
	//   the digits of v as unsigned, with a '-' in front when negative && toBase < 0
	// Negations are done in unsigned arithmetic: they wrap like Java's, without signed overflow.
	auto is_negative_long = [](uint64_t v) { return v > uint64_t(std::numeric_limits<int64_t>::max()); };
	if (negative && to_base > 0) {
		value = is_negative_long(value) ? std::numeric_limits<uint64_t>::max() : 0 - value;
	}
	bool out_negative = false;
	if (to_base < 0) {
		if (is_negative_long(value)) {
			value = 0 - value;
			negative = true;
		}
		out_negative = negative;
		to_base = -to_base;
	}
	string out;
	do {
		int digit = int(value % uint64_t(to_base));
		out += char(digit < 10 ? '0' + digit : 'A' + digit - 10);
		value /= uint64_t(to_base);
	} while (value > 0);
	if (out_negative) {
		out += '-';
	}
	std::reverse(out.begin(), out.end());
	return out;
}

template <bool ANSI>
void ConvKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, int32_t, int32_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](string_t s, int32_t from, int32_t to) -> optional<string_t> {
		    bool valid;
		    auto out = Conv(s.GetString(), from, to, valid, ANSI);
		    if (!valid) {
			    return optional<string_t>();
		    }
		    return StringVector::AddString(result, out);
	    });
}

//===----------------------------------------------------------------------===//
// Bit shifts (Java semantics: the shift distance is taken modulo the width)
//===----------------------------------------------------------------------===//
template <class T, int KIND>
void ShiftKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<T, int32_t, T>(args.data[0], args.data[1], result, args.size(), [](T a, int32_t n) -> T {
		using U = typename std::make_unsigned<T>::type;
		int bits = sizeof(T) * 8;
		int shift = ((n % bits) + bits) % bits;
		if (KIND == 0) {
			return T(U(a) << shift);
		} else if (KIND == 1) {
			return T(a >> shift);
		}
		return T(U(a) >> shift);
	});
}

template <class IN, int KIND>
void NarrowShiftKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<IN, int32_t, int32_t>(args.data[0], args.data[1], result, args.size(),
	                                              [](IN in, int32_t n) -> int32_t {
		                                              int32_t a = in;
		                                              int shift = ((n % 32) + 32) % 32;
		                                              if (KIND == 0) {
			                                              return int32_t(uint32_t(a) << shift);
		                                              } else if (KIND == 1) {
			                                              return a >> shift;
		                                              }
		                                              return int32_t(uint32_t(a) >> shift);
	                                              });
}

template <int KIND>
ScalarFunctionSet ShiftFunctions(const string &name) {
	ScalarFunctionSet set(Identifier {name});
	// TINYINT and SMALLINT shift as INT (Spark's implicit cast to IntegerType)
	set.AddFunction(ScalarFunction({LogicalType::TINYINT, LogicalType::INTEGER}, LogicalType::INTEGER,
	                               NarrowShiftKernel<int8_t, KIND>));
	set.AddFunction(ScalarFunction({LogicalType::SMALLINT, LogicalType::INTEGER}, LogicalType::INTEGER,
	                               NarrowShiftKernel<int16_t, KIND>));
	set.AddFunction(ScalarFunction({LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::INTEGER,
	                               ShiftKernel<int32_t, KIND>));
	set.AddFunction(
	    ScalarFunction({LogicalType::BIGINT, LogicalType::INTEGER}, LogicalType::BIGINT, ShiftKernel<int64_t, KIND>));
	return set;
}

//===----------------------------------------------------------------------===//
// Math helpers with Java's exact results
//===----------------------------------------------------------------------===//
template <double (*FN)(double)>
void DoubleUnaryKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, double>(args.data[0], result, args.size(), [](double d) { return FN(d); });
}

//! java.lang.Math.expm1 / log1p / asin / acos / sinh / cosh / tanh / hypot delegate to StrictMath (fdlibm; no HotSpot
//! intrinsic): ports in spark_fdlibm_math.hpp, bit for bit (the C library is an ulp away for a few percent of inputs)
double Expm1(double d) {
	return fdlibm::Expm1(d);
}
double Log1p(double d) {
	return fdlibm::Log1p(d);
}
//! Spark's Exp / Log / Log10 / Log2 / Logarithm / Pow / Asinh / Acosh / Atanh call java.lang.StrictMath (fdlibm) directly
double JavaExp(double d) {
	return fdlibm::Exp(d);
}
double JavaLn(double d) {
	return fdlibm::Log(d);
}
double JavaLog10(double d) {
	return fdlibm::Log10(d);
}
double JavaAtanh(double d) {
	return 0.5 * (fdlibm::Log1p(d) - fdlibm::Log1p(-d));
}
double JavaAsin(double d) {
	return fdlibm::Asin(d);
}
double JavaAcos(double d) {
	return fdlibm::Acos(d);
}
double JavaSinh(double d) {
	return fdlibm::Sinh(d);
}
double JavaCosh(double d) {
	return fdlibm::Cosh(d);
}
double JavaTanh(double d) {
	return fdlibm::Tanh(d);
}
//! Spark's formulas (not std::asinh / std::acosh): the results differ for large magnitudes
//! (mathExpressions.scala Asinh / Acosh: a magnitude whose square overflows is log(2) + log(|x|); acosh below 1 is NaN)
double SparkAsinh(double x) {
	static const double large = std::sqrt(std::numeric_limits<double>::max()) - 1;
	if (std::fabs(x) >= large) {
		return (x > 0 ? 1.0 : -1.0) * (fdlibm::Log(std::fabs(x)) + fdlibm::Log(2.0));
	}
	return fdlibm::Log(x + std::sqrt(x * x + 1.0));
}
double SparkAcosh(double x) {
	static const double large = std::sqrt(std::numeric_limits<double>::max());
	if (x >= large) {
		return fdlibm::Log(x) + fdlibm::Log(2.0);
	}
	if (x < 1) {
		return std::numeric_limits<double>::quiet_NaN();
	}
	return fdlibm::Log(x + std::sqrt(x * x - 1.0));
}
double Rint(double d) {
	return std::nearbyint(d);
}

//! empty_for_null_elements(list): a NULL element is '' (regexp_extract_all: a group that did not take part in a match
//! is
//! '' in Spark, NULL in RE2)
void EmptyForNullElementsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	auto &input = args.data[0];
	for (idx_t row = 0; row < count; row++) {
		auto list = input.GetValue(row);
		if (list.IsNull()) {
			result.SetValue(row, Value(result.GetType()));
			continue;
		}
		vector<Value> items;
		for (auto &item : ListValue::GetChildren(list)) {
			items.push_back(item.IsNull() ? Value("") : item);
		}
		result.SetValue(row, Value::LIST(LogicalType::VARCHAR, std::move(items)));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! pow / power: Spark's Pow is java.lang.StrictMath.pow (fdlibm; also where |base| is 1, a NaN or infinite exponent
//! gives NaN where C gives 1)
void JavaPowKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, double, double>(args.data[0], args.data[1], result, args.size(),
	                                                [](double x, double y) {
		                                                return fdlibm::Pow(x, y);
	                                                });
}

void HypotKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, double, double>(args.data[0], args.data[1], result, args.size(),
	                                                [](double a, double b) { return fdlibm::Hypot(a, b); });
}

//! nanvl(a, b) is coalesce(nanvl_left(a), {'v': b}).v: NULL for a NaN `a`, else {'v': a} (also for a NULL a), so
//! that a is evaluated (and bound) once and b, like in Spark, only for the rows where a is NaN
void NanvlLeftKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat as;
	args.data[0].ToUnifiedFormat(as);
	auto a_data = UnifiedVectorFormat::GetData<double>(as);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto &child = StructVector::GetEntries(result)[0];
	auto out = FlatVector::GetDataMutable<double>(child);
	for (idx_t i = 0; i < count; i++) {
		auto ai = as.sel->get_index(i);
		if (!as.validity.RowIsValid(ai)) {
			FlatVector::ValidityMutable(child).SetInvalid(i);
		} else if (std::isnan(a_data[ai])) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			FlatVector::ValidityMutable(child).SetInvalid(i);
		} else {
			out[i] = a_data[ai];
		}
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//===----------------------------------------------------------------------===//
// Hashes
//===----------------------------------------------------------------------===//
uint32_t Crc32(const string &data) {
	static uint32_t table[256];
	static bool init = false;
	if (!init) {
		for (uint32_t i = 0; i < 256; i++) {
			uint32_t c = i;
			for (int k = 0; k < 8; k++) {
				c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
			}
			table[i] = c;
		}
		init = true;
	}
	uint32_t crc = 0xFFFFFFFFu;
	for (auto ch : data) {
		crc = table[(crc ^ uint8_t(ch)) & 0xFF] ^ (crc >> 8);
	}
	return crc ^ 0xFFFFFFFFu;
}

void Crc32Kernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, int64_t>(args.data[0], result, args.size(),
	                                           [](string_t s) { return int64_t(Crc32(s.GetString())); });
}

// --- SHA-2 (224 / 256 / 384 / 512), FIPS 180-4 ---
struct Sha256 {
	static constexpr uint32_t K[64] = {
	    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
	    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
	    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
	    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
	    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
	    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
	    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
	    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};
	static uint32_t Rotr(uint32_t x, int n) {
		return (x >> n) | (x << (32 - n));
	}
	static string Hash(const string &msg, bool is224) {
		uint32_t h[8];
		if (is224) {
			uint32_t init[8] = {0xc1059ed8, 0x367cd507, 0x3070dd17, 0xf70e5939,
			                    0xffc00b31, 0x68581511, 0x64f98fa7, 0xbefa4fa4};
			memcpy(h, init, sizeof(h));
		} else {
			uint32_t init[8] = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
			                    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
			memcpy(h, init, sizeof(h));
		}
		string data = msg;
		uint64_t bit_len = uint64_t(msg.size()) * 8;
		data += char(0x80);
		while (data.size() % 64 != 56) {
			data += char(0);
		}
		for (int i = 7; i >= 0; i--) {
			data += char((bit_len >> (i * 8)) & 0xFF);
		}
		for (idx_t chunk = 0; chunk < data.size(); chunk += 64) {
			uint32_t w[64];
			for (int i = 0; i < 16; i++) {
				w[i] = (uint32_t(uint8_t(data[chunk + i * 4])) << 24) | (uint32_t(uint8_t(data[chunk + i * 4 + 1])) << 16) |
				       (uint32_t(uint8_t(data[chunk + i * 4 + 2])) << 8) | uint32_t(uint8_t(data[chunk + i * 4 + 3]));
			}
			for (int i = 16; i < 64; i++) {
				uint32_t s0 = Rotr(w[i - 15], 7) ^ Rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
				uint32_t s1 = Rotr(w[i - 2], 17) ^ Rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
				w[i] = w[i - 16] + s0 + w[i - 7] + s1;
			}
			uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4], f = h[5], g = h[6], hh = h[7];
			for (int i = 0; i < 64; i++) {
				uint32_t s1 = Rotr(e, 6) ^ Rotr(e, 11) ^ Rotr(e, 25);
				uint32_t ch = (e & f) ^ (~e & g);
				uint32_t t1 = hh + s1 + ch + K[i] + w[i];
				uint32_t s0 = Rotr(a, 2) ^ Rotr(a, 13) ^ Rotr(a, 22);
				uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
				uint32_t t2 = s0 + maj;
				hh = g;
				g = f;
				f = e;
				e = d + t1;
				d = c;
				c = b;
				b = a;
				a = t1 + t2;
			}
			h[0] += a;
			h[1] += b;
			h[2] += c;
			h[3] += d;
			h[4] += e;
			h[5] += f;
			h[6] += g;
			h[7] += hh;
		}
		string out;
		for (int i = 0; i < (is224 ? 7 : 8); i++) {
			static const char *HEX = "0123456789abcdef";
			for (int shift = 28; shift >= 0; shift -= 4) {
				out += HEX[(h[i] >> shift) & 0xF];
			}
		}
		return out;
	}
};
constexpr uint32_t Sha256::K[64];

struct Sha512 {
	static constexpr uint64_t K[80] = {
	    0x428a2f98d728ae22ULL, 0x7137449123ef65cdULL, 0xb5c0fbcfec4d3b2fULL, 0xe9b5dba58189dbbcULL,
	    0x3956c25bf348b538ULL, 0x59f111f1b605d019ULL, 0x923f82a4af194f9bULL, 0xab1c5ed5da6d8118ULL,
	    0xd807aa98a3030242ULL, 0x12835b0145706fbeULL, 0x243185be4ee4b28cULL, 0x550c7dc3d5ffb4e2ULL,
	    0x72be5d74f27b896fULL, 0x80deb1fe3b1696b1ULL, 0x9bdc06a725c71235ULL, 0xc19bf174cf692694ULL,
	    0xe49b69c19ef14ad2ULL, 0xefbe4786384f25e3ULL, 0x0fc19dc68b8cd5b5ULL, 0x240ca1cc77ac9c65ULL,
	    0x2de92c6f592b0275ULL, 0x4a7484aa6ea6e483ULL, 0x5cb0a9dcbd41fbd4ULL, 0x76f988da831153b5ULL,
	    0x983e5152ee66dfabULL, 0xa831c66d2db43210ULL, 0xb00327c898fb213fULL, 0xbf597fc7beef0ee4ULL,
	    0xc6e00bf33da88fc2ULL, 0xd5a79147930aa725ULL, 0x06ca6351e003826fULL, 0x142929670a0e6e70ULL,
	    0x27b70a8546d22ffcULL, 0x2e1b21385c26c926ULL, 0x4d2c6dfc5ac42aedULL, 0x53380d139d95b3dfULL,
	    0x650a73548baf63deULL, 0x766a0abb3c77b2a8ULL, 0x81c2c92e47edaee6ULL, 0x92722c851482353bULL,
	    0xa2bfe8a14cf10364ULL, 0xa81a664bbc423001ULL, 0xc24b8b70d0f89791ULL, 0xc76c51a30654be30ULL,
	    0xd192e819d6ef5218ULL, 0xd69906245565a910ULL, 0xf40e35855771202aULL, 0x106aa07032bbd1b8ULL,
	    0x19a4c116b8d2d0c8ULL, 0x1e376c085141ab53ULL, 0x2748774cdf8eeb99ULL, 0x34b0bcb5e19b48a8ULL,
	    0x391c0cb3c5c95a63ULL, 0x4ed8aa4ae3418acbULL, 0x5b9cca4f7763e373ULL, 0x682e6ff3d6b2b8a3ULL,
	    0x748f82ee5defb2fcULL, 0x78a5636f43172f60ULL, 0x84c87814a1f0ab72ULL, 0x8cc702081a6439ecULL,
	    0x90befffa23631e28ULL, 0xa4506cebde82bde9ULL, 0xbef9a3f7b2c67915ULL, 0xc67178f2e372532bULL,
	    0xca273eceea26619cULL, 0xd186b8c721c0c207ULL, 0xeada7dd6cde0eb1eULL, 0xf57d4f7fee6ed178ULL,
	    0x06f067aa72176fbaULL, 0x0a637dc5a2c898a6ULL, 0x113f9804bef90daeULL, 0x1b710b35131c471bULL,
	    0x28db77f523047d84ULL, 0x32caab7b40c72493ULL, 0x3c9ebe0a15c9bebcULL, 0x431d67c49c100d4cULL,
	    0x4cc5d4becb3e42b6ULL, 0x597f299cfc657e2aULL, 0x5fcb6fab3ad6faecULL, 0x6c44198c4a475817ULL};
	static uint64_t Rotr(uint64_t x, int n) {
		return (x >> n) | (x << (64 - n));
	}
	static string Hash(const string &msg, bool is384) {
		uint64_t h[8];
		if (is384) {
			uint64_t init[8] = {0xcbbb9d5dc1059ed8ULL, 0x629a292a367cd507ULL, 0x9159015a3070dd17ULL,
			                    0x152fecd8f70e5939ULL, 0x67332667ffc00b31ULL, 0x8eb44a8768581511ULL,
			                    0xdb0c2e0d64f98fa7ULL, 0x47b5481dbefa4fa4ULL};
			memcpy(h, init, sizeof(h));
		} else {
			uint64_t init[8] = {0x6a09e667f3bcc908ULL, 0xbb67ae8584caa73bULL, 0x3c6ef372fe94f82bULL,
			                    0xa54ff53a5f1d36f1ULL, 0x510e527fade682d1ULL, 0x9b05688c2b3e6c1fULL,
			                    0x1f83d9abfb41bd6bULL, 0x5be0cd19137e2179ULL};
			memcpy(h, init, sizeof(h));
		}
		string data = msg;
		uint64_t bit_len = uint64_t(msg.size()) * 8;
		data += char(0x80);
		while (data.size() % 128 != 112) {
			data += char(0);
		}
		for (int i = 0; i < 8; i++) {
			data += char(0);
		}
		for (int i = 7; i >= 0; i--) {
			data += char((bit_len >> (i * 8)) & 0xFF);
		}
		for (idx_t chunk = 0; chunk < data.size(); chunk += 128) {
			uint64_t w[80];
			for (int i = 0; i < 16; i++) {
				w[i] = 0;
				for (int k = 0; k < 8; k++) {
					w[i] = (w[i] << 8) | uint64_t(uint8_t(data[chunk + i * 8 + k]));
				}
			}
			for (int i = 16; i < 80; i++) {
				uint64_t s0 = Rotr(w[i - 15], 1) ^ Rotr(w[i - 15], 8) ^ (w[i - 15] >> 7);
				uint64_t s1 = Rotr(w[i - 2], 19) ^ Rotr(w[i - 2], 61) ^ (w[i - 2] >> 6);
				w[i] = w[i - 16] + s0 + w[i - 7] + s1;
			}
			uint64_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4], f = h[5], g = h[6], hh = h[7];
			for (int i = 0; i < 80; i++) {
				uint64_t s1 = Rotr(e, 14) ^ Rotr(e, 18) ^ Rotr(e, 41);
				uint64_t ch = (e & f) ^ (~e & g);
				uint64_t t1 = hh + s1 + ch + K[i] + w[i];
				uint64_t s0 = Rotr(a, 28) ^ Rotr(a, 34) ^ Rotr(a, 39);
				uint64_t maj = (a & b) ^ (a & c) ^ (b & c);
				uint64_t t2 = s0 + maj;
				hh = g;
				g = f;
				f = e;
				e = d + t1;
				d = c;
				c = b;
				b = a;
				a = t1 + t2;
			}
			h[0] += a;
			h[1] += b;
			h[2] += c;
			h[3] += d;
			h[4] += e;
			h[5] += f;
			h[6] += g;
			h[7] += hh;
		}
		string out;
		for (int i = 0; i < (is384 ? 6 : 8); i++) {
			// by hand: StringUtil::Format sign-extends values with the top bit set
			static const char *HEX = "0123456789abcdef";
			for (int shift = 60; shift >= 0; shift -= 4) {
				out += HEX[(h[i] >> shift) & 0xF];
			}
		}
		return out;
	}
};
constexpr uint64_t Sha512::K[80];

void Sha2Kernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, int32_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t s, int32_t bits) -> optional<string_t> {
		    if (bits == 0 || bits == 256) {
			    char hash[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_BYTES];
			    duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(s.GetData(), s.GetSize(), hash);
			    auto text = StringVector::EmptyString(result, 2 * sizeof(hash));
			    duckdb_mbedtls::MbedTlsWrapper::ToBase16(hash, text.GetDataWriteable(), sizeof(hash));
			    text.Finalize();
			    return text;
		    }
		    auto msg = s.GetString();
		    string out;
		    switch (bits) {
		    case 224:
			    out = Sha256::Hash(msg, true);
			    break;
		    case 384:
			    out = Sha512::Hash(msg, true);
			    break;
		    case 512:
			    out = Sha512::Hash(msg, false);
			    break;
		    default:
			    return optional<string_t>();
		    }
		    return StringVector::AddString(result, out);
	    });
}

//===----------------------------------------------------------------------===//
// parse_url (java.net.URI)
//===----------------------------------------------------------------------===//
struct ParsedUrl {
	bool valid = false;
	string protocol, authority, userinfo, host, path, query, ref;
	bool has_query = false, has_ref = false, has_authority = false, has_userinfo = false;
};

ParsedUrl ParseUrl(const string &url) {
	ParsedUrl result;
	auto scheme_end = url.find(':');
	if (scheme_end == string::npos || scheme_end == 0) {
		return result;
	}
	for (idx_t i = 0; i < scheme_end; i++) {
		char c = url[i];
		if (!(StringUtil::CharacterIsAlphaNumeric(c) || c == '+' || c == '-' || c == '.')) {
			return result;
		}
	}
	for (auto c : url) {
		if (c == ' ') {
			return result;
		}
	}
	result.protocol = url.substr(0, scheme_end);
	string rest = url.substr(scheme_end + 1);
	auto hash = rest.find('#');
	if (hash != string::npos) {
		result.ref = rest.substr(hash + 1);
		result.has_ref = true;
		rest = rest.substr(0, hash);
	}
	if (StringUtil::StartsWith(rest, "//")) {
		rest = rest.substr(2);
		auto end = rest.find_first_of("/?");
		result.authority = rest.substr(0, end);
		result.has_authority = true;
		rest = end == string::npos ? "" : rest.substr(end);
		auto at = result.authority.find('@');
		string hostport = result.authority;
		if (at != string::npos) {
			result.userinfo = result.authority.substr(0, at);
			result.has_userinfo = true;
			hostport = result.authority.substr(at + 1);
		}
		auto colon = hostport.rfind(':');
		result.host = colon == string::npos ? hostport : hostport.substr(0, colon);
	}
	auto q = rest.find('?');
	if (q != string::npos) {
		result.query = rest.substr(q + 1);
		result.has_query = true;
		rest = rest.substr(0, q);
	}
	result.path = rest;
	result.valid = true;
	return result;
}

//! parse_url(url, 'QUERY', key): Spark compiles "(&|^)" + key + "=([^&]*)" as a Java regex, the key unescaped
//! (urlExpressions.scala getPattern), and returns group 2 of the first match (NULL when that group did not take
//! part, as with a key 'a|q' that matches through its first alternative). A key without regex metacharacters is a
//! plain search (no regex: a huge key must not exhaust std::regex's recursion or RE2's memory); otherwise the
//! pattern goes through CompileRegex (RE2, std::regex only for lookaround and backreferences), which raises Java's
//! unclassified PatternSyntaxException for an invalid key like Spark.
bool UrlQueryValue(const string &query, const string &key, string &out) {
	if (key.find_first_of("\\^$.|?*+()[]{}") == string::npos) {
		for (size_t p = 0; p + key.size() < query.size(); p++) {
			if ((p == 0 || query[p - 1] == '&') && query.compare(p, key.size(), key) == 0 &&
			    query[p + key.size()] == '=') {
				auto start = p + key.size() + 1;
				auto end = query.find('&', start);
				out = query.substr(start, end == string::npos ? string::npos : end - start);
				return true;
			}
		}
		return false;
	}
	auto pattern = "(&|^)" + key + "=([^&]*)";
	auto &regex = CompileRegex(pattern);
	if (regex.re2) {
		duckdb_re2::StringPiece groups[3];
		if (!regex.re2->Match(query, 0, query.size(), duckdb_re2::RE2::UNANCHORED, groups, 3) || !groups[2].data()) {
			return false;
		}
		out = string(groups[2].data(), groups[2].size());
		return true;
	}
	bool found = false;
	SparkRunRegexFallback(query.size(), [&]() {
		std::smatch match;
		found = std::regex_search(query, match, *regex.fallback) && match[2].matched;
		if (found) {
			out = match[2];
		}
	});
	return found;
}

bool UrlPart(const string &url, const string &part, const string *key, string &out) {
	auto parsed = ParseUrl(url);
	if (!parsed.valid) {
		return false;
	}
	if (part == "HOST") {
		if (!parsed.has_authority || parsed.host.empty()) {
			return false;
		}
		out = parsed.host;
		return true;
	}
	if (part == "PATH") {
		out = parsed.path;
		return true;
	}
	if (part == "QUERY") {
		if (!parsed.has_query) {
			return false;
		}
		if (!key) {
			out = parsed.query;
			return true;
		}
		return UrlQueryValue(parsed.query, *key, out);
	}
	if (part == "REF") {
		if (!parsed.has_ref) {
			return false;
		}
		out = parsed.ref;
		return true;
	}
	if (part == "PROTOCOL") {
		out = parsed.protocol;
		return true;
	}
	if (part == "FILE") {
		out = parsed.path + (parsed.has_query ? "?" + parsed.query : "");
		return true;
	}
	if (part == "AUTHORITY") {
		if (!parsed.has_authority) {
			return false;
		}
		out = parsed.authority;
		return true;
	}
	if (part == "USERINFO") {
		if (!parsed.has_userinfo) {
			return false;
		}
		out = parsed.userinfo;
		return true;
	}
	return false;
}

void ParseUrlKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t url, string_t part) -> optional<string_t> {
		    string out;
		    if (!UrlPart(url.GetString(), part.GetString(), nullptr, out)) {
			    return optional<string_t>();
		    }
		    return StringVector::AddString(result, out);
	    });
}

void ParseUrlKeyKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](string_t url, string_t part, string_t key) -> optional<string_t> {
		    string out;
		    auto k = key.GetString();
		    if (!UrlPart(url.GetString(), part.GetString(), &k, out)) {
			    return optional<string_t>();
		    }
		    return StringVector::AddString(result, out);
	    });
}

//===----------------------------------------------------------------------===//
// format_number(x, d): '#,###,###.##' with HALF_EVEN rounding (java.text.DecimalFormat)
//===----------------------------------------------------------------------===//
string GroupThousands(const string &digits, idx_t size = 3) {
	if (size == 0) {
		return digits;
	}
	string out;
	idx_t count = 0;
	for (idx_t i = digits.size(); i > 0; i--) {
		out += digits[i - 1];
		if (++count % size == 0 && i > 1) {
			out += ',';
		}
	}
	std::reverse(out.begin(), out.end());
	return out;
}

//! value given as an exact decimal string: [-]digits[.digits], or nan / inf / -inf (a DOUBLE). DecimalFormat keeps
//! the minus sign of a negative value that rounds to zero (and of -0.0); NaN is NaN, infinity the sign and U+221E.
string FormatNumberString(const string &value, int32_t d, idx_t grouping = 3, idx_t min_int = 1) {
	if (value == "nan" || value == "-nan") {
		return "NaN";
	}
	if (value == "inf" || value == "-inf") {
		return value[0] == '-' ? "-\xE2\x88\x9E" : "\xE2\x88\x9E";
	}
	bool negative = !value.empty() && value[0] == '-';
	string v = negative ? value.substr(1) : value;
	auto point = v.find('.');
	string int_part = point == string::npos ? v : v.substr(0, point);
	string frac = point == string::npos ? "" : v.substr(point + 1);
	// round HALF_EVEN to d digits
	if (frac.size() > idx_t(d)) {
		string keep = frac.substr(0, d);
		string rest = frac.substr(d);
		bool round_up;
		char first = rest[0];
		bool rest_nonzero = rest.find_first_not_of('0', 1) != string::npos;
		if (first > '5' || (first == '5' && rest_nonzero)) {
			round_up = true;
		} else if (first == '5') {
			char last = d > 0 ? keep.back() : (int_part.empty() ? '0' : int_part.back());
			round_up = (last - '0') % 2 == 1;
		} else {
			round_up = false;
		}
		string all = int_part + keep;
		if (round_up) {
			int k = int(all.size()) - 1;
			while (k >= 0) {
				if (all[k] == '9') {
					all[k] = '0';
					k--;
				} else {
					all[k]++;
					break;
				}
			}
			if (k < 0) {
				all = "1" + all;
			}
		}
		int_part = all.substr(0, all.size() - d);
		frac = all.substr(all.size() - d);
	}
	while (frac.size() < idx_t(d)) {
		frac += '0';
	}
	auto first_nonzero = int_part.find_first_not_of('0');
	int_part = first_nonzero == string::npos ? "" : int_part.substr(first_nonzero);
	while (int_part.size() < MaxValue<idx_t>(min_int, 1)) {
		int_part = "0" + int_part;
	}
	string out = GroupThousands(int_part, grouping);
	if (d > 0) {
		out += "." + frac;
	}
	return negative ? "-" + out : out;
}

string JavaDoubleDigitsAsDecimal(double value);

constexpr int32_t MAX_FORMAT_NUMBER_DIGITS = 100000000;

//! format_number of a DOUBLE whose digits up to the last one printed fit a double exactly (|x| * 10^d < 10^15): the
//! exact value rounded HALF_EVEN, from the product and its rounding error. Where Double.toString has at most d
//! fraction digits (DecimalFormat pads those), it has at most 15 digits, is less than half a unit away and so is that
//! rounding too. The sign is kept, also of a value that rounds to zero.
bool FormatNumberDouble(double value, int32_t d, string_t &out, Vector &result) {
	static const double POWERS[] = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14};
	if (d < 0 || d > 14) {
		return false;
	}
	auto magnitude = std::fabs(value);
	auto scaled = magnitude * POWERS[d];
	if (!(scaled < 1e15)) { // (NaN too)
		return false;
	}
	auto error = std::fma(magnitude, POWERS[d], -scaled);
	auto whole = std::floor(scaled);
	auto digits = uint64_t(whole);
	auto half = scaled - whole - 0.5; // (its sign is exact; the error, under half an ulp, only decides at 0)
	if (half > 0 || (half == 0 && (error > 0 || (error == 0 && digits % 2 == 1)))) {
		digits++;
	}
	char buffer[40];
	auto end = buffer + sizeof(buffer);
	auto pos = end;
	for (int32_t i = 0; i < d; i++) {
		*--pos = char('0' + digits % 10);
		digits /= 10;
	}
	if (d > 0) {
		*--pos = '.';
	}
	idx_t count = 0;
	do {
		if (count > 0 && count % 3 == 0) {
			*--pos = ',';
		}
		*--pos = char('0' + digits % 10);
		digits /= 10;
		count++;
	} while (digits > 0);
	if (std::signbit(value)) {
		*--pos = '-';
	}
	out = StringVector::AddString(result, pos, idx_t(end - pos));
	return true;
}

optional<string_t> FormatNumberValue(string value, int32_t d, bool is_double, Vector &result) {
	if (d < 0) {
		return optional<string_t>();
	}
	if (d >= MAX_FORMAT_NUMBER_DIGITS) {
		// Spark builds a pattern of d zeros and a result of d digits on the JVM heap: with a 2 GB driver 10^7 digits
		// work and 10^8 fail (live 3.5.10). The limit depends on the heap; this is that one
		throw InvalidInputException("java.lang.OutOfMemoryError: Java heap space");
	}
	if (is_double && value != "nan" && value != "-nan" && value != "inf" && value != "-inf") {
		// DecimalFormat.format(double): at most 340 fraction digits, and the digits are Double.toString's (a float
		// widened to double) padded with zeros; rounding inside them follows the exact value
		// (format_number(2.675D, 2) = 2.67), which the exact decimal text gives
		d = MinValue<int32_t>(d, 340);
		auto shortest = JavaDoubleDigitsAsDecimal(std::strtod(value.c_str(), nullptr));
		auto point = shortest.find('.');
		int32_t shortest_frac = point == string::npos ? 0 : int32_t(shortest.size() - point - 1);
		if (d >= shortest_frac) {
			value = shortest;
		}
	}
	return StringVector::AddString(result, FormatNumberString(value, d));
}

void FormatNumberKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, int32_t, bool, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t value, int32_t d, bool is_double) {
		    return FormatNumberValue(value.GetString(), d, is_double, result);
	    });
}

void FormatNumberDoubleKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, int32_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](double value, int32_t d) -> optional<string_t> {
		    string_t out;
		    if (FormatNumberDouble(value, d, out, result)) {
			    return out;
		    }
		    char buffer[512];
		    snprintf(buffer, sizeof(buffer), "%.40f", value);
		    return FormatNumberValue(buffer, d, true, result);
	    });
}

//! format_number(x, pattern): java.text.DecimalFormat.applyLocalizedPattern (Locale.US symbols): literal prefix and
//! suffix (quotes '' escape), % (times 100), the grouping size of the last ',' interval, the minimum integer and
//! fraction digits ('0') and the maximum fraction digits ('0' and '#'); the minus sign goes before the prefix

//===----------------------------------------------------------------------===//
// rand(seed) / randn(seed): Spark's XORShiftRandom(hashSeed(seed + partitionIndex)), one stream per expression and
// partition (Rand / Randn, XORShiftRandom.scala); here one stream per thread, as partition 0
//===----------------------------------------------------------------------===//
namespace {

uint32_t ScalaMurmurMixLast(uint32_t h, uint32_t k) {
	k *= 0xcc9e2d51u;
	k = (k << 15) | (k >> 17);
	k *= 0x1b873593u;
	return h ^ k;
}

//! scala.util.hashing.MurmurHash3.bytesHash
uint32_t ScalaBytesHash(const uint8_t *data, idx_t length, uint32_t seed) {
	uint32_t h = seed;
	idx_t i = 0;
	for (; i + 4 <= length; i += 4) {
		uint32_t k = uint32_t(data[i]) | (uint32_t(data[i + 1]) << 8) | (uint32_t(data[i + 2]) << 16) |
		             (uint32_t(data[i + 3]) << 24);
		h = ScalaMurmurMixLast(h, k);
		h = (h << 13) | (h >> 19);
		h = h * 5 + 0xe6546b64u;
	}
	idx_t rest = length - i;
	uint32_t k = 0;
	if (rest == 3) {
		k ^= uint32_t(data[i + 2]) << 16;
	}
	if (rest >= 2) {
		k ^= uint32_t(data[i + 1]) << 8;
	}
	if (rest >= 1) {
		k ^= uint32_t(data[i]);
		h = ScalaMurmurMixLast(h, k);
	}
	h ^= uint32_t(length);
	h ^= h >> 16;
	h *= 0x85ebca6bu;
	h ^= h >> 13;
	h *= 0xc2b2ae35u;
	h ^= h >> 16;
	return h;
}

//! XORShiftRandom.hashSeed: MurmurHash3 of the seed's big-endian bytes, twice
uint64_t XorShiftHashSeed(int64_t seed) {
	uint8_t bytes[8];
	for (idx_t i = 0; i < 8; i++) {
		bytes[i] = uint8_t(uint64_t(seed) >> (56 - 8 * i));
	}
	uint32_t low = ScalaBytesHash(bytes, 8, 0x3c074a61u);
	uint32_t high = ScalaBytesHash(bytes, 8, low);
	return (uint64_t(int64_t(int32_t(high))) << 32) | uint64_t(low);
}

struct XorShiftRandomState : public FunctionLocalState {
	explicit XorShiftRandomState(int64_t init) : seed(XorShiftHashSeed(init)) {
	}
	uint64_t seed;
	bool have_next_gaussian = false;
	double next_gaussian = 0;

	uint32_t Next(int bits) {
		uint64_t x = seed;
		x ^= x << 21;
		x ^= x >> 35;
		x ^= x << 4;
		seed = x;
		return uint32_t(x & ((uint64_t(1) << bits) - 1));
	}
	//! java.util.Random.nextDouble
	double NextDouble() {
		uint64_t high = Next(26);
		uint64_t low = Next(27);
		return double((high << 27) + low) * (1.0 / double(uint64_t(1) << 53));
	}
	//! java.util.Random.nextGaussian (the polar method; StrictMath.log / sqrt are correctly rounded)
	double NextGaussian() {
		if (have_next_gaussian) {
			have_next_gaussian = false;
			return next_gaussian;
		}
		double v1, v2, s;
		do {
			v1 = 2 * NextDouble() - 1;
			v2 = 2 * NextDouble() - 1;
			s = v1 * v1 + v2 * v2;
		} while (s >= 1 || s == 0);
		double multiplier = std::sqrt(-2 * std::log(s) / s);
		next_gaussian = v2 * multiplier;
		have_next_gaussian = true;
		return v1 * multiplier;
	}
};

struct XorShiftSeedData : public FunctionData {
	explicit XorShiftSeedData(int64_t seed) : seed(seed) {
	}
	int64_t seed;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<XorShiftSeedData>(seed);
	}
	bool Equals(const FunctionData &other) const override {
		return seed == other.Cast<XorShiftSeedData>().seed;
	}
};

//! Mask.checkInputDataTypes: a constant replacement character that is not NULL has length 1
unique_ptr<FunctionData> MaskBind(BindScalarFunctionInput &input) {
	static const char *NAMES[] = {"upperChar", "lowerChar", "digitChar", "otherChar"};
	auto &args = input.GetArguments();
	for (idx_t i = 1; i < args.size() && i <= 4; i++) {
		auto &arg = *args[i];
		if (!arg.IsFoldable() || arg.HasParameter()) {
			continue;
		}
		Value value;
		if (!ExpressionExecutor::TryEvaluateScalar(input.GetClientContext(), arg, value) || value.IsNull()) {
			continue;
		}
		auto text = StringValue::Get(value.DefaultCastAs(LogicalType::VARCHAR));
		idx_t characters = 0;
		for (auto c : text) {
			characters += (static_cast<unsigned char>(c) & 0xC0) != 0x80;
		}
		if (characters != 1) {
			throw BinderException("[DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE] Cannot resolve \"mask\" due to data type "
			                      "mismatch: Length of %s should be 1.",
			                      NAMES[i - 1]);
		}
	}
	return nullptr;
}

unique_ptr<FunctionData> XorShiftSeedBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arg = *input.GetArguments()[0];
	auto name = input.GetBoundFunction().GetName().GetIdentifierName() == "randn_seeded" ? "randn" : "rand";
	{
		// RDG.inputTypes is TypeCollection(IntegerType, LongType) without implicit casts: another seed type (a string,
		// a decimal, a double, a SMALLINT, ...) is a type mismatch; a NULL is seed 0
		bool cast = BoundCastExpression::IsCast(arg) && !BoundCastExpression::IsTryCast(arg.Cast<BoundFunctionExpression>());
		auto &seed = cast ? *arg.Cast<BoundFunctionExpression>().GetChildren()[0] : arg;
		auto source = cast ? BoundCastExpression::SourceType(arg.Cast<BoundFunctionExpression>()) : arg.GetReturnType();
		switch (source.id()) {
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::INTEGER_LITERAL:
		case LogicalTypeId::SQLNULL:
			break;
		default:
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s(%s)\" due to data "
			                      "type mismatch: Parameter 1 requires the (\"INT\" or \"BIGINT\") type, however "
			                      "\"%s\" has the type \"%s\".",
			                      name, seed.ToString(), seed.ToString(), StringUtil::Upper(source.ToString()));
		}
	}
	if (!arg.IsFoldable()) {
		throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"%s(%s)\" due to data type "
		                      "mismatch: the input seed should be a foldable \"INT\" or \"BIGINT\" expression; "
		                      "however, got \"%s\".",
		                      name, arg.ToString(), arg.ToString());
	}
	auto value = ExpressionExecutor::EvaluateScalar(context, arg);
	int64_t seed = value.IsNull() ? 0 : value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
	return make_uniq<XorShiftSeedData>(seed);
}

unique_ptr<FunctionLocalState> XorShiftInitLocal(ExpressionState &, const BoundFunctionExpression &, FunctionData *bind_data) {
	// partition 0 for every thread: a single partition's rows in order are Spark's
	return make_uniq<XorShiftRandomState>(bind_data->Cast<XorShiftSeedData>().seed);
}

template <bool GAUSSIAN>
void XorShiftRandomKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &random = ExecuteFunctionState::GetFunctionState(state)->Cast<XorShiftRandomState>();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto data = FlatVector::GetDataMutable<double>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		data[i] = GAUSSIAN ? random.NextGaussian() : random.NextDouble();
	}
}

//===----------------------------------------------------------------------===//
// spark.sql.parser.quotedRegexColumnNames: Java regex full match on column names
//===----------------------------------------------------------------------===//
bool AsciiAlpha(char c) {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

char OtherCase(char c) {
	return c >= 'a' && c <= 'z' ? char(c - 'a' + 'A') : char(c - 'A' + 'a');
}

//! A Java regex (java.util.regex) as an RE2 pattern for String.matches on a column name: `.` excludes Java's line
//! terminators, an insensitive match folds ASCII letters only (Spark prepends `(?i)` without UNICODE_CASE). The Java
//! constructs RE2 lacks (backreferences, lookaround, atomic groups, possessive quantifiers other than a leading one,
//! class unions and intersections, \G, Java-only property classes) are reported in `error`.
//! A Java escape at pattern[i] (a backslash) as RE2 text; advances i to its last character. \uXXXX and \0oct become
//! \x{...}, \e is ESC, \Z only at the end of the pattern (where String.matches makes it \z); the escapes RE2 has no
//! equivalent for are reported in `error`.
bool TranslateJavaEscape(const string &pattern, idx_t &i, bool in_class, bool insensitive, string &out,
                         string &error) {
	if (i + 1 >= pattern.size()) {
		error = "a trailing backslash";
		return false;
	}
	char n = pattern[i + 1];
	if (n >= '1' && n <= '9') {
		error = "backreferences";
		return false;
	}
	if (n == 'G' || n == 'k' || n == 'R' || n == 'X' || n == 'h' || n == 'H' || n == 'v' || n == 'V' || n == 'c' ||
	    ((n == 'p' || n == 'P') && pattern.compare(i + 2, 5, "{java") == 0)) {
		error = string("the escape \\") + n;
		return false;
	}
	auto code_point = [&](uint32_t value) {
		auto letter = value < 0x80 && AsciiAlpha(char(value));
		if (insensitive && letter) {
			// both cases, as the insensitive match folds a written letter
			auto other = uint32_t(static_cast<unsigned char>(OtherCase(char(value))));
			out += StringUtil::Format(in_class ? "\\x{%X}\\x{%X}" : "[\\x{%X}\\x{%X}]", value, other);
			return;
		}
		out += StringUtil::Format("\\x{%X}", value);
	};
	if (n == 'u') {
		if (i + 6 > pattern.size()) {
			error = "an incomplete \\u escape";
			return false;
		}
		uint32_t value = 0;
		for (idx_t k = i + 2; k < i + 6; k++) {
			char h = pattern[k];
			int digit = h >= '0' && h <= '9' ? h - '0' : h >= 'a' && h <= 'f' ? h - 'a' + 10 : h >= 'A' && h <= 'F' ? h - 'A' + 10 : -1;
			if (digit < 0) {
				error = "an invalid \\u escape";
				return false;
			}
			value = value * 16 + uint32_t(digit);
		}
		code_point(value);
		i += 5;
		return true;
	}
	if (n == 'e') {
		code_point(0x1B);
		i += 1;
		return true;
	}
	if (n == '0') {
		// \0n, \0nn, \0mnn (m <= 3): an octal value
		uint32_t value = 0;
		idx_t k = i + 2, digits = 0;
		while (k < pattern.size() && digits < 3 && pattern[k] >= '0' && pattern[k] <= '7' &&
		       (digits < 2 || pattern[i + 2] <= '3')) {
			value = value * 8 + uint32_t(pattern[k] - '0');
			k++;
			digits++;
		}
		if (digits == 0) {
			error = "an invalid octal escape";
			return false;
		}
		code_point(value);
		i = k - 1;
		return true;
	}
	if (n == 'Z') {
		if (in_class || i + 2 != pattern.size()) {
			error = "\\Z before the end of the pattern";
			return false;
		}
		out += "\\z";
		i += 1;
		return true;
	}
	out += '\\';
	out += n;
	i += 1;
	return true;
}

string JavaRegexToRE2(const string &pattern, bool insensitive_p, string &error) {
	string out;
	bool insensitive = insensitive_p;
	auto fold = [&](char c) -> string {
		if (insensitive && AsciiAlpha(c)) {
			return string("[") + c + OtherCase(c) + "]";
		}
		return string(1, c);
	};
	for (idx_t i = 0; i < pattern.size(); i++) {
		char c = pattern[i];
		if (c == '\\') {
			if (pattern.compare(i, 2, "\\Q") == 0) {
				// \Q...\E: a quoted literal
				auto end = pattern.find("\\E", i + 2);
				auto literal = pattern.substr(i + 2, end == string::npos ? string::npos : end - i - 2);
				for (auto ch : literal) {
					if (AsciiAlpha(ch)) {
						out += fold(ch);
					} else if ((ch >= '0' && ch <= '9') || ch == '_' || static_cast<unsigned char>(ch) >= 0x80) {
						out += ch;
					} else {
						out += '\\';
						out += ch;
					}
				}
				i = end == string::npos ? pattern.size() : end + 1;
				continue;
			}
			if (!TranslateJavaEscape(pattern, i, false, insensitive, out, error)) {
				return string();
			}
			continue;
		}
		if (c == '[') {
			// a character class: copied, with the other case of ASCII letters and letter ranges when insensitive
			string cls = "[";
			idx_t j = i + 1;
			if (j < pattern.size() && pattern[j] == '^') {
				cls += '^';
				j++;
			}
			string extra;
			bool first = true;
			for (; j < pattern.size(); j++) {
				char d = pattern[j];
				if (d == ']' && !first) {
					break;
				}
				first = false;
				if (d == '[' || (d == '&' && j + 1 < pattern.size() && pattern[j + 1] == '&')) {
					error = "character class unions or intersections";
					return string();
				}
				if (d == '\\') {
					if (!TranslateJavaEscape(pattern, j, true, insensitive, cls, error)) {
						return string();
					}
					continue;
				}
				if (insensitive && AsciiAlpha(d)) {
					if (j + 2 < pattern.size() && pattern[j + 1] == '-' && AsciiAlpha(pattern[j + 2])) {
						char e = pattern[j + 2];
						cls += d;
						cls += '-';
						cls += e;
						bool lower = d >= 'a' && e >= 'a';
						bool upper = d <= 'Z' && e <= 'Z';
						if (lower || upper) {
							extra += OtherCase(d);
							extra += '-';
							extra += OtherCase(e);
						}
						j += 2;
						continue;
					}
					cls += d;
					extra += OtherCase(d);
					continue;
				}
				cls += d;
			}
			if (j >= pattern.size()) {
				error = "an unclosed character class";
				return string();
			}
			out += cls + extra + "]";
			i = j;
			continue;
		}
		if (c == '(' && i + 1 < pattern.size() && pattern[i + 1] == '?') {
			auto rest = pattern.substr(i + 2, 2);
			if (StringUtil::StartsWith(rest, "=") || StringUtil::StartsWith(rest, "!") ||
			    StringUtil::StartsWith(rest, "<=") || StringUtil::StartsWith(rest, "<!") ||
			    StringUtil::StartsWith(rest, ">")) {
				error = "lookaround or atomic groups";
				return string();
			}
			if (StringUtil::StartsWith(rest, "<")) {
				// a named group (?<name>...) is (?P<name>...) in RE2
				out += "(?P";
				i += 1;
				continue;
			}
			if (!rest.empty() && rest[0] != ':') {
				// inline flags: a leading (?i) is the ASCII-only fold the setting applies itself; RE2's (?i), (?s),
				// (?m), (?x) and (?u) differ from Java's (Unicode folding, line terminators), so others are rejected
				if (i == 0 && pattern.compare(0, 4, "(?i)") == 0) {
					insensitive = true;
					i += 3;
					continue;
				}
				error = "inline flags other than a leading (?i)";
				return string();
			}
			out += c;
			continue;
		}
		if ((c == '?' || c == '*' || c == '+' || c == '}') && i + 1 < pattern.size() && pattern[i + 1] == '+') {
			error = "a possessive quantifier after the first atom";
			return string();
		}
		if (c == '.') {
			out += "[^\\n\\r\\x{85}\\x{2028}\\x{2029}]";
			continue;
		}
		out += fold(c);
	}
	return out;
}

//! The end of the first atom of a Java regex (a group, a class, an escape or one character) at `start`, or npos
idx_t JavaRegexAtomEnd(const string &pattern, idx_t start) {
	if (start >= pattern.size()) {
		return string::npos;
	}
	char c = pattern[start];
	if (c == '\\') {
		return start + 2 <= pattern.size() ? start + 2 : string::npos;
	}
	if (c == '[') {
		for (idx_t j = start + 1; j < pattern.size(); j++) {
			if (pattern[j] == '\\') {
				j++;
			} else if (pattern[j] == ']' && j > start + 1) {
				return j + 1;
			}
		}
		return string::npos;
	}
	if (c == '(') {
		idx_t depth = 0;
		for (idx_t j = start; j < pattern.size(); j++) {
			if (pattern[j] == '\\') {
				j++;
			} else if (pattern[j] == '[') {
				auto end = JavaRegexAtomEnd(pattern, j);
				if (end == string::npos) {
					return string::npos;
				}
				j = end - 1;
			} else if (pattern[j] == '(') {
				depth++;
			} else if (pattern[j] == ')' && --depth == 0) {
				return j + 1;
			}
		}
		return string::npos;
	}
	if (c == ')' || c == '|' || c == '?' || c == '*' || c == '+') {
		return string::npos;
	}
	// one UTF-8 code point
	idx_t end = start + 1;
	while (end < pattern.size() && (static_cast<unsigned char>(pattern[end]) & 0xC0) == 0x80) {
		end++;
	}
	return end;
}

//! A compiled column-name regex: String.matches(pattern), with a leading possessive quantifier (`(a)?+.+`) matched as
//! Java does: the prefix takes its first match in backtracking order (RE2's leftmost-first match anchored at the
//! start), is never given back, and the rest must match the remainder
struct SparkColumnRegex {
	unique_ptr<duckdb_re2::RE2> prefix;
	unique_ptr<duckdb_re2::RE2> rest;
	string error;

	SparkColumnRegex(const string &pattern_p, bool insensitive) {
		duckdb_re2::RE2::Options options;
		options.set_log_errors(false);
		// a written leading (?i): the same ASCII-only fold (the translator rejects other inline flags)
		auto pattern = pattern_p;
		if (StringUtil::StartsWith(pattern, "(?i)")) {
			insensitive = true;
			pattern = pattern.substr(4);
		}
		auto atom_end = JavaRegexAtomEnd(pattern, 0);
		if (atom_end != string::npos && atom_end + 1 < pattern.size() &&
		    (pattern[atom_end] == '?' || pattern[atom_end] == '*' || pattern[atom_end] == '+') &&
		    pattern[atom_end + 1] == '+') {
			auto head = JavaRegexToRE2(pattern.substr(0, atom_end), insensitive, error);
			if (!error.empty()) {
				return;
			}
			auto tail = JavaRegexToRE2(pattern.substr(atom_end + 2), insensitive, error);
			if (!error.empty()) {
				return;
			}
			prefix = make_uniq<duckdb_re2::RE2>("(?:" + head + ")" + pattern[atom_end], options);
			rest = make_uniq<duckdb_re2::RE2>("(?:" + tail + ")", options);
		} else {
			auto translated = JavaRegexToRE2(pattern, insensitive, error);
			if (!error.empty()) {
				return;
			}
			rest = make_uniq<duckdb_re2::RE2>("(?:" + translated + ")", options);
		}
		if (prefix && !prefix->ok()) {
			error = prefix->error();
		} else if (!rest->ok()) {
			error = rest->error();
		}
	}

	bool Matches(const string &name) const {
		duckdb_re2::StringPiece text(name);
		idx_t taken = 0;
		if (prefix) {
			duckdb_re2::StringPiece match;
			if (!prefix->Match(text, 0, text.size(), duckdb_re2::RE2::ANCHOR_START, &match, 1)) {
				return false;
			}
			taken = match.size();
		}
		// the rest is matched in the whole name from where the prefix stopped: a `^` or `\b` there sees what precedes
		return rest->Match(text, taken, text.size(), duckdb_re2::RE2::ANCHOR_BOTH, nullptr, 0);
	}
};

//! regex_column_match(name, key, index): whether a column name (the index-th of the FROM clause's columns, 1-based)
//! matches a quoted regex column name (spark.sql.parser.quotedRegexColumnNames, Spark's UnresolvedRegex.expand);
//! folded when the select list is bound. `key` is the parser's SparkRegexColumnKey: the case flag, the pattern and
//! where the name was written; the matches are noted under it for the name of a call over the expansion.
void RegexColumnMatchKernel(DataChunk &args, ExpressionState &, Vector &result) {
	unordered_map<string, unique_ptr<SparkColumnRegex>> cache;
	TernaryExecutor::Execute<string_t, string_t, int64_t, bool>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t name, string_t key_p, int64_t index) {
		    auto key = key_p.GetString();
		    bool insensitive;
		    string pattern;
		    if (!SparkParseRegexColumnKey(key, insensitive, pattern)) {
			    throw InternalException("regex_column_match: malformed key");
		    }
		    auto entry = cache.find(key);
		    if (entry == cache.end()) {
			    entry = cache.emplace(key, make_uniq<SparkColumnRegex>(pattern, insensitive)).first;
		    }
		    auto &regex = *entry->second;
		    if (!regex.error.empty()) {
			    throw BinderException("[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` in quoted "
			                          "regex column name is invalid: '%s' (the dialect's regex engine does not support "
			                          "%s).",
			                          pattern, regex.error);
		    }
		    auto text = name.GetString();
		    auto matches = regex.Matches(text);
		    SparkNoteRegexColumnMatch(key, index, matches ? &text : nullptr);
		    return matches;
	    });
}

} // namespace

//! The outcome of java.text.DecimalFormat.applyPattern (JDK 17, Locale.US symbols) for a pattern: whether it throws,
//! in which pass (the positive subpattern, or the negative one after ';', when the positive digit / grouping /
//! multiplier state is already committed), and that committed positive state
struct JavaDecimalPattern {
	string error;                 //! the IllegalArgumentException message, "" when the pattern applies
	bool failed_negative = false; //! thrown in the negative pass: the positive state below is committed
	bool use_exponent = false;    //! useExponentialNotation was committed (an 'E' in the number part)
	int64_t min_int = 0, min_frac = 0, max_frac = 0;
	idx_t grouping = 0; //! groupingSize when groupingUsed, else 0
	int multiplier = 1;
	bool decimal_always = false;
};

JavaDecimalPattern ParseJavaDecimalPattern(const string &p) {
	JavaDecimalPattern out;
	auto fail = [&](const string &message) {
		out.error = message + " \"" + p + "\"";
		return out;
	};
	static const string CURRENCY = "\xC2\xA4", PER_MILLE = "\xE2\x80\xB0";
	auto at = [&](idx_t pos, const string &s) { return p.compare(pos, s.size(), s) == 0; };
	idx_t start = 0, len = p.size();
	for (int j = 1; j >= 0 && start < len; --j) {
		out.failed_negative = j == 0;
		bool in_quote = false;
		int phase = 0, multiplier = 1;
		int64_t dp = -1, left = 0, zero = 0, right = 0;
		int grouping_count = -1; // a Java byte: past 127 it wraps negative and stops counting
		for (idx_t pos = start; pos < len; ++pos) {
			char ch = p[pos];
			if (phase == 0 || phase == 2) {
				if (in_quote) {
					if (ch == '\'') {
						if (pos + 1 < len && p[pos + 1] == '\'') {
							pos++;
						} else {
							in_quote = false;
						}
					}
					continue;
				}
				if (ch == '#' || ch == '0' || ch == ',' || ch == '.') {
					phase = 1;
					pos--;
					continue;
				}
				if (at(pos, CURRENCY)) {
					pos += CURRENCY.size() - 1;
					if (at(pos + 1, CURRENCY)) {
						pos += CURRENCY.size();
					}
					continue;
				}
				if (ch == '\'') {
					if (pos + 1 < len && p[pos + 1] == '\'') {
						pos++;
					} else {
						in_quote = true;
					}
					continue;
				}
				if (ch == ';') {
					if (phase == 0 || j == 0) {
						return fail("Unquoted special character ';' in pattern");
					}
					start = pos + 1;
					pos = len; // ends this pass
					break;
				}
				bool per_mille = at(pos, PER_MILLE);
				if (ch == '%' || per_mille) {
					if (multiplier != 1) {
						return fail("Too many percent/per mille characters in pattern");
					}
					multiplier = per_mille ? 1000 : 100;
					if (per_mille) {
						pos += PER_MILLE.size() - 1;
					}
				}
				continue; // any other character is affix text
			}
			// phase 1: the number part
			if (j == 0) {
				// the negative subpattern's number part is skipped, not counted
				if (ch == '#' || ch == '0' || ch == ',' || ch == '.' || ch == 'E') {
					continue;
				}
				phase = 2;
				pos--;
				continue;
			}
			if (ch == '#') {
				(zero > 0 ? right : left)++;
				if (grouping_count >= 0 && dp < 0) {
					grouping_count = grouping_count == 127 ? -128 : grouping_count + 1;
				}
			} else if (ch == '0') {
				if (right > 0) {
					return fail("Unexpected '0' in pattern");
				}
				zero++;
				if (grouping_count >= 0 && dp < 0) {
					grouping_count = grouping_count == 127 ? -128 : grouping_count + 1;
				}
			} else if (ch == ',') {
				grouping_count = 0;
			} else if (ch == '.') {
				if (dp >= 0) {
					return fail("Multiple decimal separators in pattern");
				}
				dp = left + zero + right;
			} else if (ch == 'E') {
				if (out.use_exponent) {
					return fail("Multiple exponential symbols in pattern");
				}
				out.use_exponent = true;
				int64_t exponent_digits = 0;
				pos++;
				while (pos < len && p[pos] == '0') {
					exponent_digits++;
					pos++;
				}
				if (left + zero < 1 || exponent_digits < 1) {
					return fail("Malformed exponential pattern");
				}
				phase = 2;
				pos--;
			} else {
				phase = 2;
				pos--;
			}
		}
		if (zero == 0 && left > 0 && dp >= 0) {
			// '##.##' -> '#0.##', '.##' -> '.0#'
			int64_t n = dp == 0 ? 1 : dp;
			right = left - n;
			left = n - 1;
			zero = 1;
		}
		if ((dp < 0 && right > 0) || (dp >= 0 && (dp < left || dp > left + zero)) || grouping_count == 0 ||
		    in_quote) {
			return fail("Malformed pattern");
		}
		if (j == 1) {
			int64_t total = left + zero + right;
			out.min_int = (dp >= 0 ? dp : total) - left;
			out.max_frac = dp >= 0 ? total - dp : 0;
			out.min_frac = dp >= 0 ? left + zero - dp : 0;
			out.grouping = grouping_count > 0 ? idx_t(grouping_count) : 0;
			out.multiplier = multiplier;
			out.decimal_always = dp == 0 || dp == total;
		}
	}
	return out;
}

//! move the decimal point of an exact decimal string `places` digits to the right (times 100 / 1000)
string ShiftDecimalPoint(const string &value, idx_t places) {
	if (value == "nan" || value == "-nan" || value == "inf" || value == "-inf") {
		return value;
	}
	bool negative = !value.empty() && value[0] == '-';
	string v = negative ? value.substr(1) : value;
	auto dot = v.find('.');
	string digits = dot == string::npos ? v : v.substr(0, dot) + v.substr(dot + 1);
	idx_t int_len = (dot == string::npos ? v.size() : dot) + places;
	while (digits.size() < int_len) {
		digits += '0';
	}
	return (negative ? "-" : "") + digits.substr(0, int_len) +
	       (int_len < digits.size() ? "." + digits.substr(int_len) : "");
}

//! the digits of Java's Double.toString as plain decimal text ("1.0E-7" -> "0.0000001")
string JavaDoubleDigitsAsDecimal(double value) {
	auto text = SparkJavaDoubleString(value, false);
	bool negative = !text.empty() && text[0] == '-';
	if (negative) {
		text = text.substr(1);
	}
	int64_t exponent = 0;
	auto e = text.find('E');
	if (e != string::npos) {
		exponent = std::stoll(text.substr(e + 1));
		text = text.substr(0, e);
	}
	auto dot = text.find('.');
	string digits = dot == string::npos ? text : text.substr(0, dot) + text.substr(dot + 1);
	int64_t point = int64_t(dot == string::npos ? text.size() : dot) + exponent;
	if (point <= 0) {
		digits = string(idx_t(-point), '0') + digits;
		point = 0;
	}
	while (int64_t(digits.size()) < point) {
		digits += '0';
	}
	string out = (point == 0 ? "0" : digits.substr(0, idx_t(point)));
	if (idx_t(point) < digits.size()) {
		out += "." + digits.substr(idx_t(point));
	}
	return (negative ? "-" : "") + out;
}

//! DecimalFormat.format with no affixes ("" / "-") and the given digit state
string FormatDecimalState(const string &value_p, int64_t min_int, int64_t min_frac, int64_t max_frac, idx_t grouping,
                          int multiplier, bool decimal_always) {
	auto value = multiplier == 1 ? value_p : ShiftDecimalPoint(value_p, multiplier == 100 ? 2 : 3);
	if (max_frac < 0) {
		// unbounded (the fresh DecimalFormat("") state): every fraction digit of the exact value
		auto dot = value.find('.');
		max_frac = dot == string::npos ? 0 : int64_t(value.size() - dot - 1);
	}
	auto out = FormatNumberString(value, int32_t(max_frac), grouping, idx_t(min_int));
	if (out == "NaN" || out.find("\xE2\x88\x9E") != string::npos) {
		return out;
	}
	if (max_frac > min_frac && out.find('.') != string::npos) {
		idx_t keep = out.find('.') + 1 + idx_t(min_frac);
		while (out.size() > keep && out.back() == '0') {
			out.pop_back();
		}
		if (out.back() == '.') {
			out.pop_back();
		}
	}
	if (min_int == 0 && out.size() > 2 && (StringUtil::StartsWith(out, "0.") || StringUtil::StartsWith(out, "-0."))) {
		out.erase(out.find('0'), 1);
	}
	if (decimal_always && out.find('.') == string::npos) {
		out += '.';
	}
	return out;
}

struct FormatNumberPatternData : public FunctionData {
	explicit FormatNumberPatternData(bool rescued) : rescued(rescued) {
	}
	//! a malformed pattern formats with the state its swallowed throw left instead of raising
	bool rescued;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FormatNumberPatternData>(rescued);
	}
	bool Equals(const FunctionData &other) const override {
		return rescued == other.Cast<FormatNumberPatternData>().rescued;
	}
};

//! the foldable format_number calls with a malformed pattern bound in the current query
struct FormatNumberMalformedState : public ClientContextState {
	unordered_set<string> calls;
	void QueryBegin(ClientContext &) override {
		calls.clear();
	}
};

//! Spark swallows the IllegalArgumentException of a malformed pattern once per query: ConstantFolding throws while the
//! plan description is built (spark.sql.ui.explainMode=formatted, QueryExecution.simpleString), and the planner's
//! second pass folds the call that recorded its pattern (FormatNumber.lastDStringValue) with the state the throw
//! left; the next malformed call then throws for good. So the first foldable call with a malformed pattern, in
//! binding order, is rescued; a non-foldable call, or a later one, raises the error.
unique_ptr<FunctionData> FormatNumberPatternBind(BindScalarFunctionInput &input) {
	auto &args = input.GetArguments();
	auto &context = input.GetClientContext();
	for (auto &arg : args) {
		if (!arg->IsFoldable() || arg->HasParameter()) {
			return make_uniq<FormatNumberPatternData>(false);
		}
	}
	Value pattern;
	if (!ExpressionExecutor::TryEvaluateScalar(context, *args[1], pattern) || pattern.IsNull()) {
		return make_uniq<FormatNumberPatternData>(false);
	}
	auto text = StringValue::Get(pattern);
	if (ParseJavaDecimalPattern(text.empty() ? "#" : text).error.empty()) {
		return make_uniq<FormatNumberPatternData>(false);
	}
	auto state = context.registered_state->GetOrCreate<FormatNumberMalformedState>("spark_format_number_malformed");
	// keyed by the call, so binding the same statement again keeps its answer
	auto key = args[0]->ToString() + '\0' + text;
	state->calls.insert(key);
	return make_uniq<FormatNumberPatternData>(state->calls.size() == 1);
}

void FormatNumberPatternKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &bind_info = state.expr.Cast<BoundFunctionExpression>().BindInfo();
	bool rescued = bind_info && bind_info->Cast<FormatNumberPatternData>().rescued;
	TernaryExecutor::Execute<string_t, string_t, bool, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](string_t value_p, string_t pattern_p, bool is_double) {
		    auto pattern = pattern_p.GetString();
		    if (pattern.empty()) {
			    // FormatNumber: an empty pattern is the default one (no fraction digits)
			    pattern = "#,###,###,###,###,###,##0";
		    }
		    auto java = ParseJavaDecimalPattern(pattern);
		    if (!java.error.empty()) {
			    // FormatNumber.nullSafeEval records the pattern before applyLocalizedPattern throws. A foldable call is
			    // evaluated by ConstantFolding while the plan description is built (spark.sql.ui.explainMode=formatted),
			    // which swallows the IllegalArgumentException; the planner's second evaluation then skips the
			    // recorded pattern and formats with what the throw left in the DecimalFormat: the fresh
			    // DecimalFormat("") state (no affixes, grouping 3, no minimum digits) after a failure in the
			    // positive subpattern, the committed positive digit state after one in the negative subpattern.
			    // Not emulated: a partly applied exponent ('#,E0'). See FormatNumberPatternBind for which calls
			    if (!rescued || java.use_exponent) {
				    throw InvalidInputException("java.lang.IllegalArgumentException: %s", java.error);
			    }
			    auto value = value_p.GetString();
			    if (is_double && value != "nan" && value != "-nan" && value != "inf" && value != "-inf") {
				    // DecimalFormat.format(double) takes the digits of Double.toString (a float widened to double)
				    value = JavaDoubleDigitsAsDecimal(std::strtod(value.c_str(), nullptr));
			    }
			    string formatted;
			    if (java.failed_negative) {
				    formatted = FormatDecimalState(value, java.min_int, java.min_frac, java.max_frac, java.grouping,
				                                   java.multiplier, java.decimal_always);
			    } else {
				    formatted = FormatDecimalState(value, 0, 0, -1, 3, 1, false);
			    }
			    return StringVector::AddString(result, formatted);
		    }
		    string prefix, number, suffix;
		    bool quoted = false, percent = false;
		    int part = 0; // 0 prefix, 1 number, 2 suffix
		    for (idx_t i = 0; i < pattern.size(); i++) {
			    char c = pattern[i];
			    if (c == '\'') {
				    if (i + 1 < pattern.size() && pattern[i + 1] == '\'') {
					    (part == 0 ? prefix : suffix) += '\'';
					    i++;
				    } else {
					    quoted = !quoted;
				    }
				    if (part == 1) {
					    part = 2;
				    }
				    continue;
			    }
			    bool digit_char = !quoted && (c == '#' || c == '0' || c == ',' || c == '.');
			    if (part != 1 && digit_char) {
				    // DecimalFormat.applyPattern: an unquoted # 0 , . in the suffix goes back to the number part
				    // (phase 2 -> 1), and later suffix text appends to the same suffix ('2024-01-01')
				    part = 1;
			    } else if (part == 1 && !digit_char) {
				    part = 2;
			    }
			    if (!quoted && c == '%') {
				    percent = true;
			    }
			    (part == 0 ? prefix : part == 1 ? number : suffix) += c;
		    }
		    auto point = number.find('.');
		    string int_pattern = point == string::npos ? number : number.substr(0, point);
		    string frac_pattern = point == string::npos ? "" : number.substr(point + 1);
		    int32_t max_frac = 0, min_frac = 0;
		    for (auto c : frac_pattern) {
			    max_frac += c == '0' || c == '#';
			    min_frac += c == '0';
		    }
		    idx_t min_int = 0, grouping = 0;
		    for (auto c : int_pattern) {
			    min_int += c == '0';
		    }
		    if (point != string::npos && number.find('0') == string::npos && number.find('#') != string::npos) {
			    // DecimalFormat.applyPattern without a '0' ('#.#', '.#'): the digit just before the point is required,
			    // or the first after it when the point comes first ('.#' formats like '.0')
			    if (int_pattern.find('#') != string::npos) {
				    min_int = 1;
			    } else {
				    min_frac = MinValue<int32_t>(1, max_frac);
			    }
		    }
		    auto comma = int_pattern.rfind(',');
		    if (comma != string::npos) {
			    for (idx_t i = comma + 1; i < int_pattern.size(); i++) {
				    grouping += int_pattern[i] == '0' || int_pattern[i] == '#';
			    }
		    }
		    auto value = value_p.GetString();
		    if (percent && value != "nan" && value != "inf" && value != "-inf") {
			    // times 100: move the decimal point two places
			    bool negative = !value.empty() && value[0] == '-';
			    string v = negative ? value.substr(1) : value;
			    auto dot = v.find('.');
			    string digits = dot == string::npos ? v : v.substr(0, dot) + v.substr(dot + 1);
			    idx_t int_len = (dot == string::npos ? v.size() : dot) + 2;
			    while (digits.size() < int_len) {
				    digits += '0';
			    }
			    value = (negative ? "-" : "") + digits.substr(0, int_len) +
			            (int_len < digits.size() ? "." + digits.substr(int_len) : "");
		    }
		    auto out = FormatNumberString(value, max_frac, grouping, min_int);
		    if (out == "NaN") {
			    return StringVector::AddString(result, out);
		    }
		    if (max_frac > min_frac && out.find('.') != string::npos) {
			    idx_t keep = out.find('.') + 1 + min_frac;
			    while (out.size() > keep && out.back() == '0') {
				    out.pop_back();
			    }
			    if (out.back() == '.') {
				    out.pop_back();
			    }
		    }
		    if (min_int == 0 && out.size() > 2 && (StringUtil::StartsWith(out, "0.") || StringUtil::StartsWith(out, "-0."))) {
			    // no minimum integer digits: a zero integer part before printed fraction digits is not written ('.2')
			    out.erase(out.find('0'), 1);
		    }
		    // DecimalFormat.applyPattern: a '.' with no digit before or after it in the pattern ('#.', '0.', '-1.5' whose
		    // number part is '.') sets decimalSeparatorAlwaysShown: the separator is written without fraction digits
		    auto has_digit = [](const string &part) { return part.find_first_of("#0") != string::npos; };
		    if (point != string::npos && (!has_digit(int_pattern) || !has_digit(frac_pattern)) &&
		        out.find('.') == string::npos && out != "Infinity" && out != "-Infinity" && out != "\xE2\x88\x9E" &&
		        out != "-\xE2\x88\x9E") {
			    out += '.';
		    }
		    bool negative = !out.empty() && out[0] == '-';
		    if (negative) {
			    out = out.substr(1);
		    }
		    return StringVector::AddString(result, (negative ? "-" : "") + prefix + out + suffix);
	    });
}

//! exact decimal text of a double (what java.math.BigDecimal(double) would produce, shortest form is enough for
//! the HALF_EVEN rounding of format_number at typical precisions)
void DoubleToDecimalStringKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, string_t>(args.data[0], result, args.size(), [&](double d) {
		char buffer[512];
		snprintf(buffer, sizeof(buffer), "%.40f", d);
		return StringVector::AddString(result, buffer);
	});
}

} // namespace

//! Whether a pattern uses Java regex syntax RE2 lacks (the dialect then uses std::regex)
bool SparkJavaOnlyRegex(const string &pattern) {
	return JavaOnlyRegex(pattern);
}

void RegisterSparkStringKernels(ExtensionLoader &loader);
void CheckLikePatternKernel(DataChunk &args, ExpressionState &state, Vector &result);
void UrlDecodeKernel(DataChunk &args, ExpressionState &state, Vector &result);
void CheckBase64Kernel(DataChunk &args, ExpressionState &state, Vector &result);
void CheckHexKernel(DataChunk &args, ExpressionState &state, Vector &result);

//! substring_index(s, delim, count) with Spark's (UTF8String.subStringIndex) search rules
string SubstringIndex(const string &str, const string &delim, int64_t count) {
	if (delim.empty() || count == 0) {
		return "";
	}
	if (count > 0) {
		int64_t idx = -1;
		for (int64_t n = 0; n < count; n++) {
			auto found = str.find(delim, size_t(idx + 1));
			if (found == string::npos) {
				return str;
			}
			idx = int64_t(found);
		}
		return str.substr(0, size_t(idx));
	}
	int64_t idx = int64_t(str.size()) - int64_t(delim.size()) + 1;
	for (int64_t n = 0; n < -count; n++) {
		if (idx - 1 < 0) {
			return str;
		}
		auto found = str.rfind(delim, size_t(idx - 1));
		if (found == string::npos) {
			return str;
		}
		idx = int64_t(found);
	}
	return str.substr(size_t(idx) + delim.size());
}

void SubstringIndexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, int64_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t s, string_t d, int64_t c) {
		    return StringVector::AddString(result, SubstringIndex(s.GetString(), d.GetString(), c));
	    });
}

//! array_join(strings, sep[, null_replacement]): NULL elements are skipped (or replaced); the separator need not
//! be constant (DuckDB's array_to_string requires that)
template <bool NULL_IF_EMPTY>
void ArrayJoinKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	bool has_replacement = args.ColumnCount() > 2;
	UnifiedVectorFormat lists, seps, reps;
	args.data[0].ToUnifiedFormat(lists);
	args.data[1].ToUnifiedFormat(seps);
	if (has_replacement) {
		args.data[2].ToUnifiedFormat(reps);
	}
	auto &child = ListVector::GetChild(args.data[0]);
	UnifiedVectorFormat elems;
	child.ToUnifiedFormat(ListVector::GetListSize(args.data[0]), elems);
	auto list_data = UnifiedVectorFormat::GetData<list_entry_t>(lists);
	auto sep_data = UnifiedVectorFormat::GetData<string_t>(seps);
	auto elem_data = UnifiedVectorFormat::GetData<string_t>(elems);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto li = lists.sel->get_index(i);
		auto si = seps.sel->get_index(i);
		idx_t ri = has_replacement ? reps.sel->get_index(i) : 0;
		if (!lists.validity.RowIsValid(li) || !seps.validity.RowIsValid(si) ||
		    (has_replacement && !reps.validity.RowIsValid(ri))) {
			validity.SetInvalid(i);
			continue;
		}
		auto sep = sep_data[si].GetString();
		string joined;
		bool first = true;
		auto entry = list_data[li];
		for (idx_t k = entry.offset; k < entry.offset + entry.length; k++) {
			auto ei = elems.sel->get_index(k);
			string value;
			if (elems.validity.RowIsValid(ei)) {
				value = elem_data[ei].GetString();
			} else if (has_replacement) {
				value = UnifiedVectorFormat::GetData<string_t>(reps)[ri].GetString();
			} else {
				continue;
			}
			if (!first) {
				joined += sep;
			}
			joined += value;
			first = false;
		}
		if (NULL_IF_EMPTY && first) {
			validity.SetInvalid(i); // concat_ws skips an array without values, like a NULL argument
			continue;
		}
		out[i] = StringVector::AddString(result, joined);
	}
}

//! url_encode with java.net.URLEncoder rules: [A-Za-z0-9.*_-] unchanged, ' ' -> '+', everything else %XX
void UrlEncodeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		static const char *HEX = "0123456789ABCDEF";
		string out;
		for (auto c : s.GetString()) {
			auto u = static_cast<unsigned char>(c);
			if (isalnum(u) || c == '.' || c == '*' || c == '_' || c == '-') {
				out += c;
			} else if (c == ' ') {
				out += '+';
			} else {
				out += '%';
				out += HEX[u >> 4];
				out += HEX[u & 15];
			}
		}
		return StringVector::AddString(result, out);
	});
}

//! The last pattern a thread compiled for rlike / regex_pattern_value. A pattern that does not compile raises Spark's
//! PatternSyntaxException: INVALID_PARAMETER_VALUE.PATTERN, or the bare exception when name is empty (Spark evaluates
//! the pattern interpreted). The message matches DuckDB's options for regexp_matches (defaults, no error log).
const duckdb_re2::RE2 &CompiledSparkPattern(string_t pattern, const string &name) {
	static thread_local string text;
	static thread_local unique_ptr<duckdb_re2::RE2> re;
	auto data = pattern.GetData();
	auto size = pattern.GetSize();
	if (!re || text.size() != size || memcmp(text.data(), data, size) != 0) {
		re.reset();
		duckdb_re2::RE2::Options options;
		options.set_log_errors(false);
		auto compiled = make_uniq<duckdb_re2::RE2>(duckdb_re2::StringPiece(data, size), options);
		if (!compiled->ok()) {
			if (name.empty()) {
				throw InvalidInputException("java.util.regex.PatternSyntaxException: %s", pattern.GetString());
			}
			throw InvalidInputException("[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` in `%s` "
			                            "is invalid: '%s'.",
			                            name, pattern.GetString());
		}
		text.assign(data, size);
		re = std::move(compiled);
	}
	return *re;
}

//! regex_pattern_value(pattern, name): the pattern itself, once it compiles; a pattern that is not a constant is
//! compiled per row by Spark's generated code, whose PatternSyntaxException is INVALID_PARAMETER_VALUE.PATTERN (DuckDB's
//! regexp functions raise RE2's message). name is a constant.
void RegexPatternValueKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto name_value = args.data[1].GetValue(0);
	auto name = name_value.IsNull() ? string() : name_value.ToString();
	UnifiedVectorFormat format;
	args.data[0].ToUnifiedFormat(args.size(), format);
	auto patterns = UnifiedVectorFormat::GetData<string_t>(format);
	for (idx_t i = 0; i < args.size(); i++) {
		auto index = format.sel->get_index(i);
		if (format.validity.RowIsValid(index)) {
			CompiledSparkPattern(patterns[index], name);
		}
	}
	result.Reference(args.data[0]);
}

//! regex_checked_pattern(subject, pattern, name): a constant pattern RE2 rejects, compiled when a row with a subject
//! reaches it (Spark compiles the pattern inside eval, after the NULL checks): INVALID_PARAMETER_VALUE.PATTERN for a
//! non-NULL subject, the pattern for a NULL one (the regex function is NULL there). name is a constant.
void RegexCheckedPatternKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto name_value = args.data[2].GetValue(0);
	auto name = name_value.IsNull() ? string() : name_value.ToString();
	BinaryExecutor::Execute<string_t, string_t, string_t>(args.data[0], args.data[1], result, args.size(),
	                                                      [&](string_t, string_t pattern) {
		                                                      CompiledSparkPattern(pattern, name);
		                                                      return StringVector::AddString(result, pattern);
	                                                      });
}

//! rlike_value(subject, pattern, name): rlike with a pattern that is not a constant (a constant one is regexp_matches,
//! checked at bind time). NULL when either is NULL; the pattern is compiled once per thread while it stays the same.
//! name is a constant; empty means the bare PatternSyntaxException.
void RlikeValueKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto name_value = args.data[2].GetValue(0);
	auto name = name_value.IsNull() ? string() : name_value.ToString();
	BinaryExecutor::Execute<string_t, string_t, bool>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t subject, string_t pattern) {
		    auto &re = CompiledSparkPattern(pattern, name);
		    return duckdb_re2::RE2::PartialMatch(duckdb_re2::StringPiece(subject.GetData(), subject.GetSize()), re);
	    });
}

//! regex_group_check(subject, pattern, index): Spark's RegExpExtractBase.checkGroupIndex, raised when the query runs
//! and only for a subject the pattern matches. Always true otherwise (the macros only need it evaluated). The pattern
//! is compiled once per thread while it stays the same; the subject is searched only when the index is out of range.
//! A pattern that does not compile is left to the function itself.
struct CachedGroupCount {
	string pattern;
	bool valid = false;
	int groups = 0;
	unique_ptr<duckdb_re2::RE2> re2;
	unique_ptr<std::regex> fallback;
};

template <bool ALL>
void RegexGroupCheckKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, int64_t, bool>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [](string_t subject, string_t pattern, int64_t index) {
		    static thread_local CachedGroupCount cached;
		    if (!cached.valid || cached.pattern != pattern.GetString()) {
			    cached.pattern = pattern.GetString();
			    cached.valid = true;
			    cached.re2.reset();
			    cached.fallback.reset();
			    duckdb_re2::RE2::Options options;
			    options.set_log_errors(false);
			    auto re = make_uniq<duckdb_re2::RE2>(cached.pattern, options);
			    if (re->ok()) {
				    cached.groups = re->NumberOfCapturingGroups();
				    cached.re2 = std::move(re);
			    } else {
				    try {
					    cached.fallback = MakeFallbackRegex(cached.pattern);
					    cached.groups = int(cached.fallback->mark_count());
				    } catch (std::exception &) {
					    // compiles neither way: Spark's PatternSyntaxException, INVALID_PARAMETER_VALUE.PATTERN
					    auto message = re->error();
					    cached.valid = false;
					    throw InvalidInputException("[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` in "
					                                "`%s` is invalid: %s",
					                                ALL ? "regexp_extract_all" : "regexp_extract", message);
				    }
			    }
		    }
		    if (cached.groups < 0 || (index >= 0 && index <= cached.groups)) {
			    return true;
		    }
		    auto text = subject.GetString();
		    bool found = false;
		    if (cached.re2) {
			    found = duckdb_re2::RE2::PartialMatch(text, *cached.re2);
		    } else {
			    // not `cached` inside the lambda: the helper thread has its own thread_local instance
			    auto &fallback = *cached.fallback;
			    SparkRunRegexFallback(text.size(), [&]() { found = std::regex_search(text, fallback); });
		    }
		    if (found) {
			    throw InvalidInputException("[INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX] The value of parameter(s) `idx` "
			                                "in `%s` is invalid: Expects group index between 0 and %d, but got %lld.",
			                                ALL ? "regexp_extract_all" : "regexp_extract", cached.groups, (long long)index);
		    }
		    return true;
	    });
}

//! regexp_extract_row(subject, pattern, index): regexp_extract with a group index that is not a constant (DuckDB's
//! regexp_extract needs one): the group of the first match, '' when the group did not take part or nothing matched
//! (RegExpExtract). regex_group_check runs first and raises for an index out of range.
void RegexpExtractRowKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, string_t, int64_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](string_t subject, string_t pattern, int64_t index) {
		    static thread_local string cached_pattern;
		    static thread_local unique_ptr<duckdb_re2::RE2> cached;
		    if (!cached || cached_pattern != pattern.GetString()) {
			    duckdb_re2::RE2::Options options;
			    options.set_log_errors(false);
			    cached = make_uniq<duckdb_re2::RE2>(pattern.GetString(), options);
			    cached_pattern = pattern.GetString();
			    if (!cached->ok()) {
				    auto message = cached->error();
				    cached.reset();
				    throw InvalidInputException(
				        "[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` in "
				        "`regexp_extract` is invalid: %s",
				        message);
			    }
		    }
		    auto groups = cached->NumberOfCapturingGroups();
		    if (index < 0 || index > groups) {
			    return StringVector::AddString(result, "");
		    }
		    vector<duckdb_re2::StringPiece> matches(idx_t(groups) + 1);
		    duckdb_re2::StringPiece text(subject.GetData(), subject.GetSize());
		    if (!cached->Match(text, 0, text.size(), duckdb_re2::RE2::UNANCHORED, matches.data(), groups + 1)) {
			    return StringVector::AddString(result, "");
		    }
		    auto &group = matches[idx_t(index)];
		    return group.data() ? StringVector::AddString(result, group.data(), group.size())
		                        : StringVector::AddString(result, "");
	    });
}

//! The matches of each written regex column name, by its key: the matched names by their position among the FROM
//! clause's columns (the lambda's index), so a list folded in several chunks or bound twice is the same list
struct RegexColumnMatchList {
	int64_t last_index = 0;
	bool started = false;
	map<int64_t, string> names;
};
static thread_local unordered_map<string, RegexColumnMatchList> regex_column_matches;

string SparkRegexColumnKey(bool insensitive, const string &pattern, const string &written_at) {
	return string(insensitive ? "i" : "s") + to_string(pattern.size()) + ":" + pattern + written_at;
}

bool SparkParseRegexColumnKey(const string &key, bool &insensitive, string &pattern) {
	if (key.size() < 3 || (key[0] != 'i' && key[0] != 's')) {
		return false;
	}
	auto colon = key.find(':');
	if (colon == string::npos) {
		return false;
	}
	idx_t length = 0;
	for (idx_t i = 1; i < colon; i++) {
		if (key[i] < '0' || key[i] > '9') {
			return false;
		}
		length = length * 10 + idx_t(key[i] - '0');
	}
	if (colon + 1 + length > key.size()) {
		return false;
	}
	insensitive = key[0] == 'i';
	pattern = key.substr(colon + 1, length);
	return true;
}

void SparkNoteRegexColumnMatch(const string &key, int64_t index, const string *name) {
	auto &matches = regex_column_matches[key];
	// one folding passes the columns in increasing order (over several chunks for a wide FROM clause); an index that
	// does not increase starts the list again (the same statement bound again). The lambda's index base (0 in the
	// spark dialects, 1 in DuckDB's) does not matter.
	if (matches.started && index <= matches.last_index) {
		matches.names.clear();
	}
	matches.started = true;
	matches.last_index = index;
	if (name) {
		matches.names[index] = *name;
	}
}

bool SparkRegexColumnMatches(const string &key, vector<string> &names) {
	auto entry = regex_column_matches.find(key);
	if (entry == regex_column_matches.end()) {
		return false;
	}
	names.clear();
	for (auto &match : entry->second.names) {
		names.push_back(match.second);
	}
	return true;
}

void SparkClearRegexColumnMatches() {
	if (!regex_column_matches.empty()) {
		regex_column_matches.clear();
	}
}

//! __regexcols_<hex of the key>__: letters and digits only, so the name generator writes it unchanged
string SparkRegexColumnNameMarker(const string &key) {
	static const char *HEX = "0123456789abcdef";
	string result = "__regexcols_";
	for (auto c : key) {
		auto u = static_cast<unsigned char>(c);
		result += HEX[u >> 4];
		result += HEX[u & 15];
	}
	return result + "__";
}

//! A generated name with regex markers: each marker becomes the matched column names, joined as Spark's argument
//! list is
string SparkResolveRegexColumnNames(const string &name) {
	static const string OPEN = "__regexcols_";
	string result;
	idx_t pos = 0;
	while (true) {
		auto start = name.find(OPEN, pos);
		auto end = start == string::npos ? string::npos : name.find("__", start + OPEN.size());
		if (end == string::npos) {
			return result + name.substr(pos);
		}
		auto hex = name.substr(start + OPEN.size(), end - start - OPEN.size());
		string key;
		bool valid = hex.size() % 2 == 0;
		for (idx_t i = 0; valid && i < hex.size(); i += 2) {
			auto digit = [&](char c) -> int {
				return c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
			};
			int hi = digit(hex[i]), lo = digit(hex[i + 1]);
			valid = hi >= 0 && lo >= 0;
			key += char(hi * 16 + lo);
		}
		vector<string> names;
		result += name.substr(pos, start - pos);
		if (valid && SparkRegexColumnMatches(key, names)) {
			result += StringUtil::Join(names, ", ");
		} else {
			result += name.substr(start, end + 2 - start);
		}
		pos = end + 2;
	}
}

//! array_insert_at(a, p, v, legacy): ArrayInsert.nullSafeEval over a non-NULL array and position (the array_insert macro
//! tests both for NULL first, so that neither the position nor the value is evaluated for a NULL array). `legacy`:
//! spark.sql.legacy.negativeIndexInArrayInsert, a negative position counts from before the last element.
static void ArrayInsertKernel(DataChunk &args, ExpressionState &, Vector &result) {
	static constexpr int64_t MAX_LENGTH = 2147483632; // ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH
	auto count = args.size();
	UnifiedVectorFormat lists, positions, legacy;
	args.data[0].ToUnifiedFormat(count, lists);
	args.data[1].ToUnifiedFormat(count, positions);
	args.data[3].ToUnifiedFormat(count, legacy);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(lists);
	auto position_data = UnifiedVectorFormat::GetData<int64_t>(positions);
	auto legacy_data = UnifiedVectorFormat::GetData<bool>(legacy);
	auto constant = args.AllConstant();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto result_entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	idx_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		auto l = lists.sel->get_index(i), p = positions.sel->get_index(i), n = legacy.sel->get_index(i);
		if (!lists.validity.RowIsValid(l) || !positions.validity.RowIsValid(p)) {
			validity.SetInvalid(i);
			result_entries[i] = list_entry_t(total, 0);
			continue;
		}
		auto position = position_data[p];
		if (position < 0 && legacy.validity.RowIsValid(n) && legacy_data[n]) {
			position--;
		}
		if (position > MAX_LENGTH || position < -MAX_LENGTH) {
			throw InvalidInputException("[_LEGACY_ERROR_TEMP_2159] Unsuccessful try to concat arrays with %lld elements due "
			                            "to exceeding the array size limit %lld.",
			                            (long long)(position < 0 ? -position : position), (long long)MAX_LENGTH);
		}
		if (position == 0) {
			throw InvalidInputException("[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be either < 0 or "
			                            "> 0 (the first element has index 1).");
		}
		auto size = position < 0 ? idx_t(-position) : idx_t(position);
		auto length = MaxValue<idx_t>(entries[l].length + 1, size);
		result_entries[i] = list_entry_t(total, length);
		total += length;
	}
	ListVector::Reserve(result, total);
	auto &target = ListVector::GetChildMutable(result);
	// the elements, then the values, then one NULL, in one vector that the result picks from
	auto &elements = ListVector::GetChild(args.data[0]);
	auto element_count = ListVector::GetListSize(args.data[0]);
	Vector source(ListType::GetChildType(result.GetType()), element_count + count + 1);
	if (element_count > 0) {
		VectorOperations::Copy(elements, source, element_count, 0, 0);
	}
	if (count > 0) {
		VectorOperations::Copy(args.data[2], source, count, 0, element_count);
	}
	auto null_index = element_count + count;
	FlatVector::SetNull(source, null_index, true);
	SelectionVector pick(MaxValue<idx_t>(total, 1));
	for (idx_t i = 0; i < count; i++) {
		if (!validity.RowIsValid(i)) {
			continue;
		}
		auto l = lists.sel->get_index(i), n = legacy.sel->get_index(i);
		auto position = position_data[positions.sel->get_index(i)];
		if (position < 0 && legacy.validity.RowIsValid(n) && legacy_data[n]) {
			position--;
		}
		auto &entry = entries[l];
		auto &out = result_entries[i];
		// where the value goes, and where the array's first element goes (elements after the value move by one)
		auto at = position > 0 ? idx_t(position - 1) : out.length - idx_t(-position);
		auto pad = position < 0 ? out.length - entry.length - 1 : 0;
		for (idx_t j = 0; j < out.length; j++) {
			idx_t from = null_index;
			if (j == at) {
				from = element_count + i;
			} else if (position > 0) {
				auto element = j < at ? j : j - 1;
				from = element < entry.length ? entry.offset + element : null_index;
			} else if (at == 0) {
				// (before the first element: the value, NULLs, the array)
				from = j > pad ? entry.offset + (j - pad - 1) : null_index;
			} else {
				from = entry.offset + (j < at ? j : j - 1);
			}
			pick.set_index(out.offset + j, from);
		}
	}
	if (total > 0) {
		VectorOperations::Copy(source, target, pick, total, 0, 0);
	}
	ListVector::SetListSize(result, total);
	if (constant) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

void RegisterSparkLibrary(ExtensionLoader &loader) {
	// only kernels that can raise are declared fallible (DuckDB then keeps them from being pushed below joins and into
	// aggregates); the others are registered plainly: split (invalid regex), encode / decode (unknown charset),
	// check_like_pattern (invalid escape)
	auto reg = [&](ScalarFunction fn) {
		loader.RegisterFunction(std::move(fn));
	};
	auto reg_fallible = [&](ScalarFunction fn) {
		RegisterFallible(loader, std::move(fn));
	};
	RegisterSparkStringKernels(loader);
	{
		auto element = LogicalType::TEMPLATE("T");
		ScalarFunction array_insert(Identifier("array_insert_at"),
		                            {LogicalType::LIST(element), LogicalType::BIGINT, element, LogicalType::BOOLEAN},
		                            LogicalType::LIST(element), ArrayInsertKernel);
		array_insert.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg_fallible(std::move(array_insert));
	}
	{
		ScalarFunction regex_column(Identifier("regex_column_match"),
		                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT},
		                            LogicalType::BOOLEAN, RegexColumnMatchKernel);
		regex_column.SetFallible();
		loader.RegisterFunction(std::move(regex_column));
	}
	{
		ScalarFunctionSet check_like(Identifier("check_like_pattern"));
		for (idx_t arity = 1; arity <= 2; arity++) {
			ScalarFunction fn(vector<LogicalType>(arity, LogicalType::VARCHAR), LogicalType::VARCHAR,
			                  CheckLikePatternKernel);
			fn.SetFallible();
			check_like.AddFunction(std::move(fn));
		}
		loader.RegisterFunction(std::move(check_like));
	}
	reg_fallible(
	    ScalarFunction(Identifier("url_decode_value"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, UrlDecodeKernel));
	reg_fallible(ScalarFunction(Identifier("regex_group_check"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT}, LogicalType::BOOLEAN,
	                            RegexGroupCheckKernel<false>));
	reg_fallible(ScalarFunction(Identifier("regexp_extract_row"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT}, LogicalType::VARCHAR,
	                            RegexpExtractRowKernel));
	reg_fallible(ScalarFunction(Identifier("regex_group_check_all"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT}, LogicalType::BOOLEAN,
	                            RegexGroupCheckKernel<true>));
	reg_fallible(
	    ScalarFunction(Identifier("check_hex"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, CheckHexKernel));
	reg_fallible(ScalarFunction(Identifier("check_base64"), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                            CheckBase64Kernel));
	reg(ScalarFunction(Identifier("initcap"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, InitCapKernel));
	for (auto name : {"upper", "ucase", "lower", "lcase"}) {
		bool upper = name[0] == 'u';
		ScalarFunction function(Identifier(name), {LogicalType::VARCHAR}, LogicalType::VARCHAR,
		                        upper ? SparkCaseKernel<true> : SparkCaseKernel<false>);
		function.SetStatisticsCallback(upper ? SparkCaseStatistics<true> : SparkCaseStatistics<false>);
		reg(std::move(function));
	}
	reg(ScalarFunction(Identifier("soundex"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, SoundexKernel));
	reg(ScalarFunction(Identifier("luhn_check"), {LogicalType::VARCHAR}, LogicalType::BOOLEAN, LuhnKernel));
	{
		ScalarFunction mask(Identifier("mask_impl"),
		                    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,
		                     LogicalType::VARCHAR},
		                    LogicalType::VARCHAR, MaskKernel, MaskBind);
		mask.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(mask);
	}
	reg_fallible(ScalarFunction(Identifier("regexp_replace_java"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                            JavaRegexpReplaceKernel));
	reg_fallible(ScalarFunction(Identifier("split_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::INTEGER},
	                   LogicalType::LIST(LogicalType::VARCHAR), SplitKernel));
	reg(ScalarFunction(Identifier("conv_impl"), {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER},
	                   LogicalType::VARCHAR, ConvKernel<false>));
	reg_fallible(ScalarFunction(Identifier("conv_impl_ansi"),
	                            {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::INTEGER}, LogicalType::VARCHAR,
	                            ConvKernel<true>));
	loader.RegisterFunction(ShiftFunctions<0>("shiftleft_impl"));
	loader.RegisterFunction(ShiftFunctions<1>("shiftright_impl"));
	loader.RegisterFunction(ShiftFunctions<2>("shiftrightunsigned_impl"));
	reg(ScalarFunction(Identifier("expm1"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<Expm1>));
	reg(ScalarFunction(Identifier("log1p_impl"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<Log1p>));
	reg(ScalarFunction(Identifier("rint"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<Rint>));
	reg(ScalarFunction(Identifier("asinh"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<SparkAsinh>));
	reg(ScalarFunction(Identifier("asin"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaAsin>));
	reg(ScalarFunction(Identifier("exp"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaExp>));
	reg(ScalarFunction(Identifier("atanh"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaAtanh>));
	reg(ScalarFunction(Identifier("java_ln"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaLn>));
	reg(ScalarFunction(Identifier("java_log10"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaLog10>));
	reg(ScalarFunction(Identifier("acos"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaAcos>));
	reg(ScalarFunction(Identifier("sinh"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaSinh>));
	reg(ScalarFunction(Identifier("cosh"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaCosh>));
	reg(ScalarFunction(Identifier("tanh"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<JavaTanh>));
	reg(ScalarFunction(Identifier("acosh"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, DoubleUnaryKernel<SparkAcosh>));
	reg(ScalarFunction(Identifier("substring_index_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT},
	                   LogicalType::VARCHAR, SubstringIndexKernel));
	{
		ScalarFunction join(Identifier("array_join_impl"), {LogicalType::LIST(LogicalType::VARCHAR), LogicalType::VARCHAR},
		                    LogicalType::VARCHAR, ArrayJoinKernel<false>);
		join.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(join);
		ScalarFunction join3(Identifier("array_join_impl"),
		                     {LogicalType::LIST(LogicalType::VARCHAR), LogicalType::VARCHAR, LogicalType::VARCHAR},
		                     LogicalType::VARCHAR, ArrayJoinKernel<false>);
		join3.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(join3);
		ScalarFunction ws(Identifier("concat_ws_array"), {LogicalType::LIST(LogicalType::VARCHAR), LogicalType::VARCHAR},
		                  LogicalType::VARCHAR, ArrayJoinKernel<true>);
		ws.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(ws);
	}
	reg_fallible(ScalarFunction(Identifier("encode_charset"), {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::BLOB,
	                   EncodeKernel));
	reg_fallible(ScalarFunction(Identifier("decode_charset"), {LogicalType::BLOB, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                   DecodeKernel));
	reg(ScalarFunction(Identifier("epoch_seconds_wrap"), {LogicalType::BIGINT}, LogicalType::TIMESTAMP,
	                   EpochSecondsWrapKernel));
	reg(ScalarFunction(Identifier("list_has_null"), {LogicalType::LIST(LogicalType::ANY)}, LogicalType::BOOLEAN,
	                   ListHasNullKernel));
	reg(ScalarFunction(Identifier("url_encode"), {LogicalType::VARCHAR}, LogicalType::VARCHAR, UrlEncodeKernel));
	reg(ScalarFunction(Identifier("locate_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::BIGINT,
	                   LocateKernel));
	reg(ScalarFunction(Identifier("translate_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                   LogicalType::VARCHAR, TranslateKernel));
	{
		auto list = LogicalType::LIST(LogicalType::TEMPLATE("T"));
		reg(ScalarFunction(Identifier("list_range"), {list, LogicalType::BIGINT, LogicalType::BIGINT}, list, ListRangeKernel));
	}
	reg(ScalarFunction(Identifier("levenshtein_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                   LogicalType::INTEGER, LevenshteinKernel));
	reg(ScalarFunction(Identifier("levenshtein_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::INTEGER},
	                   LogicalType::INTEGER, LevenshteinThresholdKernel));
	ScalarFunction nanvl(Identifier("nanvl_left"), {LogicalType::DOUBLE},
	                     LogicalType::STRUCT({{"v", LogicalType::DOUBLE}}), NanvlLeftKernel);
	nanvl.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	reg(std::move(nanvl));
	reg(ScalarFunction(Identifier("hypot"), {LogicalType::DOUBLE, LogicalType::DOUBLE}, LogicalType::DOUBLE,
	                   HypotKernel));
	reg(ScalarFunction(Identifier("empty_for_null_elements"), {LogicalType::LIST(LogicalType::VARCHAR)},
	                   LogicalType::LIST(LogicalType::VARCHAR), EmptyForNullElementsKernel));
	for (auto name : {"pow", "power"}) {
		reg(ScalarFunction(Identifier(name), {LogicalType::DOUBLE, LogicalType::DOUBLE}, LogicalType::DOUBLE,
		                   JavaPowKernel));
	}
	reg(ScalarFunction(Identifier("crc32_impl"), {LogicalType::VARCHAR}, LogicalType::BIGINT, Crc32Kernel));
	reg(ScalarFunction(Identifier("crc32_impl"), {LogicalType::BLOB}, LogicalType::BIGINT, Crc32Kernel));
	reg(ScalarFunction(Identifier("sha2_impl"), {LogicalType::VARCHAR, LogicalType::INTEGER}, LogicalType::VARCHAR,
	                   Sha2Kernel));
	reg(ScalarFunction(Identifier("sha2_impl"), {LogicalType::BLOB, LogicalType::INTEGER}, LogicalType::VARCHAR,
	                   Sha2Kernel));
	{
		// SPECIAL_HANDLING (the executors still make a NULL input NULL): DuckDB's binder would fold a call with a NULL
		// constant argument to NULL and drop the others, which Spark's ConstantFolding folds (ParseUrl is not
		// NullIntolerant: parse_url(CAST(NULL AS STRING), regexp_extract('0', '', 3)) over no rows raises, live 3.5.10)
		ScalarFunction parse_url(Identifier("parse_url_impl"), {LogicalType::VARCHAR, LogicalType::VARCHAR},
		                         LogicalType::VARCHAR, ParseUrlKernel);
		parse_url.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(parse_url);
		// the key is a Java regex: an invalid one raises PatternSyntaxException when the row is read
		ScalarFunction parse_url_key(Identifier("parse_url_impl"),
		                             {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
		                             LogicalType::VARCHAR, ParseUrlKeyKernel);
		parse_url_key.SetFallible();
		parse_url_key.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(parse_url_key);
	}
	// (value as exact decimal text, digits or pattern, whether the value is a FLOAT / DOUBLE)
	reg_fallible(ScalarFunction(Identifier("format_number_double"), {LogicalType::DOUBLE, LogicalType::INTEGER},
	                            LogicalType::VARCHAR, FormatNumberDoubleKernel));
	reg_fallible(ScalarFunction(Identifier("format_number_impl"), {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::BOOLEAN},
	                   LogicalType::VARCHAR, FormatNumberKernel));
	reg_fallible(ScalarFunction(Identifier("format_number_impl"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN}, LogicalType::VARCHAR,
	                            FormatNumberPatternKernel, FormatNumberPatternBind));
	reg(ScalarFunction(Identifier("double_to_decimal_string"), {LogicalType::DOUBLE}, LogicalType::VARCHAR,
	                   DoubleToDecimalStringKernel));
	reg_fallible(ScalarFunction(Identifier("regex_pattern_value"), {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                            LogicalType::VARCHAR, RegexPatternValueKernel));
	reg_fallible(ScalarFunction(Identifier("regex_checked_pattern"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                            RegexCheckedPatternKernel));
	reg_fallible(ScalarFunction(Identifier("rlike_value"),
	                            {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::BOOLEAN,
	                            RlikeValueKernel));
	for (auto gaussian : {false, true}) {
		ScalarFunction rand(Identifier(gaussian ? "randn_seeded" : "rand_seeded"), {LogicalType::BIGINT},
		                    LogicalType::DOUBLE, gaussian ? XorShiftRandomKernel<true> : XorShiftRandomKernel<false>,
		                    XorShiftSeedBind);
		rand.SetInitStateCallback(XorShiftInitLocal);
		rand.SetVolatile();
		rand.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		reg(rand);
	}
	// shiftleft / shiftright / shiftrightunsigned are dispatchers (spark_functions.cpp) over the *_impl kernels
	for (auto name : {"initcap", "upper", "ucase", "lower", "lcase", "soundex", "luhn_check", "expm1", "rint",
	                  "hypot", "asinh", "acosh", "url_encode", "pow", "power", "asin", "acos", "sinh", "cosh", "tanh", "exp", "atanh"}) {
		AddSparkOverride(name);
	}
}

} // namespace duckdb

//===----------------------------------------------------------------------===//
// hash (Murmur3_x86_32, seed 42) and xxhash64 (seed 42) with Spark's value encodings
//===----------------------------------------------------------------------===//
namespace duckdb {
namespace {

struct Murmur3 {
	static uint32_t Rotl(uint32_t x, int r) {
		return (x << r) | (x >> (32 - r));
	}
	static uint32_t MixK1(uint32_t k1) {
		k1 *= 0xcc9e2d51u;
		k1 = Rotl(k1, 15);
		return k1 * 0x1b873593u;
	}
	static uint32_t MixH1(uint32_t h1, uint32_t k1) {
		h1 ^= k1;
		h1 = Rotl(h1, 13);
		return h1 * 5 + 0xe6546b64u;
	}
	static uint32_t Fmix(uint32_t h1, uint32_t length) {
		h1 ^= length;
		h1 ^= h1 >> 16;
		h1 *= 0x85ebca6bu;
		h1 ^= h1 >> 13;
		h1 *= 0xc2b2ae35u;
		h1 ^= h1 >> 16;
		return h1;
	}
	static uint32_t HashInt(int32_t input, uint32_t seed) {
		return Fmix(MixH1(seed, MixK1(uint32_t(input))), 4);
	}
	static uint32_t HashLong(int64_t input, uint32_t seed) {
		uint32_t low = uint32_t(uint64_t(input));
		uint32_t high = uint32_t(uint64_t(input) >> 32);
		uint32_t h1 = MixH1(seed, MixK1(low));
		h1 = MixH1(h1, MixK1(high));
		return Fmix(h1, 8);
	}
	//! Spark's legacy hashUnsafeBytes: trailing bytes are mixed one (sign-extended) byte at a time
	static uint32_t HashBytes(const string &bytes, uint32_t seed) {
		idx_t aligned = bytes.size() - bytes.size() % 4;
		uint32_t h1 = seed;
		for (idx_t i = 0; i < aligned; i += 4) {
			uint32_t word = uint32_t(uint8_t(bytes[i])) | (uint32_t(uint8_t(bytes[i + 1])) << 8) |
			                (uint32_t(uint8_t(bytes[i + 2])) << 16) | (uint32_t(uint8_t(bytes[i + 3])) << 24);
			h1 = MixH1(h1, MixK1(word));
		}
		for (idx_t i = aligned; i < bytes.size(); i++) {
			h1 = MixH1(h1, MixK1(uint32_t(int32_t(int8_t(bytes[i])))));
		}
		return Fmix(h1, uint32_t(bytes.size()));
	}
};

struct XXH64 {
	static constexpr uint64_t P1 = 0x9E3779B185EBCA87ULL;
	static constexpr uint64_t P2 = 0xC2B2AE3D27D4EB4FULL;
	static constexpr uint64_t P3 = 0x165667B19E3779F9ULL;
	static constexpr uint64_t P4 = 0x85EBCA77C2B2AE63ULL;
	static constexpr uint64_t P5 = 0x27D4EB2F165667C5ULL;
	static uint64_t Rotl(uint64_t x, int r) {
		return (x << r) | (x >> (64 - r));
	}
	static uint64_t Fmix(uint64_t h) {
		h ^= h >> 33;
		h *= P2;
		h ^= h >> 29;
		h *= P3;
		h ^= h >> 32;
		return h;
	}
	static uint64_t HashInt(int32_t input, uint64_t seed) {
		uint64_t hash = seed + P5 + 4;
		hash ^= uint64_t(uint32_t(input)) * P1;
		hash = Rotl(hash, 23) * P2 + P3;
		return Fmix(hash);
	}
	static uint64_t HashLong(int64_t input, uint64_t seed) {
		uint64_t hash = seed + P5 + 8;
		hash ^= Rotl(uint64_t(input) * P2, 31) * P1;
		hash = Rotl(hash, 27) * P1 + P4;
		return Fmix(hash);
	}
	static uint64_t HashBytes(const string &b, uint64_t seed) {
		return HashBytes(const_data_ptr_cast(b.data()), b.size(), seed);
	}
	static uint64_t HashBytes(const_data_ptr_t b, idx_t len, uint64_t seed) {
		idx_t i = 0;
		uint64_t hash;
		if (len >= 32) {
			uint64_t v1 = seed + P1 + P2, v2 = seed + P2, v3 = seed, v4 = seed - P1;
			for (; i + 32 <= len; i += 32) {
				v1 = Rotl(v1 + LoadLE<uint64_t>(b + i) * P2, 31) * P1;
				v2 = Rotl(v2 + LoadLE<uint64_t>(b + i + 8) * P2, 31) * P1;
				v3 = Rotl(v3 + LoadLE<uint64_t>(b + i + 16) * P2, 31) * P1;
				v4 = Rotl(v4 + LoadLE<uint64_t>(b + i + 24) * P2, 31) * P1;
			}
			hash = Rotl(v1, 1) + Rotl(v2, 7) + Rotl(v3, 12) + Rotl(v4, 18);
			for (auto v : {v1, v2, v3, v4}) {
				v *= P2;
				v = Rotl(v, 31);
				v *= P1;
				hash ^= v;
				hash = hash * P1 + P4;
			}
		} else {
			hash = seed + P5;
		}
		hash += len;
		for (; i + 8 <= len; i += 8) {
			uint64_t k1 = Rotl(LoadLE<uint64_t>(b + i) * P2, 31) * P1;
			hash ^= k1;
			hash = Rotl(hash, 27) * P1 + P4;
		}
		if (i + 4 <= len) {
			hash ^= uint64_t(LoadLE<uint32_t>(b + i)) * P1;
			hash = Rotl(hash, 23) * P2 + P3;
			i += 4;
		}
		for (; i < len; i++) {
			hash ^= uint64_t(b[i]) * P5;
			hash = Rotl(hash, 11) * P1;
		}
		return Fmix(hash);
	}
};

//! java.math.BigInteger.toByteArray(): the minimal big-endian two's complement bytes (at least one)
string BigIntegerBytes(hugeint_t value) {
	uint8_t bytes[16];
	auto upper = uint64_t(value.upper), lower = value.lower;
	for (int i = 0; i < 8; i++) {
		bytes[i] = uint8_t(upper >> (56 - 8 * i));
		bytes[8 + i] = uint8_t(lower >> (56 - 8 * i));
	}
	idx_t start = 0;
	while (start < 15 && ((bytes[start] == 0x00 && !(bytes[start + 1] & 0x80)) ||
	                      (bytes[start] == 0xFF && (bytes[start + 1] & 0x80)))) {
		start++;
	}
	return string(char_ptr_cast(bytes + start), 16 - start);
}

template <class H, class T>
T HashValue(const Value &v, T seed) {
	if (v.IsNull()) {
		return seed;
	}
	auto &type = v.type();
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return H::HashInt(v.GetValue<bool>() ? 1 : 0, seed);
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::INTEGER_LITERAL:
		return H::HashInt(v.GetValue<int32_t>(), seed);
	case LogicalTypeId::DATE:
		return H::HashInt(v.GetValue<date_t>().days, seed);
	case LogicalTypeId::BIGINT:
		return H::HashLong(v.GetValue<int64_t>(), seed);
	case LogicalTypeId::HUGEINT:
		return H::HashLong(v.GetValue<int64_t>(), seed);
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return H::HashLong(v.GetValue<timestamp_t>().value, seed);
	case LogicalTypeId::FLOAT: {
		float f = v.GetValue<float>();
		if (f == 0) {
			f = 0;
		}
		int32_t bits;
		if (std::isnan(f)) {
			bits = 0x7fc00000;
		} else {
			memcpy(&bits, &f, 4);
		}
		return H::HashInt(bits, seed);
	}
	case LogicalTypeId::DOUBLE: {
		double d = v.GetValue<double>();
		if (d == 0) {
			d = 0;
		}
		int64_t bits;
		if (std::isnan(d)) {
			bits = 0x7ff8000000000000LL;
		} else {
			memcpy(&bits, &d, 8);
		}
		return H::HashLong(bits, seed);
	}
	case LogicalTypeId::DECIMAL:
		// Spark: precision <= 18 hashes the unscaled LONG, a wider decimal the bytes of BigInteger.toByteArray()
		switch (type.InternalType()) {
		case PhysicalType::INT16:
			return H::HashLong(v.GetValueUnsafe<int16_t>(), seed);
		case PhysicalType::INT32:
			return H::HashLong(v.GetValueUnsafe<int32_t>(), seed);
		case PhysicalType::INT64:
			return H::HashLong(v.GetValueUnsafe<int64_t>(), seed);
		default:
			return H::HashBytes(BigIntegerBytes(v.GetValueUnsafe<hugeint_t>()), seed);
		}
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		return H::HashBytes(StringValue::Get(v), seed);
	case LogicalTypeId::INTERVAL: {
		// Spark: a year-month interval is its INT months, a day-time interval its LONG microseconds, a
		// CalendarInterval hashInt(months, hashInt(days, hashLong(microseconds, seed))); a plain INTERVAL (a table
		// column) is told apart by its value
		auto iv = v.GetValue<interval_t>();
		int start, end;
		bool range = SparkIntervalRange(type, start, end);
		bool year_month = range ? start < 2 : (!IsCalendarInterval(type) && iv.days == 0 && iv.micros == 0);
		bool day_time = range ? start >= 2 : (!IsCalendarInterval(type) && iv.months == 0);
		if (year_month) {
			return H::HashInt(iv.months, seed);
		}
		if (day_time) {
			return H::HashLong(int64_t(iv.days) * Interval::MICROS_PER_DAY + iv.micros, seed);
		}
		return H::HashInt(iv.months, H::HashInt(iv.days, H::HashLong(iv.micros, seed)));
	}
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY: {
		T h = seed;
		for (auto &child : ListValue::GetChildren(v)) {
			h = HashValue<H, T>(child, h);
		}
		return h;
	}
	case LogicalTypeId::MAP: {
		T h = seed;
		for (auto &entry : ListValue::GetChildren(v)) {
			auto &kv = StructValue::GetChildren(entry);
			h = HashValue<H, T>(kv[0], h);
			h = HashValue<H, T>(kv[1], h);
		}
		return h;
	}
	case LogicalTypeId::STRUCT: {
		T h = seed;
		for (auto &child : StructValue::GetChildren(v)) {
			h = HashValue<H, T>(child, h);
		}
		return h;
	}
	default:
		return H::HashBytes(v.ToString(), seed);
	}
}

template <class H, class T, class RESULT>
void SparkHashKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<RESULT>(result);
	for (idx_t i = 0; i < count; i++) {
		T h = 42;
		for (idx_t c = 0; c < args.ColumnCount(); c++) {
			h = HashValue<H, T>(args.data[c].GetValue(i), h);
		}
		out[i] = RESULT(h);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

} // namespace

//===----------------------------------------------------------------------===//
// substr / lpad / rpad on strings (characters) and binary values (bytes)
//===----------------------------------------------------------------------===//
namespace {

//! the units of a value: UTF-8 characters for strings, bytes for binary
vector<string> Units(const string &s, bool binary) {
	vector<string> units;
	for (idx_t i = 0; i < s.size();) {
		idx_t len = 1;
		if (!binary) {
			auto c = uint8_t(s[i]);
			len = c < 0x80 ? 1 : (c >> 5) == 6 ? 2 : (c >> 4) == 14 ? 3 : 4;
		}
		units.push_back(s.substr(i, len));
		i += len;
	}
	return units;
}

//! Byte offset of code point `index` (UTF-8 lead bytes are those that are not 10xxxxxx)
idx_t CodePointOffset(const char *data, idx_t size, int64_t index) {
	idx_t offset = 0;
	int64_t seen = 0;
	for (; offset < size; offset++) {
		if ((static_cast<unsigned char>(data[offset]) & 0xC0) != 0x80) {
			if (seen == index) {
				return offset;
			}
			seen++;
		}
	}
	return size;
}

//! Number of units (characters, or bytes for binary) of a value
inline int64_t UnitCount(const char *data, idx_t size, bool binary) {
	if (binary) {
		return int64_t(size);
	}
	int64_t continuation = 0;
	for (idx_t i = 0; i < size; i++) {
		continuation += (static_cast<unsigned char>(data[i]) & 0xC0) == 0x80;
	}
	return int64_t(size) - continuation;
}

//! lpad / rpad into `out` (cleared first) without per-character allocations
void SparkPad(string &out, string_t s_in, int64_t length, string_t pad_in, bool left, bool binary) {
	out.clear();
	if (length <= 0) {
		return;
	}
	const char *s = s_in.GetData();
	const idx_t n = s_in.GetSize();
	const char *pad = pad_in.GetData();
	const idx_t pn = pad_in.GetSize();
	int64_t units = UnitCount(s, n, binary);
	if (units >= length) {
		idx_t end = binary ? idx_t(length) : CodePointOffset(s, n, length);
		out.append(s, end);
		return;
	}
	int64_t pad_units = UnitCount(pad, pn, binary);
	if (pad_units == 0) {
		out.append(s, n);
		return;
	}
	int64_t need = length - units;
	// Spark builds the result in one byte[]: past the JVM's largest array (Integer.MAX_VALUE - 2 elements) it fails
	// deterministically with OutOfMemoryError "Requested array size exceeds VM limit" (live 3.5.10, string and binary,
	// lpad and rpad), before writing anything; the dialect raises the same instead of building gigabytes first
	hugeint_t bytes = hugeint_t(int64_t(n)) + hugeint_t(need / pad_units) * hugeint_t(int64_t(pn)) +
	                  hugeint_t(need % pad_units == 0 ? 0 : int64_t(pn));
	if (bytes > hugeint_t(int64_t(NumericLimits<int32_t>::Maximum()) - 2)) {
		throw InvalidInputException("java.lang.OutOfMemoryError: Requested array size exceeds VM limit");
	}
	if (!left) {
		out.append(s, n);
	}
	for (int64_t whole = need / pad_units; whole > 0; whole--) {
		out.append(pad, pn);
	}
	int64_t rest = need % pad_units;
	if (rest > 0) {
		out.append(pad, binary ? idx_t(rest) : CodePointOffset(pad, pn, rest));
	}
	if (left) {
		out.append(s, n);
	}
}

//! UTF8String.substringSQL (ByteArray.subStringSQL for BINARY) without copying characters: the result is a byte range
//! of the input. Spark's position and length are INT: the callers pass INT values (the omitted length is
//! Integer.MAX_VALUE), so a negative start does not reach as far as with a BIGINT length.
template <bool BINARY>
void SubstrKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, int64_t, int64_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t s, int64_t pos, int64_t len) {
		    auto data = s.GetData();
		    auto size = s.GetSize();
		    constexpr int64_t SAFE = int64_t(1) << 62;
		    if (pos >= 1 && pos <= SAFE && len >= 0 && len <= SAFE) {
			    // common case: positive start, bounded length. Only the prefix up to the end position is scanned,
			    // and no 128-bit arithmetic is needed (the clamping to the string is done by the offset search)
			    int64_t start = pos - 1;
			    idx_t from, to;
			    if (BINARY) {
				    from = idx_t(MinValue<int64_t>(start, int64_t(size)));
				    to = idx_t(MinValue<int64_t>(start + len, int64_t(size)));
			    } else {
				    from = CodePointOffset(data, size, start);
				    to = from + CodePointOffset(data + from, size - from, len);
			    }
			    return StringVector::AddStringOrBlob(result, string_t(data + from, UnsafeNumericCast<uint32_t>(to - from)));
		    }
		    if (BINARY) {
			    // ByteArray.subStringSQL (Java int arithmetic: bytes.length - start can wrap for a very negative start)
			    int64_t n = int64_t(size);
			    if (pos > n) {
				    return StringVector::AddStringOrBlob(result, string_t(data, 0));
			    }
			    int64_t start = pos > 0 ? pos - 1 : (pos < 0 ? n + pos : 0);
			    int64_t rest = int64_t(int32_t(uint32_t(uint64_t(n) - uint64_t(start))));
			    int64_t end = rest < len ? n : start + len;
			    start = MaxValue<int64_t>(start, 0);
			    if (start >= end) {
				    return StringVector::AddStringOrBlob(result, string_t(data, 0));
			    }
			    return StringVector::AddStringOrBlob(result, string_t(data + start, UnsafeNumericCast<uint32_t>(end - start)));
		    }
		    bool bytes = false;
		    int64_t n = int64_t(size);
		    {
			    // code points; ASCII strings (the common case) have one byte per code point
			    int64_t continuation = 0;
			    for (idx_t i = 0; i < size; i++) {
				    continuation += (static_cast<unsigned char>(data[i]) & 0xC0) == 0x80;
			    }
			    n = int64_t(size) - continuation;
			    bytes = continuation == 0;
		    }
		    // 128-bit arithmetic: positions and lengths can be anywhere in the BIGINT range
		    hugeint_t hstart = pos > 0 ? hugeint_t(pos) - hugeint_t(1) : (pos < 0 ? hugeint_t(n) + hugeint_t(pos) : hugeint_t(0));
		    hugeint_t hend = hstart + hugeint_t(len);
		    int64_t start = hstart < hugeint_t(0) ? 0 : (hstart > hugeint_t(n) ? n : Hugeint::Cast<int64_t>(hstart));
		    int64_t end = hend < hugeint_t(0) ? 0 : (hend > hugeint_t(n) ? n : Hugeint::Cast<int64_t>(hend));
		    if (end <= start) {
			    return StringVector::AddStringOrBlob(result, string_t(data, 0));
		    }
		    idx_t from = bytes ? idx_t(start) : CodePointOffset(data, size, start);
		    idx_t to = bytes ? idx_t(end) : CodePointOffset(data, size, end);
		    return StringVector::AddStringOrBlob(result, string_t(data + from, UnsafeNumericCast<uint32_t>(to - from)));
	    });
}

template <bool BINARY, bool LEFT>
void PadKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<string_t, int64_t, string_t, string_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [&](string_t s, int64_t len, string_t pad) {
		    static thread_local string out;
		    SparkPad(out, s, len, pad, LEFT, BINARY);
		    return StringVector::AddStringOrBlob(result, out);
	    });
}

} // namespace

//! char(n): '' for a negative n, else the character with code point n % 256. A function, not a macro body that
//! repeats n: nested char(char(...)) calls would be copied into every use.
void CharKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, string_t>(args.data[0], result, args.size(), [&](int64_t n) {
		if (n < 0) {
			return string_t("");
		}
		auto code = static_cast<unsigned char>(n % 256);
		char out[2];
		if (code < 0x80) {
			out[0] = static_cast<char>(code);
			return StringVector::AddString(result, out, 1);
		}
		out[0] = static_cast<char>(0xC0 | (code >> 6));
		out[1] = static_cast<char>(0x80 | (code & 0x3F));
		return StringVector::AddString(result, out, 2);
	});
}

//! int_wrap(x): x as a Java int (two's complement wrap-around), for Spark's int arithmetic on positions
void IntWrapKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, int32_t>(args.data[0], result, args.size(),
	                                         [](int64_t x) { return int32_t(uint32_t(uint64_t(x))); });
}

//! int_wrap's statistics: the input's bounds when they fit an int (no wrap happens), else none (a wrap is not monotone),
//! so a filter on datediff keeps the pruning the plain cast had
static unique_ptr<BaseStatistics> IntWrapStatistics(ClientContext &, FunctionStatisticsInput &input) {
	auto &child = input.child_stats[0];
	// (Unknown, never Empty, where the result is not bounded: an Empty range (min > max) let compressed materialization
	// narrow a UNION column to TINYINT and wrap datediff(DATE '2024-02-29', last_day(dt)); conf-fuzz seed 109178)
	auto result = NumericStats::CreateUnknown(LogicalType::INTEGER);
	result.CopyValidity(child);
	if (!NumericStats::HasMinMax(child)) {
		return result.ToUnique();
	}
	auto lo = NumericStats::GetMin<int64_t>(child);
	auto hi = NumericStats::GetMax<int64_t>(child);
	if (lo < NumericLimits<int32_t>::Minimum() || hi > NumericLimits<int32_t>::Maximum()) {
		return result.ToUnique();
	}
	NumericStats::SetMin(result, Value::INTEGER(int32_t(lo)));
	NumericStats::SetMax(result, Value::INTEGER(int32_t(hi)));
	return result.ToUnique();
}

//! repeat(s, n) / space(n): UTF8String.repeat builds the result in one byte[] of Math.multiplyExact(bytes, n) bytes, so
//! past Integer.MAX_VALUE it is ArithmeticException "integer overflow", and past the JVM's largest array
//! (Integer.MAX_VALUE - 2) OutOfMemoryError "Requested array size exceeds VM limit" (live 3.5.10, JDK 17: repeat('a',
//! 2147483645) works, 2147483646 does not; repeat('ab', 1073741824) overflows). The dialect raises the same before
//! building gigabytes. A count of 0 or less, or an empty string, is the empty string
void RepeatKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<string_t, int64_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t s, int64_t n) {
		    auto size = int64_t(s.GetSize());
		    if (n <= 0 || size == 0) {
			    return StringVector::AddString(result, "");
		    }
		    hugeint_t bytes = hugeint_t(size) * hugeint_t(n);
		    if (bytes > hugeint_t(int64_t(NumericLimits<int32_t>::Maximum()))) {
			    throw InvalidInputException("integer overflow");
		    }
		    if (bytes > hugeint_t(int64_t(NumericLimits<int32_t>::Maximum()) - 2)) {
			    throw InvalidInputException("java.lang.OutOfMemoryError: Requested array size exceeds VM limit");
		    }
		    auto total = idx_t(size * n);
		    auto target = StringVector::EmptyString(result, total);
		    auto data = target.GetDataWriteable();
		    for (int64_t i = 0; i < n; i++) {
			    memcpy(data + i * size, s.GetData(), idx_t(size));
		    }
		    target.Finalize();
		    return target;
	    });
}

//! lpad / rpad can raise (Spark's array size limit)
static ScalarFunction FalliblePad(ScalarFunction function) {
	function.SetFallible();
	return function;
}

void RegisterSparkStringKernels(ExtensionLoader &loader) {
	auto big = LogicalType::BIGINT;
	ScalarFunction int_wrap(Identifier("int_wrap"), {big}, LogicalType::INTEGER, IntWrapKernel);
	int_wrap.SetStatisticsCallback(IntWrapStatistics);
	loader.RegisterFunction(int_wrap);
	loader.RegisterFunction(ScalarFunction(Identifier("char_impl"), {LogicalType::BIGINT}, LogicalType::VARCHAR, CharKernel));
	ScalarFunctionSet substr(Identifier("substr_impl"));
	substr.AddFunction(ScalarFunction({LogicalType::VARCHAR, big, big}, LogicalType::VARCHAR, SubstrKernel<false>));
	substr.AddFunction(ScalarFunction({LogicalType::BLOB, big, big}, LogicalType::BLOB, SubstrKernel<true>));
	loader.RegisterFunction(substr);
	ScalarFunctionSet lpad(Identifier("lpad_impl"));
	lpad.AddFunction(FalliblePad(ScalarFunction({LogicalType::VARCHAR, big, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                PadKernel<false, true>)));
	lpad.AddFunction(FalliblePad(
	    ScalarFunction({LogicalType::BLOB, big, LogicalType::BLOB}, LogicalType::BLOB, PadKernel<true, true>)));
	// a string with a binary: Spark's StringLPad / StringRPad read the binary as a (UTF-8) string
	lpad.AddFunction(FalliblePad(ScalarFunction({LogicalType::VARCHAR, big, LogicalType::BLOB}, LogicalType::VARCHAR,
	                                PadKernel<false, true>)));
	lpad.AddFunction(FalliblePad(ScalarFunction({LogicalType::BLOB, big, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                PadKernel<false, true>)));
	loader.RegisterFunction(lpad);
	ScalarFunctionSet rpad(Identifier("rpad_impl"));
	rpad.AddFunction(FalliblePad(ScalarFunction({LogicalType::VARCHAR, big, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                PadKernel<false, false>)));
	rpad.AddFunction(FalliblePad(
	    ScalarFunction({LogicalType::BLOB, big, LogicalType::BLOB}, LogicalType::BLOB, PadKernel<true, false>)));
	// a string with a binary: Spark's StringLPad / StringRPad read the binary as a (UTF-8) string
	rpad.AddFunction(FalliblePad(ScalarFunction({LogicalType::VARCHAR, big, LogicalType::BLOB}, LogicalType::VARCHAR,
	                                PadKernel<false, false>)));
	rpad.AddFunction(FalliblePad(ScalarFunction({LogicalType::BLOB, big, LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                PadKernel<false, false>)));
	loader.RegisterFunction(rpad);
	ScalarFunctionSet repeat(Identifier("repeat_checked"));
	repeat.AddFunction(FalliblePad(ScalarFunction({LogicalType::VARCHAR, big}, LogicalType::VARCHAR, RepeatKernel)));
	repeat.AddFunction(FalliblePad(ScalarFunction({LogicalType::BLOB, big}, LogicalType::BLOB, RepeatKernel)));
	loader.RegisterFunction(repeat);
}

//! Spark rejects LIKE patterns where the escape character precedes anything but _, % or itself
//! (StringUtils.escapeLikeRegex). args: the pattern and, for `LIKE p ESCAPE e`, the escape character (default '\\').
//! The pattern is walked by code point; an escape string that is not one character is left to like_escape.
void CheckLikePatternKernel(DataChunk &args, ExpressionState &, Vector &result) {
	// with an ESCAPE character (two arguments), the pattern is also rewritten to escape with a backslash: DuckDB's
	// like_escape takes a one-byte escape only (ESCAPE 'é'); its escaped characters are written \x, a backslash that is
	// no escape \\ (the caller passes '\' as like_escape's escape)
	bool rewrite = args.ColumnCount() == 2;
	string rewritten;
	auto check = [&](string_t p, int32_t escape) {
		auto pattern = p.GetString();
		rewritten.clear();
		auto data = reinterpret_cast<const utf8proc_uint8_t *>(pattern.data());
		auto size = utf8proc_ssize_t(pattern.size());
		utf8proc_ssize_t i = 0;
		while (i < size) {
			utf8proc_int32_t cp;
			auto n = utf8proc_iterate(data + i, size - i, &cp);
			if (n <= 0) {
				break;
			}
			if (cp != escape) {
				if (rewrite) {
					if (cp == '\\') {
						rewritten += "\\\\";
					} else {
						rewritten.append(pattern, size_t(i), size_t(n));
					}
				}
				i += n;
				continue;
			}
			i += n;
			if (i >= size) {
				throw InvalidInputException("[INVALID_FORMAT.ESC_AT_THE_END] The format is invalid: '%s'. The escape "
				                            "character is not allowed to end with.",
				                            pattern);
			}
			utf8proc_int32_t next;
			auto m = utf8proc_iterate(data + i, size - i, &next);
			if (m <= 0) {
				break;
			}
			if (next != '_' && next != '%' && next != escape) {
				throw InvalidInputException("[INVALID_FORMAT.ESC_IN_THE_MIDDLE] The format is invalid: '%s'. The escape "
				                            "character is not allowed to precede '%s'.",
				                            pattern, pattern.substr(size_t(i), size_t(m)));
			}
			if (rewrite) {
				rewritten += "\\";
				rewritten.append(pattern, size_t(i), size_t(m));
			}
			i += m;
		}
		return StringVector::AddString(result, rewrite ? rewritten : pattern);
	};
	if (args.ColumnCount() == 1) {
		UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(),
		                                           [&](string_t p) { return check(p, '\\'); });
		return;
	}
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t p, string_t e) {
		    auto data = reinterpret_cast<const utf8proc_uint8_t *>(e.GetData());
		    auto size = utf8proc_ssize_t(e.GetSize());
		    utf8proc_int32_t cp;
		    auto n = size > 0 ? utf8proc_iterate(data, size, &cp) : 0;
		    if (n <= 0 || n != size) {
			    return StringVector::AddString(result, p); // not one character: like_escape's own error
		    }
		    return check(p, cp);
	    });
}

//! url_decode(s): java.net.URLDecoder.decode(s, "UTF-8"). '+' is a space; a run of %XX escapes is decoded as UTF-8 bytes,
//! a malformed sequence becoming U+FFFD (one per maximal subpart, like the JDK's decoder); a '%' without two hex digits
//! after it (Integer.parseInt also takes "+X") is CANNOT_DECODE_URL
void UrlDecodeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		auto data = input.GetData();
		auto size = input.GetSize();
		auto hex = [](char c) -> int {
			if (c >= '0' && c <= '9') {
				return c - '0';
			}
			if (c >= 'a' && c <= 'f') {
				return c - 'a' + 10;
			}
			if (c >= 'A' && c <= 'F') {
				return c - 'A' + 10;
			}
			return -1;
		};
		auto fail = [&]() {
			throw InvalidInputException("[CANNOT_DECODE_URL] The provided URL cannot be decoded: %s. Please ensure that "
			                            "the URL is properly formatted and try again.",
			                            input.GetString());
		};
		string out;
		string bytes;
		auto flush = [&]() {
			// the bytes of a run of escapes as UTF-8, malformed input replaced (CodingErrorAction.REPLACE)
			idx_t i = 0;
			while (i < bytes.size()) {
				auto b0 = uint8_t(bytes[i]);
				idx_t need = 0;
				uint8_t lo = 0x80, hi = 0xBF;
				if (b0 < 0x80) {
					out.push_back(char(b0));
					i++;
					continue;
				} else if (b0 >= 0xC2 && b0 <= 0xDF) {
					need = 1;
				} else if (b0 >= 0xE0 && b0 <= 0xEF) {
					need = 2;
					lo = b0 == 0xE0 ? 0xA0 : 0x80;
					hi = b0 == 0xED ? 0x9F : 0xBF;
				} else if (b0 >= 0xF0 && b0 <= 0xF4) {
					need = 3;
					lo = b0 == 0xF0 ? 0x90 : 0x80;
					hi = b0 == 0xF4 ? 0x8F : 0xBF;
				} else {
					out += "\xEF\xBF\xBD";
					i++;
					continue;
				}
				idx_t j = 1;
				for (; j <= need && i + j < bytes.size(); j++) {
					auto c = uint8_t(bytes[i + j]);
					if (c < (j == 1 ? lo : 0x80) || c > (j == 1 ? hi : 0xBF)) {
						break;
					}
				}
				if (j == need + 1) {
					out.append(bytes, i, need + 1);
				} else {
					out += "\xEF\xBF\xBD";
				}
				i += j;
			}
			bytes.clear();
		};
		for (idx_t i = 0; i < size; i++) {
			char c = data[i];
			if (c != '%') {
				flush();
				out.push_back(c == '+' ? ' ' : c);
				continue;
			}
			if (i + 2 >= size) {
				fail();
			}
			int high = data[i + 1] == '+' ? 0 : hex(data[i + 1]);
			int low = hex(data[i + 2]);
			if (high < 0 || low < 0) {
				fail();
			}
			bytes.push_back(char(high * 16 + low));
			i += 2;
		}
		flush();
		return StringVector::AddString(result, out);
	});
}

//! to_binary(s, 'base64'): Spark's UnBase64.isValidBase64 (RFC 4648: groups of 4 symbols, a last group of 2 to 4,
//! padding only to complete a group of 4 and only at the end, whitespace skipped before the padding), else
//! CONVERSION_INVALID_INPUT; the symbols padded to a whole group, for from_base64
void CheckBase64Kernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		auto text = input.GetString();
		string out;
		idx_t position = 0, padding = 0;
		bool valid = true;
		for (auto c : text) {
			if (StringUtil::CharacterIsAlphaNumeric(c) || c == '+' || c == '/') {
				valid = valid && padding == 0; // the padding ends the string
				position++;
				out += c;
			} else if (c == '=') {
				padding++;
				valid = valid && padding <= 2 && position % 4 >= 2;
			} else if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' ||
			           (c >= 0x1C && c <= 0x1F)) {
				valid = valid && padding == 0;
			} else {
				valid = false;
			}
		}
		valid = valid && (padding > 0 ? (position + padding) % 4 == 0 : position % 4 != 1);
		if (!valid) {
			throw InvalidInputException("[CONVERSION_INVALID_INPUT] The value '%s' ('BASE64') cannot be converted to "
			                            "\"BINARY\" because it is malformed. Correct the value as per the syntax, or "
			                            "change its format. Use `try_to_binary` to tolerate malformed input and return "
			                            "NULL instead.",
			                            text);
		}
		while (out.size() % 4 != 0) {
			out += '=';
		}
		return StringVector::AddString(result, out);
	});
}

//! to_binary(s[, 'hex']): Spark's Hex.unhex with failOnError: a character that is not a hex digit is
//! CONVERSION_INVALID_INPUT (unhex alone returns NULL); the string unchanged, for unhex
void CheckHexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		auto data = input.GetData();
		for (idx_t i = 0; i < input.GetSize(); i++) {
			if (!StringUtil::CharacterIsHex(data[i])) {
				throw InvalidInputException("[CONVERSION_INVALID_INPUT] The value '%s' ('HEX') cannot be converted to "
				                            "\"BINARY\" because it is malformed. Correct the value as per the syntax, or "
				                            "change its format. Use `try_to_binary` to tolerate malformed input and "
				                            "return NULL instead.",
				                            input.GetString());
			}
		}
		return StringVector::AddString(result, input);
	});
}

uint32_t Murmur3Bytes(const string &bytes, uint32_t seed) {
	return Murmur3::HashBytes(bytes, seed);
}

//! The Java hashCode of a Spark value as the generic Hasher of OpenHashSet sees it (Mode's buffer keys are AnyRef):
//! an int-backed value as it is, a long-backed one folded (v ^ v >>> 32), a double its bits folded, a float its bits,
//! a string UTF8String.hashCode (Murmur3_x86_32 seed 42), a boolean 1231 / 1237; false for other types
static bool JavaHashCode(const Value &value, int32_t &out) {
	auto fold = [](int64_t v) {
		return int32_t(uint32_t(uint64_t(v) ^ (uint64_t(v) >> 32)));
	};
	switch (value.type().id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
		out = value.GetValue<int32_t>();
		return true;
	case LogicalTypeId::DATE:
		out = value.GetValue<date_t>().days;
		return true;
	case LogicalTypeId::BIGINT:
		out = fold(value.GetValue<int64_t>());
		return true;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		out = fold(value.GetValue<timestamp_t>().value);
		return true;
	case LogicalTypeId::DOUBLE: {
		auto d = value.GetValue<double>();
		int64_t bits;
		if (std::isnan(d)) {
			bits = 0x7ff8000000000000LL; // doubleToLongBits canonical NaN
		} else {
			memcpy(&bits, &d, sizeof(bits));
		}
		out = fold(bits);
		return true;
	}
	case LogicalTypeId::FLOAT: {
		auto f = value.GetValue<float>();
		int32_t bits;
		if (std::isnan(f)) {
			bits = 0x7fc00000;
		} else {
			memcpy(&bits, &f, sizeof(bits));
		}
		out = bits;
		return true;
	}
	case LogicalTypeId::BOOLEAN:
		out = value.GetValue<bool>() ? 1231 : 1237;
		return true;
	case LogicalTypeId::VARCHAR:
		out = int32_t(Murmur3::HashBytes(StringValue::Get(value), 42));
		return true;
	default:
		return false;
	}
}

//! The Java hashCode format_string's %h prints (Formatter: Integer.toHexString(arg.hashCode())), or false
bool SparkJavaHashCodeOf(const Value &value, int32_t &out) {
	return JavaHashCode(value, out);
}

//! mode_pick(histogram(x)): Spark's Mode (buffer.maxBy(_._2)): the most frequent value; of tied values the first in the
//! slot order of its OpenHashMap (capacity 64, doubled while the keys exceed 0.7 of it; slot =
//! murmur3_32(hashCode) & (capacity - 1)). Keys that share a slot (probing) depend on Spark's partition layout and
//! are taken in the map's order.
void ModePickKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &input = args.data[0];
	for (idx_t row = 0; row < args.size(); row++) {
		auto map = input.GetValue(row);
		if (map.IsNull() || MapValue::GetChildren(map).empty()) {
			result.SetValue(row, Value(result.GetType()));
			continue;
		}
		auto &entries = MapValue::GetChildren(map);
		uint64_t best_count = 0;
		for (auto &entry : entries) {
			best_count = MaxValue(best_count, StructValue::GetChildren(entry)[1].GetValue<uint64_t>());
		}
		idx_t capacity = 64;
		while (double(entries.size()) > 0.7 * double(capacity)) {
			capacity *= 2;
		}
		Value best;
		bool found = false;
		uint32_t best_slot = 0;
		for (auto &entry : entries) {
			auto &kv = StructValue::GetChildren(entry);
			if (kv[1].GetValue<uint64_t>() != best_count) {
				continue;
			}
			int32_t hash;
			uint32_t slot = 0;
			if (JavaHashCode(kv[0], hash)) {
				slot = Murmur3::HashInt(hash, 0) & uint32_t(capacity - 1);
			}
			if (!found || slot < best_slot) {
				best = kv[0];
				best_slot = slot;
				found = true;
			}
		}
		result.SetValue(row, best.DefaultCastAs(result.GetType()));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

static unique_ptr<FunctionData> ModePickBind(BindScalarFunctionInput &input) {
	auto &type = input.GetArguments()[0]->GetReturnType();
	if (type.id() != LogicalTypeId::MAP) {
		throw BinderException("mode_pick: the argument is not a histogram");
	}
	input.GetBoundFunction().SetReturnType(MapType::KeyType(type));
	return nullptr;
}

bool ContainsMapType(const LogicalType &type) {
	if (type.id() == LogicalTypeId::MAP) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return ContainsMapType(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return ContainsMapType(ArrayType::GetChildType(type));
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (ContainsMapType(child.second)) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

//! Spark's HashExpression rejects a map argument (DATATYPE_MISMATCH.HASH_MAP_TYPE) unless
//! spark.sql.legacy.allowHashOnMapType is true: in spark_strict (the lenient dialect hashes it)
template <bool XX>
unique_ptr<FunctionData> HashBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	// a STRING cast from a BINARY is hashed from its bytes: Spark hashes a string and a binary alike
	// (hashUnsafeBytes), and its string keeps bytes that are not UTF-8 (DuckDB's cast replaced them with U+FFFD)
	for (auto &argument : input.GetArguments()) {
		if (auto bytes = SparkBinaryOfCastString(context, argument)) {
			argument = std::move(bytes);
		}
	}
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	if (!dialect.has_value() || *dialect != "spark_strict" ||
	    SparkConfBool(context, "spark.sql.legacy.allowHashOnMapType")) {
		return nullptr;
	}
	for (auto &argument : input.GetArguments()) {
		if (ContainsMapType(argument->GetReturnType())) {
			throw BinderException("[DATATYPE_MISMATCH.HASH_MAP_TYPE] Cannot resolve \"%s(...)\" due to data type "
			                      "mismatch: Input to the function `%s` cannot contain elements of the \"MAP\" type. In "
			                      "Spark, same maps may have different hashcode, thus hash expressions are prohibited on "
			                      "\"MAP\" elements. To restore previous behavior set "
			                      "\"spark.sql.legacy.allowHashOnMapType\" to \"true\".",
			                      XX ? "xxhash64" : "hash", XX ? "xxhash64" : "hash");
		}
	}
	return nullptr;
}

void RegisterSparkHashes(ExtensionLoader &loader) {
	loader.RegisterFunction(
	    ScalarFunction(Identifier("mode_pick"), {LogicalType::ANY}, LogicalType::ANY, ModePickKernel, ModePickBind));
	ScalarFunction hash(Identifier("hash"), {}, LogicalType::INTEGER, SparkHashKernel<Murmur3, uint32_t, int32_t>,
	                    HashBind<false>, nullptr, nullptr, LogicalType::ANY);
	hash.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(hash);
	ScalarFunction xxhash(Identifier("xxhash64"), {}, LogicalType::BIGINT, SparkHashKernel<XXH64, uint64_t, int64_t>,
	                      HashBind<true>, nullptr, nullptr, LogicalType::ANY);
	xxhash.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(xxhash);
	AddSparkOverride("hash");
	AddSparkOverride("xxhash64");
}

} // namespace duckdb

namespace duckdb {

//! Spark's XxHash64Function.hash(value, type, 42) of each row (as HyperLogLogPlusPlus hashes its input): valid[i] is
//! false (and hashes[i] 0) for a NULL row. Flat types are hashed from their storage; nested types, intervals and the rest through Value.
template <class SINK>
void ForEachXxHash64(Vector &input, idx_t count, SINK &&sink) {
	UnifiedVectorFormat format;
	input.ToUnifiedFormat(count, format);
	auto &type = input.GetType();
	auto each = [&](auto &&hash) {
		if (format.validity.AllValid() && !format.sel->IsSet()) {
			for (idx_t i = 0; i < count; i++) {
				sink(i, hash(i));
			}
			return;
		}
		for (idx_t i = 0; i < count; i++) {
			auto idx = format.sel->get_index(i);
			if (format.validity.RowIsValid(idx)) {
				sink(i, hash(idx));
			}
		}
	};
	auto data = format.data;
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		each([&](idx_t idx) { return XXH64::HashInt(reinterpret_cast<const bool *>(data)[idx] ? 1 : 0, 42); });
		return;
	case LogicalTypeId::TINYINT:
		each([&](idx_t idx) { return XXH64::HashInt(reinterpret_cast<const int8_t *>(data)[idx], 42); });
		return;
	case LogicalTypeId::SMALLINT:
		each([&](idx_t idx) { return XXH64::HashInt(reinterpret_cast<const int16_t *>(data)[idx], 42); });
		return;
	case LogicalTypeId::INTEGER:
		each([&](idx_t idx) { return XXH64::HashInt(reinterpret_cast<const int32_t *>(data)[idx], 42); });
		return;
	case LogicalTypeId::DATE:
		each([&](idx_t idx) { return XXH64::HashInt(reinterpret_cast<const date_t *>(data)[idx].days, 42); });
		return;
	case LogicalTypeId::BIGINT:
		each([&](idx_t idx) { return XXH64::HashLong(reinterpret_cast<const int64_t *>(data)[idx], 42); });
		return;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		each([&](idx_t idx) { return XXH64::HashLong(reinterpret_cast<const timestamp_t *>(data)[idx].value, 42); });
		return;
	case LogicalTypeId::FLOAT:
		// NormalizeFloatingNumbers: -0.0 is 0.0, every NaN the canonical NaN
		each([&](idx_t idx) {
			float f = reinterpret_cast<const float *>(data)[idx];
			int32_t bits = 0x7fc00000;
			if (!std::isnan(f)) {
				f = f == 0 ? 0.0f : f;
				memcpy(&bits, &f, sizeof(bits));
			}
			return XXH64::HashInt(bits, 42);
		});
		return;
	case LogicalTypeId::DOUBLE:
		each([&](idx_t idx) {
			double d = reinterpret_cast<const double *>(data)[idx];
			int64_t bits = 0x7ff8000000000000LL;
			if (!std::isnan(d)) {
				d = d == 0 ? 0.0 : d;
				memcpy(&bits, &d, sizeof(bits));
			}
			return XXH64::HashLong(bits, 42);
		});
		return;
	case LogicalTypeId::DECIMAL:
		switch (type.InternalType()) {
		case PhysicalType::INT16:
			each([&](idx_t idx) { return XXH64::HashLong(reinterpret_cast<const int16_t *>(data)[idx], 42); });
			return;
		case PhysicalType::INT32:
			each([&](idx_t idx) { return XXH64::HashLong(reinterpret_cast<const int32_t *>(data)[idx], 42); });
			return;
		case PhysicalType::INT64:
			each([&](idx_t idx) { return XXH64::HashLong(reinterpret_cast<const int64_t *>(data)[idx], 42); });
			return;
		default:
			each([&](idx_t idx) {
				return XXH64::HashBytes(BigIntegerBytes(reinterpret_cast<const hugeint_t *>(data)[idx]), 42);
			});
			return;
		}
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		each([&](idx_t idx) {
			auto &value = reinterpret_cast<const string_t *>(data)[idx];
			return XXH64::HashBytes(const_data_ptr_cast(value.GetData()), value.GetSize(), 42);
		});
		return;
	default:
		for (idx_t i = 0; i < count; i++) {
			auto value = input.GetValue(i);
			if (!value.IsNull()) {
				sink(i, HashValue<XXH64, uint64_t>(value, 42));
			}
		}
		return;
	}
}


void SparkXxHash64Rows(Vector &input, idx_t count, uint64_t *hashes, bool *valid) {
	memset(valid, 0, count * sizeof(bool));
	ForEachXxHash64(input, count, [&](idx_t i, uint64_t hash) {
		hashes[i] = hash;
		valid[i] = true;
	});
}

//! HyperLogLogPlusPlusHelper.update of every non-NULL row into one state's registers (one byte each)
void SparkHllAddRows(Vector &input, idx_t count, uint8_t *registers, int p) {
	auto shift = 64 - p;
	auto padding = uint64_t(1) << (p - 1);
	ForEachXxHash64(input, count, [&](idx_t, uint64_t hash) {
		auto idx = hash >> shift;
		auto pw = uint8_t(CountZeros<uint64_t>::Leading((hash << p) | padding) + 1);
		registers[idx] = MaxValue(registers[idx], pw);
	});
}
} // namespace duckdb

namespace duckdb {

//! Java 17's String.toUpperCase (en_US: full SpecialCasing), as java.util.Formatter's %S applies it
string SparkJavaUpperCase(const string &s) {
	string out;
	out.reserve(s.size());
	SparkUpperInto(s.data(), s.size(), out);
	return out;
}

string SparkDecodeText(const string &bytes, const string &charset) {
	return DecodeCharset(bytes, ParseCharset(charset, "encoding"));
}

string SparkEncodeText(const string &text, const string &charset, bool start) {
	auto encoded = EncodeCharset(text, ParseCharset(charset, "encoding"));
	if (!start && ParseCharset(charset, "encoding") == Charset::UTF16) {
		encoded = encoded.substr(2);
	}
	return encoded;
}

} // namespace duckdb
