//===----------------------------------------------------------------------===//
// Spark datetime patterns (java.time.format.DateTimeFormatter style, as used by
// date_format, from_unixtime, to_timestamp(str, fmt), unix_timestamp(str, fmt), ...)
// and other datetime functions that need more than SQL.
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"

#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <cmath>
#include <unordered_set>

namespace duckdb {

//! Set while to_json writes under spark.sql.legacy.timeParserPolicy=LEGACY: SimpleDateFormat's year of era (no sign, 1
//! for 1 BC) for a y / u field of 4 or more letters, where the java.time formatter prints +10000
thread_local bool spark_legacy_year_of_era = false;

namespace {

const char *MONTH_NAMES[] = {"January", "February", "March",     "April",   "May",      "June",
                             "July",    "August",   "September", "October", "November", "December"};
const char *DAY_NAMES[] = {"Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"};

struct ZoneNameRow {
	const char *id;
	int32_t standard_offset;
	const char *short_standard, *short_daylight, *long_standard, *long_daylight;
};
struct ZoneNameParse {
	const char *name;
	const char *id;
	int styles;
};
struct ZoneNameOffset {
	const char *name;
	int32_t offset;
};
#include "spark_zone_names.inc"

const idx_t ZONE_ROW_COUNT = sizeof(ZONE_NAME_ROWS) / sizeof(ZONE_NAME_ROWS[0]);
const idx_t ZONE_PARSE_COUNT = sizeof(ZONE_NAME_PARSE) / sizeof(ZONE_NAME_PARSE[0]);
const idx_t ZONE_LEGACY_COUNT = sizeof(ZONE_NAME_LEGACY) / sizeof(ZONE_NAME_LEGACY[0]);

const ZoneNameRow *FindZoneRow(const string &id) {
	for (idx_t i = 0; i < ZONE_ROW_COUNT; i++) {
		if (id == ZONE_NAME_ROWS[i].id) {
			return &ZONE_NAME_ROWS[i];
		}
	}
	return nullptr;
}

//! The length of `name` when the text at `pos` starts with it ignoring case, else 0
idx_t PrefixLengthCI(const string &input, idx_t pos, const char *name) {
	idx_t length = 0;
	while (name[length]) {
		if (pos + length >= input.size() ||
		    StringUtil::CharacterToLower(input[pos + length]) != StringUtil::CharacterToLower(name[length])) {
			return 0;
		}
		length++;
	}
	return length;
}

//! What the zone letters of a pattern read from a string: a fixed offset, and/or a region (the region wins)
struct ParsedZone {
	bool has_offset = false;
	int32_t offset_seconds = 0;
	string region;
};

//! A zone for DuckDB's timezone(): the region, or `GMT+hh:mm[:ss]` for an offset; empty for no zone in the text
string ZoneText(const ParsedZone &zone) {
	if (!zone.region.empty()) {
		return zone.region;
	}
	if (!zone.has_offset) {
		return string();
	}
	int32_t magnitude = zone.offset_seconds < 0 ? -zone.offset_seconds : zone.offset_seconds;
	char buffer[32];
	snprintf(buffer, sizeof(buffer), "GMT%c%02d:%02d", zone.offset_seconds < 0 ? '-' : '+', magnitude / 3600,
	         magnitude / 60 % 60);
	string text = buffer;
	if (magnitude % 60) {
		snprintf(buffer, sizeof(buffer), ":%02d", magnitude % 60);
		text += buffer;
	}
	return text;
}

bool ReadTwoDigits(const string &in, idx_t &pos, int32_t &value) {
	if (pos + 2 > in.size() || !StringUtil::CharacterIsDigit(in[pos]) || !StringUtil::CharacterIsDigit(in[pos + 1])) {
		return false;
	}
	value = (in[pos] - '0') * 10 + (in[pos + 1] - '0');
	pos += 2;
	return true;
}

//! java.time's offset pattern (`+HHmm`, `+HH:MM:ss`, ...): minutes / seconds 0 = absent, 1 = optional, 2 = required.
//! `no_offset` is the text read as a zero offset ("Z" for X, "+00:00" for x)
struct OffsetPattern {
	bool colon;
	int minutes;
	int seconds;
	const char *no_offset;
};

constexpr int32_t MAX_OFFSET_SECONDS = 18 * 3600;

bool ParseOffsetPattern(const string &in, idx_t &pos, const OffsetPattern &p, int32_t &offset) {
	idx_t no_offset_length = PrefixLengthCI(in, pos, p.no_offset);
	if (no_offset_length > 0) {
		pos += no_offset_length;
		offset = 0;
		return true;
	}
	if (pos >= in.size() || (in[pos] != '+' && in[pos] != '-')) {
		return false;
	}
	bool negative = in[pos] == '-';
	idx_t cursor = pos + 1;
	int32_t hours = 0, minutes = 0, seconds = 0;
	if (!ReadTwoDigits(in, cursor, hours)) {
		return false;
	}
	// 1 = read, 0 = absent (fine when optional), -1 = absent but required
	auto read_part = [&](int mode, int32_t &value) -> int {
		idx_t q = cursor;
		if (p.colon) {
			if (q >= in.size() || in[q] != ':') {
				return mode == 2 ? -1 : 0;
			}
			q++;
		}
		if (!ReadTwoDigits(in, q, value)) {
			return mode == 2 ? -1 : 0;
		}
		cursor = q;
		return 1;
	};
	int minutes_read = p.minutes ? read_part(p.minutes, minutes) : 0;
	if (minutes_read < 0) {
		return false;
	}
	if (p.seconds && minutes_read > 0 && read_part(p.seconds, seconds) < 0) {
		return false;
	}
	if (minutes > 59 || seconds > 59) {
		return false;
	}
	int32_t total = hours * 3600 + minutes * 60 + seconds;
	if (total > MAX_OFFSET_SECONDS) {
		return false;
	}
	offset = negative ? -total : total;
	pos = cursor;
	return true;
}

//! java.time's localized offset (`O`, `OOOO`, `ZZZZ`): GMT, GMT+8, GMT+08:00, GMT+08:00:30; the full style needs hh:mm
bool ParseLocalizedOffset(const string &in, idx_t &pos, bool full, int32_t &offset) {
	if (PrefixLengthCI(in, pos, "GMT") == 0) {
		return false;
	}
	idx_t cursor = pos + 3;
	if (cursor >= in.size() || (in[cursor] != '+' && in[cursor] != '-')) {
		offset = 0;
		pos = cursor;
		return true;
	}
	bool negative = in[cursor] == '-';
	cursor++;
	int32_t hours = 0, minutes = 0, seconds = 0;
	if (full) {
		if (!ReadTwoDigits(in, cursor, hours)) {
			return false;
		}
	} else {
		if (cursor >= in.size() || !StringUtil::CharacterIsDigit(in[cursor])) {
			return false;
		}
		hours = in[cursor++] - '0';
		if (cursor < in.size() && StringUtil::CharacterIsDigit(in[cursor])) {
			hours = hours * 10 + (in[cursor++] - '0');
		}
	}
	if (cursor < in.size() && in[cursor] == ':') {
		cursor++;
		if (!ReadTwoDigits(in, cursor, minutes)) {
			return false;
		}
		if (cursor < in.size() && in[cursor] == ':') {
			idx_t q = cursor + 1;
			if (ReadTwoDigits(in, q, seconds)) {
				cursor = q;
			}
		}
	} else if (full) {
		return false;
	}
	int32_t total = hours * 3600 + minutes * 60 + seconds;
	if (minutes > 59 || seconds > 59 || total > MAX_OFFSET_SECONDS) {
		return false;
	}
	offset = negative ? -total : total;
	pos = cursor;
	return true;
}

//! java.time's ZoneIdPrinterParser (`VV`) and ZoneTextPrinterParser (`z`, with `text_style` 1 = short, 2 = full names):
//! +hh:mm[:ss], UT / UTC / GMT with an optional offset, a region id or a zone name, all ignoring case
bool ParseZoneId(const string &in, idx_t &pos, int text_style, ParsedZone &zone) {
	if (pos >= in.size()) {
		return false;
	}
	static const OffsetPattern ID_OFFSET = {true, 2, 1, "Z"};
	auto set_offset = [&](int32_t seconds) {
		if (zone.has_offset && zone.offset_seconds != seconds) {
			return false;
		}
		zone.has_offset = true;
		zone.offset_seconds = seconds;
		return true;
	};
	int32_t offset = 0;
	if (in[pos] == '+' || in[pos] == '-') {
		return ParseOffsetPattern(in, pos, ID_OFFSET, offset) && set_offset(offset);
	}
	idx_t prefix = PrefixLengthCI(in, pos, "UTC");
	prefix = prefix ? prefix : PrefixLengthCI(in, pos, "GMT");
	prefix = prefix ? prefix : PrefixLengthCI(in, pos, "UT");
	if (prefix) {
		idx_t cursor = pos + prefix;
		if (cursor < in.size() && (in[cursor] == '+' || in[cursor] == '-')) {
			if (!ParseOffsetPattern(in, cursor, ID_OFFSET, offset)) {
				return false;
			}
		}
		pos = cursor;
		return set_offset(offset);
	}
	idx_t best = 0;
	string best_id;
	for (idx_t i = 0; i < ZONE_ROW_COUNT; i++) {
		idx_t length = PrefixLengthCI(in, pos, ZONE_NAME_ROWS[i].id);
		if (length > best) {
			best = length;
			best_id = ZONE_NAME_ROWS[i].id;
		}
	}
	for (idx_t i = 0; text_style && i < ZONE_PARSE_COUNT; i++) {
		if (!(ZONE_NAME_PARSE[i].styles & text_style)) {
			continue;
		}
		idx_t length = PrefixLengthCI(in, pos, ZONE_NAME_PARSE[i].name);
		if (length >= best && length > 0) {
			best = length;
			best_id = ZONE_NAME_PARSE[i].id;
		}
	}
	if (best == 0) {
		if (in[pos] == 'Z' || in[pos] == 'z') {
			pos++;
			return set_offset(0);
		}
		return false;
	}
	pos += best;
	zone.region = best_id;
	return true;
}

//! SimpleDateFormat's `z` / `Z` (LEGACY): GMT[+h:mm], +hhmm, or a zone name read as the fixed offset of that name
bool ParseLegacyZone(const string &in, idx_t &pos, int32_t &offset) {
	if (pos >= in.size()) {
		return false;
	}
	auto numeric = [&](idx_t &cursor, bool colon) {
		bool negative = in[cursor] == '-';
		cursor++;
		int32_t hours = 0, minutes = 0;
		idx_t q = cursor;
		if (colon) {
			if (q >= in.size() || !StringUtil::CharacterIsDigit(in[q])) {
				return false;
			}
			hours = in[q++] - '0';
			if (q < in.size() && StringUtil::CharacterIsDigit(in[q])) {
				hours = hours * 10 + (in[q++] - '0');
			}
			if (q >= in.size() || in[q] != ':') {
				return false;
			}
			q++;
		} else if (!ReadTwoDigits(in, q, hours)) {
			return false;
		}
		if (!ReadTwoDigits(in, q, minutes) || hours > 23 || minutes > 59) {
			return false;
		}
		cursor = q;
		offset = (negative ? -1 : 1) * (hours * 3600 + minutes * 60);
		return true;
	};
	if (in[pos] == '+' || in[pos] == '-') {
		return numeric(pos, false);
	}
	if (PrefixLengthCI(in, pos, "GMT")) {
		idx_t cursor = pos + 3;
		if (cursor < in.size() && (in[cursor] == '+' || in[cursor] == '-')) {
			if (!numeric(cursor, true)) {
				return false;
			}
		} else {
			offset = 0;
		}
		pos = cursor;
		return true;
	}
	idx_t best = 0;
	for (idx_t i = 0; i < ZONE_LEGACY_COUNT; i++) {
		idx_t length = PrefixLengthCI(in, pos, ZONE_NAME_LEGACY[i].name);
		if (length > best) {
			best = length;
			offset = ZONE_NAME_LEGACY[i].offset;
		}
	}
	pos += best;
	return best > 0;
}

struct PatternToken {
	char letter; // 0 for literal text
	idx_t count;
	string literal;
};

vector<PatternToken> ParsePattern(const string &pattern) {
	vector<PatternToken> tokens;
	idx_t i = 0;
	while (i < pattern.size()) {
		char c = pattern[i];
		if (c == '\'') {
			// quoted literal; '' is a single quote
			if (i + 1 < pattern.size() && pattern[i + 1] == '\'') {
				tokens.push_back({0, 0, "'"});
				i += 2;
				continue;
			}
			string text;
			i++;
			while (i < pattern.size()) {
				if (pattern[i] == '\'') {
					if (i + 1 < pattern.size() && pattern[i + 1] == '\'') {
						text += '\'';
						i += 2;
						continue;
					}
					break;
				}
				text += pattern[i++];
			}
			i++;
			tokens.push_back({0, 0, text});
			continue;
		}
		if (StringUtil::CharacterIsAlpha(c)) {
			idx_t j = i;
			while (j < pattern.size() && pattern[j] == c) {
				j++;
			}
			tokens.push_back({c, j - i, ""});
			i = j;
			continue;
		}
		if (c == '[' || c == ']') {
			// optional section markers: formatting prints the section, parsing skips it when it does not match
			tokens.push_back({c, 1, ""});
			i++;
			continue;
		}
		tokens.push_back({0, 0, string(1, c)});
		i++;
	}
	return tokens;
}

//! The IllegalArgumentException Spark's new (java.time) formatter raises for a pattern, or "" when it accepts it:
//! DateTimeFormatterHelper.convertIncompatiblePattern, then DateTimeFormatterBuilder.appendPattern
string NewPatternError(const string &pattern, bool parsing) {
	// convertIncompatiblePattern looks at the unquoted parts
	vector<string> parts;
	string part;
	bool quoted = false;
	for (auto c : pattern + " ") {
		if (c == '\'') {
			if (!quoted) {
				parts.push_back(part);
			}
			part.clear();
			quoted = !quoted;
			continue;
		}
		if (!quoted) {
			part += c;
		}
	}
	parts.push_back(part);
	for (auto &p : parts) {
		for (auto c : p) {
			if (strchr("YWwuec", c)) {
				return StringUtil::Format("All week-based patterns are unsupported since Spark 3.0, detected: %c, Please "
				                          "use the SQL function EXTRACT instead",
				                          c);
			}
		}
		for (auto c : p) {
			if (strchr("ABnNp", c) || (parsing && strchr("EFqQ", c))) {
				return StringUtil::Format("Illegal pattern character: %c", c);
			}
		}
		for (auto style : {"GGGGG", "MMMMM", "LLLLL", "EEEEE", "QQQQQ", "qqqqq", "yyyyyyy", "YYYYYYY"}) {
			if (p.find(style) != string::npos) {
				return StringUtil::Format("Too many pattern letters: %c", style[0]);
			}
		}
	}
	// DateTimeFormatterBuilder.parsePattern
	idx_t i = 0;
	idx_t depth = 0;
	while (i < pattern.size()) {
		char c = pattern[i];
		if (c == '\'') {
			idx_t j = i + 1;
			while (j < pattern.size()) {
				if (pattern[j] == '\'') {
					if (j + 1 < pattern.size() && pattern[j + 1] == '\'') {
						j += 2;
						continue;
					}
					break;
				}
				j++;
			}
			if (j >= pattern.size()) {
				return "Pattern ends with an incomplete string literal: " + pattern;
			}
			i = j + 1;
			continue;
		}
		if (c == '#' || c == '{' || c == '}') {
			return StringUtil::Format("Pattern includes reserved character: '%c'", c);
		}
		if (c == '[') {
			depth++;
		} else if (c == ']') {
			if (depth == 0) {
				return "Pattern invalid as it contains ] without previous [";
			}
			depth--;
		}
		if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'))) {
			i++;
			continue;
		}
		idx_t j = i;
		while (j < pattern.size() && pattern[j] == c) {
			j++;
		}
		idx_t count = j - i;
		i = j;
		idx_t max_count = 0;
		switch (c) {
		case 'G':
		case 'E':
		case 'M':
		case 'L':
		case 'Q':
		case 'q':
		case 'Z':
		case 'X':
		case 'x':
			max_count = 5;
			break;
		case 'y':
		case 'u':
		case 'Y':
			max_count = 19;
			break;
		case 'd':
		case 'h':
		case 'H':
		case 'k':
		case 'K':
		case 'm':
		case 's':
			max_count = 2;
			break;
		case 'D':
			max_count = 3;
			break;
		case 'F':
		case 'a':
			max_count = 1;
			break;
		case 'S':
			max_count = 9;
			break;
		case 'z':
			max_count = 4;
			break;
		case 'O':
			if (count != 1 && count != 4) {
				return "Pattern letter count must be 1 or 4: O";
			}
			continue;
		case 'V':
			if (count != 2) {
				return "Pattern letter count must be 2: V";
			}
			continue;
		case 'v':
			if (count != 1 && count != 4) {
				return "Wrong number of pattern letters: v";
			}
			continue;
		case 'w':
		case 'W':
		case 'e':
		case 'c':
		case 'A':
		case 'n':
		case 'N':
		case 'p':
		case 'B':
			continue;
		default:
			return StringUtil::Format("Unknown pattern letter: %c", c);
		}
		if (count > max_count) {
			return StringUtil::Format("Too many pattern letters: %c", c);
		}
	}
	return "";
}

//! java.text.SimpleDateFormat's pattern (LEGACY policy): letters, quoted text, every other character a literal.
//! `error` receives its IllegalArgumentException for a pattern it rejects.
vector<PatternToken> ParseLegacyPattern(const string &pattern, string &error) {
	vector<PatternToken> tokens;
	idx_t i = 0;
	auto add_literal = [&](const string &text) {
		if (!tokens.empty() && tokens.back().letter == 0) {
			tokens.back().literal += text;
		} else {
			tokens.push_back({0, 0, text});
		}
	};
	while (i < pattern.size()) {
		char c = pattern[i];
		if (c == '\'') {
			if (i + 1 < pattern.size() && pattern[i + 1] == '\'') {
				add_literal("'");
				i += 2;
				continue;
			}
			string text;
			i++;
			bool closed = false;
			while (i < pattern.size()) {
				if (pattern[i] == '\'') {
					if (i + 1 < pattern.size() && pattern[i + 1] == '\'') {
						text += '\'';
						i += 2;
						continue;
					}
					closed = true;
					break;
				}
				text += pattern[i++];
			}
			if (!closed) {
				error = "Unterminated quote";
				return tokens;
			}
			i++;
			add_literal(text);
			continue;
		}
		if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			if (!strchr("GyMdkHmsSEDFwWahKzZYuXL", c)) {
				error = StringUtil::Format("Illegal pattern character '%c'", c);
				return tokens;
			}
			idx_t j = i;
			while (j < pattern.size() && pattern[j] == c) {
				j++;
			}
			if (c == 'X' && j - i > 3) {
				error = StringUtil::Format("invalid ISO 8601 format: length=%d", j - i);
				return tokens;
			}
			tokens.push_back({c, j - i, ""});
			i = j;
			continue;
		}
		add_literal(string(1, c));
		i++;
	}
	return tokens;
}

string Pad(int64_t value, idx_t width) {
	bool negative = value < 0;
	auto digits = to_string(negative ? -value : value);
	while (digits.size() < width) {
		digits = "0" + digits;
	}
	return negative ? "-" + digits : digits;
}

//! Appends `value` in decimal, left-padded with zeros to `width` digits (after a minus sign), without allocating.
inline void AppendPadded(string &out, int64_t value, idx_t width) {
	if (width == 2 && value >= 0 && value < 100) {
		const char two[2] = {char('0' + value / 10), char('0' + value % 10)};
		out.append(two, 2);
		return;
	}
	char buffer[24];
	char *end = buffer + sizeof(buffer);
	char *p = end;
	bool negative = value < 0;
	uint64_t v = negative ? uint64_t(-(value + 1)) + 1 : uint64_t(value);
	do {
		*--p = char('0' + v % 10);
		v /= 10;
	} while (v);
	auto digits = idx_t(end - p);
	if (negative) {
		out += '-';
	}
	for (idx_t k = digits; k < width; k++) {
		out += '0';
	}
	out.append(p, digits);
}

//! The session zone at the instant being formatted, for the zone letters of a pattern
struct FormatZone {
	string id;          // the session time zone as the user wrote it (`Asia/Kolkata`, `+05:30`)
	int32_t offset;     // seconds east of UTC at that instant
	string abbreviation; // `IST`, `PDT` (empty if unknown)
};

//! "+05:30"-style rendering of an offset: hours always, minutes if requested or non-zero
string OffsetText(int32_t offset, bool colon, bool minutes_always, bool seconds_if_any, bool zero_as_z) {
	if (offset == 0 && zero_as_z) {
		return "Z";
	}
	int32_t magnitude = offset < 0 ? -offset : offset;
	char buffer[24];
	int hh = magnitude / 3600, mm = magnitude / 60 % 60, ss = magnitude % 60;
	string out(1, offset < 0 ? '-' : '+');
	snprintf(buffer, sizeof(buffer), "%02d", hh);
	out += buffer;
	if (minutes_always || mm != 0 || (seconds_if_any && ss != 0)) {
		snprintf(buffer, sizeof(buffer), colon ? ":%02d" : "%02d", mm);
		out += buffer;
	}
	if (seconds_if_any && ss != 0) {
		snprintf(buffer, sizeof(buffer), colon ? ":%02d" : "%02d", ss);
		out += buffer;
	}
	return out;
}

bool IsOffsetZoneId(const string &id) {
	return !id.empty() && (id[0] == '+' || id[0] == '-' || id == "Z");
}

bool FormatTimestamp(timestamp_t ts, const vector<PatternToken> &tokens, string &out, const FormatZone *zone = nullptr) {
	date_t date;
	dtime_t time;
	Timestamp::Convert(ts, date, time);
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	if (spark_legacy_year_of_era && year == 1582 && month == 10 && day >= 5 && day <= 14) {
		day = 15; // the hybrid calendar skips these days: the legacy formatter's rebase lands on 1582-10-15
	}
	int32_t hour, minute, second, micros;
	Time::Convert(time, hour, minute, second, micros);
	for (auto &t : tokens) {
		if (t.letter == 0) {
			out += t.literal;
			continue;
		}
		switch (t.letter) {
		case 'y':
		case 'u':
			if (t.count == 2) {
				AppendPadded(out, ((year % 100) + 100) % 100, 2);
			} else {
				if (spark_legacy_year_of_era) {
					AppendPadded(out, year > 0 ? year : 1 - year, t.count);
					break;
				}
				// 4 or more letters: SignStyle.EXCEEDS_PAD, a '+' when a positive year has more digits than letters
				if (t.count >= 4 && year > 0 && to_string(year).size() > idx_t(t.count)) {
					out += '+';
				}
				AppendPadded(out, year, t.count);
			}
			break;
		case 'M':
		case 'L':
			if (t.count <= 2) {
				AppendPadded(out, month, t.count);
			} else if (t.count == 3) {
				out += string(MONTH_NAMES[month - 1]).substr(0, 3);
			} else if (t.count == 4) {
				out += MONTH_NAMES[month - 1];
			} else {
				out += string(MONTH_NAMES[month - 1]).substr(0, 1);
			}
			break;
		case 'd':
			AppendPadded(out, day, t.count);
			break;
		case 'D':
			AppendPadded(out, Date::ExtractDayOfTheYear(date), t.count);
			break;
		case 'Q':
		case 'q': {
			auto quarter = (month - 1) / 3 + 1;
			if (t.count <= 2) {
				AppendPadded(out, quarter, t.count);
			} else if (t.count == 3) {
				out += "Q" + to_string(quarter);
			} else {
				const char *names[] = {"1st quarter", "2nd quarter", "3rd quarter", "4th quarter"};
				out += names[quarter - 1];
			}
			break;
		}
		case 'E': {
			auto dow = Date::ExtractISODayOfTheWeek(date); // 1 = Monday
			string name = DAY_NAMES[dow - 1];
			out += t.count >= 4 ? name : name.substr(0, 3);
			break;
		}
		case 'a':
			out += hour < 12 ? "AM" : "PM";
			break;
		case 'H':
			AppendPadded(out, hour, t.count);
			break;
		case 'k':
			AppendPadded(out, hour == 0 ? 24 : hour, t.count);
			break;
		case 'h':
			AppendPadded(out, hour % 12 == 0 ? 12 : hour % 12, t.count);
			break;
		case 'K':
			AppendPadded(out, hour % 12, t.count);
			break;
		case 'm':
			AppendPadded(out, minute, t.count);
			break;
		case 's':
			AppendPadded(out, second, t.count);
			break;
		case 'S': {
			char frac[16];
			snprintf(frac, sizeof(frac), "%06d000", micros);
			out.append(frac, MinValue<idx_t>(t.count, 9));
			for (idx_t k = 9; k < t.count; k++) {
				out += '0';
			}
			break;
		}
		case 'z':
			if (!zone) {
				out += "UTC";
			} else if (IsOffsetZoneId(zone->id)) {
				out += zone->id == "Z" ? "Z" : zone->id;
			} else if (auto row = FindZoneRow(zone->id)) {
				bool daylight = zone->offset > row->standard_offset;
				out += t.count >= 4 ? (daylight ? row->long_daylight : row->long_standard)
				                    : (daylight ? row->short_daylight : row->short_standard);
			} else {
				out += zone->abbreviation.empty() ? zone->id : zone->abbreviation;
			}
			break;
		case 'V':
			out += zone ? zone->id : "UTC";
			break;
		case 'Z': {
			int32_t offset = zone ? zone->offset : 0;
			if (t.count == 4) {
				if (offset == 0) {
					out += "GMT";
				} else {
					out += "GMT" + OffsetText(offset, true, true, false, false);
				}
			} else if (t.count == 5) {
				out += OffsetText(offset, true, true, false, true);
			} else {
				out += OffsetText(offset, false, true, false, false);
			}
			break;
		}
		case 'X':
		case 'x': {
			int32_t offset = zone ? zone->offset : 0;
			bool z = t.letter == 'X';
			switch (t.count) {
			case 1:
				out += offset == 0 ? (z ? "Z" : "+00") : OffsetText(offset, false, false, false, false);
				break;
			case 2:
			case 4:
				out += offset == 0 ? (z ? "Z" : "+0000") : OffsetText(offset, false, true, t.count == 4, false);
				break;
			default:
				out += offset == 0 ? (z ? "Z" : "+00:00") : OffsetText(offset, true, true, t.count == 5, false);
				break;
			}
			break;
		}
		case 'O': {
			int32_t offset = zone ? zone->offset : 0;
			if (offset == 0) {
				out += "GMT";
			} else if (t.count == 4) {
				out += "GMT" + OffsetText(offset, true, true, false, false);
			} else {
				int32_t magnitude = offset < 0 ? -offset : offset;
				out += offset < 0 ? "GMT-" : "GMT+";
				out += to_string(magnitude / 3600);
				if (magnitude / 60 % 60) {
					char buffer[8];
					snprintf(buffer, sizeof(buffer), ":%02d", int(magnitude / 60 % 60));
					out += buffer;
				}
			}
			break;
		}
		case 'G':
			// java.time's era: short text for 1-3 letters, the full name for 4 (Spark rejects 5)
			out += t.count == 4 ? (year > 0 ? "Anno Domini" : "Before Christ") : (year > 0 ? "AD" : "BC");
			break;
		case 'F':
			AppendPadded(out, (day - 1) % 7 + 1, t.count);
			break;
		case '[':
		case ']':
			break;
		default:
			return false;
		}
	}
	return true;
}

//! Day of the week counted from Sunday (0) as java.util.Calendar's US week does
int32_t SundayIndex(date_t date) {
	return Date::ExtractISODayOfTheWeek(date) % 7;
}

//! java.util.GregorianCalendar's US week fields (weeks start on Sunday, the week of January 1 is week 1):
//! WEEK_OF_YEAR, the week-based year and WEEK_OF_MONTH of a date
void UsWeekFields(date_t date, int32_t &week_of_year, int32_t &week_year, int32_t &week_of_month) {
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	int32_t week_start = date.days - SundayIndex(date);
	auto next_jan1 = Date::FromDate(year + 1, 1, 1);
	if (week_start + 6 >= next_jan1.days) {
		week_year = year + 1;
		week_of_year = 1;
	} else {
		auto jan1 = Date::FromDate(year, 1, 1);
		week_year = year;
		week_of_year = (date.days - (jan1.days - SundayIndex(jan1))) / 7 + 1;
	}
	auto first = Date::FromDate(year, month, 1);
	week_of_month = (date.days - (first.days - SundayIndex(first))) / 7 + 1;
}

//! The first day of the Gregorian calendar in the hybrid one (1582-10-15), as days since the epoch
static constexpr int64_t HYBRID_CUTOVER_DAY = -141427;

//! The days the legacy rebase moves a proleptic Gregorian date by: the instant of the same fields in the hybrid
//! (Julian before 1582-10-15) calendar, less the instant of the Gregorian date; the skipped days 1582-10-05..14
//! land on 1582-10-15
int64_t LegacyJulianShift(int32_t year, int32_t month, int32_t day) {
	if (year > 1582 || (year == 1582 && (month > 10 || (month == 10 && day >= 15)))) {
		return 0;
	}
	if (year == 1582 && month == 10 && day >= 5) {
		return 15 - day;
	}
	int64_t a = (14 - month) / 12;
	int64_t y = int64_t(year) + 4800 - a;
	int64_t m = month + 12 * a - 3;
	int64_t julian_jdn = day + (153 * m + 2) / 5 + 365 * y + y / 4 - 32083;
	return julian_jdn - (int64_t(Date::FromDate(year, month, day).days) + 2440588);
}

//! The Julian calendar date of a day counted from the epoch
void JulianFromEpochDay(int64_t epoch_day, int32_t &year, int32_t &month, int32_t &day) {
	int64_t c = epoch_day + 2440588 + 32082;
	int64_t d = (4 * c + 3) / 1461;
	int64_t e = c - 1461 * d / 4;
	int64_t m = (5 * e + 2) / 153;
	day = int32_t(e - (153 * m + 2) / 5 + 1);
	month = int32_t(m + 3 - 12 * (m / 10));
	year = int32_t(d - 4800 + m / 10);
}

//! A session zone id written as a bare offset (`+05:30`, `-08`): the legacy rebase of these takes the date it shifts
//! by in UTC. `GMT+05:30`, `Etc/GMT-5` and region ids rebase by the local date.
bool IsUtcRebasedZoneId(const string &id) {
	return !id.empty() && (id[0] == '+' || id[0] == '-');
}

//! A session zone id `UTC+5` / `UT-03:00`: java.util.TimeZone (JDK 17, the reference) does not know the id java.time
//! gives it (`UTC+05:00`) and falls back to GMT, so the legacy formatter prints the instant's UTC wall clock
bool IsLegacyGmtZoneId(const string &id) {
	for (auto prefix : {"UTC", "UT"}) {
		auto n = strlen(prefix);
		if (id.size() > n && id.compare(0, n, prefix) == 0 && (id[n] == '+' || id[n] == '-')) {
			return true;
		}
	}
	return false;
}

//! java.text.SimpleDateFormat.format (LEGACY policy) with Locale.US: millisecond precision, every letter count valid
void FormatLegacyTimestamp(timestamp_t ts, const vector<PatternToken> &tokens, string &out,
                           const FormatZone *zone = nullptr) {
	FormatZone gmt {"GMT", 0, "GMT"};
	if (zone && zone->offset != 0 && IsLegacyGmtZoneId(zone->id)) {
		ts = timestamp_t(Timestamp::GetEpochMicroSeconds(ts) - int64_t(zone->offset) * Interval::MICROS_PER_SEC);
		zone = &gmt;
	}
	date_t date;
	dtime_t time;
	Timestamp::Convert(ts, date, time);
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	int32_t hour, minute, second, micros;
	Time::Convert(time, hour, minute, second, micros);
	// Spark rebases the instant to the hybrid calendar by the days the local date's fields move
	// (LegacyJulianShift); for a session zone written as a bare offset (`+05:30`, not `GMT+05:30` or a region) it
	// takes that shift from the UTC date instead, so near a calendar change the date moves a day
	int64_t shift_date = date.days;
	if (zone && zone->offset != 0 && IsUtcRebasedZoneId(zone->id)) {
		auto utc_micros = Timestamp::GetEpochMicroSeconds(ts) - int64_t(zone->offset) * Interval::MICROS_PER_SEC;
		shift_date = utc_micros >= 0 ? utc_micros / Interval::MICROS_PER_DAY
		                             : -((-utc_micros + Interval::MICROS_PER_DAY - 1) / Interval::MICROS_PER_DAY);
	}
	int32_t sy, sm, sd;
	Date::Convert(date_t(int32_t(shift_date)), sy, sm, sd);
	int64_t hybrid_day = int64_t(date.days) + LegacyJulianShift(sy, sm, sd);
	int32_t iso_dow = int32_t((((hybrid_day % 7) + 7) % 7 + 3) % 7) + 1; // 1970-01-01 is a Thursday
	if (hybrid_day >= HYBRID_CUTOVER_DAY) {
		date = date_t(int32_t(hybrid_day));
		Date::Convert(date, year, month, day);
	} else if (hybrid_day != int64_t(date.days) + LegacyJulianShift(year, month, day)) {
		// the local fields moved: the Julian calendar date of the moved day
		JulianFromEpochDay(hybrid_day, year, month, day);
		date_t julian_named;
		if (Date::TryFromDate(year, month, day, julian_named)) {
			date = julian_named;
		}
	}
	int32_t era_year = year > 0 ? year : 1 - year;
	for (auto &t : tokens) {
		if (t.letter == 0) {
			out += t.literal;
			continue;
		}
		switch (t.letter) {
		case 'G':
			out += year > 0 ? "AD" : "BC";
			break;
		case 'y':
		case 'Y': {
			int32_t value = era_year;
			if (t.letter == 'Y') {
				int32_t woy, wom;
				UsWeekFields(date, woy, value, wom);
			}
			if (t.count == 2) {
				AppendPadded(out, value % 100, 2);
			} else {
				AppendPadded(out, value, t.count);
			}
			break;
		}
		case 'M':
		case 'L':
			if (t.count >= 4) {
				out += MONTH_NAMES[month - 1];
			} else if (t.count == 3) {
				out += string(MONTH_NAMES[month - 1]).substr(0, 3);
			} else {
				AppendPadded(out, month, t.count);
			}
			break;
		case 'd':
			AppendPadded(out, day, t.count);
			break;
		case 'D':
			AppendPadded(out, Date::ExtractDayOfTheYear(date), t.count);
			break;
		case 'F':
			AppendPadded(out, (day - 1) / 7 + 1, t.count);
			break;
		case 'w':
		case 'W': {
			int32_t woy, wy, wom;
			UsWeekFields(date, woy, wy, wom);
			AppendPadded(out, t.letter == 'w' ? woy : wom, t.count);
			break;
		}
		case 'u':
			AppendPadded(out, iso_dow, t.count);
			break;
		case 'E': {
			string name = DAY_NAMES[iso_dow - 1];
			out += t.count >= 4 ? name : name.substr(0, 3);
			break;
		}
		case 'a':
			out += hour < 12 ? "AM" : "PM";
			break;
		case 'H':
			AppendPadded(out, hour, t.count);
			break;
		case 'k':
			AppendPadded(out, hour == 0 ? 24 : hour, t.count);
			break;
		case 'h':
			AppendPadded(out, hour % 12 == 0 ? 12 : hour % 12, t.count);
			break;
		case 'K':
			AppendPadded(out, hour % 12, t.count);
			break;
		case 'm':
			AppendPadded(out, minute, t.count);
			break;
		case 's':
			AppendPadded(out, second, t.count);
			break;
		case 'S':
			AppendPadded(out, micros / 1000, t.count);
			break;
		case 'z':
			if (!zone) {
				out += "UTC";
			} else if (IsOffsetZoneId(zone->id)) {
				out += zone->id == "Z" ? "UTC" : "GMT" + zone->id;
			} else if (auto row = FindZoneRow(zone->id)) {
				bool daylight = zone->offset > row->standard_offset;
				out += t.count >= 4 ? (daylight ? row->long_daylight : row->long_standard)
				                    : (daylight ? row->short_daylight : row->short_standard);
			} else {
				out += zone->abbreviation.empty() ? zone->id : zone->abbreviation;
			}
			break;
		case 'Z':
			out += OffsetText(zone ? zone->offset : 0, false, true, false, false);
			break;
		case 'X': {
			int32_t offset = zone ? zone->offset : 0;
			if (offset == 0) {
				out += "Z";
			} else if (t.count == 1) {
				int32_t magnitude = offset < 0 ? -offset : offset;
				out += offset < 0 ? '-' : '+';
				AppendPadded(out, magnitude / 3600, 2);
			} else {
				out += OffsetText(offset, t.count == 3, true, false, false);
			}
			break;
		}
		default:
			break;
		}
	}
}

//! Why the new parser rejected a string (for CANNOT_PARSE_TIMESTAMP): the index it stopped at, text after the
//! pattern, or a field value out of range
struct ParseFailure {
	enum class Kind { AT_INDEX, UNPARSED, INVALID } kind = Kind::AT_INDEX;
	idx_t index = 0;
};

//! The fields ParseTimestamp has read (saved at the start of an optional section)
struct ParseState {
	int64_t year = 1970, month = 1, day = 1, hour = 0, minute = 0, second = 0, micros = 0, doy = -1;
	ParsedZone zone;
	bool pm = false, has_ampm = false, twelve_hour = false, has_era = false, before_christ = false,
	     has_hour_of_day = false, has_month = false, has_day = false, has_fraction = false;
};

//! What a parse does with the zone read from the text: APPLY shifts a fixed offset into the result (a region zone is
//! a failure: it needs the time zone database), REPORT leaves the wall clock of that zone and returns the zone for the
//! caller to convert (BindParseWithFormat), IGNORE drops it (TIMESTAMP_NTZ)
enum class ZoneMode : uint8_t { APPLY, REPORT, IGNORE };

//! Strict-ish parse of `input` with the Spark pattern; missing fields default to 1970-01-01 00:00:00
bool ParseTimestamp(const string &input, const vector<PatternToken> &tokens, timestamp_t &result,
                    ParseFailure *failure = nullptr, ZoneMode zone_mode = ZoneMode::APPLY,
                    string *zone_text = nullptr) {
	ParseState st;
	auto &year = st.year, &month = st.month, &day = st.day, &hour = st.hour, &minute = st.minute, &second = st.second,
	     &micros = st.micros, &doy = st.doy;
	auto &zone = st.zone;
	auto &pm = st.pm, &has_ampm = st.has_ampm, &twelve_hour = st.twelve_hour, &has_era = st.has_era,
	     &before_christ = st.before_christ, &has_hour_of_day = st.has_hour_of_day, &has_month = st.has_month,
	     &has_day = st.has_day;
	idx_t pos = 0;
	auto read_number = [&](idx_t min_digits, idx_t max_digits, int64_t &value) -> bool {
		idx_t start = pos;
		value = 0;
		while (pos < input.size() && pos - start < max_digits && StringUtil::CharacterIsDigit(input[pos])) {
			value = value * 10 + (input[pos] - '0');
			pos++;
		}
		return pos - start >= min_digits;
	};
	auto read_text = [&](const char *const *names, idx_t name_count, idx_t prefix, int64_t &value) -> bool {
		for (idx_t n = 0; n < name_count; n++) {
			string name = names[n];
			if (prefix > 0) {
				name = name.substr(0, prefix);
			}
			if (input.size() - pos >= name.size() && StringUtil::CIEquals(input.substr(pos, name.size()), name)) {
				value = int64_t(n) + 1;
				pos += name.size();
				return true;
			}
		}
		return false;
	};
	// java.time's numeric fields: a run of adjacent fields (no literal between) is "adjacent value parsing", where
	// the first variable-width field leaves the digits of the fixed-width fields after it; a later variable-width
	// field ends that (the earlier field then reads all its digits)
	struct FieldWidth {
		bool numeric = false;
		idx_t min = 0;
		idx_t max = 0;
		idx_t reserve = 0;
	};
	vector<FieldWidth> widths(tokens.size());
	idx_t active = DConstants::INVALID_INDEX;
	for (idx_t ti = 0; ti < tokens.size(); ti++) {
		auto &t = tokens[ti];
		auto &w = widths[ti];
		switch (t.letter) {
		case 'y':
		case 'u':
			w.numeric = true;
			w.min = t.count == 2 ? 2 : t.count;
			w.max = t.count == 2 ? 2 : 19;
			break;
		case 'M':
		case 'L':
		case 'd':
		case 'H':
		case 'h':
		case 'k':
		case 'K':
		case 'm':
		case 's':
			if (t.count <= 2) {
				w.numeric = true;
				w.min = t.count;
				w.max = t.count == 2 ? 2 : 19;
			}
			break;
		case 'D':
			w.numeric = true;
			w.min = t.count;
			w.max = t.count == 1 ? 19 : 3;
			break;
		default:
			break;
		}
		if (!w.numeric) {
			active = DConstants::INVALID_INDEX;
			continue;
		}
		if (active != DConstants::INVALID_INDEX && w.min == w.max) {
			widths[active].reserve += w.max;
			continue;
		}
		if (active != DConstants::INVALID_INDEX) {
			widths[active].reserve = 0;
		}
		active = ti;
	}
	auto read_field = [&](idx_t ti, int64_t &value) -> bool {
		auto &w = widths[ti];
		bool year = tokens[ti].letter == 'y' || tokens[ti].letter == 'u';
		bool negative = false, positive = false;
		if (year && w.min != w.max && pos < input.size() && (input[pos] == '-' || input[pos] == '+')) {
			negative = input[pos] == '-';
			positive = !negative;
			// SignStyle.NORMAL (fewer than 4 letters) rejects '+' in strict parsing
			if (positive && tokens[ti].count < 4) {
				return false;
			}
			pos++;
		}
		idx_t start = pos;
		idx_t available = 0;
		while (start + available < input.size() && available < w.max + w.reserve &&
		       StringUtil::CharacterIsDigit(input[start + available])) {
			available++;
		}
		idx_t take = available;
		if (w.reserve > 0) {
			take = MaxValue<idx_t>(w.min, available > w.reserve ? available - w.reserve : 0);
		}
		if (take < w.min || take > available || take > 18) {
			return false;
		}
		value = 0;
		for (idx_t k = 0; k < take; k++) {
			value = value * 10 + (input[start + k] - '0');
		}
		pos = start + take;
		// SignStyle.EXCEEDS_PAD (4 or more letters): a sign exactly when there are more digits than letters
		if (year && tokens[ti].count >= 4 && !negative && (positive ? take <= w.min : take > w.min)) {
			return false;
		}
		if (negative) {
			value = -value;
		}
		return true;
	};
	// java.time's optional sections: a section that fails to parse is skipped, with the fields it read
	auto parse_token = [&](idx_t ti) -> bool {
		auto &t = tokens[ti];
		if (failure) {
			failure->index = pos;
		}
		if (t.letter == 0) {
			if (input.compare(pos, t.literal.size(), t.literal) != 0) {
				return false;
			}
			pos += t.literal.size();
			return true;
		}
		switch (t.letter) {
		case 'y':
		case 'u':
			if (!read_field(ti, year)) {
				return false;
			}
			if (t.count == 2) {
				year += 2000;
			}
			break;
		case 'G': {
			const char *short_eras[] = {"BC", "AD"};
			const char *long_eras[] = {"Before Christ", "Anno Domini"};
			int64_t v;
			if (!read_text(t.count == 4 ? long_eras : short_eras, 2, 0, v)) {
				return false;
			}
			has_era = true;
			before_christ = v == 1;
			break;
		}
		case 'M':
		case 'L':
			if (t.count >= 4) {
				if (!read_text(MONTH_NAMES, 12, 0, month)) {
					return false;
				}
			} else if (t.count == 3) {
				if (!read_text(MONTH_NAMES, 12, 3, month)) {
					return false;
				}
			} else if (!read_field(ti, month)) {
				return false;
			}
			has_month = true;
			break;
		case 'd':
			if (!read_field(ti, day)) {
				return false;
			}
			has_day = true;
			break;
		case 'D':
			if (!read_field(ti, doy)) {
				return false;
			}
			break;
		case 'H':
		case 'k':
			if (!read_field(ti, hour)) {
				return false;
			}
			if (t.letter == 'k') {
				if (hour < 1 || hour > 24) {
					return false;
				}
				hour = hour == 24 ? 0 : hour;
			}
			has_hour_of_day = true;
			break;
		case 'h':
		case 'K':
			twelve_hour = true;
			if (!read_field(ti, hour)) {
				return false;
			}
			if (t.letter == 'K') {
				if (hour > 11) {
					return false;
				}
				hour = hour == 0 ? 12 : hour;
			}
			break;
		case 'm':
			if (!read_field(ti, minute)) {
				return false;
			}
			break;
		case 's':
			if (!read_field(ti, second)) {
				return false;
			}
			break;
		case 'S': {
			idx_t start = pos;
			int64_t fraction = 0;
			if (!read_number(1, t.count, fraction)) {
				return false;
			}
			idx_t digits = pos - start;
			while (digits < 6) {
				fraction *= 10;
				digits++;
			}
			while (digits > 6) {
				fraction /= 10;
				digits--;
			}
			// a second fraction field with another value is a conflict java.time rejects
			if (st.has_fraction && micros != fraction) {
				return false;
			}
			st.has_fraction = true;
			micros = fraction;
			break;
		}
		case 'a': {
			const char *ampm[] = {"AM", "PM"};
			int64_t v;
			if (!read_text(ampm, 2, 0, v)) {
				return false;
			}
			has_ampm = true;
			pm = v == 2;
			break;
		}
		case 'E': {
			int64_t v;
			if (!read_text(DAY_NAMES, 7, t.count >= 4 ? 0 : 3, v)) {
				return false;
			}
			break;
		}
		case 'z':
		case 'V':
		case 'Z':
		case 'X':
		case 'x':
		case 'O': {
			int32_t offset = 0;
			bool ok;
			if (t.letter == 'V' || t.letter == 'z') {
				ok = ParseZoneId(input, pos, t.letter == 'z' ? (t.count >= 4 ? 2 : 1) : 0, zone);
				return ok;
			}
			if (t.letter == 'O' || (t.letter == 'Z' && t.count == 4)) {
				ok = ParseLocalizedOffset(input, pos, t.count == 4, offset);
			} else {
				static const char *const X_ZERO[] = {"Z", "Z", "Z", "Z", "Z"};
				static const char *const LOWER_X_ZERO[] = {"+00", "+0000", "+00:00", "+0000", "+00:00"};
				OffsetPattern pattern;
				if (t.letter == 'Z') {
					pattern = t.count == 5 ? OffsetPattern {true, 2, 1, "Z"} : OffsetPattern {false, 2, 0, "+0000"};
				} else {
					idx_t k = t.count - 1;
					const OffsetPattern X_PATTERNS[] = {{false, 1, 0, nullptr}, {false, 2, 0, nullptr},
					                                    {true, 2, 0, nullptr},  {false, 2, 1, nullptr},
					                                    {true, 2, 1, nullptr}};
					pattern = X_PATTERNS[k];
					pattern.no_offset = t.letter == 'X' ? X_ZERO[k] : LOWER_X_ZERO[k];
				}
				ok = ParseOffsetPattern(input, pos, pattern, offset);
			}
			if (!ok) {
				return false;
			}
			if (zone.has_offset && zone.offset_seconds != offset) {
				return false;
			}
			zone.has_offset = true;
			zone.offset_seconds = offset;
			return true;
		}
		default:
			return false;
		}
		return true;
	};
	vector<pair<idx_t, ParseState>> sections;
	for (idx_t ti = 0; ti < tokens.size(); ti++) {
		if (tokens[ti].letter == '[') {
			sections.emplace_back(pos, st);
			continue;
		}
		if (tokens[ti].letter == ']') {
			if (!sections.empty()) {
				sections.pop_back();
			}
			continue;
		}
		if (parse_token(ti)) {
			continue;
		}
		if (sections.empty()) {
			return false;
		}
		pos = sections.back().first;
		st = sections.back().second;
		sections.pop_back();
		// continue after the end of the section
		idx_t depth = 1;
		while (depth > 0 && ti + 1 < tokens.size()) {
			ti++;
			depth += tokens[ti].letter == '[' ? 1 : tokens[ti].letter == ']' ? -1 : 0;
		}
	}
	if (pos != input.size()) {
		if (failure) {
			failure->kind = ParseFailure::Kind::UNPARSED;
			failure->index = pos;
		}
		return false;
	}
	if (failure) {
		failure->kind = ParseFailure::Kind::INVALID;
	}
	if (twelve_hour) {
		if (hour < 1 || hour > 12) {
			return false;
		}
		hour = hour % 12 + ((has_ampm && pm) ? 12 : 0);
	} else if (has_ampm && has_hour_of_day) {
		// java.time: HOUR_OF_DAY and AMPM_OF_DAY must agree
		if ((hour >= 12) != pm) {
			return false;
		}
	} else if (has_ampm && pm) {
		hour = 12;
	}
	if (has_era && before_christ) {
		year = 1 - year;
	}
	if (hour > 23 || minute > 59 || second > 59) {
		return false;
	}
	date_t date;
	if (doy >= 0) {
		// the day of the year must exist, and agree with the month and day when they are given too
		if (!Date::IsValid(int32_t(year), 1, 1) || doy < 1 || doy > (Date::IsLeapYear(int32_t(year)) ? 366 : 365)) {
			return false;
		}
		if ((has_month || has_day) && !Date::IsValid(int32_t(year), int32_t(month), int32_t(day))) {
			return false;
		}
		date = Date::FromDate(int32_t(year), 1, 1) + int32_t(doy - 1);
		int32_t y, m, d;
		Date::Convert(date, y, m, d);
		if ((has_month && m != month) || (has_day && d != day)) {
			return false;
		}
	} else {
		if (!Date::IsValid(int32_t(year), int32_t(month), int32_t(day))) {
			return false;
		}
		date = Date::FromDate(int32_t(year), int32_t(month), int32_t(day));
	}
	int64_t shift = 0;
	if (zone_mode == ZoneMode::APPLY) {
		if (!zone.region.empty()) {
			return false;
		}
		shift = zone.has_offset ? zone.offset_seconds : 0;
	} else if (zone_mode == ZoneMode::REPORT && zone_text) {
		*zone_text = ZoneText(zone);
	}
	int64_t total_micros = (((hour * 60 + minute) * 60 + second) - shift) * Interval::MICROS_PER_SEC + micros;
	auto base = Timestamp::FromDatetime(date, dtime_t(0));
	result = timestamp_t(base.value + total_micros);
	return true;
}

//! The date `fixed` or the latest date before it on day of week `dow` (Sunday = 0)
int32_t OnOrBefore(int32_t fixed, int32_t dow) {
	return fixed - (SundayIndex(date_t(fixed)) - dow + 7) % 7;
}

//! java.text.SimpleDateFormat.parse(String) with setLenient(false) and Locale.US, as Spark's LEGACY policy parses
//! (and the EXCEPTION policy's check whether the legacy parser would succeed): each field skips leading blanks and
//! reads as many digits as there are (exactly the letter count when the next field is numeric too), text after the
//! pattern is ignored, the fields resolve like java.util.GregorianCalendar and must keep their values (no
//! 2024-02-30), S is milliseconds and a two-digit yy year falls in the 100 years from 80 years ago.
bool ParseLegacyTimestamp(const string &input, const vector<PatternToken> &tokens, timestamp_t &result,
                          bool lenient = false, ZoneMode zone_mode = ZoneMode::APPLY, string *zone_text = nullptr) {
	enum Field { ERA, YEAR, MONTH, DAY, DOY, DOW, DOWIM, WOY, WOM, WEEK_YEAR, HOUR_OF_DAY, HOUR, AMPM, MINUTE, SECOND,
		         MILLIS, FIELD_COUNT };
	int64_t value[FIELD_COUNT] = {};
	int stamp[FIELD_COUNT] = {};
	int next_stamp = 1;
	auto set = [&](Field f, int64_t v) {
		value[f] = v;
		stamp[f] = next_stamp++;
	};
	ParsedZone zone;
	idx_t pos = 0;
	const idx_t n = input.size();
	// the current time; 80 years earlier once the fields are read
	auto century_start = Timestamp::GetCurrentTimestamp();
	bool ambiguous_year = false;
	auto match_text = [&](const char *const *names, idx_t count, idx_t length, int64_t &v) -> bool {
		idx_t best = 0;
		for (idx_t i = 0; i < count; i++) {
			string name = length ? string(names[i]).substr(0, length) : string(names[i]);
			if (name.size() > best && n - pos >= name.size() &&
			    StringUtil::CIEquals(input.substr(pos, name.size()), name)) {
				best = name.size();
				v = int64_t(i);
			}
		}
		pos += best;
		return best > 0;
	};
	for (idx_t ti = 0; ti < tokens.size(); ti++) {
		auto &t = tokens[ti];
		if (t.letter == 0) {
			if (input.compare(pos, t.literal.size(), t.literal) != 0) {
				return false;
			}
			pos += t.literal.size();
			continue;
		}
		bool obey_count = false;
		if (ti + 1 < tokens.size() && tokens[ti + 1].letter != 0) {
			auto next = tokens[ti + 1];
			obey_count = strchr("yYdHkKhmsSDFwWu", next.letter) || (strchr("ML", next.letter) && next.count <= 2);
		}
		idx_t start = pos;
		while (pos < n && (input[pos] == ' ' || input[pos] == '\t')) {
			pos++;
		}
		if (pos >= n) {
			return false;
		}
		idx_t digits = 0;
		auto read_number = [&](int64_t &v) -> bool {
			idx_t limit = obey_count ? MinValue<idx_t>(n, start + t.count) : n;
			bool negative = false;
			if (pos < limit && input[pos] == '-') {
				negative = true;
				pos++;
			}
			v = 0;
			digits = 0;
			while (pos < limit && StringUtil::CharacterIsDigit(input[pos])) {
				if (v < 1000000000000LL) {
					v = v * 10 + (input[pos] - '0');
				}
				pos++;
				digits++;
			}
			if (negative) {
				v = -v;
			}
			return digits > 0;
		};
		int64_t v = 0;
		switch (t.letter) {
		case 'G': {
			const char *eras[] = {"BC", "AD", "Before Christ", "Anno Domini"};
			if (!match_text(eras, 4, 0, v)) {
				return false;
			}
			set(ERA, v % 2);
			break;
		}
		case 'y':
		case 'Y':
			if (!read_number(v)) {
				return false;
			}
			if (t.count <= 2 && digits == 2 && v >= 0) {
				// SimpleDateFormat's default century: the 100 years starting 80 years ago
				int32_t start_year = Date::ExtractYear(Timestamp::GetDate(century_start)) - 80;
				ambiguous_year = t.letter == 'y' && v == start_year % 100;
				v += (start_year / 100) * 100 + (v < start_year % 100 ? 100 : 0);
			}
			set(t.letter == 'y' ? YEAR : WEEK_YEAR, v);
			break;
		case 'M':
		case 'L':
			if (t.count <= 2) {
				if (!read_number(v)) {
					return false;
				}
				set(MONTH, v);
			} else {
				if (!match_text(MONTH_NAMES, 12, 0, v) && !match_text(MONTH_NAMES, 12, 3, v)) {
					return false;
				}
				set(MONTH, v + 1);
			}
			break;
		case 'E':
			if (!match_text(DAY_NAMES, 7, 0, v) && !match_text(DAY_NAMES, 7, 3, v)) {
				return false;
			}
			set(DOW, v + 1);
			break;
		case 'a': {
			const char *ampm[] = {"AM", "PM"};
			if (!match_text(ampm, 2, 0, v)) {
				return false;
			}
			set(AMPM, v);
			break;
		}
		case 'z':
		case 'Z': {
			int32_t offset = 0;
			if (!ParseLegacyZone(input, pos, offset)) {
				return false;
			}
			zone.has_offset = true;
			zone.offset_seconds = offset;
			break;
		}
		case 'X': {
			// ISO 8601: Z, +hh, +hhmm, +hh:mm by the letter count
			int32_t offset = 0;
			if (pos < n && input[pos] == 'Z') {
				pos++;
			} else if (pos < n && (input[pos] == '+' || input[pos] == '-')) {
				static const OffsetPattern ISO_PATTERNS[] = {{false, 0, 0, "Z"}, {false, 2, 0, "Z"}, {true, 2, 0, "Z"}};
				if (!ParseOffsetPattern(input, pos, ISO_PATTERNS[MinValue<idx_t>(t.count, 3) - 1], offset)) {
					return false;
				}
			} else {
				return false;
			}
			zone.has_offset = true;
			zone.offset_seconds = offset;
			break;
		}
		default: {
			if (!read_number(v)) {
				return false;
			}
			switch (t.letter) {
			case 'd':
				set(DAY, v);
				break;
			case 'D':
				set(DOY, v);
				break;
			case 'F':
				set(DOWIM, v);
				break;
			case 'w':
				set(WOY, v);
				break;
			case 'W':
				set(WOM, v);
				break;
			case 'u':
				if (!lenient && (v < 1 || v > 7)) {
					return false;
				}
				set(DOW, v);
				break;
			case 'H':
				set(HOUR_OF_DAY, v);
				break;
			case 'k':
				if (!lenient && (v < 1 || v > 24)) {
					return false;
				}
				set(HOUR_OF_DAY, v == 24 ? 0 : v);
				break;
			case 'K':
				set(HOUR, v);
				break;
			case 'h':
				if (!lenient && (v < 1 || v > 12)) {
					return false;
				}
				set(HOUR, v == 12 ? 0 : v);
				break;
			case 'm':
				set(MINUTE, v);
				break;
			case 's':
				set(SECOND, v);
				break;
			case 'S':
				set(MILLIS, v);
				break;
			default:
				return false;
			}
			break;
		}
		}
	}
	if (pos == 0) {
		return false;
	}
	// non-lenient Calendar: every field within its minimum and maximum
	static const int64_t MIN[FIELD_COUNT] = {0, 1, 1, 1, 1, 1, -1, 1, 0, 1, 0, 0, 0, 0, 0, 0};
	static const int64_t MAX[FIELD_COUNT] = {1, 294000, 12, 31, 366, 7, 6, 53, 6, 294000, 23, 11, 1, 59, 59, 999};
	for (idx_t f = 0; f < FIELD_COUNT; f++) {
		if (stamp[f] && (value[f] < MIN[f] || value[f] > MAX[f]) && !lenient) {
			return false;
		}
	}
	if (lenient && (value[YEAR] > 294000 || value[YEAR] < -294000 || value[WEEK_YEAR] > 294000 ||
	                value[WEEK_YEAR] < -294000 || value[MONTH] > 100000 || value[MONTH] < -100000)) {
		return false;
	}
	auto aggregate = [](int a, int b) {
		return a == 0 || b == 0 ? 0 : MaxValue(a, b);
	};
	// ISO day of week (Monday = 1) as a Sunday-based index
	int32_t dow = stamp[DOW] ? int32_t(value[DOW] % 7) : 0;
	auto resolve = [&]() -> bool {
		bool julian_leap_day = false;
		bool week_date = stamp[WEEK_YEAR] > stamp[YEAR];
		int32_t days;
		if (week_date) {
			// CalendarBuilder.establish -> GregorianCalendar.setWeekDate(weekYear, weekOfYear, dayOfWeek)
			auto jan1 = Date::FromDate(int32_t(value[WEEK_YEAR]), 1, 1).days;
			int32_t week1 = jan1 - SundayIndex(date_t(jan1));
			days = week1 + 7 * int32_t((stamp[WOY] ? value[WOY] : 1) - 1) + dow;
		} else {
			// the era is checked but not applied: Spark keeps the year of a BC date
			int64_t year = stamp[YEAR] ? value[YEAR] : 1970;
			int dow_s = stamp[DOW], dom_s = stamp[DAY], wom_s = aggregate(stamp[WOM], dow_s),
			    dowim_s = aggregate(stamp[DOWIM], dow_s), doy_s = stamp[DOY], woy_s = aggregate(stamp[WOY], dow_s);
			int best = MaxValue(MaxValue(MaxValue(dom_s, wom_s), MaxValue(dowim_s, doy_s)), woy_s);
			if (best == 0) {
				wom_s = stamp[WOM];
				dowim_s = MaxValue(stamp[DOWIM], dow_s);
				woy_s = stamp[WOY];
				best = MaxValue(MaxValue(wom_s, dowim_s), woy_s);
				if (best == 0) {
					best = dom_s = stamp[MONTH];
				}
			}
			if (best == dom_s || (best == wom_s && stamp[WOM] >= stamp[WOY]) ||
			    (best == dowim_s && stamp[DOWIM] >= stamp[WOY])) {
				// a lenient Calendar carries months over into years
				int64_t month_index = (stamp[MONTH] ? value[MONTH] : 1) - 1;
				int64_t carry = month_index >= 0 ? month_index / 12 : -((11 - month_index) / 12);
				year += carry;
				auto first = Date::FromDate(int32_t(year), int32_t(month_index - carry * 12 + 1), 1).days;
				if (best == dom_s) {
					int64_t m = stamp[MONTH] ? value[MONTH] : 1, d = stamp[DAY] ? value[DAY] : 1;
					days = first + int32_t(d - 1);
					// java.util.Date's Julian calendar before 1582-10-15: Spark keeps the local date fields, and a
					// Julian leap day becomes March 1
					if (year < 1582 || (year == 1582 && (m < 10 || (m == 10 && d < 15)))) {
						if (year == 1582 && m == 10 && d >= 5 && !lenient) {
							return false;
						}
						julian_leap_day = m == 2 && d == 29 && year % 4 == 0 && !Date::IsLeapYear(int32_t(year));
					}
				} else {
					bool use_wom = wom_s == dowim_s ? stamp[WOM] >= stamp[DOWIM] : best == wom_s;
					if (use_wom) {
						int32_t week_start = OnOrBefore(first + 6, 0);
						if (week_start - first >= 1) {
							week_start -= 7;
						}
						if (stamp[DOW]) {
							week_start = OnOrBefore(week_start + 6, dow);
						}
						days = week_start + 7 * int32_t(value[WOM] - 1);
					} else {
						int64_t dowim = stamp[DOWIM] ? value[DOWIM] : 1;
						if (dowim >= 0) {
							days = OnOrBefore(first + int32_t(7 * dowim) - 1, dow);
						} else {
							int32_t month = int32_t(month_index - carry * 12 + 1);
							int32_t last = first + Date::MonthDays(int32_t(year), month) - 1;
							days = OnOrBefore(last, dow) + int32_t(7 * (dowim + 1));
						}
					}
				}
			} else {
				auto jan1 = Date::FromDate(int32_t(year), 1, 1).days;
				if (best == doy_s) {
					days = jan1 + int32_t(value[DOY] - 1);
				} else {
					int32_t week_start = OnOrBefore(jan1 + 6, 0);
					if (week_start - jan1 >= 1) {
						week_start -= 7;
					}
					if (stamp[DOW] && dow != 0) {
						week_start = OnOrBefore(week_start + 6, dow);
					}
					days = week_start + 7 * int32_t(value[WOY] - 1);
				}
			}
		}
		int64_t hour = 0;
		int hour_of_day_s = stamp[HOUR_OF_DAY];
		int hour_s = aggregate(stamp[HOUR], stamp[AMPM]);
		int best_hour = MaxValue(hour_s, hour_of_day_s);
		if (best_hour == 0) {
			best_hour = MaxValue(stamp[HOUR], stamp[AMPM]);
		}
		if (best_hour != 0 && best_hour == hour_of_day_s) {
			hour = value[HOUR_OF_DAY];
		} else if (best_hour != 0) {
			hour = value[HOUR] + (stamp[AMPM] ? 12 * value[AMPM] : 0);
		}
		// the fields recomputed from the result must equal the parsed ones
		date_t date(days);
		int32_t year, month, day;
		Date::Convert(date, year, month, day);
		int32_t woy, week_year, wom;
		UsWeekFields(date, woy, week_year, wom);
		int64_t actual[FIELD_COUNT] = {stamp[ERA] ? value[ERA] : 1, year, month, day,
		                               Date::ExtractDayOfTheYear(date), Date::ExtractISODayOfTheWeek(date),
		                               (day - 1) / 7 + 1, woy, wom, week_year, hour, hour % 12, hour >= 12 ? 1 : 0,
		                               stamp[MINUTE] ? value[MINUTE] : 0, stamp[SECOND] ? value[SECOND] : 0,
		                               stamp[MILLIS] ? value[MILLIS] : 0};
		for (idx_t f = 0; f < FIELD_COUNT && !lenient; f++) {
			if (!stamp[f] || (week_date && (f == YEAR || f == MONTH || f == DAY)) ||
			    (julian_leap_day && (f == MONTH || f == DAY || f == DOY || f == DOW))) {
				continue;
			}
			if (actual[f] != value[f] && !(f == DOW && actual[f] % 7 == value[f] % 7)) {
				return false;
			}
		}
		int64_t shift = zone_mode == ZoneMode::APPLY && zone.has_offset ? zone.offset_seconds : 0;
		if (zone_mode == ZoneMode::REPORT && zone_text) {
			*zone_text = ZoneText(zone);
		}
		int64_t micros = ((hour * 60 + value[MINUTE]) * 60 + value[SECOND] - shift) *
		                     Interval::MICROS_PER_SEC +
		                 value[MILLIS] * Interval::MICROS_PER_MSEC;
		result = timestamp_t(Timestamp::FromDatetime(date, dtime_t(0)).value + micros);
		return true;
	};
	if (!resolve()) {
		return false;
	}
	if (ambiguous_year) {
		date_t now_date;
		dtime_t now_time;
		Timestamp::Convert(century_start, now_date, now_time);
		int32_t y, m, d;
		Date::Convert(now_date, y, m, d);
		auto start_date = Date::FromDate(y - 80, m, MinValue(d, Date::MonthDays(y - 80, m)));
		auto start = Timestamp::FromDatetime(start_date, now_time);
		if (result < start) {
			value[YEAR] += 100;
			return resolve();
		}
	}
	return true;
}

//! A datetime pattern compiled for both parsers, cached per thread for the last pattern seen (the pattern is almost
//! always constant)
struct CompiledPattern {
	string pattern;
	//! java.time (CORRECTED / EXCEPTION)
	vector<PatternToken> tokens;
	//! the new formatter's IllegalArgumentException for formatting / parsing with the pattern ("" if valid)
	string format_error;
	string parse_error;
	//! java.text.SimpleDateFormat (LEGACY, and EXCEPTION's check)
	vector<PatternToken> legacy_tokens;
	string legacy_error;
	//! a fixed pattern with a field of the time of day
	bool fixed_time = false;
	//! a pattern of fixed-width numbers (see FixedPattern): for reading, for writing
	bool fixed = false;
	bool fixed_format = false;
	idx_t fixed_length = 0;
};

//! Whether the pattern is yyyy, MM and dd, then HH, mm, ss and S.. (up to 6) in that order as far as given, separated by
//! literals without digits or adjacent: each field has one width and one position, so text of the pattern's length
//! is read, and a year of 4 digits is written, digit by digit (almost every pattern in use). Everything else, and any
//! text such a read does not accept, takes the general parser, which also knows why it fails. A date is read only when
//! the pattern is `complete` (yyyy, MM and dd); any part of it can be written.
bool FixedPattern(const vector<PatternToken> &tokens, idx_t &length, bool &complete) {
	static const char TIME[] = "HmsS";
	idx_t time = 0;
	bool year = false, month = false, day = false;
	length = 0;
	for (idx_t i = 0; i < tokens.size(); i++) {
		auto &t = tokens[i];
		if (t.letter == 0) {
			for (auto c : t.literal) {
				if (StringUtil::CharacterIsDigit(c)) {
					return false;
				}
			}
			length += t.literal.size();
			continue;
		}
		bool ok;
		if (t.letter == 'y') {
			ok = !year && t.count == 4;
			year = true;
		} else if (t.letter == 'M') {
			ok = !month && t.count == 2;
			month = true;
		} else if (t.letter == 'd') {
			ok = !day && t.count == 2;
			day = true;
		} else if (t.letter == 'S') {
			// (after a literal: next to a number its digits would be the number's)
			ok = time == 3 && t.count <= 6 && tokens[i - 1].letter == 0 && !tokens[i - 1].literal.empty();
			time++;
		} else {
			ok = time < 3 && t.letter == TIME[time] && t.count == 2;
			time++;
		}
		if (!ok) {
			return false;
		}
		length += t.count;
	}
	complete = year && month && day;
	return true;
}

bool ParseFixed(string_t text, const CompiledPattern &p, timestamp_t &result) {
	if (text.GetSize() != p.fixed_length) {
		return false;
	}
	auto data = text.GetData();
	int64_t year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0, micros = 0;
	for (auto &t : p.tokens) {
		if (t.letter == 0) {
			if (memcmp(data, t.literal.data(), t.literal.size()) != 0) {
				return false;
			}
			data += t.literal.size();
			continue;
		}
		int64_t value = 0;
		for (idx_t i = 0; i < t.count; i++) {
			auto digit = uint8_t(data[i] - '0');
			if (digit > 9) {
				return false;
			}
			value = value * 10 + digit;
		}
		data += t.count;
		switch (t.letter) {
		case 'y':
			year = value;
			break;
		case 'M':
			month = value;
			break;
		case 'd':
			day = value;
			break;
		case 'H':
			hour = value;
			break;
		case 'm':
			minute = value;
			break;
		case 's':
			second = value;
			break;
		default:
			for (idx_t i = t.count; i < 6; i++) {
				value *= 10;
			}
			micros = value;
			break;
		}
	}
	date_t date;
	if (year < 1 || hour > 23 || minute > 59 || second > 59 ||
	    !Date::TryFromDate(int32_t(year), int32_t(month), int32_t(day), date)) {
		return false;
	}
	result = timestamp_t(int64_t(date.days) * Interval::MICROS_PER_DAY + hour * Interval::MICROS_PER_HOUR +
	                     minute * Interval::MICROS_PER_MINUTE + second * Interval::MICROS_PER_SEC + micros);
	return true;
}

//! writes fixed_length bytes; false (nothing written) for a year that does not have 4 digits
bool FormatFixed(timestamp_t ts, const CompiledPattern &p, char *data) {
	// the days before 0001-01-01 and after 9999-12-31 have no 4-digit year (nor have the infinities)
	constexpr int64_t FIRST_DAY = -719162, LAST_DAY = 2932896;
	if (ts.value < FIRST_DAY * Interval::MICROS_PER_DAY || ts.value >= (LAST_DAY + 1) * Interval::MICROS_PER_DAY) {
		return false;
	}
	auto since_first = uint64_t(ts.value - FIRST_DAY * Interval::MICROS_PER_DAY);
	auto days = uint32_t(since_first / uint64_t(Interval::MICROS_PER_DAY));
	// the proleptic Gregorian date of `days` after 0001-01-01, in years that start in March (day 306 of year 0)
	uint32_t z = days + 306;
	uint32_t era = z / 146097;
	uint32_t day_of_era = z % 146097;
	uint32_t year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
	uint32_t day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
	uint32_t march_month = (5 * day_of_year + 2) / 153;
	int32_t day = int32_t(day_of_year - (153 * march_month + 2) / 5 + 1);
	int32_t month = int32_t(march_month < 10 ? march_month + 3 : march_month - 9);
	int32_t year = int32_t(year_of_era + era * 400 + (month <= 2 ? 1 : 0));
	int32_t hour = 0, minute = 0, second = 0, micros = 0;
	if (p.fixed_time) {
		auto rest = since_first % uint64_t(Interval::MICROS_PER_DAY);
		micros = int32_t(rest % 1000000);
		auto seconds = uint32_t(rest / 1000000);
		hour = int32_t(seconds / 3600);
		minute = int32_t(seconds / 60 % 60);
		second = int32_t(seconds % 60);
	}
	for (auto &t : p.tokens) {
		if (t.letter == 0) {
			memcpy(data, t.literal.data(), t.literal.size());
			data += t.literal.size();
			continue;
		}
		int32_t value;
		switch (t.letter) {
		case 'y':
			value = year;
			break;
		case 'M':
			value = month;
			break;
		case 'd':
			value = day;
			break;
		case 'H':
			value = hour;
			break;
		case 'm':
			value = minute;
			break;
		case 's':
			value = second;
			break;
		default:
			value = micros;
			for (idx_t i = t.count; i < 6; i++) {
				value /= 10;
			}
			break;
		}
		for (idx_t i = t.count; i > 0; i--) {
			data[i - 1] = char('0' + value % 10);
			value /= 10;
		}
		data += t.count;
	}
	return true;
}

const CompiledPattern &CachedPattern(const string_t &fmt) {
	static thread_local CompiledPattern compiled;
	static thread_local bool valid = false;
	if (!valid || compiled.pattern.size() != fmt.GetSize() ||
	    memcmp(compiled.pattern.data(), fmt.GetData(), fmt.GetSize()) != 0) {
		valid = false;
		compiled.pattern = fmt.GetString();
		compiled.tokens = ParsePattern(compiled.pattern);
		compiled.format_error = NewPatternError(compiled.pattern, false);
		compiled.parse_error = NewPatternError(compiled.pattern, true);
		compiled.legacy_error.clear();
		compiled.legacy_tokens = ParseLegacyPattern(compiled.pattern, compiled.legacy_error);
		bool complete = false;
		compiled.fixed_format = compiled.format_error.empty() && compiled.parse_error.empty() &&
		                        FixedPattern(compiled.tokens, compiled.fixed_length, complete);
		compiled.fixed = compiled.fixed_format && complete;
		compiled.fixed_time = false;
		for (auto &token : compiled.tokens) {
			compiled.fixed_time |= token.letter != 0 && token.letter != 'y' && token.letter != 'M' && token.letter != 'd';
		}
		valid = true;
	}
	return compiled;
}

enum class TimeParserPolicy : uint8_t { EXCEPTION, CORRECTED, LEGACY };

//! spark.sql.legacy.timeParserPolicy of the connection
TimeParserPolicy GetTimeParserPolicy(ClientContext &context) {
	auto value = SparkConfGet(context, "spark.sql.legacy.timeParserPolicy");
	if (StringUtil::CIEquals(value, "LEGACY")) {
		return TimeParserPolicy::LEGACY;
	}
	return StringUtil::CIEquals(value, "CORRECTED") ? TimeParserPolicy::CORRECTED : TimeParserPolicy::EXCEPTION;
}

//! Spark's error for a pattern the policy's formatter rejects: under CORRECTED / EXCEPTION a pattern only the legacy
//! formatter accepts is DATETIME_PATTERN_RECOGNITION, any other the formatter's IllegalArgumentException
void CheckPattern(const CompiledPattern &p, TimeParserPolicy policy, bool parsing, bool ntz = false) {
	if (policy == TimeParserPolicy::LEGACY) {
		if (!p.legacy_error.empty()) {
			throw InvalidInputException(p.legacy_error);
		}
		return;
	}
	auto &error = parsing ? p.parse_error : p.format_error;
	if (error.empty()) {
		return;
	}
	if (ntz) {
		// TIMESTAMP_NTZ formatters never consult the legacy one
		throw InvalidInputException("[_LEGACY_ERROR_TEMP_2130] Fail to recognize '" + p.pattern +
		                            "' pattern in the DateTimeFormatter. You can form a valid datetime pattern with the "
		                            "guide from 'https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html'");
	}
	if (p.legacy_error.empty()) {
		throw InvalidInputException(
		    "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION] You may get a different result due to "
		    "the upgrading to Spark >= 3.0:\nFail to recognize '" +
		    p.pattern +
		    "' pattern in the DateTimeFormatter. 1) You can set \"spark.sql.legacy.timeParserPolicy\" to \"LEGACY\" "
		    "to restore the behavior before Spark 3.0. 2) You can form a valid datetime pattern with the guide from "
		    "'https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html'.");
	}
	throw InvalidInputException(error);
}

//! date_format / from_unixtime / to_csv: java.time formatting, or SimpleDateFormat's under LEGACY
void FormatWithPolicy(timestamp_t ts, const CompiledPattern &p, TimeParserPolicy policy, string &out,
                      const FormatZone *zone = nullptr) {
	CheckPattern(p, policy, false);
	if (policy == TimeParserPolicy::LEGACY) {
		FormatLegacyTimestamp(ts, p.legacy_tokens, out, zone);
	} else if (!FormatTimestamp(ts, p.tokens, out, zone)) {
		throw InvalidInputException("Unsupported datetime pattern: %s", p.pattern);
	}
}

void FormatDatetimeKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto policy = GetTimeParserPolicy(state.GetContext());
	BinaryExecutor::Execute<timestamp_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](timestamp_t ts, string_t fmt) -> optional<string_t> {
		    if (ts == timestamp_t::infinity() || ts == timestamp_t::ninfinity()) {
			    return optional<string_t>();
		    }
		    auto &pattern = CachedPattern(fmt);
		    if (pattern.fixed_format && policy != TimeParserPolicy::LEGACY) {
			    auto text = StringVector::EmptyString(result, pattern.fixed_length);
			    if (FormatFixed(ts, pattern, text.GetDataWriteable())) {
				    text.Finalize();
				    return text;
			    }
		    }
		    static thread_local string out;
		    out.clear();
		    FormatWithPolicy(ts, pattern, policy, out);
		    return StringVector::AddString(result, out);
	    });
}

void FormatDatetimeZoneKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto policy = GetTimeParserPolicy(state.GetContext());
	// (timestamp, pattern, zone id, offset seconds, zone abbreviation)
	UnifiedVectorFormat f0, f1, f2, f3, f4;
	args.data[0].ToUnifiedFormat(f0);
	args.data[1].ToUnifiedFormat(f1);
	args.data[2].ToUnifiedFormat(f2);
	args.data[3].ToUnifiedFormat(f3);
	args.data[4].ToUnifiedFormat(f4);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out_data = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		auto i0 = f0.sel->get_index(i), i1 = f1.sel->get_index(i), i2 = f2.sel->get_index(i), i3 = f3.sel->get_index(i),
		     i4 = f4.sel->get_index(i);
		if (!f0.validity.RowIsValid(i0) || !f1.validity.RowIsValid(i1)) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		auto ts = UnifiedVectorFormat::GetData<timestamp_t>(f0)[i0];
		auto fmt = UnifiedVectorFormat::GetData<string_t>(f1)[i1];
		FormatZone zone;
		if (f2.validity.RowIsValid(i2)) {
			zone.id = UnifiedVectorFormat::GetData<string_t>(f2)[i2].GetString();
		}
		zone.offset = f3.validity.RowIsValid(i3) ? UnifiedVectorFormat::GetData<int32_t>(f3)[i3] : 0;
		if (f4.validity.RowIsValid(i4)) {
			zone.abbreviation = UnifiedVectorFormat::GetData<string_t>(f4)[i4].GetString();
		}
		static thread_local string out;
		out.clear();
		FormatWithPolicy(ts, CachedPattern(fmt), policy, out, &zone);
		out_data[i] = StringVector::AddString(result, out);
	}
}

//! parse_datetime(string, pattern[, flags]): to_date / to_timestamp / unix_timestamp / try_to_timestamp and the
//! dateFormat / timestampFormat of from_json / from_csv under spark.sql.legacy.timeParserPolicy. Flags: 1 = a string
//! neither parser reads raises CANNOT_PARSE_TIMESTAMP under ANSI (not try_to_timestamp, from_json), 2 = TIMESTAMP_NTZ
//! (Spark never uses the legacy parser for it), 4 = the legacy parser is the lenient FastDateFormat of the JSON and
//! CSV readers (the two-argument form) instead of a non-lenient SimpleDateFormat
//! the per-call settings of ParseDatetimeText, computed once per vector (not per row)
struct ParseDatetimeOptions {
	TimeParserPolicy policy;
	bool ansi;
	bool lenient;
	bool reject_zone;
	ZoneMode zone_mode;
	bool ntz;
	int32_t flags;
	//! the pattern of the previous row, whose CheckPattern already passed
	bool has_last = false;
	string_t last_fmt;
	const CompiledPattern *last_pattern = nullptr;
	//! the JSON / CSV readers (lenient): the previous row's pattern is one the formatter rejects without an error class
	bool last_rejected = false;

	ParseDatetimeOptions(ClientContext &context, int32_t flags_p) : flags(flags_p) {
		policy = GetTimeParserPolicy(context);
		ansi = (flags & 1) && SparkAnsiEnabled(context);
		lenient = flags & 4;
		// flag 16: a zone in the text is not a TIMESTAMP_NTZ value of from_json / from_csv (NULL)
		reject_zone = flags & 16;
		ntz = flags & 2;
		zone_mode = ntz ? (reject_zone ? ZoneMode::REPORT : ZoneMode::IGNORE) : (flags & 8) ? ZoneMode::REPORT : ZoneMode::APPLY;
		if (ntz && policy == TimeParserPolicy::LEGACY) {
			policy = TimeParserPolicy::CORRECTED;
		}
	}
};

bool ParseDatetimeText(ParseDatetimeOptions &o, string_t input, string_t fmt, timestamp_t &ts) {
	auto policy = o.policy;
	auto flags = o.flags;
	auto ansi = o.ansi;
	auto lenient = o.lenient;
	auto reject_zone = o.reject_zone;
	auto zone_mode = o.zone_mode;
	const CompiledPattern *pp;
	if (o.has_last && o.last_fmt == fmt) {
		pp = o.last_pattern;
	} else {
		pp = &CachedPattern(fmt);
		// the JSON / CSV readers build the formatter per record: a pattern it rejects with a plain
		// IllegalArgumentException (Illegal pattern character: Q) fails each value, as one that does not match (null,
		// the record malformed under FAILFAST; Spark expert, live 3.5.10). The classed errors (a pattern only the legacy
		// formatter takes: DATETIME_PATTERN_RECOGNITION; TIMESTAMP_NTZ) and the LEGACY policy still raise.
		o.last_rejected = lenient && policy != TimeParserPolicy::LEGACY && !o.ntz && !pp->parse_error.empty() &&
		                  !pp->legacy_error.empty();
		if (!o.last_rejected) {
			CheckPattern(*pp, policy, true, o.ntz);
		}
		o.has_last = true;
		o.last_fmt = fmt;
		o.last_pattern = pp;
	}
	if (o.last_rejected) {
		return false;
	}
	auto &p = *pp;
	if (p.fixed && policy != TimeParserPolicy::LEGACY && ParseFixed(input, p, ts)) {
		return true;
	}
	auto text = input.GetString();
	string zone_text;
	if (policy == TimeParserPolicy::LEGACY) {
		if (ParseLegacyTimestamp(text, p.legacy_tokens, ts, lenient, zone_mode)) {
			return true;
		}
		if (ansi) {
			throw InvalidInputException("[CANNOT_PARSE_TIMESTAMP] Unparseable date: \"" + text +
			                            "\". If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass "
			                            "this error.");
		}
		return false;
	}
	ParseFailure failure;
	if (ParseTimestamp(text, p.tokens, ts, &failure, zone_mode, reject_zone ? &zone_text : nullptr)) {
		return !(reject_zone && !zone_text.empty());
	}
	timestamp_t legacy;
	if (policy == TimeParserPolicy::EXCEPTION && flags != 6 && p.legacy_error.empty() &&
	    ParseLegacyTimestamp(text, p.legacy_tokens, legacy, lenient, ZoneMode::IGNORE)) {
		throw InvalidInputException(
		    "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER] You may get a different result "
		    "due to the upgrading to Spark >= 3.0:\nFail to parse '" +
		    text +
		    "' in the new parser. You can set \"spark.sql.legacy.timeParserPolicy\" to \"LEGACY\" to restore "
		    "the behavior before Spark 3.0, or set to \"CORRECTED\" and treat it as an invalid datetime string.");
	}
	if (ansi) {
		string reason;
		switch (failure.kind) {
		case ParseFailure::Kind::AT_INDEX:
			reason = " at index " + to_string(failure.index);
			break;
		case ParseFailure::Kind::UNPARSED:
			reason = ", unparsed text found at index " + to_string(failure.index);
			break;
		default:
			reason = ": Invalid date";
			break;
		}
		throw InvalidInputException("[CANNOT_PARSE_TIMESTAMP] Text '" + text + "' could not be parsed" + reason +
		                            ". If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this "
		                            "error.");
	}
	return false;
}

void ParseDatetimeKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	int32_t flags = 4;
	if (args.ColumnCount() > 2) {
		auto flag_value = args.data[2].GetValue(0);
		flags = flag_value.IsNull() ? 0 : flag_value.GetValue<int32_t>();
	}
	ParseDatetimeOptions options(context, flags);
	BinaryExecutor::Execute<string_t, string_t, timestamp_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t input, string_t fmt) -> optional<timestamp_t> {
		    timestamp_t ts;
		    if (ParseDatetimeText(options, input, fmt, ts)) {
			    return ts;
		    }
		    return optional<timestamp_t>();
	    });
}

//! parse_zone(string, pattern): the zone the zone letters of the pattern read from the string, for DuckDB's timezone()
//! (a region id, or GMT+hh:mm); NULL when the text has none or does not parse. BindParseWithFormat converts with it.
void ParseZoneKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto policy = GetTimeParserPolicy(state.GetContext());
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    args.data[0], args.data[1], result, args.size(), [&](string_t input, string_t fmt) -> optional<string_t> {
		    auto &p = CachedPattern(fmt);
		    auto text = input.GetString();
		    timestamp_t ts;
		    string zone;
		    bool ok;
		    if (policy == TimeParserPolicy::LEGACY) {
			    ok = p.legacy_error.empty() &&
			         ParseLegacyTimestamp(text, p.legacy_tokens, ts, true, ZoneMode::REPORT, &zone);
		    } else {
			    ok = p.parse_error.empty() &&
			         ParseTimestamp(text, p.tokens, ts, nullptr, ZoneMode::REPORT, &zone);
		    }
		    if (!ok || zone.empty()) {
			    return optional<string_t>();
		    }
		    return StringVector::AddString(result, zone);
	    });
}

//! java.time's message for a date that does not exist (LocalDate.of), "" when the date is valid
string InvalidDateMessage(int64_t year, int64_t month, int64_t day) {
	if (year < -999999999 || year > 999999999) {
		return "Invalid value for Year (valid values -999999999 - 999999999): " + to_string(year);
	}
	if (month < 1 || month > 12) {
		return "Invalid value for MonthOfYear (valid values 1 - 12): " + to_string(month);
	}
	if (day < 1 || day > 31) {
		return "Invalid value for DayOfMonth (valid values 1 - 28/31): " + to_string(day);
	}
	// the proleptic Gregorian calendar of java.time
	bool leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
	static const int DAYS[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
	int64_t max_day = month == 2 && leap ? 29 : DAYS[month - 1];
	if (day <= max_day) {
		return string();
	}
	if (day == 29) {
		return "Invalid date 'February 29' as '" + to_string(year) + "' is not a leap year";
	}
	static const char *const NAMES[] = {"JANUARY", "FEBRUARY", "MARCH",     "APRIL",   "MAY",      "JUNE",
	                                    "JULY",    "AUGUST",   "SEPTEMBER", "OCTOBER", "NOVEMBER", "DECEMBER"};
	return string("Invalid date '") + NAMES[month - 1] + " " + to_string(day) + "'";
}

//! Spark's ansiDateTimeError: the java.time message under spark.sql.ansi.enabled, which make_date, make_timestamp and
//! next_day otherwise answer with NULL
[[noreturn]] void ThrowAnsiDatetimeError(const string &message) {
	throw InvalidInputException("[_LEGACY_ERROR_TEMP_2000] %s. If necessary set \"spark.sql.ansi.enabled\" to false to "
	                            "bypass this error.",
	                            message);
}

//! make_date_checked(y, m, d): the date, NULL for one that does not exist, or the error under ANSI. One fallible kernel
//! (no CASE / TRY around it) so that constant folding of a branch that is never taken cannot raise
void MakeDateCheckedKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	bool ansi = SparkAnsiEnabled(state.GetContext());
	TernaryExecutor::Execute<int64_t, int64_t, int64_t, date_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(),
	    [&](int64_t y, int64_t m, int64_t d) -> optional<date_t> {
		    auto message = InvalidDateMessage(y, m, d);
		    date_t date;
		    if (message.empty() && y >= -5877641 && y <= 5881580 && Date::TryFromDate(int32_t(y), int32_t(m), int32_t(d), date)) {
			    return date;
		    }
		    if (ansi && !message.empty()) {
			    ThrowAnsiDatetimeError(message);
		    }
		    return optional<date_t>();
	    });
}

//! The microseconds of MakeTimestamp's DECIMAL(16, 6) seconds as Spark reads them: secAndMicros.toUnscaledLong.toInt,
//! the low 32 bits of the unscaled value (only values of up to 8 digits are meant, larger ones wrap: -2147483648
//! seconds read as 0)
static int64_t SparkSecondMicros(int64_t unscaled) {
	return int64_t(int32_t(uint32_t(uint64_t(unscaled))));
}

//! make_timestamp_checked(y, mo, d, h, mi, sec): the timestamp for fields LocalDateTime.of accepts (Spark's MakeTimestamp: second 60
//! with a zero fraction is the next minute, with a fraction INVALID_FRACTION_OF_SECOND); otherwise NULL, or the error
//! under ANSI
void MakeTimestampCheckedKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	bool ansi = SparkAnsiEnabled(state.GetContext());
	UnifiedVectorFormat formats[6];
	for (idx_t c = 0; c < 6; c++) {
		args.data[c].ToUnifiedFormat(formats[c]);
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<timestamp_t>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		bool is_null = false;
		for (idx_t c = 0; c < 6; c++) {
			is_null = is_null || !formats[c].validity.RowIsValid(formats[c].sel->get_index(i));
		}
		if (is_null) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		int64_t v[5];
		for (idx_t c = 0; c < 5; c++) {
			v[c] = UnifiedVectorFormat::GetData<int64_t>(formats[c])[formats[c].sel->get_index(i)];
		}
		// the seconds are a DECIMAL(16, 6): the stored int64 is the unscaled microseconds
		int64_t sec_micros = SparkSecondMicros(UnifiedVectorFormat::GetData<int64_t>(formats[5])[formats[5].sel->get_index(i)]);
		string message;
		bool fraction_error = false;
		{
			int64_t seconds = sec_micros / 1000000 - (sec_micros % 1000000 < 0 ? 1 : 0);
			int64_t fraction = sec_micros - seconds * 1000000;
			if (seconds == 60 && fraction != 0) {
				fraction_error = true;
			} else {
				message = InvalidDateMessage(v[0], v[1], v[2]);
				if (message.empty() && (v[3] < 0 || v[3] > 23)) {
					message = "Invalid value for HourOfDay (valid values 0 - 23): " + to_string(v[3]);
				} else if (message.empty() && (v[4] < 0 || v[4] > 59)) {
					message = "Invalid value for MinuteOfHour (valid values 0 - 59): " + to_string(v[4]);
				} else if (message.empty() && (seconds < 0 || seconds > 60)) {
					message = "Invalid value for SecondOfMinute (valid values 0 - 59): " + to_string(seconds);
				}
			}
		}
		if (!fraction_error && message.empty()) {
			date_t date;
			if (v[0] >= -290000 && v[0] <= 290000 && Date::TryFromDate(int32_t(v[0]), int32_t(v[1]), int32_t(v[2]), date)) {
				out[i] = timestamp_t(int64_t(date.days) * Interval::MICROS_PER_DAY + v[3] * Interval::MICROS_PER_HOUR +
				                     v[4] * Interval::MICROS_PER_MINUTE + sec_micros);
				continue;
			}
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		if (ansi && fraction_error) {
			throw InvalidInputException("[INVALID_FRACTION_OF_SECOND] The fraction of sec must be zero. Valid range is "
			                            "[0, 60]. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass "
			                            "this error.");
		}
		if (ansi) {
			ThrowAnsiDatetimeError(message);
		}
		FlatVector::ValidityMutable(result).SetInvalid(i);
	}
}

//! next_day_text(d, w): the first date after d on the day of week named by w (MO / MON / MONDAY, any case, no
//! trimming); NULL for another name, an error under ANSI (only for a non-NULL date, like Spark)
void NextDayTextKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	bool ansi = SparkAnsiEnabled(state.GetContext());
	BinaryExecutor::Execute<date_t, string_t, date_t>(
	    args.data[0], args.data[1], result, args.size(), [&](date_t d, string_t name) -> optional<date_t> {
		    static const char *const NAMES[7][3] = {{"MO", "MON", "MONDAY"},   {"TU", "TUE", "TUESDAY"},
		                                            {"WE", "WED", "WEDNESDAY"}, {"TH", "THU", "THURSDAY"},
		                                            {"FR", "FRI", "FRIDAY"},   {"SA", "SAT", "SATURDAY"},
		                                            {"SU", "SUN", "SUNDAY"}};
		    auto text = name.GetString();
		    int dow = 0;
		    for (int k = 0; k < 7 && !dow; k++) {
			    for (auto candidate : NAMES[k]) {
				    if (StringUtil::CIEquals(text, candidate)) {
					    dow = k + 1;
					    break;
				    }
			    }
		    }
		    if (!dow) {
			    if (ansi) {
				    ThrowAnsiDatetimeError("Illegal input for day of week: " + text);
			    }
			    return optional<date_t>();
		    }
		    if (d == date_t::infinity() || d == date_t::ninfinity()) {
			    return d;
		    }
		    auto days = (dow - Date::ExtractISODayOfTheWeek(d) + 6) % 7 + 1;
		    return date_t(d.days + days);
	    });
}

//! last_day(d): DateTimeUtils.getLastDayOfMonth adds the days left in the month as a Java int, unchecked, so in July
//! 5881580 (the last month of Spark's int range) it wraps to a date in -5877641 (live 3.5.10: last_day of
//! date_from_unix_date(2147483647) is -5877641-07-12, unix_date -2147483629). DuckDB's last_day raised Date out of
//! range there (differential seed 9149). A wrapped day DuckDB cannot hold (its infinities) stays that error
void LastDayKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<date_t, date_t>(args.data[0], result, args.size(), [](date_t d) {
		if (!d.IsFinite()) {
			return d;
		}
		int32_t year, month, day;
		Date::Convert(d, year, month, day);
		auto last = int64_t(d.days) + (Date::MonthDays(year, month) - day);
		auto wrapped = int32_t(uint32_t(uint64_t(last)));
		date_t out(wrapped);
		if (!out.IsFinite() || wrapped == NumericLimits<int32_t>::Minimum()) {
			throw OutOfRangeException("Date out of range");
		}
		return out;
	});
}

//! months_between(t1, t2, roundOff) following Spark's DateTimeUtils.monthsBetween. The time of day is the seconds
//! elapsed since the local midnight (micros - daysToMicros(date, zone)): on a day the session zone changes its offset
//! that is the wall clock less the change, the optional `shift1` / `shift2` (seconds; 0 in a UTC session)
double MonthsBetween(timestamp_t t1, timestamp_t t2, bool round_off, int64_t shift1, int64_t shift2) {
	date_t d1, d2;
	dtime_t tm1, tm2;
	Timestamp::Convert(t1, d1, tm1);
	Timestamp::Convert(t2, d2, tm2);
	int32_t y1, m1, day1, y2, m2, day2;
	Date::Convert(d1, y1, m1, day1);
	Date::Convert(d2, y2, m2, day2);
	int64_t months = int64_t(y1 - y2) * 12 + (m1 - m2);
	bool last1 = day1 == Date::MonthDays(y1, m1);
	bool last2 = day2 == Date::MonthDays(y2, m2);
	if (day1 == day2 || (last1 && last2)) {
		return double(months);
	}
	// Spark counts the time of day in whole seconds (MICROSECONDS.toSeconds truncates) and the difference as a
	// long, then rounds with Math.round (floor(x + 0.5))
	int64_t seconds_diff = int64_t(day1 - day2) * 86400 + (tm1.value / Interval::MICROS_PER_SEC - shift1) -
	                       (tm2.value / Interval::MICROS_PER_SEC - shift2);
	double diff = double(months) + double(seconds_diff) / double(31 * 86400);
	if (round_off) {
		return std::floor(diff * 1e8 + 0.5) / 1e8;
	}
	return diff;
}

void MonthsBetweenKernel(DataChunk &args, ExpressionState &, Vector &result) {
	if (args.ColumnCount() == 3) {
		TernaryExecutor::Execute<timestamp_t, timestamp_t, bool, double>(
		    args.data[0], args.data[1], args.data[2], result,
		    [](timestamp_t t1, timestamp_t t2, bool round_off) { return MonthsBetween(t1, t2, round_off, 0, 0); });
		return;
	}
	// (t1, t2, roundOff, shift1, shift2)
	UnifiedVectorFormat f[5];
	for (idx_t c = 0; c < 5; c++) {
		args.data[c].ToUnifiedFormat(f[c]);
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<double>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		idx_t idx[5];
		bool valid = true;
		for (idx_t c = 0; c < 3; c++) {
			idx[c] = f[c].sel->get_index(i);
			valid = valid && f[c].validity.RowIsValid(idx[c]);
		}
		if (!valid) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		int64_t shift[2] = {0, 0};
		for (idx_t c = 3; c < 5; c++) {
			idx[c] = f[c].sel->get_index(i);
			if (f[c].validity.RowIsValid(idx[c])) {
				shift[c - 3] = UnifiedVectorFormat::GetData<int32_t>(f[c])[idx[c]];
			}
		}
		out[i] = MonthsBetween(UnifiedVectorFormat::GetData<timestamp_t>(f[0])[idx[0]],
		                       UnifiedVectorFormat::GetData<timestamp_t>(f[1])[idx[1]],
		                       UnifiedVectorFormat::GetData<bool>(f[2])[idx[2]], shift[0], shift[1]);
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

} // namespace

bool SparkZoneIdCaseMismatch(const string &id) {
	// built once: the exact ids, and the lower-cased ids (JDK ids and the short ids) that only differ by case
	struct Ids {
		unordered_set<string> exact, lowered;
		Ids() {
			for (idx_t i = 0; i < ZONE_ROW_COUNT; i++) {
				exact.insert(ZONE_NAME_ROWS[i].id);
				lowered.insert(StringUtil::Lower(ZONE_NAME_ROWS[i].id));
			}
			for (auto short_id : {"ACT", "AET", "AGT", "ART", "AST", "BET", "BST", "CAT", "CNT", "CST", "CTT", "EAT",
			                      "ECT", "IET", "IST", "JST", "MIT", "NET", "NST", "PLT", "PNT", "PRT", "PST", "SST",
			                      "VST", "EST", "MST", "HST"}) {
				lowered.insert(StringUtil::Lower(short_id));
			}
		}
	};
	static const Ids ids;
	if (ids.exact.count(id)) {
		return false;
	}
	if (ids.lowered.count(StringUtil::Lower(id))) {
		return true;
	}
	// the offset prefixes are case-sensitive in ZoneId.of too (gmt+5 is a region id there)
	for (auto prefix : {"UTC", "GMT", "UT"}) {
		auto length = strlen(prefix);
		if (id.size() > length && StringUtil::CIEquals(id.substr(0, length), prefix) &&
		    (id[length] == '+' || id[length] == '-')) {
			return true;
		}
	}
	return false;
}

string FormatDatetimeValue(timestamp_t ts, const string &pattern) {
	string out;
	if (!FormatTimestamp(ts, ParsePattern(pattern), out)) {
		throw InvalidInputException("Unsupported datetime pattern: %s", pattern);
	}
	return out;
}

void RegisterSparkDatetime(ExtensionLoader &loader) {
	RegisterFallible(loader, ScalarFunction(Identifier("format_datetime"), {LogicalType::TIMESTAMP, LogicalType::VARCHAR},
	                                       LogicalType::VARCHAR, FormatDatetimeKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("format_datetime_zone"),
	                                       {LogicalType::TIMESTAMP, LogicalType::VARCHAR, LogicalType::VARCHAR,
	                                        LogicalType::INTEGER, LogicalType::VARCHAR},
	                                       LogicalType::VARCHAR, FormatDatetimeZoneKernel));
	ScalarFunctionSet parse_datetime(Identifier("parse_datetime"));
	ScalarFunction parse2({LogicalType::VARCHAR, LogicalType::VARCHAR}, LogicalType::TIMESTAMP, ParseDatetimeKernel);
	ScalarFunction parse3({LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::INTEGER}, LogicalType::TIMESTAMP,
	                      ParseDatetimeKernel);
	parse2.SetFallible();
	parse3.SetFallible();
	parse_datetime.AddFunction(parse2);
	parse_datetime.AddFunction(parse3);
	loader.RegisterFunction(parse_datetime);
	RegisterFallible(loader, ScalarFunction(Identifier("parse_zone"), {LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                       LogicalType::VARCHAR, ParseZoneKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("make_date_checked"),
	                                       {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                                       LogicalType::DATE, MakeDateCheckedKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("make_timestamp_checked"),
	                                       {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT,
	                                        LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::DECIMAL(16, 6)},
	                                       LogicalType::TIMESTAMP, MakeTimestampCheckedKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("next_day_text"), {LogicalType::DATE, LogicalType::VARCHAR},
	                                       LogicalType::DATE, NextDayTextKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("last_day_impl"), {LogicalType::DATE}, LogicalType::DATE,
	                                       LastDayKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("months_between_impl"),
	                                       {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP, LogicalType::BOOLEAN},
	                                       LogicalType::DOUBLE, MonthsBetweenKernel));
	RegisterFallible(loader, ScalarFunction(Identifier("months_between_impl"),
	                                       {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP, LogicalType::BOOLEAN,
	                                        LogicalType::INTEGER, LogicalType::INTEGER},
	                                       LogicalType::DOUBLE, MonthsBetweenKernel));
}

bool SparkParseDatetimeText(ClientContext &context, const string &text, const string &pattern, int32_t flags,
                            timestamp_t &result) {
	ParseDatetimeOptions options(context, flags);
	return ParseDatetimeText(options, string_t(text), string_t(pattern), result);
}

bool SparkLegacyPatternRejected(ClientContext &context, const string &pattern) {
	return !pattern.empty() && GetTimeParserPolicy(context) == TimeParserPolicy::LEGACY &&
	       !CachedPattern(string_t(pattern)).legacy_error.empty();
}

struct SparkDatetimeTextParser::State {
	State(ClientContext &context, int32_t flags) : options(context, flags) {
	}
	ParseDatetimeOptions options;
};

SparkDatetimeTextParser::SparkDatetimeTextParser(ClientContext &context, int32_t flags)
    : state(make_uniq<State>(context, flags)) {
}

SparkDatetimeTextParser::~SparkDatetimeTextParser() {
}

bool SparkDatetimeTextParser::Parse(const string &text, const string &pattern, timestamp_t &result) {
	return ParseDatetimeText(state->options, string_t(text), string_t(pattern), result);
}

//! A region zone id Java's ZoneId.of knows (exact spelling, e.g. America/New_York)
bool SparkIsRegionZoneId(const string &id, bool include_validation_only) {
	// a hash set built once: FindZoneRow scans the table, and this runs for every string with a zone suffix
	static const unordered_set<string> ids = [] {
		unordered_set<string> exact;
		for (idx_t i = 0; i < ZONE_ROW_COUNT; i++) {
			exact.insert(ZONE_NAME_ROWS[i].id);
		}
		return exact;
	}();
	if (ids.count(id)) {
		return true;
	}
	if (include_validation_only) {
		for (auto zone : ZONE_VALIDATION_ONLY_IDS) {
			if (zone == id) {
				return true;
			}
		}
	}
	return false;
}

} // namespace duckdb
