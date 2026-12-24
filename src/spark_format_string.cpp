// format_string / printf with java.util.Formatter semantics (system.spark.format_string_impl):
// NULL arguments print as "null", %f / %e / %g round the shortest decimal form HALF_UP like Java, %x of a negative
// number prints its two's complement in the width of the argument's type, %b prints false for NULL.

#include "spark_dialect.hpp"
#include "spark_round.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <cmath>
#include <cstdlib>

namespace duckdb {

//! (spark_library.cpp) the Java hashCode of a Spark value, or false for a type without one modelled
bool SparkJavaHashCodeOf(const Value &value, int32_t &out);

namespace {

//! a finite decimal number: 0.d1d2d3... written as digits with the scientific exponent of d1
struct Number {
	bool negative = false;
	string digits = "0";
	int exponent = 0;
};

void StripDigits(Number &n) {
	idx_t lead = 0;
	while (lead + 1 < n.digits.size() && n.digits[lead] == '0') {
		lead++;
		n.exponent--;
	}
	n.digits = n.digits.substr(lead);
	while (n.digits.size() > 1 && n.digits.back() == '0') {
		n.digits.pop_back();
	}
	if (n.digits == "0") {
		n.exponent = 0;
	}
}

//! the shortest digits that read back as the same double (what Double.toString / the Formatter work from)
Number NumberFromDouble(double d, bool is_float) {
	Number n;
	n.negative = std::signbit(d);
	d = std::fabs(d);
	if (d == 0) {
		return n;
	}
	char digits[32];
	int exponent;
	auto nd = is_float ? JavaDigits(float(d), digits, exponent) : JavaDigits(d, digits, exponent);
	n.exponent = exponent;
	n.digits = string(digits, nd);
	StripDigits(n);
	return n;
}

//! from the plain text of a decimal ("-123.450")
Number NumberFromDecimal(const string &text) {
	Number n;
	idx_t pos = 0;
	if (pos < text.size() && (text[pos] == '-' || text[pos] == '+')) {
		n.negative = text[pos] == '-';
		pos++;
	}
	string integral, fraction;
	bool seen_point = false;
	for (; pos < text.size(); pos++) {
		if (text[pos] == '.') {
			seen_point = true;
		} else {
			(seen_point ? fraction : integral) += text[pos];
		}
	}
	n.digits = integral + fraction;
	n.exponent = int(integral.size()) - 1;
	StripDigits(n);
	return n;
}

//! "999" + 1 -> "1000"
string IncrementDigits(string digits) {
	for (idx_t i = digits.size(); i-- > 0;) {
		if (digits[i] == '9') {
			digits[i] = '0';
		} else {
			digits[i]++;
			return digits;
		}
	}
	return "1" + digits;
}

//! integral and fractional digits, the fraction rounded HALF_UP to `precision` digits
void FixedParts(const Number &n, int precision, string &integral, string &fraction) {
	if (n.exponent >= 0) {
		string digits = n.digits;
		while (int(digits.size()) < n.exponent + 1) {
			digits += '0';
		}
		integral = digits.substr(0, n.exponent + 1);
		fraction = digits.substr(n.exponent + 1);
	} else {
		integral = "0";
		fraction = string(idx_t(-n.exponent - 1), '0') + n.digits;
	}
	if (int(fraction.size()) > precision) {
		bool round_up = fraction[precision] >= '5';
		fraction = fraction.substr(0, idx_t(precision));
		if (round_up) {
			auto all = IncrementDigits(integral + fraction);
			integral = all.substr(0, all.size() - fraction.size());
			fraction = all.substr(all.size() - fraction.size());
		}
	}
	while (int(fraction.size()) < precision) {
		fraction += '0';
	}
}

string Group(const string &integral) {
	string out;
	for (idx_t i = 0; i < integral.size(); i++) {
		if (i > 0 && (integral.size() - i) % 3 == 0) {
			out += ',';
		}
		out += integral[i];
	}
	return out;
}

//! digits rounded HALF_UP to `count` significant digits (padded with zeros); the exponent may grow
void SignificantDigits(const Number &n, int count, string &digits, int &exponent) {
	digits = n.digits;
	exponent = n.exponent;
	if (int(digits.size()) > count) {
		bool round_up = digits[idx_t(count)] >= '5';
		digits = digits.substr(0, idx_t(count));
		if (round_up) {
			auto bumped = IncrementDigits(digits);
			if (bumped.size() > digits.size()) {
				bumped.pop_back();
				exponent++;
			}
			digits = bumped;
		}
	}
	while (int(digits.size()) < count) {
		digits += '0';
	}
}

string Scientific(const Number &n, int precision, bool upper) {
	string digits;
	int exponent;
	SignificantDigits(n, precision + 1, digits, exponent);
	if (n.digits == "0") {
		exponent = 0;
	}
	string out = digits.substr(0, 1);
	if (precision > 0) {
		out += "." + digits.substr(1);
	}
	char tail[16];
	snprintf(tail, sizeof(tail), "%c%c%02d", upper ? 'E' : 'e', exponent < 0 ? '-' : '+', std::abs(exponent));
	return out + tail;
}

//! Java's Double.toString
string JavaDouble(double d, bool is_float) {
	if (std::isnan(d)) {
		return "NaN";
	}
	if (std::isinf(d)) {
		return d > 0 ? "Infinity" : "-Infinity";
	}
	auto n = NumberFromDouble(d, is_float);
	string sign = n.negative ? "-" : "";
	if (n.digits == "0") {
		return sign + "0.0";
	}
	if (n.exponent >= -3 && n.exponent < 7) {
		string integral, fraction;
		FixedParts(n, MaxValue<int>(1, int(n.digits.size()) - n.exponent - 1), integral, fraction);
		return sign + integral + "." + fraction;
	}
	string mantissa = n.digits.substr(0, 1) + "." + (n.digits.size() > 1 ? n.digits.substr(1) : "0");
	return sign + mantissa + "E" + std::to_string(n.exponent);
}

//! what Spark's formatter prints for %s: internal representations (dates are day numbers, timestamps microseconds)
string SparkToString(const Value &value) {
	if (value.IsNull()) {
		return "null";
	}
	auto &type = value.type();
	switch (type.id()) {
	case LogicalTypeId::DATE:
		return std::to_string(value.GetValue<int32_t>());
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return std::to_string(value.GetValue<int64_t>());
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::FLOAT:
		return JavaDouble(value.GetValue<double>(), type.id() == LogicalTypeId::FLOAT);
	case LogicalTypeId::DECIMAL:
		// the formatter gets Spark's Decimal, whose toString is BigDecimal.toString() (1E-7)
		return SparkDecimalString(value, false);
	case LogicalTypeId::LIST: {
		string out = "[";
		auto &children = ListValue::GetChildren(value);
		for (idx_t i = 0; i < children.size(); i++) {
			out += (i ? "," : "") + SparkToString(children[i]);
		}
		return out + "]";
	}
	case LogicalTypeId::STRUCT: {
		// an InternalRow: its field values in brackets
		string out = "[";
		auto &children = StructValue::GetChildren(value);
		for (idx_t i = 0; i < children.size(); i++) {
			out += (i ? "," : "") + SparkToString(children[i]);
		}
		return out + "]";
	}
	case LogicalTypeId::MAP: {
		// ArrayBasedMapData.toString: the key and value arrays
		string keys = "[", values = "[";
		auto &entries = ListValue::GetChildren(value);
		for (idx_t i = 0; i < entries.size(); i++) {
			auto &kv = StructValue::GetChildren(entries[i]);
			keys += (i ? "," : "") + SparkToString(kv[0]);
			values += (i ? "," : "") + SparkToString(kv[1]);
		}
		return "keys: " + keys + "], values: " + values + "]";
	}
	case LogicalTypeId::INTERVAL:
		// a CalendarInterval object: CalendarInterval.toString (1 days); the ANSI ranges arrive as numbers
		return SparkScalarString(value);
	default:
		return value.ToString();
	}
}

struct Spec {
	int index = -1; // 1-based explicit argument index, 0 = previous ("<")
	bool left = false, zero = false, plus = false, space = false, comma = false, paren = false, alt = false;
	bool previous = false; // the '<' flag
	int width = -1;
	int precision = -1;
	char conversion = 0;
	bool upper = false;
};

[[noreturn]] void FormatError(const string &what, const string &detail) {
	// Spark 3.5 raises java.util.Formatter's own exceptions (IllegalFormatConversionException,
	// MissingFormatArgumentException, ...), which carry no error class (the classes are 4.0's)
	throw InvalidInputException("%s (%s)", detail, what);
}

//! java.util.Formatter.Flags.toString: the flags in its own order
string JavaFlags(const Spec &spec, bool with_upper = false) {
	string out;
	out += spec.left ? "-" : "";
	// (Flags.toString writes UPPERCASE as '^'; FormatSpecifier.toString removes it)
	out += with_upper && spec.upper ? "^" : "";
	out += spec.alt ? "#" : "";
	out += spec.plus ? "+" : "";
	out += spec.space ? " " : "";
	out += spec.zero ? "0" : "";
	out += spec.comma ? "," : "";
	out += spec.paren ? "(" : "";
	out += spec.index == 0 ? "<" : "";
	return out;
}

//! FormatSpecifier.toString (MissingFormatWidthException's message)
string JavaSpecText(const Spec &spec, char conversion) {
	string out = "%" + JavaFlags(spec);
	if (spec.index > 0) {
		out += std::to_string(spec.index) + "$";
	}
	if (spec.width != -1) {
		out += std::to_string(spec.width);
	}
	if (spec.precision != -1) {
		out += "." + std::to_string(spec.precision);
	}
	return out + conversion;
}

//! The checks java.util.Formatter's FormatSpecifier constructor makes while it parses the format (Spark 3.5 raises
//! them as they are: no error class), whatever the argument (live 3.5.10 on JDK 17)
void CheckJavaSpec(const Spec &spec, char written) {
	char c = spec.conversion;
	auto mismatch = [&](bool has, const char *flag) {
		if (has) {
			FormatError("FORMAT_FLAGS_CONVERSION_MISMATCH", string("Conversion = ") + c + ", Flags = " + flag);
		}
	};
	auto missing_width = [&]() {
		FormatError("MISSING_FORMAT_WIDTH", JavaSpecText(spec, written));
	};
	auto check_numeric = [&]() {
		if (spec.width == -1 && (spec.left || spec.zero)) {
			missing_width();
		}
		if ((spec.plus && spec.space) || (spec.left && spec.zero)) {
			FormatError("ILLEGAL_FORMAT_FLAGS", "Flags = '" + JavaFlags(spec, true) + "'");
		}
	};
	switch (c) {
	case 'b':
	case 'h':
	case 's':
		mismatch((c == 'b' || c == 'h') && spec.alt, "#");
		if (spec.width == -1 && spec.left) {
			missing_width();
		}
		mismatch(spec.plus, "+");
		mismatch(spec.space, " ");
		mismatch(spec.zero, "0");
		mismatch(spec.comma, ",");
		mismatch(spec.paren, "(");
		break;
	case 'c':
		if (spec.precision != -1) {
			FormatError("ILLEGAL_FORMAT_PRECISION", std::to_string(spec.precision));
		}
		mismatch(spec.alt, "#");
		mismatch(spec.plus, "+");
		mismatch(spec.space, " ");
		mismatch(spec.zero, "0");
		mismatch(spec.comma, ",");
		mismatch(spec.paren, "(");
		if (spec.width == -1 && spec.left) {
			missing_width();
		}
		break;
	case 'd':
	case 'o':
	case 'x':
		check_numeric();
		if (spec.precision != -1) {
			FormatError("ILLEGAL_FORMAT_PRECISION", std::to_string(spec.precision));
		}
		if (c == 'd') {
			mismatch(spec.alt, "#");
		} else {
			mismatch(spec.comma, ",");
		}
		break;
	case 'e':
	case 'f':
	case 'g':
	case 'a':
		check_numeric();
		if (c == 'a') {
			mismatch(spec.paren, "(");
			mismatch(spec.comma, ",");
		} else if (c == 'e') {
			mismatch(spec.comma, ",");
		} else if (c == 'g') {
			mismatch(spec.alt, "#");
		}
		break;
	default:
		break;
	}
}

//! Double.toHexString without its "0x" (sign dropped: the formatter prints |value|)
string JavaHexDouble(double d) {
	d = std::fabs(d);
	if (d == 0.0) {
		return "0.0p0";
	}
	uint64_t bits;
	memcpy(&bits, &d, sizeof(bits));
	int exponent = int((bits >> 52) & 0x7ff);
	uint64_t significand = bits & 0xfffffffffffffULL;
	char hex[20];
	snprintf(hex, sizeof(hex), "%013llx", (unsigned long long)significand);
	string digits(hex);
	while (digits.size() > 1 && digits.back() == '0') {
		digits.pop_back();
	}
	if (exponent == 0) {
		return "0." + digits + "p-1022";
	}
	return "1." + digits + "p" + std::to_string(exponent - 1023);
}

//! Formatter.hexDouble: |d| with `prec` hex digits (0: all of them), rounded half to even on the significand
string JavaHexDoublePrecision(double d, int prec) {
	d = std::fabs(d);
	if (!std::isfinite(d) || d == 0.0 || prec == 0 || prec >= 13) {
		return JavaHexDouble(d);
	}
	int exponent = std::ilogb(d);
	bool subnormal = exponent < -1022;
	if (subnormal) {
		d = std::ldexp(d, 54);
	}
	int precision = 1 + prec * 4;
	int shift = 53 - precision;
	uint64_t doppel;
	memcpy(&doppel, &d, sizeof(doppel));
	uint64_t significand = (doppel & 0x7fffffffffffffffULL) >> shift;
	uint64_t rounding = doppel & ~(~uint64_t(0) << shift);
	bool least_zero = (significand & 1) == 0;
	bool round = ((uint64_t(1) << (shift - 1)) & rounding) != 0;
	bool sticky = shift > 1 && (~(uint64_t(1) << (shift - 1)) & rounding) != 0;
	if ((least_zero && round && sticky) || (!least_zero && round)) {
		significand++;
	}
	uint64_t result_bits = significand << shift;
	double result;
	memcpy(&result, &result_bits, sizeof(result));
	if (std::isinf(result)) {
		return "1.0p1024";
	}
	auto text = JavaHexDouble(result);
	if (!subnormal) {
		return text;
	}
	auto p = text.find('p');
	return text.substr(0, p) + "p" + std::to_string(std::stoi(text.substr(p + 1)) - 54);
}

int IntegerBits(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		return 8;
	case LogicalTypeId::SMALLINT:
		return 16;
	case LogicalTypeId::INTEGER:
		return 32;
	case LogicalTypeId::BIGINT:
		return 64;
	default:
		return 0;
	}
}

bool IsFloatingType(const LogicalType &type) {
	return type.id() == LogicalTypeId::DOUBLE || type.id() == LogicalTypeId::FLOAT;
}

//! A Java String's length (UTF-16 code units) of a UTF-8 string: a code point past U+FFFF is two
int64_t Utf16Length(const string &text) {
	int64_t units = 0;
	for (unsigned char c : text) {
		if ((c & 0xC0) != 0x80) {
			units += c >= 0xF0 ? 2 : 1;
		}
	}
	return units;
}

//! String.substring(0, units) in UTF-16 code units: a pair it cuts leaves a lone high surrogate, which Spark's
//! UTF8String.fromString encodes as '?' (live 3.5.10: format_string('%.1s|', '😀b') is '?|')
string Utf16Prefix(const string &text, int64_t units) {
	string out;
	int64_t have = 0;
	for (idx_t i = 0; i < text.size() && have < units;) {
		unsigned char c = text[i];
		idx_t len = c < 0x80 ? 1 : c >= 0xF0 ? 4 : c >= 0xE0 ? 3 : c >= 0xC0 ? 2 : 1;
		// (a stray continuation byte counts for nothing, as in Utf16Length)
		int64_t width = (c & 0xC0) == 0x80 ? 0 : len == 4 ? 2 : 1;
		if (have + width > units) {
			out += '?';
			break;
		}
		out.append(text, i, len);
		have += width;
		i += len;
	}
	return out;
}

//! java.util.Formatter builds a padded value or a %f / %e / %g's digits on the JVM heap: with a 2 GB driver a width or
//! precision of 10^8 works and 1.5 * 10^8 fails with OutOfMemoryError (live 3.5.10, JDK 17; the limit depends on the
//! heap, as format_number's MAX_FORMAT_NUMBER_DIGITS). Past this one the dialect raises that error instead of building
//! the value
constexpr int32_t MAX_FORMAT_EXPANSION = 100000000;

[[noreturn]] void FormatHeapError() {
	throw InvalidInputException("java.lang.OutOfMemoryError: Java heap space");
}

string Pad(string body, const Spec &spec, bool allow_zero) {
	if (spec.width > MAX_FORMAT_EXPANSION) {
		FormatHeapError();
	}
	// (the width counts a Java String's UTF-16 code units: '%5s' of an emoji pads three spaces; live 3.5.10)
	if (spec.width < 0) {
		return body;
	}
	auto length = Utf16Length(body);
	if (length >= int64_t(spec.width)) {
		return body;
	}
	auto fill = idx_t(int64_t(spec.width) - length);
	if (spec.left) {
		return body + string(fill, ' ');
	}
	if (spec.zero && allow_zero) {
		// zeros go between the sign and the digits
		idx_t at = (!body.empty() && (body[0] == '-' || body[0] == '+' || body[0] == ' ' || body[0] == '(')) ? 1 : 0;
		return body.substr(0, at) + string(fill, '0') + body.substr(at);
	}
	return string(fill, ' ') + body;
}

//! sign, grouping and parentheses around the digits of a number
string SignedNumber(bool negative, string body, const Spec &spec) {
	if (negative) {
		return spec.paren ? "(" + body + ")" : "-" + body;
	}
	return spec.plus ? "+" + body : spec.space ? " " + body : body;
}

//! Spark hands the formatter the internal value of an ANSI interval: the months of a year-month interval (an Integer),
//! the microseconds of a day-time interval (a Long)
Value IntervalRangeInternal(const Value &value) {
	int start, end;
	if (!SparkIntervalRange(value.type(), start, end)) {
		return value;
	}
	if (value.IsNull()) {
		return Value(start < 2 ? LogicalType::INTEGER : LogicalType::BIGINT);
	}
	auto interval = value.GetValue<interval_t>();
	if (start < 2) {
		return Value::INTEGER(interval.months);
	}
	return Value::BIGINT(int64_t(interval.days) * Interval::MICROS_PER_DAY + interval.micros);
}

string FormatOne(const Spec &spec, const Value &value_p, idx_t row_unused) {
	(void)row_unused;
	auto value = IntervalRangeInternal(value_p);
	// the formatter gets Spark's internal values: a DATE is an Integer of days, a TIMESTAMP a Long of microseconds
	if (!value.IsNull() && value.type().id() == LogicalTypeId::DATE) {
		value = Value::INTEGER(value.GetValue<int32_t>());
	} else if (!value.IsNull() &&
	           (value.type().id() == LogicalTypeId::TIMESTAMP || value.type().id() == LogicalTypeId::TIMESTAMP_TZ)) {
		value = Value::BIGINT(value.GetValue<int64_t>());
	}
	bool is_null = value.IsNull();
	auto &type = value.type();
	string body;
	bool allow_zero = false;
	// (a word, not digits: null / NaN / Infinity, which %E / %G upper-case)
	bool word = false;
	switch (spec.conversion) {
	case 'b':
		body = is_null ? "false" : type.id() == LogicalTypeId::BOOLEAN ? (value.GetValue<bool>() ? "true" : "false")
		                                                              : "true";
		if (spec.precision >= 0) {
			body = body.substr(0, idx_t(spec.precision));
		}
		break;
	case 's': {
		if (is_null) {
			body = "null";
		} else {
			body = SparkToString(value);
		}
		if (spec.precision >= 0 && int64_t(spec.precision) < Utf16Length(body)) {
			body = Utf16Prefix(body, spec.precision);
		}
		break;
	}
	case 'h': {
		// Integer.toHexString(arg.hashCode()) of the Java object Spark hands the formatter (a UTF8String: Murmur3,
		// seed 42; a boxed number, boolean, a DATE's Integer, a TIMESTAMP's Long)
		if (is_null) {
			body = "null";
		} else {
			int32_t hash;
			if (!SparkJavaHashCodeOf(value, hash)) {
				FormatError("ILLEGAL_FORMAT_CONVERSION", "%h of " + type.ToString() + " is not supported");
			}
			char text[16];
			snprintf(text, sizeof(text), "%x", uint32_t(hash));
			body = text;
		}
		if (spec.precision >= 0 && idx_t(spec.precision) < body.size()) {
			body = body.substr(0, idx_t(spec.precision));
		}
		break;
	}
	case 'a': {
		// Formatter.print(double) for HEXADECIMAL_FLOAT (a FLOAT is widened first): sign, 0x, the zero padding,
		// hexDouble's significand rounded to the precision (0: all of its digits), the zeros up to the precision, p
		if (is_null) {
			body = "null";
			if (spec.precision >= 0 && idx_t(spec.precision) < body.size()) {
				body = body.substr(0, idx_t(spec.precision));
			}
			word = true;
			break;
		}
		if (!IsFloatingType(type)) {
			FormatError("ILLEGAL_FORMAT_CONVERSION", "a != " + type.ToString());
		}
		double d = value.GetValue<double>();
		if (std::isnan(d) || std::isinf(d)) {
			body = std::isnan(d) ? "NaN" : SignedNumber(d < 0, "Infinity", spec);
			word = true;
			break;
		}
		int prec = spec.precision == -1 ? 0 : spec.precision == 0 ? 1 : spec.precision;
		if (prec > MAX_FORMAT_EXPANSION || spec.width > MAX_FORMAT_EXPANSION) {
			// (the zero padding and the zeros up to the precision are built on the heap too: live 3.5.10,
			// %.1000000000a and %01000000000a raise, %.100000000a works)
			FormatHeapError();
		}
		auto hex = JavaHexDoublePrecision(d, prec);
		bool negative = std::signbit(d);
		string out = negative ? "-" : spec.plus ? "+" : spec.space ? " " : "";
		out += spec.upper ? "0X" : "0x";
		if (spec.zero) {
			// (the sign counts too: JDK-8262351, fixed in 17)
			auto zeros = int64_t(spec.width) - int64_t(hex.size()) - 2 - (negative || spec.plus || spec.space ? 1 : 0);
			if (zeros > 0) {
				out += string(idx_t(zeros), '0');
			}
		}
		auto p = hex.find('p');
		auto significand = hex.substr(0, p);
		out += spec.upper ? StringUtil::Upper(significand) : significand;
		if (prec != 0) {
			auto dot = significand.find('.');
			int64_t have = dot == string::npos ? 0 : int64_t(significand.size() - dot - 1);
			if (dot == string::npos) {
				out += ".";
			}
			if (have < prec) {
				out += string(idx_t(prec - have), '0');
			}
		}
		out += (spec.upper ? "P" : "p") + hex.substr(p + 1);
		body = out;
		break;
	}
	case 'c':
		if (is_null) {
			body = "null";
		} else if (IntegerBits(type) != 0) {
			auto code = value.GetValue<int64_t>();
			if (code < 0 || code > 0x10FFFF) {
				FormatError("ILLEGAL_FORMAT_CODE_POINT", "invalid code point");
			}
			char utf8[8] = {0};
			int length = 0;
			if (code < 0x80) {
				utf8[length++] = char(code);
			} else if (code < 0x800) {
				utf8[length++] = char(0xC0 | (code >> 6));
				utf8[length++] = char(0x80 | (code & 0x3F));
			} else if (code < 0x10000) {
				utf8[length++] = char(0xE0 | (code >> 12));
				utf8[length++] = char(0x80 | ((code >> 6) & 0x3F));
				utf8[length++] = char(0x80 | (code & 0x3F));
			} else {
				utf8[length++] = char(0xF0 | (code >> 18));
				utf8[length++] = char(0x80 | ((code >> 12) & 0x3F));
				utf8[length++] = char(0x80 | ((code >> 6) & 0x3F));
				utf8[length++] = char(0x80 | (code & 0x3F));
			}
			body = string(utf8, idx_t(length));
		} else {
			FormatError("ILLEGAL_FORMAT_CONVERSION", "%c is not applicable to " + type.ToString());
		}
		break;
	case 'd':
	case 'x':
	case 'o': {
		if (is_null) {
			body = "null";
			break;
		}
		int bits = IntegerBits(type);
		if (bits == 0 && type.id() != LogicalTypeId::HUGEINT && type.id() != LogicalTypeId::DECIMAL) {
			FormatError("ILLEGAL_FORMAT_CONVERSION", string("%") + spec.conversion + " is not applicable to " + type.ToString());
		}
		if (type.id() == LogicalTypeId::DECIMAL && spec.conversion != 'd') {
			FormatError("ILLEGAL_FORMAT_CONVERSION", string("%") + spec.conversion + " is not applicable to decimals");
		}
		allow_zero = true;
		if (spec.conversion == 'd') {
			auto text = type.id() == LogicalTypeId::DECIMAL ? value.ToString() : value.ToString();
			if (type.id() == LogicalTypeId::DECIMAL) {
				// BigDecimal is not an integral type for %d
				FormatError("ILLEGAL_FORMAT_CONVERSION", "%d is not applicable to decimals");
			}
			bool negative = !text.empty() && text[0] == '-';
			string digits = negative ? text.substr(1) : text;
			if (spec.comma) {
				digits = Group(digits);
			}
			body = SignedNumber(negative, digits, spec);
		} else {
			uint64_t bits_value = uint64_t(value.GetValue<int64_t>());
			if (bits > 0 && bits < 64) {
				bits_value &= (uint64_t(1) << bits) - 1;
			}
			char text[40];
			snprintf(text, sizeof(text), spec.conversion == 'x' ? "%llx" : "%llo", (unsigned long long)bits_value);
			body = text;
			if (spec.alt) {
				body = (spec.conversion == 'x' ? "0x" : "0") + body;
			}
		}
		break;
	}
	case 'f':
	case 'e':
	case 'g': {
		if (is_null) {
			// java.util.Formatter prints "null" as a string: the precision truncates it, %E / %G upper-case it
			body = "null";
			if (spec.precision >= 0 && idx_t(spec.precision) < body.size()) {
				body = body.substr(0, idx_t(spec.precision));
			}
			word = true;
			break;
		}
		// Spark hands the formatter its internal Decimal, which Java's %f does not accept
		if (!IsFloatingType(type)) {
			FormatError("ILLEGAL_FORMAT_CONVERSION", string("%") + spec.conversion + " is not applicable to " + type.ToString());
		}
		allow_zero = true;
		if (IsFloatingType(type)) {
			double d = value.GetValue<double>();
			if (std::isnan(d) || std::isinf(d)) {
				allow_zero = false;
				body = std::isnan(d) ? "NaN" : SignedNumber(d < 0, "Infinity", spec);
				word = true;
				break;
			}
		}
		// (a FLOAT is widened first: java.util.Formatter's print(float) is print((double) value), so %f / %e / %g read
		// the double's digits, 2147483648.0 for 2.14748365E9f; live 3.5.10 on JDK 17)
		Number n = IsFloatingType(type) ? NumberFromDouble(value.GetValue<double>(), false)
		                                : NumberFromDecimal(value.ToString());
		int precision = spec.precision < 0 ? 6 : spec.precision;
		if (precision > MAX_FORMAT_EXPANSION) {
			FormatHeapError();
		}
		string text;
		if (spec.conversion == 'f') {
			string integral, fraction;
			FixedParts(n, precision, integral, fraction);
			text = (spec.comma ? Group(integral) : integral) + (precision > 0 ? "." + fraction : spec.alt ? "." : "");
		} else if (spec.conversion == 'e') {
			text = Scientific(n, precision, spec.upper);
		} else {
			if (precision == 0) {
				precision = 1;
			}
			string digits;
			int exponent;
			SignificantDigits(n, precision, digits, exponent);
			bool zero = n.digits == "0";
			if (!zero && (exponent < -4 || exponent >= precision)) {
				text = Scientific(n, precision - 1, spec.upper);
			} else {
				string integral, fraction;
				FixedParts(n, MaxValue(0, precision - (zero ? 1 : exponent + 1)), integral, fraction);
				text = (spec.comma ? Group(integral) : integral) + (fraction.empty() ? "" : "." + fraction);
			}
		}
		body = SignedNumber(n.negative, text, spec);
		break;
	}
	default:
		FormatError("UNKNOWN_FORMAT_CONVERSION", string("%") + spec.conversion);
	}
	if (spec.upper && ((spec.conversion != 'e' && spec.conversion != 'g' && spec.conversion != 'a') || word)) {
		// Formatter applies String.toUpperCase(Locale.US): full case mapping (straße -> STRASSE)
		body = SparkJavaUpperCase(body);
	}
	return Pad(body, spec, allow_zero);
}

//! A parsed format string: literal text, or a conversion applied to the argument in column `argument` + 1.
struct Piece {
	string literal;
	bool is_spec = false;
	Spec spec;
	idx_t argument = 0;
	//! MissingFormatArgumentException's message when the argument is not there: Formatter raises it when the print
	//! loop reaches this specifier, after the conversions before it
	string missing;
	//! a %% padded past MAX_FORMAT_EXPANSION: OutOfMemoryError when the print loop reaches it (live 3.5.10:
	//! format_string('%d %-999999999%', 'x') raises the %d's conversion error first)
	bool heap_error = false;
};

vector<Piece> ParseFormat(const string &format, idx_t column_count) {
	vector<Piece> pieces;
	auto add_literal = [&](const string &text) {
		if (pieces.empty() || pieces.back().is_spec || pieces.back().heap_error) {
			pieces.emplace_back();
		}
		pieces.back().literal += text;
	};
	idx_t next_argument = 0;
	int last_argument = -1;
	for (idx_t i = 0; i < format.size();) {
		if (format[i] != '%') {
			add_literal(string(1, format[i++]));
			continue;
		}
		i++;
		idx_t i_start = i;
		// (a specifier Formatter's pattern does not match: UnknownFormatConversionException of the character right
		// after '%', or '%' itself at the end: '%5.2' is Conversion = '5', 'abc%' Conversion = '%')
		auto unmatched = [&]() {
			FormatError("UNKNOWN_FORMAT_CONVERSION",
			            string("Conversion = '") + (i_start < format.size() ? format[i_start] : '%') + "'");
		};
		Spec spec;
		// argument index: digits followed by '$', or '<'
		// (digits are read saturating: Integer.parseInt of a value past Integer.MAX_VALUE fails, and FormatSpecifier
		// reports it as the index / width / precision exception with Integer.MIN_VALUE, after the specifier matched)
		auto read_number = [&](bool &overflow) {
			int64_t value = 0;
			while (i < format.size() && isdigit(uint8_t(format[i]))) {
				if (value <= NumericLimits<int32_t>::Maximum()) {
					value = value * 10 + (format[i] - '0');
				}
				i++;
			}
			overflow = value > NumericLimits<int32_t>::Maximum();
			return overflow ? NumericLimits<int32_t>::Minimum() : int32_t(value);
		};
		bool index_overflow = false;
		bool width_overflow = false;
		bool precision_overflow = false;
		idx_t start = i;
		bool number_overflow = false;
		int number = read_number(number_overflow);
		if (i < format.size() && format[i] == '$' && i > start) {
			index_overflow = number_overflow;
			if (number == 0) {
				// java.util.Formatter (spark.sql.legacy.allowZeroIndexInFormatString lets such a format through)
				FormatError("ILLEGAL_FORMAT_ARGUMENT_INDEX", "Illegal format argument index = 0");
			}
			spec.index = number;
			i++;
		} else {
			i = start;
		}
		// Formatter's flags group [-#+ 0,(<]*: Flags.parse raises DuplicateFormatFlagsException at a flag given twice
		// (after index()); '<' (PREVIOUS) is a flag too, wherever it stands, and wins over an explicit index (live
		// 3.5.10: format_string('%s %2$<s', 'a', 'b') is 'a a', '%00005d' raises Flags = '0')
		char duplicate_flag = 0;
		auto set_flag = [&](bool &flag, char c) {
			if (flag && !duplicate_flag) {
				duplicate_flag = c;
			}
			flag = true;
		};
		for (; i < format.size(); i++) {
			char c = format[i];
			if (c == '-') {
				set_flag(spec.left, c);
			} else if (c == '0') {
				set_flag(spec.zero, c);
			} else if (c == '+') {
				set_flag(spec.plus, c);
			} else if (c == ' ') {
				set_flag(spec.space, c);
			} else if (c == ',') {
				set_flag(spec.comma, c);
			} else if (c == '(') {
				set_flag(spec.paren, c);
			} else if (c == '#') {
				set_flag(spec.alt, c);
			} else if (c == '<') {
				set_flag(spec.previous, c);
			} else {
				break;
			}
		}
		if (spec.previous) {
			spec.index = 0;
		}
		if (i < format.size() && isdigit(uint8_t(format[i]))) {
			spec.width = read_number(width_overflow);
		}
		if (i < format.size() && format[i] == '.') {
			i++;
			if (i >= format.size() || !isdigit(uint8_t(format[i]))) {
				unmatched();
			}
			spec.precision = read_number(precision_overflow);
		}
		if (i >= format.size()) {
			unmatched();
		}
		char conversion = format[i++];
		if (conversion != '%' && !isalpha(uint8_t(conversion))) {
			unmatched();
		}
		// FormatSpecifier's constructor: index(), flags(), width(), precision(), each failing on its overflow
		if (index_overflow) {
			FormatError("ILLEGAL_FORMAT_ARGUMENT_INDEX", "Format argument index: (not representable as int)");
		}
		if (duplicate_flag) {
			FormatError("DUPLICATE_FORMAT_FLAGS", string("Flags = '") + duplicate_flag + "'");
		}
		if (width_overflow) {
			FormatError("ILLEGAL_FORMAT_WIDTH", std::to_string(NumericLimits<int32_t>::Minimum()));
		}
		if (precision_overflow) {
			FormatError("ILLEGAL_FORMAT_PRECISION", std::to_string(NumericLimits<int32_t>::Minimum()));
		}
		char written = conversion;
		if (conversion == '%') {
			// Formatter.checkText: no precision, no flag but '-', which needs a width
			if (spec.precision != -1) {
				FormatError("ILLEGAL_FORMAT_PRECISION", std::to_string(spec.precision));
			}
			auto flags = JavaFlags(spec);
			if (!flags.empty() && flags != "-") {
				FormatError("ILLEGAL_FORMAT_FLAGS", "Flags = '" + flags + "'");
			}
			if (spec.left && spec.width == -1) {
				FormatError("MISSING_FORMAT_WIDTH", JavaSpecText(spec, '%'));
			}
			if (spec.width > MAX_FORMAT_EXPANSION) {
				pieces.emplace_back();
				pieces.back().heap_error = true;
				continue;
			}
			add_literal(Pad("%", spec, false));
			continue;
		}
		if (conversion == 'n') {
			if (spec.precision != -1) {
				FormatError("ILLEGAL_FORMAT_PRECISION", std::to_string(spec.precision));
			}
			if (spec.width != -1) {
				FormatError("ILLEGAL_FORMAT_WIDTH", std::to_string(spec.width));
			}
			if (!JavaFlags(spec).empty()) {
				FormatError("ILLEGAL_FORMAT_FLAGS", "Flags = '" + JavaFlags(spec) + "'");
			}
			add_literal("\n");
			continue;
		}
		// Formatter.Conversion.isValid: an upper-case form only for b h s c x e g a (and t, which Spark rejects too)
		if (string("bhscdoxefga").find(conversion) == string::npos &&
		    string("BHSCXEGA").find(conversion) == string::npos) {
			FormatError("UNKNOWN_FORMAT_CONVERSION", string("Conversion = '") + conversion + "'");
		}
		if (isupper(uint8_t(conversion))) {
			spec.upper = true;
			conversion = char(tolower(conversion));
		}
		spec.conversion = conversion;
		CheckJavaSpec(spec, written);
		idx_t argument;
		string missing;
		if (spec.index > 0) {
			argument = idx_t(spec.index - 1);
		} else if (spec.index == 0) {
			if (last_argument < 0) {
				missing = "Format specifier '" + JavaSpecText(spec, written) + "'";
				argument = 0;
			} else {
				argument = idx_t(last_argument);
			}
		} else {
			argument = next_argument++;
		}
		if (missing.empty() && argument + 1 >= column_count) {
			missing = "Format specifier '" + JavaSpecText(spec, written) + "'";
		}
		last_argument = int(argument);
		pieces.emplace_back();
		pieces.back().is_spec = true;
		pieces.back().spec = spec;
		pieces.back().argument = missing.empty() ? argument : 0;
		pieces.back().missing = missing;
	}
	return pieces;
}

//! Format arguments of a chunk: the common types are read without creating a Value per row.
struct ArgumentColumn {
	UnifiedVectorFormat data;
	bool is_string = false;
	bool is_integer = false;
	PhysicalType physical = PhysicalType::INVALID;

	int64_t Integer(idx_t index) const {
		switch (physical) {
		case PhysicalType::INT8:
			return UnifiedVectorFormat::GetData<int8_t>(data)[index];
		case PhysicalType::INT16:
			return UnifiedVectorFormat::GetData<int16_t>(data)[index];
		case PhysicalType::INT32:
			return UnifiedVectorFormat::GetData<int32_t>(data)[index];
		default:
			return UnifiedVectorFormat::GetData<int64_t>(data)[index];
		}
	}
};

string FormatPieces(const vector<Piece> &pieces, DataChunk &args, vector<ArgumentColumn> &columns, idx_t row) {
	string out;
	for (auto &piece : pieces) {
		if (piece.heap_error) {
			FormatHeapError();
		}
		if (!piece.is_spec) {
			out += piece.literal;
			continue;
		}
		if (!piece.missing.empty()) {
			FormatError("MISSING_FORMAT_ARGUMENT", piece.missing);
		}
		auto &spec = piece.spec;
		auto &column = columns[piece.argument + 1];
		if (column.is_string && spec.conversion == 's' && !spec.upper && spec.precision < 0) {
			auto index = column.data.sel->get_index(row);
			if (!column.data.validity.RowIsValid(index)) {
				out += Pad("null", spec, false);
			} else {
				out += Pad(UnifiedVectorFormat::GetData<string_t>(column.data)[index].GetString(), spec, false);
			}
			continue;
		}
		if (column.is_integer && spec.conversion == 'd' && !spec.comma && !spec.paren && !spec.plus && !spec.space &&
		    !spec.upper) {
			auto index = column.data.sel->get_index(row);
			if (!column.data.validity.RowIsValid(index)) {
				out += Pad("null", spec, true);
			} else {
				out += Pad(std::to_string(column.Integer(index)), spec, true);
			}
			continue;
		}
		out += FormatOne(spec, args.data[piece.argument + 1].GetValue(row), row);
	}
	return out;
}

void FormatStringKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<string_t>(result);
	UnifiedVectorFormat format_data;
	args.data[0].ToUnifiedFormat(count, format_data);
	auto formats = UnifiedVectorFormat::GetData<string_t>(format_data);
	// the arguments in a form that is cheap to read: strings and integers without a Value per row
	vector<ArgumentColumn> columns(args.ColumnCount());
	for (idx_t c = 1; c < args.ColumnCount(); c++) {
		auto &type = args.data[c].GetType();
		auto &column = columns[c];
		switch (type.id()) {
		case LogicalTypeId::VARCHAR:
			column.is_string = true;
			args.data[c].ToUnifiedFormat(count, column.data);
			break;
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
			column.is_integer = true;
			column.physical = type.InternalType();
			args.data[c].ToUnifiedFormat(count, column.data);
			break;
		default:
			break;
		}
	}
	vector<Piece> pieces;
	string last_format;
	bool have_pieces = false;
	for (idx_t row = 0; row < count; row++) {
		auto format_index = format_data.sel->get_index(row);
		if (!format_data.validity.RowIsValid(format_index)) {
			FlatVector::SetNull(result, row, true);
			continue;
		}
		auto format = formats[format_index].GetString();
		if (!have_pieces || format != last_format) {
			pieces = ParseFormat(format, args.ColumnCount());
			last_format = format;
			have_pieces = true;
		}
		out[row] = StringVector::AddString(result, FormatPieces(pieces, args, columns, row));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

} // namespace

void RegisterSparkFormatString(ExtensionLoader &loader) {
	// printf_impl is the same function: the name tells the column name that printf was written
	for (auto name : {"format_string_impl", "printf_impl"}) {
		ScalarFunction format(Identifier(name), {LogicalType::VARCHAR}, LogicalType::VARCHAR, FormatStringKernel,
		                      nullptr, nullptr, nullptr, LogicalType::ANY);
		format.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		RegisterFallible(loader, std::move(format));
	}
}

//! Java's Double.toString (Float.toString with is_float), for the tokenizer
string SparkJavaDoubleString(double value, bool is_float) {
	return JavaDouble(value, is_float);
}

} // namespace duckdb
