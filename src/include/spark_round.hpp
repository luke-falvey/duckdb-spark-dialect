// Spark's round / bround of DOUBLE and FLOAT, bit-exact with Java, and the shortest-digits helper it rests on.
// Self-contained (standard library only) so that test/round_equivalence.cpp can check the fast path against the
// exact one without building DuckDB.
#pragma once

#include <charconv>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <type_traits>

namespace duckdb {

//! The digits (no trailing zeros) and decimal exponent (value = d.ddd x 10^exponent) of a finite non-zero value as
//! Java's (JDK 19+) Double.toString / Float.toString choose them: the shortest decimal that reads back as the value,
//! but with at least two digits, so where one digit suffices the closest two-digit decimal wins (4.9E-324, 1.4E-45,
//! not 5.0E-324 / 1.0E-45). Returns the number of digits.
template <class T>
uint64_t JavaDigits(T value, char *digits, int &exponent) {
	char buffer[64];
	auto parse = [&](const char *p, const char *end) {
		if (*p == '-') {
			p++;
		}
		uint64_t nd = 0;
		for (; p < end && *p != 'e'; p++) {
			if (*p != '.') {
				digits[nd++] = *p;
			}
		}
		exponent = int(std::strtol(p + 1, nullptr, 10));
		while (nd > 1 && digits[nd - 1] == '0') {
			nd--;
		}
		return nd;
	};
	auto res = std::to_chars(buffer, buffer + sizeof(buffer) - 1, value, std::chars_format::scientific);
	*res.ptr = '\0';
	auto nd = parse(buffer, res.ptr);
	if (nd == 1) {
		// the closest two-digit decimal, if it reads back as the value too
		char two[64];
		auto res2 = std::to_chars(two, two + sizeof(two) - 1, value, std::chars_format::scientific, 1);
		*res2.ptr = '\0';
		T back = std::is_same<T, float>::value ? T(std::strtof(two, nullptr)) : T(std::strtod(two, nullptr));
		if (back == value) {
			nd = parse(two, res2.ptr);
		}
	}
	return nd;
}

//! Spark's round / bround of a DOUBLE or FLOAT (RoundBase): BigDecimal(java.lang.Double.toString(d)).setScale(scale,
//! HALF_UP | HALF_EVEN).toDouble / .toFloat. The shortest decimal that reads back as the value is rounded, not its
//! binary expansion (round(0.285D, 2) = 0.29, round(2.675D, 2) = 2.68); NaN and infinities are unchanged; a zero
//! result has no sign (round(-0.4D) = 0.0), as BigDecimal has no negative zero.
//! The exact (slow) path: digit arithmetic on the Java digits, then strtod / strtof. No heap allocation.
template <class T>
T JavaRound(T value, int32_t scale_p, bool half_even) {
	if (std::isnan(value) || std::isinf(value)) {
		return value;
	}
	if (value == 0) {
		return T(0);
	}
	// a FLOAT goes through Double.toString of the widened value (BigDecimal(f.toDouble))
	bool negative = value < 0;
	char digits[32];
	int exponent;
	auto n = int64_t(JavaDigits(double(value), digits, exponent));
	auto scale = int64_t(scale_p);
	// the weight of the last digit is 10^(exponent - n + 1); digits below 10^-scale are dropped
	auto drop = -scale - (exponent - n + 1);
	if (drop <= 0) {
		return value;
	}
	// text = [-]kept e<-scale>; kept has at most n + 1 digits (a carry out of the first digit)
	char text[64];
	size_t len = 0;
	if (negative) {
		text[len++] = '-';
	}
	size_t start = len;
	if (drop <= n) {
		auto keep = size_t(n - drop);
		memcpy(text + len, digits, keep);
		len += keep;
		char first = digits[keep];
		bool rest = false;
		for (auto i = keep + 1; i < size_t(n); i++) {
			if (digits[i] != '0') {
				rest = true;
				break;
			}
		}
		bool odd = keep > 0 && (digits[keep - 1] - '0') % 2 == 1;
		if (first > '5' || (first == '5' && (rest || !half_even || odd))) {
			size_t i = len;
			while (i > start && text[i - 1] == '9') {
				text[--i] = '0';
			}
			if (i == start) {
				memmove(text + start + 1, text + start, len - start);
				text[start] = '1';
				len++;
			} else {
				text[i - 1]++;
			}
		}
	}
	bool zero = true;
	for (auto i = start; i < len; i++) {
		if (text[i] != '0') {
			zero = false;
			break;
		}
	}
	if (zero) {
		return T(0);
	}
	text[len++] = 'e';
	auto res = std::to_chars(text + len, text + sizeof(text) - 1, -scale);
	*res.ptr = '\0';
	if (std::is_same<T, float>::value) {
		return T(std::strtof(text, nullptr));
	}
	return T(std::strtod(text, nullptr));
}

//! JavaRound with a plain double-arithmetic fast path, taken only where it provably gives the same bits.
//!
//! Let x be the (widened) value, D its Java digits and d the scale. D reads back as x, so |D - x| <= ulp(x) / 2 <=
//! |x| 2^-53 (x normal), and y = fl(x * 10^d) (or fl(x / 10^-d)), with 10^|d| exact for |d| <= 22, is within
//! |x 10^d| 2^-53 of x 10^d: |D 10^d - y| <= |y| 2^-52 (1 + 2^-52). Where y is further than |y| 2^-49 from a half
//! integer, D 10^d rounds (HALF_UP and HALF_EVEN alike) to the integer k nearest y, which is exact for y < 2^48. The
//! exact result is the decimal k x 10^-d, and k / 10^d (k x 10^-d) of exact operands is its correctly rounded double,
//! as strtod gives. For a FLOAT, the double quotient is rounded again to float; that equals strtof unless the double
//! lands on a float midpoint (or outside the normal float range), which falls back. Everything else (ties within
//! the margin, zero, NaN, infinities, subnormals, |d| > 22, huge scaled values) goes to JavaRound.
template <class T, bool HALF_EVEN>
T SparkRound(T value, int32_t scale) {
	static constexpr double POW10[] = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
	                                   1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
	double x = double(value);
	double ax = std::fabs(x);
	// ax >= DBL_MIN is false for zero, subnormals and NaN; ax <= DBL_MAX is false for the infinities
	if (ax >= DBL_MIN && ax <= DBL_MAX) {
		if (scale >= -22 && scale <= 22) {
			double a = scale >= 0 ? ax * POW10[scale] : ax / POW10[-scale];
			if (a < 0x1p48) {
				double whole = double(int64_t(a)); // floor: a >= 0
				double fraction = a - whole;
				if (std::fabs(fraction - 0.5) > a * 0x1p-49) {
					// branch-free where the data decides (rounding direction, sign): those branches mispredict
					double k = whole + double(fraction > 0.5);
					if (k == 0) {
						return T(0);
					}
					double r = std::copysign(scale >= 0 ? k / POW10[scale] : k * POW10[-scale], x);
					if (!std::is_same<T, float>::value) {
						return T(r);
					}
					double ar = std::fabs(r);
					uint64_t bits;
					memcpy(&bits, &r, sizeof(bits));
					// the low 29 of 52 mantissa bits are below float precision; 1000...0 is a float midpoint
					if (ar >= double(FLT_MIN) && ar <= double(FLT_MAX) && (bits & 0x1FFFFFFFULL) != 0x10000000ULL) {
						return T(r);
					}
				}
			}
		} else if (scale > 22 && ax >= 1e-5) {
			// D (~ ax >= 1e-5) has exponent >= -5 and at most 17 digits, so its last digit weighs >= 10^-21: nothing to drop
			return value;
		}
	}
	return JavaRound(value, scale, HALF_EVEN);
}

} // namespace duckdb
