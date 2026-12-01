// Equivalence check of the round / bround fast path (SparkRound) against the exact Java-digits path (JavaRound) and
// against the std::string implementation JavaRound replaced (OriginalJavaRound, copied verbatim from commit 70b3aa6),
// bit for bit, on random and adversarial doubles and floats, HALF_UP and HALF_EVEN.
//
//   g++ -O2 -std=c++17 -pthread -Isrc/include test/round/round_equivalence.cpp -o /tmp/round_eq && /tmp/round_eq [millions]
//
// or scripts/check_round_equivalence.sh [millions]. `millions` scales every category (default 4). Exit status 1 on
// any mismatch.
#include "spark_round.hpp"

#include <atomic>
#include <cstdio>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using duckdb::JavaDigits;
using duckdb::JavaRound;
using duckdb::SparkRound;
using std::string;
using idx_t = uint64_t;

template <class T>
T OriginalJavaRound(T value, int32_t scale_p, bool half_even) {
	if (std::isnan(value) || std::isinf(value)) {
		return value;
	}
	if (value == 0) {
		return T(0);
	}
	// a FLOAT goes through Double.toString of the widened value (BigDecimal(f.toDouble))
	bool negative = value < 0;
	char digit_chars[32];
	int exponent;
	string digits(digit_chars, JavaDigits(double(value), digit_chars, exponent));
	auto scale = int64_t(scale_p);
	auto n = int64_t(digits.size());
	// the weight of the last digit is 10^(exponent - n + 1); digits below 10^-scale are dropped
	auto drop = -scale - (exponent - n + 1);
	if (drop <= 0) {
		return value;
	}
	string kept;
	if (drop <= n) {
		kept = digits.substr(0, idx_t(n - drop));
		auto first = digits[idx_t(n - drop)];
		bool rest = digits.find_first_not_of('0', idx_t(n - drop + 1)) != string::npos;
		bool odd = !kept.empty() && (kept.back() - '0') % 2 == 1;
		if (first > '5' || (first == '5' && (rest || !half_even || odd))) {
			idx_t i = kept.size();
			while (i > 0 && kept[i - 1] == '9') {
				kept[--i] = '0';
			}
			if (i == 0) {
				kept = "1" + kept;
			} else {
				kept[i - 1]++;
			}
		}
	}
	if (kept.find_first_not_of('0') == string::npos) {
		return T(0);
	}
	auto text = (negative ? "-" : "") + kept + "e" + std::to_string(-scale);
	if (std::is_same<T, float>::value) {
		return T(std::strtof(text.c_str(), nullptr));
	}
	return T(std::strtod(text.c_str(), nullptr));
}

namespace {

struct Rng {
	uint64_t s;
	explicit Rng(uint64_t seed) : s(seed * 0x9E3779B97F4A7C15ULL + 1) {
	}
	uint64_t next() {
		uint64_t z = (s += 0x9E3779B97F4A7C15ULL);
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
		z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
		return z ^ (z >> 31);
	}
	int64_t range(int64_t lo, int64_t hi) { // inclusive
		return lo + int64_t(next() % uint64_t(hi - lo + 1));
	}
	double unit() {
		return double(next() >> 11) * 0x1p-53;
	}
};

std::atomic<uint64_t> checks {0};
std::atomic<uint64_t> values {0};
std::atomic<uint64_t> failures {0};
std::mutex report_lock;

template <class T>
bool SameBits(T a, T b) {
	return memcmp(&a, &b, sizeof(T)) == 0;
}

template <class T>
void Report(const char *what, T value, int32_t scale, bool half_even, T fast, T exact, T original) {
	std::lock_guard<std::mutex> guard(report_lock);
	if (failures++ < 30) {
		printf("MISMATCH %s %s value=%.17g scale=%d %s: fast=%.17g exact=%.17g original=%.17g\n", what,
		       std::is_same<T, float>::value ? "float" : "double", double(value), scale,
		       half_even ? "HALF_EVEN" : "HALF_UP", double(fast), double(exact), double(original));
	}
}

template <class T>
void Check(const char *what, T value, int32_t scale) {
	T fast_up = SparkRound<T, false>(value, scale);
	T fast_even = SparkRound<T, true>(value, scale);
	T exact_up = JavaRound(value, scale, false);
	T exact_even = JavaRound(value, scale, true);
	T orig_up = OriginalJavaRound(value, scale, false);
	T orig_even = OriginalJavaRound(value, scale, true);
	if (!SameBits(fast_up, exact_up) || !SameBits(exact_up, orig_up)) {
		Report(what, value, scale, false, fast_up, exact_up, orig_up);
	}
	if (!SameBits(fast_even, exact_even) || !SameBits(exact_even, orig_even)) {
		Report(what, value, scale, true, fast_even, exact_even, orig_even);
	}
	checks += 2;
}

//! the value at random scales, plus the scales that cut its Java digits at the last, second-to-last and first digit
template <class T>
void CheckScales(const char *what, T value, Rng &rng, bool all_scales) {
	values++;
	if (all_scales) {
		for (int32_t s = -20; s <= 20; s++) {
			Check(what, value, s);
			Check(what, -value, s);
		}
	} else {
		Check(what, value, int32_t(rng.range(-20, 20)));
		Check(what, -value, int32_t(rng.range(-25, 25)));
	}
	if (value != 0 && std::isfinite(value)) {
		char digits[32];
		int exponent;
		auto n = int32_t(JavaDigits(double(value), digits, exponent));
		int32_t last = n - 1 - exponent; // the scale that keeps every digit
		for (int32_t s : {last, last - 1, last - 2, -exponent, -exponent - 1, -exponent + 1}) {
			Check(what, value, s);
		}
	}
}

double DecimalDouble(Rng &rng, int max_digits, int lo_exp, int hi_exp, bool tie) {
	char text[64];
	int nd = int(rng.range(1, max_digits));
	int len = 0;
	for (int i = 0; i < nd; i++) {
		text[len++] = char('0' + (i == 0 ? rng.range(1, 9) : rng.range(0, 9)));
	}
	if (tie) {
		text[len - 1] = '5';
	}
	len += snprintf(text + len, sizeof(text) - len, "e%d", int(rng.range(lo_exp, hi_exp)));
	return std::strtod(text, nullptr);
}

void Worker(int id, uint64_t per_category) {
	Rng rng(uint64_t(id) * 1000003 + 17);
	const uint64_t n = per_category;
	// 1. doubles from random bits (every exponent, subnormals, NaN, infinities)
	for (uint64_t i = 0; i < n; i++) {
		uint64_t bits = rng.next();
		double v;
		memcpy(&v, &bits, sizeof(v));
		CheckScales<double>("random-bits", v, rng, false);
	}
	// 2. short decimals over a wide exponent range: 0.285, 2.675, 1.005, 1234.5e-7 ...
	for (uint64_t i = 0; i < n; i++) {
		CheckScales<double>("decimal", DecimalDouble(rng, 17, -30, 25, false), rng, false);
		CheckScales<double>("decimal-tie", DecimalDouble(rng, 16, -30, 25, true), rng, false);
		CheckScales<double>("short-tie", DecimalDouble(rng, 6, -12, 12, true), rng, false);
	}
	// 3. uniform values like the benchmark's, at many magnitudes
	for (uint64_t i = 0; i < n; i++) {
		double v = (rng.unit() - 0.5) * std::pow(10.0, double(rng.range(-8, 16)));
		CheckScales<double>("uniform", v, rng, false);
	}
	// 4. a few ulps around half integers, powers of ten and their 9..95 neighbours, at every scale
	for (uint64_t i = 0; i < n / 20; i++) {
		int p = int(rng.range(-18, 18));
		double base;
		switch (rng.range(0, 4)) {
		case 0:
			base = std::pow(10.0, p);
			break;
		case 1:
			base = (double(rng.range(0, 999)) + 0.5) * std::pow(10.0, p);
			break;
		case 2:
			base = (1 - 0.5 * std::pow(10.0, -double(rng.range(1, 6)))) * std::pow(10.0, p); // 0.95, 9.995 ...
			break;
		case 3:
			base = std::strtod(("9.9999999999999995e" + std::to_string(p)).c_str(), nullptr);
			break;
		default:
			base = DecimalDouble(rng, 17, p, p, true);
			break;
		}
		int steps = int(rng.range(-4, 4));
		for (int s = 0; s < std::abs(steps); s++) {
			base = std::nextafter(base, steps > 0 ? INFINITY : 0.0);
		}
		CheckScales<double>("boundary", base, rng, true);
	}
	// 5. floats: random bits, short decimals, ties
	for (uint64_t i = 0; i < n; i++) {
		uint32_t bits = uint32_t(rng.next());
		float f;
		memcpy(&f, &bits, sizeof(f));
		CheckScales<float>("float-random-bits", f, rng, false);
		char text[64];
		snprintf(text, sizeof(text), "%.*fe%d", int(rng.range(0, 7)), rng.unit() * 10, int(rng.range(-12, 12)));
		CheckScales<float>("float-decimal", std::strtof(text, nullptr), rng, false);
		CheckScales<float>("float-tie", float(DecimalDouble(rng, 7, -10, 10, true)), rng, false);
		CheckScales<float>("float-uniform", float((rng.unit() - 0.5) * std::pow(10.0, double(rng.range(-6, 9)))),
		                   rng, false);
	}
	// 6. floats near ties at every scale
	for (uint64_t i = 0; i < n / 20; i++) {
		float f = std::strtof(("0." + std::to_string(rng.range(1, 99999)) + "5e" + std::to_string(rng.range(-8, 8)))
		                          .c_str(),
		                      nullptr);
		int steps = int(rng.range(-2, 2));
		for (int s = 0; s < std::abs(steps); s++) {
			f = std::nextafter(f, steps > 0 ? INFINITY : 0.0f);
		}
		CheckScales<float>("float-boundary", f, rng, true);
	}
}

void Fixed() {
	Rng rng(1);
	const double doubles[] = {0.285,    2.675,     1.005,   0.5,      1.5,       2.5,      -2.5,     0.125,
	                          0.375,    1e-300,    5e-324,  4.9e-324, DBL_MAX,   -DBL_MAX, DBL_MIN,  1e22,
	                          1e23,     9.5,       99.5,    999.5,    0.05,      0.15,     0.25,     0.35,
	                          1.45,     1.55,      -0.4,    -0.0,     0.0,       INFINITY, -INFINITY, NAN,
	                          123456789012345678.0, 4503599627370495.5, 9007199254740993.0, 0x1p52, 0x1p48 - 0.5,
	                          281474976710655.5, 0.49999999999999994, 0.5000000000000001, 1.0000000000000002};
	for (double v : doubles) {
		CheckScales<double>("fixed", v, rng, true);
	}
	const float floats[] = {0.285f, 2.675f, 1.005f, 0.5f, 2.5f, FLT_MAX, FLT_MIN, 1.4e-45f, 16777215.5f,
	                        3.4e38f, 0.1f, 1e10f, -0.0f, INFINITY, NAN};
	for (float f : floats) {
		CheckScales<float>("fixed", f, rng, true);
	}
	// k x 10^d (d >= 1, k < 2^25) whose correctly rounded double is a float midpoint without being one: the inputs
	// next to them, where a FLOAT result rounded twice (to double, then float) could differ from strtof
	static const double POW10[] = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
	                               1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
	for (int d = 1; d <= 22; d++) {
		for (int64_t k = 1; k < (int64_t(1) << 25); k++) {
			double r = double(k) * POW10[d];
			uint64_t bits;
			memcpy(&bits, &r, sizeof(bits));
			if ((bits & 0x1FFFFFFFULL) != 0x10000000ULL || std::fma(double(k), POW10[d], -r) == 0 || r > FLT_MAX) {
				continue;
			}
			float near = float(r);
			for (float f : {std::nextafter(near, 0.0f), near, std::nextafter(near, INFINITY)}) {
				for (int32_t s = -d - 1; s <= -d + 1; s++) {
					Check("float-midpoint", f, s);
				}
			}
		}
	}
	for (int32_t s : {-400, -330, -309, -308, -23, 23, 30, 308, 309, 330, 400, INT32_MIN + 1, INT32_MAX}) {
		for (double v : doubles) {
			Check("extreme-scale", v, s);
		}
		for (float f : floats) {
			Check("extreme-scale", f, s);
		}
	}
}

} // namespace

int main(int argc, char **argv) {
	double millions = argc > 1 ? std::atof(argv[1]) : 4;
	auto per_category = uint64_t(millions * 1e6 / 4);
	Fixed();
	std::vector<std::thread> threads;
	for (int i = 0; i < 4; i++) {
		threads.emplace_back(Worker, i, per_category);
	}
	for (auto &t : threads) {
		t.join();
	}
	printf("%llu values, %llu (value, scale, mode) checks, %llu mismatches\n", (unsigned long long)values.load(),
	       (unsigned long long)checks.load(), (unsigned long long)failures.load());
	return failures ? 1 : 0;
}
