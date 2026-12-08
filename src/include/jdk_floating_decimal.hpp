/*
 * Copyright (c) 1996, 2016, Oracle and/or its affiliates. All rights reserved.
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS FILE HEADER.
 *
 * This code is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License version 2 only, as
 * published by the Free Software Foundation.  Oracle designates this
 * particular file as subject to the "Classpath" exception as provided
 * by Oracle in the LICENSE file that accompanied this code.
 *
 * This code is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License
 * version 2 for more details (a copy is included in the LICENSE file that
 * accompanied this code).
 *
 * You should have received a copy of the GNU General Public License version
 * 2 along with this work; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA.
 *
 * Please contact Oracle, 500 Oracle Parkway, Redwood Shores, CA 94065 USA
 * or visit www.oracle.com if you need additional information or have any
 * questions.
 */
/*
 * Copyright (c) 2013, 2020, Oracle and/or its affiliates. All rights reserved.
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS FILE HEADER.
 *
 * This code is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License version 2 only, as
 * published by the Free Software Foundation.  Oracle designates this
 * particular file as subject to the "Classpath" exception as provided
 * by Oracle in the LICENSE file that accompanied this code.
 *
 * This code is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License
 * version 2 for more details (a copy is included in the LICENSE file that
 * accompanied this code).
 *
 * You should have received a copy of the GNU General Public License version
 * 2 along with this work; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA.
 *
 * Please contact Oracle, 500 Oracle Parkway, Redwood Shores, CA 94065 USA
 * or visit www.oracle.com if you need additional information or have any
 * questions.
 */
/*
 * jdk_floating_decimal.hpp is derived from OpenJDK 17's src/java.base/share/classes/jdk/internal/math/FloatingDecimal.java
 * (BinaryToASCIIBuffer.dtoa and helpers) and FDBigInteger.java (whose operations dtoa needs are reimplemented on a
 * fixed-size big integer), translated to C++ for the spark_dialect DuckDB extension. It is distributed under the GNU
 * General Public License version 2 with the Classpath exception, as the files it derives from; see
 * third_party/openjdk/LICENSE and THIRD_PARTY_NOTICES.md.
 */

//===----------------------------------------------------------------------===//
// jdk_floating_decimal.hpp
//
// Bit-exact port of OpenJDK 17's binary -> decimal digit generation:
//   jdk.internal.math.FloatingDecimal.BinaryToASCIIBuffer.dtoa
//   (+ developLongDigits, roundup, estimateDecExp, getChars)
// and the parts of jdk.internal.math.FDBigInteger that it needs.
//
// This is the algorithm behind Double.toString / Float.toString on JDK <= 18
// (JDK 19 switched to Raffaello Giulietti's shortest algorithm). It sometimes
// produces one digit more than the shortest round-tripping representation,
// e.g. 2e23 -> "1.9999999999999998E23", 1e23 -> "9.999999999999999E22".
//
// Header-only, C++11, no dependencies.
//
// Notes on exactness of the port:
//  * Java long/int arithmetic wraps; the fast paths rely on that in a few
//    places (e.g. "m might overflow"). Those operations are done on unsigned
//    types and cast back, which reproduces two's complement wrapping without
//    signed-overflow UB.
//  * FDBigInteger operations used by dtoa are all value-exact (including
//    quoRemIteration, whose quotient estimate can only be too large and is
//    then corrected), so a plain fixed-size big integer gives identical results.
//  * estimateDecExp is evaluated with the products forced through memory so a
//    compiler cannot contract them into FMAs (Java forbids that contraction).
//===----------------------------------------------------------------------===//

#pragma once

#include <cstdint>
#include <cstring>
#include <string>

namespace duckdb {
namespace jdk {

namespace fd_internal {

static const int EXP_SHIFT = 52;
static const uint64_t FRACT_HOB = uint64_t(1) << EXP_SHIFT;
static const uint64_t SIGNIF_BIT_MASK = FRACT_HOB - 1;
static const uint64_t EXP_BIT_MASK = uint64_t(0x7FF) << EXP_SHIFT;
static const uint64_t SIGN_BIT_MASK = uint64_t(1) << 63;
static const int EXP_BIAS = 1023;
static const uint64_t EXP_ONE = uint64_t(EXP_BIAS) << EXP_SHIFT;
static const int MAX_SMALL_BIN_EXP = 62;
static const int MIN_SMALL_BIN_EXP = -(63 / 3);
static const int SINGLE_EXP_SHIFT = 23;
static const uint32_t SINGLE_FRACT_HOB = uint32_t(1) << SINGLE_EXP_SHIFT;
static const int SINGLE_EXP_BIAS = 127;

inline int64_t LongPow5(int i) {
	static const int64_t t[27] = {1LL,
	                              5LL,
	                              25LL,
	                              125LL,
	                              625LL,
	                              3125LL,
	                              15625LL,
	                              78125LL,
	                              390625LL,
	                              1953125LL,
	                              9765625LL,
	                              48828125LL,
	                              244140625LL,
	                              1220703125LL,
	                              6103515625LL,
	                              30517578125LL,
	                              152587890625LL,
	                              762939453125LL,
	                              3814697265625LL,
	                              19073486328125LL,
	                              95367431640625LL,
	                              476837158203125LL,
	                              2384185791015625LL,
	                              11920928955078125LL,
	                              59604644775390625LL,
	                              298023223876953125LL,
	                              1490116119384765625LL};
	return t[i];
}
static const int LONG_5_POW_LENGTH = 27;

inline int32_t SmallPow5(int i) {
	static const int32_t t[14] = {1,       5,        25,        125,       625,        3125,       15625,
	                              78125,   390625,   1953125,   9765625,   48828125,   244140625,  1220703125};
	return t[i];
}

inline int N5Bits(int i) {
	static const int t[27] = {0,  3,  5,  7,  10, 12, 14, 17, 19, 21, 24, 26, 28, 31,
	                          33, 35, 38, 40, 42, 45, 47, 49, 52, 54, 56, 59, 61};
	return t[i];
}
static const int N_5_BITS_LENGTH = 27;

inline int InsignificantDigitsForPow2(int p2) {
	static const int t[64] = {0,  0,  0,  0,  1,  1,  1,  2,  2,  2,  3,  3,  3,  3,  4,  4,  4,  5,  5,  5,  6,  6,
	                          6,  6,  7,  7,  7,  8,  8,  8,  9,  9,  9,  9,  10, 10, 10, 11, 11, 11, 12, 12, 12, 12,
	                          13, 13, 13, 14, 14, 14, 15, 15, 15, 15, 16, 16, 16, 17, 17, 17, 18, 18, 18, 19};
	if (p2 > 1 && p2 < 64) {
		return t[p2];
	}
	return 0;
}

// Java-style wrapping arithmetic.
inline int32_t WAdd32(int32_t a, int32_t b) {
	return (int32_t)((uint32_t)a + (uint32_t)b);
}
inline int32_t WMul32(int32_t a, int32_t b) {
	return (int32_t)((uint32_t)a * (uint32_t)b);
}
inline int32_t WShl32(int32_t a, int s) {
	return (int32_t)((uint32_t)a << (s & 31));
}
inline int64_t WAdd64(int64_t a, int64_t b) {
	return (int64_t)((uint64_t)a + (uint64_t)b);
}
inline int64_t WSub64(int64_t a, int64_t b) {
	return (int64_t)((uint64_t)a - (uint64_t)b);
}
inline int64_t WMul64(int64_t a, int64_t b) {
	return (int64_t)((uint64_t)a * (uint64_t)b);
}
inline int64_t WShl64(int64_t a, int s) {
	return (int64_t)((uint64_t)a << (s & 63));
}

inline int NumberOfLeadingZeros64(uint64_t v) {
	if (v == 0) {
		return 64;
	}
	int n = 0;
	while (!(v & (uint64_t(1) << 63))) {
		v <<= 1;
		n++;
	}
	return n;
}
inline int NumberOfTrailingZeros64(uint64_t v) {
	if (v == 0) {
		return 64;
	}
	int n = 0;
	while (!(v & 1)) {
		v >>= 1;
		n++;
	}
	return n;
}
inline int NumberOfLeadingZeros32(uint32_t v) {
	if (v == 0) {
		return 32;
	}
	int n = 0;
	while (!(v & 0x80000000u)) {
		v <<= 1;
		n++;
	}
	return n;
}

//===--------------------------------------------------------------------===//
// Minimal value-exact replacement for FDBigInteger
//===--------------------------------------------------------------------===//
struct BigInt {
	// Largest values handled are well below 2^1200 (5^340 * 2^53 << ~64, times 10^20).
	static const int CAPACITY = 48;
	uint32_t w[CAPACITY]; // little endian words
	int n;                // number of words; w[n-1] != 0 when n > 0

	BigInt() : n(0) {
	}
	void SetU64(uint64_t v) {
		n = 0;
		if (v) {
			w[n++] = (uint32_t)v;
			if (v >> 32) {
				w[n++] = (uint32_t)(v >> 32);
			}
		}
	}
	void Trim() {
		while (n > 0 && w[n - 1] == 0) {
			n--;
		}
	}
	bool IsZero() const {
		return n == 0;
	}
	void MulSmall(uint32_t m) {
		uint64_t carry = 0;
		for (int i = 0; i < n; i++) {
			uint64_t p = (uint64_t)w[i] * m + carry;
			w[i] = (uint32_t)p;
			carry = p >> 32;
		}
		if (carry) {
			w[n++] = (uint32_t)carry;
		}
	}
	void ShiftLeft(int shift) {
		if (n == 0 || shift == 0) {
			return;
		}
		int words = shift >> 5;
		int bits = shift & 31;
		if (bits == 0) {
			for (int i = n - 1; i >= 0; i--) {
				w[i + words] = w[i];
			}
		} else {
			uint32_t hi = w[n - 1] >> (32 - bits);
			for (int i = n - 1; i > 0; i--) {
				w[i + words] = (w[i] << bits) | (w[i - 1] >> (32 - bits));
			}
			w[words] = w[0] << bits;
			if (hi) {
				w[n + words] = hi;
				n++;
			}
		}
		for (int i = 0; i < words; i++) {
			w[i] = 0;
		}
		n += words;
	}
	static int Cmp(const BigInt &a, const BigInt &b) {
		if (a.n != b.n) {
			return a.n > b.n ? 1 : -1;
		}
		for (int i = a.n - 1; i >= 0; i--) {
			if (a.w[i] != b.w[i]) {
				return a.w[i] > b.w[i] ? 1 : -1;
			}
		}
		return 0;
	}
	// returns cmp(this, x + y)  (FDBigInteger.addAndCmp)
	int AddAndCmp(const BigInt &x, const BigInt &y) const {
		BigInt sum;
		const BigInt &big = x.n >= y.n ? x : y;
		const BigInt &small = x.n >= y.n ? y : x;
		uint64_t carry = 0;
		int i = 0;
		for (; i < small.n; i++) {
			uint64_t s = (uint64_t)big.w[i] + small.w[i] + carry;
			sum.w[i] = (uint32_t)s;
			carry = s >> 32;
		}
		for (; i < big.n; i++) {
			uint64_t s = (uint64_t)big.w[i] + carry;
			sum.w[i] = (uint32_t)s;
			carry = s >> 32;
		}
		sum.n = big.n;
		if (carry) {
			sum.w[sum.n++] = (uint32_t)carry;
		}
		return Cmp(*this, sum);
	}
	// this = a * b
	void SetMul(const BigInt &a, const BigInt &b) {
		if (a.n == 0 || b.n == 0) {
			n = 0;
			return;
		}
		int rn = a.n + b.n;
		for (int i = 0; i < rn; i++) {
			w[i] = 0;
		}
		for (int i = 0; i < a.n; i++) {
			uint64_t carry = 0;
			uint64_t av = a.w[i];
			for (int j = 0; j < b.n; j++) {
				uint64_t p = av * b.w[j] + w[i + j] + carry;
				w[i + j] = (uint32_t)p;
				carry = p >> 32;
			}
			w[i + b.n] = (uint32_t)carry;
		}
		n = rn;
		Trim();
	}
	// FDBigInteger.getNormalizationBias
	int NormalizationBias() const {
		int zeros = NumberOfLeadingZeros32(w[n - 1]);
		return (zeros < 4) ? 28 + zeros : zeros - 4;
	}
	// FDBigInteger.quoRemIteration: q = this / S; this = 10 * (this % S)
	// S must be normalized (top word has 4 leading zero bits) and q < 10.
	int QuoRemIteration(const BigInt &S) {
		if (n < S.n) {
			MulSmall(10);
			return 0;
		}
		// n == S.n here (n > S.n is impossible for q < 10 with normalized S)
		uint64_t q = (uint64_t)w[n - 1] / (uint64_t)S.w[S.n - 1];
		if (q != 0) {
			// this -= q * S, tracking the signed borrow like multDiffMe
			int64_t diff = 0;
			for (int i = 0; i < S.n; i++) {
				diff += (int64_t)w[i] - (int64_t)(q * S.w[i]);
				w[i] = (uint32_t)diff;
				diff >>= 32; // arithmetic shift
			}
			if (diff != 0) {
				// q was too big: add S back until the value becomes non-negative
				uint64_t sum = 0;
				while (sum == 0) {
					for (int i = 0; i < n; i++) {
						sum += (uint64_t)w[i] + (uint64_t)S.w[i];
						w[i] = (uint32_t)sum;
						sum >>= 32;
					}
					q -= 1;
				}
			}
			Trim();
		}
		MulSmall(10);
		return (int)q;
	}
};

struct Pow5Table {
	static const int MAX = 400;
	BigInt p[MAX];
	Pow5Table() {
		p[0].SetU64(1);
		for (int i = 1; i < MAX; i++) {
			p[i] = p[i - 1];
			p[i].MulSmall(5);
		}
	}
};

inline const BigInt &BigPow5(int i) {
	static const Pow5Table table;
	return table.p[i];
}

// FDBigInteger.valueOfPow52
inline void ValueOfPow52(BigInt &r, int p5, int p2) {
	r = BigPow5(p5);
	r.ShiftLeft(p2);
}

// FDBigInteger.valueOfMulPow52
inline void ValueOfMulPow52(BigInt &r, uint64_t value, int p5, int p2) {
	BigInt v;
	v.SetU64(value);
	if (p5 == 0) {
		r = v;
	} else {
		r.SetMul(BigPow5(p5), v);
	}
	r.ShiftLeft(p2);
}

//===--------------------------------------------------------------------===//
// BinaryToASCIIBuffer
//===--------------------------------------------------------------------===//
struct BinaryToASCIIBuffer {
	int decExponent;
	int firstDigitIndex;
	int nDigits;
	char digits[20];

	void DevelopLongDigits(int decExp, int64_t lvalue, int insignificantDigits) {
		if (insignificantDigits != 0) {
			int64_t pow10 = LongPow5(insignificantDigits) << insignificantDigits;
			int64_t residue = lvalue % pow10;
			lvalue /= pow10;
			decExp += insignificantDigits;
			if (residue >= (pow10 >> 1)) {
				lvalue++;
			}
		}
		int digitno = 20 - 1;
		int c;
		if (lvalue <= 2147483647LL) {
			int32_t ivalue = (int32_t)lvalue;
			c = ivalue % 10;
			ivalue /= 10;
			while (c == 0) {
				decExp++;
				c = ivalue % 10;
				ivalue /= 10;
			}
			while (ivalue != 0) {
				digits[digitno--] = (char)(c + '0');
				decExp++;
				c = ivalue % 10;
				ivalue /= 10;
			}
			digits[digitno] = (char)(c + '0');
		} else {
			c = (int)(lvalue % 10);
			lvalue /= 10;
			while (c == 0) {
				decExp++;
				c = (int)(lvalue % 10);
				lvalue /= 10;
			}
			while (lvalue != 0) {
				digits[digitno--] = (char)(c + '0');
				decExp++;
				c = (int)(lvalue % 10);
				lvalue /= 10;
			}
			digits[digitno] = (char)(c + '0');
		}
		this->decExponent = decExp + 1;
		this->firstDigitIndex = digitno;
		this->nDigits = 20 - digitno;
	}

	void Roundup() {
		int i = firstDigitIndex + nDigits - 1;
		int q = digits[i];
		if (q == '9') {
			while (q == '9' && i > firstDigitIndex) {
				digits[i] = '0';
				q = digits[--i];
			}
			if (q == '9') {
				decExponent += 1;
				digits[firstDigitIndex] = '1';
				return;
			}
		}
		digits[i] = (char)(q + 1);
	}

	static int EstimateDecExp(uint64_t fractBits, int binExp) {
		uint64_t d2bits = EXP_ONE | (fractBits & SIGNIF_BIT_MASK);
		double d2;
		std::memcpy(&d2, &d2bits, sizeof(d2));
		// volatile prevents FMA contraction, which Java semantics do not allow
		volatile double p1 = (d2 - 1.5) * 0.289529654;
		volatile double p2 = (double)binExp * 0.301029995663981;
		double d = (p1 + 0.176091259) + p2;
		uint64_t dBits;
		std::memcpy(&dBits, &d, sizeof(d));
		int exponent = (int)((dBits & EXP_BIT_MASK) >> EXP_SHIFT) - EXP_BIAS;
		bool isNegative = (dBits & SIGN_BIT_MASK) != 0;
		if (exponent >= 0 && exponent < 52) {
			uint64_t mask = SIGNIF_BIT_MASK >> exponent;
			int r = (int)(((dBits & SIGNIF_BIT_MASK) | FRACT_HOB) >> (EXP_SHIFT - exponent));
			return isNegative ? (((mask & dBits) == 0) ? -r : -r - 1) : r;
		} else if (exponent < 0) {
			return (((dBits & ~SIGN_BIT_MASK) == 0) ? 0 : ((isNegative) ? -1 : 0));
		} else {
			return (int)d;
		}
	}

	void Dtoa(int binExp, uint64_t fractBits, int nSignificantBits, bool isCompatibleFormat) {
		const int tailZeros = NumberOfTrailingZeros64(fractBits);
		const int nFractBits = EXP_SHIFT + 1 - tailZeros;

		int nTinyBits = nFractBits - binExp - 1;
		if (nTinyBits < 0) {
			nTinyBits = 0;
		}
		if (binExp <= MAX_SMALL_BIN_EXP && binExp >= MIN_SMALL_BIN_EXP) {
			if ((nTinyBits < LONG_5_POW_LENGTH) && ((nFractBits + N5Bits(nTinyBits)) < 64)) {
				if (nTinyBits == 0) {
					int insignificant;
					if (binExp > nSignificantBits) {
						insignificant = InsignificantDigitsForPow2(binExp - nSignificantBits - 1);
					} else {
						insignificant = 0;
					}
					if (binExp >= EXP_SHIFT) {
						fractBits <<= (binExp - EXP_SHIFT);
					} else {
						fractBits >>= (EXP_SHIFT - binExp);
					}
					DevelopLongDigits(0, (int64_t)fractBits, insignificant);
					return;
				}
			}
		}

		int decExp = EstimateDecExp(fractBits, binExp);
		int B2, B5;
		int S2, S5;
		int M2, M5;

		B5 = decExp < 0 ? -decExp : 0;
		B2 = B5 + nTinyBits + binExp;

		S5 = decExp > 0 ? decExp : 0;
		S2 = S5 + nTinyBits;

		M5 = B5;
		M2 = B2 - nSignificantBits;

		fractBits >>= tailZeros;
		B2 -= nFractBits - 1;
		int common2factor = B2 < S2 ? B2 : S2;
		B2 -= common2factor;
		S2 -= common2factor;
		M2 -= common2factor;

		if (nFractBits == 1) {
			M2 -= 1;
		}

		if (M2 < 0) {
			B2 -= M2;
			S2 -= M2;
			M2 = 0;
		}

		int ndigit = 0;
		bool low, high;
		int64_t lowDigitDifference;
		int q;

		int Bbits = nFractBits + B2 + ((B5 < N_5_BITS_LENGTH) ? N5Bits(B5) : (B5 * 3));
		int tenSbits = S2 + 1 + (((S5 + 1) < N_5_BITS_LENGTH) ? N5Bits(S5 + 1) : ((S5 + 1) * 3));
		if (Bbits < 64 && tenSbits < 64) {
			if (Bbits < 32 && tenSbits < 32) {
				int32_t b = WShl32(WMul32((int32_t)fractBits, SmallPow5(B5)), B2);
				int32_t s = WShl32(SmallPow5(S5), S2);
				int32_t m = WShl32(SmallPow5(M5), M2);
				int32_t tens = WMul32(s, 10);
				ndigit = 0;
				q = b / s;
				b = WMul32(10, b % s);
				m = WMul32(m, 10);
				low = (b < m);
				high = (WAdd32(b, m) > tens);
				if ((q == 0) && !high) {
					decExp--;
				} else {
					digits[ndigit++] = (char)('0' + q);
				}
				if (!isCompatibleFormat || decExp < -3 || decExp >= 8) {
					high = low = false;
				}
				while (!low && !high) {
					q = b / s;
					b = WMul32(10, b % s);
					m = WMul32(m, 10);
					if (m > 0) {
						low = (b < m);
						high = (WAdd32(b, m) > tens);
					} else {
						low = true;
						high = true;
					}
					digits[ndigit++] = (char)('0' + q);
				}
				lowDigitDifference = (int64_t)(int32_t)((uint32_t)b * 2u - (uint32_t)tens);
			} else {
				int64_t b = WShl64(WMul64((int64_t)fractBits, LongPow5(B5)), B2);
				int64_t s = WShl64(LongPow5(S5), S2);
				int64_t m = WShl64(LongPow5(M5), M2);
				int64_t tens = WMul64(s, 10);
				ndigit = 0;
				q = (int)(b / s);
				b = WMul64(10, b % s);
				m = WMul64(m, 10);
				low = (b < m);
				high = (WAdd64(b, m) > tens);
				if ((q == 0) && !high) {
					decExp--;
				} else {
					digits[ndigit++] = (char)('0' + q);
				}
				if (!isCompatibleFormat || decExp < -3 || decExp >= 8) {
					high = low = false;
				}
				while (!low && !high) {
					q = (int)(b / s);
					b = WMul64(10, b % s);
					m = WMul64(m, 10);
					if (m > 0) {
						low = (b < m);
						high = (WAdd64(b, m) > tens);
					} else {
						low = true;
						high = true;
					}
					digits[ndigit++] = (char)('0' + q);
				}
				lowDigitDifference = WSub64(WShl64(b, 1), tens);
			}
		} else {
			BigInt Sval;
			ValueOfPow52(Sval, S5, S2);
			int shiftBias = Sval.NormalizationBias();
			Sval.ShiftLeft(shiftBias);

			BigInt Bval;
			ValueOfMulPow52(Bval, fractBits, B5, B2 + shiftBias);
			BigInt Mval;
			ValueOfPow52(Mval, M5 + 1, M2 + shiftBias + 1);
			BigInt tenSval;
			ValueOfPow52(tenSval, S5 + 1, S2 + shiftBias + 1);

			ndigit = 0;
			q = Bval.QuoRemIteration(Sval);
			low = BigInt::Cmp(Bval, Mval) < 0;
			high = tenSval.AddAndCmp(Bval, Mval) <= 0;
			if ((q == 0) && !high) {
				decExp--;
			} else {
				digits[ndigit++] = (char)('0' + q);
			}
			if (!isCompatibleFormat || decExp < -3 || decExp >= 8) {
				high = low = false;
			}
			while (!low && !high) {
				q = Bval.QuoRemIteration(Sval);
				Mval.MulSmall(10);
				low = BigInt::Cmp(Bval, Mval) < 0;
				high = tenSval.AddAndCmp(Bval, Mval) <= 0;
				digits[ndigit++] = (char)('0' + q);
			}
			if (high && low) {
				Bval.ShiftLeft(1);
				lowDigitDifference = BigInt::Cmp(Bval, tenSval);
			} else {
				lowDigitDifference = 0;
			}
		}
		this->decExponent = decExp + 1;
		this->firstDigitIndex = 0;
		this->nDigits = ndigit;
		if (high) {
			if (low) {
				if (lowDigitDifference == 0) {
					if ((digits[firstDigitIndex + nDigits - 1] & 1) != 0) {
						Roundup();
					}
				} else if (lowDigitDifference > 0) {
					Roundup();
				}
			} else {
				Roundup();
			}
		}
	}

	// getBinaryToASCIIConverter(double, isCompatibleFormat); value must be finite, non-zero (sign ignored)
	void ConvertDouble(double value, bool isCompatibleFormat) {
		uint64_t dBits;
		std::memcpy(&dBits, &value, sizeof(dBits));
		uint64_t fractBits = dBits & SIGNIF_BIT_MASK;
		int binExp = (int)((dBits & EXP_BIT_MASK) >> EXP_SHIFT);
		int nSignificantBits;
		if (binExp == 0) {
			int leadingZeros = NumberOfLeadingZeros64(fractBits);
			int shift = leadingZeros - (63 - EXP_SHIFT);
			fractBits <<= shift;
			binExp = 1 - shift;
			nSignificantBits = 64 - leadingZeros;
		} else {
			fractBits |= FRACT_HOB;
			nSignificantBits = EXP_SHIFT + 1;
		}
		binExp -= EXP_BIAS;
		Dtoa(binExp, fractBits, nSignificantBits, isCompatibleFormat);
	}

	// getBinaryToASCIIConverter(float); value must be finite, non-zero (sign ignored)
	void ConvertFloat(float value) {
		uint32_t fBits;
		std::memcpy(&fBits, &value, sizeof(fBits));
		uint32_t fractBits = fBits & (SINGLE_FRACT_HOB - 1);
		int binExp = (int)((fBits & 0x7F800000u) >> SINGLE_EXP_SHIFT);
		int nSignificantBits;
		if (binExp == 0) {
			int leadingZeros = NumberOfLeadingZeros32(fractBits);
			int shift = leadingZeros - (31 - SINGLE_EXP_SHIFT);
			fractBits <<= shift;
			binExp = 1 - shift;
			nSignificantBits = 32 - leadingZeros;
		} else {
			fractBits |= SINGLE_FRACT_HOB;
			nSignificantBits = SINGLE_EXP_SHIFT + 1;
		}
		binExp -= SINGLE_EXP_BIAS;
		Dtoa(binExp, ((uint64_t)fractBits) << (EXP_SHIFT - SINGLE_EXP_SHIFT), nSignificantBits, true);
	}

	// BinaryToASCIIBuffer.getChars (without the sign)
	void AppendJavaFormat(std::string &result) const {
		const char *d = digits + firstDigitIndex;
		if (decExponent > 0 && decExponent < 8) {
			int charLength = nDigits < decExponent ? nDigits : decExponent;
			result.append(d, charLength);
			if (charLength < decExponent) {
				result.append(decExponent - charLength, '0');
				result += ".0";
			} else {
				result += '.';
				if (charLength < nDigits) {
					result.append(d + charLength, nDigits - charLength);
				} else {
					result += '0';
				}
			}
		} else if (decExponent <= 0 && decExponent > -3) {
			result += "0.";
			if (decExponent != 0) {
				result.append(-decExponent, '0');
			}
			result.append(d, nDigits);
		} else {
			result += d[0];
			result += '.';
			if (nDigits > 1) {
				result.append(d + 1, nDigits - 1);
			} else {
				result += '0';
			}
			result += 'E';
			int e;
			if (decExponent <= 0) {
				result += '-';
				e = -decExponent + 1;
			} else {
				e = decExponent - 1;
			}
			char buf[4];
			int len = 0;
			if (e <= 9) {
				buf[len++] = (char)(e + '0');
			} else if (e <= 99) {
				buf[len++] = (char)(e / 10 + '0');
				buf[len++] = (char)(e % 10 + '0');
			} else {
				buf[len++] = (char)(e / 100 + '0');
				e %= 100;
				buf[len++] = (char)(e / 10 + '0');
				buf[len++] = (char)(e % 10 + '0');
			}
			result.append(buf, len);
		}
	}
};

} // namespace fd_internal

//! digits and decimal exponent of Java's (JDK <= 18) Double.toString / Float.toString for a finite, positive, non-zero value
//! value == 0.d1d2d3... * 10^decimal_exponent (FloatingDecimal's decExponent); digits has no trailing zeros.
//! If is_float, value must be a float widened to double; the float conversion path is used.
inline void FloatingDecimalDigits(double value, bool is_float, std::string &digits, int &decimal_exponent) {
	fd_internal::BinaryToASCIIBuffer buf;
	if (is_float) {
		buf.ConvertFloat((float)value);
	} else {
		buf.ConvertDouble(value, true);
	}
	int n = buf.nDigits;
	const char *d = buf.digits + buf.firstDigitIndex;
	while (n > 1 && d[n - 1] == '0') {
		n--;
	}
	digits.assign(d, n);
	decimal_exponent = buf.decExponent;
}

//! Exact equivalent of Java's (JDK <= 18) Double.toString(v), or Float.toString((float)v) if is_float
inline std::string JavaDoubleToString(double v, bool is_float) {
	bool negative;
	bool is_inf;
	bool is_nan;
	bool is_zero;
	if (is_float) {
		float f = (float)v;
		uint32_t bits;
		std::memcpy(&bits, &f, sizeof(bits));
		negative = (bits >> 31) != 0;
		uint32_t mag = bits & 0x7FFFFFFFu;
		is_nan = mag > 0x7F800000u;
		is_inf = mag == 0x7F800000u;
		is_zero = mag == 0;
	} else {
		uint64_t bits;
		std::memcpy(&bits, &v, sizeof(bits));
		negative = (bits >> 63) != 0;
		uint64_t mag = bits & ~fd_internal::SIGN_BIT_MASK;
		is_nan = mag > fd_internal::EXP_BIT_MASK;
		is_inf = mag == fd_internal::EXP_BIT_MASK;
		is_zero = mag == 0;
	}
	if (is_nan) {
		return "NaN";
	}
	if (is_inf) {
		return negative ? "-Infinity" : "Infinity";
	}
	if (is_zero) {
		return negative ? "-0.0" : "0.0";
	}
	double a = negative ? -v : v;
	fd_internal::BinaryToASCIIBuffer buf;
	if (is_float) {
		buf.ConvertFloat((float)a);
	} else {
		buf.ConvertDouble(a, true);
	}
	std::string result;
	if (negative) {
		result += '-';
	}
	buf.AppendJavaFormat(result);
	return result;
}

} // namespace jdk
} // namespace duckdb
