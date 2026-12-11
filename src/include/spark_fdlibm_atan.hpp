#pragma once

// ====================================================
// Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//
// Developed at SunSoft, a Sun Microsystems, Inc. business.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.
// ====================================================
#include <cmath>
#include <cstdint>
#include <cstring>

// Java evaluates every operation rounded: no fused multiply-add (the extension builds with -march=x86-64-v3, where GCC
// would otherwise contract a * b + c into an FMA and move results by an ulp)
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC push_options
#pragma GCC optimize("fp-contract=off")
#endif
#if defined(__clang__)
#pragma clang fp contract(off)
#endif

namespace duckdb {

//! fdlibm 5.3 (Sun Microsystems; permission to use, copy, modify and distribute freely granted, provided this notice is
//! preserved) s_atan.c and e_atan2.c, which java.lang.StrictMath.atan / atan2 run and java.lang.Math.atan / atan2
//! delegate to (no HotSpot intrinsic): bit for bit Java's results, where the C library can be an ulp away
namespace fdlibm {

inline int32_t High(double x) {
	uint64_t bits;
	memcpy(&bits, &x, sizeof(bits));
	return int32_t(bits >> 32);
}
inline uint32_t Low(double x) {
	uint64_t bits;
	memcpy(&bits, &x, sizeof(bits));
	return uint32_t(bits);
}
inline double FromBits(uint64_t bits) {
	double x;
	memcpy(&x, &bits, sizeof(x));
	return x;
}

inline double Atan(double x) {
	static const double atanhi[] = {FromBits(0x3FDDAC670561BB4FULL), FromBits(0x3FE921FB54442D18ULL),
	                                FromBits(0x3FEF730BD281F69BULL), FromBits(0x3FF921FB54442D18ULL)};
	static const double atanlo[] = {FromBits(0x3C7A2B7F222F65E2ULL), FromBits(0x3C81A62633145C07ULL),
	                                FromBits(0x3C7007887AF0CBBDULL), FromBits(0x3C91A62633145C07ULL)};
	static const double aT[] = {FromBits(0x3FD555555555550DULL), FromBits(0xBFC999999998EBC4ULL),
	                            FromBits(0x3FC24924920083FFULL), FromBits(0xBFBC71C6FE231671ULL),
	                            FromBits(0x3FB745CDC54C206EULL), FromBits(0xBFB3B0F2AF749A6DULL),
	                            FromBits(0x3FB10D66A0D03D51ULL), FromBits(0xBFADDE2D52DEFD9AULL),
	                            FromBits(0x3FA97B4B24760DEBULL), FromBits(0xBFA2B4442C6A6C2FULL),
	                            FromBits(0x3F90AD3AE322DA11ULL)};
	const double one = 1.0, huge = 1.0e300;
	int32_t hx = High(x);
	int32_t ix = hx & 0x7fffffff;
	int id;
	if (ix >= 0x44100000) { // |x| >= 2^66
		if (ix > 0x7ff00000 || (ix == 0x7ff00000 && Low(x) != 0)) {
			return x + x; // NaN
		}
		return hx > 0 ? atanhi[3] + atanlo[3] : -atanhi[3] - atanlo[3];
	}
	if (ix < 0x3fdc0000) { // |x| < 0.4375
		if (ix < 0x3e200000) { // |x| < 2^-29
			if (huge + x > one) {
				return x;
			}
		}
		id = -1;
	} else {
		x = std::fabs(x);
		if (ix < 0x3ff30000) { // |x| < 1.1875
			if (ix < 0x3fe60000) { // 7/16 <= |x| < 11/16
				id = 0;
				x = (2.0 * x - one) / (2.0 + x);
			} else { // 11/16 <= |x| < 19/16
				id = 1;
				x = (x - one) / (x + one);
			}
		} else {
			if (ix < 0x40038000) { // |x| < 2.4375
				id = 2;
				x = (x - 1.5) / (one + 1.5 * x);
			} else { // 2.4375 <= |x| < 2^66
				id = 3;
				x = -1.0 / x;
			}
		}
	}
	volatile double zv = x * x; // no FMA contraction (Java evaluates each operation rounded)
	double z = zv;
	volatile double wv = z * z;
	double w = wv;
	double s1 = z * (aT[0] + w * (aT[2] + w * (aT[4] + w * (aT[6] + w * (aT[8] + w * aT[10])))));
	double s2 = w * (aT[1] + w * (aT[3] + w * (aT[5] + w * (aT[7] + w * aT[9]))));
	if (id < 0) {
		return x - x * (s1 + s2);
	}
	z = atanhi[id] - ((x * (s1 + s2) - atanlo[id]) - x);
	return hx < 0 ? -z : z;
}

inline double Atan2(double y, double x) {
	const double tiny = 1.0e-300, zero = 0.0;
	const double pi_o_4 = FromBits(0x3FE921FB54442D18ULL), pi_o_2 = FromBits(0x3FF921FB54442D18ULL),
	             pi = FromBits(0x400921FB54442D18ULL), pi_lo = FromBits(0x3CA1A62633145C07ULL);
	int32_t hx = High(x), ix = hx & 0x7fffffff;
	uint32_t lx = Low(x);
	int32_t hy = High(y), iy = hy & 0x7fffffff;
	uint32_t ly = Low(y);
	if ((uint32_t(ix) | ((lx | (0u - lx)) >> 31)) > 0x7ff00000u || (uint32_t(iy) | ((ly | (0u - ly)) >> 31)) > 0x7ff00000u) {
		return x + y; // NaN
	}
	if (((uint32_t(hx) - 0x3ff00000u) | lx) == 0) {
		return Atan(y); // x = 1.0
	}
	int m = ((hy >> 31) & 1) | ((hx >> 30) & 2); // 2 * sign(x) + sign(y)
	if ((uint32_t(iy) | ly) == 0) {
		switch (m) {
		case 0:
		case 1:
			return y;
		case 2:
			return pi + tiny;
		default:
			return -pi - tiny;
		}
	}
	if ((uint32_t(ix) | lx) == 0) {
		return hy < 0 ? -pi_o_2 - tiny : pi_o_2 + tiny;
	}
	if (ix == 0x7ff00000) {
		if (iy == 0x7ff00000) {
			switch (m) {
			case 0:
				return pi_o_4 + tiny;
			case 1:
				return -pi_o_4 - tiny;
			case 2:
				return 3.0 * pi_o_4 + tiny;
			default:
				return -3.0 * pi_o_4 - tiny;
			}
		}
		switch (m) {
		case 0:
			return zero;
		case 1:
			return -zero;
		case 2:
			return pi + tiny;
		default:
			return -pi - tiny;
		}
	}
	if (iy == 0x7ff00000) {
		return hy < 0 ? -pi_o_2 - tiny : pi_o_2 + tiny;
	}
	int k = (iy - ix) >> 20;
	double z;
	if (k > 60) {
		z = pi_o_2 + 0.5 * pi_lo;
	} else if (hx < 0 && k < -60) {
		z = 0.0;
	} else {
		z = Atan(std::fabs(y / x));
	}
	switch (m) {
	case 0:
		return z;
	case 1:
		return -z;
	case 2:
		return pi - (z - pi_lo);
	default:
		return (z - pi_lo) - pi;
	}
}

} // namespace fdlibm
} // namespace duckdb

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC pop_options
#endif
