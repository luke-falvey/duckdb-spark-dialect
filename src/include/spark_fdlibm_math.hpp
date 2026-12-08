#pragma once
#include <cmath>
#include <cstdint>
#include <cstring>

#include "spark_fdlibm_atan.hpp"

// Java evaluates every operation rounded: no fused multiply-add (the extension builds with -march=x86-64-v3, where GCC
// would otherwise contract a * b + c into an FMA and move results by an ulp)
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC push_options
#pragma GCC optimize("fp-contract=off")
#endif
#if defined(__clang__)
#pragma clang fp contract(off)
#endif

// ====================================================
// Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
//
// Developed at SunSoft, a Sun Microsystems, Inc. business.
// Permission to use, copy, modify, and distribute this
// software is freely granted, provided that this notice
// is preserved.
// ====================================================
//
// Transcribed from netlib fdlibm 5.3: e_hypot.c, e_asin.c, e_acos.c, e_sinh.c, e_cosh.c, s_tanh.c, s_expm1.c, s_log1p.c,
// e_exp.c, e_log.c, e_log10.c and e_pow.c. java.lang.Math hypot / asin / acos / sinh / cosh / tanh / expm1 / log1p
// delegate to StrictMath (fdlibm, no HotSpot intrinsic) in Java 17, so these reproduce Java's results bit for bit,
// where the C library can be an ulp away. Exp / Log / Log10 / Pow reproduce java.lang.StrictMath exp / log / log10 /
// pow; java.lang.Math's versions of those four are HotSpot intrinsics and need not match them.

namespace duckdb {
namespace fdlibm {

//! x with its high word replaced (fdlibm's __HI(x) = hi)
inline double WithHigh(double x, int32_t hi) {
	return FromBits((uint64_t(uint32_t(hi)) << 32) | Low(x));
}
//! x with its low word replaced (fdlibm's __LO(x) = lo)
inline double WithLow(double x, uint32_t lo) {
	return FromBits((uint64_t(uint32_t(High(x))) << 32) | lo);
}
//! x with k added to its exponent field (fdlibm's __HI(x) += k << 20)
inline double AddExponent(double x, int k) {
	return WithHigh(x, int32_t(uint32_t(High(x)) + (uint32_t(k) << 20)));
}

//! fdlibm __ieee754_exp (e_exp.c); matches StrictMath.exp
inline double Exp(double x) {
	const double one = 1.0, huge = 1.0e300;
	const double halF[2] = {0.5, -0.5};
	const double twom1000 = FromBits(0x0170000000000000ULL);
	const double o_threshold = FromBits(0x40862E42FEFA39EFULL);
	const double u_threshold = FromBits(0xC0874910D52D3051ULL);
	const double ln2HI[2] = {FromBits(0x3FE62E42FEE00000ULL), FromBits(0xBFE62E42FEE00000ULL)};
	const double ln2LO[2] = {FromBits(0x3DEA39EF35793C76ULL), FromBits(0xBDEA39EF35793C76ULL)};
	const double invln2 = FromBits(0x3FF71547652B82FEULL);
	const double P1 = FromBits(0x3FC555555555553EULL), P2 = FromBits(0xBF66C16C16BEBD93ULL),
	             P3 = FromBits(0x3F11566AAF25DE2CULL), P4 = FromBits(0xBEBBBD41C5D26BF1ULL),
	             P5 = FromBits(0x3E66376972BEA4D0ULL);
	double hi = 0, lo = 0, c, t, y;
	int k = 0;
	uint32_t hx = uint32_t(High(x));
	int xsb = int((hx >> 31) & 1);
	hx &= 0x7fffffff;
	if (hx >= 0x40862E42) { // |x| >= 709.78...
		if (hx >= 0x7ff00000) {
			if (((hx & 0xfffff) | Low(x)) != 0) {
				return x + x; // NaN
			}
			return xsb == 0 ? x : 0.0; // exp(+-inf) = {inf, 0}
		}
		if (x > o_threshold) {
			return huge * huge; // overflow
		}
		if (x < u_threshold) {
			return twom1000 * twom1000; // underflow
		}
	}
	if (hx > 0x3fd62e42) {     // |x| > 0.5 ln2
		if (hx < 0x3FF0A2B2) { // and |x| < 1.5 ln2
			hi = x - ln2HI[xsb];
			lo = ln2LO[xsb];
			k = 1 - xsb - xsb;
		} else {
			k = int(invln2 * x + halF[xsb]);
			t = k;
			hi = x - t * ln2HI[0]; // t * ln2HI is exact here
			lo = t * ln2LO[0];
		}
		x = hi - lo;
	} else if (hx < 0x3e300000) { // |x| < 2^-28
		if (huge + x > one) {
			return one + x;
		}
	} else {
		k = 0;
	}
	t = x * x;
	c = x - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
	if (k == 0) {
		return one - ((x * c) / (c - 2.0) - x);
	}
	y = one - ((lo - (x * c) / (2.0 - c)) - hi);
	if (k >= -1021) {
		return AddExponent(y, k);
	}
	return AddExponent(y, k + 1000) * twom1000;
}

//! fdlibm __ieee754_log (e_log.c)
inline double Log(double x) {
	const double ln2_hi = FromBits(0x3FE62E42FEE00000ULL), ln2_lo = FromBits(0x3DEA39EF35793C76ULL);
	const double two54 = FromBits(0x4350000000000000ULL);
	const double Lg1 = FromBits(0x3FE5555555555593ULL), Lg2 = FromBits(0x3FD999999997FA04ULL),
	             Lg3 = FromBits(0x3FD2492494229359ULL), Lg4 = FromBits(0x3FCC71C51D8E78AFULL),
	             Lg5 = FromBits(0x3FC7466496CB03DEULL), Lg6 = FromBits(0x3FC39A09D078C69FULL),
	             Lg7 = FromBits(0x3FC2F112DF3E5244ULL);
	const double third = FromBits(0x3FD5555555555555ULL); // 0.33333333333333333
	volatile double zero = 0.0;
	double hfsq, f, s, z, R, w, t1, t2, dk;
	int32_t k, hx, i, j;
	uint32_t lx;
	hx = High(x);
	lx = Low(x);
	k = 0;
	if (hx < 0x00100000) { // x < 2^-1022
		if (((hx & 0x7fffffff) | int32_t(lx)) == 0) {
			return -two54 / zero; // log(+-0) = -inf
		}
		if (hx < 0) {
			return (x - x) / zero; // log(-#) = NaN
		}
		k -= 54;
		x *= two54; // subnormal: scale up x
		hx = High(x);
	}
	if (hx >= 0x7ff00000) {
		return x + x;
	}
	k += (hx >> 20) - 1023;
	hx &= 0x000fffff;
	i = (hx + 0x95f64) & 0x100000;
	x = WithHigh(x, hx | (i ^ 0x3ff00000)); // normalize x or x / 2
	k += (i >> 20);
	f = x - 1.0;
	if ((0x000fffff & (2 + hx)) < 3) { // -2^-20 <= f < 2^-20
		if (f == 0.0) {
			if (k == 0) {
				return 0.0;
			}
			dk = double(k);
			return dk * ln2_hi + dk * ln2_lo;
		}
		R = f * f * (0.5 - third * f);
		if (k == 0) {
			return f - R;
		}
		dk = double(k);
		return dk * ln2_hi - ((R - dk * ln2_lo) - f);
	}
	s = f / (2.0 + f);
	dk = double(k);
	z = s * s;
	i = hx - 0x6147a;
	w = z * z;
	j = 0x6b851 - hx;
	t1 = w * (Lg2 + w * (Lg4 + w * Lg6));
	t2 = z * (Lg1 + w * (Lg3 + w * (Lg5 + w * Lg7)));
	i |= j;
	R = t2 + t1;
	if (i > 0) {
		hfsq = 0.5 * f * f;
		if (k == 0) {
			return f - (hfsq - s * (hfsq + R));
		}
		return dk * ln2_hi - ((hfsq - (s * (hfsq + R) + dk * ln2_lo)) - f);
	}
	if (k == 0) {
		return f - s * (f - R);
	}
	return dk * ln2_hi - ((s * (f - R) - dk * ln2_lo) - f);
}

//! fdlibm __ieee754_log10 (e_log10.c)
inline double Log10(double x) {
	const double two54 = FromBits(0x4350000000000000ULL);
	const double ivln10 = FromBits(0x3FDBCB7B1526E50EULL);
	const double log10_2hi = FromBits(0x3FD34413509F6000ULL), log10_2lo = FromBits(0x3D59FEF311F12B36ULL);
	volatile double zero = 0.0;
	double y, z;
	int32_t i, k, hx;
	uint32_t lx;
	hx = High(x);
	lx = Low(x);
	k = 0;
	if (hx < 0x00100000) { // x < 2^-1022
		if (((hx & 0x7fffffff) | int32_t(lx)) == 0) {
			return -two54 / zero; // log10(+-0) = -inf
		}
		if (hx < 0) {
			return (x - x) / zero; // log10(-#) = NaN
		}
		k -= 54;
		x *= two54; // subnormal: scale up x
		hx = High(x);
	}
	if (hx >= 0x7ff00000) {
		return x + x;
	}
	k += (hx >> 20) - 1023;
	i = int32_t((uint32_t(k) & 0x80000000u) >> 31);
	hx = (hx & 0x000fffff) | ((0x3ff - i) << 20);
	y = double(k + i);
	x = WithHigh(x, hx);
	z = y * log10_2lo + ivln10 * Log(x);
	return z + y * log10_2hi;
}

//! fdlibm __ieee754_pow (e_pow.c)
inline double Pow(double x, double y) {
	const double bp[2] = {1.0, 1.5};
	const double dp_h[2] = {0.0, FromBits(0x3FE2B80340000000ULL)};
	const double dp_l[2] = {0.0, FromBits(0x3E4CFDEB43CFD006ULL)};
	const double zero = 0.0, one = 1.0, two = 2.0;
	const double two53 = FromBits(0x4340000000000000ULL);
	const double huge = 1.0e300, tiny = 1.0e-300;
	// polynomial coefficients for (3/2) * (log(x) - 2s - 2/3 * s^3)
	const double L1 = FromBits(0x3FE3333333333303ULL), L2 = FromBits(0x3FDB6DB6DB6FABFFULL),
	             L3 = FromBits(0x3FD55555518F264DULL), L4 = FromBits(0x3FD17460A91D4101ULL),
	             L5 = FromBits(0x3FCD864A93C9DB65ULL), L6 = FromBits(0x3FCA7E284A454EEFULL);
	const double P1 = FromBits(0x3FC555555555553EULL), P2 = FromBits(0xBF66C16C16BEBD93ULL),
	             P3 = FromBits(0x3F11566AAF25DE2CULL), P4 = FromBits(0xBEBBBD41C5D26BF1ULL),
	             P5 = FromBits(0x3E66376972BEA4D0ULL);
	const double lg2 = FromBits(0x3FE62E42FEFA39EFULL), lg2_h = FromBits(0x3FE62E4300000000ULL),
	             lg2_l = FromBits(0xBE205C610CA86C39ULL);
	const double ovt = FromBits(0x3C971547652B82FEULL); // -(1024 - log2(ovfl + .5ulp))
	const double cp = FromBits(0x3FEEC709DC3A03FDULL), cp_h = FromBits(0x3FEEC709E0000000ULL),
	             cp_l = FromBits(0xBE3E2FE0145B01F5ULL); // 2 / (3 ln2), head and tail
	const double ivln2 = FromBits(0x3FF71547652B82FEULL), ivln2_h = FromBits(0x3FF7154760000000ULL),
	             ivln2_l = FromBits(0x3E54AE0BF85DDF44ULL); // 1 / ln2, head and tail
	const double third = FromBits(0x3FD5555555555555ULL);  // 0.3333333333333333333333
	double z, ax, z_h, z_l, p_h, p_l;
	double y1, t1, t2, r, s, t, u, v, w;
	int32_t i, j, k, yisint, n;
	int32_t hx, hy, ix, iy;
	uint32_t lx, ly;

	hx = High(x);
	lx = Low(x);
	hy = High(y);
	ly = Low(y);
	ix = hx & 0x7fffffff;
	iy = hy & 0x7fffffff;

	// y == 0: x^0 = 1
	if ((uint32_t(iy) | ly) == 0) {
		return one;
	}
	// +-NaN: return x + y
	if (ix > 0x7ff00000 || (ix == 0x7ff00000 && lx != 0) || iy > 0x7ff00000 || (iy == 0x7ff00000 && ly != 0)) {
		return x + y;
	}
	// when x < 0, yisint = 0: y is not an integer, 1: y is an odd integer, 2: y is an even integer
	yisint = 0;
	if (hx < 0) {
		if (iy >= 0x43400000) {
			yisint = 2; // |y| >= 2^53: even integer
		} else if (iy >= 0x3ff00000) {
			k = (iy >> 20) - 0x3ff; // exponent
			if (k > 20) {
				uint32_t jj = ly >> (52 - k);
				if ((jj << (52 - k)) == ly) {
					yisint = 2 - int32_t(jj & 1);
				}
			} else if (ly == 0) {
				j = iy >> (20 - k);
				if ((j << (20 - k)) == iy) {
					yisint = 2 - (j & 1);
				}
			}
		}
	}
	// special values of y
	if (ly == 0) {
		if (iy == 0x7ff00000) { // y is +-inf
			if (((uint32_t(ix) - 0x3ff00000u) | lx) == 0) {
				return y - y; // (+-1)^+-inf is NaN
			} else if (ix >= 0x3ff00000) {
				return hy >= 0 ? y : zero; // (|x| > 1)^+-inf = inf, 0
			} else {
				return hy < 0 ? -y : zero; // (|x| < 1)^-+inf = inf, 0
			}
		}
		if (iy == 0x3ff00000) { // y is +-1
			if (hy < 0) {
				return one / x;
			}
			return x;
		}
		if (hy == 0x40000000) {
			return x * x; // y is 2
		}
		if (hy == 0x3fe00000) { // y is 0.5
			if (hx >= 0) {      // x >= +0
				return std::sqrt(x);
			}
		}
	}

	ax = std::fabs(x);
	// special values of x
	if (lx == 0) {
		if (ix == 0x7ff00000 || ix == 0 || ix == 0x3ff00000) {
			z = ax; // x is +-0, +-inf, +-1
			if (hy < 0) {
				z = one / z; // z = 1 / |x|
			}
			if (hx < 0) {
				if (((uint32_t(ix) - 0x3ff00000u) | uint32_t(yisint)) == 0) {
					z = (z - z) / (z - z); // (-1)^non-int is NaN
				} else if (yisint == 1) {
					z = -z; // (x < 0)^odd = -(|x|^odd)
				}
			}
			return z;
		}
	}

	n = int32_t(uint32_t(hx) >> 31) ^ 1; // fdlibm's (hx >> 31) + 1: 0 for x < 0, 1 otherwise

	// (x < 0)^(non-int) is NaN
	if ((n | yisint) == 0) {
		return (x - x) / (x - x);
	}

	s = one; // sign of the result: -1 for (-ve)^(odd int), else 1
	if ((n | (yisint - 1)) == 0) {
		s = -one;
	}

	if (iy > 0x41e00000) {     // |y| > 2^31
		if (iy > 0x43f00000) { // |y| > 2^64: must over/underflow
			if (ix <= 0x3fefffff) {
				return hy < 0 ? huge * huge : tiny * tiny;
			}
			if (ix >= 0x3ff00000) {
				return hy > 0 ? huge * huge : tiny * tiny;
			}
		}
		// over/underflow if x is not close to one
		if (ix < 0x3fefffff) {
			return hy < 0 ? s * huge * huge : s * tiny * tiny;
		}
		if (ix > 0x3ff00000) {
			return hy > 0 ? s * huge * huge : s * tiny * tiny;
		}
		// now |1 - x| <= 2^-20: log(x) by x - x^2 / 2 + x^3 / 3 - x^4 / 4
		t = ax - one; // t has 20 trailing zeros
		w = (t * t) * (0.5 - t * (third - t * 0.25));
		u = ivln2_h * t; // ivln2_h has 21 significant bits
		v = t * ivln2_l - w * ivln2;
		t1 = u + v;
		t1 = WithLow(t1, 0);
		t2 = v - (t1 - u);
	} else {
		double ss, s2, s_h, s_l, t_h, t_l;
		n = 0;
		// subnormal x
		if (ix < 0x00100000) {
			ax *= two53;
			n -= 53;
			ix = High(ax);
		}
		n += ((ix) >> 20) - 0x3ff;
		j = ix & 0x000fffff;
		// determine the interval
		ix = j | 0x3ff00000; // normalize ix
		if (j <= 0x3988E) {
			k = 0; // |x| < sqrt(3/2)
		} else if (j < 0xBB67A) {
			k = 1; // |x| < sqrt(3)
		} else {
			k = 0;
			n += 1;
			ix -= 0x00100000;
		}
		ax = WithHigh(ax, ix);

		// ss = s_h + s_l = (x - 1) / (x + 1) or (x - 1.5) / (x + 1.5)
		u = ax - bp[k];
		v = one / (ax + bp[k]);
		ss = u * v;
		s_h = WithLow(ss, 0);
		// t_h = ax + bp[k] high
		t_h = FromBits(uint64_t(uint32_t(((ix >> 1) | 0x20000000) + 0x00080000 + (k << 18))) << 32);
		t_l = ax - (t_h - bp[k]);
		s_l = v * ((u - s_h * t_h) - s_h * t_l);
		// log(ax)
		s2 = ss * ss;
		r = s2 * s2 * (L1 + s2 * (L2 + s2 * (L3 + s2 * (L4 + s2 * (L5 + s2 * L6)))));
		r += s_l * (s_h + ss);
		s2 = s_h * s_h;
		t_h = 3.0 + s2 + r;
		t_h = WithLow(t_h, 0);
		t_l = r - ((t_h - 3.0) - s2);
		// u + v = ss * (1 + ...)
		u = s_h * t_h;
		v = s_l * t_h + t_l * ss;
		// 2 / (3 log2) * (ss + ...)
		p_h = u + v;
		p_h = WithLow(p_h, 0);
		p_l = v - (p_h - u);
		z_h = cp_h * p_h; // cp_h + cp_l = 2 / (3 log2)
		z_l = cp_l * p_h + p_l * cp + dp_l[k];
		// log2(ax) = (ss + ...) * 2 / (3 log2) = n + dp_h + z_h + z_l
		t = double(n);
		t1 = (((z_h + z_l) + dp_h[k]) + t);
		t1 = WithLow(t1, 0);
		t2 = z_l - (((t1 - t) - dp_h[k]) - z_h);
	}

	// split y into y1 + y2 and compute (y1 + y2) * (t1 + t2)
	y1 = WithLow(y, 0);
	p_l = (y - y1) * t1 + y * t2;
	p_h = y1 * t1;
	z = p_l + p_h;
	j = High(z);
	i = int32_t(Low(z));
	if (j >= 0x40900000) {                              // z >= 1024
		if (((uint32_t(j) - 0x40900000u) | uint32_t(i)) != 0) { // z > 1024
			return s * huge * huge;                     // overflow
		}
		if (p_l + ovt > z - p_h) {
			return s * huge * huge; // overflow
		}
	} else if ((j & 0x7fffffff) >= 0x4090cc00) {        // z <= -1075
		if (((uint32_t(j) - 0xc090cc00u) | uint32_t(i)) != 0) { // z < -1075
			return s * tiny * tiny;                     // underflow
		}
		if (p_l <= z - p_h) {
			return s * tiny * tiny; // underflow
		}
	}
	// 2^(p_h + p_l)
	i = j & 0x7fffffff;
	k = (i >> 20) - 0x3ff;
	n = 0;
	if (i > 0x3fe00000) { // |z| > 0.5: n = [z + 0.5]
		n = j + (0x00100000 >> (k + 1));
		k = ((n & 0x7fffffff) >> 20) - 0x3ff; // new k for n
		t = FromBits(uint64_t(uint32_t(n & ~(0x000fffff >> k))) << 32);
		n = ((n & 0x000fffff) | 0x00100000) >> (20 - k);
		if (j < 0) {
			n = -n;
		}
		p_h -= t;
	}
	t = p_l + p_h;
	t = WithLow(t, 0);
	u = t * lg2_h;
	v = (p_l - (t - p_h)) * lg2 + t * lg2_l;
	z = u + v;
	w = v - (z - u);
	t = z * z;
	t1 = z - t * (P1 + t * (P2 + t * (P3 + t * (P4 + t * P5))));
	r = (z * t1) / (t1 - two) - (w + z * w);
	z = one - (r - z);
	j = int32_t(uint32_t(High(z)) + (uint32_t(n) << 20));
	if ((j >> 20) <= 0) {
		// subnormal result: z * 2^n (fdlibm's scalbn), with n in [-1076, -1020]; the first step is exact, so the
		// result is rounded once
		z = AddExponent(z, n + 600) * FromBits(0x1A70000000000000ULL); // * 2^-600
	} else {
		z = AddExponent(z, n);
	}
	return s * z;
}

//! fdlibm expm1 (s_expm1.c)
inline double Expm1(double x) {
	const double one = 1.0, huge = 1.0e300, tiny = 1.0e-300;
	const double o_threshold = FromBits(0x40862E42FEFA39EFULL);
	const double ln2_hi = FromBits(0x3FE62E42FEE00000ULL), ln2_lo = FromBits(0x3DEA39EF35793C76ULL);
	const double invln2 = FromBits(0x3FF71547652B82FEULL);
	const double Q1 = FromBits(0xBFA11111111110F4ULL), Q2 = FromBits(0x3F5A01A019FE5585ULL),
	             Q3 = FromBits(0xBF14CE199EAADBB7ULL), Q4 = FromBits(0x3ED0CFCA86E65239ULL),
	             Q5 = FromBits(0xBE8AFDB76E09C32DULL);
	double y, hi, lo, c = 0, t, e, hxs, hfx, r1;
	int k;
	uint32_t hx = uint32_t(High(x));
	uint32_t xsb = hx & 0x80000000u;
	hx &= 0x7fffffff;
	if (hx >= 0x4043687A) {        // |x| >= 56 ln2
		if (hx >= 0x40862E42) {    // |x| >= 709.78...
			if (hx >= 0x7ff00000) {
				if (((hx & 0xfffff) | Low(x)) != 0) {
					return x + x; // NaN
				}
				return xsb == 0 ? x : -1.0; // expm1(+-inf) = {inf, -1}
			}
			if (x > o_threshold) {
				return huge * huge; // overflow
			}
		}
		if (xsb != 0) { // x < -56 ln2: -1 with inexact
			if (x + tiny < 0.0) {
				return tiny - one;
			}
		}
	}
	if (hx > 0x3fd62e42) {     // |x| > 0.5 ln2
		if (hx < 0x3FF0A2B2) { // and |x| < 1.5 ln2
			if (xsb == 0) {
				hi = x - ln2_hi;
				lo = ln2_lo;
				k = 1;
			} else {
				hi = x + ln2_hi;
				lo = -ln2_lo;
				k = -1;
			}
		} else {
			k = int(invln2 * x + (xsb == 0 ? 0.5 : -0.5));
			t = k;
			hi = x - t * ln2_hi; // t * ln2_hi is exact here
			lo = t * ln2_lo;
		}
		x = hi - lo;
		c = (hi - x) - lo;
	} else if (hx < 0x3c900000) { // |x| < 2^-54: x (with inexact)
		return x;
	} else {
		k = 0;
	}
	hfx = 0.5 * x;
	hxs = x * hfx;
	r1 = one + hxs * (Q1 + hxs * (Q2 + hxs * (Q3 + hxs * (Q4 + hxs * Q5))));
	t = 3.0 - r1 * hfx;
	e = hxs * ((r1 - t) / (6.0 - x * t));
	if (k == 0) {
		return x - (x * e - hxs); // c is 0
	}
	e = (x * (e - c) - c);
	e -= hxs;
	if (k == -1) {
		return 0.5 * (x - e) - 0.5;
	}
	if (k == 1) {
		if (x < -0.25) {
			return -2.0 * (e - (x + 0.5));
		}
		return one + 2.0 * (x - e);
	}
	if (k <= -2 || k > 56) { // suffices to return exp(x) - 1
		y = one - (e - x);
		y = AddExponent(y, k);
		return y - one;
	}
	if (k < 20) {
		t = FromBits(uint64_t(uint32_t(0x3ff00000 - (0x200000 >> k))) << 32); // 1 - 2^-k
		y = t - (e - x);
		y = AddExponent(y, k);
	} else {
		t = FromBits(uint64_t(uint32_t((0x3ff - k) << 20)) << 32); // 2^-k
		y = x - (e + t);
		y += one;
		y = AddExponent(y, k);
	}
	return y;
}

//! fdlibm log1p (s_log1p.c)
inline double Log1p(double x) {
	const double ln2_hi = FromBits(0x3FE62E42FEE00000ULL), ln2_lo = FromBits(0x3DEA39EF35793C76ULL);
	const double two54 = FromBits(0x4350000000000000ULL);
	const double Lp1 = FromBits(0x3FE5555555555593ULL), Lp2 = FromBits(0x3FD999999997FA04ULL),
	             Lp3 = FromBits(0x3FD2492494229359ULL), Lp4 = FromBits(0x3FCC71C51D8E78AFULL),
	             Lp5 = FromBits(0x3FC7466496CB03DEULL), Lp6 = FromBits(0x3FC39A09D078C69FULL),
	             Lp7 = FromBits(0x3FC2F112DF3E5244ULL);
	const double two_thirds = FromBits(0x3FE5555555555555ULL); // 0.66666666666666666
	volatile double zero = 0.0;
	double hfsq, f = 0, c = 0, s, z, R, u;
	int32_t k, hx, hu = 0, ax;
	hx = High(x);
	ax = hx & 0x7fffffff;
	k = 1;
	if (hx < 0x3FDA827A) {         // x < 0.41422
		if (ax >= 0x3ff00000) {    // x <= -1.0
			if (x == -1.0) {
				return -two54 / zero; // log1p(-1) = -inf
			}
			return (x - x) / (x - x); // log1p(x < -1) = NaN
		}
		if (ax < 0x3e200000) {                       // |x| < 2^-29
			if (two54 + x > zero && ax < 0x3c900000) { // |x| < 2^-54
				return x;
			}
			return x - x * x * 0.5;
		}
		if (hx > 0 || hx <= int32_t(0xbfd2bec3)) { // -0.2929 < x < 0.41422
			k = 0;
			f = x;
			hu = 1;
		}
	}
	if (hx >= 0x7ff00000) {
		return x + x;
	}
	if (k != 0) {
		if (hx < 0x43400000) {
			u = 1.0 + x;
			hu = High(u);
			k = (hu >> 20) - 1023;
			c = (k > 0) ? 1.0 - (u - x) : x - (u - 1.0); // correction term
			c /= u;
		} else {
			u = x;
			hu = High(u);
			k = (hu >> 20) - 1023;
			c = 0;
		}
		hu &= 0x000fffff;
		if (hu < 0x6a09e) {
			u = WithHigh(u, hu | 0x3ff00000); // normalize u
		} else {
			k += 1;
			u = WithHigh(u, hu | 0x3fe00000); // normalize u / 2
			hu = (0x00100000 - hu) >> 2;
		}
		f = u - 1.0;
	}
	hfsq = 0.5 * f * f;
	if (hu == 0) { // |f| < 2^-20
		if (f == 0.0) {
			if (k == 0) {
				return 0.0;
			}
			c += k * ln2_lo;
			return k * ln2_hi + c;
		}
		R = hfsq * (1.0 - two_thirds * f);
		if (k == 0) {
			return f - R;
		}
		return k * ln2_hi - ((R - (k * ln2_lo + c)) - f);
	}
	s = f / (2.0 + f);
	z = s * s;
	R = z * (Lp1 + z * (Lp2 + z * (Lp3 + z * (Lp4 + z * (Lp5 + z * (Lp6 + z * Lp7))))));
	if (k == 0) {
		return f - (hfsq - s * (hfsq + R));
	}
	return k * ln2_hi - ((hfsq - (s * (hfsq + R) + (k * ln2_lo + c))) - f);
}

//! fdlibm __ieee754_sinh (e_sinh.c)
inline double Sinh(double x) {
	const double one = 1.0, shuge = 1.0e307;
	double t, w, h;
	int32_t jx = High(x);
	int32_t ix = jx & 0x7fffffff;
	if (ix >= 0x7ff00000) {
		return x + x; // inf or NaN
	}
	h = 0.5;
	if (jx < 0) {
		h = -h;
	}
	if (ix < 0x40360000) {     // |x| < 22: sign(x) * 0.5 * (E + E / (E + 1))
		if (ix < 0x3e300000) { // |x| < 2^-28
			if (shuge + x > one) {
				return x; // sinh(tiny) = tiny with inexact
			}
		}
		t = Expm1(std::fabs(x));
		if (ix < 0x3ff00000) {
			return h * (2.0 * t - t * t / (t + one));
		}
		return h * (t + t / (t + one));
	}
	if (ix < 0x40862E42) { // |x| in [22, log(maxdouble)]: 0.5 * exp(|x|)
		return h * Exp(std::fabs(x));
	}
	uint32_t lx = Low(x); // |x| in [log(maxdouble), overflow threshold]
	if (ix < 0x408633CE || (ix == 0x408633ce && lx <= 0x8fb9f87du)) {
		w = Exp(0.5 * std::fabs(x));
		t = h * w;
		return t * w;
	}
	return x * shuge; // overflow
}

//! fdlibm __ieee754_cosh (e_cosh.c)
inline double Cosh(double x) {
	const double one = 1.0, half = 0.5, huge = 1.0e300;
	double t, w;
	int32_t ix = High(x) & 0x7fffffff;
	if (ix >= 0x7ff00000) {
		return x * x; // inf or NaN
	}
	if (ix < 0x3fd62e43) { // |x| in [0, 0.5 ln2]: 1 + expm1(|x|)^2 / (2 exp(|x|))
		t = Expm1(std::fabs(x));
		w = one + t;
		if (ix < 0x3c800000) {
			return w; // cosh(tiny) = 1
		}
		return one + (t * t) / (w + w);
	}
	if (ix < 0x40360000) { // |x| in [0.5 ln2, 22]: (exp(|x|) + 1 / exp(|x|)) / 2
		t = Exp(std::fabs(x));
		return half * t + half / t;
	}
	if (ix < 0x40862E42) { // |x| in [22, log(maxdouble)]: half * exp(|x|)
		return half * Exp(std::fabs(x));
	}
	uint32_t lx = Low(x); // |x| in [log(maxdouble), overflow threshold]
	if (ix < 0x408633CE || (ix == 0x408633ce && lx <= 0x8fb9f87du)) {
		w = Exp(half * std::fabs(x));
		t = half * w;
		return t * w;
	}
	return huge * huge; // overflow
}

//! fdlibm tanh (s_tanh.c)
inline double Tanh(double x) {
	const double one = 1.0, two = 2.0, tiny = 1.0e-300;
	double t, z;
	int32_t jx = High(x);
	int32_t ix = jx & 0x7fffffff;
	if (ix >= 0x7ff00000) {
		if (jx >= 0) {
			return one / x + one; // tanh(+inf) = 1, tanh(NaN) = NaN
		}
		return one / x - one; // tanh(-inf) = -1
	}
	if (ix < 0x40360000) {     // |x| < 22
		if (ix < 0x3c800000) { // |x| < 2^-55
			return x * (one + x);
		}
		if (ix >= 0x3ff00000) { // |x| >= 1
			t = Expm1(two * std::fabs(x));
			z = one - two / (t + two);
		} else {
			t = Expm1(-two * std::fabs(x));
			z = -t / (t + two);
		}
	} else { // |x| >= 22: +-1
		z = one - tiny;
	}
	return jx >= 0 ? z : -z;
}

//! fdlibm __ieee754_hypot (e_hypot.c)
inline double Hypot(double x, double y) {
	double a, b, t1, t2, y1, y2, w;
	int32_t j, k, ha, hb;
	ha = High(x) & 0x7fffffff;
	hb = High(y) & 0x7fffffff;
	if (hb > ha) {
		a = y;
		b = x;
		j = ha;
		ha = hb;
		hb = j;
	} else {
		a = x;
		b = y;
	}
	a = WithHigh(a, ha); // a <- |a|
	b = WithHigh(b, hb); // b <- |b|
	if ((ha - hb) > 0x3c00000) {
		return a + b; // x / y > 2^60
	}
	k = 0;
	if (ha > 0x5f300000) {         // a > 2^500
		if (ha >= 0x7ff00000) {    // Inf or NaN
			w = a + b;             // for sNaN
			if (((ha & 0xfffff) | Low(a)) == 0) {
				w = a;
			}
			if (((hb ^ 0x7ff00000) | Low(b)) == 0) {
				w = b;
			}
			return w;
		}
		// scale a and b by 2^-600
		ha -= 0x25800000;
		hb -= 0x25800000;
		k += 600;
		a = WithHigh(a, ha);
		b = WithHigh(b, hb);
	}
	if (hb < 0x20b00000) {          // b < 2^-500
		if (hb <= 0x000fffff) {     // subnormal b or 0
			if ((uint32_t(hb) | Low(b)) == 0) {
				return a;
			}
			t1 = FromBits(0x7FD0000000000000ULL); // 2^1022
			b *= t1;
			a *= t1;
			k -= 1022;
		} else { // scale a and b by 2^600
			ha += 0x25800000;
			hb += 0x25800000;
			k -= 600;
			a = WithHigh(a, ha);
			b = WithHigh(b, hb);
		}
	}
	// medium size a and b
	w = a - b;
	if (w > b) {
		t1 = FromBits(uint64_t(uint32_t(ha)) << 32);
		t2 = a - t1;
		w = std::sqrt(t1 * t1 - (b * (-b) - t2 * (a + t1)));
	} else {
		a = a + a;
		y1 = FromBits(uint64_t(uint32_t(hb)) << 32);
		y2 = b - y1;
		t1 = FromBits(uint64_t(uint32_t(ha + 0x00100000)) << 32);
		t2 = a - t1;
		w = std::sqrt(t1 * y1 - (w * (-w) - (t1 * y2 + t2 * b)));
	}
	if (k != 0) {
		return AddExponent(1.0, k) * w;
	}
	return w;
}

//! fdlibm __ieee754_asin (e_asin.c)
inline double Asin(double x) {
	const double one = 1.0, huge = 1.0e300;
	const double pio2_hi = FromBits(0x3FF921FB54442D18ULL), pio2_lo = FromBits(0x3C91A62633145C07ULL),
	             pio4_hi = FromBits(0x3FE921FB54442D18ULL);
	const double pS0 = FromBits(0x3FC5555555555555ULL), pS1 = FromBits(0xBFD4D61203EB6F7DULL),
	             pS2 = FromBits(0x3FC9C1550E884455ULL), pS3 = FromBits(0xBFA48228B5688F3BULL),
	             pS4 = FromBits(0x3F49EFE07501B288ULL), pS5 = FromBits(0x3F023DE10DFDF709ULL),
	             qS1 = FromBits(0xC0033A271C8A2D4BULL), qS2 = FromBits(0x40002AE59C598AC8ULL),
	             qS3 = FromBits(0xBFE6066C1B8D0159ULL), qS4 = FromBits(0x3FB3B8C5B12E9282ULL);
	double t, w, p, q, c, r, s;
	int32_t hx = High(x);
	int32_t ix = hx & 0x7fffffff;
	if (ix >= 0x3ff00000) { // |x| >= 1
		if (((uint32_t(ix) - 0x3ff00000u) | Low(x)) == 0) {
			return x * pio2_hi + x * pio2_lo; // asin(+-1) = +-pi/2 with inexact
		}
		return (x - x) / (x - x); // asin(|x| > 1) is NaN
	} else if (ix < 0x3fe00000) { // |x| < 0.5
		if (ix < 0x3e400000) {    // |x| < 2^-27
			if (huge + x > one) {
				return x;
			}
		}
		t = x * x;
		p = t * (pS0 + t * (pS1 + t * (pS2 + t * (pS3 + t * (pS4 + t * pS5)))));
		q = one + t * (qS1 + t * (qS2 + t * (qS3 + t * qS4)));
		w = p / q;
		return x + x * w;
	}
	// 1 > |x| >= 0.5
	w = one - std::fabs(x);
	t = w * 0.5;
	p = t * (pS0 + t * (pS1 + t * (pS2 + t * (pS3 + t * (pS4 + t * pS5)))));
	q = one + t * (qS1 + t * (qS2 + t * (qS3 + t * qS4)));
	s = std::sqrt(t);
	if (ix >= 0x3FEF3333) { // |x| > 0.975
		w = p / q;
		t = pio2_hi - (2.0 * (s + s * w) - pio2_lo);
	} else {
		w = WithLow(s, 0);
		c = (t - w * w) / (s + w);
		r = p / q;
		p = 2.0 * s * r - (pio2_lo - 2.0 * c);
		q = pio4_hi - 2.0 * w;
		t = pio4_hi - (p - q);
	}
	return hx > 0 ? t : -t;
}

//! fdlibm __ieee754_acos (e_acos.c)
inline double Acos(double x) {
	const double one = 1.0;
	const double pi = FromBits(0x400921FB54442D18ULL), pio2_hi = FromBits(0x3FF921FB54442D18ULL),
	             pio2_lo = FromBits(0x3C91A62633145C07ULL);
	const double pS0 = FromBits(0x3FC5555555555555ULL), pS1 = FromBits(0xBFD4D61203EB6F7DULL),
	             pS2 = FromBits(0x3FC9C1550E884455ULL), pS3 = FromBits(0xBFA48228B5688F3BULL),
	             pS4 = FromBits(0x3F49EFE07501B288ULL), pS5 = FromBits(0x3F023DE10DFDF709ULL),
	             qS1 = FromBits(0xC0033A271C8A2D4BULL), qS2 = FromBits(0x40002AE59C598AC8ULL),
	             qS3 = FromBits(0xBFE6066C1B8D0159ULL), qS4 = FromBits(0x3FB3B8C5B12E9282ULL);
	double z, p, q, r, w, s, c, df;
	int32_t hx = High(x);
	int32_t ix = hx & 0x7fffffff;
	if (ix >= 0x3ff00000) { // |x| >= 1
		if (((uint32_t(ix) - 0x3ff00000u) | Low(x)) == 0) {
			return hx > 0 ? 0.0 : pi + 2.0 * pio2_lo; // acos(1) = 0, acos(-1) = pi
		}
		return (x - x) / (x - x); // acos(|x| > 1) is NaN
	}
	if (ix < 0x3fe00000) {      // |x| < 0.5
		if (ix <= 0x3c600000) { // |x| < 2^-57
			return pio2_hi + pio2_lo;
		}
		z = x * x;
		p = z * (pS0 + z * (pS1 + z * (pS2 + z * (pS3 + z * (pS4 + z * pS5)))));
		q = one + z * (qS1 + z * (qS2 + z * (qS3 + z * qS4)));
		r = p / q;
		return pio2_hi - (x - (pio2_lo - x * r));
	} else if (hx < 0) { // x < -0.5
		z = (one + x) * 0.5;
		p = z * (pS0 + z * (pS1 + z * (pS2 + z * (pS3 + z * (pS4 + z * pS5)))));
		q = one + z * (qS1 + z * (qS2 + z * (qS3 + z * qS4)));
		s = std::sqrt(z);
		r = p / q;
		w = r * s - pio2_lo;
		return pi - 2.0 * (s + w);
	}
	// x > 0.5
	z = (one - x) * 0.5;
	s = std::sqrt(z);
	df = WithLow(s, 0);
	c = (z - df * df) / (s + df);
	p = z * (pS0 + z * (pS1 + z * (pS2 + z * (pS3 + z * (pS4 + z * pS5)))));
	q = one + z * (qS1 + z * (qS2 + z * (qS3 + z * qS4)));
	r = p / q;
	w = r * s + c;
	return 2.0 * (df + w);
}

} // namespace fdlibm
} // namespace duckdb

#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC pop_options
#endif
