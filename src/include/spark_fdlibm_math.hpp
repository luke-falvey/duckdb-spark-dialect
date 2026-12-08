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
// Transcribed from netlib fdlibm 5.3: e_hypot.c, e_asin.c, e_acos.c, e_sinh.c, e_cosh.c, s_tanh.c, s_expm1.c, s_log1p.c
// and e_exp.c. java.lang.Math hypot / asin / acos / sinh / cosh / tanh / expm1 / log1p delegate to StrictMath (fdlibm,
// no HotSpot intrinsic) in Java 17, so these reproduce Java's results bit for bit, where the C library can be an ulp
// away. Exp is fdlibm's __ieee754_exp, used internally by Sinh and Cosh only: Java's Math.exp is a HotSpot intrinsic
// and need not match it.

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

//! fdlibm __ieee754_exp (e_exp.c)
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
