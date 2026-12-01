"""End-to-end check of Spark round / bround of DOUBLE and FLOAT in the built extension against an independent Python
reference: BigDecimal(Double.toString(x)).setScale(d, HALF_UP | HALF_EVEN).toDouble / .toFloat, with Java's digits
taken from repr() (shortest round trip; JDK 19+ uses the closest two-digit decimal where one digit suffices),
decimal.Decimal for the rounding and libc strtod / strtof for the conversion back.

    SPARK_EXTENSION=<build>/extension/spark_dialect/spark_dialect.duckdb_extension \
        python test/round/round_reference.py [--values N] [--seed S]
"""
import argparse
import ctypes
import decimal
import math

import pyarrow as pa
import random
import struct
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bench"))
from common import connect, set_dialect  # noqa: E402

libc = ctypes.CDLL(None)
libc.strtof.restype = ctypes.c_float
libc.strtof.argtypes = [ctypes.c_char_p, ctypes.c_void_p]
CTX = decimal.Context(prec=1000, Emin=-999999, Emax=999999)


def java_digits(x):
    """Double.toString's decimal as a Decimal (x finite, non-zero)."""
    text = repr(x)
    d = decimal.Decimal(text)
    if len(d.normalize(CTX).as_tuple().digits) == 1:
        two = "%.1e" % x
        if float(two) == x:
            return decimal.Decimal(two)
    return d


def reference(x, scale, half_even, is_float):
    if math.isnan(x) or math.isinf(x):
        return x
    if x == 0:
        return 0.0
    d = java_digits(x)
    rounded = d.quantize(decimal.Decimal(1).scaleb(-scale), context=CTX,
                         rounding=decimal.ROUND_HALF_EVEN if half_even else decimal.ROUND_HALF_UP)
    if rounded == 0:
        return 0.0
    text = format(rounded, "e")
    if is_float:
        return float(libc.strtof(text.encode(), None))
    return float(text)


def f32(x):
    return struct.unpack("f", struct.pack("f", x))[0]


def values(n, rng):
    out = []
    for i in range(n):
        kind = i % 6
        if kind == 0:  # random bits
            v = struct.unpack("d", struct.pack("Q", rng.getrandbits(64)))[0]
        elif kind in (1, 2):  # short decimals, half of them ties
            digits = "".join(rng.choice("0123456789") for _ in range(rng.randint(1, 16)))
            digits = str(rng.randint(1, 9)) + digits + ("5" if kind == 2 else "")
            v = float(f"{digits}e{rng.randint(-25, 15)}")
        elif kind == 3:  # benchmark-like
            v = (rng.random() - 0.5) * 10.0 ** rng.randint(-6, 12)
        elif kind == 4:  # a few ulps around a tie
            v = float(f"{rng.randint(0, 99999)}.5e{rng.randint(-10, 6)}")
            for _ in range(rng.randint(0, 3)):
                v = math.nextafter(v, rng.choice((0.0, math.inf)))
        else:
            v = float(rng.choice(["0.285", "2.675", "1.005", "0.125", "9.995", "99.95", "0.5", "1.5", "2.5"]))
        out.append(-v if rng.random() < 0.5 and not math.isnan(v) else v)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--values", type=int, default=300000)
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()
    rng = random.Random(args.seed)
    xs = values(args.values, rng)
    scales = [rng.randint(-20, 20) for _ in xs]
    con = connect()
    con.execute("CREATE TABLE t (i BIGINT, x DOUBLE, f FLOAT, s INTEGER)")
    # FLOAT inputs: the same values narrowed (1.5 where they overflow a float)
    floats = [f32(x) if (not math.isfinite(x)) or abs(x) <= 3.4028234663852886e38 else 1.5 for x in xs]
    tbl = pa.table({"i": list(range(len(xs))), "x": xs, "f": pa.array(floats, pa.float32()),
                    "s": pa.array(scales, pa.int32())})
    con.register("tbl", tbl)
    con.execute("INSERT INTO t SELECT * FROM tbl")
    set_dialect(con, "spark")
    rows = con.execute("SELECT i, round(x, s), bround(x, s), round(f, s), bround(f, s) FROM t ORDER BY i").fetchall()
    bad = 0
    checks = 0
    for (i, r_up, r_even, f_up, f_even) in rows:
        x, s, f = xs[i], scales[i], floats[i]
        for got, want in ((r_up, reference(x, s, False, False)), (r_even, reference(x, s, True, False)),
                          (f_up, reference(f, s, False, True)), (f_even, reference(f, s, True, True))):
            checks += 1
            same = (math.isnan(got) and math.isnan(want)) or struct.pack("d", got) == struct.pack("d", want)
            if not same:
                bad += 1
                if bad <= 20:
                    print(f"MISMATCH x={x!r} f={f!r} scale={s}: got {got!r} want {want!r}")
    print(f"{len(rows)} values, {checks} checks against the Decimal reference, {bad} mismatches")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
