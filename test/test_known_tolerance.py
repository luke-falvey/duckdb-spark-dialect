"""known_differences.toml entries with a `rel_tol`: they cover a finding only when it differs from Spark in numbers
alone, by at most that relative difference (test/fuzz/compare.py)."""
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent / "fuzz"))
import compare  # noqa: E402

ENTRY = {"signature": "mismatch|*|value:float", "sql": r"(?i)\bvar_pop\s*\(", "rel_tol": 1e-7}


def res(rows):
    return SimpleNamespace(ok=True, rows=rows)


def test_max_rel_diff_numbers_only():
    e = [[("num", 1), ("float", 26.122448771989273)]]
    a = [[("num", 1), ("float", 26.122449021112367)]]
    assert 9e-9 < compare.max_rel_diff(e, a) < 1e-8
    assert compare.max_rel_diff(e, e) == 0.0
    # a NULL, another type, another shape or a non-finite value is never a numeric difference
    assert compare.max_rel_diff([[("float", 1.0)]], [[None]]) is None
    assert compare.max_rel_diff([[("str", "a")]], [[("str", "b")]]) is None
    assert compare.max_rel_diff([[("float", 1.0)]], []) is None
    assert compare.max_rel_diff([[("inf", True)]], [[("float", 1.0)]]) is None  # result rows tag infinities "inf"


def test_rel_tol_bounds_the_entry():
    sql = "SELECT var_pop(x) FROM v"
    close = compare.rel_diff_of("mismatch", res([[("float", 26.122448771989273)]]), res([[("float", 26.122449021112367)]]))
    far = compare.rel_diff_of("mismatch", res([[("float", 26.0)]]), res([[("float", 27.0)]]))
    assert compare.is_known("mismatch|var_pop|value:float", [ENTRY], sql, close) is ENTRY
    assert compare.is_known("mismatch|var_pop|value:float", [ENTRY], sql, far) is None
    assert compare.is_known("mismatch|var_pop|value:float", [ENTRY], sql, None) is None
    # an entry without rel_tol is unchanged
    plain = {"signature": "mismatch|*|value:float"}
    assert compare.is_known("mismatch|var_pop|value:float", [plain], sql) is plain
    # only a Spark-vs-dialect mismatch has a numeric difference
    assert compare.rel_diff_of("duck_error", res([]), res([])) is None


# `input_abs_tol`: a moment aggregate over huge inputs whose exact result is 0, where a relative bound on the result
# cannot hold; the difference is bounded by that fraction of the query's largest numeric literal
INPUT = {"signature": "mismatch|*", "sql": r"(?is)\b(covar_pop|covar_samp|corr|regr_\w+)\s*\(.*(?<![\w.])\d{18,}",
         "input_abs_tol": 1e-12}
BIG = "SELECT regr_sxy(y, x) FROM VALUES (9223372036854775807L, 2), (2, 2), (2, 3), (2, 1) AS tab(y, x)"


def covered(sql, spark, duck):
    absd = compare.abs_diff_of("mismatch", res(spark), res(duck))
    rel = compare.rel_diff_of("mismatch", res(spark), res(duck))
    return compare.is_known("mismatch|regr_sxy|value:float", [INPUT], sql, rel, abs_diff=absd) is not None


def test_input_scale():
    assert compare.input_scale(BIG) == float(9223372036854775807)
    assert compare.input_scale("SELECT 1.5e3, -2") == 1500.0
    assert compare.input_scale("SELECT c1 FROM t") == 0.0
    assert compare.input_scale("SELECT x1, t2.c3 FROM t") == 0.0  # digits inside names are not literals


def test_input_abs_tol_bounds_the_entry():
    assert covered(BIG, [[("float", 0.0)]], [[("float", 768.0)]])  # Spark local[2] 0.0, the dialect 768.0
    # beyond 1e-12 x the inputs: a bug, not rounding noise
    assert not covered(BIG, [[("float", 0.0)]], [[("float", 1e10)]])
    # ordinary-magnitude inputs are out of scope (the sql needs an 18-digit literal)
    assert not covered("SELECT covar_pop(c1, c2) FROM VALUES (12345, 1), (2, 2), (3, 0) AS tab(c1, c2)",
                       [[("float", 1.0)]], [[("float", 1.0000001)]])
    # numbers only: a NULL against a value is never covered
    assert not covered(BIG, [[("float", 0.0)]], [[None]])


# dst_fold_only: a mismatch is covered only when every differing TIMESTAMP is the earlier instant of the wall clock
# Spark's later (fall-back) instant shares; a collapsed count, a missing row or any other value is not
def test_dst_fold_only_scope():
    import datetime as dt
    la = "America/Los_Angeles"
    pst = ("ts", dt.datetime(2023, 11, 5, 9, 30))   # 01:30 PST (the later instant)
    pdt = ("ts", dt.datetime(2023, 11, 5, 8, 30))   # 01:30 PDT (the earlier one, same wall clock)
    other = ("ts", dt.datetime(2023, 11, 5, 7, 30))
    fold = lambda e, a, zone=la: compare.dst_fold_only("mismatch", res(e), res(a), zone)
    assert fold([[pst]], [[pdt]])
    assert fold([[("num", 1), pst]], [[("num", 1), pdt]])
    assert not fold([[pdt]], [[pst]])                    # the other direction is not the collapse
    assert not fold([[pst]], [[other]])                  # a different instant
    assert not fold([[pst], [pdt]], [[pdt]])             # a missing row
    assert not fold([[("num", 2)]], [[("num", 1)]])      # a collapsed count
    assert not fold([[("num", 1), pst]], [[("num", 2), pdt]])
    assert not fold([[pst]], [[pdt]], zone=None)         # no session zone
    assert not fold([[pst]], [[pdt]], zone="UTC")        # no fall-back hour
    assert not compare.dst_fold_only("duck_error", res([[pst]]), res([[pdt]]), la)
