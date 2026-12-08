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
