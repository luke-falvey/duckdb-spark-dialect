"""Unit tests of the pure functions of test/harness.py (no engines needed): python -m pytest test/test_harness.py"""
import decimal
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import harness  # noqa: E402
from harness import (Case, Outcome, XfailEntry, apply_xfail, config_slug, duck_type_to_spark, error_class_matches,  # noqa: E402
                     exact_mode, judge, matrix_combinations, names_status, normalize, results_equal, types_equal)


class T:
    """A stand-in for duckdb.DuckDBPyType."""

    def __init__(self, id, children=None):
        self.id = id
        self.children = children

    def __str__(self):
        return self.id


def R(status="ok", rows=None, error=None, **extra):
    return SimpleNamespace(status=status, rows=rows, error=error, extra=extra)


# ---------------------------------------------------------------- type mapping

@pytest.mark.parametrize("duck,spark", [
    (T("integer"), "int"), (T("bigint"), "bigint"), (T("varchar"), "string"), (T("blob"), "binary"),
    (T("boolean"), "boolean"), (T("null"), "void"), (T("float"), "float"), (T("double"), "double"),
    (T("date"), "date"), (T("timestamp"), "timestamp"), (T("timestamp with time zone"), "timestamp"),
    (T("interval"), "interval"), (T("tinyint"), "tinyint"), (T("smallint"), "smallint"),
    (T("decimal", [("precision", 10), ("scale", 2)]), "decimal(10,2)"),
    (T("list", [("child", T("integer"))]), "array<int>"),
    (T("list", [("child", T("list", [("child", T("varchar"))]))]), "array<array<string>>"),
    (T("map", [("key", T("integer")), ("value", T("varchar"))]), "map<int,string>"),
    (T("struct", [("a", T("integer")), ("b", T("varchar"))]), "struct<a:int,b:string>"),
    (T("hugeint"), "hugeint"),
])
def test_duck_type_to_spark(duck, spark):
    assert duck_type_to_spark(duck) == spark


def test_representation_limits_are_not_hidden():
    # DuckDB TIMESTAMP must not match timestamp_ntz, INTERVAL must not match an interval range
    assert not types_equal(["timestamp_ntz"], [duck_type_to_spark(T("timestamp"))])
    assert not types_equal(["interval day to second"], [duck_type_to_spark(T("interval"))])
    assert not types_equal(["interval year to month"], [duck_type_to_spark(T("interval"))])


class Alias(T):
    """A DuckDB type with an alias (str() is the alias, id the base type)."""

    def __init__(self, id, alias):
        super().__init__(id)
        self.alias = alias

    def __str__(self):
        return self.alias


def test_alias_types():
    # the extension's alias types: TIMESTAMP_NTZ and Spark's interval ranges (plan 9.3 / 9.4)
    assert duck_type_to_spark(Alias("timestamp", "spark_timestamp_ntz")) == "timestamp_ntz"
    assert duck_type_to_spark(Alias("interval", "spark_interval_day_to_second")) == "interval day to second"
    assert duck_type_to_spark(Alias("interval", "spark_interval_year")) == "interval year"
    # an unrelated alias of TIMESTAMP stays timestamp
    assert duck_type_to_spark(Alias("timestamp", "my_ts")) == "timestamp"


def test_char_varchar_are_string():
    assert types_equal(["char(5)", "varchar(3)", "int"], ["string", "string", "int"])
    assert not types_equal(["int"], ["bigint"])
    assert not types_equal(["double"], ["decimal(2,1)"])
    assert not types_equal(["int", "int"], ["int"])


# ---------------------------------------------------------------- numbers

def test_normalize_and_tolerance():
    assert harness.values_equal(normalize(1.0), normalize(1.0 + 1e-12))
    assert harness.values_equal(normalize(1), normalize(decimal.Decimal("1.00")))
    # integers and decimals are exact, however large
    assert not harness.values_equal(normalize(253402300799), normalize(253402300800))
    assert not harness.values_equal(normalize(decimal.Decimal("3245874")), normalize(decimal.Decimal("3245873.999999999772983296")))


def test_exact_mode():
    zero, neg = normalize(0.0), normalize(-0.0)
    assert harness.values_equal(zero, neg)  # tolerance mode: -0.0 equals 0.0
    with exact_mode():
        assert not harness.values_equal(zero, neg)
        assert harness.values_equal(normalize(float("nan")), normalize(float("nan")))
        assert not harness.values_equal(normalize(1.0), normalize(1.0 + 1e-12))
        assert not harness.values_equal(normalize(1.0), normalize(1))        # float against integer
        assert harness.values_equal(normalize(decimal.Decimal("1.5")), normalize(decimal.Decimal("1.50")))
        assert not harness.values_equal(normalize(decimal.Decimal("1.5")), normalize(decimal.Decimal("1.5000001")))
        assert results_equal([[normalize(1.5)]], [[normalize(1.5)]], True)
    assert harness.values_equal(zero, neg)  # restored


# ---------------------------------------------------------------- directives

def test_matrix_and_slug():
    combos = matrix_combinations([("a.b", ["1", "2"]), ("c", ["x"])])
    assert combos == [(("a.b", "1"), ("c", "x")), (("a.b", "2"), ("c", "x"))]
    assert matrix_combinations([]) == [()]
    assert config_slug(()) == ""
    assert config_slug((("spark.sql.ansi.enabled", "true"),)) == "ansi.enabled=true"
    assert "/" not in config_slug((("spark.sql.session.timeZone", "America/Los_Angeles"),))


def test_load_cases_directives(tmp_path):
    f = tmp_path / "x.sql"
    f.write_text("-- @exact\n-- @matrix k=1,2\n\n-- @set a.b=1\n-- @set c.d=two words\n-- @xfail some-id because\nSELECT 1;\n\nSELECT 2;\n")
    d = harness.file_directives(f)
    assert d["exact"] and d["matrix"] == [("k", ["1", "2"])]
    cases = harness.load_cases([f])
    assert len(cases) == 2
    assert cases[0].sets == [("a.b", "1"), ("c.d", "two words")]
    assert cases[0].xfail == ("some-id", "because")
    assert cases[1].sets == [] and cases[1].xfail is None


# ---------------------------------------------------------------- judge

OK = {"ok": True, "rows": [[("num", decimal.Decimal(1))]], "types": ["int"], "names": ["a"]}


def test_judge_pass_and_rows_types_names():
    r = R(rows=[[("num", decimal.Decimal(1))]], spark_types=["int"], names=["a"])
    assert judge("SELECT 1 AS a", False, {}, OK, r).kind == "PASS"
    assert judge("SELECT 1 AS a", False, {}, OK, R(rows=[[("num", decimal.Decimal(2))]], spark_types=["int"],
                                                   names=["a"])).kind == "FAIL"
    # INT against BIGINT must differ even though the rows are the same
    assert judge("SELECT 1 AS a", False, {}, OK, R(rows=OK["rows"], spark_types=["bigint"], names=["a"])).kind == "FAIL"
    # an alias must match; since phase 7 a generated name must too (the note keeps the measure)
    assert judge("SELECT 1 AS a", False, {}, OK, R(rows=OK["rows"], spark_types=["int"], names=["b"])).kind == "FAIL"
    generated = dict(OK, names=["(1 + 1)"])
    out = judge("SELECT 1 + 1", False, {}, generated, R(rows=OK["rows"], spark_types=["int"], names=["1 + 1"]))
    assert out.kind == "FAIL" and out.notes["names"] == "report"
    assert judge("SELECT 1, 2", False, {}, OK, R(rows=OK["rows"], spark_types=["int", "int"],
                                                  names=["a", "b"])).kind == "FAIL"


def test_judge_commands_and_nondeterministic():
    expected = {"ok": True, "rows": []}
    assert judge("CREATE TABLE t(a INT)", False, {}, expected, R(rows=[[("num", decimal.Decimal(0))]])).kind == "PASS"
    wrong_rows = R(rows=[[("num", decimal.Decimal(9))]], spark_types=["int"], names=["a"])
    assert judge("SELECT rand()", False, {"nondeterministic": ""}, OK, wrong_rows).kind == "PASS"


def test_judge_errors():
    err = {"ok": False, "error": "[DIVIDE_BY_ZERO] boom", "phase": "runtime", "error_class": "DIVIDE_BY_ZERO"}
    exec_error = R("error", error="Invalid Input Error: [DIVIDE_BY_ZERO] x", stage="exec", error_class="DIVIDE_BY_ZERO",
                   exc="InvalidInputException")
    assert judge("SELECT 1/0", False, {}, err, exec_error).kind == "PASS"
    bind_error = R("error", error="Binder Error: x", stage="bind", exc="BinderException")
    assert judge("SELECT 1/0", False, {}, err, bind_error, "spark").kind == "PHASE"
    assert judge("SELECT 1/0", False, {}, err, bind_error, "spark_strict").kind == "FAIL"
    # rows where Spark fails at run time are a wrong result in both dialects; LENIENT is only for analysis errors
    assert judge("SELECT 1/0", False, {}, err, R(rows=[]), "spark").kind == "FAIL"
    assert judge("SELECT 1/0", False, {}, err, R(rows=[]), "spark_strict").kind == "FAIL"
    rejected = {"ok": False, "error": "[PARSE_SYNTAX_ERROR] x", "phase": "analysis", "error_class": "PARSE_SYNTAX_ERROR"}
    assert judge("SELECT 1 ::INT", False, {}, rejected, R(rows=[]), "spark").kind == "LENIENT"
    assert judge("SELECT 1 ::INT", False, {}, rejected, R(rows=[]), "spark_strict").kind == "FAIL"
    # the error class gates strict: the listed classes in types/ and settings/ files, and since phase 7 every class
    wrong_class = R("error", error="Invalid Input Error: [CAST_OVERFLOW] x", stage="exec", error_class="CAST_OVERFLOW")
    # since phase 7 a different class (or SQLSTATE) is a FAIL in spark_strict everywhere, and stays a note in spark
    assert judge("SELECT 1/0", False, {}, err, wrong_class, "spark_strict", "operators.sql").kind == "FAIL"
    assert judge("SELECT 1/0", False, {}, err, wrong_class, "spark", "operators.sql").kind == "PASS"
    assert judge("SELECT 1/0", False, {}, err, wrong_class, "spark_strict", "types__c3.sql").kind == "FAIL"
    assert judge("SELECT 1/0", False, {}, err, wrong_class, "spark", "types__c3.sql").kind == "PASS"
    assert judge("SELECT 1", False, {}, err, R("crash", error="worker died")).kind == "FAIL"
    assert judge("SELECT 1", False, {}, err, R("error", error="INTERNAL Error: x", stage="exec")).kind == "FAIL"
    tagged = "Binder Error: [INTERNAL_ERROR] Cannot resolve the replacement"
    rejected = dict(rejected, error_class="INTERNAL_ERROR")
    assert judge("SELECT 1", False, {}, rejected, bind_error, "spark_strict", strict_error_class=True).kind == "FAIL"
    for status, exc, outcome in [("error", "BinderException", "PASS"), ("internal", "BinderException", "FAIL"),
                                 ("error", "InternalException", "FAIL")]:
        r = R(status, error=tagged, stage="bind", exc=exc, error_class="INTERNAL_ERROR")
        assert judge("SELECT 1", False, {}, rejected, r, "spark_strict").kind == outcome


def test_error_class_matching():
    assert error_class_matches("DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", "DATATYPE_MISMATCH")
    assert not error_class_matches("DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES", "DATATYPE_MISMATCH.OTHER")
    assert error_class_matches("DIVIDE_BY_ZERO", "DIVIDE_BY_ZERO")
    assert not error_class_matches("DIVIDE_BY_ZERO", None)
    assert error_class_matches(None, None)  # both raise without a class (Spark expert ruling)
    assert not error_class_matches(None, "DIVIDE_BY_ZERO")


def test_names_status():
    assert names_status(["a", "b"], ["a", "b"]) == ("ok", None)
    assert names_status(["a"], ["a", "b"])[0] == "count"
    assert names_status(["a"], ["A"], "SELECT 1 AS a")[0] == "gating"
    assert names_status(["a"], ["A"], "SELECT a FROM t")[0] == "gating"
    assert names_status(["a", "b"], ["a", "B"], "SELECT a, t.b FROM t")[0] == "gating"
    assert names_status(["count(1)"], ["count_star()"], "SELECT count(1)")[0] == "report"
    assert names_status(["1"], ["1"]) == ("ok", None)
    # Spark names CAST(x AS INT) `x`: generated, so not gating
    assert names_status(["x"], ["cast_value(x)"], "SELECT CAST(x AS INT) FROM VALUES (1) t(x)")[0] == "report"
    assert names_status(["col"], ["foo"], "SELECT explode(a) FROM t")[0] == "report"


# ---------------------------------------------------------------- xfail

def _case(file="types__c1.sql", index=1, sql="SELECT 1", xfail=None):
    c = Case(file, index, sql, {"xfail": xfail} if xfail else {})
    c.set_list = []
    return c


def test_xfail_marker_and_entries():
    fail, ok = Outcome("FAIL", "boom"), Outcome("PASS")
    out = apply_xfail(_case(xfail="types-ntz reason"), "", "spark", fail, [])
    assert out.kind == "XFAIL" and out.notes["xfail"] == "types-ntz"
    assert apply_xfail(_case(xfail="types-ntz reason"), "", "spark", ok, []).kind == "XPASS"
    entry = XfailEntry({"id": "x", "file": "types/c1.sql", "cases": [1, "5-6"], "dialects": ["spark"]})
    assert apply_xfail(_case(index=5), "", "spark", fail, [entry]).kind == "XFAIL"
    assert apply_xfail(_case(index=5), "", "spark_strict", fail, [entry]).kind == "FAIL"   # other dialect
    assert apply_xfail(_case(index=2), "", "spark", fail, [entry]).kind == "FAIL"           # not listed
    assert apply_xfail(_case(index=6), "", "spark", ok, [entry]).kind == "XPASS"
    by_sql = XfailEntry({"id": "y", "file": "types/*.sql", "sql": "TIMESTAMP_NTZ", "config": "ansi*"})
    assert apply_xfail(_case(sql="SELECT TIMESTAMP_NTZ '1'"), "ansi.enabled=true", "spark", fail, [by_sql]).kind == "XFAIL"
    assert apply_xfail(_case(sql="SELECT TIMESTAMP_NTZ '1'"), "", "spark", fail, [by_sql]).kind == "FAIL"
    assert entry.hits >= 2 and getattr(entry, "fails", 0) >= 1


def test_xfail_entry_config_semantics():
    """An entry with config = "" applies to the default configuration only; no config applies to every one; a glob matches slugs."""
    from harness import XfailEntry
    base = {"id": "x", "file": "a.sql"}
    assert XfailEntry({**base, "config": ""}).applies_to_file("a.sql", "")
    assert not XfailEntry({**base, "config": ""}).applies_to_file("a.sql", "ansi.enabled=true")
    assert XfailEntry(base).applies_to_file("a.sql", "ansi.enabled=true")
    assert XfailEntry({**base, "config": "ansi.enabled=true*"}).applies_to_file("a.sql", "ansi.enabled=true_storeAssignmentPolicy=ANSI")
    assert not XfailEntry({**base, "file": "b.sql"}).applies_to_file("a.sql", "")


def test_case_groups_cover_every_generated_file():
    """Every file under test/cases/types and test/cases/settings belongs to exactly one CI group."""
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
    import case_group
    groups = ["base", "settings", "corpus", "types-casts", "types-operators", "types-common", "types-args", "types-compose", "types-rest"]
    seen = [p for g in groups for p in case_group.files(g)]
    assert len(seen) == len(set(seen))
    cases = Path(__file__).resolve().parent / "cases"
    everything = {p for p in cases.rglob("*.sql")}
    assert everything - set(seen) == set(), sorted(everything - set(seen))


def test_error_class_gating_is_limited_to_types_and_settings_files():
    from harness import class_is_gated
    assert class_is_gated("DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE", "types__c3_arithmetic.sql")
    assert not class_is_gated("DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE", "operators.sql")


def test_focused_case_replays_commands_and_scores_only_target(monkeypatch, tmp_path):
    import run_duckdb as runner
    from engines import Result

    path = harness.ROOT / "cases/calendar_interval_typing.sql"
    cases = harness.load_cases([path])
    calls = []
    worker = SimpleNamespace(run=lambda sql: calls.append(sql) or Result("ok"), replay=[], close=lambda: None)
    monkeypatch.setattr(runner, "DuckRunner", lambda **kwargs: worker)
    monkeypatch.setattr(runner, "judge", lambda *args, **kwargs: Outcome("PASS", ""))
    monkeypatch.setattr(runner, "load_xfail", lambda: [XfailEntry({"id": "other-case", "reason": "not selected",
                                                                  "file": path.name, "cases": [1]})])
    monkeypatch.setattr(sys, "argv", ["run_duckdb", "--case", "26", "--results", str(tmp_path), str(path)])
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit) as exc:
        runner.main()
    assert exc.value.code == 0  # no spurious stale xfails from other cases
    assert calls == [cases[i - 1].sql for i in (17, 24, 25, 26)]
    import json
    assert [r["index"] for r in json.loads((tmp_path / "cases.json").read_text())] == [26]


def test_case_selector_boundaries_and_setup():
    from run_duckdb import selected_cases

    path = harness.ROOT / "cases/column_names.sql"
    cases = harness.load_cases([path])
    setup = next(c for c in cases if c.has("setup"))
    target = next(c for c in cases if c.index > setup.index and not c.has("setup"))
    assert setup.index in [c.index for c in selected_cases(path, target.index)]
    with pytest.raises(SystemExit, match="setup, not an assertion"):
        selected_cases(path, setup.index)
    for index in (0, len(cases) + 1):
        with pytest.raises(SystemExit, match="out of range"):
            selected_cases(path, index)


def test_test_one_build_and_runner_contract(tmp_path, monkeypatch):
    """Exercise the CLI, including its worktree guard, without compiling DuckDB in the unit job."""
    import os
    import subprocess

    root = harness.ROOT.parent
    wrapper = root / "scripts/dev/test-one"
    cache = tmp_path / "CMakeCache.txt"
    cache.write_text("DUCKDB_EXTENSION_CONFIGS:FILEPATH=/other/extension_config.cmake\n")
    monkeypatch.setenv("BUILD_DIR", str(tmp_path))
    args = [wrapper, "sweep_findings.sql:16", "--dialect", "spark"]
    wrong = subprocess.run(args, cwd=tmp_path, capture_output=True, text=True)
    assert wrong.returncode != 0 and "Wrong build" in wrong.stderr

    cache.write_text(f"DUCKDB_EXTENSION_CONFIGS:FILEPATH={root}/extension_config.cmake\n")
    cmake = tmp_path / "cmake"
    cmake.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$BUILD_DIR/build-args"\n')
    cmake.chmod(0o755)
    extension = tmp_path / "extension/spark_dialect/spark_dialect.duckdb_extension"
    extension.parent.mkdir(parents=True)
    extension.touch()
    python = tmp_path / "runner"
    python.write_text('#!/bin/sh\nprintf "%s\\n" "$SPARK_EXTENSION" "$@" > "$BUILD_DIR/run-args"\nexit 42\n')
    python.chmod(0o755)
    monkeypatch.setenv("PYTHON", str(python))
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    assert subprocess.run(args, cwd=tmp_path).returncode == 42
    assert (tmp_path / "build-args").read_text().splitlines() == [
        "--build", str(tmp_path), "--target", "spark_dialect_loadable_extension"]
    actual = (tmp_path / "run-args").read_text().splitlines()
    assert actual[:4] == [str(extension), str(root / "test/run_duckdb.py"), "--case", "16"]
    assert actual[-3:] == [str(root / "test/cases/sweep_findings.sql"), "--dialect", "spark"]
    assert not Path(actual[actual.index("--results") + 1]).exists()


def test_golden_digest_and_fast_ci_selection(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(harness.ROOT.parent / "scripts"))
    import case_group
    from dev import fast_cases

    monkeypatch.setattr(case_group, "CASES", tmp_path)
    a, b = tmp_path / "a.sql", tmp_path / "b.sql"
    a.write_text("a")
    b.write_text("b")
    original = case_group.digest([a, b])
    assert case_group.digest([b, a]) == original
    b.write_text("a")
    assert case_group.digest([a, b]) != original
    assert case_group.digest([a]) != case_group.digest([b])

    paths = fast_cases.affected(map(Path, ["src/spark_grammar.cpp", "test/cases/ddl_dml.sql",
                                          "test/cases/deleted.sql", "README.md"]))
    assert {p.name for p in paths} == {"ddl_dml.sql", "parse_order.sql", "regressions.sql"}
    assert all((fast_cases.CASES / (stem + ".sql")).is_file() for stem in fast_cases.SMOKE.values())


def test_spark_oracle_restarts_after_a_jvm_that_dies_with_the_statement():
    """A runtime error whose text cannot be read (the JVM is gone) or that names a fatal error below its first line
    keeps the statement's error and restarts the JVM before the next statement, without starting Spark here."""
    from engines import SparkOracle

    class Unreadable(Exception):
        def __str__(self):
            raise ConnectionRefusedError("[Errno 111] Connection refused")

    class Fatal(Exception):
        def __str__(self):
            return "An error occurred while calling o1.collectToPython.\njava.lang.OutOfMemoryError: Java heap space"

    for exc in (Unreadable(), Fatal()):
        oracle = SparkOracle.__new__(SparkOracle)
        restarts = []
        oracle._restart = lambda: restarts.append(1)
        oracle._alive = lambda: True

        def collect(exc=exc):
            raise exc

        oracle.spark = SimpleNamespace(sql=lambda sql: SimpleNamespace(collect=collect))
        r = oracle.run("SELECT 1")
        assert r.status == "error" and r.phase == "runtime" and "fatal" not in r.extra
        assert restarts == [1]


def test_shell_runner_resolves_relative_paths(tmp_path, monkeypatch):
    """The shell runs in a scratch directory, so a relative --shell / --shell-extension (as the nightly passes:
    asan/duckdb) must be made absolute first; it used to fail with FileNotFoundError: 'asan/duckdb'."""
    import os
    from engines import ShellRunner
    (tmp_path / "asan").mkdir()
    shell = tmp_path / "asan" / "duckdb"
    # a stand-in shell that echoes the marker queries back, like `duckdb -csv` would
    shell.write_text("#!/bin/sh\ngrep -o \"MARK_[0-9]*\"\n")
    shell.chmod(0o755)
    monkeypatch.chdir(tmp_path)
    runner = ShellRunner("asan/duckdb", extension="asan/ext.duckdb_extension", workdir=str(tmp_path / "work"))
    os.makedirs(runner.workdir, exist_ok=True)
    assert runner.binary == str(shell)
    assert runner.extension == str(tmp_path / "asan" / "ext.duckdb_extension")
    assert runner.run_batch(["SELECT 1"]) == ("ok", None, None)
    assert ShellRunner("duckdb", workdir=str(tmp_path)).binary in ("duckdb", str(tmp_path / "duckdb"))


def _fake_shell(tmp_path, body):
    shell = tmp_path / "fake-duckdb"
    shell.write_text("#!/bin/sh\n" + body)
    shell.chmod(0o755)
    return str(shell)


def test_shell_runner_stops_unbounded_output(tmp_path):
    """A statement that prints without bound must not make the runner buffer it all (the nightly's fuzz driver was
    OOM-killed): the shell is stopped at max_output and the batch reported as a timeout after the last marker."""
    from engines import ShellRunner
    shell = _fake_shell(tmp_path, "echo MARK_0\necho MARK_1\nyes 0123456789\n")
    runner = ShellRunner(shell, workdir=str(tmp_path))
    runner.max_output = 4 << 20
    status, index, detail = runner.run_batch(["SELECT 1", "SELECT 2", "SELECT 3"], timeout=60)
    assert (status, index) == ("timeout", 2)
    assert "MB" in detail


def test_shell_runner_stops_unbounded_memory(tmp_path):
    """A statement whose memory grows without bound (a non-terminating recursive CTE, seed 9166 mutate-sanitizer) must
    not starve the runner: the shell's process group is stopped past max_rss and the batch reported as a timeout after
    the last marker, not as a crash (RLIMIT_AS is unusable under AddressSanitizer)."""
    from engines import ShellRunner, process_group_rss
    assert process_group_rss(os.getpgrp()) > 0
    grow = f'{sys.executable} -c "import time; b = b\'x\' * (400 << 20); time.sleep(60)"'
    shell = _fake_shell(tmp_path, "cat > /dev/null\necho MARK_0\n" + grow + "\n")
    runner = ShellRunner(shell, workdir=str(tmp_path))
    runner.max_rss = 100 << 20
    runner._rss_interval = 0.1
    status, index, detail = runner.run_batch(["SELECT 1", "SELECT 2"], timeout=20)
    assert (status, index, detail) == ("timeout", 1, "batch passed 0.0976562 GB RSS")
    # the runner's script bounds DuckDB's own buffers too
    assert "SET memory_limit = '2GB';" in runner._script(["SELECT 1"])
    assert "SET max_temp_directory_size = '2GB';" in runner._script(["SELECT 1"])
    assert ShellRunner.max_rss == 3 << 30


def test_shell_runner_reports(tmp_path):
    from engines import ShellRunner
    cases = {
        "echo MARK_0; echo 'INTERNAL Error: boom' >&2": ("internal", 1, "INTERNAL Error: boom"),
        "echo MARK_0; echo 'x.cpp:1:2: runtime error: left shift of negative value -1' >&2; exit 1":
            ("sanitizer", 1, "x.cpp:1:2: runtime error: left shift of negative value -1"),
        "echo MARK_0; echo MARK_1; kill -SEGV $$": ("crash", 2, "signal SIGSEGV"),
        "echo MARK_0; sleep 30": ("timeout", 1, "batch timed out"),
    }
    for body, expected in cases.items():
        runner = ShellRunner(_fake_shell(tmp_path, "cat > /dev/null\n" + body + "\n"), workdir=str(tmp_path))
        assert runner.run_batch(["SELECT 1", "SELECT 2"], timeout=2) == expected, body


def test_mutate_cap_range_huge_literals():
    """A mutated range() bound with hundreds of digits is capped, not an OverflowError that stops the fuzz pass."""
    sys.path.insert(0, str(Path(__file__).resolve().parent / "fuzz"))
    from mutate import RANGE_ROWS, cap_range
    huge = "9" * 400
    assert cap_range(f"SELECT * FROM range(0, {huge})") == f"SELECT * FROM range(0, {RANGE_ROWS})"
    assert cap_range(f"SELECT * FROM range(-{huge}, 5)") == f"SELECT * FROM range(-{huge}, {-(1 << 63)})"
    for q in (f"SELECT * FROM range(0.5, {huge})", "SELECT * FROM range(0, 1e308, 1e-308)"):
        assert cap_range(q) == q    # a float range starting near 0 is kept as written, as before
    assert cap_range("SELECT * FROM range(0, 10, 2)") == "SELECT * FROM range(0, 10, 2)"


def test_isolation_skips_unseeded_samples():
    """An unseeded sample draws different rows in every connection (plain DuckDB too): not an isolation finding."""
    sys.path.insert(0, str(Path(__file__).resolve().parent / "fuzz"))
    from isolation import nondeterministic
    assert nondeterministic("select * from t1 using sample 5;")
    assert nondeterministic("SELECT * FROM t TABLESAMPLE 10%")
    assert nondeterministic("SELECT random()")
    assert not nondeterministic("select * from t1 using sample 5 (reservoir, 7)")
    assert not nondeterministic("SELECT * FROM t TABLESAMPLE reservoir(5 ROWS) REPEATABLE (7)")
    assert not nondeterministic("SELECT 1")


def test_isolation_drops_the_extension_catalog_footprint():
    """Round 44: a catalog listing shows the extension's own schema and settings (expected); those rows are dropped
    from both results, the rest of the listing is still compared, and a count over a listing is skipped."""
    sys.path.insert(0, str(Path(__file__).resolve().parent / "fuzz"))
    from engines import Result
    from isolation import CATALOG, CATALOG_COUNT, drop_footprint, extension_footprint, same

    class Fake:
        def __init__(self, listings):
            self.listings = listings

        def run(self, sql, timeout=None, want_rows=True):
            return Result("ok", rows=[[("str", n)] for n in self.listings[sql]])

    import isolation
    q = isolation.FOOTPRINT_QUERIES
    plain = Fake({q["schemas"]: ["main", "pg_catalog"], q["settings"]: ["threads"], q["main functions"]: ["sum"],
                  q["main types"]: ["INTEGER"]})
    loaded = Fake({q["schemas"]: ["main", "pg_catalog", "spark"], q["settings"]: ["threads", "spark_ansi_enabled"],
                   q["main functions"]: ["sum"] + sorted(isolation.MAIN_SCHEMA_FUNCTIONS), q["main types"]: ["INTEGER"]})
    footprint, unexpected = extension_footprint(plain, loaded)
    assert footprint == {"spark", "spark_ansi_enabled"} | isolation.MAIN_SCHEMA_FUNCTIONS and unexpected == []
    # a function leaked into main, a setting without the prefix, a type in main, another schema: each is a finding
    leaky = Fake({q["schemas"]: ["main", "pg_catalog", "spark", "spark2"],
                  q["settings"]: ["threads", "spark_ansi_enabled", "ansi_mode"],
                  q["main functions"]: ["sum", "spark_avg", "spark_new_helper"], q["main types"]: ["INTEGER", "x"]})
    names, unexpected = extension_footprint(plain, leaky)
    assert sorted(unexpected) == ["main functions: spark_new_helper", "main types: x", "schemas: spark2",
                                  "settings: ansi_mode"]
    assert "spark_new_helper" not in names
    sql = "SELECT * FROM information_schema.schemata"
    assert CATALOG.search(sql) and not CATALOG_COUNT.search(sql)
    a = Result("ok", rows=[[("str", "memory"), ("str", "main")]])
    b = Result("ok", rows=[[("str", "memory"), ("str", "main")], [("str", "system"), ("str", "spark")]])
    assert not same(a, b, sql)
    assert same(drop_footprint(a, footprint), drop_footprint(b, footprint), sql)
    # a row of another schema still differs
    c = Result("ok", rows=[[("str", "memory"), ("str", "main")], [("str", "memory"), ("str", "other")]])
    assert not same(drop_footprint(a, footprint), drop_footprint(c, footprint), sql)
    # a list or struct value in a listing row (constraint_column_names) is not a name
    d = Result("ok", rows=[[("list", [("str", "a")]), ("str", "spark")], [["x"], ("str", "main")]])
    assert drop_footprint(d, footprint).rows == [[["x"], ("str", "main")]]
    assert CATALOG.search("SHOW TABLES") and CATALOG.search("DESCRIBE t")
    assert not CATALOG.search("SELECT 'describe' AS x")
    assert CATALOG_COUNT.search("SELECT COUNT(*) FROM information_schema.schemata")


def test_gate_section_lists_every_failing_finding(tmp_path):
    """A red nightly is diagnosable from its job log alone: every gate-failing finding is printed and appended to
    summary.md in full (kind, signature, settings, SQL, both outcomes), capped at 50 findings of 2000 chars a field."""
    sys.path.insert(0, str(Path(__file__).resolve().parent / "fuzz"))
    import triage
    long_sql = "SELECT " + " + ".join(["1"] * 1500)
    findings = [{"kind": "mismatch", "dialect": "spark", "seed": 7, "signature": f"mismatch|f{i}|x",
                 "sql": f"SELECT {i}", "conf": {"spark.sql.ansi.enabled": "true"},
                 "duck": {"rows": "[(1,)]"}, "spark": {"rows": "[(2,)]"}} for i in range(53)]
    findings[0]["sql"] = long_sql
    findings[1].update(kind="crash", duck={"status": "sanitizer", "error": "x.cpp:1: runtime error: overflow"})
    text = triage.gate_section(findings)
    assert "53 findings" in text and "### 50. mismatch `mismatch|f49|x`" in text and "### 51." not in text
    assert "and 3 more gate-failing findings" in text
    assert "spark.sql.ansi.enabled=true" in text and "SELECT 2" in text and "runtime error: overflow" in text
    assert f"[{len(long_sql)} chars]" in text and long_sql[:2000] in text and long_sql not in text
    triage.report_gate(tmp_path, "# run\n", findings[:2])
    written = (tmp_path / "summary.md").read_text()
    assert written.startswith("# run\n") and "## Gate-failing findings" in written and "### 2. crash" in written
    triage.report_gate(tmp_path, "# clean\n", [])
    assert (tmp_path / "summary.md").read_text() == "# clean\n"


def test_out_of_range_datetimes():
    """Dates / timestamps outside Python's datetime range compare by their internal value (days / microseconds since
    the epoch): the Spark collector keeps PySpark's internal number, DuckDB's client returns text."""
    import datetime
    from harness import OutOfRange, days_from_civil, duck_out_of_range, normalize_typed
    for d in (datetime.date(1970, 1, 1), datetime.date(1, 1, 1), datetime.date(9999, 12, 31), datetime.date(2024, 2, 29)):
        assert days_from_civil(d.year, d.month, d.day) == (d - datetime.date(1970, 1, 1)).days
    assert days_from_civil(0, 1, 1) == -719528           # year 0 = 1 BC
    assert days_from_civil(-1, 1, 28) == -719866          # java.time LocalDate.of(-1, 1, 28).toEpochDay()
    assert days_from_civil(-1969, 12, 31) == -1438326
    assert normalize(OutOfRange("date_days", -719528)) == ("date_days", -719528)
    # values Python can represent take the ordinary form whichever engine produced them
    assert normalize(OutOfRange("date_days", 0)) == ("date", datetime.date(1970, 1, 1))
    assert normalize(OutOfRange("ts_micros", -62135596800000000)) == ("ts", datetime.datetime(1, 1, 1))
    assert tuple(duck_out_of_range("0001-01-01 (BC)", "date")) == ("date_days", -719528)
    assert tuple(duck_out_of_range("0002-03-01 (BC)", "date")) == ("date_days", days_from_civil(-1, 3, 1))
    assert tuple(duck_out_of_range("0001-01-01 (BC) 10:00:00", "timestamp")) == (
        "ts_micros", (-719528 * 86400 + 36000) * 1_000_000)
    assert tuple(duck_out_of_range("10000-01-01 00:00:00.5", "timestamp")) == (
        "ts_micros", days_from_civil(10000, 1, 1) * 86400 * 1_000_000 + 500_000)
    assert tuple(duck_out_of_range("0001-01-01 (BC) 01:00:00+01", "timestamp")) == ("ts_micros", -719528 * 86400 * 1_000_000)
    assert normalize_typed("0001-01-01 (BC)", T("date")) == ("date_days", -719528)
    assert normalize_typed("not a date", T("date")) == ("str", "not a date")
    assert normalize_typed(datetime.date(2020, 1, 1), T("date")) == ("date", datetime.date(2020, 1, 1))


def test_map_with_unhashable_keys():
    """DuckDB's client returns a MAP whose keys Python cannot hash as {'key': [...], 'value': [...]}."""
    from harness import normalize_typed
    mt = T("map", [("key", T("list", [("child", T("integer"))])), ("value", T("varchar"))])
    got = normalize_typed({"key": [[1, 2], [3]], "value": ["a", None]}, mt)
    assert got == ("map", sorted([(("list", [normalize(1), normalize(2)]), ("str", "a")),
                                  (("list", [normalize(3)]), None)], key=repr))
    # a map with hashable keys named key / value is an ordinary dict
    plain = T("map", [("key", T("varchar")), ("value", T("integer"))])
    assert normalize_typed({"key": 1, "value": 2}, plain) == ("map", sorted([(("str", "key"), normalize(1)),
                                                                           (("str", "value"), normalize(2))], key=repr))


def test_type_names_only():
    from harness import type_names_only
    s = lambda v: ("str", v)  # noqa: E731
    sql = "SELECT typeof(x), x"
    # typeof() text and column type differ only by the interval range: tagged
    tag = type_names_only([[s("interval hour"), normalize(1)]], [[s("interval"), normalize(1)]],
                          ["string", "interval hour"], ["string", "interval"], True, sql)
    assert tag == " [only type names differ: interval]"
    assert type_names_only([[s("array<timestamp_ntz>")]], [[s("array<timestamp>")]], ["string"], ["string"], True,
                           sql) == " [only type names differ: timestamp_ntz]"
    assert type_names_only([[s("decimal(11,1)")]], [[s("decimal(12,1)")]], ["string"], ["string"], True,
                           sql) == " [only type names differ: other]"
    # a value differs too: no tag
    assert type_names_only([[s("interval hour"), normalize(1)]], [[s("interval"), normalize(2)]],
                           ["string", "interval hour"], ["string", "interval"], True, sql) == ""
    # column types only (rows equal)
    assert type_names_only(None, None, ["timestamp_ntz"], ["timestamp"], True, "SELECT x") == \
        " [only type names differ: timestamp_ntz]"
    assert type_names_only(None, None, ["bigint"], ["int"], True, "SELECT x") == " [only type names differ: other]"
    # ordinary strings are not type names
    assert type_names_only([[s("abc")]], [[s("abd")]], ["string"], ["string"], True, sql) == ""


def test_instants_nested():
    import datetime
    import zoneinfo
    from harness import instants, parse_spark_type
    assert parse_spark_type("array<timestamp>") == ("array", "timestamp")
    assert parse_spark_type("map<string,struct<a:timestamp,b:decimal(5,2)>>") == (
        "map", "string", ("struct", [("a", "timestamp"), ("b", "decimal(5,2)")]))
    la = zoneinfo.ZoneInfo("America/Los_Angeles")
    wall = ("ts", datetime.datetime(2024, 2, 29, 10, 30))
    utc = ("ts", datetime.datetime(2024, 2, 29, 18, 30))
    assert instants([[wall, ("list", [wall, None])]], ["timestamp", "array<timestamp>"], la) == [[utc, ("list", [utc, None])]]
    assert instants([[("struct", [wall])]], ["struct<a:timestamp>"], la) == [[("struct", [utc])]]
    assert instants([[wall]], ["timestamp_ntz"], la) == [[wall]]
    # year 1 in Los Angeles is local mean time (-7:52:58)
    assert instants([[("ts", datetime.datetime(1, 1, 1))]], ["timestamp"], la) == [[("ts", datetime.datetime(1, 1, 1, 7, 52, 58))]]


def test_instants_after_9999_follow_dst():
    """After year 9999 the zone's last rules still apply DST (java.time extrapolates them), not the winter offset of
    9999-12-30: the expected instants are live Spark 3.5.10's unix_micros of the same wall clocks."""
    import zoneinfo
    from harness import instants, OutOfRange, days_from_civil

    def wall(y, mo, d, h, mi, s):
        return OutOfRange("ts_micros", ((days_from_civil(y, mo, d) * 86400) + h * 3600 + mi * 60 + s) * 1_000_000)

    cases = {
        "America/Los_Angeles": [(wall(10002, 1, 15, 12, 0, 0), 253466740800000000),
                                (wall(10002, 7, 15, 12, 0, 0), 253482375600000000),
                                (wall(10002, 3, 31, 23, 59, 59), 253473260399000000)],
        "Australia/Sydney": [(wall(10002, 1, 15, 12, 0, 0), 253466672400000000),
                             (wall(10002, 7, 15, 12, 0, 0), 253482314400000000),
                             (wall(10002, 3, 31, 23, 59, 59), 253473195599000000)],
    }
    for zone, pairs in cases.items():
        tz = zoneinfo.ZoneInfo(zone)
        for w, expected in pairs:
            assert tuple(instants([[w]], ["timestamp"], tz)[0][0]) == ("ts_micros", expected), (zone, w)


@pytest.mark.parametrize("sql, expected", [
    ("SELECT x FROM t ORDER BY 1", True),
    ("SELECT x, y FROM t ORDER BY 2 DESC, 1", True),
    ("SELECT x FROM t ORDER BY 1 NULLS LAST LIMIT 2", True),
    ("SELECT x FROM t ORDER BY 1, y", False),
    ("SELECT x FROM t ORDER BY x", False),
    ("SELECT x FROM t ORDER BY 1 + 0", False),
    ("SELECT * FROM (SELECT x FROM t ORDER BY 1) ORDER BY x", False),
    ("SELECT x FROM t", False),
])
def test_order_by_only_ordinals(sql, expected):
    assert harness.order_by_only_ordinals(sql) is expected


# ---------------------------------------------------------------- con.sql() bind errors: the execute() fallback

def test_bind_error_fallback():
    import engines

    class BinderException(Exception):
        pass

    class OutOfRangeException(Exception):
        pass

    def raising(error):
        def run(sql):
            raise error
        return run

    def succeeding(sql):
        return None

    sql_error = BinderException("No function matches")
    classified = BinderException("[DATATYPE_MISMATCH] No function matches")
    # a read-only statement that fails to bind: execute()'s error is the one compared, whatever its type
    assert engines.bind_error_fallback("SELECT 1", "bind", sql_error, raising(classified)) == ("bind", classified)
    other = OutOfRangeException("x")
    assert engines.bind_error_fallback(" (WITH t AS (SELECT 1) SELECT * FROM t)", "bind", sql_error,
                                       raising(other)) == ("bind", other)

    class CatalogException(Exception):
        pass

    # a table that does not exist: the rebind hook reports Spark's TABLE_OR_VIEW_NOT_FOUND through execute()
    missing = CatalogException("Table with name t does not exist!")
    found = BinderException("[TABLE_OR_VIEW_NOT_FOUND] The table or view `t` cannot be found.")
    assert engines.bind_error_fallback("SELECT * FROM t", "bind", missing, raising(found)) == ("bind", found)
    # parameter markers without values: con.sql() raises at bind (?) or at execution ($name), execute() reports Spark's
    # UNBOUND_SQL_PARAMETER; an analysis error either way
    class InvalidInputException(Exception):
        pass

    unbound = BinderException("[UNBOUND_SQL_PARAMETER] Found the unbound parameter: 1.")
    missing_values = InvalidInputException("Values were not provided for the following parameters: 1")
    assert engines.bind_error_fallback("SELECT ?", "bind", missing_values, raising(unbound)) == ("bind", unbound)
    assert engines.bind_error_fallback("SELECT :p", "exec", unbound, raising(unbound)) == ("bind", unbound)
    # another error on the second run keeps the stage; a statement already run with execute() is not run again
    other_error = OutOfRangeException("x")
    assert engines.bind_error_fallback("SELECT :p", "exec", unbound, raising(other_error)) == ("exec", other_error)
    assert engines.bind_error_fallback("SELECT ?", "multi", missing_values, succeeding) == ("multi", missing_values)
    # DESCRIBE and SHOW are bound as queries over the catalog: the same fallback
    assert engines.bind_error_fallback("DESC t", "bind", missing, raising(found)) == ("bind", found)
    assert engines.bind_error_fallback("SHOW COLUMNS IN t", "bind", missing, raising(found)) == ("bind", found)
    # execute() succeeds where con.sql() raised: an API inconsistency, judged as a FAIL
    stage, error = engines.bind_error_fallback("SELECT 1", "bind", sql_error, succeeding)
    assert stage == "api_inconsistency" and isinstance(error, engines.ApiInconsistency)
    result = engines.Result(status="error", error=str(error), extra={"stage": stage})
    assert harness.judge("SELECT 1", False, {}, {"ok": False, "error": "x", "phase": "analysis"}, result).kind == "FAIL"
    # unchanged: not a bind-time error, not a BinderException, not read-only, or the fallback switched off
    assert engines.bind_error_fallback("SELECT 1", "exec", sql_error, succeeding) == ("exec", sql_error)
    assert engines.bind_error_fallback("SELECT 1", "bind", other, succeeding) == ("bind", other)
    assert engines.bind_error_fallback("INSERT INTO t SELECT 1", "bind", sql_error, succeeding) == ("bind", sql_error)
    import os
    os.environ["DUCK_NO_EXECUTE_FALLBACK"] = "1"
    try:
        assert engines.bind_error_fallback("SELECT 1", "bind", sql_error, succeeding) == ("bind", sql_error)
    finally:
        del os.environ["DUCK_NO_EXECUTE_FALLBACK"]


def test_worker_out_of_memory_while_receiving_is_not_a_crash():
    import engines
    replies = [engines.Result("worker_oom", error="oom"), engines.Result("ok", rows=[[1]])]
    runner = engines.DuckRunner.__new__(engines.DuckRunner)
    runner._proc, runner.timeout, restarts = object(), 1.0, []
    runner.restart = lambda: restarts.append(1)
    runner._send = lambda *args: replies.pop(0)
    assert runner.run("SELECT 1").status == "ok" and len(restarts) == 1
    replies[:] = [engines.Result("worker_oom", error="oom"), engines.Result("worker_oom", error="oom")]
    assert runner.run("SELECT 1").status == "error" and len(restarts) == 3
    # a real crash of the engine still is one
    replies[:] = [engines.Result("worker_oom", error="oom"), engines.Result("crash", error="worker died: SIGSEGV")]
    assert runner.run("SELECT 1").status == "crash"


def test_multi_insert_is_a_command():
    # Spark's multi-insert returns no rows, like any INSERT (DuckDB returns the count of its last INSERT)
    assert harness.is_command("FROM t INSERT INTO a SELECT x WHERE x = 1 INSERT INTO b SELECT x WHERE x = 2")
    assert harness.is_command("WITH c AS (SELECT 1) INSERT INTO a SELECT * FROM c")
    assert not harness.is_command("FROM t SELECT x")
    assert not harness.is_command("FROM t SELECT 'INSERT INTO'")
