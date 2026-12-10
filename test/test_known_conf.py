"""known_differences.toml entries with a `conf` table: they cover only findings drawn under those settings
(--conf-fuzz), and replay.py --known runs their example under them (test/fuzz/compare.py, test/fuzz/replay.py)."""
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent / "fuzz"))
import compare  # noqa: E402

ANSI = {"signature": "duck_error|*INVALID_ARRAY_INDEX*", "conf": {"spark.sql.ansi.enabled": "true"},
        "example": "SELECT array(1, 2)[5]"}
PLAIN = {"signature": "duck_error|*INVALID_ARRAY_INDEX*"}
SIG = "duck_error|Invalid Input Error: [INVALID_ARRAY_INDEX] The index N is out of bounds."


def test_conf_entry_needs_the_drawn_settings():
    assert compare.is_known(SIG, [ANSI], "q", conf={"spark.sql.ansi.enabled": "true"}) is ANSI
    # extra drawn settings do not matter; the value is compared case-insensitively (TOML true or "TRUE")
    assert compare.is_known(SIG, [ANSI], "q", conf={"spark.sql.ansi.enabled": "TRUE", "spark.sql.x": "1"}) is ANSI
    assert compare.is_known(SIG, [dict(ANSI, conf={"spark.sql.ansi.enabled": True})], "q",
                            conf={"spark.sql.ansi.enabled": "true"})
    # another value, the key not drawn, or the default settings (no conf): not covered
    assert compare.is_known(SIG, [ANSI], "q", conf={"spark.sql.ansi.enabled": "false"}) is None
    assert compare.is_known(SIG, [ANSI], "q", conf={"spark.sql.session.timeZone": "UTC"}) is None
    assert compare.is_known(SIG, [ANSI], "q") is None


def test_entry_without_conf_matches_any_settings():
    assert compare.is_known(SIG, [PLAIN], "q") is PLAIN
    assert compare.is_known(SIG, [PLAIN], "q", conf={"spark.sql.ansi.enabled": "true"}) is PLAIN
    # the first matching entry wins, as before
    assert compare.is_known(SIG, [ANSI, PLAIN], "q") is PLAIN


def test_every_committed_conf_table_is_a_table_of_scalars():
    for entry in compare.load_known():
        conf = entry.get("conf")
        if conf is not None:
            assert isinstance(conf, dict) and conf, entry["signature"]
            assert all(isinstance(v, (str, bool, int)) for v in conf.values()), entry["signature"]


class Recorder:
    def __init__(self, name, log, ok=True):
        self.name, self.log, self.ok = name, log, ok

    def set_conf(self, key, value):
        self.log.append((self.name, "set", key, value))

    def unset_conf(self, key):
        self.log.append((self.name, "unset", key))

    def run(self, sql):
        self.log.append((self.name, "run", sql))
        return SimpleNamespace(ok=self.ok or not sql.startswith("SET"), error="rejected", rows=[])


def test_replay_runs_the_example_under_the_entry_conf():
    import replay
    log = []
    spark, lenient, strict = Recorder("spark", log), Recorder("lenient", log), Recorder("strict", log)
    replay.run_example(dict(ANSI, conf={"spark.sql.ansi.enabled": True}), spark, lenient, strict)
    assert log == [
        ("spark", "set", "spark.sql.ansi.enabled", "true"),
        ("lenient", "run", "SET spark.sql.ansi.enabled = true"),
        ("strict", "run", "SET spark.sql.ansi.enabled = true"),
        ("spark", "run", ANSI["example"]), ("lenient", "run", ANSI["example"]), ("strict", "run", ANSI["example"]),
        ("spark", "unset", "spark.sql.ansi.enabled"),
        ("lenient", "run", "RESET spark.sql.ansi.enabled"),
        ("strict", "run", "RESET spark.sql.ansi.enabled"),
    ]
    # without a conf table nothing is set or reset
    log.clear()
    replay.run_example(PLAIN | {"example": "SELECT 1"}, spark, lenient, strict)
    assert log == [("spark", "run", "SELECT 1"), ("lenient", "run", "SELECT 1"), ("strict", "run", "SELECT 1")]


def test_replay_reports_a_setting_the_dialect_rejects():
    import pytest
    import replay
    log = []
    with pytest.raises(ValueError, match="cannot set spark.sql.ansi.enabled"):
        replay.run_example(ANSI, Recorder("spark", log), Recorder("lenient", log, ok=False), Recorder("strict", log))
    # the setting already applied is reset, and the example is not run
    assert ("spark", "unset", "spark.sql.ansi.enabled") in log
    assert ("strict", "run", "RESET spark.sql.ansi.enabled") in log
    assert not any(e[1] == "run" and e[2] == ANSI["example"] for e in log)


def test_replay_spark_conf_is_set_in_spark_only():
    import replay
    log = []
    entry = dict(ANSI, spark_conf={"spark.sql.optimizer.excludedRules": "X"})
    replay.run_example(entry, Recorder("spark", log), Recorder("lenient", log), Recorder("strict", log))
    assert ("spark", "set", "spark.sql.optimizer.excludedRules", "X") in log
    assert ("spark", "unset", "spark.sql.optimizer.excludedRules") in log
    assert not any(e[0] != "spark" and "excludedRules" in str(e) for e in log)
    # spark_conf never takes part in matching findings
    assert compare.is_known(SIG, [dict(PLAIN, spark_conf={"k": "v"})], "q") is not None


def test_semi_anti_join_entry_needs_a_constant_left_side():
    """The right-side LocalLimit 1 entry (INTERSECT / EXCEPT with a left side of literals) must not cover a left side
    that reads a column, an ALL variant or a UNION: Spark raises there too."""
    import re
    entry = next(k for k in compare.load_known() if "LocalLimit 1" in k.get("reason", "") and "INTERSECT" in k["reason"])
    covers = lambda sql: compare.is_known("duck_error|Invalid Input Error: [INVALID_ARRAY_INDEX] x", [entry], sql) is not None
    assert covers("SELECT 1 AS c0 FROM t INTERSECT SELECT pow(CAST(ai[3] AS FLOAT), 0) AS c0 FROM u")
    assert covers("SELECT 1 INTERSECT SELECT pow ( CAST ( ai [ 3 ] AS FLOAT ) , 0 ) FROM u")  # no FROM on the left
    assert covers("SELECT false AS c0 FROM t EXCEPT SELECT map_contains_key(map(g, i), '' || bi) AS c0 FROM u")
    assert not covers("SELECT id AS c0 FROM t INTERSECT SELECT pow(CAST(ai[3] AS FLOAT), 0) AS c0 FROM u")
    assert not covers("SELECT 1 + id AS c0 FROM t INTERSECT SELECT 1 FROM u")
    assert not covers("SELECT 1 AS c0 FROM t INTERSECT ALL SELECT pow(CAST(ai[3] AS FLOAT), 0) AS c0 FROM u")
    assert not covers("SELECT 1 AS c0 FROM t UNION SELECT pow(CAST(ai[3] AS FLOAT), 0) AS c0 FROM u")
    assert re.search(entry["sql"], entry["example"])


def test_inferred_isnotnull_map_entry_or_false_only():
    """The inferred-isnotnull map lookup entry admits an OR only as `x OR false` / `false OR x`, which Spark's
    BooleanSimplification removes before InferFiltersFromConstraints (conf-fuzz seed 9154); any other OR is Spark's
    per-row short circuit, which the dialect emulates."""
    entry = next(k for k in compare.load_known() if "seed 9164 #7" in k.get("reason", ""))
    sig = "duck_error|Invalid Input Error: [NULL_MAP_KEY] Cannot use null as map key."
    covers = lambda sql: compare.is_known(sig, [entry], sql) is not None
    assert covers("SELECT id FROM t WHERE map_contains_key(map(vc, nvl(i, k)), ch) OR false")
    assert covers("SELECT id FROM t WHERE false OR map_contains_key(map(vc, nvl(i, k)), ch)")
    assert covers("SELECT id FROM t WHERE map_contains_key(map(vc, nvl(i, k)), ch)")
    assert not covers("SELECT id FROM t WHERE map_contains_key(map(vc, nvl(i, k)), ch) OR id > 100")
    assert not covers("SELECT id FROM t WHERE vc IS NULL OR map_contains_key(map(vc, 1), 'x')")
    assert not covers("SELECT id FROM t WHERE map_contains_key(map(vc, 1), vc) OR false OR id > 1")
    assert not covers("SELECT id FROM t WHERE false OR id > 1 OR map_contains_key(map(vc, 1), vc)")


def test_inferred_isnotnull_division_entry_is_narrow():
    """The DIVIDE_BY_ZERO sibling of the inferred-isnotnull entry (conf-fuzz seed 9159, ANSI) covers isnotnull of a
    division combined with another operand in a filter; Spark raises too without that operand, in a projection, or
    under OR, and the entry holds only under ANSI."""
    entry = next(k for k in compare.load_known() if k["signature"] == "duck_error|*DIVIDE_BY_ZERO*"
                 and "seed 9159" in k.get("reason", ""))
    sig = "duck_error|Invalid Input Error: [DIVIDE_BY_ZERO] Division by zero."
    ansi = {"spark.sql.ansi.enabled": "true"}
    covers = lambda sql, conf=ansi: compare.is_known(sig, [entry], sql, conf=conf) is not None
    assert covers("SELECT id FROM u WHERE isnotnull(si div st.a - i)")
    assert not covers("SELECT id FROM u WHERE isnotnull(si div st.a - i)", conf=None)
    assert covers("SELECT id, CAST(hash(id) AS FLOAT) AS c0 FROM u WHERE isnotnull(((si div st.a) - i))")
    assert covers("SELECT id FROM u WHERE isnotnull ( si div st . a - i )")
    assert covers("SELECT id FROM u WHERE (si div st.a - i) IS NOT NULL AND id > 0")
    assert not covers("SELECT id FROM u WHERE isnotnull(si div st.a - 1)")  # a literal operand infers nothing
    assert not covers("SELECT id FROM u WHERE isnotnull(si div st.a)")
    assert not covers("SELECT id, isnotnull(si div st.a - i) FROM u")
    assert not covers("SELECT id FROM u WHERE isnotnull(si div st.a - i) OR id > 3")


def test_duck_runner_keeps_settings_for_a_restart(monkeypatch, tmp_path):
    """An internal error restarts the dialect's worker, which replays `replay`: the fuzz settings are kept there in
    order with the fuzz tables (without them the queries after one ran under the defaults: conf-fuzz seed 9164)."""
    import engines
    monkeypatch.setattr(engines, "extension_path", lambda: tmp_path / "x.duckdb_extension")
    runner = engines.DuckRunner(workdir=tmp_path)
    ran = []
    monkeypatch.setattr(runner, "run", lambda sql, **kw: ran.append(sql) or SimpleNamespace(ok=True))
    zone, ntz = "spark.sql.session.timeZone", "spark.sql.timestampType"
    runner.setup(["CREATE VIEW t"])
    runner.set_setting(zone, "-08:00")
    runner.setup(["CREATE VIEW t"])
    runner.set_setting(ntz, "TIMESTAMP_NTZ")
    assert runner.replay == [f"SET {zone} = -08:00", "CREATE VIEW t", f"SET {ntz} = TIMESTAMP_NTZ"]
    runner.reset_setting(ntz)
    runner.set_setting(zone, "+08:00")
    runner.setup(["CREATE VIEW t"])
    assert runner.replay == [f"SET {zone} = +08:00", "CREATE VIEW t"]
    runner.reset_setting(zone)
    assert runner.replay == ["CREATE VIEW t"]
    assert ran[-1] == f"RESET {zone}"
    # a setting the dialect rejects is not kept
    monkeypatch.setattr(runner, "run", lambda sql, **kw: SimpleNamespace(ok=False))
    runner.set_setting(ntz, "BOGUS")
    assert runner.replay == ["CREATE VIEW t"]


def test_args_sweep_pairs_skip_huge_size_edges():
    """A size function's huge numeric edges are skipped in the slot pairs too, not only alone: the pair
    range(-2147483648, 4, 127Y) asked for 16.9M rows and the dialect worker ran out of memory fetching them
    (differential seed 9165)."""
    import random
    import args_sweep
    huge = ("2147483647", "-2147483648", "9223372036854775807L", "-9223372036854775808L", "100", "127Y", "-128Y",
            "32767S")
    for seed in range(40):
        for kind, sql in args_sweep.variants("range", "SELECT * FROM range(0, 4, 2)", random.Random(seed), 40):
            assert not any(f" {h} " in f" {sql} " or f"( {h} " in sql or f" {h} )" in sql for h in huge), (kind, sql)
    # other functions keep every edge
    assert args_sweep.size_edge_ok("abs", "int", "-2147483648")
    assert not args_sweep.size_edge_ok("range", "int", "-2147483648")


def test_float_up_cast_values_entry_scope():
    """The FLOAT up-cast oracle entry (differential seed 9165) covers a FLOAT cast that a set operation, a subquery or
    CTE, arithmetic or an outer DOUBLE cast widens, under the oracle's ConvertToLocalRelation exclusion only."""
    entry = next(k for k in compare.load_known() if "seed 9165" in k.get("reason", ""))
    assert entry["spark_conf"] == {"spark.sql.optimizer.excludedRules":
                                   "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation"}
    sig = "mismatch||value:float"
    covers = lambda sql: compare.is_known(sig, [entry], sql) is not None
    assert covers("SELECT CAST(~k + (0 | st.a) AS FLOAT) FROM t EXCEPT SELECT 0 / d FROM u")
    assert covers("SELECT 0D UNION ALL SELECT CAST(k AS FLOAT) FROM t")
    assert covers("SELECT CAST(f AS DOUBLE) FROM (SELECT CAST(k AS FLOAT) AS f FROM t)")
    assert covers("WITH c AS (SELECT CAST(bi AS FLOAT) AS f FROM t) SELECT f + 0D FROM c")
    assert covers("SELECT CAST(k + 2147483600 AS FLOAT) + 0D FROM t")
    assert covers("SELECT 0D * CAST(k AS FLOAT) FROM t")
    assert covers("SELECT CAST(CAST(k AS FLOAT) AS DOUBLE) FROM t")
    assert not covers("SELECT CAST(k AS FLOAT) FROM t")
    assert not covers("SELECT CAST(s AS FLOAT), k + 1 FROM t")
    assert not covers("SELECT k FROM t WHERE k IN (SELECT 1)")
    assert compare.is_known("mismatch||value:num", [entry], "SELECT CAST(k AS FLOAT) + 0D FROM t") is None


def test_timestamp_seconds_saturation_entry_scope():
    """timestamp_seconds of a fractional argument beyond the microsecond range saturates to the INT64 instants in Spark,
    which DuckDB cannot hold (differential seed 9166): only that error, only that function (also the sweep's
    signature, which names the function)."""
    entry = next(k for k in compare.load_known() if "seed 9166 conf-fuzz #6" in k.get("reason", ""))
    sig = "duck_error|Conversion Error: Epoch seconds out of range for TIMESTAMP WITH TIME ZONE"
    assert compare.is_known(sig, [entry], "SELECT timestamp_seconds(1E300D)") is entry
    assert compare.is_known(sig, [entry], "SELECT timestamp_seconds ( abs ( coalesce ( a . bi , b . g ) ) ) FROM t a") is entry
    assert compare.is_known(sig, [entry], "SELECT to_timestamp(1E300D)") is None
    assert compare.is_known(sig, [entry], "SELECT timestamp_millis(1E300D)") is None
    sweep = "duck_error|timestamp_seconds|Conversion Error: Epoch seconds out of range for TIMESTAMP WITH TIME ZONE"
    assert compare.is_known(sweep, [entry], "SELECT timestamp_seconds(1E300D)") is entry
    assert compare.is_known("duck_error|Conversion Error: something else", [entry], "SELECT timestamp_seconds(1)") is None


def test_values_eager_evaluation_entry_scope():
    """The ConvertToLocalRelation eager-evaluation entry (seed 9166) covers only a lenient_runtime null test or count
    of a never-NULL constructor."""
    entry = next(k for k in compare.load_known() if "evaluates a Project / Filter row by row" in k.get("reason", ""))
    sig = "lenient_runtime|[NULL_MAP_KEY] Cannot use null as map key."
    covers = lambda s, sql: compare.is_known(s, [entry], sql) is not None
    assert covers(sig, "SELECT id FROM t WHERE map_filter(map(IF(i > 0, NULL, i), 1), (k, v) -> v > 0) IS NOT NULL")
    assert covers(sig, "SELECT id, map(IF(i > 0, NULL, i), 1) IS NULL FROM t")
    assert covers(sig, "SELECT count(map(IF(i > 0, NULL, i), 1)) FROM t")
    assert not covers(sig, "SELECT map(IF(i > 0, NULL, i), 1) FROM t")
    assert not covers("duck_error|[NULL_MAP_KEY] Cannot use null as map key.", "SELECT id FROM t WHERE map(i, 1) IS NOT NULL")


# ---- differential.py: a finding re-run under Spark's other ConvertToLocalRelation plan (round 43) ----------------

class _FakeSpark:
    """Spark whose result depends on whether ConvertToLocalRelation is excluded."""

    def __init__(self, with_rule, without_rule):
        self.conf, self.results = {}, {False: with_rule, True: without_rule}

    def set_conf(self, key, value):
        self.conf[key] = value

    def unset_conf(self, key):
        self.conf.pop(key, None)

    def run(self, sql):
        import differential
        return self.results[differential.EXCLUDE_LOCAL_RELATION[0] in self.conf]


def _differential(spark, table_semantics=False):
    import differential
    diff = differential.Differential.__new__(differential.Differential)
    diff.spark, diff.table_semantics = spark, table_semantics
    if table_semantics:
        spark.set_conf(*differential.EXCLUDE_LOCAL_RELATION)
    return diff


def _result(status, rows=None, error=None):
    from engines import Result
    return Result(status, rows=rows, error=error, phase="runtime" if status == "error" else None)


NULL_MAP_KEY = "[NULL_MAP_KEY] Cannot use null as map key."
SQL_9167 = "SELECT map(NULL, 5) FROM u WHERE exists(CAST(NULL AS ARRAY<INT>), x -> x IS NULL)"


def test_finding_the_other_plan_does_not_reproduce_is_local_relation_only():
    # seed 9167: over the VALUES view Spark's default plan returns no row, the table plan raises like the dialect
    import differential
    spark = _FakeSpark(_result("ok", rows=[]), _result("error", error=NULL_MAP_KEY))
    duck = _result("error", error="Invalid Input Error: " + NULL_MAP_KEY)
    diff = _differential(spark)
    found = compare.classify(spark.results[False], duck, duck, False)
    assert [k for k, _, _ in found] == ["duck_error"]
    assert diff.other_plan(SQL_9167, duck, duck, found) == [("local_relation_only", "spark", None)]
    assert spark.conf == {}  # the oracle's plan is restored
    assert "local_relation_only" not in compare.FAILING
    # the same under --table-semantics, the other way round: the default plan is the second opinion
    spark = _FakeSpark(_result("error", error=NULL_MAP_KEY), _result("ok", rows=[]))
    diff = _differential(spark, table_semantics=True)
    found = compare.classify(spark.results[True], duck, duck, False)
    assert diff.other_plan(SQL_9167, duck, duck, found) == [("local_relation_only", "spark", None)]
    assert spark.conf == dict([differential.EXCLUDE_LOCAL_RELATION])


def test_finding_both_plans_reproduce_still_gates():
    spark = _FakeSpark(_result("ok", rows=[]), _result("ok", rows=[]))
    duck = _result("error", error="Invalid Input Error: " + NULL_MAP_KEY)
    found = compare.classify(spark.results[False], duck, duck, False)
    assert _differential(spark).other_plan(SQL_9167, duck, duck, found) == found
    # a mismatch the other plan gives differently is still a mismatch
    spark = _FakeSpark(_result("ok", rows=[[("num", 1)]]), _result("ok", rows=[[("num", 2)]]))
    duck = _result("ok", rows=[[("num", 3)]])
    found = compare.classify(spark.results[False], duck, duck, False)
    assert [k for k, _, _ in found] == ["mismatch"]
    assert _differential(spark).other_plan("SELECT 3", duck, duck, found) == found


def test_other_plan_is_not_asked_without_a_recheck_kind_nor_trusted_when_spark_fails():
    class NoRun(_FakeSpark):
        def run(self, sql):
            raise AssertionError("Spark must not run again")
    duck = _result("ok", rows=[[("num", 1)]])
    spark = NoRun(_result("error", error="[DIVIDE_BY_ZERO] Division by zero."), None)
    found = compare.classify(spark.results[False], duck, duck, False)
    assert [k for k, _, _ in found] == ["lenient_runtime"]
    assert _differential(spark).other_plan("SELECT 1", duck, duck, found) == found
    # Spark crashed under the other plan: no second opinion, the finding stands
    spark = _FakeSpark(_result("ok", rows=[]), _result("crash", error="Answer from Java side is empty"))
    duck = _result("error", error="Invalid Input Error: " + NULL_MAP_KEY)
    found = compare.classify(spark.results[False], duck, duck, False)
    assert _differential(spark).other_plan(SQL_9167, duck, duck, found) == found


def test_local_relation_only_signature():
    import triage
    rec = {"kind": "local_relation_only", "dialect": "spark", "sql": SQL_9167,
           "duck": {"error": "Invalid Input Error: " + NULL_MAP_KEY}}
    assert triage.signature(rec).startswith("local_relation_only|spark|Invalid Input Error: [NULL_MAP_KEY]")


def test_oracle_default_is_table_semantics():
    # round 43: the oracle excludes ConvertToLocalRelation again by default; --local-relation keeps the rule
    import inspect
    import differential
    assert inspect.signature(differential.Differential.__init__).parameters["table_semantics"].default is True
