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
