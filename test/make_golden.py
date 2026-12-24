"""Run every case in Apache Spark 3.5 and store the results as the expected output.

usage: python test/make_golden.py [--config key=value] [--only-errors REGEX] [--only-types REGEX] [case files...]
                                                                       (default: test/cases/**/*.sql)
writes test/golden/<case file>.pkl  (types/, settings/ and spark_corpus/ files: .pkl.gz)
       test/golden/<config slug>/<case file>.pkl  for matrix combinations and --config runs

A file with `-- @matrix` lines is recorded once per combination; `--config` records every file under extra
Spark settings (workstream D). Settings are applied with `spark.conf.set`, which raises for static settings: the
script fails loudly instead of skipping.

--only-errors REGEX re-records only the cases whose recorded Spark error matches the regular expression (and the
`@setup` and command statements, which rebuild the catalog state); the other entries of the existing golden file are
kept as they are. Used to re-record the cases a harness change affects without running a whole matrix again, e.g.
the PySpark client conversion errors (`^(year -?[0-9]+ is out of range|ordinal must be|unhashable type)`).
--only-types REGEX likewise re-records the cases with a result column whose Spark type matches the regular expression
(e.g. `^interval$`, Spark's CalendarInterval, after a change of how such values are collected).
"""
import argparse
import os
import re
import sys

from engines import SparkOracle, scratch_dir, use_utc  # noqa: E402
from harness import (ROOT, case_file_name, config_slug, file_directives, is_command, load_cases,  # noqa: E402
                     load_golden, matrix_combinations, save_golden)


def set_conf(spark, key, value):
    try:
        spark.set_conf(key, value)
    except Exception as e:  # noqa: BLE001
        raise SystemExit(f"cannot set {key}={value} in Spark (static setting?): {str(e).splitlines()[0]}")


def keep_entry(case, old, only_errors, only_types=None):
    """--only-errors / --only-types: the recorded entry of a case that is not re-run, or None to run the case."""
    if (only_errors is None and only_types is None) or old is None:
        return None
    entry = old.get(case.index)
    if entry is None or entry["sql"] != case.sql or entry.get("sets", []) != case.sets:
        return None
    if case.has("setup") or is_command(case.sql):
        return None
    if only_errors is not None and not entry["ok"] and only_errors.search(entry.get("error") or ""):
        return None
    if only_types is not None and entry["ok"] and any(only_types.search(t) for t in entry.get("types") or []):
        return None
    return entry


def run_cases(spark, file, base_conf, old=None, only_errors=None, only_types=None):
    """Run the cases of a file in Spark; `-- @set` settings apply to one case and are restored after it."""
    golden = {}
    for case in load_cases([file]):
        kept = keep_entry(case, old, only_errors, only_types)
        if kept is not None:
            golden[case.index] = kept
            continue
        previous = {}
        for key, value in case.sets:
            previous[key] = base_conf.get(key)
            set_conf(spark, key, value)
        r = spark.run(case.sql)
        for key, _ in case.sets:
            if previous[key] is None:
                spark.unset_conf(key)
            else:
                spark.set_conf(key, previous[key])
        entry = {"sql": case.sql, "ok": r.ok, "sets": case.sets}
        if r.ok:
            entry["schema"] = r.schema
            entry["rows"] = r.rows
            entry["types"] = r.extra.get("types")
            entry["names"] = r.extra.get("names")
        else:
            entry["error"] = r.error
            entry["phase"] = r.phase
            entry["error_class"] = r.extra.get("error_class")
        golden[case.index] = entry
    return golden


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", action="append", default=[])
    parser.add_argument("--only-errors", type=re.compile, metavar="REGEX",
                        help="re-record only the cases whose recorded Spark error matches REGEX; keep the others")
    parser.add_argument("--only-types", type=re.compile, metavar="REGEX",
                        help="re-record only the cases with a result column whose Spark type matches REGEX")
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    use_utc()
    files = [os.path.abspath(f) for f in args.files] or sorted(str(p) for p in (ROOT / "cases").rglob("*.sql"))
    cli_extra = tuple((k.strip(), v.strip()) for k, _, v in (c.partition("=") for c in args.config))
    # statements that write files (COPY, EXPORT DATABASE, ...) must not write into the repository
    os.chdir(scratch_dir("spark-golden-"))
    spark = SparkOracle()
    java = spark.spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
    if java.split(".")[0] != "17":
        # e.g. CAST(4.611686018427388E18D AS STRING): JDK 19 changed Double.toString
        print(f"WARNING: recording with Java {java}; the expected results are those of Java 17 (set JAVA_HOME)",
              file=sys.stderr)
    for file in files:
        directives = file_directives(file)
        for combo in matrix_combinations(directives["matrix"]):
            extra = combo + cli_extra
            conf = [*directives["config"], *extra]
            for key, value in conf:
                set_conf(spark, key, value)
            old = None
            if args.only_errors is not None or args.only_types is not None:
                try:
                    old = load_golden(file, extra)
                except FileNotFoundError:
                    old = None
            golden = run_cases(spark, file, dict(conf), old, args.only_errors, args.only_types)
            save_golden(file, extra, golden)
            failed = sum(1 for e in golden.values() if not e["ok"])
            label = case_file_name(file) + (f"[{config_slug(extra)}]" if extra else "")
            print(f"{label}: {len(golden)} cases, {failed} error in Spark", flush=True)
            # each file starts from a clean catalog and the default confs
            spark.reset()
            spark.spark.sql("RESET")  # a SET inside the file must not leak into the next one
            for key, _ in conf:
                spark.unset_conf(key)


if __name__ == "__main__":
    main()
