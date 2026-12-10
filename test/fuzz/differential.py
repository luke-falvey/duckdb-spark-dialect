"""Differential fuzzer: random Spark SQL (gen.py) in Spark 3.5, `spark` and `spark_strict`.

usage: python test/fuzz/differential.py [--seed N] [--budget N] [--depth D] [--shapes a,b] [--no-reduce]
       python test/fuzz/differential.py --sql-file queries.sql   (run given statements instead)

Every query is also parsed and planned (not run) in each dialect by parse_budget.ParseTimer; one that takes longer
than --parse-budget seconds (default 1, 0 turns the check off) is a `slow_parse` finding.

Exit status 1 if there is a failing finding (see compare.FAILING) that is not in known_differences.toml.
"""
import argparse
import json
import os
import random
import sys
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corpus  # noqa: E402
import compare  # noqa: E402
import gen  # noqa: E402
import reduce as reducer  # noqa: E402
import triage  # noqa: E402
from engines import DuckRunner, SparkOracle, scratch_dir, use_utc  # noqa: E402
from parse_budget import ParseTimer  # noqa: E402
from harness import Case, instants, zone_from_spark  # noqa: E402


def emulated_settings():
    """{key: legal values} of the semantic settings the dialect emulates (test/settings/inventory.toml)."""
    import tomllib
    inv = tomllib.loads((Path(__file__).resolve().parent.parent / "settings" / "inventory.toml").read_text())["keys"]
    return {k: list(dict.fromkeys([e["default"], *e["values"]])) for k, e in inv.items()
            if e["class"] == "semantic" and e["status"] in ("emulated", "partial")}


def is_ordered(sql):
    return Case("gen", 0, sql, {}).ordered


# The fuzz tables t and u are views of VALUES. Over them Spark's ConvertToLocalRelation (the "LocalRelation early"
# batch) evaluates projections and filters while optimizing, with the interpreted path and before ConstantFolding: a
# failing constant under a WHERE no row passes raises nothing, size(map(...)) and map(...)['x'] are not simplified the
# way they are over a table, and per-row NULL short-circuits follow interpreted rather than generated code. The oracle
# excludes the rule (table semantics; the default from round 7 to 41, and again from round 43). Round 42 kept it, as
# the dialect models it over VALUES (OverLocalRelation), but that opened the broader opposite class (Spark evaluating
# less: 9 would-gate findings in nightly seed 9167 alone, against 4 VALUES-view classes over ~15 seeds with the rule
# excluded), so round 43 restored the exclusion; --local-relation keeps the rule.
EXCLUDE_LOCAL_RELATION = ("spark.sql.optimizer.excludedRules",
                          "org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation")
# Both plans are Spark's: over VALUES (the fuzz views, an inline table) Spark runs ConvertToLocalRelation, over a table
# it cannot. The rule cuts both ways: it evaluates more (a projection's error under a filter Spark would otherwise
# simplify) and less (a filter no row passes leaves an empty LocalRelation, so ConstantFolding never sees the failing
# constant above it: differential seed 9167). A finding of these kinds is re-run in Spark under the other plan; where
# the dialect agrees with that result it is `local_relation_only`, reported and counted, never gating (round 43).
# Real tables, where only the table plan exists, are test/fuzz/tables_fixture.py's job.
RECHECK_OTHER_PLAN = {"mismatch", "duck_error", "strict_reject"}


class Differential:
    def __init__(self, timeout=20.0, strict=True, setup=None, table_semantics=True):
        self.spark = SparkOracle()
        self.table_semantics = table_semantics
        if table_semantics:
            self.spark.set_conf(*EXCLUDE_LOCAL_RELATION)
        self.lenient = DuckRunner(dialect="spark", timeout=timeout)
        self.strict = DuckRunner(dialect="spark_strict", timeout=timeout) if strict else None
        self.setup_sql = setup if setup is not None else gen.setup_statements()
        self.spark.setup(self.setup_sql)
        self.lenient.setup(self.setup_sql)
        if self.strict:
            self.strict.setup(self.setup_sql)

    def run(self, sql):
        s = self.spark.run(sql)
        d = self.lenient.run(sql)
        t = self.strict.run(sql) if self.strict else None
        zone = zone_from_spark(getattr(self, "conf", {}).get("spark.sql.session.timeZone"))
        if zone is not None and s.ok:
            # PySpark collects a TIMESTAMP as its instant (in the process zone, UTC); the dialect returns the session
            # wall clock: compare instants, as run_duckdb.py does for its time zone configuration
            for r in (d, t):
                if r is not None and r.ok:
                    r.rows = instants(r.rows, (s.extra or {}).get("types"), zone)
        found = compare.classify(s, d, t, is_ordered(sql))
        return s, d, t, self.other_plan(sql, d, t, found)

    def other_plan(self, sql, d, t, found):
        """`found` with each finding of RECHECK_OTHER_PLAN that the other ConvertToLocalRelation setting's Spark result
        does not reproduce for its dialect made `local_relation_only`."""
        if not any(kind in RECHECK_OTHER_PLAN for kind, _, _ in found):
            return found
        key, value = EXCLUDE_LOCAL_RELATION
        if self.table_semantics:
            self.spark.unset_conf(key)
        else:
            self.spark.set_conf(key, value)
        try:
            other = self.spark.run(sql)
        finally:
            if self.table_semantics:
                self.spark.set_conf(key, value)
            else:
                self.spark.unset_conf(key)
        if other.status not in ("ok", "error"):
            return found  # Spark itself crashed or timed out: no second opinion
        failing_there = {dialect for kind, dialect, _ in compare.classify(other, d, t, is_ordered(sql))
                         if kind in compare.FAILING}
        return [("local_relation_only" if kind in RECHECK_OTHER_PLAN and dialect not in failing_there else kind,
                 dialect, diff) for kind, dialect, diff in found]

    def set_conf(self, assignment):
        """Apply a `{key: value}` assignment of Spark settings in Spark and in both dialects (--conf-fuzz)."""
        zone = "spark.sql.session.timeZone"

        def apply(items):
            for key, value in items:
                self.spark.set_conf(key, value)
                for runner in (self.lenient, self.strict):
                    if runner:
                        r = runner.set_setting(key, value)
                        if not r.ok:
                            raise SystemExit(f"cannot set {key}={value} in the dialect: {r.error}")

        apply([(k, v) for k, v in assignment.items() if k == zone])
        if zone in assignment or getattr(self, "zone_was_set", False):
            # Spark's views keep the settings of their creation (the dialect expands them with the current ones:
            # xfail view-captures-settings): create the fuzz tables again under the new time zone, before the other
            # settings (under spark.sql.legacy.interval.enabled the views' ANSI interval casts do not resolve)
            self.spark.setup(self.setup_sql)
            for runner in (self.lenient, self.strict):
                if runner:
                    runner.setup(self.setup_sql)
        apply([(k, v) for k, v in assignment.items() if k != zone])
        self.conf = dict(assignment)

    def reset_conf(self):
        self.zone_was_set = "spark.sql.session.timeZone" in getattr(self, "conf", {})
        for key in getattr(self, "conf", {}):
            self.spark.unset_conf(key)
            for runner in (self.lenient, self.strict):
                if runner:
                    runner.reset_setting(key)
        self.conf = {}

    def close(self):
        self.lenient.close()
        if self.strict:
            self.strict.close()

    def record(self, kind, dialect, diff, sql, s, d, t, **extra):
        duck = d if dialect == "spark" else t
        rec = {"kind": kind, "dialect": dialect, "sql": sql, "difference": diff, "setup": "gen.setup_statements()",
               "spark": {"ok": s.ok, "rows": repr(s.rows)[:800], "error": s.error, "phase": s.phase},
               "duck": {"status": duck.status, "rows": repr(duck.rows)[:800], "error": duck.error}, **extra}
        rel = compare.rel_diff_of(kind, s, duck)
        if rel is not None:
            rec["max_rel_diff"] = rel  # a known difference with a rel_tol covers it only within that tolerance
        absd = compare.abs_diff_of(kind, s, duck)
        if absd is not None:
            rec["max_abs_diff"] = absd  # ... and one with an input_abs_tol within that fraction of the inputs
        if getattr(self, "conf", None):
            rec["conf"] = dict(self.conf)  # reduce.py and replays reproduce the finding under these settings
        if compare.dst_fold_only(kind, s, duck, (getattr(self, "conf", None) or {}).get("spark.sql.session.timeZone")):
            rec["dst_fold"] = True  # only the DST fall-back collapse: an entry with dst_fold = true covers it
        rec["signature"] = triage.signature(rec)
        return rec

    def reduce(self, rec, max_steps=200):
        kind, dialect = rec["kind"], rec["dialect"]
        # the same failure: same kind and dialect, and the same (masked) error or kind of difference
        want_error = triage.mask_message(rec["duck"]["error"]) if kind in ("duck_error", "internal") else None
        want_diff = rec.get("difference")

        def still(cand):
            s, d, t, found = self.run(cand)
            duck = d if dialect == "spark" else t
            for k, dd, diff in found:
                if (k, dd) != (kind, dialect):
                    continue
                if want_error is not None and triage.mask_message(duck.error) != want_error:
                    continue
                if want_diff is not None and diff != want_diff:
                    continue
                return True
            return False
        out, steps = reducer.reduce(rec["sql"], still, max_steps)
        rec["reduced_sql"] = out
        rec["reduce_steps"] = steps
        s, d, t, _ = self.run(out)
        duck = d if dialect == "spark" else t
        rec["reduced"] = {"spark": repr(s.rows)[:300] if s.ok else s.error,
                          "duck": repr(duck.rows)[:300] if duck.ok else duck.error}
        rec["signature"] = triage.signature(rec)
        return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--budget", type=int, default=2000)
    ap.add_argument("--depth", type=int, default=3)
    ap.add_argument("--shapes", default=None)
    ap.add_argument("--no-strict", action="store_true")
    ap.add_argument("--no-reduce", action="store_true")
    ap.add_argument("--reduce-limit", type=int, default=40, help="reduce at most this many new signatures")
    ap.add_argument("--sql-file", help="statements (one per blank-line separated block) to run instead")
    ap.add_argument("--timeout", type=float, default=20.0)
    ap.add_argument("--table-semantics", action="store_true",
                    help="no effect: the oracle excludes Spark's ConvertToLocalRelation, planning the VALUES fixture as "
                         "a table (the default; again since round 43)")
    ap.add_argument("--local-relation", action="store_true",
                    help="keep Spark's default ConvertToLocalRelation in the oracle (round 42's default); a finding is "
                         "re-checked under the other plan either way")
    ap.add_argument("--out", default=None)
    ap.add_argument("--conf-fuzz", action="store_true",
                    help="each batch of 100 queries runs under a random assignment of the emulated semantic settings")
    ap.add_argument("--conf", default=None, help="k=v,k=v: run every query under these settings (replays a finding)")
    ap.add_argument("--parse-budget", type=float, default=1.0,
                    help="seconds a query may take to parse / plan in a dialect (slow_parse finding); 0 = off")
    args = ap.parse_args()
    if args.seed is None:
        args.seed = random.randrange(1 << 30)
    use_utc()
    run_id = time.strftime("%Y%m%d-%H%M%S") + f"-diff-{args.seed}"
    out_dir = Path(args.out or (corpus.FUZZ_DIR / "out" / run_id)).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    os.chdir(scratch_dir("diff-"))
    print(f"differential: seed={args.seed} budget={args.budget} depth={args.depth} out={out_dir}", flush=True)

    if args.sql_file:
        from harness import load_cases
        queries = [("file", c.sql) for c in load_cases([Path(args.sql_file).resolve()]) if not c.has("setup")]
    else:
        shapes = set(args.shapes.split(",")) if args.shapes else None
        queries = list(gen.generate(args.seed, args.budget, args.depth, shapes))

    diff = Differential(args.timeout, strict=not args.no_strict, table_semantics=not args.local_relation)
    conf_space = emulated_settings() if args.conf_fuzz else {}
    conf_rng = random.Random(args.seed + 1)
    if args.conf:
        diff.set_conf(dict(kv.split("=", 1) for kv in args.conf.split(",") if kv))
    timers = []
    if args.parse_budget > 0:
        timers = [ParseTimer(dialect, setup=diff.setup_sql, hard_timeout=max(5.0, 10 * args.parse_budget))
                  for dialect in ("spark", "spark_strict")[:1 if args.no_strict else 2]]
    known = compare.load_known()
    counts = Counter()
    findings = []
    reduced_sigs = set()
    start = time.time()
    for i, (shape, sql) in enumerate(queries):
        if conf_space and i % 100 == 0:
            diff.reset_conf()
            diff.set_conf({k: conf_rng.choice(v) for k, v in conf_space.items() if conf_rng.random() < 0.5})
        s, d, t, found = diff.run(sql)
        counts["queries"] += 1
        counts["spark_ok" if s.ok else "spark_error"] += 1
        counts[f"shape:{shape}"] += 1
        if not found:
            counts["pass"] += 1
        for timer in timers:
            tm = timer.measure(sql)
            if not tm.over(args.parse_budget):
                continue
            rec = {"kind": "slow_parse", "dialect": timer.dialect, "sql": sql, "stage": tm.stage,
                   "difference": f"{tm.describe()} > budget {args.parse_budget}s", "parse_seconds": tm.parse,
                   "plan_seconds": tm.plan, "duck": {"status": tm.status, "error": tm.error},
                   "setup": "gen.setup_statements()", "seed": args.seed, "n": i, "shape": shape,
                   "generator": gen.GENERATOR}
            rec["signature"] = triage.signature(rec)
            k = compare.is_known(rec["signature"], known, sql, conf=getattr(diff, "conf", None))
            rec["known"] = bool(k)
            counts[("known:" if k else "") + "slow_parse"] += 1
            findings.append(rec)
            with open(out_dir / "findings.jsonl", "a") as f:
                f.write(json.dumps(rec) + "\n")
        for kind, dialect, difference in found:
            rec = diff.record(kind, dialect, difference, sql, s, d, t, seed=args.seed, n=i, shape=shape,
                              generator=gen.GENERATOR)
            pre = rec["signature"]
            if (not args.no_reduce and kind in compare.FAILING and kind not in ("crash", "timeout")
                    and pre not in reduced_sigs and len(reduced_sigs) < args.reduce_limit):
                reduced_sigs.add(pre)
                rec = diff.reduce(rec)
            k = compare.is_known(rec["signature"], known, rec["sql"], rec.get("max_rel_diff"), rec.get("conf"),
                                 rec.get("max_abs_diff"), rec.get("dst_fold", False))
            rec["known"] = bool(k)
            counts[("known:" if k else "") + kind] += 1
            findings.append(rec)
            with open(out_dir / "findings.jsonl", "a") as f:
                f.write(json.dumps(rec) + "\n")
        if i % 200 == 199:
            el = time.time() - start
            print(f"  {i + 1}/{len(queries)} ({(i + 1) / el:.1f}/s) spark_ok={counts['spark_ok']} "
                  f"findings={sum(1 for f in findings if f['kind'] in compare.FAILING and not f['known'])}", flush=True)
    diff.close()
    for timer in timers:
        timer.close()
    ok_rate = counts["spark_ok"] / max(1, counts["queries"])
    summary = triage.summarize(findings, counts, title=f"differential seed={args.seed} budget={args.budget} "
                               f"(Spark accepted {ok_rate:.0%})")
    print("\n".join(summary.splitlines()[:60]))
    failing = [f for f in findings if f["kind"] in compare.FAILING and not f["known"]]
    triage.report_gate(out_dir, summary, failing)
    print(f"failing findings: {len(failing)} in {len({f['signature'] for f in failing})} signatures; "
          f"Spark accepted {ok_rate:.0%} of generated queries")
    sys.exit(1 if failing else 0)


if __name__ == "__main__":
    main()
