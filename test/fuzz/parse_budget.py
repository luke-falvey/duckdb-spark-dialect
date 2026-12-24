"""Parse / plan time budget for the Spark dialects (plan item 0d).

A PEG parser with ordered choice re-parses a shared prefix every time an alternative fails after it; when an
alternative that is not memoized contains itself in that prefix (`position(position(...), x)`), nesting makes
parse time grow as 2^depth. This module times statements without executing them:

  parse  `extract_statements` (tokenizer + matcher + transformer, in the selected dialect)
  plan   `con.sql()` of a single SELECT (parse again + bind; a relation is not executed until fetched)

and reports a statement whose parse or plan time exceeds the budget. `differential.py --parse-budget` times every
generated query this way; run standalone, it is a deterministic check that nests every SpAtom keyword function
and every predicate form DEPTH levels deep, once as is and once around a syntax error (the form's name with a `!`:
an error inside N nested position(...) calls took 2^N to report):

  python test/fuzz/parse_budget.py                         # all forms, spark and spark_strict, depth 25, 1 s
  python test/fuzz/parse_budget.py --depth 25 --budget 1 --forms position_comma_first,substr_from
  python test/fuzz/parse_budget.py --sql "SELECT position(position('a', 'b'), 'c')"   # time one statement
  python test/fuzz/parse_budget.py --list                  # the forms and their depth-2 SQL

A form over budget is SLOW; a form listed in KNOWN_SLOW is XSLOW (expected, reported) and becomes XPASS when it
is within budget, which fails the run like SLOW does: whoever fixes it removes its KNOWN_SLOW entry. Exit status
1 on SLOW or XPASS. A statement that does not answer within --hard-timeout is killed (reported as > timeout).
"""
import argparse
import multiprocessing as mp
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from engines import extension_path, first_line, scratch_dir, use_utc  # noqa: E402

DEFAULT_BUDGET = 1.0


def _timer_worker(conn, extension, dialect, workdir, setup):
    use_utc()
    os.chdir(workdir)
    import duckdb
    try:
        con = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                     "allow_extensions_metadata_mismatch": "true"})
        con.execute(f"LOAD '{extension}'")
        con.execute("SET TimeZone = 'UTC'")
        if dialect:
            con.execute(f"SET current_dialect = '{dialect}'")
        for sql in setup:
            con.execute(sql)
        conn.send(("ready", None))
    except Exception as e:  # noqa: BLE001
        conn.send(("failed", first_line(e)))
        return
    while True:
        sql = conn.recv()
        if sql is None:
            return
        # an error is a result too: it is the time that counts. The parse time is sent before planning starts, so
        # a statement killed while planning is attributed to the planner
        start = time.perf_counter()
        try:
            statements = con.extract_statements(sql)
        except Exception as e:  # noqa: BLE001
            conn.send(("parsed", time.perf_counter() - start, first_line(e)))
            conn.send(("planned", None, None))
            continue
        conn.send(("parsed", time.perf_counter() - start, None))
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            conn.send(("planned", None, None))  # only a single SELECT is planned without running it
            continue
        conn.send(("planning", None, None))
        error = None
        start = time.perf_counter()
        try:
            # (EXPLAIN runs the optimizer, the dialect's plan passes included, without running the query)
            con.execute("EXPLAIN " + sql).fetchall()
        except Exception as e:  # noqa: BLE001
            error = first_line(e)
        conn.send(("planned", time.perf_counter() - start, error))


class Timing:
    """`stage` is where the time went: parse, or plan when planning took longer than parsing or was killed."""

    def __init__(self, sql, dialect, parse=None, plan=None, error=None, status="ok", stage="parse"):
        self.sql, self.dialect = sql, dialect
        self.parse, self.plan, self.error, self.status, self.stage = parse, plan, error, status, stage

    @property
    def seconds(self):
        """The larger of parse and plan time (plan time includes a second parse)."""
        return max(t for t in (self.parse, self.plan, 0.0) if t is not None)

    def over(self, budget):
        return self.status != "ok" or self.seconds > budget

    def describe(self):
        if self.status != "ok":
            return f"{self.status} in {self.stage} after {self.seconds:.1f}s (killed)"
        plan = f" plan={self.plan:.3f}s" if self.plan is not None else ""
        return f"parse={self.parse:.3f}s{plan}"


class ParseTimer:
    """Times parse / plan of statements in a worker process with the extension loaded and `dialect` selected
    (None keeps DuckDB's own parser). A statement that runs past `hard_timeout` kills the worker (the parser
    does not check for interrupts), which restarts on the next statement."""

    def __init__(self, dialect="spark", setup=(), hard_timeout=30.0, extension=None):
        self.dialect = dialect
        self.setup = list(setup)
        self.hard_timeout = hard_timeout
        self.extension = str(extension or extension_path())
        self.workdir = scratch_dir("parse-budget-")
        self._ctx = mp.get_context("spawn")
        self._proc = self._conn = None

    def _start(self):
        parent, child = self._ctx.Pipe()
        self._proc = self._ctx.Process(target=_timer_worker, daemon=True,
                                       args=(child, self.extension, self.dialect, self.workdir, self.setup))
        self._proc.start()
        child.close()
        self._conn = parent
        if not parent.poll(120):
            raise RuntimeError("parse timer worker did not start")
        kind, err = parent.recv()
        if kind != "ready":
            raise RuntimeError(f"parse timer worker failed to start: {err}")

    def _kill(self):
        if self._proc is not None:
            if self._proc.is_alive():
                self._proc.kill()
            self._proc.join(5)
        self._proc = self._conn = None

    def close(self):
        if self._conn is not None:
            try:
                self._conn.send(None)
            except (BrokenPipeError, OSError):
                pass
            self._proc.join(5)
        self._kill()

    def measure(self, sql, hard_timeout=None):
        if self._proc is None:
            self._start()
        wait = hard_timeout or self.hard_timeout
        deadline = time.monotonic() + wait
        self._conn.send(sql)
        t = Timing(sql, self.dialect)
        while True:
            if not self._conn.poll(max(0.0, deadline - time.monotonic())):
                self._kill()
                t.status = "timeout"
                if t.stage == "plan":  # killed while planning: a slow parse leaves no time for the bind
                    t.plan = wait - t.parse
                    t.stage = "plan" if t.plan - t.parse > t.parse else "parse"
                else:
                    t.parse = wait
                return t
            try:
                kind, seconds, error = self._conn.recv()
            except (EOFError, ConnectionResetError):
                self._kill()
                t.status = "crash"
                return t
            if kind == "parsed":
                t.parse, t.error = seconds, error
            elif kind == "planning":
                t.stage = "plan"
            else:  # planned (seconds is None when the statement was not planned)
                if seconds is not None:
                    t.plan, t.error = seconds, error
                    t.stage = "plan" if seconds - t.parse > t.parse else "parse"  # planning parses again
                return t


# -- deterministic nested-input check
# Each form is (template, leaf): the statement is SELECT <expr> where <expr> is the leaf with `template` applied
# DEPTH times; `{}` is where the previous level goes. The nested operand is the one an alternative parses before
# it can fail (the first operand), so a non-memoized retry shows up as 2^depth.
FORMS = {
    # SpAtom alternatives
    "array": ("array({}, 1)", "1"),
    "map": ("map({}, 1)", "1"),
    "struct": ("struct({} AS a, 1 AS b)", "1"),
    "exists_lambda": ("exists(array({}), x -> x)", "true"),
    "forall_lambda": ("forall(array({}), x -> x)", "true"),
    "exists_query": ("EXISTS (SELECT {})", "1"),
    "position_in_first": ("position({} IN 'abc')", "'a'"),
    "position_in_second": ("position('a' IN {})", "'abc'"),
    "position_comma_first": ("position({}, 'abc')", "'a'"),
    "position_comma_second": ("position('a', {})", "'abc'"),
    "position_comma_third": ("position('a', 'abc', {})", "1"),
    "position_mixed": ("position(position({} IN 'abc') || '', '12')", "'a'"),
    "position_in_list": ("position(1 IN ({}, 2), 'true')", "1"),
    "position_not": ("position(NOT ({}) = 1, 'false')", "true"),
    "any": ("any({})", "true"),
    "some": ("some({})", "true"),
    "every": ("every({})", "true"),
    "char": ("char({})", "65"),
    "left": ("left({}, 1)", "'abc'"),
    "right": ("right({}, 1)", "'abc'"),
    "cast_function": ("string({})", "1"),
    "cast_function_int": ("int({})", "1"),
    "substr_from": ("substring({} FROM 1 FOR 2)", "'abc'"),
    "substr_from_second": ("substring('abc' FROM {})", "1"),
    "substr_comma": ("substring({}, 1, 2)", "'abc'"),
    "substr_comma_mixed": ("substring(substring({} FROM 1), 1)", "'abc'"),
    # predicate forms (SpPredicate) and the ladder around them
    "in_list": ("1 IN ({}, 2)", "1"),
    "in_list_left": ("({}) IN (true)", "true"),
    "in_query": ("1 IN (SELECT {})", "1"),
    "not_in": ("1 NOT IN ({})", "1"),
    "between": ("1 BETWEEN ({}) AND 2", "1"),
    "like": ("'a' LIKE ({})", "'a'"),
    "like_left": ("({}) LIKE 'a'", "'a'"),
    "like_any": ("'a' LIKE ANY (({}), 'b')", "'a'"),
    "rlike": ("'a' RLIKE ({})", "'a'"),
    "is_null": ("({}) IS NULL", "1"),
    "is_true": ("({}) IS NOT TRUE", "true"),
    "is_distinct": ("1 IS DISTINCT FROM ({})", "1"),
    "is_distinct_left": ("({}) IS NOT DISTINCT FROM true", "true"),
    "not": ("NOT {}", "true"),
    "unary_minus": ("-({})", "1"),
    "parens": ("({})", "1"),
    "case": ("CASE WHEN {} THEN true END", "true"),
    "cast": ("CAST({} AS STRING)", "1"),
    "lambda": ("transform(array(1), x -> {})", "x"),
    "subscript": ("array({})[0]", "1"),
    "div": ("({}) DIV 2", "1"),
    # functions defined as SQL macros: a parameter used more than once copies the nested argument (k^depth)
    "levenshtein_threshold": ("levenshtein(string({}), 'b', 1)", "1"),
    "nanvl": ("nanvl({}, 1)", "1.5"),
    "nanvl_second": ("nanvl(1D, {})", "1.5"),
    "contains": ("contains({}, 't')", "'true'"),
    "startswith": ("startswith({}, 't')", "'true'"),
    "endswith": ("endswith({}, 'e')", "'true'"),
    "date_trunc": ("date_trunc('MONTH', {})", "TIMESTAMP '2015-03-05 09:32:05'"),
    "trunc": ("trunc({}, 'MM')", "DATE '2015-03-05'"),
    "next_day": ("next_day({}, 'MON')", "DATE '2015-03-05'"),
    "window": ("window({}, '5 minutes').start", "TIMESTAMP '2021-01-01 00:07:30'"),
    "width_bucket": ("width_bucket({}, 0, 100, 10)", "57"),
    "width_bucket_bounds": ("width_bucket(5, 0, {}, 10)", "57"),
    # array / map calls with a NULL literal input: the inputs Spark evaluates before it are bound once (10x per level
    # for the set functions, 6x for map_concat, before round 50)
    "array_union_null_right": ("array_union({}, CAST(NULL AS ARRAY<INT>))", "ai"),
    "array_union_null_left": ("array_union(CAST(NULL AS ARRAY<INT>), {})", "ai"),
    "array_union_insert_null": ("array_union(array_insert({}, 1, 1), CAST(NULL AS ARRAY<INT>))", "ai"),
    "array_except_null_right": ("array_except({}, CAST(NULL AS ARRAY<INT>))", "ai"),
    "array_intersect_null_right": ("array_intersect({}, CAST(NULL AS ARRAY<INT>))", "ai"),
    "map_concat_null_last": ("map_concat({}, m, CAST(NULL AS MAP<INT, INT>))", "m"),
    "map_concat_null_middle": ("map_concat(m, {}, CAST(NULL AS MAP<INT, INT>), m)", "m"),
    "array_repeat_null": ("array_repeat(size({}), CAST(NULL AS INT))", "ai"),
    "array_remove": ("array_remove({}, 1)", "ai"),
    # the operands were bound ten times per level (sign-off seed 9204)
    "pmod_dividend": ("pmod({}, 7)", "size(ai)"),
    "pmod_divisor": ("pmod(7, {})", "size(ai)"),
    # (these copy a nested input 2 to 6 times per level, as before round 50: timed at the depth of FORM_DEPTHS)
    "zip_with": ("zip_with({}, ai, (x, y) -> x + y)", "ai"),
    "zip_with_null": ("zip_with({}, CAST(NULL AS ARRAY<INT>), (x, y) -> x)", "ai"),
    "arrays_zip_null": ("transform(arrays_zip({}, CAST(NULL AS ARRAY<INT>)), x -> 1)", "ai"),
    "map_zip_with_null": ("map_zip_with({}, CAST(NULL AS MAP<INT, INT>), (k, x, y) -> x)", "m"),
    "map_concat": ("map_concat({}, m)", "m"),
    # And / Or chains whose operands can raise (ANSI casts of a column): the dialect guards each later operand by the
    # ones before it (NullGuardExpression), which copied the guarded operands, doubling per operand (2.3s at 12)
    "or_of_ands_ansi": ("({}) OR (CAST(s AS INT) > 1 AND CAST(s AS INT) < 9)", "CAST(s AS INT) > 0"),
    "and_of_ors_ansi": ("({}) AND (CAST(s AS INT) > 1 OR CAST(s AS INT) < 9)", "CAST(s AS INT) > 0"),
    # alternating nesting: each Or's left operand is the guarded And below it (5.5s at depth 12 before)
    "and_or_nested_ansi": ("CAST(s AS INT) > 1 AND (({}) OR CAST(s AS INT) < 9)", "CAST(s AS INT) > 0"),
    # nested under a null test: the Or's operand `(...) IS NULL` is never NULL and decides alone (5.2s at depth 12
    # before, when each later operand's guard copied it)
    "or_isnull_nested_ansi": ("(CAST(s AS INT) > 1 OR ({})) IS NULL OR CAST(s AS INT) < 9", "CAST(s AS INT) > 0"),
    "and_isnotnull_nested_ansi": ("(CAST(s AS INT) > 1 AND ({})) IS NOT NULL AND CAST(s AS INT) < 9",
                                  "CAST(s AS INT) > 0"),
    # that decision as an earlier operand of an enclosing And / Or: tested by the later guard without a copy
    "notnull_and_or_nested_ansi": ("(s IS NOT NULL AND ({})) OR CAST(s AS INT) < 9", "CAST(s AS INT) > 0"),
    "isnull_or_and_nested_ansi": ("(s IS NULL OR ({})) AND CAST(s AS INT) < 9", "CAST(s AS INT) > 0"),
}

# Forms that need a session of their own: form -> (setup statements, the statement with {} for the expression)
_ARRAYS = (("CREATE TABLE pb_a (ai ARRAY<INT>, m MAP<INT, INT>) USING parquet",), "SELECT {} FROM pb_a")
FORM_SESSIONS = {
    **{form: _ARRAYS for form in ("array_union_null_right", "array_union_null_left", "array_union_insert_null",
                                  "array_except_null_right", "array_intersect_null_right", "map_concat_null_last",
                                  "map_concat_null_middle", "array_repeat_null", "array_remove", "zip_with",
                                  "zip_with_null", "arrays_zip_null", "map_zip_with_null", "map_concat")},
    "pmod_dividend": _ARRAYS,
    "pmod_divisor": _ARRAYS,
    "or_of_ands_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"), "SELECT 1 FROM pb_s WHERE {}"),
    "and_of_ors_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"), "SELECT 1 FROM pb_s WHERE {}"),
    "and_or_nested_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"),
                           "SELECT 1 FROM pb_s WHERE {}"),
    "or_isnull_nested_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"),
                              "SELECT 1 FROM pb_s WHERE {}"),
    "and_isnotnull_nested_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"),
                                  "SELECT 1 FROM pb_s WHERE {}"),
    "notnull_and_or_nested_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"),
                                   "SELECT 1 FROM pb_s WHERE {}"),
    "isnull_or_and_nested_ansi": (("SET spark.sql.ansi.enabled = true", "CREATE TABLE pb_s (s STRING) USING parquet"),
                                  "SELECT 1 FROM pb_s WHERE {}"),
}

# Forms whose plan copies a nested input a few times per level: the depth they are timed at instead of --depth. A change
# that adds a copy per level (zip_with took 33s at depth 8 with one) is over budget there
FORM_DEPTHS = {"zip_with": 8, "zip_with_null": 8, "arrays_zip_null": 6, "map_zip_with_null": 5, "map_concat": 6,
               "array_repeat_null": 8, "array_remove": 12}

# Forms over budget today: form -> (stage, reason). Remove an entry when its fix lands (it is XPASS otherwise); a
# known form that is slow in the other stage is SLOW.
KNOWN_SLOW = {
    "lambda": ("plan", "DuckDB's binder: nested lambdas grow the same way in DuckDB's own dialect "
                       "(list_transform([1], lambda x: list_transform(...)))"),
}


# appended to the leaf in the syntax-error variant of a form: every enclosing level then fails, and the time it takes to
# report the error is what counts (an alternative that is retried for each failed level makes it 2^depth)
SYNTAX_ERROR = " {"


def nested_sql(form, depth, syntax_error=False):
    template, leaf = FORMS[form]
    expr = leaf + (SYNTAX_ERROR if syntax_error else "")
    for _ in range(depth):
        expr = template.replace("{}", expr)
    return FORM_SESSIONS.get(form, ((), "SELECT {}"))[1].replace("{}", expr)


def check_nested(forms, dialects, depth, budget, hard_timeout, extension=None, out=print):
    """Times every form at `depth` in every dialect; returns [(form, dialect, Timing, verdict)]."""
    results = []
    for dialect in dialects:
        timers = {}

        def timer_for(form):
            setup = FORM_SESSIONS.get(form, ((), ""))[0]
            if setup not in timers:
                timers[setup] = ParseTimer(dialect, setup=setup, hard_timeout=hard_timeout, extension=extension)
            return timers[setup]

        try:
            for form, syntax_error in [(f, e) for f in forms for e in (False, True)]:
                form_depth = min(depth, FORM_DEPTHS.get(form, depth))
                t = timer_for(form).measure(nested_sql(form, form_depth, syntax_error))
                slow = t.over(budget)
                known = None if syntax_error else KNOWN_SLOW.get(form)
                if syntax_error:
                    form = form + "!"
                if known:
                    verdict = ("XSLOW" if t.stage == known[0] else "SLOW") if slow else "XPASS"
                else:
                    verdict = "SLOW" if slow else "ok"
                results.append((form, dialect, t, verdict))
                err = f"  ({t.error[:60]})" if t.error else ""
                note = f"  [known {known[0]}: {known[1][:70]}...]" if known else ""
                out(f"{verdict:6} {dialect:13} {form:24} {t.describe()}{err}{note}")
        finally:
            for timer in timers.values():
                timer.close()
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--depth", type=int, default=25)
    ap.add_argument("--budget", type=float, default=DEFAULT_BUDGET, help="seconds per statement (parse or plan)")
    ap.add_argument("--hard-timeout", type=float, default=5.0, help="kill a statement after this many seconds")
    ap.add_argument("--forms", help="comma-separated subset of the forms")
    ap.add_argument("--dialects", default="spark,spark_strict")
    ap.add_argument("--sql", help="time this statement instead of the nested forms")
    ap.add_argument("--list", action="store_true", help="print the forms at depth 2")
    args = ap.parse_args()
    dialects = [d for d in args.dialects.split(",") if d]
    if args.list:
        for form in FORMS:
            print(f"{form:24} {nested_sql(form, 2)}")
        return
    if args.sql:
        status = 0
        for dialect in dialects:
            timer = ParseTimer(dialect, hard_timeout=args.hard_timeout)
            t = timer.measure(args.sql)
            timer.close()
            over = t.over(args.budget)
            status |= over
            print(f"{'SLOW' if over else 'ok':6} {dialect:13} {t.describe()}" + (f"  ({t.error})" if t.error else ""))
        sys.exit(1 if status else 0)
    forms = args.forms.split(",") if args.forms else list(FORMS)
    unknown = [f for f in forms if f not in FORMS]
    if unknown:
        raise SystemExit(f"unknown forms: {', '.join(unknown)} (see --list)")
    print(f"parse budget: depth={args.depth} budget={args.budget}s hard-timeout={args.hard_timeout}s "
          f"extension={extension_path()}", flush=True)
    results = check_nested(forms, dialects, args.depth, args.budget, args.hard_timeout,
                           out=lambda line: print(line, flush=True))
    bad = [r for r in results if r[3] in ("SLOW", "XPASS")]
    counts = {v: sum(1 for r in results if r[3] == v) for v in ("ok", "SLOW", "XSLOW", "XPASS")}
    print("summary: " + " ".join(f"{k}={v}" for k, v in counts.items()))
    for form, dialect, _, verdict in bad:
        hint = "remove its KNOWN_SLOW entry" if verdict == "XPASS" else "over budget"
        print(f"  {verdict} {dialect} {form}: {hint}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
