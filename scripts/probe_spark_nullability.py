"""Measure Spark 3.5.10 expression nullability for the SparkNullable table of the DuckDB Spark dialect.

For every function in test/spark35_functions.txt and every documented example call (test/spark35_function_docs.json
through args_sweep.load_seeds, plus test/fuzz/manual_seeds.sql and a few hand-written seeds for functions without an
example), in spark.sql.ansi.enabled=false and =true:

  base               schema[0].nullable of the call with every argument a NON-nullable column of the example
                     argument's type (a DataFrame built from an RDD with an explicit StructType, nullable=False,
                     registered as a temp view: nothing is constant-folded, and the plan is never executed)
  nullable_if[i]     schema[0].nullable when only argument i is read from a nullable=True copy of the same column
  null_intolerant[i] whether the optimized plan turns the call into a NULL literal when argument i is
                     CAST(NULL AS <type>) and the others are non-nullable columns (the effect of NullPropagation).
                     null_variant_foldable[i] is true when that whole call was foldable (every other argument is a
                     kept literal), so ConstantFolding alone can also explain a NULL literal: read the class's
                     NullIntolerant flag instead.
  class              the analyzed expression's class, the describe file's class, and for RuntimeReplaceable
                     expressions the replacement's class

Arguments Spark requires to be literal/foldable (test/spark35_arg_types.json "constant", lambdas, NULL literals,
non-expressions such as the type in CAST(x AS int), plus any position whose column form fails analysis) keep the
example's text; `kept_literal` records which and why.

Also measured: hand-written operator / CAST / higher-order-function probes, conf probes
(spark.sql.legacy.sizeOfNull=false; ANSI), and GetArrayItem / ElementAt over array(c1, c2).

usage: JAVA_HOME=<jdk17> python scripts/probe_spark_nullability.py [--only f1,f2]   (writes $SPARK_NULLABILITY_OUT, default /tmp)
"""
import json
import os
import re
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path("/home/user/duckdb-spark-dialect")
# full output (not committed); test/golden/spark_nullability.json is its compacted form (see test/test_spark_nullable.py)
OUT_DIR = Path(os.environ.get("SPARK_NULLABILITY_OUT", "/tmp"))
OUT = OUT_DIR / "spark_nullability_probe.json"
SUMMARY = OUT_DIR / "spark_nullability_probe_summary.md"
sys.path[:0] = [str(REPO / "scripts"), str(REPO / "test"), str(REPO / "test" / "fuzz")]
os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")

from extract_spark_arg_types import EXTRA_SEEDS, Spark, paren_text, seq, split_args  # noqa: E402
from args_sweep import NONDETERMINISTIC, TYPE_VALUES, load_seeds  # noqa: E402

FUNCTIONS = [l.strip() for l in (REPO / "test" / "spark35_functions.txt").read_text().splitlines() if l.strip()]
DOCS = json.loads((REPO / "test" / "spark35_function_docs.json").read_text())
DESCRIBE = json.loads((REPO / "test" / "spark35_function_describe.json").read_text())
ARG_TYPES = json.loads((REPO / "test" / "spark35_arg_types.json").read_text())

MODES = {"default": {"spark.sql.ansi.enabled": "false"}, "ansi": {"spark.sql.ansi.enabled": "true"}}
SIZE_MODES = dict(MODES, sizeOfNull_false={"spark.sql.ansi.enabled": "false",
                                           "spark.sql.legacy.sizeOfNull": "false"})
ALL_CONF_KEYS = {"spark.sql.ansi.enabled": "false", "spark.sql.legacy.sizeOfNull": "true"}

# ---------------------------------------------------------------------------------------------------------------
# probe description: a list of parts, each a literal text or a Slot (an argument that becomes a column)


class Slot:
    def __init__(self, text, comma_pos):
        self.text = text.strip()
        self.comma_pos = comma_pos
        self.keep = None  # reason the example's literal is kept, or None
        self.type_sql = None
        self.type_json = None
        self.idx = None


SYM_OPS = {"!", "%", "&", "*", "+", "-", "/", "<", "<=", "<=>", "<>", "=", "==", ">", ">=", "^", "|", "~", "!=", "||"}
WORD_OPS = {"and", "or", "not", "div", "like", "ilike", "in"}
INFIX_ALIAS = {"mod": "%"}  # examples of mod written with the operator
PREFIX_OPS = {"!", "~", "not"}
KEYWORD_FNS = {"cast", "try_cast", "extract", "position", "substring", "substr", "trim", "ltrim", "rtrim", "btrim",
               "overlay"}
OPCHARS = set("<>=!|&")

# seeds for the functions whose documentation has no example (and the CASE forms); ⟨text⟩ marks an argument slot
TEMPLATE_SEEDS = {
    "!=": ["⟨1⟩ != ⟨2⟩"], "<>": ["⟨1⟩ <> ⟨2⟩"], "||": ["⟨'a'⟩ || ⟨'b'⟩"],
    "between": ["⟨2⟩ BETWEEN ⟨1⟩ AND ⟨3⟩"],
    "case": ["CASE ⟨1⟩ WHEN ⟨1⟩ THEN ⟨'a'⟩ ELSE ⟨'b'⟩ END", "CASE ⟨1⟩ WHEN ⟨1⟩ THEN ⟨'a'⟩ END"],
    "when": ["CASE WHEN ⟨true⟩ THEN ⟨1⟩ ELSE ⟨2⟩ END", "CASE WHEN ⟨true⟩ THEN ⟨1⟩ END"],
    "bigint": ["bigint(⟨'1'⟩)"], "binary": ["binary(⟨'a'⟩)"], "boolean": ["boolean(⟨'true'⟩)"],
    "date": ["date(⟨'2024-01-01'⟩)"], "decimal": ["decimal(⟨'1.5'⟩)"], "double": ["double(⟨'1.5'⟩)"],
    "float": ["float(⟨'1.5'⟩)"], "int": ["int(⟨'1'⟩)"], "smallint": ["smallint(⟨'1'⟩)"], "string": ["string(⟨1⟩)"],
    "timestamp": ["timestamp(⟨'2024-01-01 00:00:00'⟩)"], "tinyint": ["tinyint(⟨'1'⟩)"],
}


def scan_top(text):
    """Indexes of text that are at parenthesis depth 0 and outside quotes."""
    depth, quote, out = 0, None, []
    i = 0
    while i < len(text):
        c = text[i]
        if quote:
            if c == "\\":
                i += 2
                continue
            if c == quote:
                quote = None
        elif c in "'\"`":
            quote = c
        elif c in "([":
            depth += 1
        elif c in ")]":
            depth -= 1
        elif depth == 0:
            out.append(i)
        i += 1
    return set(out)


def kw_split(arg):
    """`x AS int` -> (['x', 'int'], [' AS ']): splits at top-level AS/FROM/FOR/IN/PLACING."""
    top = scan_top(arg)
    pieces, seps, last = [], [], 0
    for m in re.finditer(r"\s+(AS|FROM|FOR|IN|PLACING)\s+", arg, re.I):
        if m.start() in top and m.end() - 1 in top:
            pieces.append(arg[last:m.start()])
            seps.append(" " + m.group(1).upper() + " ")
            last = m.end()
    pieces.append(arg[last:])
    return pieces, seps


def parse_template(t):
    parts, n = [], 0
    for i, piece in enumerate(re.split(r"⟨(.*?)⟩", t)):
        if i % 2:
            parts.append(Slot(piece, n))
            n += 1
        elif piece:
            parts.append(piece)
    return parts, n


TOP_CLAUSE = re.compile(r"\b(FROM|WHERE|GROUP\s+BY|HAVING|ORDER\s+BY|LIMIT|WINDOW|CLUSTER\s+BY|SORT\s+BY|"
                        r"DISTRIBUTE\s+BY|UNION)\b", re.I)


def clauses(sql, start):
    """Top-level clause keywords of sql at or after `start`: [(keyword, index)]."""
    top = scan_top(sql)
    return [(re.sub(r"\s+", " ", m.group(1).upper()), m.start()) for m in TOP_CLAUSE.finditer(sql, start)
            if m.start() in top]


def window_tail(sql, end):
    """FILTER (...), IGNORE/RESPECT NULLS, WITHIN GROUP (...), OVER (...) | OVER w right after the call."""
    out, i = "", end
    while True:
        m = re.match(r"\s*(FILTER|WITHIN\s+GROUP|OVER)\s*(?=\()", sql[i:], re.I)
        if m:
            p = paren_text(sql[i + m.end():])
            out += sql[i:i + m.end()] + p
            i += m.end() + len(p)
            continue
        m = re.match(r"\s*(IGNORE\s+NULLS|RESPECT\s+NULLS|OVER\s+\w+)", sql[i:], re.I)
        if m:
            out += sql[i:i + m.end()]
            i += m.end()
            continue
        return out, i


def split_relation(sql, after):
    """(relation text, suffix to keep) of the statement's top-level FROM at or after `after`."""
    cl = clauses(sql, after)
    froms = [i for k, i in cl if k == "FROM"]
    if not froms:
        return None, ""
    f = froms[0]
    rest = [(k, i) for k, i in cl if i > f]
    end = rest[0][1] if rest else len(sql)
    relation = sql[f + 4:end].strip().rstrip(";")
    suffix = ""
    for j, (k, i) in enumerate(rest):
        stop = rest[j + 1][1] if j + 1 < len(rest) else len(sql)
        if k in ("WHERE", "GROUP BY", "WINDOW"):
            suffix += " " + sql[i:stop].strip().rstrip(";")
    return relation, suffix


def parse_call(fn, sql):
    """(parts, arity, relation, suffix) of the first call of fn in sql, or None."""
    sql = sql.strip().rstrip(";")
    if fn in SYM_OPS or fn in WORD_OPS:
        r = parse_infix(fn, sql)
        if r or fn in SYM_OPS:
            return r
    m = re.search(r"(?<![\w.])`?" + re.escape(fn) + r"`?\s*\(", sql, re.I)
    if not m:
        if fn in INFIX_ALIAS:
            return parse_infix(INFIX_ALIAS[fn], sql)
        return None
    paren = m.end() - 1
    call = paren_text(sql[paren:])
    args = split_args(sql[paren:])
    if args is None:
        return None
    tail, end = window_tail(sql, paren + len(call))
    parts = [sql[m.start():paren] + "("]
    for j, a in enumerate(args):
        if j:
            parts.append(", ")
        dm = re.match(r"(DISTINCT|ALL)\s+", a, re.I)
        if dm and j == 0:
            parts.append(dm.group(0))
            a = a[dm.end():]
        nm = re.match(r"\w+\s*=>\s*", a)  # a named argument: `collection => array(10, 20)`
        if nm:
            parts.append(nm.group(0))
            a = a[nm.end():]
        if fn in KEYWORD_FNS:
            pieces, seps = kw_split(a)
        else:
            pieces, seps = [a], []
        for k, p in enumerate(pieces):
            if k:
                parts.append(seps[k - 1])
            parts.append(Slot(p, j))
    parts.append(")" + tail)
    cl = clauses(sql, 0)
    froms = [i for k, i in cl if k == "FROM"]
    if froms and froms[0] < m.start():
        seg_end = min([i for k, i in cl if i > froms[0]] + [len(sql)])
        if m.start() < seg_end:
            relation, suffix = None, ""  # a table function in FROM: measured in its select-list form
        else:
            # the call is in GROUP BY / WHERE (window, session_window): the FROM relation, WHERE kept
            relation, suffix = split_relation(sql, 0)
            suffix = " ".join(x for x in re.split(r"(?=\b(?:WHERE|GROUP\s+BY|WINDOW)\b)", suffix, flags=re.I)
                              if x.strip().upper().startswith("WHERE"))
            suffix = (" " + suffix.strip()) if suffix.strip() else ""
    else:
        relation, suffix = split_relation(sql, end)
    return parts, len(args), relation, suffix


def parse_infix(fn, sql):
    body = re.sub(r"^\s*SELECT\s+", "", sql, flags=re.I)
    if clauses(body, 0):
        return None
    top = scan_top(body)
    if fn in PREFIX_OPS:
        m = re.match(re.escape(fn) + (r"\s+" if fn.isalpha() else r"\s*"), body, re.I)
        if m:
            return [fn.upper() + " " if fn.isalpha() else fn + " ", Slot(body[m.end():], 0)], 1, None, ""
        return None
    if fn.isalpha():
        cands = [m.start() for m in re.finditer(r"\b" + fn + r"\b", body, re.I) if m.start() in top]
    else:
        cands = [i for i in range(1, len(body)) if i in top and body.startswith(fn, i)
                 and body[i - 1] not in OPCHARS and (i + len(fn) >= len(body) or body[i + len(fn)] not in OPCHARS)]
    if not cands:
        return None
    i = cands[0]
    left, right = body[:i].strip(), body[i + len(fn):].strip()
    if not left or not right:
        return None
    if fn == "in":
        items = split_args(right) if right.startswith("(") else None
        if not items:
            return None
        parts = [Slot(left, 0), " IN ("]
        for j, it in enumerate(items):
            parts += ([", "] if j else []) + [Slot(it, j + 1)]
        return parts + [")"], len(items) + 1, None, ""
    tail = ""
    em = [m for m in re.finditer(r"\s+ESCAPE\s+", right, re.I) if m.start() in scan_top(right)]
    if em:
        tail, right = right[em[0].start():], right[:em[0].start()]
    return [Slot(left, 0), f" {fn.upper() if fn.isalpha() else fn} ", Slot(right, 1), tail], 2, None, ""


# ---------------------------------------------------------------------------------------------------------------


class Prober(Spark):
    def __init__(self):
        super().__init__()
        jvm = self.spark._jvm

        def cls(name):
            return jvm.java.lang.Class.forName("org.apache.spark.sql.catalyst.expressions." + name)
        self.literal = cls("Literal")
        self.generate_cls = jvm.java.lang.Class.forName("org.apache.spark.sql.catalyst.plans.logical.Generate")
        self.runtime_replaceable = cls("RuntimeReplaceable")
        self.null_intolerant_cls = cls("package$NullIntolerant")
        self.jss = self.spark._jsparkSession
        self.conf = self.jss.conf()
        self.datatype = jvm.org.apache.spark.sql.types.DataType
        self.cur_conf = {}
        self.set_conf(ALL_CONF_KEYS)
        self.view_n = 0

    def set_conf(self, conf):
        want = dict(ALL_CONF_KEYS, **conf)
        for k, v in want.items():
            if self.cur_conf.get(k) != v:
                self.conf.set(k, v)
                self.cur_conf[k] = v

    def make_view(self, items, relation):
        """Temp view over an RDD (never executed) with the given (name, expr) columns: __n* fields non-nullable,
        __u* fields nullable; with a relation, its own columns too (non-nullable)."""
        sel = ", ".join(f"({e}) AS {n}" for n, e in items)
        sql = f"SELECT *, {sel} FROM {relation}" if relation else f"SELECT {sel}"
        jdf = self.jss.sql(sql)
        schema = json.loads(jdf.schema().json())
        for f in schema["fields"]:
            f["nullable"] = f["name"].startswith("__u")
        st = self.datatype.fromJson(json.dumps(schema))
        ndf = self.jss.createDataFrame(jdf.rdd(), st)
        self.view_n += 1
        name = "__pv"
        ndf.createOrReplaceTempView(name)
        return name, sql

    def type_of(self, expr, relation):
        sql = f"SELECT *, ({expr}) AS __t FROM {relation}" if relation else f"SELECT ({expr}) AS __t"
        jdf = self.jss.sql(sql)
        f = jdf.schema().fields()
        return f[len(f) - 1].dataType()

    def producer(self, plan):
        """The expression computing the plan's first output column (alias/aggregate/window unwrapped)."""
        out = plan.output()
        if out.size() == 0:
            return None
        eid = out.apply(0).exprId()
        queue = [plan]
        while queue:
            node = queue.pop(0)
            for e in seq(node.expressions()):
                if self.alias.isInstance(e) and e.exprId().equals(eid):
                    return self.unwrap(e.child())
            if self.generate_cls.isInstance(node):
                for a in seq(node.generatorOutput()):
                    if a.exprId().equals(eid):
                        return node.generator()
            queue.extend(seq(node.children()))
        return None

    def unwrap(self, e):
        while True:
            if self.alias.isInstance(e):
                e = e.child()
            elif self.window.isInstance(e):
                e = e.windowFunction()
            elif self.agg.isInstance(e):
                e = e.aggregateFunction()
            else:
                return e


def short_err(e):
    text = str(e)
    m = re.search(r"\[([A-Z_]+(?:\.[A-Z_]+)*)\]", text)
    cls = m.group(1) if m else ""
    first = next((l for l in text.splitlines() if l.strip() and not l.startswith(("py4j", "\tat "))), text[:200])
    first = re.sub(r"^.*?(Exception|Error):\s*", "", first)
    return (cls + ": " if cls and cls not in first else "") + first[:300]


class Probe:
    def __init__(self, group, fn, parts, arity, relation=None, suffix="", source="", example="", modes=None, label=""):
        self.group, self.fn, self.parts, self.arity = group, fn, parts, arity
        self.relation, self.suffix, self.source, self.example = relation, suffix, source, example
        self.modes = modes or MODES
        self.label = label
        self.slots = [p for p in parts if isinstance(p, Slot)]
        for i, s in enumerate(self.slots):
            s.idx = i

    def render(self, choice=None, view="__pv", isnull=False):
        """choice: {slot idx: 'u' | 'null'}; other column slots read the non-nullable column."""
        if getattr(self, "verbatim", None):
            return None if isnull else self.verbatim
        choice = choice or {}
        out = []
        for p in self.parts:
            if not isinstance(p, Slot):
                out.append(p)
            elif p.keep:
                out.append(p.text)
            else:
                c = choice.get(p.idx, "n")
                out.append(f"CAST(NULL AS {p.type_sql})" if c == "null" else f"__{c}{p.idx}")
        body = "".join(out)
        if isnull:
            body = f"isnull({body})"
        return "SELECT " + body + f" FROM {view}" + self.suffix

    def call_text(self):
        return "".join(p if isinstance(p, str) else p.text for p in self.parts)


LAMBDA = re.compile(r"->")


def prepare(pr, probe):
    """Decide the kept literals, build the view. Returns an error text or None."""
    const = (ARG_TYPES.get(probe.fn, {}).get("constant", {}) or {}).get(str(probe.arity), {})
    for s in probe.slots:
        if LAMBDA.search(s.text):
            s.keep = "lambda"
        elif s.text == "*" or not s.text:
            s.keep = "star"
        elif str(s.comma_pos) in const and probe.group == "function":
            s.keep = "required " + const[str(s.comma_pos)]["kind"] + " (arg_types: " + const[str(s.comma_pos)]["error"] + ")"
        if s.keep:
            continue
        try:
            dt = pr.type_of(s.text, probe.relation)
        except Exception as e:  # noqa: BLE001
            s.keep = "not a standalone expression (" + short_err(e)[:80] + ")"
            continue
        if dt.typeName() in ("null", "void"):
            s.keep = "NULL literal"
            continue
        s.type_sql = dt.sql()
        s.type_json = dt.json()  # keeps containsNull / valueContainsNull, which the SQL type name drops

    def build():
        items = []
        for s in probe.slots:
            if not s.keep:
                items += [(f"__n{s.idx}", s.text), (f"__u{s.idx}", s.text)]
        if not items:
            items = [("__n_dummy", "1")]
        return pr.make_view(items, probe.relation)

    try:
        _, probe.view_sql = build()
    except Exception as e:  # noqa: BLE001
        return "view: " + short_err(e)

    def analyzes():
        for mode in ("default", "ansi"):
            pr.set_conf(probe.modes[mode] if mode in probe.modes else MODES[mode])
            try:
                pr.jss.sql(probe.render())
                return True
            except Exception:  # noqa: BLE001
                continue
        return False

    if analyzes():
        return None
    # a column where Spark requires a literal: keep the fewest literals that make the call analyze
    free = [s for s in probe.slots if not s.keep]
    for s in free:
        s.keep = "required literal (column form fails analysis)"
        if analyzes():
            _, probe.view_sql = build()
            return None
        s.keep = None
    for s in free:
        if re.match(r"^'", s.text):
            s.keep = "required literal (column form fails analysis; all string literal arguments kept)"
    if analyzes():
        _, probe.view_sql = build()
        return None
    for s in free:
        if re.match(r"^[-+]?[\d.'\"]|^(X|DATE|TIMESTAMP\w*|INTERVAL)\s*'", s.text, re.I):
            s.keep = "required literal (column form fails analysis; all literal arguments kept)"
    if analyzes():
        _, probe.view_sql = build()
        return None
    for s in free:
        s.keep = s.keep or "required literal (column form fails analysis; all arguments kept)"
    if analyzes():
        _, probe.view_sql = build()
        return None
    _, probe.view_sql = build()
    if probe.group == "function" and probe.example:
        # nothing analyzes in the rewritten form (table functions such as range): the example verbatim
        probe.verbatim = probe.example.strip().rstrip(";")
        if analyzes():
            return None
        probe.verbatim = None
    return None


def opt_isnull_false(pr, probe, choice=None):
    """Whether the optimizer folds isnull(<call>) to the literal false (None when that query does not analyze)."""
    sql = probe.render(choice, isnull=True)
    if sql is None:
        return None
    try:
        e = pr.producer(pr.jss.sql(sql).queryExecution().optimizedPlan())
    except Exception:  # noqa: BLE001
        return None
    return bool(e is not None and pr.literal.isInstance(e) and e.value() is False)


def is_null_literal(pr, e):
    return e is not None and pr.literal.isInstance(e) and e.value() is None


def cls_name(e):
    return e.getClass().getName().rsplit(".", 1)[1] if e is not None else None


def measure(pr, probe):
    rec = {"group": probe.group, "function": probe.fn, "arity": probe.arity, "call": probe.call_text(),
           "label": probe.label, "source": probe.source, "example": probe.example,
           "describe_class": describe_class(probe.fn) if probe.group == "function" else None}
    err = prepare(pr, probe)
    rec["view_sql"] = getattr(probe, "view_sql", None)
    rec["view_relation"] = probe.relation
    rec["slots"] = [{"text": s.text, "type": s.type_sql, "type_json": json.loads(s.type_json) if s.type_json else None,
                     "kept_literal": s.keep} for s in probe.slots]
    rec["kept_literal"] = {str(s.idx): s.keep for s in probe.slots if s.keep}
    rec["column_slots"] = [s.idx for s in probe.slots if not s.keep]
    rec["sql"] = probe.render()
    rec["modes"] = {}
    if err:
        rec["error"] = err
        return rec
    cols = [s for s in probe.slots if not s.keep]
    for mode, conf in probe.modes.items():
        pr.set_conf(conf)
        m = {"conf": conf}
        rec["modes"][mode] = m
        try:
            jdf = pr.jss.sql(probe.render())
        except Exception as e:  # noqa: BLE001
            m["error"] = short_err(e)
            continue
        fields = jdf.schema().fields()
        m["base"] = bool(fields[0].nullable())
        m["opt_isnull_false"] = opt_isnull_false(pr, probe)
        m["opt_nullable"] = None if m["opt_isnull_false"] is None else not m["opt_isnull_false"]
        m["opt_isnull_false_if"] = {}
        m["data_type"] = fields[0].dataType().simpleString()
        m["data_type_json"] = json.loads(fields[0].dataType().json())  # inner nullability (containsNull, ...)
        if len(fields) > 1:
            m["all_fields_nullable"] = [bool(f.nullable()) for f in fields]
        try:
            call = pr.producer(jdf.queryExecution().analyzed())
            m["class"] = cls_name(call)
            if call is not None:
                m["class_null_intolerant"] = bool(pr.null_intolerant_cls.isInstance(call))
                m["analyzed_nullable"] = bool(call.nullable())
                if pr.runtime_replaceable.isInstance(call):
                    rep = call.replacement()
                    m["replacement_class"] = cls_name(rep)
                    m["replacement_null_intolerant"] = bool(pr.null_intolerant_cls.isInstance(rep))
        except Exception as e:  # noqa: BLE001
            m["class_error"] = short_err(e)
        m["nullable_if"], m["null_intolerant"], m["null_variant_foldable"], m["variant_errors"] = {}, {}, {}, {}
        for s in cols:
            k = str(s.idx)
            try:
                f0 = pr.jss.sql(probe.render({s.idx: "u"})).schema().fields()[0]
                m["nullable_if"][k] = bool(f0.nullable())
                m["opt_isnull_false_if"][k] = opt_isnull_false(pr, probe, {s.idx: "u"})
                t = json.loads(f0.dataType().json())
                if t != m["data_type_json"]:
                    # the nullable child changes the result's inner nullability (array element, map value, field)
                    m.setdefault("nullable_if_type_json", {})[k] = t
            except Exception as e:  # noqa: BLE001
                m["nullable_if"][k] = None
                m["variant_errors"]["nullable_if_" + k] = short_err(e)
            try:
                ndf = pr.jss.sql(probe.render({s.idx: "null"}))
                try:
                    an = pr.producer(ndf.queryExecution().analyzed())
                    m["null_variant_foldable"][k] = bool(an.foldable()) if an is not None else None
                except Exception:  # noqa: BLE001
                    m["null_variant_foldable"][k] = None
                opt = pr.producer(ndf.queryExecution().optimizedPlan())
                m["null_intolerant"][k] = is_null_literal(pr, opt)
            except Exception as e:  # noqa: BLE001
                m["null_intolerant"][k] = None
                m["variant_errors"]["null_" + k] = short_err(e)
        if not m["variant_errors"]:
            del m["variant_errors"]
    pr.set_conf({})
    return rec


def describe_class(fn):
    d = DESCRIBE.get(fn)
    if d:
        for line in d:
            if line.startswith("Class: "):
                return line[len("Class: "):].strip()
    return DOCS.get(fn, {}).get("class")


# ---------------------------------------------------------------------------------------------------------------
# probes


def function_probes(only=None):
    seeds = [(fn, sql, "docs") for fn, sql in load_seeds(manual=False)]
    seeds += [(fn, ex, "docs") for fn, info in sorted(DOCS.items()) if fn in NONDETERMINISTIC
              for ex in info.get("examples", [])]
    seeds += [(fn, sql, "manual_seeds") for fn, sql in load_seeds(manual=True)[len(load_seeds(manual=False)):]]
    seeds += [(fn, sql, "extract_extra_seed") for fn, sql in EXTRA_SEEDS]
    probes, seen, unparsed = [], set(), defaultdict(list)
    wanted = set(FUNCTIONS)
    for fn, sql, src in seeds:
        if fn not in wanted or (only and fn not in only):
            continue
        parsed = parse_call(fn, sql)
        if not parsed:
            unparsed[fn].append(sql)
            continue
        parts, arity, rel, suffix = parsed
        p = Probe("function", fn, parts, arity, rel, suffix, src, sql)
        key = (fn, arity, p.call_text(), rel)
        if key in seen:
            continue
        seen.add(key)
        if fn in ("size", "cardinality"):
            p.modes = SIZE_MODES
        probes.append(p)
    for fn, temps in TEMPLATE_SEEDS.items():
        if fn not in wanted or (only and fn not in only):
            continue
        for t in temps:
            parts, n = parse_template(t)
            probes.append(Probe("function", fn, parts, n, source="hand_seed", example="SELECT " + t.replace("⟨", "").replace("⟩", "")))
    # functions still without a probe: a call built from the arg_types "ok" types
    have = {p.fn for p in probes}
    order = [k for k in TYPE_VALUES if k != "void"]
    for fn in FUNCTIONS:
        if fn in have or (only and fn not in only):
            continue
        verdicts = ARG_TYPES.get(fn, {}).get("verdicts", {})
        for arity, positions in sorted(verdicts.items()):
            vals = []
            for pos in range(int(arity)):
                v = positions.get(str(pos), {}).get("default", {})
                ok = [t for t in order if v.get(t) == "ok"]
                if not ok:
                    break
                vals.append(TYPE_VALUES[ok[0]])
            else:
                t = fn + "(" + ", ".join(f"⟨{v}⟩" for v in vals) + ")"
                parts, n = parse_template(t)
                probes.append(Probe("function", fn, parts, n, source="arg_types_ok_types",
                                    example="SELECT " + t.replace("⟨", "").replace("⟩", "")))
    return probes, unparsed


def T(group, t, label="", modes=None, fn=None):
    parts, n = parse_template(t)
    return Probe(group, fn or label or t, parts, n, source="hand", example=t.replace("⟨", "").replace("⟩", ""),
                 modes=modes, label=label)


ARR = "⟨array(1, 2)⟩"
ARRN = "⟨array(1, CAST(NULL AS INT))⟩"
ARR_EL = "array(⟨1⟩, ⟨2⟩)"
MAP = "⟨map('a', 1)⟩"
MAPN = "⟨map('a', CAST(NULL AS INT))⟩"
MAP_EL = "map(⟨'a'⟩, ⟨1⟩)"


def hand_probes():
    ps = []
    for op in ["+", "-", "*", "/", "%", "div"]:
        ps.append(T("operator", f"⟨7⟩ {op} ⟨2⟩", fn=op))
    for op in ["+", "-", "*", "/", "%"]:
        ps.append(T("operator", f"⟨7.5D⟩ {op} ⟨2.0D⟩", fn=op, label="double"))
        ps.append(T("operator", f"⟨CAST(7.5 AS DECIMAL(10,2))⟩ {op} ⟨CAST(2 AS DECIMAL(10,2))⟩", fn=op, label="decimal"))
    ps.append(T("operator", "⟨DATE'2024-01-15'⟩ - ⟨DATE'2024-01-01'⟩", fn="-", label="date-date"))
    ps.append(T("operator", "-⟨7⟩", fn="unary -"))
    for op in ["<", "<=", "=", "<=>", "<>", ">", ">=", "==", "!="]:
        ps.append(T("operator", f"⟨1⟩ {op} ⟨2⟩", fn=op))
    ps.append(T("operator", "⟨'a'⟩ < ⟨'b'⟩", fn="<", label="string"))
    for op in ["AND", "OR"]:
        ps.append(T("operator", f"⟨true⟩ {op} ⟨false⟩", fn=op.lower()))
    ps.append(T("operator", "NOT ⟨true⟩", fn="not"))
    ps.append(T("operator", "⟨1⟩ IN (⟨2⟩, ⟨3⟩)", fn="in", label="column list"))
    ps.append(T("operator", "⟨1⟩ IN (2, 3)", fn="in", label="literal list"))
    ps.append(T("operator", "⟨1⟩ NOT IN (⟨2⟩, ⟨3⟩)", fn="not in"))
    ps.append(T("operator", "⟨1⟩ IS NULL", fn="is null"))
    ps.append(T("operator", "⟨1⟩ IS NOT NULL", fn="is not null"))
    ps.append(T("operator", "⟨'a'⟩ || ⟨'b'⟩", fn="||"))
    ps.append(T("operator", "⟨array(1)⟩ || ⟨array(2)⟩", fn="||", label="arrays"))
    ps.append(T("operator", "⟨2⟩ BETWEEN ⟨1⟩ AND ⟨3⟩", fn="between"))
    ps.append(T("operator", "⟨'abc'⟩ LIKE ⟨'a%'⟩", fn="like"))
    ps.append(T("operator", "CASE WHEN ⟨true⟩ THEN ⟨1⟩ ELSE ⟨2⟩ END", fn="case when", label="with else"))
    ps.append(T("operator", "CASE WHEN ⟨true⟩ THEN ⟨1⟩ END", fn="case when", label="without else"))
    ps.append(T("operator", "CASE WHEN ⟨true⟩ THEN ⟨1⟩ WHEN ⟨false⟩ THEN ⟨2⟩ ELSE ⟨3⟩ END", fn="case when", label="two branches"))
    ps.append(T("operator", "CASE ⟨1⟩ WHEN ⟨1⟩ THEN ⟨'a'⟩ ELSE ⟨'b'⟩ END", fn="case value", label="with else"))
    ps.append(T("operator", "CASE ⟨1⟩ WHEN ⟨1⟩ THEN ⟨'a'⟩ END", fn="case value", label="without else"))
    ps.append(T("operator", "IF(⟨true⟩, ⟨1⟩, ⟨2⟩)", fn="if"))
    ps.append(T("operator", "COALESCE(⟨1⟩, ⟨2⟩)", fn="coalesce"))
    ps.append(T("operator", "COALESCE(⟨1⟩, ⟨2⟩, ⟨3⟩)", fn="coalesce", label="3 args"))
    ps.append(T("operator", "NULLIF(⟨1⟩, ⟨2⟩)", fn="nullif"))
    ps.append(T("operator", "NVL(⟨1⟩, ⟨2⟩)", fn="nvl"))
    ps.append(T("operator", "NVL2(⟨1⟩, ⟨2⟩, ⟨3⟩)", fn="nvl2"))
    casts = [("string->int", "⟨'42'⟩", "INT"), ("string->bigint", "⟨'42'⟩", "BIGINT"),
             ("string->double", "⟨'4.5'⟩", "DOUBLE"), ("string->decimal(5,2)", "⟨'4.5'⟩", "DECIMAL(5,2)"),
             ("string->date", "⟨'2024-01-15'⟩", "DATE"), ("string->timestamp", "⟨'2024-01-15 10:00:00'⟩", "TIMESTAMP"),
             ("string->boolean", "⟨'true'⟩", "BOOLEAN"), ("string->binary", "⟨'ab'⟩", "BINARY"),
             ("string->string", "⟨'ab'⟩", "STRING"),
             ("int->string", "⟨42⟩", "STRING"), ("int->bigint", "⟨42⟩", "BIGINT"), ("int->smallint", "⟨42⟩", "SMALLINT"),
             ("int->tinyint", "⟨42⟩", "TINYINT"), ("int->double", "⟨42⟩", "DOUBLE"), ("int->decimal(5,2)", "⟨42⟩", "DECIMAL(5,2)"),
             ("int->decimal(2,0) overflow-able", "⟨420⟩", "DECIMAL(2,0)"),
             ("int->boolean", "⟨42⟩", "BOOLEAN"), ("int->timestamp", "⟨42⟩", "TIMESTAMP"),
             ("bigint->int", "⟨CAST(5 AS BIGINT)⟩", "INT"), ("double->int", "⟨2.5D⟩", "INT"),
             ("double->bigint", "⟨2.5D⟩", "BIGINT"), ("double->float", "⟨2.5D⟩", "FLOAT"),
             ("double->decimal(5,2)", "⟨2.5D⟩", "DECIMAL(5,2)"), ("double->string", "⟨2.5D⟩", "STRING"),
             ("decimal(10,2)->decimal(5,2) overflow", "⟨CAST(12345.67 AS DECIMAL(10,2))⟩", "DECIMAL(5,2)"),
             ("decimal(5,2)->decimal(10,2) widening", "⟨CAST(1.5 AS DECIMAL(5,2))⟩", "DECIMAL(10,2)"),
             ("decimal(10,2)->int", "⟨CAST(12345.67 AS DECIMAL(10,2))⟩", "INT"),
             ("decimal(10,2)->double", "⟨CAST(12345.67 AS DECIMAL(10,2))⟩", "DOUBLE"),
             ("date->timestamp", "⟨DATE'2024-01-15'⟩", "TIMESTAMP"), ("date->string", "⟨DATE'2024-01-15'⟩", "STRING"),
             ("timestamp->date", "⟨TIMESTAMP'2024-01-15 10:00:00'⟩", "DATE"),
             ("timestamp->bigint", "⟨TIMESTAMP'2024-01-15 10:00:00'⟩", "BIGINT"),
             ("timestamp->string", "⟨TIMESTAMP'2024-01-15 10:00:00'⟩", "STRING"),
             ("boolean->int", "⟨true⟩", "INT"), ("binary->string", "⟨X'41'⟩", "STRING"),
             ("array<int>->array<string>", "⟨array(1, 2)⟩", "ARRAY<STRING>"),
             ("array<string>->array<int>", "⟨array('1', 'x')⟩", "ARRAY<INT>"),
             ("map<string,int>->map<string,string>", "⟨map('a', 1)⟩", "MAP<STRING,STRING>"),
             ("struct->struct<string>", "⟨named_struct('a', 1)⟩", "STRUCT<a: STRING>")]
    for label, src, to in casts:
        ps.append(T("cast", f"CAST({src} AS {to})", fn="cast", label=label))
    for label, src, to in [("string->int", "⟨'42'⟩", "INT"), ("string->date", "⟨'2024-01-15'⟩", "DATE"),
                           ("int->string", "⟨42⟩", "STRING"), ("double->decimal(5,2)", "⟨2.5D⟩", "DECIMAL(5,2)"),
                           ("decimal overflow", "⟨CAST(12345.67 AS DECIMAL(10,2))⟩", "DECIMAL(5,2)"),
                           ("int->bigint", "⟨42⟩", "BIGINT"), ("string->string", "⟨'ab'⟩", "STRING")]:
        ps.append(T("cast", f"try_cast({src} AS {to})", fn="try_cast", label=label))
    # higher-order functions
    arrays = [("array non-null elements", ARR), ("array nullable elements", ARRN), ("array(c1, c2)", ARR_EL)]
    maps = [("map non-null values", MAP), ("map nullable values", MAPN), ("map(k, v)", MAP_EL)]
    hof_a = [("filter", "filter({A}, x -> x > 1)"), ("transform", "transform({A}, x -> x + 1)"),
             ("transform", "transform({A}, x -> IF(x > 1, x, NULL))", "lambda may return NULL"),
             ("transform", "transform({A}, (x, i) -> x + i)", "with index"),
             ("exists", "exists({A}, x -> x > 1)"), ("forall", "forall({A}, x -> x > 1)"),
             ("aggregate", "aggregate({A}, 0, (acc, x) -> acc + x)"),
             ("aggregate", "aggregate({A}, ⟨0⟩, (acc, x) -> acc + x)", "start as column"),
             ("aggregate", "aggregate({A}, 0, (acc, x) -> acc + x, acc -> acc * 2)", "with finish"),
             ("array_sort", "array_sort({A}, (l, r) -> CASE WHEN l < r THEN -1 WHEN l > r THEN 1 ELSE 0 END)"),
             ("array_sort", "array_sort({A})", "no lambda"),
             ("zip_with", "zip_with({A}, {A}, (a, b) -> a + b)"),
             ("zip_with", "zip_with({A}, ⟨array(1, 2, 3)⟩, (a, b) -> a + b)", "different lengths")]
    for item in hof_a:
        fn, t = item[0], item[1]
        extra = item[2] if len(item) > 2 else ""
        for lab, a in arrays:
            ps.append(T("hof", t.replace("{A}", a), fn=fn, label=", ".join(x for x in (lab, extra) if x)))
    hof_m = [("map_filter", "map_filter({M}, (k, v) -> v > 0)"), ("transform_keys", "transform_keys({M}, (k, v) -> k || 'x')"),
             ("transform_values", "transform_values({M}, (k, v) -> v + 1)"),
             ("map_zip_with", "map_zip_with({M}, {M}, (k, v1, v2) -> v1 + v2)")]
    for fn, t in hof_m:
        for lab, m in maps:
            ps.append(T("hof", t.replace("{M}", m), fn=fn, label=lab))
    return ps


def conf_probes():
    ps = []
    for fn in ("size", "cardinality"):
        for lab, a in [("array", ARR), ("map", MAP), ("array(c1, c2)", ARR_EL)]:
            ps.append(T("conf", f"{fn}({a})", fn=fn, label=lab, modes=SIZE_MODES))
    items = [("element_at", "element_at(⟨array(1, 2)⟩, ⟨1⟩)", "array, column index"),
             ("element_at", "element_at(⟨array(1, 2)⟩, 1)", "array, literal index"),
             ("element_at", "element_at(⟨map('a', 1)⟩, ⟨'a'⟩)", "map, column key"),
             ("element_at", "element_at(⟨map('a', 1)⟩, 'a')", "map, literal key"),
             ("try_element_at", "try_element_at(⟨array(1, 2)⟩, ⟨1⟩)", "array"),
             ("try_element_at", "try_element_at(⟨map('a', 1)⟩, ⟨'a'⟩)", "map"),
             ("try_add", "try_add(⟨7⟩, ⟨2⟩)", ""), ("try_subtract", "try_subtract(⟨7⟩, ⟨2⟩)", ""),
             ("try_multiply", "try_multiply(⟨7⟩, ⟨2⟩)", ""), ("try_divide", "try_divide(⟨7⟩, ⟨2⟩)", ""),
             ("try_divide", "try_divide(⟨7.5D⟩, ⟨2.0D⟩)", "double"),
             ("/", "⟨7⟩ / ⟨2⟩", "int"), ("/", "⟨7.5D⟩ / ⟨2.0D⟩", "double"),
             ("/", "⟨CAST(7.5 AS DECIMAL(10,2))⟩ / ⟨CAST(2 AS DECIMAL(10,2))⟩", "decimal"),
             ("%", "⟨7⟩ % ⟨2⟩", "int"), ("%", "⟨7.5D⟩ % ⟨2.0D⟩", "double"),
             ("div", "⟨7⟩ div ⟨2⟩", "int"), ("div", "⟨CAST(7 AS BIGINT)⟩ div ⟨CAST(2 AS BIGINT)⟩", "bigint"),
             ("pmod", "pmod(⟨7⟩, ⟨2⟩)", "int"), ("pmod", "pmod(⟨7.5D⟩, ⟨2.0D⟩)", "double"),
             ("cast", "CAST(⟨'42'⟩ AS INT)", "string->int"),
             ("arr[i]", "⟨array(1, 2)⟩[⟨0⟩]", "column index"), ("arr[i]", "⟨array(1, 2)⟩[0]", "literal index"),
             ("arr[i]", "⟨array(1, CAST(NULL AS INT))⟩[0]", "nullable elements, literal index"),
             ("map[k]", "⟨map('a', 1)⟩[⟨'a'⟩]", "column key"), ("map[k]", "⟨map('a', 1)⟩['a']", "literal key")]
    for fn, t, lab in items:
        ps.append(T("conf", t, fn=fn, label=lab))
    return ps


def array_ctor_probes():
    return [T("array_ctor", t, fn=fn, label=lab) for fn, t, lab in [
        ("arr[i]", "array(⟨1⟩, ⟨2⟩)[0]", "array(c1, c2)[0]"),
        ("arr[i]", "array(⟨1⟩, ⟨2⟩)[5]", "array(c1, c2)[5]"),
        ("arr[i]", "array(⟨1⟩, ⟨2⟩)[⟨0⟩]", "array(c1, c2)[i]"),
        ("element_at", "element_at(array(⟨1⟩, ⟨2⟩), 1)", "element_at(array(c1, c2), 1)"),
        ("element_at", "element_at(array(⟨1⟩, ⟨2⟩), 5)", "element_at(array(c1, c2), 5)"),
        ("element_at", "element_at(array(⟨1⟩, ⟨2⟩), -1)", "element_at(array(c1, c2), -1)"),
        ("element_at", "element_at(array(⟨1⟩, ⟨2⟩), ⟨1⟩)", "element_at(array(c1, c2), i)"),
        ("try_element_at", "try_element_at(array(⟨1⟩, ⟨2⟩), 1)", "try_element_at(array(c1, c2), 1)"),
        ("map[k]", "map(⟨'a'⟩, ⟨1⟩)['a']", "map(k, v)['a']"),
        ("element_at", "element_at(map(⟨'a'⟩, ⟨1⟩), 'a')", "element_at(map(k, v), 'a')"),
    ]]


# ---------------------------------------------------------------------------------------------------------------
# summary


def mode_view(rec, mode, key):
    m = rec["modes"].get(mode, {})
    return m.get(key)


def summarize(records, unparsed, elapsed):
    fn_recs = [r for r in records if r["group"] == "function"]
    lines = ["# Spark 3.5.10 nullability probe", "",
             f"Generated by probe_nullability.py in {elapsed / 60:.1f} min. JSON: {OUT}", ""]
    groups = Counter(r["group"] for r in records)
    ok = lambda r, mode: "base" in r["modes"].get(mode, {})  # noqa: E731
    amb = sum(1 for r in records for m in r["modes"].values() for k, v in (m.get("null_variant_foldable") or {}).items()
              if v and m.get("null_intolerant", {}).get(k))
    lines += ["## Method notes", "",
              "- Each record has its own temp view `__pv` built with createDataFrame(<RDD>, StructType): `__n<i>` "
              "fields nullable=false, `__u<i>` nullable=true copies of the same value (one view holds both), plus the "
              "example's FROM-relation columns (non-nullable). The plan is never executed.",
              "- Types in parentheses are the SQL names of the column arguments; they drop inner nullability "
              "(containsNull); `slots[].type_json` and `modes.*.data_type_json` keep it, and "
              "`nullable_if_type_json` lists variants where a nullable child changes the result's inner nullability.",
              f"- null_intolerant is read from the optimized plan. In {amb} (record, mode, argument) cases the NULL "
              "variant was foldable as a whole (every other argument a kept literal), so ConstantFolding alone can "
              "explain the NULL literal; `null_variant_foldable` flags them and `class_null_intolerant` / "
              "`replacement_null_intolerant` give the class's NullIntolerant trait.",
              "- Table functions (range, sql_keywords) are measured verbatim from their example; window()/"
              "session_window() are rewritten by the analyzer (class CreateNamedStruct or none).", ""]
    lines += ["## Counts", "",
              f"- records: {len(records)} ({', '.join(f'{g}: {n}' for g, n in sorted(groups.items()))})",
              f"- functions in spark35_functions.txt: {len(FUNCTIONS)}; with at least one function record: "
              f"{len({r['function'] for r in fn_recs})}; with a measured base in some mode: "
              f"{len({r['function'] for r in fn_recs if ok(r, 'default') or ok(r, 'ansi')})}",
              f"- function records measured in default mode: {sum(ok(r, 'default') for r in fn_recs)}, "
              f"in ANSI mode: {sum(ok(r, 'ansi') for r in fn_recs)}; with an analysis error in default: "
              f"{sum('error' in r['modes'].get('default', {}) for r in fn_recs)}, in ANSI: "
              f"{sum('error' in r['modes'].get('ansi', {}) for r in fn_recs)}",
              f"- function records with kept literal arguments: {sum(bool(r['kept_literal']) for r in fn_recs)}; "
              f"with no column argument at all: {sum(not r['column_slots'] for r in fn_recs)}",
              f"- function records with a probe-construction error: {sum('error' in r for r in fn_recs)}", ""]
    # unprobed
    measured = {r["function"] for r in fn_recs if ok(r, "default") or ok(r, "ansi")}
    lines += ["## Functions that could not be probed", ""]
    if not set(FUNCTIONS) - measured:
        errs = sum(1 for r in fn_recs for m in r["modes"].values() if "error" in m) + sum("error" in r for r in fn_recs)
        lines.append("None: every function has at least one record with a measured base." +
                     (" Records with an analysis error in some mode:" if errs else
                      " No function record has an analysis error in either mode."))
        for r in fn_recs:
            for mode, m in r["modes"].items():
                if "error" in m:
                    lines.append(f"- `{r['function']}` {call_of_rec(r)} [{mode}]: {m['error'][:160]}")
            if "error" in r:
                lines.append(f"- `{r['function']}` {call_of_rec(r)}: {r['error'][:160]}")
    for fn in FUNCTIONS:
        if fn in measured:
            continue
        rs = [r for r in fn_recs if r["function"] == fn]
        if not rs:
            why = "no example could be parsed into a call" + (f" ({unparsed[fn][0][:80]})" if unparsed.get(fn) else
                                                               " (no example, no arg_types verdicts)")
        else:
            errs = {r.get("error") or r["modes"].get("default", {}).get("error") or
                    r["modes"].get("ansi", {}).get("error") for r in rs}
            why = "; ".join(sorted(str(e)[:160] for e in errs))
        lines.append(f"- `{fn}`: {why}")
    partial = sorted({r["function"] for r in fn_recs if r["function"] in measured and not r["column_slots"]}
                     - {r["function"] for r in fn_recs if r["column_slots"] and (ok(r, "default") or ok(r, "ansi"))})
    lines += ["", "Functions measured only with all-literal arguments (no column slot, so nullable_if/null_intolerant "
              "are empty): " + (", ".join(f"`{f}`" for f in partial) or "none"), ""]
    # mode differences
    lines += ["## Differences between ANSI off and on", "",
              "Per record: `base`, `nullable_if`, `null_intolerant` (default -> ansi). Errors in one mode only are "
              "listed separately.", ""]
    for r in records:
        d, a = r["modes"].get("default", {}), r["modes"].get("ansi", {})
        diffs = []
        if "base" in d and "base" in a:
            for key in ("base", "nullable_if", "null_intolerant"):
                if d.get(key) != a.get(key):
                    diffs.append(f"{key} {fmt(d.get(key))} -> {fmt(a.get(key))}")
        elif ("base" in d) != ("base" in a):
            diffs.append("only " + ("default" if "base" in d else "ansi") + " analyzes: " +
                         str(d.get("error") or a.get("error"))[:120])
        if diffs:
            lines.append(f"- [{r['group']}] `{r['function']}` " + call_of_rec(r)
                         + (f" ({r['label']})" if r["label"] else "") + ": " + "; ".join(diffs))
    # other conf modes
    lines += ["", "## Conf probes other than ANSI (spark.sql.legacy.sizeOfNull=false)", ""]
    for r in records:
        if "sizeOfNull_false" in r["modes"]:
            d, s = r["modes"].get("default", {}), r["modes"]["sizeOfNull_false"]
            lines.append(f"- [{r['group']}] {call_of_rec(r)}: default base={fmt(d.get('base'))} "
                         f"nullable_if={fmt(d.get('nullable_if'))} null_intolerant={fmt(d.get('null_intolerant'))}; "
                         f"sizeOfNull=false base={fmt(s.get('base'))} nullable_if={fmt(s.get('nullable_if'))} "
                         f"null_intolerant={fmt(s.get('null_intolerant'))}")
    # base true
    lines += ["", "## Records whose base is true (nullable with non-null inputs)", "",
              "Mode(s) in brackets. Grouped per function; the call text follows.", ""]
    per_fn = defaultdict(list)
    for r in records:
        modes = [m for m in r["modes"] if r["modes"][m].get("base") is True]
        if modes:
            per_fn[(r["group"], r["function"])].append(
                call_of_rec(r) + f" [{','.join(modes)}]")
    for (g, fn), calls in sorted(per_fn.items()):
        lines.append(f"- [{g}] `{fn}`: " + "; ".join(calls))
    return "\n".join(lines) + "\n"


def call_of_rec(r):
    text = r["sql"][7:].split(" FROM __pv")[0]
    types = [s["type"] for s in r.get("slots", []) if not s.get("kept_literal")]
    return f"`{text}`" + (f" ({', '.join(t or '?' for t in types)})" if types else "")


def fmt(v):
    if isinstance(v, dict):
        return "{" + ",".join(f"{k}:{'T' if x is True else 'F' if x is False else '?'}" for k, x in v.items()) + "}"
    return {True: "T", False: "F", None: "?"}.get(v, str(v))


def main():
    only = None
    for a in sys.argv[1:]:
        if a.startswith("--only="):
            only = set(a.split("=", 1)[1].split(","))
    start = time.time()
    pr = Prober()
    probes, unparsed = function_probes(only)
    if not only:
        probes += hand_probes() + conf_probes() + array_ctor_probes()
    print(f"{len(probes)} probes", flush=True)
    records, seen = [], set()
    for i, p in enumerate(probes):
        try:
            rec = measure(pr, p)
            key = (rec["group"], rec["function"], rec["arity"], rec["sql"], rec["label"],
                   json.dumps([s["type_json"] for s in rec["slots"]]))
            if key in seen:
                continue  # the same call over the same types from another example
            seen.add(key)
            records.append(rec)
        except Exception as e:  # noqa: BLE001 - keep going: one record with the error
            records.append({"group": p.group, "function": p.fn, "arity": p.arity, "call": p.call_text(),
                            "label": p.label, "source": p.source, "example": p.example, "error": "probe: " + short_err(e),
                            "modes": {}, "kept_literal": {}, "column_slots": [], "sql": p.example})
        if i % 50 == 49:
            print(f"  {i + 1}/{len(probes)} {time.time() - start:.0f}s", flush=True)
    elapsed = time.time() - start
    suffix = ".only" if only else ""
    out = OUT.with_suffix(suffix + ".json") if only else OUT
    out.write_text(json.dumps({"spark_version": pr.spark.version, "generated_by": str(Path(__file__).resolve()),
                               "unparsed_examples": unparsed, "records": records}, indent=1) + "\n")
    summary = summarize(records, unparsed, elapsed)
    (SUMMARY.with_suffix(".only.md") if only else SUMMARY).write_text(summary)
    print(f"wrote {out} ({len(records)} records) in {elapsed:.0f}s")
    pr.spark.stop()


if __name__ == "__main__":
    main()
