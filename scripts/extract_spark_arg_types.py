"""Write test/spark35_arg_types.json: for every Spark 3.5 function and argument position, the input type its
expression class declares (`ExpectsInputTypes.inputTypes`) and whether the analyzer casts to it implicitly
(`ImplicitCastInputTypes`), read from Spark's own expression classes through a live session; and for every function,
whether its expression is foldable when its arguments are (`Expression.foldable`, a property of the class).

For each documented example of a function (test/spark35_function_docs.json, the seeds of args_sweep.py) the example
is analyzed in Spark and every argument of the call is followed to the expression that consumes it: the function's
own expression or, for a RuntimeReplaceable function that inherits its analysis rules from its replacement
(`nvl`, `date_part`, ...), the expression in the replacement. The position of the argument among that expression's
children gives the declared type (`inputTypes(i)`). A type that depends on the other arguments (`array_contains`:
`array<int>, int`) is found by analyzing the statements of the C6 matrix too (test/cases/types/c6_function_args.sql,
which replace each argument by a value of every type) and is marked `"dynamic"`: the check does not use it.

Needs pyspark 3.5.10 on Java 17 (like test/make_golden.py). scripts/gen_arg_type_rules.py turns the file into
src/spark_arg_types.inc.

usage: python scripts/extract_spark_arg_types.py [--quick | --foldable-only]
       (--quick: the documented examples only; --foldable-only: add the zero-argument foldability answers to the file)
"""
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "test" / "fuzz"))
from args_sweep import TYPE_VALUES, TYPES_CASE_FILE, load_seeds  # noqa: E402
from harness import load_cases  # noqa: E402

OUT = Path(os.environ.get("SPARK_ARG_TYPES_OUT", ROOT / "test" / "spark35_arg_types.json"))

# Spark's abstract input types, by the class name of their companion object
ABSTRACT = {"NumericType$": "numeric", "IntegralType$": "integral", "DecimalType$": "decimal",
            "AnyTimestampType$": "any_timestamp", "AnyDataType$": "any", "ArrayType$": "array", "MapType$": "map",
            "StructType$": "struct", "DayTimeIntervalType$": "interval_dt", "YearMonthIntervalType$": "interval_ym",
            "FractionalType$": "fractional"}


class Spark:
    def __init__(self):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        from pyspark.sql import SparkSession
        self.spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
                      .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        self.spark.sparkContext.setLogLevel("ERROR")
        jvm = self.spark._jvm

        def cls(name):
            return jvm.java.lang.Class.forName("org.apache.spark.sql.catalyst.expressions." + name)
        self.expects, self.implicit = cls("ExpectsInputTypes"), cls("ImplicitCastInputTypes")
        self.inherit, self.cast, self.alias = cls("InheritAnalysisRules"), cls("Cast"), cls("Alias")
        self.agg = cls("aggregate.AggregateExpression")
        self.window = cls("WindowExpression")
        self.binary_operator = cls("BinaryOperator")
        self.attribute = cls("AttributeReference")
        self.parser = self.spark._jsparkSession.sessionState().sqlParser()

    def analyzed(self, sql):
        try:
            return self.spark._jsparkSession.sql(sql).queryExecution().analyzed()
        except Exception:  # noqa: BLE001 - Spark rejects the statement: nothing to learn from it
            return None


def seq(s):
    return [s.apply(i) for i in range(s.size())]


def type_spec(spark, t):
    """Spark's AbstractDataType as the check's spec text: `int`, `numeric`, `(string|binary)`, `array<double>`."""
    name = t.getClass().getName().rsplit(".", 1)[1]
    if name == "TypeCollection":
        field = t.getClass().getDeclaredField("org$apache$spark$sql$types$TypeCollection$$types")
        field.setAccessible(True)
        return "(" + "|".join(type_spec(spark, x) for x in seq(field.get(t))) + ")"
    if name in ABSTRACT:
        return ABSTRACT[name]
    if name == "ArrayType":
        # an array whose elements must not be NULL (containsNull false) is array!<...>
        return ("array<" if t.containsNull() else "array!<") + type_spec(spark, t.elementType()) + ">"
    return t.simpleString()


def strip(spark, e):
    while spark.cast.isInstance(e) or spark.alias.isInstance(e):
        e = e.child()
    return e


def walk_plan(spark, plan, out):
    for e in seq(plan.expressions()):
        nodes(spark, e, out)
    for c in seq(plan.children()):
        walk_plan(spark, c, out)


def nodes(spark, e, out):
    """Every expression under e, including the parameters of RuntimeReplaceable expressions."""
    out.append(e)
    for c in seq(e.children()):
        nodes(spark, c, out)
    if spark.inherit.isInstance(e):
        for p in seq(e.parameters()):
            nodes(spark, p, out)


def call_of(spark, plan, fn):
    """The expression of the select list's first item (the documented call), without alias and aggregate wrapper."""
    exprs = seq(plan.expressions())
    while not exprs and plan.children().size() == 1:
        plan = plan.children().apply(0)
        exprs = seq(plan.expressions())
    for e in exprs:
        e = strip(spark, e)
        if spark.window.isInstance(e):
            e = e.windowFunction()
        if spark.agg.isInstance(e):
            e = e.aggregateFunction()
        return e
    return None


def split_args(text):
    """The top-level arguments of the call that starts at text[0] == '('."""
    depth, quote, start, args = 0, None, 1, []
    for i, c in enumerate(text):
        if quote:
            if c == "\\":
                continue
            if c == quote:
                quote = None
        elif c in "'\"`":
            quote = c
        elif c in "([":
            depth += 1
        elif c in ")]":
            depth -= 1
            if depth == 0:
                if text[start:i].strip():
                    args.append(text[start:i].strip())
                return args
        elif c == "," and depth == 1:
            args.append(text[start:i].strip())
            start = i + 1
    return None


def error_of(spark, sql):
    """None when Spark analyzes sql, else (error class, message)."""
    try:
        spark.spark._jsparkSession.sql(sql)
        return None
    except Exception as e:  # noqa: BLE001
        text = str(e)
        cls = None
        try:
            cls = e.getErrorClass()
        except Exception:  # noqa: BLE001 - not a Spark error with a class
            pass
        if not cls:
            m = re.search(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", text)
            cls = m.group(1) if m else ""
        return (cls, text)


FOLDABLE_ERROR = re.compile(r"foldable|literal", re.I)


def probe_foldable(spark, fn, sql, start, args, record):
    """Which arguments Spark requires to be foldable (a scalar subquery is rejected) or literal (a foldable
    coalesce(arg, arg) is rejected too): the statement with that argument replaced is analyzed."""
    if error_of(spark, sql) is not None:
        return
    head = sql[:start]
    for pos, arg in enumerate(args):
        if "->" in arg or arg == "*":
            continue
        def call(replacement):
            rest = args[:pos] + [replacement] + args[pos + 1:]
            return head + "(" + ", ".join(rest) + ")" + tail
        tail = sql[start + len(paren_text(sql[start:])):]
        err = error_of(spark, call(f"(SELECT {arg})"))
        if err is None or not (FOLDABLE_ERROR.search(err[1]) or err[0].startswith("DATATYPE_MISMATCH")):
            continue
        literal = error_of(spark, call(f"coalesce({arg}, {arg})"))
        kind = "literal" if literal is not None and literal[0] == err[0] else "foldable"
        record.fold_arg(fn, len(args), pos, kind, err[0])


def paren_text(text):
    """text[0] == '(': the text up to its closing parenthesis, included."""
    depth, quote = 0, None
    for i, c in enumerate(text):
        if quote:
            if c == quote:
                quote = None
        elif c in "'\"`":
            quote = c
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return text[:i + 1]
    return text


def depends_on_children(spark, node, i, spec):
    """Whether the declared type of child i is computed from the children's types (ArrayContains, ArrayUnion, ...):
    inputTypes is read again with every child replaced by a NULL of another type."""
    jvm = spark.spark._jvm
    types = jvm.org.apache.spark.sql.types.DataTypes
    literal = jvm.org.apache.spark.sql.catalyst.expressions.Literal
    for other in (types.BinaryType, types.BooleanType):
        kids = []
        for kid in seq(node.children()):
            name = kid.dataType().getClass().getSimpleName()
            t = other
            if name == "ArrayType":
                t = types.createArrayType(other)
            elif name == "MapType":
                t = types.createMapType(other, other)
            kids.append(literal.create(None, t))
        java_list = jvm.java.util.ArrayList()
        for k in kids:
            java_list.add(k)
        try:
            changed = node.withNewChildren(jvm.scala.collection.JavaConverters.asScalaBuffer(java_list).toSeq())
            if type_spec(spark, seq(changed.inputTypes())[i]) != spec:
                return True
        except Exception:  # noqa: BLE001 - the expression cannot be built from these children: no evidence
            continue
    return False


def probe_types(spark, sql, start, args, pos):
    """Spark's verdict for the call with argument `pos` replaced by a value of every type of args_sweep's matrix, with
    ANSI off and on: {"default" | "ansi": {type: "ok" | error class}}. Only analysis is run."""
    head = sql[:start]
    tail = sql[start + len(paren_text(sql[start:])):]
    out = {}
    conf = spark.spark._jsparkSession.conf()
    for mode, ansi in (("default", "false"), ("ansi", "true")):
        conf.set("spark.sql.ansi.enabled", ansi)
        out[mode] = {}
        for tname, value in TYPE_VALUES.items():
            rest = args[:pos] + [value] + args[pos + 1:]
            err = error_of(spark, head + "(" + ", ".join(rest) + ")" + tail)
            out[mode][tname] = "ok" if err is None else err[0]
    conf.set("spark.sql.ansi.enabled", "false")
    return out


def examine(spark, fn, sql, record):
    """Record the declared input type of each argument of the first call of fn in sql."""
    m = re.search(r"(?<![\w.])" + re.escape(fn) + r"\s*\(", sql, re.I)
    if not m or not re.fullmatch(r"[a-z_][a-z_0-9]*", fn):
        return
    args = split_args(sql[m.end() - 1:])
    if record.seeding and args:
        probe_foldable(spark, fn, sql, m.end() - 1, args, record)
    plan = spark.analyzed(sql)
    if plan is None or args is None:
        return
    every_plan = []
    walk_plan(spark, plan, every_plan)
    named = [e for e in every_plan if e.prettyName().lower() == fn]
    call = named[0] if named else call_of(spark, plan, fn)
    if spark.agg.isInstance(call):
        call = call.aggregateFunction()
    if call is None:
        return
    record.foldable(fn, call, sql)
    every = []
    nodes(spark, call, every)
    claimed = set()
    for pos, arg in enumerate(args):
        if re.search(r"->", arg):
            continue  # a lambda
        alone = spark.analyzed(f"SELECT {arg}")
        if alone is None:
            if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", arg):
                continue
            want = None  # a column of the example's FROM clause: matched by the attribute's name
        else:
            exprs = seq(alone.expressions())
            if len(exprs) != 1:
                continue
            want = strip(spark, exprs[0]).sql()
        found = None
        for node in every:
            if not spark.expects.isInstance(node):
                continue
            kids = seq(node.children())
            types = seq(node.inputTypes())
            for i, kid in enumerate(kids):
                key = (node.hashCode(), i)
                bare = strip(spark, kid)
                same = (bare.sql() == want if want is not None else
                        spark.attribute.isInstance(bare) and bare.name().lower() == arg.lower())
                if i < len(types) and key not in claimed and same:
                    found = (node, i, types[i])
                    claimed.add(key)
                    break
            if found:
                break
        if record.seeding:
            # Spark's answers for a value of every type here, also where the expression declares no input type
            # (its own checkInputDataTypes: flatten, map_from_entries, json_tuple, ...)
            record.verdicts(fn, len(args), pos, probe_types(spark, sql, m.end() - 1, args, pos))
        if found:
            node, i, t = found
            spec = type_spec(spark, t)
            if depends_on_children(spark, node, i, spec):
                spec = "dynamic"
            if spark.binary_operator.isInstance(node):
                # ImplicitTypeCasts types a BinaryOperator's operands by their common type first (pmod(NULL, 3)):
                # its declared type is not the rule for one argument
                spec = "binary_operator"
            record.arg(fn, len(args), pos, spec, bool(spark.implicit.isInstance(node)),
                       node.getClass().getName().rsplit(".", 1)[1], node.prettyName().lower())


class Record:
    def __init__(self):
        self.args = defaultdict(lambda: defaultdict(set))  # (fn, nargs) -> pos -> {(spec, implicit, class)}
        self.fold = {}
        self.fold_args = defaultdict(dict)  # (fn, nargs) -> pos -> {"kind", "error"}
        self.probes = defaultdict(dict)  # (fn, nargs) -> pos -> {swept type: "ok" | error class}

    def verdicts(self, fn, nargs, pos, answers):
        self.probes[(fn, nargs)].setdefault(pos, answers)

    def fold_arg(self, fn, nargs, pos, kind, error):
        self.fold_args[(fn, nargs)][pos] = {"kind": kind, "error": error}

    def arg(self, fn, nargs, pos, spec, implicit, cls, name):
        self.args[(fn, nargs)][pos].add((spec, implicit, cls))

    def foldable(self, fn, call, sql):
        # only from the documented examples, whose arguments are literals: the class's foldable with foldable children
        if self.seeding:
            prior = self.fold.get(fn)
            value = bool(call.foldable())
            self.fold[fn] = value if prior is None else (prior and value)

    def result(self):
        out = {}
        for (fn, nargs), positions in sorted(self.args.items()):
            entry = out.setdefault(fn, {"arities": {}})
            row = []
            for pos in range(max(positions) + 1):
                seen = positions.get(pos)
                if not seen:
                    row.append(None)
                elif len(seen) == 1 and next(iter(seen))[0] not in ("dynamic", "binary_operator"):
                    spec, implicit, cls = next(iter(seen))
                    row.append({"type": spec, "implicit": implicit, "class": cls})
                elif any(s == "binary_operator" for s, _, _ in seen):
                    row.append({"binary_operator": sorted(c for _, _, c in seen)})
                else:
                    row.append({"dynamic": sorted(f"{c}:{s}" for s, _, c in seen)})
            entry["arities"][str(nargs)] = row
        for (fn, nargs), positions in sorted(self.probes.items()):
            entry = out.setdefault(fn, {"arities": {}})
            entry.setdefault("verdicts", {})[str(nargs)] = {str(p): v for p, v in sorted(positions.items())}
        for (fn, nargs), positions in sorted(self.fold_args.items()):
            entry = out.setdefault(fn, {"arities": {}})
            entry.setdefault("constant", {})[str(nargs)] = {str(p): v for p, v in sorted(positions.items())}
        for fn, value in sorted(self.fold.items()):
            out.setdefault(fn, {"arities": {}})["foldable"] = value
        return out


# functions whose documented examples use only a special syntax (overlay(x PLACING y FROM n)): their comma form
EXTRA_SEEDS = [("overlay", "SELECT overlay('Spark SQL', '_', 6)"), ("overlay", "SELECT overlay('Spark SQL', 'CORE', 7, 0)"),
               ("unix_timestamp", "SELECT unix_timestamp('2016-04-08', 'yyyy-MM-dd')"),
               ("unix_timestamp", "SELECT unix_timestamp('2016-04-08 00:00:00')")]


def foldable_without_arguments(spark, data):
    """Expression.foldable of the zero-argument call of every registered function whose documented examples gave no
    answer (rand(), uuid(), current_date(), ... are left out of the examples as nondeterministic)."""
    names = [f.name() for f in spark.spark._jsparkSession.catalog().listFunctions().collectAsList()]
    for name in sorted(set(n.lower() for n in names)):
        if not re.fullmatch(r"[a-z_][a-z_0-9]*", name) or "foldable" in data.get(name, {}):
            continue
        plan = spark.analyzed(f"SELECT {name}()")
        if plan is None:
            continue
        call = call_of(spark, plan, name)
        if call is not None:
            data.setdefault(name, {"arities": {}})["foldable"] = bool(call.foldable())


def main():
    if "--foldable-only" in sys.argv:
        data = json.loads(OUT.read_text())
        foldable_without_arguments(Spark(), data)
        OUT.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
        print(f"wrote {OUT}")
        return
    spark = Spark()
    record = Record()
    record.seeding = True
    seeds = load_seeds(manual=False) + EXTRA_SEEDS  # documented examples: the recorded rules stay as they are
    only = next((a.split("=", 1)[1].split(",") for a in sys.argv if a.startswith("--only=")), None)
    if only:
        # re-extract these functions from their documented examples and merge them into the existing file
        for fn, sql in seeds:
            if fn in only:
                examine(spark, fn, sql, record)
        data = json.loads(OUT.read_text())
        for fn, entry in record.result().items():
            if fn in only:
                merged = data.setdefault(fn, {})
                for key, value in entry.items():
                    if key in ("arities", "verdicts", "constant") and isinstance(value, dict):
                        merged.setdefault(key, {}).update(value)
                    else:
                        merged[key] = value
        OUT.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
        print(f"merged {len(only)} functions into {OUT}")
        return
    for fn, sql in seeds:
        examine(spark, fn, sql, record)
    record.seeding = False
    if "--quick" not in sys.argv:
        for i, case in enumerate(load_cases([str(TYPES_CASE_FILE)])):
            d = case.directives.get("sweep")
            if d:
                examine(spark, d.split()[0], case.sql, record)
            if i % 2000 == 0:
                print(f"{i} C6 statements", file=sys.stderr)
    data = record.result()
    foldable_without_arguments(spark, data)
    OUT.write_text(json.dumps(data, indent=1, sort_keys=True) + "\n")
    print(f"wrote {OUT} ({len(data)} functions)")


if __name__ == "__main__":
    main()
