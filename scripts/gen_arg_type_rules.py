"""Write the argument tables of the spark and spark_strict dialects from test/spark35_arg_types.json, which
scripts/extract_spark_arg_types.py reads from Spark's own expression classes:

src/spark_arg_specs.inc: per function, arity and argument position, the input type Spark's expression class declares
(`ExpectsInputTypes.inputTypes`) and whether Spark casts to it implicitly (`ImplicitCastInputTypes`). check_arg
(spark_functions.cpp) applies Spark's implicit cast (TypeCoercion / AnsiTypeCoercion.implicitCast, modelled by
ImplicitArgCast there and by `implicit_cast` below) in both dialects and rejects in spark_strict what the declared type
does not accept (DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE). Spark's answers for a value of every type in the argument
(the extractor's probes, ANSI off and on) correct the model per kind where the expression checks more or less than its
declared type: the kinds Spark also rejects, the kinds it also accepts (an expression-specific coercion rule such as
date_add's string days), the error class it reports, and whether it rejects a NULL value (ARG_NOT_NULL).

src/spark_foldable.inc: the functions whose Spark expression is not foldable even when its arguments are
(Expression.foldable of the class: nvl, ifnull, left, aggregates, ...), and the arguments Spark requires to be foldable
or literal, with Spark's error class.

src/spark_arg_types.inc: the argument types Spark's analyzer rejects, per function and argument position, taken from
Spark's recorded answers to the C6 matrix (test/cases/types/c6_function_args.sql, test/golden/), for the slots without
a declared type.

usage: python scripts/gen_arg_type_rules.py [--check]
"""
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "test"))
sys.path.insert(0, str(ROOT / "test" / "fuzz"))
from harness import load_cases, load_golden  # noqa: E402
from args_sweep import TYPE_VALUES, TYPES_CASE_FILE  # noqa: E402

OUT = ROOT / "src" / "spark_arg_types.inc"
SPECS_OUT = ROOT / "src" / "spark_arg_specs.inc"
SPECS_IN = ROOT / "test" / "spark35_arg_types.json"
FOLD_OUT = ROOT / "src" / "spark_foldable.inc"

# the kinds check_arg distinguishes, and the swept types that make one up
KINDS = {
    "NULL": ["void"], "BOOLEAN": ["boolean"], "TINYINT": ["tinyint"], "SMALLINT": ["smallint"], "INTEGER": ["int"],
    "BIGINT": ["bigint"], "FLOAT": ["float"], "DOUBLE": ["double"], "DECIMAL": ["decimal"],
    "STRING": ["string", "string_num", "string_date"], "BINARY": ["binary"], "DATE": ["date"],
    "TIMESTAMP": ["timestamp", "timestamp_ntz"], "INTERVAL": ["interval_dt", "interval_ym"],
    "LIST": ["array_int", "array_str"], "MAP": ["map"], "STRUCT": ["struct"],
}
# calls the grammar rewrites by the shape of their arguments (lambdas, variadic forms): left alone
SKIP = {"transform", "filter", "exists", "forall", "aggregate", "reduce", "array_sort", "zip_with", "map_filter",
        "transform_keys", "transform_values", "map_zip_with", "stack", "json_tuple", "inline", "inline_outer",
        "explode", "explode_outer", "posexplode", "posexplode_outer", "reflect", "java_method", "try_reflect",
        "named_struct", "struct", "window", "session_window", "if", "case", "coalesce", "nvl", "nvl2",
        "ifnull", "nullif", "cast", "try_cast"}
# functions whose arguments must share a type: a rejection can come from the other arguments, not the type itself
SAME_TYPE = {"concat", "greatest", "least", "array", "map", "array_union", "array_intersect", "array_except",
             "arrays_overlap", "arrays_zip", "map_concat", "elt", "equal_null", "nanvl"}
NESTED = ("LIST", "MAP", "STRUCT")


def top_level_args(sql, fn):
    """The arguments of the first call of `fn` in sql, as text, or None."""
    m = re.search(r"(?<![\w.])" + re.escape(fn) + r" \(", sql)
    if not m:
        return None
    i = m.end()
    depth, quote, start, args = 0, None, i, []
    while i < len(sql):
        c = sql[i]
        if quote:
            if c == "\\":
                i += 1
            elif c == quote:
                quote = None
        elif c in "'\"`":
            quote = c
        elif c == "(":
            depth += 1
        elif c == ")":
            if depth == 0:
                args.append(sql[start:i].strip())
                return args
            depth -= 1
        elif c == "," and depth == 0:
            args.append(sql[start:i].strip())
            start = i + 1
        i += 1
    return None


def collect():
    golden = load_golden(str(TYPES_CASE_FILE), ())
    by_slot = defaultdict(list)  # (fn, slot) -> [(type, args, verdict)]
    for case in load_cases([str(TYPES_CASE_FILE)]):
        d = case.directives.get("sweep")
        if not d or "form=column" in d:
            continue
        parts = d.split()
        fn, slot, tname = parts[0], int(parts[1].split("=")[1]), parts[2].split("=")[1]
        if fn in SKIP or not re.fullmatch(r"[a-z_0-9]+", fn):
            continue
        e = golden.get(case.index)
        args = top_level_args(case.sql, fn)
        if e is None or args is None:
            continue
        if e["ok"]:
            verdict = "allow"
        elif (e.get("phase") == "analysis" and "DATATYPE_MISMATCH" in (e.get("error_class") or "")
              and re.search(r"Parameter (\d+) requires", e.get("error") or "")):
            # Spark names the parameter it rejects: a rejection for this argument's type, not for its value or for
            # the other arguments (checked against the position below)
            verdict = "deny:" + re.search(r"Parameter (\d+) requires", e["error"]).group(1)
        else:
            verdict = "other"
        by_slot[(fn, slot)].append((tname, args, verdict))
    # functions with an array / map / struct argument in their example (by position): whether a value is accepted
    # next to it depends on its element types, which the matrix does not vary
    nested_positions = defaultdict(set)
    swept_values = set(TYPE_VALUES.values())
    for (fn, slot), cases in by_slot.items():
        for _, args, _ in cases:
            for i, a in enumerate(args):
                if a not in swept_values and re.match(r"(array|map|named_struct|struct) ?\(", a):
                    nested_positions[fn].add(i)
    rules = defaultdict(dict)  # fn -> {position: set(kinds)}
    for (fn, slot), cases in by_slot.items():
        # the argument position the slot is: the one holding the swept value in every case
        positions = None
        for tname, args, _ in cases:
            here = {i for i, a in enumerate(args) if a == TYPE_VALUES[tname]}
            positions = here if positions is None else positions & here
        if not positions or len(positions) != 1:
            continue
        pos = positions.pop()
        verdicts = {tname: ("deny" if verdict == f"deny:{pos + 1}" else "other" if verdict.startswith("deny") else verdict)
                    for tname, _, verdict in cases}
        denied = set()
        for kind, members in KINDS.items():
            seen = [verdicts[m] for m in members if m in verdicts]
            if seen and all(v == "deny" for v in seen):
                denied.add(kind)
        if fn in SAME_TYPE or (nested_positions[fn] and pos not in nested_positions[fn]):
            denied = set()  # the rejection may come from the other arguments
        elif nested_positions[fn]:
            denied -= set(NESTED)  # the position takes a nested value: which element types fit is not known here
        if denied and len(denied) < len(KINDS):
            rules[fn][pos] = denied
    # the slots without a declared input type (the expression's own checkInputDataTypes: bitmap_count, the arrays of
    # zip_with, ...): the kinds Spark rejects with a type error for every value, ANSI off and on, by the probes of
    # extract_spark_arg_types.py (the C6 goldens above miss the classes whose message numbers parameters from 0)
    data = json.loads(SPECS_IN.read_text())
    declared = spec_rows()
    lambda_functions = {"transform", "filter", "exists", "forall", "aggregate", "reduce", "array_sort", "zip_with",
                        "map_filter", "transform_keys", "transform_values", "map_zip_with"}
    for fn, entry in data.items():
        # the try_ arithmetic functions: which type one operand takes depends on the other (try_subtract(timestamp,
        # interval) is valid, the probes pair each type with a number only)
        if (fn in NULL_SKIP or fn in SAME_TYPE or fn in ("try_add", "try_subtract", "try_multiply", "try_divide")
                or (fn in SKIP and fn not in lambda_functions)
                or not re.fullmatch(r"[a-z_][a-z_0-9]*", fn)):
            continue
        verdicts = entry.get("verdicts", {})
        if len(verdicts) != 1:
            continue  # the rules have no arity: one form only (decode(bin, cs) is not decode(x, search, result, ...))
        for arity, positions in verdicts.items():
            slots = entry.get("arities", {}).get(arity, [])
            # a position next to a nested argument: what it accepts depends on that argument's element type
            nested = {int(p) for p, m in positions.items()
                      if any(m.get(mode, {}).get(t) == "ok" for mode in ("default", "ansi")
                             for t in ("array_int", "array_str", "map"))}
            for pos_text, modes in positions.items():
                pos = int(pos_text)
                if nested and pos not in nested:
                    continue  # a value next to a nested argument (array_append's element)
                if (fn, int(arity), pos) in declared or (fn, 0, pos) in declared:
                    continue
                slot = slots[pos] if pos < len(slots) else None
                if slot and slot.get("type") == "any":
                    continue
                denied = set()
                for kind, members in KINDS.items():
                    if kind == "NULL":
                        continue
                    answers = [modes.get(m, {}).get(t) for m in ("default", "ansi") for t in members]
                    # check_arg raises UNEXPECTED_INPUT_TYPE: kinds Spark rejects with another class (pmod's
                    # BINARY_OP_DIFF_TYPES, array_insert's ARRAY_FUNCTION_DIFF_TYPES) are left to the function's bind
                    if answers and all(a == "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE" for a in answers):
                        denied.add(kind)
                if denied and len(denied) < len(KINDS) - 1:
                    rules[fn][pos] = rules[fn].get(pos, set()) | denied
    return rules


def render(rules):
    lines = ["// Generated by scripts/gen_arg_type_rules.py from Spark's answers to the C6 matrix; do not edit.",
             "// {function, argument position (0-based), argument kinds Spark's analyzer rejects}"]
    for fn in sorted(rules):
        for pos in sorted(rules[fn]):
            kinds = " | ".join(f"ArgKind::{k}" for k in sorted(rules[fn][pos]))
            lines.append(f'{{"{fn}", {pos}, {kinds}}},')
    return "\n".join(lines) + "\n"


# ---- the model of check_arg's declared-type rules (spark_functions.cpp: SpecAccepts, ImplicitArgCast) ----
NUMERIC_T = ["tinyint", "smallint", "int", "bigint", "float", "double", "decimal"]
INTEGRAL_T = NUMERIC_T[:4]
DATETIME_T = ["date", "timestamp", "timestamp_ntz"]
ATOMIC_T = NUMERIC_T + ["boolean", "string", "binary"] + DATETIME_T + ["interval_dt", "interval_ym"]
# the Spark type of each swept value of the C6 matrix
SWEPT_TYPES = {"void": "void", "boolean": "boolean", "tinyint": "tinyint", "smallint": "smallint", "int": "int",
               "bigint": "bigint", "bigint_wrap": "bigint", "float": "float", "double": "double",
               "decimal": "decimal(5,2)", "string": "string", "string_num": "string", "string_date": "string",
               "binary": "binary", "date": "date", "timestamp": "timestamp", "timestamp_ntz": "timestamp_ntz",
               "interval_dt": "interval_dt", "interval_ym": "interval_ym", "array_int": "array<int>",
               "array_str": "array<string>", "map": "map<string,int>", "struct": "struct<a:int>"}
ABSTRACT_T = {"numeric", "integral", "fractional", "decimal", "any_timestamp", "any", "array", "map", "struct",
              "interval_dt", "interval_ym"}


def _base(t):
    return re.sub(r"[<(].*", "", t)


def _members(spec):
    if not (spec.startswith("(") and spec.endswith(")")):
        return None
    depth, start, out = 0, 1, []
    for i, c in enumerate(spec[1:-1], 1):
        depth += c in "(<"
        depth -= c in ")>"
        if c == "|" and depth == 0:
            out.append(spec[start:i])
            start = i + 1
    return out + [spec[start:-1]]


def accepts(spec, t):
    members = _members(spec)
    if members is not None:
        return any(accepts(m, t) for m in members)
    b = _base(t)
    if spec.startswith("array!<"):
        spec = "array<" + spec[7:]
    if spec.startswith("array<"):
        return b == "array" and accepts(spec[6:-1], t[6:-1])
    return {"any": True, "numeric": b in NUMERIC_T, "integral": b in INTEGRAL_T,
            "fractional": b in ("float", "double", "decimal"), "decimal": b == "decimal",
            "any_timestamp": b in ("timestamp", "timestamp_ntz")}.get(
        spec, b == spec if spec in ABSTRACT_T else t == spec)


def _concrete(spec):
    return _members(spec) is None and spec not in ABSTRACT_T and not spec.startswith("array")


def _default(spec):
    members = _members(spec)
    if members is not None:
        return _default(members[0])
    return {"numeric": "double", "fractional": "double", "integral": "bigint", "decimal": "decimal(38,18)",
            "any_timestamp": "timestamp"}.get(spec, spec if _concrete(spec) else "keep")


def implicit_cast(t, spec, ansi):
    """The type Spark's implicit cast gives an argument of type t for the declared type spec, or None (rejected)."""
    if accepts(spec, t):
        return t
    b = _base(t)
    if spec.startswith("array<") or spec.startswith("array!<"):
        not_null = spec.startswith("array!<")
        element_spec = spec[7 if not_null else 6:-1]
        if b != "array":
            return "keep" if t == "void" else None
        inner = implicit_cast(t[6:-1], element_spec, ansi)
        cast = inner is not None and inner != t[6:-1]
        if inner is None or (cast and _base(t[6:-1]) == "string" and (ansi or not_null)):
            return None  # the swept arrays are constants without NULL elements
        return f"array<{inner}>"
    concrete = _concrete(spec)
    if not ansi:
        if t == "void":
            return _default(spec)
        if b == "string" and spec == "numeric":
            return "double"
        if b in NUMERIC_T and spec == "decimal":
            return "decimal"
        if concrete and b in NUMERIC_T + ["string"] and _base(spec) in NUMERIC_T:
            return spec
        if concrete and b in DATETIME_T + ["string"] and spec in DATETIME_T:
            return spec
        if b in DATETIME_T + ["string"] and spec == "any_timestamp":
            return "timestamp"
        if b == "string" and spec == "decimal":
            return "decimal(38,18)"
        if b == "string" and spec == "binary":
            return "binary"
        if b in ATOMIC_T and b != "string" and spec == "string":
            return "string"
    else:
        if b in NUMERIC_T and spec == "decimal":
            return "decimal"
        if t == "void" and _members(spec) is None:
            return _default(spec)
        if b == "string" and concrete and _base(spec) in ATOMIC_T:
            return spec
        if b == "string" and spec in ("numeric", "decimal", "any_timestamp"):
            return spec
        if b == "date" and spec == "any_timestamp":
            return "timestamp"
        if concrete:
            sb = _base(spec)
            ok = (t == spec or t == "void" or (b in NUMERIC_T and sb in NUMERIC_T) or (b in ATOMIC_T and sb == "string")
                  or (b in DATETIME_T and sb in DATETIME_T))
            return spec if ok else None
    members = _members(spec)
    if members is not None:
        for m in members:
            r = implicit_cast(t, m, ansi)
            if r is not None:
                return r
    return None


def coerced(t, spec, implicit, ansi):
    """check_arg's verdict for an argument of type t: True (accepted, maybe cast) or False (rejected)."""
    if implicit:
        return implicit_cast(t, spec, ansi) is not None
    return accepts(spec, t) or t == "void"


# arguments (ImplicitCastInputTypes) of forms the functions' documentation shows only in part, so that the
# extractor has no call of them (live 3.5.10: sentences('Hi', 1, 2) is sentences('Hi', '1', '2'))
UNDOCUMENTED = [("ltrim", 1, "string"), ("rtrim", 1, "string"), ("trim", 1, "string"), ("sentences", 1, "string"),
                ("sentences", 2, "string"), ("regexp_instr", 2, "int")]


def spec_rows():
    """{(fn, arity, position): (spec, implicit)} from test/spark35_arg_types.json. Arity 0 is a row for every arity
    without its own: written when all the recorded arities of the function are one expression class with this declared
    type at the position (a call with another number of arguments is the same expression with defaults)."""
    data = json.loads(SPECS_IN.read_text())
    rows = {}
    for fn, entry in data.items():
        if fn in SKIP or not re.fullmatch(r"[a-z_][a-z_0-9]*", fn):
            continue
        classes, by_pos, typed = set(), defaultdict(set), True
        for arity, slots in entry.get("arities", {}).items():
            for pos, slot in enumerate(slots):
                if slot and "type" in slot:
                    classes.add(slot["class"])
                    by_pos[pos].add((slot["type"], slot["implicit"]))
                    if slot["type"] != "any":
                        rows[(fn, int(arity), pos)] = (slot["type"], slot["implicit"])
                elif slot:
                    typed = False
        if typed and len(classes) == 1:
            for pos, specs in by_pos.items():
                if len(specs) == 1 and next(iter(specs))[0] != "any":
                    rows[(fn, 0, pos)] = next(iter(specs))
    for fn, pos, spec in UNDOCUMENTED:
        rows[(fn, 0, pos)] = (spec, True)
    return rows


def slot_verdicts(rows):
    """Spark's answers for the declared-type slots: {(fn, arity, pos): {ansi: [(swept type, accepted, error class,
    column form)]}}, from the probes of scripts/extract_spark_arg_types.py (the documented call with that argument
    replaced by a value of every type, analyzed in Spark with ANSI off and on)."""
    data = json.loads(SPECS_IN.read_text())
    found = defaultdict(lambda: defaultdict(list))
    for key in rows:
        fn, arity, pos = key
        verdicts = data.get(fn, {}).get("verdicts", {})
        probe = verdicts.get(str(arity), {}).get(str(pos))
        if arity == 0:  # the answers recorded for the same expression class at another arity
            probe = next((v[str(pos)] for _, v in sorted(verdicts.items()) if str(pos) in v), None)
        if not probe:
            continue
        for mode, ansi in (("default", False), ("ansi", True)):
            for tname, verdict in probe.get(mode, {}).items():
                found[key][ansi].append((tname, verdict == "ok", None if verdict == "ok" else verdict, False))
    return found


# Spark's error classes for an argument of the wrong type (not for its value: INVALID_ARG_VALUE, UNEXPECTED_NULL,
# VALUE_OUT_OF_RANGE, NON_FOLDABLE_INPUT, ...)
TYPE_ERRORS = {"DATATYPE_MISMATCH." + c for c in (
    "UNEXPECTED_INPUT_TYPE", "BINARY_ARRAY_DIFF_TYPES", "ARRAY_FUNCTION_DIFF_TYPES", "BINARY_OP_DIFF_TYPES",
    "DATA_DIFF_TYPES", "MAP_CONCAT_DIFF_TYPES", "SEQUENCE_WRONG_INPUT_TYPES", "NULL_TYPE", "NON_STRING_TYPE")}


def judge_slots(rows):
    """Per declared-type slot, from Spark's answers, for ANSI off and on: the kinds Spark accepts that check_arg would
    reject (allowed: an expression-specific coercion rule, any accepted value of the kind), the kinds Spark rejects that
    the declared type would cast (extra: a type error for every value of the kind), the error class Spark reports for a
    rejected type and for the extra kinds (one class, if Spark reports one), and whether Spark rejects a NULL value
    (UNEXPECTED_NULL)."""
    verdicts = slot_verdicts(rows)
    out = {}
    for key, (spec, implicit) in rows.items():
        allowed, extra = {False: set(), True: set()}, {False: set(), True: set()}
        classes, extra_classes = set(), set()
        not_null = bool(verdicts.get(key))
        for ansi, seen in verdicts.get(key, {}).items():
            not_null = not_null and [cls for t, ok, cls, _ in seen if t == "void"] == ["DATATYPE_MISMATCH.UNEXPECTED_NULL"]
            by_type = {t: (ok, cls) for t, ok, cls, _ in seen}
            for t, (ok, cls) in by_type.items():
                if not ok and not coerced(SWEPT_TYPES[t], spec, implicit, ansi) and cls.startswith("DATATYPE_MISMATCH"):
                    classes.add(cls)
            for kind, members in KINDS.items():
                answers = [(m, by_type[m]) for m in members if m in by_type]
                if any(ok and not coerced(SWEPT_TYPES[m], spec, implicit, ansi) for m, (ok, _) in answers):
                    allowed[ansi].add(kind)
                if (kind != "NULL" and answers and all(not ok and cls in TYPE_ERRORS for _, (ok, cls) in answers)
                        and all(coerced(SWEPT_TYPES[m], spec, implicit, ansi) and not accepts(spec, SWEPT_TYPES[m])
                                for m, _ in answers)):
                    extra[ansi].add(kind)
                    extra_classes.update(cls for _, (_, cls) in answers)
        error = next(iter(classes)) if len(classes) == 1 else ""
        extra_error = next(iter(extra_classes)) if len(extra_classes) == 1 else ""
        out[key] = (allowed, extra, error, not_null, extra_error)
    return out


def render_specs(rows, judged):
    lines = ["// Generated by scripts/gen_arg_type_rules.py from test/spark35_arg_types.json (the inputTypes of Spark's",
             "// expression classes, and Spark's answers for a value of every type in each argument); do not edit.",
             "// {function, arity, argument position (0-based), declared input type, ARG_IMPLICIT | ARG_NOT_NULL,",
             "//  kinds Spark also rejects (ANSI off, on), kinds Spark also accepts (ANSI off, on), the error class Spark",
             "//  reports for a rejected type, its class for the kinds it also rejects}"]

    def mask(kinds):
        return " | ".join(f"ArgKind::{k}" for k in sorted(kinds)) or "0"
    for key, (spec, implicit) in sorted(rows.items()):
        allowed, extra, error, not_null, extra_error = judged[key]
        # functions whose arguments get a common type first (FunctionArgumentConversion: nanvl, concat, ...): a NULL
        # takes that type, not the declared type's default (ArraysZip only expects arrays: a NULL is array<void>)
        flags = " | ".join(f for f, on in (("ARG_IMPLICIT", implicit), ("ARG_NOT_NULL", not_null),
                                           ("ARG_NULL_COMMON", key[0] in SAME_TYPE and key[0] != "arrays_zip")) if on) or "0"
        fn, arity, pos = key
        lines.append(f'{{"{fn}", {arity}, {pos}, "{spec}", {flags}, {mask(extra[False])}, {mask(extra[True])}, '
                     f'{mask(allowed[False])}, {mask(allowed[True])}, "{error}", "{extra_error}"}},')
    return "\n".join(lines) + "\n"


# functions rewritten by the shape of their arguments, or whose NULL arguments take the type of the others
# (and the functions whose NULL argument takes the common type of the others, which depends on those others:
# concat(NULL, 'a') is a string, concat(NULL, array(1)) an error; element_at(map, NULL) is valid, (array, NULL) not)
NULL_SKIP = {"named_struct", "struct", "stack", "cast", "try_cast", "if", "case", "coalesce", "nvl", "nvl2",
             "ifnull", "nullif", "reflect", "java_method", "try_reflect", "window", "session_window", "concat",
             "greatest", "least", "array", "map", "elt", "equal_null", "nanvl", "arrays_zip", "element_at",
             "try_element_at"}


def null_literal_rows(data):
    """The argument slots where Spark's analyzer rejects an untyped NULL literal, with ANSI off and on, by the probes of
    scripts/extract_spark_arg_types.py (the documented call with NULL in that argument): a type error, a NULL that must
    not be NULL, a value out of range. Slots declared AnyDataType are left out: their answer depends on the other
    arguments of the probe (aggregate's zero against the probe's merge function)."""
    rows = []
    for fn, entry in sorted(data.items()):
        # (sequence: an untyped NULL step is wrong for dates only, BindSequence checks it)
        if fn in NULL_SKIP or fn == "sequence" or not re.fullmatch(r"[a-z_][a-z_0-9]*", fn):
            continue
        for arity, positions in sorted(entry.get("verdicts", {}).items(), key=lambda kv: int(kv[0])):
            slots = entry.get("arities", {}).get(arity, [])
            for pos, modes in sorted(positions.items(), key=lambda kv: int(kv[0])):
                slot = slots[int(pos)] if int(pos) < len(slots) else None
                if slot and slot.get("type") == "any":
                    continue
                answers = {modes.get(m, {}).get("void") for m in ("default", "ansi")}
                if len(answers) == 1:
                    error = answers.pop()
                    if error and error != "ok" and error.startswith("DATATYPE_MISMATCH."):
                        rows.append((fn, int(arity), int(pos), error))
    return rows


def render_foldable():
    """src/spark_foldable.inc: the functions whose Spark expression is not foldable even when its arguments are
    (Expression.foldable of the class, read with literal arguments: RuntimeReplaceable nvl / ifnull / left ...,
    aggregates, higher-order functions), and the arguments Spark requires to be foldable or literal."""
    data = json.loads(SPECS_IN.read_text())
    lines = ["// Generated by scripts/gen_arg_type_rules.py from test/spark35_arg_types.json; do not edit.",
             "#if defined(SPARK_NOT_FOLDABLE_ROWS)",
             "// functions whose Spark expression is not foldable even when all its arguments are"]
    lines += [f'"{fn}",' for fn, entry in sorted(data.items())
              if entry.get("foldable") is False and re.fullmatch(r"[a-z_][a-z_0-9]*", fn)]
    lines += ["#elif defined(SPARK_NULL_ARG_ROWS)",
              "// {function, arity, argument position (0-based), Spark's error class for an untyped NULL literal there}"]
    lines += [f'{{"{fn}", {arity}, {pos}, "{error}"}},' for fn, arity, pos, error in null_literal_rows(data)]
    lines += ["#else",
              "// {function, arity, argument position (0-based), a literal is required (else a foldable expression),",
              "//  Spark's error class for another argument}"]
    for fn, entry in sorted(data.items()):
        if fn in SKIP:
            continue  # rewritten by the shape of their arguments, with their own checks (named_struct, stack, ...)
        for arity, positions in sorted(entry.get("constant", {}).items(), key=lambda kv: int(kv[0])):
            for pos, rule in sorted(positions.items(), key=lambda kv: int(kv[0])):
                literal = "true" if rule["kind"] == "literal" else "false"
                lines.append(f'{{"{fn}", {arity}, {pos}, {literal}, "{rule["error"]}"}},')
    lines.append("#endif")
    return "\n".join(lines) + "\n"


def main():
    rows = spec_rows()
    outputs = {OUT: render(collect()), SPECS_OUT: render_specs(rows, judge_slots(rows)), FOLD_OUT: render_foldable()}
    if "--check" in sys.argv:
        for path, text in outputs.items():
            if not path.exists() or path.read_text() != text:
                raise SystemExit(f"{path} is out of date: run python scripts/gen_arg_type_rules.py")
        return
    for path, text in outputs.items():
        path.write_text(text)
        print(f"wrote {path} ({text.count(chr(10)) - 2} rules)")


if __name__ == "__main__":
    main()
