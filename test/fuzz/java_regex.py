#!/usr/bin/env python3
"""Random regular expressions: the regexp functions of both dialects against live Spark (java.util.regex).

  SPARK_EXTENSION=... python test/fuzz/java_regex.py --seed 1 --seconds 60

The patterns mix what RE2 matches as Java does with what only src/spark_java_regex.cpp implements (lookaround, back
references, possessive and lazy loops, class unions and intersections, line terminators, characters beyond the BMP).
\\b{g} is left out: its Unicode version differs. Exit code 1 when a value differs, or when only one side raises.
"""

import argparse
import os
import random
import sys
import time

ALPHABET = "abab01 _\n\r\u0085é É\U0001F600kKſ\u212a-&^]\u0301"
ESCAPES = [
    ".", "\\w", "\\d", "\\s", "\\W", "\\D", "\\S", "\\h", "\\v", "\\R", "\\X", "\\V", "\\H", "\\p{L}", "\\P{L}",
    "\\p{Lu}", "\\p{Alpha}", "\\p{Punct}", "\\pN", "\\p{IsAlphabetic}", "\\x61", "\\u00e9", "\\0141", "\\Qa.\\E",
    "\U0001F600", "\\p{Lower}", "\\x{1F600}",
]
ASSERTIONS = ["^", "$", "\\b", "\\B", "\\Z", "\\z", "\\A", "\\G"]
QUANTIFIERS = [
    "*", "+", "?", "*?", "+?", "??", "{2}", "{1,2}", "{0,2}", "{1,}", "{2,}?", "*+", "?+", "{0}", "{1,2}?", "++",
]
PLAIN = [
    "a*", "b$", "(?i)[a-k]+", "a.b", "\\s+", "[^a]", "(a|b)+", "^a", "\\d{1,3}", "(a)(b)?", "\\bé", "k", "", "a|",
    "x*?", "(?m)^a", "\\w+$", ".*", ".", "(\\w)(\\d)?",
]
FUNCTIONS = [
    "regexp_extract({s}, {p}, 0)", "{s} RLIKE {p}", "regexp_replace({s}, {p}, '#')",
    "regexp_replace({s}, {p}, '<$0>')", "split({s}, {p})", "split({s}, {p}, 2)", "regexp_count({s}, {p})",
    "regexp_instr({s}, {p})", "regexp_substr({s}, {p})", "regexp_extract_all({s}, {p}, 0)",
]
GROUP_FUNCTIONS = [
    "regexp_extract({s}, {p}, 1)", "regexp_extract_all({s}, {p}, 1)", "regexp_replace({s}, {p}, '[$1]')",
]


def character_class(r, depth):
    out = "[" + ("^" if r.random() < 0.25 else "")
    for _ in range(r.randrange(1, 4)):
        x = r.random()
        if x < 0.5:
            out += r.choice("ab1é-_ kK")
        elif x < 0.7:
            out += r.choice(["a-c", "0-9", "b-z", "é-ü", "\\x00-\\x20", "A-Z"])
        elif x < 0.88:
            out += r.choice(["\\w", "\\s", "\\d", "\\W", "\\p{L}", "\\P{Lu}", "\\n", "\\]", "\\v", "\\\\"])
        elif depth:
            out += r.choice(["", "&&"]) + character_class(r, depth - 1)
    return out + "]" if out not in ("[", "[^") else "[a]"


def atom(r, depth):
    x = r.random()
    if x < 0.42:
        return r.choice("ababab1é k")
    if x < 0.55:
        return r.choice(ESCAPES)
    if x < 0.60:
        return r.choice(ASSERTIONS)
    if x < 0.68:
        return character_class(r, 2)
    if x < 0.71:
        return "\\" + str(r.randrange(1, 4))
    if depth <= 0:
        return "a"
    head = r.choices(["(", "(?:", "(?=", "(?!", "(?<=", "(?<!", "(?>", "(?i:"], [6, 3, 1, 1, 1, 1, 1, 1])[0]
    return head + alternatives(r, depth - 1) + ")"


def sequence(r, depth):
    out = ""
    for _ in range(r.choice((0, 1, 1, 2, 2, 3, 4))):
        out += atom(r, depth) + (r.choice(QUANTIFIERS) if r.random() < 0.4 else "")
    return out


def alternatives(r, depth):
    return "|".join(sequence(r, depth) for _ in range(r.choice((1, 1, 1, 2, 2, 3))))


def quote(text):
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def rows(run, sql):
    try:
        return [tuple(tuple(v) if isinstance(v, list) else v for v in row) for row in run(sql)]
    except Exception as e:  # noqa: BLE001 - every error of either engine is an outcome
        return "ERROR " + str(e).split("\n")[0][:160]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--seconds", type=float, default=60)
    args = parser.parse_args()

    import duckdb
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("OFF")
    dialects = {}
    for name in ("spark", "spark_strict"):
        con = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        con.execute("LOAD '" + os.environ["SPARK_EXTENSION"] + "'")
        con.execute(f"SET current_dialect='{name}'")
        dialects[name] = con

    r = random.Random(args.seed)
    end = time.time() + args.seconds
    statements = 0
    found = []
    while time.time() < end:
        pattern = alternatives(r, 2) if r.random() < 0.7 else r.choice(PLAIN)
        subjects = [
            "".join(r.choice(ALPHABET if r.random() < 0.4 else "aab1k\n") for _ in range(r.randrange(0, 9)))
            for _ in range(4)
        ]
        constant = r.random() < 0.7
        functions = r.sample(FUNCTIONS + (GROUP_FUNCTIONS if "(" in pattern.replace("(?", "") else []), 4)
        values = ", ".join(f"({i}, {quote(s)}, {quote(pattern)})" for i, s in enumerate(subjects))
        items = ", ".join(f.format(s="s", p=quote(pattern) if constant else "p") for f in functions)
        sql = f"SELECT {items} FROM VALUES {values} AS t(i, s, p) ORDER BY i"
        expected = rows(lambda q: [tuple(row) for row in spark.sql(q).collect()], sql)
        statements += 1
        for name, con in dialects.items():
            got = rows(lambda q: con.execute(q).fetchall(), sql)
            both_fail = isinstance(expected, str) and isinstance(got, str)
            if got != expected and not both_fail:
                found.append((name, sql, expected, got))
    print(f"{statements} statements, {len(found)} differences (seed {args.seed})")
    for name, sql, expected, got in sorted(found, key=lambda f: len(f[1]))[:20]:
        print(f"-- {name}\n{sql}\n   spark:   {expected!r}\n   dialect: {got!r}")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
