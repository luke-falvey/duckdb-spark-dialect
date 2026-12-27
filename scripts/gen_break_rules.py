#!/usr/bin/env python3
"""Generate src/spark_break_rules.inc: how the JDK's java.text.BreakIterator (US locale) splits text into sentences
and words, which Spark's sentences() follows.

The tables are derived from observed behaviour only. A small Scala program (compiled with the compiler in PySpark's
jars) prints the boundaries BreakIterator reports for a string. From that:
  1. every code point is probed in a few dozen contexts; code points that behave alike form a class;
  2. a state machine over the classes is learned (states are the distinct behaviours over a set of continuations);
  3. the machine is checked against the JVM on random strings; any difference fails the script.

Run with JAVA_HOME set to a JDK 17 and a Python that has pyspark installed.
"""
import collections
import glob
import itertools
import os
import pathlib
import random
import subprocess
import tempfile

SCALA = r"""
import java.io._
import java.text.BreakIterator
import java.util.Locale
object Breaks {
  def offsets(it: BreakIterator, text: String): String = {
    it.setText(text)
    val out = new java.lang.StringBuilder()
    var i = it.first()
    while (i != BreakIterator.DONE) { out.append(i).append(','); i = it.next() }
    out.toString
  }
  def main(args: Array[String]): Unit = {
    val in = new BufferedReader(new InputStreamReader(System.in, "UTF-8"))
    val out = new PrintStream(new BufferedOutputStream(System.out), false, "UTF-8")
    val sentence = BreakIterator.getSentenceInstance(Locale.US)
    val word = BreakIterator.getWordInstance(Locale.US)
    var line = in.readLine()
    while (line != null) {
      val text = new java.lang.StringBuilder()
      if (!line.isEmpty) for (x <- line.split(" ")) text.appendCodePoint(Integer.parseInt(x, 16))
      val s = text.toString
      val kept = if (s.isEmpty) false else Character.isLetterOrDigit(s.charAt(0))
      out.println(offsets(sentence, s) + " " + offsets(word, s) + " " + (if (kept) 1 else 0))
      line = in.readLine()
    }
    out.flush()
  }
}
"""
SENTENCE, WORD = 0, 1
CONTEXTS = {
    WORD: ["{}", "a{}a", "1{}1", "a{}", "{}a", "1{}", "{}1", "{0}{0}", "\u65e5{}\u65e5", "\u30ab{}\u30ab",
           "\u3042{}\u3042", " {} ", "${}", "{}$", "{}1a", "\n{}", "{}\n", "\r{}", ".{}1a", "a'{}", "1,{}",
           "\u0915\u094d{}", "{}.a", "{}.1", "\u0301{}", "{}%", "a-{}", "{}-a",
           "{}\u0301", "{}\u3099", "{}\u0301a", "{}\u200ba", "{0}\u0301{0}"],
    SENTENCE: ["a{}b", "a{}B", "a.{}B", "a.{}b", "a. {}B", "a. {}b", "a!{}b", "a! {}b", "a.{} B", "a.{} b", "a{} b",
               "a{} B", "a{0}{0}b", "a.) {}b", ".{}", "a. {}1b", "a{}) b", "a{}.b", "\u3002{}b", "..  {}&",
               ". {}&", "..{}&", ".\" {}&", ".) {}&", ".  {}", "a.  {}&", "a..  {}(", ".\u0301 {}&", ".( {}&", ".\"{}&"],
}
# planes 4-13 are unassigned, 15 and 16 private use: like the unassigned code points of plane 2
CODE_POINTS = [c for c in itertools.chain(range(0x32400), range(0xE0000, 0xE0200)) if not 0xD800 <= c < 0xE000]


class Jvm:
    def __init__(self, directory):
        import pyspark
        jars = os.path.join(os.path.dirname(pyspark.__file__), "jars", "*")
        self.java = os.path.join(os.environ["JAVA_HOME"], "bin", "java")
        source = os.path.join(directory, "Breaks.scala")
        pathlib.Path(source).write_text(SCALA)
        subprocess.run([self.java, "-cp", jars, "scala.tools.nsc.Main", "-usejavacp", "-d", directory, source],
                       check=True)
        self.classpath = directory + ":" + jars

    def breaks(self, strings):
        """(sentence offsets, word offsets, first char is a letter or digit) of each string, offsets in code points"""
        result = []
        for at in range(0, len(strings), 400000):
            part = strings[at:at + 400000]
            text = "\n".join(" ".join("%x" % ord(c) for c in s) for s in part) + "\n"
            out = subprocess.run([self.java, "-cp", self.classpath, "Breaks"], input=text.encode(), check=True,
                                 capture_output=True).stdout.decode().split("\n")
            for s, line in zip(part, out):
                sentence, word, kept = line.split(" ")
                offsets = [[int(x) for x in o.split(",") if x] for o in (sentence, word)]
                if any(ord(c) > 0xFFFF for c in s):
                    index, unit = {}, 0
                    for i, c in enumerate(s):
                        index[unit] = i
                        unit += 2 if ord(c) > 0xFFFF else 1
                    index[unit] = len(s)
                    offsets = [[index.get(o, -1) for o in x] for x in offsets]
                result.append((offsets[0], offsets[1], kept == "1"))
        return result


def classify(jvm, kind):
    contexts = CONTEXTS[kind]
    groups = collections.defaultdict(list)
    kept = {}
    step = 14000
    for at in range(0, len(CODE_POINTS), step):
        part = CODE_POINTS[at:at + step]
        answers = jvm.breaks([c.format(chr(cp)) for cp in part for c in contexts])
        for i, cp in enumerate(part):
            row = answers[i * len(contexts):(i + 1) * len(contexts)]
            groups[tuple(tuple(r[kind]) for r in row)].append(cp)
            if kind == WORD:
                kept[cp] = row[0][2]
    classes = [members for _, members in sorted(groups.items(), key=lambda g: (-len(g[1]), g[1]))]
    if [0xFFFF] in classes:
        # CharacterIterator.DONE: BreakIterator takes the noncharacter for the end of the text; kept with the rest
        classes.remove([0xFFFF])
        next(c for c in classes if 0xFFFE in c).append(0xFFFF)
    return classes, kept


class Machine:
    """next[state][class] is a state, or negative: the token ends, at the last accepting position (-1) or at the last
    pending one (-2). A pending state (after a sentence's full stop) marks a position that only a later character
    confirms."""

    def __init__(self, jvm, kind, classes):
        self.jvm, self.kind = jvm, kind
        self.members = classes
        self.chars = []
        for members in classes:
            bmp = [c for c in members if c < 0x10000]
            self.chars.append(chr(bmp[min(3, len(bmp) - 1)]))
        n = range(len(classes))
        self.n = n
        rng = random.Random(5)
        self.suffixes = [()] + [t for k in (1, 2) for t in itertools.product(n, repeat=k)]
        self.suffixes += [tuple(rng.choice(n) for _ in range(rng.randint(3, 6))) for _ in range(400)]
        self.ids, self.access, self.next, self.mark = {}, [], [], []
        self.state(self.signatures([()])[0], ())
        at = 0
        while at < len(self.access):
            prefixes = [self.access[at] + (c,) for c in n]
            self.next[at] = [self.state(s, p) for s, p in zip(self.signatures(prefixes), prefixes)]
            at += 1
            assert at < 60, "too many states"
        ambiguous = [i for i, c in enumerate(self.chars) if c in ".\uff0e"]
        self.pending = [kind == SENTENCE and any(a in p for a in ambiguous) for p in self.access]
        # a character that ends the token either confirms the pending position (-2) or not (-1: the last definite one)
        ends = [(state, c) for state, row in enumerate(self.next) if self.pending[state] for c in n if row[c] == -1]
        answers = jvm.breaks([self.text(self.access[state] + (c,)) for state, c in ends])
        for (state, c), answer in zip(ends, answers):
            _, accepted, candidate, _ = self.scan(self.access[state], 0)
            first = answer[kind][1]
            assert first in (accepted, candidate), (self.access[state], c, first)
            if first == candidate:
                self.next[state][c] = -2

    def text(self, classes):
        return "".join(self.chars[c] for c in classes)

    def signatures(self, prefixes):
        answers = self.jvm.breaks([self.text(p + z) for p in prefixes for z in self.suffixes])
        first = [a[self.kind][1] if len(a[self.kind]) > 1 else 0 for a in answers]
        width = len(self.suffixes)
        return [tuple(max(b - len(p), -1) for b in first[i * width:(i + 1) * width]) for i, p in enumerate(prefixes)]

    def state(self, signature, prefix):
        if prefix and all(v == -1 for v in signature):
            return -1
        if signature not in self.ids:
            self.ids[signature] = len(self.access)
            self.access.append(prefix)
            self.next.append(None)
            self.mark.append(0 in signature)
        return self.ids[signature]

    def scan(self, classes, start):
        state, accepted, candidate, at = 0, start + 1, None, start
        while at < len(classes):
            following = self.next[state][classes[at]]
            if following < 0:
                return state, accepted, candidate, candidate if following == -2 else accepted
            state = following
            at += 1
            if self.mark[state]:
                if self.pending[state]:
                    candidate = at
                else:
                    accepted = at
        # at the end of the text a pending position holds only at the end itself
        return state, accepted, candidate, at if self.pending[state] and candidate == at else accepted

    def run(self, classes):
        out = [0]
        while out[-1] < len(classes):
            out.append(self.scan(classes, out[-1])[3])
        return out

    def check(self):
        rng = random.Random(7)
        tests = [t for k in range(1, 4) for t in itertools.product(self.n, repeat=k)]
        tests += [tuple(rng.choice(self.n) for _ in range(rng.randint(4, 14))) for _ in range(150000)]
        for _ in range(3000):
            some = rng.sample(list(self.n), 4)
            tests += [tuple(rng.choice(some) for _ in range(rng.randint(4, 14))) for _ in range(60)]
        # with the classes' representatives, then with random members
        texts = [self.text(t) for t in tests]
        tests += tests
        texts += ["".join(chr(rng.choice(self.members[c])) for c in t) for t in tests[:len(texts)]]
        failures = [(text, test, answer[self.kind], self.run(test))
                    for text, test, answer in zip(texts, tests, self.jvm.breaks(texts))
                    if self.run(test) != answer[self.kind] and "\uffff" not in text]
        for failure in sorted(failures, key=lambda f: len(f[0]))[:12]:
            print(failure)
        assert not failures, "%d of %d strings differ" % (len(failures), len(tests))
        return len(tests)


def ranges(classes, kept):
    value = {cp: (i << 1) | int(bool(kept.get(cp))) for i, members in enumerate(classes) for cp in members}
    out = []
    for cp in CODE_POINTS + [0xE0200]:
        v = value[cp] if cp in value else value[0x2FFFF]
        if not out or out[-1][1] != v:
            out.append((cp, v))
    return out


def emit(name, machine, table):
    lines = []
    row = []
    lines.append("static const BreakRange %s_RANGES[] = {" % name)
    for cp, v in table:
        row.append("{0x%X,%d}" % (cp, v))
        if len(row) == 10:
            lines.append("    " + ", ".join(row) + ",")
            row = []
    if row:
        lines.append("    " + ", ".join(row) + ",")
    lines.append("};")
    lines.append("static const int8_t %s_NEXT[][%d] = {" % (name, len(machine.n)))
    lines += ["    {" + ", ".join(map(str, r)) + "}," for r in machine.next]
    lines.append("};")
    lines.append("//! bit 0: a position is marked, bit 1: pending (only a later character confirms it)")
    flags = [int(m) | int(p) << 1 for m, p in zip(machine.mark, machine.pending)]
    lines.append("static const uint8_t %s_FLAGS[] = {%s};" % (name, ", ".join(map(str, flags))))
    return lines


def main():
    out = ["// Generated by scripts/gen_break_rules.py: the observed behaviour of the JDK 17 java.text.BreakIterator.",
           "// A range starts at its code point; its value is (class << 1) | Character.isLetterOrDigit (word table only).",
           "// clang-format off"]
    with tempfile.TemporaryDirectory() as directory:
        jvm = Jvm(directory)
        for kind, name in ((SENTENCE, "SENTENCE"), (WORD, "WORD")):
            classes, kept = classify(jvm, kind)
            machine = Machine(jvm, kind, classes)
            tests = machine.check()
            table = ranges(classes, kept)
            print("%s: %d classes, %d states, %d ranges, %d strings checked" %
                  (name.lower(), len(classes), len(machine.next), len(table), tests))
            out += emit(name, machine, table)
    out.append("// clang-format on")
    path = pathlib.Path(__file__).resolve().parent.parent / "src" / "spark_break_rules.inc"
    path.write_text("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
