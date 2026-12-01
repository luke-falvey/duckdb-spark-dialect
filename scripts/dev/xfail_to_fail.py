"""Turn XFAIL blocks of a normal-mode failures file into FAIL blocks (the expected-failure prefix removed)."""
import sys, re, tomllib
entries = tomllib.load(open(sys.argv[3], 'rb'))['xfail']
prefixes = sorted({f"[{e['id']}] {e['reason']}; " for e in entries}, key=len, reverse=True)
text = open(sys.argv[1]).read()
out = []
for b in re.split(r'\n(?=[A-Z]+ \S+:\d+)', text):
    if b.startswith('XFAIL '):
        for p in prefixes:
            if '\n  ' + p in b:
                b = 'FAIL ' + b[len('XFAIL '):].replace('\n  ' + p, '\n  ', 1); break
        # else: an expected failure declared in the case file (-- @xfail), not by test/xfail.toml: it stays XFAIL
    out.append(b)
open(sys.argv[2], 'w').write('\n'.join(out))
