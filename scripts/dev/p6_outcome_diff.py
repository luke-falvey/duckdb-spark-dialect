#!/usr/bin/env python3
"""WIP (P6 combiner): per-case outcome diff between two run_all_configs output dirs.

usage: p6_outcome_diff.py <old-run-dir> <new-run-dir>
For each config (def, ansi, tz, apl) and dialect file (cases.json = spark, cases_spark_strict.json = strict) prints
cases removed / added and every outcome change (e.g. PASS -> LENIENT is a demotion and blocks a round).
"""
import json, sys
from collections import Counter

old, new = sys.argv[1], sys.argv[2]
bad = 0
for cfg in ['def', 'ansi', 'tz', 'apl']:
    for f in ['cases.json', 'cases_spark_strict.json']:
        A = {(c['file'], c['config'], c['index']): c for c in json.load(open(f'{old}/{cfg}/{f}'))}
        B = {(c['file'], c['config'], c['index']): c for c in json.load(open(f'{new}/{cfg}/{f}'))}
        ch = [(k, A[k]['outcome'], B[k]['outcome']) for k in set(A) & set(B) if A[k]['outcome'] != B[k]['outcome']]
        print(cfg, f, 'removed', len(set(A) - set(B)), 'added', len(set(B) - set(A)), dict(Counter((a, b) for _, a, b in ch)))
        for k, a, b in sorted(ch)[:20]:
            print('   ', k, a, '->', b)
        bad += sum(1 for _, a, b in ch if a == 'PASS')
print('changes away from PASS:', bad)
sys.exit(1 if bad else 0)
