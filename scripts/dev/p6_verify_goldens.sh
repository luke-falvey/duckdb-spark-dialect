#!/bin/bash
# WIP (P6 combiner): re-record on JDK 17 every golden changed since <base> and compare with the committed pickle
# (rows of unordered queries compared as multisets, as test/harness.py does; py4j "calling oN." normalised).
# usage: verify_goldens.sh <worktree> <base> ; re-records goldens changed since <base> on JDK 17, compares contents
set -e
cd "$1"; BASE=$2
source /home/user/work/venv/bin/activate
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 PATH=/usr/lib/jvm/java-17-openjdk-amd64/bin:$PATH
changed=$(git diff --name-only $BASE HEAD -- test/golden | grep -E "\.pkl(\.gz)?$")
[ -z "$changed" ] && { echo "no changed goldens"; exit 0; }
files=""; ansi=""
for g in $changed; do
  rel=${g#test/golden/}; slug=$(dirname "$rel"); n=$(basename "$rel"); n=${n%.gz}; n=${n%.pkl}
  c="test/cases/${n//__//}"; [ -f "$c" ] || { echo "?? no case for $g"; continue; }
  if [ "$slug" = "ansi.enabled=true" ] && ! grep -q "@matrix" "$c"; then ansi="$ansi $c"; else files="$files $c"; fi
done
files=$(echo $files | tr ' ' '\n' | sort -u); ansi=$(echo $ansi | tr ' ' '\n' | sort -u)
java -version 2>&1 | grep -m1 version
[ -n "$files" ] && python3 test/make_golden.py $files >/dev/null 2>&1
[ -n "$ansi" ] && python3 test/make_golden.py --config spark.sql.ansi.enabled=true $ansi >/dev/null 2>&1
python3 - "$changed" <<'PY'
import sys,subprocess,pickle,gzip,re
_n=lambda x: re.sub(r'calling o\d+\.','calling oN.',repr(x))
# rows of a query without a top-level ORDER BY are compared as a multiset by the harness (test/harness.py
# ordered()), so a Spark scan-order change there is not a golden difference; compare those rows sorted
def _canon(v):
    if isinstance(v,dict) and isinstance(v.get('rows'),list) and 'order by' not in str(v.get('sql','')).lower():
        v=dict(v); v['rows']=sorted(v['rows'],key=repr)
    return v
def norm(x):
    if isinstance(x,dict):
        return _n({k:_canon(v) for k,v in x.items()})
    return _n(x)
bad=0
for g in sys.argv[1].split():
    old=subprocess.run(['git','show','HEAD:'+g],capture_output=True,check=True).stdout
    new=open(g,'rb').read()
    un=lambda b: pickle.loads(gzip.decompress(b) if g.endswith('.gz') else b)
    same = norm(un(old))==norm(un(new))
    if not same: bad+=1
    print(('same   ' if same else 'DIFFER ')+g)
print('differing goldens:',bad)
PY
git status -s test/golden | grep -v '^ M' || true
