"""Generate test/spark35_error_classes.json from Spark's error-classes.json at v3.5.10: every error class, its
SQLSTATE (null where Spark 3.5 defines none) and its sub-classes.

In Spark 3.5 `SparkThrowable.getSqlState()` is a pure function of the main error class (the part before the first
`.`) through this file (`ErrorClassesJsonReader.getSqlState`); sub-classes carry no SQLSTATE. The harness uses the
table to give a dialect error the SQLSTATE of the class it reports, and to check that the class exists in Spark.

usage: python scripts/gen_error_classes.py /path/to/spark   (a checkout of apache/spark at v3.5.10)
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
source = Path(sys.argv[1]) / "common" / "utils" / "src" / "main" / "resources" / "error" / "error-classes.json"
raw = json.loads(source.read_text())
table = {name: {"sqlState": entry.get("sqlState"), "subClass": sorted(entry.get("subClass", {}))}
         for name, entry in sorted(raw.items())}
out = ROOT / "test" / "spark35_error_classes.json"
out.write_text(json.dumps({"source": "apache/spark v3.5.10 common/utils/src/main/resources/error/error-classes.json",
                           "classes": table}, indent=1) + "\n")
print(f"{len(table)} classes, {sum(1 for e in table.values() if e['sqlState'])} with a SQLSTATE -> {out}")
