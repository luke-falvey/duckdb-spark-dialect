"""The differential fuzzer over real tables: t and u as parquet tables in Spark and in both dialects, instead of the
views of VALUES that test/fuzz/gen.py's setup creates. The table-semantics gate since round 43 (nightly.yml, part
`tables`): Spark has only the table plan over a parquet table, which the oracle's ConvertToLocalRelation exclusion used
to approximate over the views. Its first runs (seeds 9164 / 9165,
budget 3,000) found a CHAR / VARCHAR table-column class the views cannot reach (a view's CAST(... AS CHAR(5)) is a
plain string). Same arguments as differential.py:

    python test/fuzz/tables_fixture.py --seed 9165 --budget 3000 --depth 4 [--conf-fuzz] --out DIR

The fixture's TIMESTAMP_NTZ '0001-01-01 00:00:00' needs spark.sql.parquet.datetimeRebaseModeInWrite / InRead =
CORRECTED to be written (both engines check it); conf-fuzz re-creates the tables after a time zone change as it does
the views (DROP TABLE IF EXISTS first)."""
import re
import runpy
import sys
from pathlib import Path

FUZZ = Path(__file__).resolve().parent
sys.path.insert(0, str(FUZZ.parent))
sys.path.insert(0, str(FUZZ))
import engines  # noqa: E402
import gen  # noqa: E402

REBASE = ("spark.sql.parquet.datetimeRebaseModeInWrite", "spark.sql.parquet.datetimeRebaseModeInRead")
_views = gen.setup_statements


def table_statements():
    """gen.setup_statements() with each `CREATE OR REPLACE TEMPORARY VIEW x AS <query>` as a parquet table filled by
    the same query (the same rows, column types and nullability)."""
    out = [f"SET {key} = CORRECTED" for key in REBASE]
    cols = ", ".join(f"{col} {typ}" for col, _, typ in gen.COLUMNS)
    for stmt in _views():
        m = re.match(r"CREATE OR REPLACE TEMPORARY VIEW (\w+) AS (SELECT .*)", stmt, re.S)
        if not m:
            raise SystemExit(f"unexpected fixture statement: {stmt[:80]}")
        name, query = m.group(1), m.group(2)
        out += [f"DROP TABLE IF EXISTS {name}", f"CREATE TABLE {name} ({cols}) USING parquet",
                f"INSERT INTO {name} {query}"]
    return out


def main():
    gen.setup_statements = table_statements
    init = engines.SparkOracle.__init__

    def oracle_init(self, *args, **kwargs):
        # (the setup's SET is not enough for a restarted Spark session before its setup replays)
        init(self, *args, **kwargs)
        for key in REBASE:
            self.set_conf(key, "CORRECTED")

    engines.SparkOracle.__init__ = oracle_init
    sys.argv[0] = str(FUZZ / "differential.py")
    runpy.run_path(sys.argv[0], run_name="__main__")


if __name__ == "__main__":
    main()
