# Behaviour notes

Changes in behaviour that a user of the dialects can notice, with the evidence for them.

## Operator operand types: the lenient dialect rejects what Spark rejects

Before this change the lenient dialect (`spark`) kept DuckDB's implicit casts for several operand types of the comparison and arithmetic
operators, and ran statements that Spark 3.5.10's analyzer rejects. It now raises Spark's error class at analysis for
exactly the pairs Spark rejects; the strict dialect already did for most of them, and now also for the map comparisons
and collection arithmetic below. Nothing Spark accepts is rejected.

Evidence: a sweep of `=`, `<>`, `<`, `<=`, `>`, `>=`, `<=>`, `+`, `-`, `*`, `/`, `%` over 14 operand types (INT, BIGINT,
DOUBLE, DECIMAL, STRING, BOOLEAN, DATE, TIMESTAMP, BINARY, INTERVAL, ARRAY, MAP, STRUCT, NULL; 2352 statements of the form
`SELECT <literal> <op> <literal>`), run through Spark 3.5.10's analyzer and both dialects, with
`spark.sql.ansi.enabled` false and true. Both dialects now agree with Spark on every one of the 2352 x 4 statements.
Regression cases: `test/cases/operator_types.sql` (recorded from Spark).

### Statements that ran in the lenient dialect and are now an analysis error

`spark.sql.ansi.enabled=false` (the default): 64 operand pairs.

| operator | Spark's error class | pairs | left/right operand types |
|---|---|---:|---|
| `%` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | double/boolean, string/boolean, boolean/double, boolean/string |
| `+` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 1 | array/array |
| `+` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 2 | bigint/date, date/bigint |
| `-` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 1 | date/bigint |
| `/` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 18 | int/boolean, bigint/boolean, double/boolean, decimal/boolean, string/boolean, boolean/int, boolean/bigint, boolean/double, boolean/decimal, boolean/string, boolean/null, null/boolean, null/date, null/timestamp, null/binary, null/array, null/map, null/struct |
| `/` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 1 | boolean/boolean |
| `<` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `<` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `<=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>=` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 4 | int/boolean, bigint/boolean, boolean/int, boolean/bigint |
| `>=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |

`spark.sql.ansi.enabled=true`: 48 operand pairs (a boolean ordered against a number was already rejected under ANSI).

| operator | Spark's error class | pairs | left/right operand types |
|---|---|---:|---|
| `%` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 2 | double/boolean, boolean/double |
| `%` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 2 | string/boolean, boolean/string |
| `+` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 1 | array/array |
| `+` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 2 | bigint/date, date/bigint |
| `-` | DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE | 1 | date/bigint |
| `/` | DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES | 16 | int/boolean, bigint/boolean, double/boolean, decimal/boolean, boolean/int, boolean/bigint, boolean/double, boolean/decimal, boolean/null, null/boolean, null/date, null/timestamp, null/binary, null/array, null/map, null/struct |
| `/` | DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE | 3 | string/boolean, boolean/string, boolean/boolean |
| `<` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<=>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `<>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |
| `>=` | DATATYPE_MISMATCH.INVALID_ORDERING_TYPE | 3 | map/map, map/null, null/map |

Examples: `SELECT 1 <= true`, `SELECT 1 / true`, `SELECT DATE'2020-01-01' + 1L` (use `+ 1`: Spark's date_add takes an
INT), `SELECT map(1, 1) = map(1, 1)`, `SELECT array(1) + array(1)` (DuckDB concatenated the lists; use `concat`).

### Statements that failed at execution and now fail at analysis

138 more pairs (`/`: 114, `%`: 24, in both ANSI modes), such as `DATE'2020-01-01' / DATE'2020-01-01'` or
`'a' % array(1)`, were already errors in the lenient dialect, but only when executed (a DuckDB conversion or binder
error during execution); they are now Spark's DATATYPE_MISMATCH at analysis, like the strict dialect.

### Cost

The checks compare the two operand types once when the operator is bound; nothing runs per row. Latency A/B of the
build before and after (bench/latency_bench.py, tiny statements, median of 300 runs, three alternating rounds, warm
connection): no measurable change; the geometric mean of the after/before ratios is 0.94 in the lenient dialect and
0.96 in the strict one (run-to-run noise).

TPC-H at scale factor 0.1 in the lenient dialect (bench/ab.py, the two builds interleaved): the geometric mean of the
after/before ratios over the 22 queries is 1.013. The two queries outside noise on the first pass did not reproduce:
Q02 (1.18) measured 1.006 over 25 runs and Q01 (1.06) measured 1.000 [0.980, 1.025] over 41 runs. PREPARE of Q01 and
Q02 takes the same time in both builds (2.5 ms and 5.0–5.3 ms), so the bind-time checks add no visible cost.
