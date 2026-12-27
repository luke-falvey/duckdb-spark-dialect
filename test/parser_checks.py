"""DuckDB-side parser checks that have no Spark golden: max_expression_depth (plan item 11) and the class and
position of spark_strict's rejections (plan item 12).

usage: python test/parser_checks.py [--dialect spark|spark_strict] [-k substring] [-v]

Each check runs in a fresh worker process (a crash is reported as CRASH, not lost) that loads the extension in
DuckDB's dialect, optionally sets DuckDB's `max_expression_depth` (spark_strict's SET only stores a Spark conf,
so the limit is set before the dialect is selected), selects the dialect and runs one statement. A check expects
either rows or an error whose text contains a substring. Exit status 1 when a check fails.
"""
import argparse
import atexit
from datetime import datetime, timedelta
import itertools
import multiprocessing as mp
import re
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engines import error_class_of, extension_path, first_line, use_utc  # noqa: E402

N = 100_000  # "very deep": far beyond any limit, must fail cleanly


def chain(op, n, term="1"):
    return "SELECT " + f" {op} ".join([term] * n)


def nest(prefix, n, inner, suffix=""):
    return "SELECT " + prefix * n + inner + suffix * n


MAX_DEPTH = "Max expression depth limit of"
TOO_DEEP = "Expression is nested too deeply"

# Inferred label on 789de1b3, for an argument with no Spark pretty-name rewrite.
ASSERT_CALL = "assert_true(a[0], 'bad')"
ASSERT_LABEL = "assert_true(a[0], bad)"  # Spark's generated name (phase 7)
ASSERT_FROM = " from values (array(true)) as t(a)"
TS_CALL = "to_timestamp('20240305', 'yyyyMMdd')"
TS_NAME = "to_timestamp(20240305, yyyyMMdd)"  # Spark's generated names (phase 7)
TS_YEAR_NAME = f"year({TS_NAME})"
TS_SUBST = "to_timestamp('20240305','${fmt}')"
ELT_CALL = "elt(2, 'a', 'b')"
ELT_LABEL = "elt(2, a, b)"
DAY_CALL = "date_sub(timestamp_ntz '2024-01-05', '1.2')"
DAY_CASE = f"case when false then {DAY_CALL} else date '2024-01-05' end"


def date_day_name_checks():
    ansi = ["set spark.sql.ansi.enabled=true"]
    for dialect in ("spark", "spark_strict"):
        # Spark's generated names (phase 7)
        label = "date_sub(TIMESTAMP_NTZ '2024-01-05 00:00:00', 1.2)"
        case_label = f"CASE WHEN false THEN {label} ELSE DATE '2024-01-05' END"
        for expr, name, suffix, expected in [(DAY_CALL, label, " limit 0", []), (DAY_CASE, case_label, "", [[True]])]:
            witness = "limit" if suffix else "case"
            query = f"select {expr}, {expr} as named{suffix}"
            yield (f"date_literal_days_{witness}_schema", None, ("script_schema", ansi, query),
                   [[name, "DATE"], ["named", "DATE"]], [dialect])
            yield (f"date_literal_days_{witness}_lookup", None,
                   ("script", ansi, f"with q as ({query}) select `{name}` = named from q"), expected, [dialect])


SORT_SUBST = "system.spark.sort_array(array('${foo}'),true)"
SORT_SUBST_LABEL = "sort_array(array(), true)"  # Spark names by the substituted text (phase 7)
TUPLE_TRANSFORM = "transform(array(1), x -> (x, 2))"
TUPLE_ZIP = "zip_with(array(1), array(2), (x, y) -> (y, x))"
TUPLE_TRANSFORM_LABEL = ("transform(array(1), lambdafunction(named_struct(x, namedlambdavariable(), col2, 2), "
                         "namedlambdavariable()))")  # Spark's name (the tuple is CreateStruct)
TUPLE_ZIP_LABEL = ("zip_with(array(1), array(2), lambdafunction(named_struct(y, namedlambdavariable(), x, "
                   "namedlambdavariable()), namedlambdavariable(), namedlambdavariable()))")  # Spark's name


def tuple_label_checks():
    for kind, call, label, outer in (
            ("transform", TUPLE_TRANSFORM, TUPLE_TRANSFORM_LABEL, f"size({TUPLE_TRANSFORM_LABEL})"),
            ("zip", TUPLE_ZIP, TUPLE_ZIP_LABEL, f"size({TUPLE_ZIP_LABEL})")):
        for depth, expr, header, dialects in (
            ("direct", call, label, ["spark", "spark_strict"]),
            ("outer", f"size({call})", outer, ["spark", "spark_strict"]),
        ):
            key = f"lambda_tuple_label_{kind}_{depth}"
            yield (key, None, ("column_names", f"select {expr}, {expr} as chosen"), [[header, "chosen"]], dialects)
            read = f"size(`{header}`)" if depth == "direct" else f"`{header}`"
            alias = "size(chosen)" if depth == "direct" else "chosen"
            yield (key + "_cte", None, f"with c as (select {expr}, {expr} as chosen) select {read}, {alias} from c",
                   [[1, 1]], dialects)

# (name, max_expression_depth or None for the default 1000, sql, expected[, dialects]); expected is the rows,
# ("error", substring) or ("error_at", substring, offset of the caret DuckDB prints under the query)
_FILES = Path(__file__).resolve().parent / "cases"  # a directory with files
_FIXTURES = Path(__file__).resolve().parent / "fixtures" / "files"
_ONE = _FIXTURES / "one"
_SCRATCH = Path(tempfile.mkdtemp(prefix="spark_dialect_checks_"))  # the locations the checks write to
atexit.register(shutil.rmtree, _SCRATCH, ignore_errors=True)
_PLACES = itertools.count()


def _place():
    """a location that does not exist yet, below a new directory of its own"""
    return f"{_SCRATCH}/{next(_PLACES)}/x"


def _new(format="parquet"):
    return f"create table t (id int) using {format} location '{_place()}'"


_SELF = _place()
_LOCATION_ERROR = ("error", "[UNSUPPORTED_FEATURE] The feature is not supported: ")
LOCATION = [
    ("existing_files", [], f"create table t (id int) using orc location '{_FILES}'", _LOCATION_ERROR),
    ("existing_file_uri", [], f"create table t (id int) using orc location 'file://{_FILES}/arrays.sql'"
     if (_FILES / "arrays.sql").exists() else f"create table t (id int) using orc location 'file://{_FILES}'",
     _LOCATION_ERROR),
    ("existing_path_option", [], f"create table t (id int) using orc options (path '{_FILES}')",
     _LOCATION_ERROR),
    ("as_select", [], f"create table t using orc location '{_place()}' as select 1 as id", _LOCATION_ERROR),
    ("no_columns", [], f"create table t using parquet location '{_place()}'", ("error", "[UNABLE_TO_INFER_SCHEMA]")),
    ("no_columns_path", [], f"create table t using parquet options (path '{_place()}')",
     ("error", "[UNABLE_TO_INFER_SCHEMA]")),
    ("definition", [_new()], "show columns in t", [["id"]]),
    ("select", [_new()], "select * from t", []),
    ("subquery", [_new()], "select 1 where exists (select * from t)", []),
    ("select_orc", [_new("orc")], "select * from t", _LOCATION_ERROR),
    ("rowid", [_new()], "select rowid from t", _LOCATION_ERROR, ["spark"]),
    ("insert", [_new()], "insert into t values (1)", [[1]]),
    ("insert_overwrite", [_new()], "insert overwrite t values (1)", [[1]]),
    ("view", [_new(), "create temporary view v as select * from t"], "select * from v", []),
    ("view_orc", [_new("orc"), "create temporary view v as select * from t"], "select * from v",
     _LOCATION_ERROR),
    ("select_csv", [_new("csv")], "select * from t", []),
    ("insert_csv", [_new("csv")], "insert into t values (1)", [[1]]),
    ("insert_select", [_new("json"), "insert into t values (1)", "insert into t select id + 1 from t"],
     "select * from t order by id", [[1], [2]]),
    ("insert_orc", [_new("orc")], "insert into t values (1)", _LOCATION_ERROR),
    ("insert_returning", [_new()], "insert into t values (1) returning id", _LOCATION_ERROR, ["spark"]),
    ("update", [_new(), "insert into t values (1)"], "update t set id = 2", _LOCATION_ERROR, ["spark"]),
    ("delete", [_new(), "insert into t values (1)"], "delete from t where id = 1", _LOCATION_ERROR, ["spark"]),
    ("overwrite_self", [_new(), "insert into t values (1)"], "insert overwrite t select * from t",
     ("error", "[UNSUPPORTED_OVERWRITE.TABLE]")),
    ("overwrite_error_keeps", [_new(), "insert into t values (1)"], "insert overwrite t select 'x' from range(1)",
     ("error", "")),
    # files are written by the Spark dialects only, with the optimizer's passes
    ("insert_other_dialect", [_new(), "reset current_dialect"], "insert into t values (1)", _LOCATION_ERROR),
    ("insert_no_optimizer", [_new(), "PRAGMA disable_optimizer"], "insert into t values (1)", _LOCATION_ERROR, ["spark"]),
    ("directory", [f"insert overwrite directory '{_SELF}' using json select 1 a"], f"select * from json.`{_SELF}`", [[1]]),
    ("directory_orc", [], f"insert overwrite directory '{_place()}' using orc select 1 a", _LOCATION_ERROR),
    ("directory_hive", [], f"insert overwrite directory '{_place()}' select 1 a", ("error", "")),
    ("set_location_managed", ["create table t (id int) using parquet", "insert into t values (1)"],
     f"alter table t set location '{_place()}'", _LOCATION_ERROR),
    ("direct_csv_empty", [], f"select * from csv.`{_FIXTURES}/text/basic/empty.csv`", _LOCATION_ERROR),
    ("csv_zone", [f"create temporary view v (a timestamp) using csv options (path '{_FIXTURES}/text/basic/a.csv', "
                  "timeZone 'Asia/Tokyo')"], "select * from v", _LOCATION_ERROR),
    # files whose reading is not emulated: an error, never other rows than Spark's
    ("direct_remote", [], "select * from parquet.`s3://bucket/x`", _LOCATION_ERROR),
    ("direct_orc", [], f"select * from orc.`{_FILES}`", _LOCATION_ERROR),
    ("file_name_join", [], f"select input_file_name() from parquet.`{_ONE}` a join parquet.`{_ONE}` b using (id)",
     _LOCATION_ERROR),
    ("file_block", [], f"select input_file_block_start() from parquet.`{_ONE}`", _LOCATION_ERROR),
    ("legacy_zone", [], f"create table t using parquet as select * from parquet.`{_FIXTURES}/legacy/zone`", ("error",
     "[UNSUPPORTED_FEATURE] The feature is not supported: timestamps before")),
    ("nanoseconds", [], f"select * from parquet.`{_FIXTURES}/other/nanos.parquet`", ("error", "Illegal Parquet type")),
    ("widening", [f"create table t (i bigint) using parquet location '{_FIXTURES}/declared.parquet'"], "select * from t",
     _LOCATION_ERROR),
    ("if_not_exists", ["create table t (id int) using parquet", "insert into t values (1)",
                       f"create table if not exists t (id int) using parquet location '{_FILES}'"], "select * from t", [[1]]),
    ("add_partition", ["create table t (id int, p int) using parquet partitioned by (p)"],
     f"alter table t add partition (p = 1) partition (p = 2) location '{_FILES}'", _LOCATION_ERROR),
    ("add_partition_uri", ["create table t (id int, p int) using parquet partitioned by (p)"],
     f"alter table t add if not exists partition (p = 2) location 'file://{_FILES}'", _LOCATION_ERROR),
    ("add_partition_new", ["create table t (id int, p int) using parquet partitioned by (p)",
                           f"alter table t add partition (p = 1) location '{_place()}' partition (p = 2)"],
     "show partitions t", [["p=1"], ["p=2"]]),
    ("none", ["create table t (id int) using parquet", "insert into t values (1)"], "select * from t", [[1]]),
]

CHECKS = [
    *tuple_label_checks(),
    # the tokenizer's pending state is kept per tokenized text: a statement that parses other SQL while the outer text
    # is transformed (PRAGMA show_tables) leaves the later statements' ${x} references and quoted names pending
    ("pending_state_pragma_variable", None, ("script", ["set v.ps = 5"], "PRAGMA show_tables; SELECT ${v.ps} AS a"),
     [[5]], ["spark"]),
    ("pending_state_pragma_quoted_name", None, ("script", ["create temp view ps_t as select 1 as a"],
     'PRAGMA show_tables; SELECT ps_t."a" FROM ps_t'), ("error", "[PARSE_SYNTAX_ERROR] Syntax error at or near '\"a\"'"),
     ["spark"]),
    ("pending_state_later_statement", None, ("script", ["set v.ps = 5"], "SELECT 1; SELECT ${v.ps} + 1 AS a"), [[6]]),
    # SET with a ';' inside a literal of the value: one SET to Spark, INVALID_SET_SYNTAX; a ';' after the literal ends it
    ("set_semicolon_doubled_quote", None, "SET k.e = 'a'';'", ("error", "[INVALID_SET_SYNTAX]")),
    ("set_semicolon_in_call", None, "SET k.f = concat('a', ';')", ("error", "[INVALID_SET_SYNTAX]")),
    ("set_semicolon_escaped_quote", None, "SET k.a = 'it\\';s'", ("error", "[INVALID_SET_SYNTAX]")),
    ("set_then_statement", None, "SET k.x = 'it''s'; SELECT ';'", [[";"]]),
    # RESET ${k} with more than the key: the substituted text is no key (ResetCommand)
    ("reset_variable_key_with_text", None, ("script", ["set v.rk = my.key"], "RESET x ${v.rk}"),
     ("error", "[_LEGACY_ERROR_TEMP_0043]")),
    ("lambda_tuple_native_row", None, ("script", ["reset current_dialect"],
     "select row(10, 20)[2], (1, 2) in ((1, 2), (3, 4))"), [[20, True]]),
    ("stack_count_native", None, ("script", ["reset current_dialect"],
     "select stack(coalesce(2, 2), 1, 2, 3)"), ("error", "stack does not exist")),
    *((f"stack_count_shadow_padding_{dialect}", None, ("script", ["reset current_dialect",
       "create macro list_resize(xs, n) as xs", f"set current_dialect='{dialect}'"],
       "select stack(3, 7)"), [[7], [None], [None]], [dialect]) for dialect in ("spark", "spark_strict")),
    ("stack_count_spelled_helper", None, "select stack(coalesce(system.spark.typed_literal(cast(2 as tinyint)), 1), 1)",
     [[1], [None]], ["spark"]),  # a foldable INT count (Stack.checkInputDataTypes), evaluated at analysis
    ("stack_count_spelled_sign", None, "select stack(coalesce(0, system.spark.negative(0.5)), 1)",
     ("error", "UNEXPECTED_INPUT_TYPE"), ["spark"]),  # DECIMAL count: Spark checks the INT type first
    *((f"timestamp_positive_limit_{ansi}_{op}_{seconds}", None,
       ("fetch_error_class" if error else "script", [f"set spark.sql.ansi.enabled={ansi}"],
        f"select unix_micros({op}({seconds}L as timestamp))"),
       [["CAST_INVALID_INPUT"]] if error else [[micros]])
      for ansi in ("false", "true") for op in ("cast", "try_cast")
      for seconds, micros in ((9223372036854, 9223372036854000000), (9223372036855, None))
      for error in (ansi == "true" and op == "cast" and micros is None,)),
    # enforceReservedKeywords rejects a reserved word taken as a name, not one in its grammatical place
    ("reserved_keywords_grammatical_places", None, ("script",
     ["set spark.sql.ansi.enabled=true", "set spark.sql.ansi.enforceReservedKeywords=true"],
     "select count(distinct x), count(all x), sum(all x) from (select all x from values (1) t(x) union all "
     "select x from values (2) t(x) intersect distinct select 2 except all select 3) as s"), [[2, 2, 3]]),
    ("reserved_keyword_alias_rejected", None, ("script",
     ["set spark.sql.ansi.enabled=true", "set spark.sql.ansi.enforceReservedKeywords=true"],
     "select 1 as all"), ("error", "[PARSE_SYNTAX_ERROR] Syntax error at or near 'all'")),
    ("timestamp_reserved_micros_stored", None, ("script",
     ["create table offsets using parquet as select interval 1 microsecond as d, interval 1 month as m"],
     "select (cast(-9223372036855L as timestamp) + d) is null, "
     "timestamp '2024-01-31' + m = timestamp '2024-02-29', "
     "timestamp '2024-03-31' - m = timestamp '2024-02-29' from offsets"), [[True, True, True]]),
    *((f"timestamp_reserved_micros_{ansi}", None, ("script", [f"set spark.sql.ansi.enabled={ansi}"],
       "select k, (t + d) is null, (d + t) is null, (t - (-d)) is null, unix_micros(t + d) "
       "from (select k, cast(s as timestamp) as t, d from values "
       "(1, -9223372036855L, interval 1 microsecond), (2, -9223372036855L, interval 2 microseconds), "
       "(3, 9223372036854L, interval 775807 microseconds), (4, 9223372036854L, interval 775806 microseconds), "
       "(5, 0L, cast(null as interval second)) as v(k, s, d)) as inputs order by k"),
       [[1, True, True, True, None], [2, False, False, False, -9223372036854775806],
        [3, True, True, True, None], [4, False, False, False, 9223372036854775806], [5, True, True, True, None]])
      for ansi in ("false", "true")),
    *((f"timestamp_native_infinities_{dialect}", None, ("script", ["reset current_dialect",
       "create table edges as select timestamp 'infinity' as hi, timestamp '-infinity' as lo",
       f"set current_dialect='{dialect}'"],
       "select hi + interval 1 microsecond = hi, interval 1 microsecond + lo = lo, lo - interval 1 microsecond = lo "
       "from edges"), [[True, True, True]], [dialect]) for dialect in ("spark", "spark_strict")),
    ("collect_set_qualified_map", None, "explain select system.spark.collect_set(map(1, 2))",
     ("error", "[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE]"), ["spark_strict"]),
    ("collect_set_scalar_subquery", None, "select collect_set((select 7))", [[[7]]]),
    ("collect_set_lenient", None, "select collect_set(v), collect_list(v) "
     "from values (map(1, 2)), (map(1, 2)), (null) as inputs(v)",
     [[[{1: 2}], [{1: 2}, {1: 2}]]], ["spark"]),
    ("collect_set_native", None, ("script", ["reset current_dialect"],
     "select system.spark.collect_set(v), list(distinct v) from (values (map([1], [2]))) as inputs(v)"),
     [[[{1: 2}], [{1: 2}]]], ["spark"]),
    ("collect_set_native_name", None, ("script", ["reset current_dialect"],
     "select column_name from (describe select system.spark.collect_set(v) from (values (1)) as inputs(v))"),
     [['"system".spark.collect_set(v)']], ["spark"]),
    ("collect_set_native_interval_equality", None, ("script", ["reset current_dialect"],
     "select len(system.spark.collect_set(v)), len(system.spark.collect_set([v])), "
     "len(list(distinct v)), len(list(distinct [v])) "
     "from (values (interval '1 month'), (interval '30 days')) as inputs(v)"), [[2, 2, 1, 1]], ["spark"]),
    ("collect_set_other_schema", None, ("script", ["reset current_dialect", "create schema spark",
     "create macro spark.collect_set(x) as 42", "set current_dialect='spark_strict'"],
     "select spark.collect_set(map(1, 2))"), [[42]], ["spark_strict"]),
    ("collect_set_names", None, ("column_names", "select collect_set(v), collect_list(v), collect_set(v) as kept "
     "from values (1) as inputs(v)"), [["collect_set(v)", "collect_list(v)", "kept"]]),
    # collect_set is an aggregate (FILTER binds); spark_strict raises Spark's input type error first
    ("collect_set_rand_filter", None, "select size(collect_set(map(1, 2)) filter (where rand(5) >= 0))", [[1]],
     ["spark"]),
    ("collect_set_rand_filter_strict", None, "explain select collect_set(map(1, 2)) filter (where rand(5) >= 0)",
     ("error", "[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE]"), ["spark_strict"]),
    ("collect_set_nondeterministic_filter", None, "explain select collect_set(1) filter (where rand(5) >= 0)",
     ("error", "[_LEGACY_ERROR_TEMP_1024]"), ["spark_strict"]),
    ("collect_set_rows_window", None, "select collect_set(v) over (rows between unbounded preceding and current row) "
     "from values (1) as inputs(v)", [[[1]]]),
    ("collect_set_expression_window", None, "select collect_set(v) over (order by v + 1) as kept "
     "from values (1) as inputs(v)", [[[1]]]),
    # EXPLAIN must fail: these are analysis errors, not errors deferred to execution.
    *[(f"sort_array_{case}_{ansi}", None, ("script", [f"set spark.sql.ansi.enabled={ansi}"], "explain " + sql),
       ("error", diagnostic), ["spark_strict"])
      for ansi in ("false", "true")
      for case, sql, diagnostic in (
          ("unused_direction", "with q as (select sort_array(array(1), coalesce(true, false))) select 1",
           "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]"),
          ("qualified_direction", "select system.spark.sort_array(array(1, 2), coalesce(false, true))",
           "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]"),
          *[(f"qualified_map_{direction}", f"select SYSTEM.spark.Sort_Array(array(map(1, 2)), {direction})",
             "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]") for direction in ("true", "false")],
          *[(f"named_map_{direction}", f"select system.spark.sort_array(a => array(map(1, 2)), ascending => {direction})",
             "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]") for direction in ("true", "false")],
          ("reordered_baseline", "select system.spark.sort_array(ascending => true, a => array(2, 1))",
           "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]"),
          ("map", "select sort_array(collect_list(k)) from values (map(1, 2)) as t(k) where false",
           "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
          ("nested_map", "select sort_array(cast(null as array<struct<a:array<map<int,int>>>>), false)",
           "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
          ("calendar", "select sort_array(array(named_struct('i', make_interval(1))))",
           "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
          ("missing_input", "select sort_array(missing_input, false)", 'Referenced column "missing_input"'),
          ("map_bad_literal", "select sort_array(array(map(1, 2)), 1)", "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
          ("baseline_precedence", "select sort_array(array(map(1, 2)), coalesce(true, false))",
           "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]"),
      )],
    *[(f"sort_array_{case}_{ansi}", None, ("script", [f"set spark.sql.ansi.enabled={ansi}"], sql), rows)
      for ansi in ("false", "true")
      for case, sql, rows in (
          ("unused_valid", "with q as (select sort_array(array(1), true)) select 1", [[1]]),
          ("qualified_valid", "select system.spark.sort_array(array(2, 1), true), system.spark.sort_array(array(1, 2), false)",
           [[[1, 2], [2, 1]]]),
          ("named_valid", "select system.spark.sort_array(a => array(1, 2), ascending => false)", [[[2, 1]]]),
          ("extrema_isolation", "select array_min(array(map(1, 2), map(1, 1)))[1], "
           "array_max(array(map(1, 2), map(1, 1)))[1]", [[1, 2]]),
          ("nested_valid", "select sort_array(array(array(2), array(1))), "
           "sort_array(array(named_struct('a', 2), named_struct('a', 1)))[0].a", [[[[1], [2]], 1]]),
          ("bool_null", "select sort_array(array(false, null, true), false), sort_array(null), sort_array(array(null))",
           [[[True, False, None], None, [None]]]),
          ("range_valid", "select sort_array(array(interval '2' day, interval '1' day))[0] = interval '1' day", [[True]]),
          ("comparator", "select array_sort(array(map(1, 2), map(1, 1)), (a, b) -> a[1] - b[1])[0][1]", [[1]]),
      )],
    *[(f"sort_array_other_schema_{schema}_{ansi}", None, ("script", ["reset current_dialect", f"create schema {schema}",
       f"create macro {schema}.sort_array(a, d) as 42", "set current_dialect='spark_strict'",
       f"set spark.sql.ansi.enabled={ansi}"], f"select {schema}.sort_array(array(1), coalesce(true, false)), "
       f"{schema}.sort_array(array(map(1, 2)), true)"), [[42, 42]], ["spark_strict"])
      for ansi in ("false", "true") for schema in ("other", "spark")],
    ("sort_array_qualified_labels", None, ("column_names",
     "select system.spark.sort_array(v,true), nvl(system.spark.sort_array(v,true),v) from values (array(1)) as t(v)"),
     [["sort_array(v, true)", "nvl(sort_array(v, true), v)"]]),
    ("sort_array_substitution_labels", None, ("column_names",
     f"select {SORT_SUBST}, nvl({SORT_SUBST}, array('s')), {SORT_SUBST} as kept"),
     [[SORT_SUBST_LABEL, f"nvl({SORT_SUBST_LABEL}, array(s))", "kept"]]),
    ("sort_array_substitution_outer", None,
     f"with q as (select {SORT_SUBST}) select `{SORT_SUBST_LABEL}` from q", [[[""]]]),
    ("sort_array_user_macro_label", None, ("script", ["reset current_dialect", "create schema spark",
     "create macro spark.sort_array_input(x) as x", "set current_dialect='spark_strict'"],
     "with q as (select memory.spark.sort_array_input(x) from values (3) as t(x)) "
     "select `memory.spark.sort_array_input(x)` from q"), [[3]], ["spark_strict"]),
    ("sort_array_qualified_outer_lookup", None,
     'with q as (select system.spark.sort_array(v,true) from values (array(2,1)) as t(v)) '
     'select `sort_array(v, true)` from q', [[ [1, 2] ]]),
    ("sort_array_qualified_lenient", None,
     "select system.spark.sort_array(array(map(1, 2), map(1, 1)), true)[0][1]", [[1]], ["spark"]),
    ("sort_array_qualified_native", None, ("script", ["reset current_dialect"],
     "select system.spark.sort_array([map([1],[2]), map([1],[1])], true)[1][1]"), [[1]]),
    ("sort_array_native", None, ("script", ["reset current_dialect"],
     "select list_sort([map([1], [2]), map([1], [1])])[1][1]"), [[1]]),
    ("sort_array_lenient", None, "select sort_array(array(map(1, 2), map(1, 1)))[0][1]", [[1]], ["spark"]),
    *[("sort_array_labels", None, ("column_names", "select sort_array(v), sort_array(v, false) as d "
                                   "from values (array(1)) as t(v)"), [[label, "d"]], [dialect])
      for dialect, label in (("spark", "sort_array(v, true)"), ("spark_strict", "sort_array(v, true)"))],
    ("sort_array_fixed", None, ("script", ["reset current_dialect",
     "create temp view fixed as select cast(null as map(int,int)[2]) as v", "set current_dialect='spark_strict'"],
     "explain select sort_array(v) from fixed"), ("error", 'type "ARRAY<MAP<INT,INT>>"'), ["spark_strict"]),
    ("by_orderability_exists_schema", None, ("column_names",
     "select max_by(v, k) filter (where exists (select 1)), "
     "min_by(v, k) filter (where exists (select 1)) as m from values (3, 1), (7, 2) as t(v, k)"),
     [["max_by(v, k) FILTER (WHERE exists())", "m"]]),
    ("by_orderability_exists_outer", None,
     "with q as (select max_by(v, k) filter (where exists (select 1)) from values (3, 1), (7, 2) as t(v, k)) "
     'select `max_by(v, k) FILTER (WHERE exists())` from q', [[7]]),
    *[(f"by_orderability_{name}_{case}", None, sql.format(name=name), ("error", diagnostic), ["spark_strict"])
      for name in ("min_by", "max_by")
      for case, sql, diagnostic in (
          ("filter_type_first", "select {name}(1, map(1, 2)) filter (where 7)", "[_LEGACY_ERROR_TEMP_1025]"),
          ("window_filter_key_first", "select {name}(1, map(1, 2)) filter (where false) over ()",
           "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
          ("window_distinct_key_first", "select {name}(distinct 1, map(1, 2)) over ()",
           "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE]"),
          ("window_filter_valid_key", "select {name}(1, 2) filter (where false) over ()", "[_LEGACY_ERROR_TEMP_1030]"),
          ("window_distinct_valid_key", "select {name}(distinct 1, 2) over ()", "[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED]"),
      )],
    ("offset_nulls_token_boundaries", None,
     "select LaG(v)IgNoRe /* separator */ NuLlS OvEr(order by n), `LeAd`(v) ReSpEcT\nNuLlS over(order by n) "
     "from values (1, 4), (2, null), (3, 6) as t(n,v) order by n", [[None, None], [4, 6], [4, None]]),
    ("offset_nulls_names", None, ("column_names",
     "select lag(v) ignore nulls over w, lead(v) respect nulls over w, lag(v) ignore nulls over w as kept "
     "from values (1, 2) as t(n,v) window w as (order by n)"),
     # Spark's Lag / Lead print without IGNORE NULLS (golden: types/offset_window_null_treatment.sql)
     [["lag(v, 1, NULL) OVER (ORDER BY n ASC NULLS FIRST ROWS BETWEEN -1 FOLLOWING AND -1 FOLLOWING)",
       "lead(v, 1, NULL) OVER (ORDER BY n ASC NULLS FIRST ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING)", "kept"]]),
    ("offset_nulls_alias", None, ("column_names", "select lag(1) over (order by 1) `ignore nulls`"),
     [["ignore nulls"]]),
    *[(f"postfix_offset_column_{fn}_{treatment}", None,
       f"explain select {fn}(v,n) {treatment} nulls over (order by n) from values (1,7) as t(n,v)",
       ("error", "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT]"), ["spark_strict"])
      for fn in ("lag", "lead") for treatment in ("ignore", "respect")],
    ("postfix_offset_parameter", None, ("params", "select lag(v, cast(? as int) + 1, 9) ignore nulls "
     "over (order by n) from values (1,7), (2,8) as t(n,v) order by n", [0]), [[9], [7]], ["spark_strict"]),
    ("postfix_offset_bigint_parameter", None, ("params", "select lead(1, ?) respect nulls over (order by 1)",
     [2147483648]), ("error", "[_LEGACY_ERROR_TEMP_1035]"), ["spark_strict"]),
    ("postfix_offset_unresolved", None, "explain select lead(1, missing) respect nulls over (order by 1)",
     ("error", "missing"), ["spark_strict"]),
    ("postfix_offset_typed_null_analysis", None, ("script",
     ["explain select lead(1, cast(null as int)) respect nulls over (order by 1)"], "select 1"),
     [[1]], ["spark_strict"]),
    ("postfix_offset_parameter_and_reference", None, ("params",
     "select lag(1, n + cast(? as int)) ignore nulls over (order by n) from values (1) as t(n)", [1]),
     ("error", "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT]"), ["spark_strict"]),
    ("postfix_offset_unevaluated_operands", None, ("script",
     ["explain select lead(cast(raise_error('value') as int), 1 + 1, cast(raise_error('default') as int)) "
      "respect nulls over (order by 1)"], "select 1"), [[1]], ["spark_strict"]),
    ("postfix_offset_no_operand_evaluation", None, "explain select lag(cast(raise_error('value') as int), n, "
     "cast(raise_error('default') as int)) ignore nulls over (order by n) from values (1) as t(n)",
     ("error", "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT]"), ["spark_strict"]),
    ("postfix_offset_name", None, ("column_names", "select lag(v, 2, n) ignore nulls over (order by n) "
     "from values (1,7) as t(n,v)"),
     [["lag(v, 2, n) OVER (ORDER BY n ASC NULLS FIRST ROWS BETWEEN -2 FOLLOWING AND -2 FOLLOWING)"]]),
    ("postfix_offset_lenient", None, "select lag(v, n, 9) respect nulls over (order by n) "
     "from values (0,7), (1,8) as t(n,v) order by n", [[7], [7]], ["spark"]),
    ("postfix_offset_native", None, ("script", ["reset current_dialect"], "select lead(v, n, 9 ignore nulls) "
     "over (order by n) from (values (0,7), (1,8)) as t(n,v) order by n"), [[7], [9]], ["spark"]),
    *[(f"offset_nulls_invalid_{i}", None, f"select lag(1) {suffix}", ("error", "Parser Error"))
      for i, suffix in enumerate(("ignore nulls respect nulls over (order by 1)", "respect nulls",
                                  "ignore nullsx over (order by 1)", "ignore_nulls over (order by 1)",
                                  "`ignore` nulls over (order by 1)", "ignore `nulls` over (order by 1)"))],
    ("offset_nulls_duplicate_inside", None, "select lead(1 respect nulls) ignore nulls over (order by 1)",
     ("error", "Cannot specify NULL treatment twice")),
    ("offset_nulls_unsupported_sum", None, "select sum(1) ignore nulls over (order by 1)",
     ("error", "Postfix NULL treatment is only supported")),
    # Spark's functionCall takes a NULL treatment after the call (grammar audit, primaryExpression / functionCall
    # IGNORE NULLS OVER): first_value / last_value take it, as inside the call
    *[(f"offset_nulls_postfix_{func}", None, f"select {func}(1) ignore nulls over (order by 1)", [[1]])
      for func in ("first_value", "last_value")],
    ("offset_nulls_suffix_name", None, "select mylag(1) ignore nulls over (order by 1)",
     ("error", "Postfix NULL treatment is only supported"), ["spark"]),
    ("offset_nulls_argument_order", None, "select lag(v order by n) ignore nulls over (order by n) "
     "from values (1, 2) as t(n,v)", ("error", "requires a plain lag or lead call")),
    ("offset_nulls_qualified", None, "select main.lag(1) respect nulls over (order by 1)",
     ("error", "Postfix NULL treatment is only supported")),
    ("offset_nulls_native_postfix", None, ("script", ["reset current_dialect"],
     "select lag(1) ignore nulls over (order by 1)"), ("error", "Parser Error"), ["spark"]),
    ("offset_nulls_native_inside", None, ("script", ["reset current_dialect"],
     "select lead(v ignore nulls) over (order by n) from (values (1, 4), (2, null), (3, 6)) as t(n,v) order by n"),
     [[6], [6], [None]], ["spark"]),
    ("offset_nulls_lenient_inside", None,
     "select lead(v ignore nulls) over (order by n) from values (1, 4), (2, null), (3, 6) as t(n,v) order by n",
     [[6], [6], [None]], ["spark"]),
    ("offset_default_fallback_name", None, ("column_names",
     "select lag(v, 1, d) over (order by n), lead(v, 1, d) over (order by n) as following_value "
     "from values (1, 2, 3) as t(n, v, d)"),
     [["lag(v, 1, d) OVER (ORDER BY n ASC NULLS FIRST ROWS BETWEEN -1 FOLLOWING AND -1 FOLLOWING)", "following_value"]]),
    ("offset_default_native", None, ("script", ["reset current_dialect"],
     "select lag(v, 1, d) over (order by n) from (values (1, 2, 3.9)) as t(n, v, d)"), [[4]]),
    ("offset_default_lenient", None,
     "select lag(v, 1, cast(null as date)) over (order by n) from values (1, 2) as t(n, v)", [[None]], ["spark"]),
    # Companion strict checks for controls whose lenient rows differ from the Spark oracle.
    ("offset_default_interval_units", None, ("script", ["set spark.sql.ansi.enabled=true"],
     "select lead(interval '2' day, 1, '1') over (order by n), lag(interval '2' hour, 1, '-3') over (order by n) "
     "from values (1) as t(n)"), [[timedelta(days=1), timedelta(hours=-3)]], ["spark_strict"]),
    *[(f"offset_default_timestamp_offset_{ansi}", None, ("script", [f"set spark.sql.ansi.enabled={ansi}"],
       "select lag(v, 1, d) over (order by n), lead(v, 1, d) over (order by n) "
       "from values (1, timestamp '2000-01-01', '2021-03-14 02:30:00+05:00') as t(n, v, d)"),
       [[datetime(2021, 3, 13, 21, 30)] * 2], ["spark_strict"]) for ansi in ("false", "true")],
    ("by_orderability_names", None, ("column_names",
     "select max_by(v, k), min_by(v, k) as m from values (1, 2) as t(v, k)"), [["max_by(v, k)", "m"]]),
    ("by_orderability_window_name", None, ("column_names",
     "select min_by(v, k) over () from values (1, 2) as t(v, k)"), [["min_by(v, k) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"]]),
    ("by_orderability_outer_names", None,
     "with q as (select min_by(v, k) over (), max_by(v, k) over () as m from values (1, 2) as t(v, k)) "
     "select `min_by(v, k) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)`, m from q", [[1, 1]]),
    ("by_orderability_filter_label", None, ("column_names",
     "select max_by(v, k) filter (where v > 0) from values (1, 2) as t(v, k)"),
     [["max_by(v, k) FILTER (WHERE (v > 0))"]]),
    ("by_orderability_filter_missing_key", None, "select min_by(1, missing_key) filter (where 7)",
     ("error", 'Referenced column "missing_key"'), ["spark_strict"]),
    ("by_orderability_filter_missing_predicate", None,
     "select max_by(1, map(1, 2)) filter (where missing_predicate)",
     ("error", 'Referenced column "missing_predicate"'), ["spark_strict"]),
    ("by_orderability_window_missing_key", None, "select min_by(1, missing_key) filter (where false) over ()",
     ("error", 'Referenced column "missing_key"'), ["spark_strict"]),
    ("by_orderability_window_missing_value", None, "select max_by(distinct missing_value, map(1, 2)) over ()",
     ("error", 'Referenced column "missing_value"'), ["spark_strict"]),
    ("by_orderability_window_missing_order", None, "select min_by(distinct 1, map(1, 2)) over (order by missing_key)",
     ("error", 'Referenced column "missing_key"'), ["spark_strict"]),
    ("by_orderability_other_window", None, "select sum(1) filter (where false) over ()",
     ("error", "Window aggregate function with filter predicate is not supported yet"), ["spark_strict"]),
    ("by_orderability_native_filter_cast", None, ("script", ["reset current_dialect"],
     "select cast(7 as boolean), max_by(1, 2) filter (where 7)"), [[True, 1]]),
    ("by_orderability_nested_window", None,
     "select nvl(min_by(v, k) over (), 0) from values (1, 2) as t(v, k)", [[1]]),
    ("by_orderability_nested_label", None, ("column_names",
     "select nvl(min_by(v, k) over (), 0) from values (1, 2) as t(v, k)"),
     [["nvl(min_by(v, k) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), 0)"]]),
    ("by_orderability_window_null_winner", None,
     "select max_by(v, k) over () from values (1, 1), (null, 2) as t(v, k)", [[None], [None]], ["spark_strict"]),
    ("by_orderability_lenient_window_null_winner", None,
     # Spark's MaxMinBy returns the NULL value of the extreme row, also in a window (live 3.5.10: NULL, NULL)
     "select max_by(v, k) over () from values (1, 1), (null, 2) as t(v, k)", [[None], [None]], ["spark"]),
    ("by_orderability_lenient", None,
     "select max_by(v, array(map(1, k))), min_by(v, make_interval(k)) from values ('x', 2), ('y', 1) as t(v, k)",
     [["x", "y"]], ["spark"]),
    ("by_orderability_native", None, ("script", ["reset current_dialect"],
     "select max_by(v, map([1], [k])), min_by(v, k) from (values (3, 1), (7, 2)) t(v, k)"), [[7, 3]]),
    ("extrema_outer_lookup", None,
     "with q as (select min(v), max(v) as m from values (2), (1) as t(v)) select `min(v)`, m from q", [[1, 2]]),
    ("extrema_native_map", None, ("script", ["reset current_dialect"],
     "select min(v) = map([1], [1]), max(v) = map([1], [2]) from (values (map([1], [2])), (map([1], [1]))) t(v)"),
     [[True, True]]),
    ("extrema_lenient_map", None,
     "select min(v)[1], max(v)[1] from values (map(1, 2)), (map(1, 1)) as t(v)", [[1, 2]], ["spark"]),
    ("map_key_lenient_string", None, "select map_contains_key(map(1, 'a'), '1')", [[True]], ["spark"]),
    ("map_key_native_string", None,
     ("script", ["reset current_dialect"], "select map_contains(map([1], ['a']), '1')"), [[True]]),
    *date_day_name_checks(),
    ("date_literal_days_labels", None, ("script", ["set spark.sql.ansi.enabled=true"],
     "with q as (select date_add(d, n), date_sub(d, n) as prev from values (date '2024-01-05', 2) as t(d, n)) "
     "select `date_add(d, n)` = date '2024-01-07', prev = date '2024-01-03' from q"), [[True, True]]),
    ("date_literal_days_native", None, ("script", ["reset current_dialect"],
     "select date_add(date '2024-01-05', interval '2 days') = timestamp '2024-01-07'"), [[True]]),
    ("date_literal_days_lenient", None, "select date_add(date '2024-01-05', 2l) = date '2024-01-07'", [[True]], ["spark"]),
    ("date_string_subtraction_labels", None, ("script", ["set spark.sql.ansi.enabled=true"],
     "with q as (select d - s, d - s as elapsed from values (date '2024-03-11', '2024-03-09') as t(d, s)) "
     "select `(d - s)` = interval '2' day, elapsed = `(d - s)` from q"), [[True, True]]),
    ("date_string_subtraction_native", None, ("script", ["set spark.sql.ansi.enabled=true", "reset current_dialect"],
     "select typeof(date '2024-03-11' - date '2024-03-09'), date '2024-03-11' - date '2024-03-09'"),
     [["BIGINT", 2]]),
    ("date_string_subtraction_prepared_today", None, ("script", [
     "set spark.sql.ansi.enabled=true", "set spark.sql.session.timeZone=-12:00",
     "create table clock_check(d date) using parquet",
     "prepare elapsed as select (date '1970-01-01' - 'today') = (date '1970-01-01' - d) from clock_check",
     "set spark.sql.session.timeZone=+14:00", "insert into clock_check select current_date()"],
     "execute elapsed"), [[True]], ["spark"]),
    ("date_string_subtraction_left_once", None, ("script", ["reset current_dialect", "create sequence day_number",
     "set current_dialect=spark", "set spark.sql.ansi.enabled=true"],
     "select (date '1970-01-01' + cast(nextval('day_number') as int) - s) = interval '1' day "
     "from values ('1970-01-01') as inputs(s)"), [[True]], ["spark"]),
    ("date_string_subtraction_baseline_subquery", None, ("script", ["set spark.sql.ansi.enabled=true"],
     "select (select cast(null as date)) - (select cast(raise_error('unused') as string))"),
     [[None]]),
    ("elt_index_error_first", None, "select elt(cast(raise_error('bad index') as int), raise_error('bad choice'))",
     ("error", "bad index")),
    ("elt_output_names", None, ("column_names", f"select {ELT_CALL}, {ELT_CALL} as explicit_name"),
     [[ELT_LABEL, "explicit_name"]]),
    ("elt_outer_lookup", None,
     f"with q as (select {ELT_CALL}, {ELT_CALL} as explicit_name) select `{ELT_LABEL}`, explicit_name from q",
     [["b", "b"]]),
    ("assert_bind_output_names", None,
     ("column_names", f"select {ASSERT_CALL}, {ASSERT_CALL} as explicit_name{ASSERT_FROM}"),
     [[ASSERT_LABEL, "explicit_name"]], ["spark_strict"]),
    ("timestamp_format_schema", None,
     ("column_names", f"select {TS_CALL}, year({TS_CALL}), {TS_CALL} as explicit_name"),
     [[TS_NAME, TS_YEAR_NAME, "explicit_name"]], ["spark_strict"]),
    ("timestamp_format_cte_lookup", None,
     f"with q as (select {TS_CALL}, year({TS_CALL})) select `{TS_NAME}`, `{TS_YEAR_NAME}` from q",
     [[datetime(2024, 3, 5), 2024]], ["spark_strict"]),
    ("timestamp_format_substituted_lookup", None,
     ("script", ["set fmt=yyyyMMdd"],
      f"with q as (select to_timestamp('20240305', '${{fmt}}')) select `{TS_NAME}` from q"),
     [[datetime(2024, 3, 5)]], ["spark_strict"]),
    ("timestamp_format_scalar_subquery_lookup", None,
     f"with q as (select (select {TS_CALL})) select `scalarsubquery()` from q",
     [[datetime(2024, 3, 5)]], ["spark_strict"]),
    ("timestamp_format_coalesce_substituted_lookup", None,
     ("script", ["set fmt=yyyyMMdd"],
      f"with q as (select coalesce({TS_SUBST}, null)) select `coalesce({TS_NAME}, NULL)` from q"),
     [[datetime(2024, 3, 5)]], ["spark_strict"]),
    ("assert_bind_outer_lookup", None,
     f"with q as (select {ASSERT_CALL}{ASSERT_FROM}) select `{ASSERT_LABEL}` from q", [[None]], ["spark_strict"]),
    *[(f"assert_bind_invalid_{kind}_{ansi}", None,
       ("script", [f"set spark.sql.ansi.enabled = {ansi}"], f"explain select assert_true(true, {message})"),
       ("error", "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]"), ["spark_strict"])
      for kind, message in [("array", "array(1)"), ("map", "map(1,2)"), ("struct", "named_struct('a',1)")]
      for ansi in ["true", "false"]],
    ("assert_bind_atomic_messages", None,
     "select assert_true(true, 23), assert_true(true, cast(null as int)), assert_true(true, x'41'), "
     "assert_true(true, date'2020-01-01'), assert_true(true, interval 1 month)", [[None] * 5], ["spark_strict"]),
    ("assert_bind_calendar_message", None, "select assert_true(true, make_interval(1))",
     ("error", "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE]"), ["spark_strict"]),
    ("assert_bind_calendar_message_ansi", None,
     ("script", ["set spark.sql.ansi.enabled = true"], "select assert_true(true, make_interval(1))"),
     [[None]], ["spark_strict"]),
    ("assert_bind_message_once", None,
     ("after_error", ["reset current_dialect", "create sequence calls", "set current_dialect = 'spark_strict'",
                      "select assert_true(x, (select cast(system.main.nextval('calls') as string))) "
                      "from values (false), (false), (false) as t(x)"],
      "select system.main.currval('calls')"), [[1]], ["spark_strict"]),
    # ---- item 11: max_expression_depth is enforced while parsing, in both directions ----
    ("limit20_chain50_add", 20, chain("+", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_cmp", 20, chain("=", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_concat", 20, chain("||", 50, "'a'"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_mul", 20, chain("*", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_chain50_bitor", 20, chain("|", 50), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_subscript50", 20, "SELECT x" + "[0]" * 50 + " FROM (SELECT array(1) AS x)",
     ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_parens50", 20, nest("(", 50, "1", ")"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_unary50", 20, nest("- ", 50, "1"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_not50", 20, nest("NOT ", 50, "true"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    ("limit20_array50", 20, nest("array(", 50, "1", ")"), ("error", "Parser Error: " + MAX_DEPTH + " 20")),
    # within the limit
    ("limit20_parens10", 20, nest("(", 10, "1", ")"), [[1]]),
    ("limit20_chain8_add", 20, chain("+", 8), [[8]]),
    # AND / OR chains are flattened (ConjunctionExpression), like in DuckDB's dialect: not limited
    ("limit20_chain50_and", 20, chain("AND", 50, "true"), [[True]]),
    ("limit20_chain50_or", 20, chain("OR", 50, "false"), [[False]]),
    # a raised limit is honoured (the Spark dialect used to cap it at 1000)
    ("limit5000_chain3000_add", 5000, chain("+", 3000), [[3000]]),
    ("limit5000_chain3000_cmp", 5000, "SELECT " + chain("+", 2999)[7:] + " = 2999", [[True]]),
    ("limit5000_unary3000", 5000, nest("- ", 3000, "1"), [[1]]),
    ("limit5000_not3000", 5000, nest("NOT ", 3000, "true"), [[True]]),
    ("limit5000_parens3000", 5000, nest("(", 3000, "1", ")"), [[1]]),
    ("limit5000_abs1500", 5000, nest("abs(", 1500, "-1", ")"), [[1]]),
    # the default limit
    ("default_chain1200_add", None, chain("+", 1200), ("error", "Parser Error: " + MAX_DEPTH + " 1000")),
    ("default_parens900", None, nest("(", 900, "1", ")"), [[1]]),
    # very deep input: a clean error, no crash, also on the large-stack helper thread
    ("deep_parens", None, nest("(", N, "1", ")"), ("error", MAX_DEPTH + " 1000")),
    ("deep_unary", None, nest("- ", N, "1"), ("error", MAX_DEPTH + " 1000")),
    ("deep_not", None, nest("NOT ", N, "true"), ("error", MAX_DEPTH + " 1000")),
    ("deep_abs", None, nest("abs(", N, "1", ")"), ("error", MAX_DEPTH + " 1000")),
    ("deep_case", None, nest("CASE WHEN true THEN ", N, "1", " END"), ("error", MAX_DEPTH + " 1000")),
    ("deep_lambda", None, nest("x -> ", N, "1"), ("error", MAX_DEPTH + " 1000")),
    ("deep_chain_add", None, chain("+", N), ("error", MAX_DEPTH + " 1000")),
    ("deep_chain_and", None, chain("AND", N, "true"), [[True]]),
    ("deep_subscript", None, "SELECT x" + "[0]" * N + " FROM (SELECT array(1) AS x)", ("error", MAX_DEPTH + " 1000")),
    ("deep_in", None, "SELECT 1 " + "IN (1 " * N + ")" * N, ("error", MAX_DEPTH + " 1000")),
    # nesting deeper than the helper thread's stack budget fails cleanly even when the limit allows it
    ("limit1e6_deep_parens", 1_000_000, nest("(", N, "1", ")"), ("error", TOO_DEEP)),
    ("limit1e6_deep_unary", 1_000_000, nest("- ", N, "1"), ("error", TOO_DEEP)),
    # ---- written column names (item 18) stay out of subqueries without a SELECT block around them ----
    # UPDATE / DELETE: the lenient dialect's (DuckDB's); spark_strict raises Spark's error (plan D1)
    ("names_update_in_subquery", None, "CREATE TABLE nd (a INT, b INT) USING parquet; INSERT INTO nd VALUES (1, 1), "
     "(2, 5); UPDATE nd SET B = 0 WHERE A IN (SELECT b)", [[1]], ["spark"]),
    ("names_update_scalar_subquery", None, "CREATE TABLE nd (a INT, b INT) USING parquet; INSERT INTO nd VALUES (1, 1); "
     "UPDATE nd SET B = (SELECT a) WHERE A = 1", [[1]], ["spark"]),
    ("names_delete_exists", None, "CREATE TABLE nd (a INT, b INT) USING parquet; INSERT INTO nd VALUES (1, 1), "
     "(2, 5); DELETE FROM nd WHERE EXISTS (SELECT A) AND a = 2", [[1]], ["spark"]),
    ("names_order_by_subquery", None, "SELECT a FROM VALUES (1, 2), (2, 3) AS t(a, b) ORDER BY (SELECT b)",
     [[1], [2]], ["spark"]),  # Spark has no correlated subquery in ORDER BY (order_by_correlated.sql)
    ("names_limit_subquery", None, "SELECT A FROM VALUES (1), (2) AS t(a) LIMIT (SELECT 1)", [[1]], ["spark"]),
    # rewritten aggregates (mode -> mode_pick(histogram(x)), WITHIN GROUP -> list) are still aggregates for HAVING
    ("having_mode_rewritten", None, "SELECT k FROM VALUES (1, 2), (1, 3) AS t(k, x) GROUP BY k HAVING mode(x) > 0",
     [[1]]),
    ("having_percentile_cont_rewritten", None,
     "SELECT k FROM VALUES (1, 2), (1, 3) AS t(k, x) GROUP BY k HAVING percentile_cont(0.5) WITHIN GROUP (ORDER BY x) > 0",
     [[1]]),
    # mode ties as Spark's OpenHashMap slot order (Spark 3.5.10: 1 of {1, 2}, 'b' of {'a', 'b', 'c'})
    ("mode_tie_slot_order", None,
     "SELECT mode(b), (SELECT mode(s) FROM VALUES ('a'), ('b'), ('c') AS u(s)) FROM VALUES (1), (2) AS t(b)",
     [[1, "b"]]),
    ("percentile_approx_distinct_names", None, ("column_names",
     "SELECT approx_percentile(DISTINCT x, 0.5), percentile_approx(DISTINCT x, 0.5, 100) FROM VALUES (1), (2) AS t(x)"),
     [["approx_percentile(DISTINCT x, 0.5, 10000)", "percentile_approx(DISTINCT x, 0.5, 100)"]]),
    # Spark 3.5.10 accepts the frame it gives a window without ORDER BY (ResolveWindowFrame) written out
    ("percentile_window_whole_partition", None,
     "SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED "
     "FOLLOWING) FROM VALUES (1), (2) AS t(x)", [[1.0], [1.0]]),
    ("percentile_window_other_frame", None,
     "SELECT percentile_disc(0.25) WITHIN GROUP (ORDER BY x) OVER (ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
     "FROM VALUES (1), (2) AS t(x)", ("error", "INVALID_WINDOW_SPEC_FOR_AGGREGATION_FUNC"), ["spark_strict"]),
    ("percentile_approx_distinct_accuracy", None,
     "SELECT percentile_approx(DISTINCT x, 0.5, 0) FROM VALUES (1), (2) AS t(x)",
     ("error", "VALUE_OUT_OF_RANGE"), ["spark_strict"]),
    # Spark 3.5.10: a scalar subquery is not foldable (CheckAnalysis.checkLimitLikeClause)
    ("names_limit_subquery_strict", None, "SELECT A FROM VALUES (1), (2) AS t(a) LIMIT (SELECT 1)",
     ("error", "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE"), ["spark_strict"]),
    # a select-list column that exists nowhere: DuckDB's column-not-found error, not the written name's alias
    ("names_unresolved_column", None, "SELECT A, nosuch FROM VALUES (1) AS t(a)",
     ("error", 'Referenced column "nosuch" not found in FROM clause')),
    ("names_unresolved_column_ctas", None, "CREATE TABLE nd USING parquet AS SELECT nosuch FROM VALUES (1) AS t(a)",
     ("error", 'Referenced column "nosuch" not found in FROM clause')),
    # long literal texts fail cleanly (no regex recursion per character), with and without the legacy day-time pattern
    ("long_legacy_day_time", None, "SET spark.sql.legacy.fromDayTimeString.enabled=true; SELECT interval '"
     + "1" * 50_000 + ":1' hour to second", ("error", "_LEGACY_ERROR_TEMP_0063")),
    ("long_timestamp_zone", None, "SELECT TIMESTAMP '2020-01-01 " + "1" * 200_000 + "Z'",
     ("error", "INVALID_TYPED_LITERAL")),
    # a rewritten interval literal ends with its statement: the reparse under a lexical setting reads only it
    ("reparse_day_time_then_select", None, "SET spark.sql.legacy.fromDayTimeString.enabled=true; "
     "SELECT interval '10 11:12' day to minute; SELECT 5", [[5]]),
    ("reparse_day_time_second_then_select", None, "SET spark.sql.legacy.fromDayTimeString.enabled=true; "
     "SELECT interval '10 11:12:13.5' day to second;SELECT 2", [[2]]),
    ("reparse_escaped_then_select", None, "SET spark.sql.legacy.fromDayTimeString.enabled=true; "
     "SET spark.sql.parser.escapedStringLiterals=true; SELECT interval '10 11:12:13.5' day to second, 'a\\b';"
     "SELECT 2", [[2]]),
    # size(map_from_arrays()) is not folded (and no out-of-bounds read)
    ("size_map_from_arrays_no_args", None, "SELECT size(map_from_arrays())", ("error", "map_from_arrays")),
    # spark_strict's table-argument rewrites are applied after the scan: a generator call whose TABLE argument comes
    # after a nested FROM-item call replaces that call too (one error call, not two overlapping edits)
    *((f"table_argument_enclosing_{name}", None, ("script", ["reset current_dialect",
       "create table t as select 1 as c1", "create table u as select 1 as c1", "set current_dialect='spark_strict'"],
       f"select * from {name}(1, (select * from range(table(t))), table(u))".replace("explode(1, ", "explode(")),
       ("error", f'Cannot resolve "{name}" due to data type mismatch: the table argument'), ["spark_strict"])
      for name in ("explode", "stack")),
    # many table arguments in one FROM list (linear: the parse scaling check's table_args shape)
    ("table_argument_many", None, ("script", ["reset current_dialect", "create table t as select 1 as c1",
     "set current_dialect='spark_strict'"], "select * from " + ", ".join(["range(table(t))"] * 300)),
     ("error", "[UNEXPECTED_INPUT_TYPE] Parameter 2 of function `range`"), ["spark_strict"]),
    # tables and queries over files that the dialects do not read or write: never an empty table in place of the files.
    # Spark runs these, so they have no golden
    *((f"location_{name}", None, ("script", list(setup), sql), *expected) for name, setup, sql, *expected in LOCATION),
    # EXTRACT('year' FROM d): the Spark dialects take only an identifier as the field (PARSE_SYNTAX_ERROR at FROM);
    # their grammar change must leave DuckDB's default dialect, which also accepts a string field, as it is
    ("extract_string_field_default_dialect", None,
     ("script", ["reset current_dialect"], "SELECT EXTRACT('year' FROM DATE '2019-08-12')"), [[2019]]),
    ("extract_string_field_spark", None, "SELECT EXTRACT('year' FROM DATE '2019-08-12')",
     ("error", "[PARSE_SYNTAX_ERROR] Syntax error at or near 'FROM'")),
]


def accepted(name, sql):
    """valid SQL that mentions SET / RESET as an alias must not be read as a SET statement"""
    return (name, None, sql, ("accepted",))


def at(sql, token, message, nth=1):
    """spark_strict rejects `sql` with `message`, the caret under the nth occurrence of `token`"""
    offset = -1
    for _ in range(nth):
        offset = sql.index(token, offset + 1)
    name = f"strict_{len(STRICT):02d}_" + (re.sub(r"[^a-z0-9]+", "", token.lower()) or "op")
    return (name, None, sql, ("error_at", message, offset), ["spark_strict"])


CHECKS += [
    accepted("alias_set_explain", "EXPLAIN SELECT 1 AS set, 2"),
    accepted("alias_reset_explain", "EXPLAIN SELECT 1 AS reset, 2 AS b"),
    accepted("alias_set_prepare", "PREPARE p AS SELECT 1 AS set, 2"),
    accepted("alias_set_explain_where", "EXPLAIN SELECT x AS set FROM VALUES (1) t(x) WHERE t.x = 1"),
    accepted("explain_many_set_columns", "EXPLAIN SELECT " + ", ".join(["1 AS set"] * 20000)),
]

# user text of 1 MB where the dialect used std::regex, which recursed once per character (each was a SIGSEGV): SET
# value checks, ${var} substitution, TBLPROPERTIES redaction, SHOW ... LIKE patterns and names, the zone of a
# special DATE literal, and the std::regex fallback (lookaround / backreferences) of split / parse_url
MB = 1_000_000
MB_DIGITS = "1" * MB
REDACT_SETUP = ["CREATE TABLE rx_t (a INT) USING parquet TBLPROPERTIES ('k' = '" + "x" * MB + "token')"]
CHECKS += [
    ("mb_set_int", None, ("script", [f"SET spark.sql.adaptive.coalescePartitions.initialPartitionNum = {MB_DIGITS}x"],
                          "SELECT 1"), ("error", "should be int, but was 1111"), ["spark_strict"]),
    ("mb_set_double", None, ("script", [f"SET spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin = "
                                        f"{MB_DIGITS}.5e3x"], "SELECT 1"), ("error", "should be double, but was 1111")),
    ("mb_set_bytes", None, ("script", [f"SET spark.sql.adaptive.coalescePartitions.minPartitionSize = {MB_DIGITS}kbx"],
                            "SELECT 1"), ("error", "Failed to parse byte string: 1111"), ["spark_strict"]),
    ("mb_set_time", None, ("script", [f"SET spark.sql.broadcastTimeout = {MB_DIGITS}minx"], "SELECT 1"),
     ("error", "Failed to parse time string: 1111"), ["spark_strict"]),
    ("mb_substitute_unclosed", None, "SELECT length('" + "${a" * (MB // 3) + "')", [[MB - 1]]),
    ("mb_substitute_dollar_brace", None, "SELECT length('" + "${" * (MB // 2) + "')", [[MB]]),
    ("mb_substitute_references", None, ("script", ["SET v.x = 'ab'"], "SELECT length('" + "${v.x}" * (MB // 6) + "')"),
     [[(MB // 6) * 4]]),
    ("mb_redact_show_create", None, ("script", REDACT_SETUP, "SHOW CREATE TABLE rx_t"),
     [["CREATE TABLE spark_catalog.default.rx_t (\n  a INT)\nUSING parquet\nTBLPROPERTIES (\n"
       "  'k' = '*********(redacted)')\n"]]),
    ("mb_show_like_pattern", None, "SHOW FUNCTIONS LIKE '" + "a" * MB + "'", []),
    # a pattern part long enough for the helper thread, after a short one (the compiled-pattern cache is per thread)
    ("show_like_long_part", None, "SHOW FUNCTIONS LIKE 'abs|" + "b" * 1000 + "'", [["abs"]]),
    ("mb_show_like_stars", None, "SHOW FUNCTIONS LIKE '" + "a*" * (MB // 2) + "'", []),
    ("show_like_10k_name", None, ("script", ["CREATE TEMP VIEW v" + "a" * 10000 + " AS SELECT 1"],
                                  "SHOW TABLES LIKE 'v*'"), [["", "v" + "a" * 10000, True]]),
    ("mb_date_today_zone", None, "SELECT DATE 'today " + "a" * MB + "'", ("error", "INVALID_TYPED_LITERAL")),
    ("mb_split_lookahead", None, "SELECT size(split(repeat('a', 1000000), '(?=a)'))", [[MB]]),
    ("mb_split_lookahead_deep", None, "SELECT size(split(repeat('a', 1000000) || 'b', '(?=a)a*b'))", [[2]]),
    ("mb_parse_url_lookahead_deep", None,
     "SELECT length(parse_url('http://h/p?k=' || repeat('a', 1000000), 'QUERY', '(?=k)k'))", [[MB]]),
]

SYNTAX = "[PARSE_SYNTAX_ERROR] Syntax error at or near "
ROUTINE = "[UNRESOLVED_ROUTINE] Cannot resolve function "
STRICT = []
for args in [
    # ---- item 12: strict rejections carry Spark's error class and the position of the construct ----
    ("SELECT a FROM VALUES (1) AS t(a) QUALIFY a = 1", "QUALIFY", SYNTAX + "'QUALIFY'"),
    ("SELECT * FROM VALUES (1) AS x(a) ASOF JOIN VALUES (1) AS y(b) ON a >= b", "ASOF", SYNTAX + "'ASOF'"),
    ("SELECT * FROM VALUES (1) AS x(a) POSITIONAL JOIN VALUES (1) AS y(b)", "POSITIONAL", SYNTAX + "'POSITIONAL'"),
    ("SELECT * FROM VALUES (1) AS t(a) USING SAMPLE 10%", "USING", SYNTAX + "'USING'"),
    ("SELECT * FROM VALUES (1) AS t(a) LIMIT 10 PERCENT", "10", SYNTAX),
    ("SELECT * FROM VALUES (1) AS t(a) LIMIT 10%", "10", SYNTAX + "'%'"),
    ("SELECT * EXCLUDE (a) FROM VALUES (1, 2) AS t(a, b)", "EXCLUDE", SYNTAX + "'EXCLUDE'"),
    ("SELECT * REPLACE (a + 1 AS a) FROM VALUES (1) AS t(a)", "REPLACE", SYNTAX + "'REPLACE'"),
    ("SELECT [1, 2]", "[", SYNTAX + "'['"),
    ("SELECT MAP {'k': 1}", "MAP", SYNTAX + "'MAP'"),
    ("SELECT lambda x: x + 1", "lambda", SYNTAX + "'lambda'"),
    ("SELECT a: 1", "a:", SYNTAX + "'a'"),
    ("SELECT try(1)", "try", ROUTINE + "`try`"),
    ("SELECT COLUMNS(*) FROM VALUES (1) AS t(a)", "COLUMNS", ROUTINE + "`columns`"),
    ("SELECT nosuchfn(1)", "nosuchfn", ROUTINE + "`nosuchfn`: it is not a Spark SQL function"),
    ("SELECT * FROM read_csv('x.csv')", "read_csv", "[UNRESOLVABLE_TABLE_VALUED_FUNCTION] Could not resolve `read_csv`"),
    ("SELECT CAST(1 AS UUID)", "UUID", "[UNSUPPORTED_DATATYPE]"),
    ("SELECT CAST(1 AS VARCHAR)", "VARCHAR", "[DATATYPE_MISSING_SIZE]"),
    ("SELECT CAST(1 AS INT[])", "[", SYNTAX + "'['"),
    ("SELECT CAST(1 AS DOUBLE PRECISION)", "DOUBLE", SYNTAX + "'PRECISION'"),
    ("SELECT 1, $$dollar$$", "$$", SYNTAX + "'$'"),
    ("SELECT 1, E'a'", "E'", "[UNSUPPORTED_TYPED_LITERAL]"),
    ("SELECT 1, $t$it's$t$, 'x'", "$t$", SYNTAX + "'$'"),
    # Spark has no '' escape: E 'it' is a typed literal and 's' a second literal it cannot take
    ("SELECT 1, E'it''s', 'x'", "'s'", SYNTAX + "''s''"),
    ("SELECT 1, ROW(1, 2)", "ROW", ROUTINE + "`row`"),
    ("INSERT INTO t VALUES (1) RETURNING a", "RETURNING", SYNTAX + "'RETURNING'"),
    ("INSERT OR REPLACE INTO t VALUES (1)", "OR", SYNTAX + "'OR'"),
    # '{' and '#' start no other expression: the alternatives are removed, DuckDB's own syntax error at the token
    ("SELECT 1, {'a': 1}", "{", "[PARSE_SYNTAX_ERROR] Syntax error at or near '{'"),
    ("SELECT #1 FROM VALUES (1) AS t(a)", "#", "[PARSE_SYNTAX_ERROR] Syntax error at or near '#'"),
]:
    STRICT.append(at(*args))
CHECKS += [(name, limit, sql, expected) + tuple(rest) for name, limit, sql, expected, *rest in STRICT]
CHECKS += [
    # the lenient dialect keeps DuckDB's syntax
    ("lenient_recursive_union_all", None,
     "with recursive rec_x(n) as (select 1 union all select n + 1 from rec_x where n < 3) "
     "select n from rec_x order by n", [[1], [2], [3]], ["spark"]),
    ("lenient_recursive_union_distinct", None,
     "with recursive rec_x(n) as (select 1 union select n + 1 from rec_x where n < 3) "
     "select n from rec_x order by n", [[1], [2], [3]], ["spark"]),
    ("lenient_struct_literal", None, "SELECT {'a': 1}.a", [[1]], ["spark"]),
    ("lenient_positional", None, "SELECT #1 FROM VALUES (5) AS t(a)", [[5]], ["spark"]),
    ("lenient_qualify", None, "SELECT a FROM VALUES (1), (2) AS t(a) QUALIFY row_number() OVER (ORDER BY a) = 2",
     [[2]], ["spark"]),
    ("lenient_columns", None, "SELECT COLUMNS(*) FROM VALUES (3) AS t(a)", [[3]], ["spark"]),
    # DuckDB's dollar-quoted and E'...' strings are not Spark-lexed: a quote or backslash inside them does not open
    # a Spark string that swallows the rest of the query
    ("lenient_dollar_tag_quote", None, "SELECT $t$it's$t$, 'a\\'b'", [["it's", "a'b"]], ["spark"]),
    ("lenient_dollar_quote", None, "SELECT $$it's$$, 'a\\tb', $a$ $$ ' $a$", [["it's", "a\tb", " $$ ' "]],
     ["spark"]),
    ("lenient_e_string", None, "SELECT E'it''s\\n', 'q\\'r'", [["it's\n", "q'r"]], ["spark"]),
    ("lenient_dollar_in_word", None, "SELECT 1 AS a$b$, 'x\\'y'", [[1, "x'y"]], ["spark"]),
    # DuckDB parses type strings as `CREATE TABLE tbl (dummy <type>)` in the session's dialect (host APIs: Python UDF
    # registration; read_csv types are not reachable in strict, which rejects the name): spark_strict rejects a user's CREATE TABLE without USING at planning, not there
    ("strict_type_probe_shape", None, "CREATE TABLE tbl (dummy INT)",
     ("error", "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]"), ["spark_strict"]),
    ("strict_type_probe_shape_ctas", None, "CREATE TABLE tbl AS SELECT 1 AS dummy",
     ("error", "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]"), ["spark_strict"]),
    ("strict_type_probe_using", None, "CREATE TABLE tbl (dummy INT) USING parquet", [], ["spark_strict"]),
    ("strict_type_probe_from_json", None,
     "SELECT from_json('{\"a\": [1], \"b\": {\"c\": \"x\"}}', 'a ARRAY<INT>, b STRUCT<c: STRING>, d INT')",
     [[{"a": [1], "b": {"c": "x"}, "d": None}]], ["spark_strict"]),
    # CHAR / VARCHAR in a schema string: Spark's UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING (ddl_dml.sql pins it against Spark)
    ("strict_type_probe_from_json_char", None,
     "SELECT from_json('{\"a\": [1], \"b\": {\"c\": \"x\"}}', 'a ARRAY<INT>, b STRUCT<c: VARCHAR(3)>, d CHAR(2)')",
     ("error", "[UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING]"), ["spark_strict"]),
    # the same decision for statements of one script: a nested type-string parse during an earlier statement's
    # binding (from_json's schema) must not change the verdict of a later CREATE TABLE
    ("strict_multi_nested_parse_no_using", None,
     ("multi", "SELECT from_json('{\"a\":1}','a INT'); CREATE TABLE fp4(a INT); INSERT INTO fp4 VALUES (7)",
      "SELECT 1"), ("error", "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]"), ["spark_strict"]),
    ("strict_multi_nested_parse_using", None,
     ("multi", "SELECT from_json('{\"a\":1}','a INT'); CREATE TABLE fp5(a INT) USING parquet; INSERT INTO fp5 "
      "VALUES (7)", "SELECT a FROM fp5"), [[7]], ["spark_strict"]),
    ("strict_multi_mixed_using", None,
     ("multi", "CREATE TABLE fp6(a INT) USING parquet; CREATE TABLE fp7(a INT)", "SELECT 1"),
     ("error", "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]"), ["spark_strict"]),
    ("strict_multi_mixed_using_2", None,
     ("multi", "CREATE TABLE fp8(a INT); CREATE TABLE fp9(a INT) USING parquet", "SELECT 1"),
     ("error", "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]"), ["spark_strict"]),
    ("strict_multi_ctas_using", None,
     ("multi", "CREATE TABLE fp10 USING parquet AS SELECT 1 AS a; CREATE TABLE fp11(a INT) USING parquet",
      "SELECT a FROM fp10"), [[1]], ["spark_strict"]),
    # a parse error leaves no state behind for the next statement
    ("strict_parse_error_then_create", None,
     ("script", ["CREATE TABLE fp12(a INT) USING parquet", "SELECT (("], "SELECT 1"),
     ("error", "Parser Error"), ["spark_strict"]),
    ("strict_explain_create_no_using", None, "EXPLAIN CREATE TABLE fp13(a INT)",
     ("error", "[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT]"), ["spark_strict"]),
    # the parser's mark for a CREATE TABLE without USING never reaches the catalog (the script resets the dialect)
    ("strict_mark_not_in_catalog", None,
     ("multi", "RESET current_dialect; CREATE TABLE fp14(a INT)",
      "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'fp14' AND len(map_keys(tags)) > 0"), [[0]],
     ["spark_strict"]),
    ("lenient_using_provider", None,
     ("multi", "CREATE TABLE fp15(a INT) USING parquet; CREATE TABLE fp16 USING org.apache.spark.sql.parquet AS "
      "SELECT 2 AS a", "SELECT a FROM fp16"), [[2]], ["spark"]),
    # Spark's EXPLAIN returns this AnalysisException as the plan text; spark_strict raises it (same class and text)
    ("explain_hive_table_text", None, "EXPLAIN CREATE TABLE fp17(a INT)",
     ("error", 'CREATE Hive TABLE (AS SELECT) is not supported, if you want to enable it, please set '
      '"spark.sql.catalogImplementation" to "hive".'), ["spark_strict"]),
    ("host_api_python_udf", None, ("host_api", "udf"), [[1]]),
    # the written-name rebind (OnPlanningError) is only requested for a query whose parse added written-name aliases.
    # DuckDB's own error for a select-list alias equal to a missing column is the trigger text it matches on
    # iff's UNRESOLVED_ROUTINE is the Spark dialects' only: DuckDB's own dialect has no iff either (its catalog error)
    ("iff_duckdb_dialect", None, ("script", ["SELECT 1", "RESET current_dialect"], "SELECT iff(true, 1, 2)"),
     ("error", "Catalog Error: Scalar Function with name iff does not exist")),
    ("rebind_trigger_text", None, ("script", ["RESET current_dialect"], "SELECT nosuch AS nosuch FROM (VALUES (1)) t(a)"),
     ("error", "cannot be referenced before it is defined")),
    # a Spark select first (aliases added), then DuckDB's dialect: its statements are not bound again without aliases
    ("rebind_not_in_duckdb_dialect", None,
     ("script", ["SELECT A FROM VALUES (1) AS t(a)", "RESET current_dialect"],
      "SELECT nosuch AS nosuch FROM (VALUES (1)) t(a)"),
     ("error", "cannot be referenced before it is defined")),
    # eager parses: the written-names rebind of a later statement survives the earlier statement's end of query
    ("rebind_eager_parse", None,
     ("eager", "SELECT a FROM VALUES (1) AS t(a); SELECT nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    ("rebind_after_transform_error", None,
     ("after_error", ["SELECT map(1)", "SELECT named_struct(1)", "SELECT nosuchfn(1)"],
      "SELECT A, nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    ("rebind_after_duplicate_window", None,
     ("after_error", ["SELECT 1 FROM range(1) WINDOW w AS (), w AS ()"] * 5,
      "SELECT A, nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    ("rebind_after_depth_limit", 20,
     ("after_error", [chain("+", 50)],
      "SELECT A, nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    ("rebind_eager_nested_statement", None,
     ("eager", "CREATE TABLE fp18 USING parquet AS SELECT 1 AS x; SELECT A, nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    ("rebind_after_syntax_error", None,
     ("after_error", ["SELECT 1 FROM FROM", "SELECT 1; SELECT ( ; SELECT 2"],
      "SELECT A, nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    ("rebind_prepare", None, "PREPARE pp AS SELECT nosuch FROM VALUES (1) AS t(a)",
     ("error", "not found"), ["spark"]),
    ("rebind_eager_parse_plain_first", None,
     ("eager", "SELECT 1 AS x; SELECT A, nosuch FROM VALUES (1) AS t(a)"),
     ("error", "not found")),
    # ---- item 13: the spark-schema override names are read without a lock once the extension has loaded ----
    # 8 threads x 2 databases (the second load must keep the set) parse calls routed into the spark schema; every
    # run returns the same rows
    ("macro_aggregate_load_while_parsing", None,
     ("load_while_parsing", "SELECT count_if(DISTINCT x > 1), first(x) FILTER (WHERE x > 1) "
      "FROM VALUES (1), (2), (3) AS t(x)", 8),
     [[1, 2]]),
    ("concurrent_overrides", None,
     ("concurrent", "SELECT nvl(NULL, 1) + locate('b', 'abc') + size(array(1, 2)) + instr('xay', 'a'), "
                    "concat_ws('-', 'a', 'b'), left('abc', 2)"),
     [[7, "a-b", "ab"]]),
    # SPARK_DIALECT_DEBUG_TOKENS is read once per process (item 13); set before the first statement, it still prints
    # the rewritten tokens
    ("decimal_rollup_cascade", None,
     ("plan_contains", "select sum(cast(x as decimal(18,2))) from values (1, 2), (2, 3) as t(g, x) group by rollup(g)",
      "EXPORT_STATE"), [[True]]),
    ("cse_nested_cast", None, ("projections", "SELECT CAST(b AS ARRAY<INT>) x, CAST(b AS ARRAY<INT>) y FROM VALUES (array('1')) t(b)"),
     [[2, True]]),
    ("cse_scalar_cast", None, ("projections", "SELECT CAST(i AS BIGINT) x, CAST(i AS BIGINT) y FROM VALUES ('1') t(i)"),
     [[2, True]]),
    ("kernel_registry_flat", None, ("kernel_growth", "SELECT CAST(array('1') AS ARRAY<INT>)"), [["flat"]]),
    ("debug_tokens", None, ("debug_tokens", "SELECT 1 DIV 1"), [["rewritten: SELECT 1 DIV 1"]]),
    # a prepared statement is bound again when it runs under another session zone, ANSI flag or Spark setting than it
    # was prepared with (constant arguments: nothing else makes DuckDB bind it again)
    ("prepared_rebind_zone", None,
     ("script", ["SET spark.sql.session.timeZone=America/Los_Angeles",
                 "PREPARE pz AS SELECT date_format(ts, 'XXX z'), CAST(CAST(s AS TIMESTAMP) AS STRING), unix_seconds(ts) "
                 "FROM (SELECT TIMESTAMP '2024-07-01 12:00:00' AS ts, '2024-03-10 02:30:00' AS s) AS t",
                 "EXECUTE pz", "SET spark.sql.session.timeZone=UTC", "EXECUTE pz"], "EXECUTE pz"),
     [["Z UTC", "2024-03-10 02:30:00", 1719835200]], ["spark"]),
    ("prepared_rebind_time_zone_reset", None,
     ("script", ["SET TIME ZONE 'America/Los_Angeles'",
                 "PREPARE pr AS SELECT date_format(ts, 'XXX') FROM (SELECT TIMESTAMP '2024-07-01 12:00:00' AS ts) AS t",
                 "EXECUTE pr", "SET TIME ZONE '+05:30'"], "EXECUTE pr"),
     [["+05:30"]], ["spark"]),
    # (a view too: spark_session_timezone() is CONSISTENT_WITHIN_QUERY, read when each query is planned)
    ("view_time_zone_per_query", None,
     ("script", ["SET TIME ZONE 'America/Los_Angeles'",
                 "CREATE TEMPORARY VIEW vz AS SELECT date_format(ts, 'XXX z'), from_unixtime(0) "
                 "FROM (SELECT TIMESTAMP '2024-07-01 12:00:00' AS ts) AS t",
                 "SELECT * FROM vz", "SET spark.sql.session.timeZone=Asia/Tokyo"], "SELECT * FROM vz"),
     [["+09:00 JST", "1970-01-01 09:00:00"]], ["spark"]),
    ("prepared_rebind_ansi", None,
     ("script", ["SET spark.sql.ansi.enabled=true", "PREPARE pa AS SELECT CAST('x' AS INT), 2147483647 + 1",
                 "SET spark.sql.ansi.enabled=false"], "EXECUTE pa"),
     [[None, -2147483648]], ["spark"]),
    ("prepared_fold_error_execute", None,
     ("script", ["SET spark.sql.ansi.enabled=true", "PREPARE pf AS SELECT id FROM (VALUES (1)) t(id) WHERE id > 5 AND CAST('x' AS INT) = 1"],
      "EXECUTE pf"),
     ("error", "CAST_INVALID_INPUT"), ["spark"]),
    ("prepared_fold_error_execute_twice", None,
     ("script", ["SET spark.sql.ansi.enabled=true", "PREPARE pg AS SELECT id FROM (VALUES (1)) t(id) WHERE id > 5 AND CAST('x' AS INT) = 1",
                 "EXECUTE pg"], "EXECUTE pg"),
     ("error", "CAST_INVALID_INPUT"), ["spark"]),
    ("prepared_rebind_policy", None,
     ("script", ["SET spark.sql.legacy.timeParserPolicy=LEGACY",
                 "PREPARE pp AS SELECT CAST(to_timestamp('2024-1-5 10:00:00', 'yyyy-MM-dd HH:mm:ss') AS STRING)",
                 "EXECUTE pp", "RESET spark.sql.legacy.timeParserPolicy", "SET spark.sql.legacy.timeParserPolicy=CORRECTED",
                 "EXECUTE pp"],
      "EXECUTE pp"),
     [[None]], ["spark"]),
    ("named_struct_name_param", None, ("params", "select to_json(named_struct(?, 7))", ["k"]), [['{"k":7}']]),
    ("named_struct_value_param", None, ("params", "select to_json(named_struct(coalesce('x', 'y'), ?))", [7]),
     [['{"x":7}']]),
    ("named_struct_qualified_name_call", None, "select named_struct(main.greatest('x', 'y'), 1)",
     ("error", "CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING")),
    ("named_struct_qualified_outer", None, "select no_schema.named_struct('x', 1)", ("error", "named_struct")),
    ("named_struct_unknown_call", None, "select named_struct(no_such_name_function('x'), 1)",
     ("error", "no_such_name_function")),
    ("named_struct_unresolved_name", None, "select named_struct(coalesce('x', missing), 1)",
     ("error", 'Referenced column "missing"')),
    ("named_struct_unresolved_value", None, "select named_struct(ifnull('x', 'y'), missing)",
     ("error", 'Referenced column "missing"')),
]


# INCOMPATIBLE_COLUMN_TYPE's text, as Spark 3.5.10 prints it (live, both ANSI modes; the goldens compare only the
# class): the operator is the node name (EXCEPT for MINUS, EXCEPT ALL / INTERSECT ALL), the failing input of a SQL set
# operation is the second table of a binary node, the left type is the widened one, ordinals past "third" are "4th",
# and the empty hint leaves the message ending in ".." (both dialects: the lenient one raises it where DuckDB has no cast)
INCOMPATIBLE = "[INCOMPATIBLE_COLUMN_TYPE] {op} can only be performed on tables with compatible column types. The {col} column " \
               "of the second table is \"{t1}\" type which is not compatible with \"{t2}\" at the same column of the first table.."
CHECKS += [
    ("setop_message_minus", None, "SELECT 1 MINUS SELECT timestamp_millis(1)",
     ("error", INCOMPATIBLE.format(op="EXCEPT", col="first", t1="TIMESTAMP", t2="INT"))),
    ("setop_message_except_all", None, "SELECT 1 EXCEPT ALL SELECT DATE'2020-01-01'",
     ("error", INCOMPATIBLE.format(op="EXCEPT ALL", col="first", t1="DATE", t2="INT"))),
    ("setop_message_chain", None, "SELECT 1 UNION SELECT 2L UNION SELECT DATE'2020-01-01'",
     ("error", INCOMPATIBLE.format(op="UNION", col="first", t1="DATE", t2="BIGINT"))),
    ("setop_message_4th_column", None, "SELECT 1, 2, 3, 4 UNION ALL SELECT 1, 2, 3, DATE'2020-01-01'",
     ("error", INCOMPATIBLE.format(op="UNION", col="4th", t1="DATE", t2="INT"))),
    ("setop_message_intersect_all", None, "SELECT 1 INTERSECT ALL SELECT true",
     ("error", INCOMPATIBLE.format(op="INTERSECT ALL", col="first", t1="BOOLEAN", t2="INT")), ["spark_strict"]),
]

# ANSI: a string a TIMESTAMP_NTZ cannot take names TIMESTAMP_NTZ in CAST_INVALID_INPUT (Spark 3.5.10, conf fuzz 9163-2;
# the goldens compare only the class)
NTZ_MALFORMED = "of the type \"STRING\" cannot be cast to \"TIMESTAMP_NTZ\" because it is malformed"
CHECKS += [
    ("ntz_cast_error_names_ntz", None, ("script", ["set spark.sql.ansi.enabled = true"], "SELECT CAST('123-3-3' AS TIMESTAMP_NTZ)"),
     ("error", "[CAST_INVALID_INPUT] The value '123-3-3' " + NTZ_MALFORMED)),
    ("ntz_to_timestamp_ntz_error_names_ntz", None, ("script", ["set spark.sql.ansi.enabled = true"], "SELECT to_timestamp_ntz('0-3-3')"),
     ("error", "[CAST_INVALID_INPUT] The value '0-3-3' " + NTZ_MALFORMED)),
]

def _concurrent(databases, dialect, sql, threads=8, runs=200):
    """Runs `sql` `runs` times on each of `threads` threads, alternating the databases; the distinct results"""
    import threading
    results, lock = set(), threading.Lock()

    def run(i):
        cur = databases[i % len(databases)].cursor()
        cur.execute(f"SET current_dialect = '{dialect}'")
        for _ in range(runs):
            try:
                rows = repr([list(row) for row in cur.execute(sql).fetchall()])
            except Exception as e:  # noqa: BLE001
                rows = "error: " + first_line(e)
            with lock:
                results.add(rows)

    workers = [threading.Thread(target=run, args=(i,)) for i in range(threads)]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    return results


def _stderr_lines(con, sql, prefix):
    """Runs `sql` with fd 2 captured; the lines of the extension's stderr output that start with `prefix`"""
    import os
    read, write = os.pipe()
    saved = os.dup(2)
    os.dup2(write, 2)
    os.close(write)
    try:
        con.execute(sql).fetchall()
    finally:
        os.dup2(saved, 2)
        os.close(saved)
    with os.fdopen(read) as f:
        return [[line.rstrip()] for line in f if line.startswith(prefix)]


def _worker(conn, extension, dialect, limit, sql):
    use_utc()
    import duckdb
    if isinstance(sql, tuple) and sql[0] == "debug_tokens":
        import os
        os.environ["SPARK_DIALECT_DEBUG_TOKENS"] = "1"
    try:
        con = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                     "allow_extensions_metadata_mismatch": "true"})
        con.execute(f"LOAD '{extension}'")
        if limit is not None:
            con.execute(f"SET max_expression_depth = {limit}")
        con.execute(f"SET current_dialect = '{dialect}'")
    except Exception as e:  # noqa: BLE001
        conn.send(("setup", first_line(e)))
        return
    try:
        if isinstance(sql, tuple) and sql[0] == "debug_tokens":
            conn.send(("ok", _stderr_lines(con, sql[1], "rewritten:")))
            return
        if isinstance(sql, tuple) and sql[0] == "column_names":
            conn.send(("ok", [[col[0] for col in con.execute(sql[1]).description]]))
            return
        if isinstance(sql, tuple) and sql[0] == "params":
            conn.send(("ok", [list(row) for row in con.execute(sql[1], sql[2]).fetchall()]))
            return
        if isinstance(sql, tuple) and sql[0] in ("script", "script_schema", "fetch_error_class"):
            for statement in sql[1]:
                con.execute(statement).fetchall()
            if sql[0] == "script_schema":
                conn.send(("ok", [[col[0], str(col[1])] for col in con.execute(sql[2]).description]))
                return
            if sql[0] == "fetch_error_class":
                rel = con.sql(sql[2])  # must bind successfully
                try:
                    rel.fetchall()
                except duckdb.Error as e:
                    conn.send(("ok", [[error_class_of(str(e))]]))
                    return
                conn.send(("error", "expected a runtime error"))
                return
            conn.send(("ok", [list(row) for row in con.execute(sql[2]).fetchall()]))
            return
        if isinstance(sql, tuple) and sql[0] == "after_error":
            # statements that fail (transform or syntax error) must leave no state behind in the connection
            for statement in sql[1]:
                try:
                    con.execute(statement).fetchall()
                except Exception:  # noqa: BLE001
                    pass
            conn.send(("ok", [list(row) for row in con.execute(sql[2]).fetchall()]))
            return
        if isinstance(sql, tuple) and sql[0] == "multi":
            # one multi-statement string: DuckDB tokenizes it once and transforms each statement just before it runs
            con.execute(sql[1])
            conn.send(("ok", [list(row) for row in con.execute(sql[2]).fetchall()]))
            return
        if isinstance(sql, tuple) and sql[0] == "eager":
            # parse every statement first, then run them: the parse of a later statement precedes the execution of
            # an earlier one
            for statement in con.extract_statements(sql[1]):
                rows = [list(row) for row in con.execute(statement).fetchall()]
            conn.send(("ok", rows))
            return
        if isinstance(sql, tuple) and sql[0] == "host_api":
            con.create_function("f1", lambda x: x + 1, ["BIGINT"], "BIGINT")
            rows = [[1]]  # registration parses the type strings; strict does not resolve the DuckDB name f1
            conn.send(("ok", [list(row) for row in rows]))
            return
        if isinstance(sql, tuple) and sql[0] == "plan_contains":
            plan = con.execute("EXPLAIN " + sql[1]).fetchall()[0][1]
            conn.send(("ok", [[sql[2] in plan]]))
            return
        if isinstance(sql, tuple) and sql[0] == "projections":
            # the Projection operators of the plan: equal expressions are computed once, in the inner one
            con.execute("SET spark.sql.ansi.enabled = true")
            plan = con.execute("EXPLAIN " + sql[1]).fetchall()[0][1]
            conn.send(("ok", [[plan.count("Projection ─"), "Projections: x" in plan]]))
            return
        if isinstance(sql, tuple) and sql[0] == "kernel_growth":
            # the registry of the kernels bound at run time must not grow with the number of statements
            con.execute("SET spark.sql.ansi.enabled = true")
            size = "SELECT system.spark.spark_kernel_registry_size()"
            plain = con.cursor()  # the default dialect: spark_strict knows only Spark's functions
            con.execute(sql[1]).fetchall()
            before = plain.execute(size).fetchall()[0][0]
            for _ in range(1000):
                con.execute(sql[1]).fetchall()
            grown = plain.execute(size).fetchall()[0][0] - before
            conn.send(("ok", [["grown"] if grown else ["flat"]]))
            return
        if isinstance(sql, tuple) and sql[0] == "load_while_parsing":
            # LOAD in other databases while this one parses: every LOAD registers the macros again, and the parser
            # reads the macro aggregates' bodies (DISTINCT / FILTER expansion)
            import threading
            import time
            stop = time.time() + sql[2]
            results, lock = set(), threading.Lock()

            def loader():
                while time.time() < stop:
                    other = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                                   "allow_extensions_metadata_mismatch": "true"})
                    other.execute(f"LOAD '{extension}'")
                    other.close()

            def parser():
                cur = con.cursor()
                cur.execute(f"SET current_dialect = '{dialect}'")
                while time.time() < stop:
                    try:
                        rows = repr([list(row) for row in cur.execute(sql[1]).fetchall()])
                    except Exception as e:  # noqa: BLE001
                        rows = "error: " + first_line(e)
                    with lock:
                        results.add(rows)

            workers = [threading.Thread(target=loader) for _ in range(2)] + \
                      [threading.Thread(target=parser) for _ in range(4)]
            for w in workers:
                w.start()
            for w in workers:
                w.join()
            if len(results) != 1:
                conn.send(("error", f"{len(results)} distinct results: {sorted(results)[:3]}"))
                return
            import ast
            result = results.pop()
            conn.send(("error", result) if result.startswith("error: ") else ("ok", ast.literal_eval(result)))
            return
        if isinstance(sql, tuple) and sql[0] == "concurrent":
            other = duckdb.connect(config={"allow_unsigned_extensions": "true",
                                           "allow_extensions_metadata_mismatch": "true"})
            other.execute(f"LOAD '{extension}'")
            results = _concurrent([con, other], dialect, sql[1])
            if len(results) != 1:
                conn.send(("error", f"{len(results)} distinct results: {sorted(results)[:3]}"))
                return
            import ast
            result = results.pop()
            conn.send(("error", result) if result.startswith("error: ") else ("ok", ast.literal_eval(result)))
            return
        conn.send(("ok", [list(row) for row in con.execute(sql).fetchall()]))
    except Exception as e:  # noqa: BLE001
        conn.send(("error", str(e)))


def run_check(extension, dialect, limit, sql, timeout=120):
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    proc = ctx.Process(target=_worker, args=(child, extension, dialect, limit, sql), daemon=True)
    proc.start()
    child.close()
    try:
        if not parent.poll(timeout):
            proc.kill()
            return "timeout", f"no answer after {timeout}s"
        return parent.recv()
    except EOFError:
        proc.join(5)
        return "crash", f"worker died (exit code {proc.exitcode})"
    finally:
        proc.join(5)
        if proc.is_alive():
            proc.kill()


def caret_offset(error):
    """The query offset DuckDB's caret points at (`LINE 1: <sql>` and a line with `^` under it), or None"""
    lines = error.split("\n")
    for i, line in enumerate(lines[:-1]):
        if line.startswith("LINE 1: ") and "^" in lines[i + 1]:
            return lines[i + 1].index("^") - len("LINE 1: ")
    return None


def judge(expected, status, value):
    if isinstance(expected, tuple) and expected[0] == "accepted":
        # a syntax error at SET / RESET means the alias was read as a SET statement (every syntax error carries
        # PARSE_SYNTAX_ERROR since phase 7, a statement strict mode rejects for another reason is fine)
        return status == "ok" or (status == "error" and not re.search(r"(?i)at or near '(set|reset)'", value))
    if isinstance(expected, tuple) and expected[0] == "error":
        return status == "error" and expected[1] in value
    if isinstance(expected, tuple) and expected[0] == "error_at":
        return status == "error" and expected[1] in value and caret_offset(value) == expected[2]
    return status == "ok" and value == expected


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dialect", action="append", choices=["spark", "spark_strict"])
    ap.add_argument("-k", "--keyword")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    extension = str(extension_path())
    failed = 0
    total = 0
    for dialect in args.dialect or ["spark", "spark_strict"]:
        for name, limit, sql, expected, *dialects in CHECKS:
            if (args.keyword and args.keyword not in name) or (dialects and dialect not in dialects[0]):
                continue
            total += 1
            status, value = run_check(extension, dialect, limit, sql)
            ok = judge(expected, status, value)
            failed += not ok
            if not ok or args.verbose:
                shown = value.split("\n")[0] if isinstance(value, str) else repr(value)[:200]
                print(f"{'ok  ' if ok else 'FAIL'} {dialect} {name}: {status} {shown[:300]}"
                      + ("" if ok else f"  (expected {expected!r})"), flush=True)
    print(f"TOTAL checks={total} FAIL={failed}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
