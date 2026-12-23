"""Print the case files of a CI group (plan: CI sharding), one per argument, for `make_golden.py` / `run_duckdb.py`.

usage: python scripts/case_group.py base|settings|types-casts|types-operators|types-common|types-rest
"""
import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CASES = ROOT / "test" / "cases"
TYPES = {
    "types-casts": ["c1_casts", "c1_integral_timestamp", "c2_string_rendering", "c9_literals", "c13_nested", "c16_formats",
                    "formatted_timestamp_inputs", "c17_type_names", "timestamp_far_values"],
    "types-operators": ["c3_arithmetic", "c4_comparison", "c8_decimal_precision", "c10_datetime_arithmetic",
                        "date_string_subtraction", "date_string_subquery", "timestamp_string_subtraction", "date_day_wrap",
                        "make_timestamp_seconds_wrap", "date_interval_far_dates"],
    "types-common": ["c5_common_type"],
    "types-args": ["c6_function_args", "assert_true_bind", "named_struct_names", "element_at_args", "element_at_evaluation",
                   "element_at_key_evaluation", "element_at_struct_keys", "map_key_args", "membership_struct_names",
                   "date_literal_days", "function_arg_types"],
    "types-compose": ["c15_composition", "stack_row_count", "c18_from_shapes"],
    "types-rest": ["c7_store_assignment", "c11_boolean_contexts", "c12_aggregates_windows", "extrema_orderability",
                   "by_orderability", "by_error_precedence", "collect_set_input", "offset_window_default",
                   "offset_window_null_treatment", "c14_equality_ordering"],
}


def files(group):
    if group == "base":
        return sorted(list(CASES.glob("*.sql")) + list((CASES / "ansi").glob("*.sql")))
    if group == "corpus":
        return sorted((CASES / "spark_corpus").glob("*.sql"))
    if group == "settings":
        return sorted((CASES / "settings").glob("*.sql"))
    return [CASES / "types" / f"{n}.sql" for n in TYPES[group]]


CONFIGS = {  # workstream D: the files each configuration reruns (plan section 8)
    "ansi": {"types-casts": ["c1_casts", "c2_string_rendering", "c9_literals", "c13_nested"],
             "types-operators": ["c3_arithmetic", "c4_comparison", "c8_decimal_precision", "c10_datetime_arithmetic",
                                 "date_day_wrap", "make_timestamp_seconds_wrap"],
             "types-common": ["c5_common_type"],
             "types-args": ["c6_function_args"],
             "types-rest": ["c7_store_assignment", "c11_boolean_contexts", "c12_aggregates_windows", "c14_equality_ordering"],
             "base": ["operators", "literals_types", "functions_examples", "functions_examples_math", "queries", "ddl_dml",
                      "never_evaluated", "aggregate_filter_hoisting", "conf_fuzz_9145", "if_equal_branches", "conf_fuzz_9153", "hof_null_fold", "simplify_casts", "float_text", "struct_repeated_fields", "fold_order_followups", "struct_field_not_found", "format_string_java", "conf_fuzz_9163", "analysis_index_nullability", "conditional_views", "extract_value_ops", "in_fold_errors", "call_fold_errors", "null_input_fold_errors", "hof_fold_errors", "analysis_index_followups", "group_fold_errors", "view_guard_fold_errors", "null_literal_comparisons", "map_constructor_lookups", "null_alias_over_raises", "view_ansi_setting", "view_macro_fold_errors", "filtered_aggregate_arguments", "except_filter_pushdown", "nested_column_aliasing", "size_map_operands", "array_set_null_literal", "size_map_conditionals", "size_map_nothrow_operands", "varchar_column_null_guard", "null_literal_evaluation", "conditional_operands_r50"],
             # Spark's suite runs the PostgreSQL-derived inputs with ANSI on (and spark.sql.legacy.interval.enabled):
             # the ANSI half of that configuration (the goldens are recorded without the interval setting)
             "corpus": ["postgreSQL__*", "udf__postgreSQL__*"]},
    "tz": {"types-casts": ["c1_casts", "c2_string_rendering", "c16_formats"], "types-operators": ["c4_comparison", "c10_datetime_arithmetic"],
           "types-rest": ["c12_aggregates_windows"], "base": ["functions_examples", "functions_examples_math"]},
    "apl": {"types-operators": ["c3_arithmetic", "c8_decimal_precision"]},
}


def config_files(config, group):
    out = []
    for name in CONFIGS[config].get(group, []):
        if group == "corpus":
            out.extend(sorted((CASES / "spark_corpus").glob(f"{name}.sql")))
            continue
        # the type-matrix files (c1_casts, ...) and other files of test/cases/types live there; the rest at the top
        typed = CASES / "types" / f"{name}.sql"
        out.append(typed if (name.startswith("c") and name[1].isdigit()) or typed.exists() else CASES / f"{name}.sql")
    return out


def digest(paths):
    key = hashlib.sha256()
    for path in sorted(paths):
        key.update(path.relative_to(CASES).as_posix().encode() + b"\0")
        key.update(hashlib.sha256(path.read_bytes()).digest())
    return key.hexdigest()


if __name__ == "__main__":
    # case_group.py GROUP            the files of a group
    # case_group.py GROUP --config X the files of the group that configuration X (ansi, tz, apl) reruns
    if sys.argv[2:] == ["--digest"]:
        print("digest=" + digest(files(sys.argv[1])))
    elif len(sys.argv) > 2 and sys.argv[2] == "--config":
        print(" ".join(str(p) for p in config_files(sys.argv[3], sys.argv[1])))
    else:
        print(" ".join(str(p) for p in files(sys.argv[1])))
