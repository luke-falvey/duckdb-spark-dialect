//===----------------------------------------------------------------------===//
// Spark functions defined as DuckDB SQL macros, registered in the `spark` schema.
//
// Macro bodies are DuckDB SQL. Unqualified calls resolve to DuckDB's built-in functions; calls
// to Spark functions are written system.spark.<name>. The as_* helpers apply Spark's implicit
// casts of function arguments (e.g. a string where a date is expected).
//===----------------------------------------------------------------------===//

#include "spark_dialect.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_schema_entry.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/default/default_functions.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"

namespace duckdb {

namespace {

struct SparkMacro {
	const char *name;
	const char *definition;
};

#define S "system.spark."
// Shared ordering implementation; array_min/max must not inherit sort_array's argument validation.
// a lambda reads a struct field with struct_extract: `e.v` is a dotted name, which the HAVING binder takes for a
// column of the grouped table ("column v must appear in the GROUP BY clause")
#define NESTED_SORT_ASC "list_transform(list_sort(list_transform(a, lambda __l_x: {'n': __l_x IS NOT NULL, 'k': " S "order_key(__l_x), 'v': __l_x}), 'ASC'), lambda __l_e: struct_extract(__l_e, 'v'))"

// clang-format off
const SparkMacro SPARK_MACROS[] = {
    // ---- predicates used by the grammar ----
    {"like", "(s, p) AS like_escape(" S "binary_collated(" S "as_string(s)), " S "binary_collated(" S "check_like_pattern(" S "as_string(p))), '\\'), (s, p, e) AS like_escape(" S "binary_collated(" S "as_string(s)), " S "binary_collated(" S "check_like_pattern(" S "as_string(p), e)), CASE WHEN e IS NULL THEN error('[INVALID_ESCAPE] the escape character must be a single-character string literal') WHEN length(e) = 1 THEN '\\' ELSE e END)"},
    {"ilike", "(s, p) AS ilike_escape(" S "binary_collated(" S "as_string(s)), " S "binary_collated(" S "check_like_pattern(" S "as_string(p))), '\\'), (s, p, e) AS ilike_escape(" S "binary_collated(" S "as_string(s)), " S "binary_collated(" S "check_like_pattern(" S "as_string(p), e)), CASE WHEN e IS NULL THEN error('[INVALID_ESCAPE] the escape character must be a single-character string literal') WHEN length(e) = 1 THEN '\\' ELSE e END)"},
    {"rlike", "(s, p) AS " S "regexp_like_value(" S "as_string(s), p, 'rlike')"},
    {"regexp", "(s, p) AS " S "regexp_like_value(" S "as_string(s), p, 'regexp_like')"},
    {"regexp_like", "(s, p) AS " S "regexp_like_value(" S "as_string(s), p, 'regexp_like')"},
    {"json_tuple_field", "(j, k) AS " S "json_tuple_field_impl(" S "strict_no_interval(j, 'json_tuple', 0, 'NON_STRING_TYPE'), '' || " S "strict_no_interval(k, 'json_tuple', 1, 'NON_STRING_TYPE'))"},

    // ---- conditional / null handling ----
    {"nvl", "(a, b) AS " S "coalesce_value(a, b)"},
    // NullIf(a, b) is If(a = b, NULL, a): Spark's equality with its implicit casts (a boolean equals a number)
    {"nullif", "(a, b) AS " S "case_when(" S "cmp_eq(a, b), NULL, a)"},
    {"ifnull", "(a, b) AS " S "coalesce_value(a, b)"},
    // If(IsNotNull(a), b, c): b and c take Spark's common type (IfCoercion)
    // Nvl2 is If(IsNotNull(a), b, c): SimplifyConditionals keeps b when b and c are equal values (-0.0D / 0.0D)
    {"nvl2", "(a, b, c) AS " S "if_value(" S "null_test_operand(a) IS NOT NULL, b, c)"},
    {"isnull", "(a) AS " S "null_test_operand(a) IS NULL"},
    // 0 (not NULL) when no row is true
    {"count_if", "(x) AS count(CASE WHEN x THEN true END)"},
    {"isnan", "(a) AS CASE WHEN isnan(" S "as_double(a)) THEN true ELSE false END"},
    {"flatten", "(a) AS " S "spark_call_mark(CASE WHEN list_bool_or(list_transform(" S "flatten_input(a), lambda __l_x: __l_x IS NULL)) THEN NULL ELSE flatten(a) END)"},
    // Catalyst's Divide yields NULL when the variance product is zero, where DuckDB's corr gives NaN
    {"isnotnull", "(a) AS " S "null_test_operand(a) IS NOT NULL"},
    {"equal_null", "(a, b) AS " S "cmp_nsafe(a, b)"},
    // b is evaluated only where a is NaN, like in Spark: coalesce evaluates its second argument only where the first is
    // NULL (a lambda would also keep DuckDB's common subexpression elimination out of b, but rejects subqueries)
    {"nanvl", "(a, b) AS " S "nanvl_impl(a, b)"},
    // Validate inside the macro: the caller's expression still supplies the inferred column name.
    {"assert_true", "(c) AS CASE WHEN " S "check_arg(c, 'assert_true', 0) THEN NULL ELSE " S "raise_error('''' || coalesce(CAST(c AS VARCHAR), 'NULL') || ''' is not true!') END, "
                    "(c, m) AS CASE WHEN " S "check_arg(c, 'assert_true', 0) THEN NULL ELSE " S "raise_error(" S "check_arg(m, 'assert_true', 1)) END"},

    // ---- strings ----
    {"ascii", "(s) AS CASE WHEN s IS NULL THEN NULL WHEN length(" S "as_string(s)) = 0 THEN 0 ELSE ascii(" S "as_string(s)) END"},
    {"char", "(n) AS " S "char_impl(" S "as_long(" S "strict_no_interval(n, 'char', 0, 'UNEXPECTED_INPUT_TYPE')))"},
    {"chr", "(n) AS " S "char(n)"},
    {"bit_length", "(s) AS " S "octet_length_impl(s) * 8"},
    {"octet_length", "(s) AS " S "octet_length_impl(s)"},
    {"btrim", "(s) AS trim(" S "as_string(s)), (s, c) AS trim(" S "as_string(s), " S "as_string(c))"},
    // DuckDB's contains / starts_with / ends_with are NULL for a NULL argument
    {"contains", "(a, b) AS contains(" S "binary_collated(" S "as_string(a)), " S "binary_collated(" S "as_string(b)))"},
    {"startswith", "(a, b) AS starts_with(" S "binary_collated(" S "as_string(a)), " S "binary_collated(" S "as_string(b)))"},
    {"endswith", "(a, b) AS ends_with(" S "as_string(a), " S "as_string(b))"},
    {"encode", "(s, c) AS " S "encode_charset(" S "as_string(s), " S "as_string(c))"},
    {"decode", "(b, c) AS " S "decode_charset(" S "as_binary(b), " S "as_string(c))"},
    // Evaluate the coerced index once, before the existing choice list. Slot zero is NULL of the list's element type.
    {"elt", "(n, l) AS invoke(lambda i, choices: CASE WHEN i >= 1 AND i <= len(choices) THEN list_extract(choices, i) "
            "WHEN i IS NOT NULL AND " S "conf_bool('spark.sql.ansi.enabled') THEN error('[INVALID_ARRAY_INDEX] The index ' || i || "
            "' is out of bounds. The array has ' || len(choices) || ' elements. Use the SQL function `get()` to tolerate accessing "
            "element at invalid index and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to "
            "bypass this error.') ELSE list_extract(choices, 0) END, " S "elt_index(n), l)"},
    // a part number 0 is INVALID_INDEX_OF_ZERO when the query runs (also without ANSI), checked first; an empty
    // delimiter does not split (Spark's splitSQL): the string is part 1 and part -1
    {"split_part", "(s, d, i) AS " S "spark_call_mark(CASE WHEN s IS NOT NULL AND d IS NOT NULL AND i = 0 THEN error('[INVALID_INDEX_OF_ZERO] "
                   "The index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1).') "
                   "WHEN d = '' THEN (CASE WHEN abs(i) = 1 THEN " S "as_string(s) ELSE '' END) "
                   "ELSE " S "spark_nullable_value(split_part(" S "as_string(s), d, i)) END)"},
    {"find_in_set", "(s, l) AS CASE WHEN s IS NULL OR l IS NULL THEN NULL WHEN contains(s, ',') THEN 0 ELSE coalesce(CAST(list_position(" S "binary_collated(string_split(l, ',')), " S "binary_collated(s)) AS INTEGER), 0) END"},
    {"format_number", "(x, d) AS " S "format_number_impl(CASE WHEN typeof(x) IN ('FLOAT', 'DOUBLE') THEN " S "double_to_decimal_string(" S "internal_double(x)) ELSE CAST(x AS VARCHAR) END, d, typeof(x) IN ('FLOAT', 'DOUBLE'))"},
    {"instr", "(s, sub) AS CAST(instr(" S "binary_collated(" S "as_string(s)), " S "binary_collated(" S "as_string(sub))) AS INTEGER)"},
    {"left", "(s, n) AS " S "substr_impl(" S "as_text_or_binary(s), 1, CASE WHEN n <= 0 THEN 0 ELSE CAST(n AS BIGINT) END)"},
    // a NULL string is NULL also for n <= 0
    // Spark's Right: If(IsNull(str), NULL, If(len <= 0, '', Substring(str, -len))). s and n once each (a nested right
    // is not copied): right_value builds the conditional where PushFoldableIntoBranches needs it (seed 9158: a constant
    // len <= 0 is If(IsNull(str), NULL, '')), else the spark_right kernel
    {"right", "(s, n) AS " S "right_value(" S "as_string(s), n)"},
    // U+0000 in `to` deletes (TranslateKernel)
    {"translate", "(s, f, t) AS " S "translate_impl(s, f, t)"},
    {"levenshtein", "(a, b) AS " S "levenshtein_impl(a, b), "
                    "(a, b, t) AS " S "levenshtein_impl(a, b, " S "as_int(t))"},
    // every parameter once: a macro body that repeats a parameter copies a nested call into it several times
    // the substring first, as Spark evaluates it (locate_impl is instr with its arguments swapped)
    {"locate", "(sub, s) AS CAST(" S "locate_impl(" S "binary_collated(sub), " S "binary_collated(s)) AS INTEGER), "
               "(sub, s, p) AS " S "locate_from(sub, s, " S "as_int(p))"},
    {"position", "(sub, s) AS " S "locate(sub, s), (sub, s, p) AS " S "locate(sub, s, p)"},
    {"lpad", "(s, n) AS " S "lpad_impl(" S "pad_text_or_binary(s), CAST(n AS BIGINT), " S "default_pad(s)), "
             "(s, n, p) AS " S "lpad_impl(" S "pad_operand(s, p), CAST(n AS BIGINT), " S "pad_operand(p, s))"},
    {"rpad", "(s, n) AS " S "rpad_impl(" S "pad_text_or_binary(s), CAST(n AS BIGINT), " S "default_pad(s)), "
             "(s, n, p) AS " S "rpad_impl(" S "pad_operand(s, p), CAST(n AS BIGINT), " S "pad_operand(p, s))"},
    {"mask", "(s) AS " S "mask_impl(s, 'X', 'x', 'n', NULL), (s, u) AS " S "mask_impl(s, u, 'x', 'n', NULL), "
             "(s, u, l) AS " S "mask_impl(s, u, l, 'n', NULL), (s, u, l, d) AS " S "mask_impl(s, u, l, d, NULL), "
             "(s, u, l, d, o) AS " S "mask_impl(s, u, l, d, o)"},
    {"overlay", "(s, r, p) AS " S "substr_impl(" S "as_text_or_binary(s), 1, " S "int_wrap(CAST(p AS BIGINT) - 1)) || " S "overlay_replace(r, s) || " S "substr_impl(" S "as_text_or_binary(s), " S "int_wrap(CAST(p AS BIGINT) + " S "overlay_length(r, s)), 2147483647), "
                "(s, r, p, l) AS " S "substr_impl(" S "as_text_or_binary(s), 1, " S "int_wrap(CAST(p AS BIGINT) - 1)) || " S "overlay_replace(r, s) || " S "substr_impl(" S "as_text_or_binary(s), " S "int_wrap(CAST(p AS BIGINT) + CAST(CASE WHEN l < 0 THEN " S "overlay_length(r, s) ELSE l END AS BIGINT)), 2147483647)"},
    // Java's Matcher.find / appendReplacement (regexp_replace_java), not DuckDB's regexp_replace
    {"regexp_replace", "(s, p, r) AS " S "regexp_replace_java(" S "as_string(s), p, r), "
                       "(s, p, r, pos) AS substring(" S "as_string(s), 1, CAST(" S "check_arg(pos, 'regexp_replace:3:4') AS BIGINT) - 1) || " S "regexp_replace_java(substring(" S "as_string(s), CAST(pos AS BIGINT)), p, r)"},
    {"regexp_count", "(s, p) AS CAST(len(regexp_extract_all(s, " S "regex_pattern_arg(s, p, 'regexp_extract_all'))) AS INTEGER)"},
    // (Spark's replacement is NullIf(RegExpExtract(..), ''): a conditional, bound through case_when so the fold model
    // sees one)
    {"regexp_substr", "(s, p) AS " S "case_when(regexp_matches(" S "spark_push_barrier(s), " S "regex_pattern_arg(s, p, 'regexp_extract')), nullif(regexp_extract(s, " S "regex_pattern_arg(s, p, 'regexp_extract')), ''), NULL)"},
    {"regexp_instr", "(s, p) AS CASE WHEN s IS NULL OR p IS NULL THEN NULL WHEN regexp_matches(" S "spark_push_barrier(s), " S "regex_pattern_value(" S "regex_pattern_arg(s, p, 'regexp_instr'), 'regexp_instr')) THEN CAST(length(regexp_replace(s, '(?s)(' || " S "regex_pattern_arg(s, p, 'regexp_instr') || ').*', '')) + 1 AS INTEGER) ELSE 0 END, "
                     "(s, p, i) AS CASE WHEN s IS NULL OR p IS NULL OR i IS NULL THEN NULL WHEN regexp_matches(" S "spark_push_barrier(s), " S "regex_pattern_value(" S "regex_pattern_arg(s, p, 'regexp_instr'), 'regexp_instr')) THEN CAST(length(regexp_replace(s, '(?s)(' || " S "regex_pattern_arg(s, p, 'regexp_instr') || ').*', '')) + 1 AS INTEGER) ELSE 0 END"},
    {"regexp_extract", "(s, p) AS CASE WHEN s IS NOT NULL AND p IS NOT NULL THEN CASE WHEN " S "regex_group_check(s, " S "regex_pattern_arg(s, p, 'regexp_extract'), 1) IS NOT NULL THEN regexp_extract(s, " S "regex_pattern_arg(s, p, 'regexp_extract'), 1) END END, "
                       "(s, p, i) AS CASE WHEN s IS NOT NULL AND p IS NOT NULL AND i IS NOT NULL THEN CASE WHEN " S "regex_group_check(s, " S "regex_pattern_arg(s, p, 'regexp_extract'), i) IS NOT NULL THEN " S "regexp_extract_index(s, " S "regex_pattern_arg(s, p, 'regexp_extract'), i) END END"},
    // a group that did not take part in a match is '' (RegExpExtractAll), where RE2 gives NULL
    {"regexp_extract_all", "(s, p) AS CASE WHEN s IS NOT NULL AND p IS NOT NULL THEN CASE WHEN " S "regex_group_check_all(s, " S "regex_pattern_arg(s, p, 'regexp_extract_all'), 1) IS NOT NULL THEN " S "empty_for_null_elements(regexp_extract_all(s, " S "regex_pattern_arg(s, p, 'regexp_extract_all'), 1)) END END, "
                       "(s, p, i) AS CASE WHEN s IS NOT NULL AND p IS NOT NULL AND i IS NOT NULL THEN CASE WHEN " S "regex_group_check_all(s, " S "regex_pattern_arg(s, p, 'regexp_extract_all'), i) IS NOT NULL THEN " S "empty_for_null_elements(regexp_extract_all(s, " S "regex_pattern_arg(s, p, 'regexp_extract_all'), CAST(i AS INTEGER))) END END"},
    {"replace", "(s, f) AS replace(s, f, ''), (s, f, r) AS replace(s, f, r)"},
    {"space", "(n) AS " S "repeat_checked(' ', CAST(n AS BIGINT))"},
    // Spark's string repeat with its array size limits (repeat_checked)
    {"repeat", "(s, n) AS " S "repeat_checked(s, CAST(n AS BIGINT))"},
    {"split", "(s, p) AS " S "split_impl(s, p, -1), (s, p, l) AS " S "split_impl(s, p, CAST(l AS INTEGER))"},
    {"substr", "(s, p) AS " S "substr_impl(" S "as_text_or_binary(s), CAST(p AS BIGINT), 2147483647), "
               "(s, p, l) AS " S "substr_impl(" S "as_text_or_binary(s), CAST(p AS BIGINT), CAST(l AS BIGINT))"},
    // substring is substr under the name it was written with (Spark names the column by it)
    {"substring", "(s, p) AS " S "substr_impl(" S "as_text_or_binary(s), CAST(p AS BIGINT), 2147483647), "
                  "(s, p, l) AS " S "substr_impl(" S "as_text_or_binary(s), CAST(p AS BIGINT), CAST(l AS BIGINT))"},
    {"substring_index", "(s, d, c) AS " S "substring_index_impl(" S "as_string(s), " S "as_string(d), CAST(c AS BIGINT))"},
    // base64: spaces are skipped (not after the padding); other characters outside the alphabet are malformed
    {"to_binary", "(s) AS unhex(" S "check_hex(s)), (s, f) AS CASE lower(" S "spark_push_barrier(f)) WHEN 'hex' THEN unhex(" S "check_hex(s)) WHEN 'base64' THEN from_base64(" S "check_base64(s)) WHEN 'utf-8' THEN encode(s) WHEN 'utf8' THEN encode(s) END"},
    {"try_to_binary", "(s) AS TRY(unhex(s)), (s, f) AS TRY(" S "to_binary(s, " S "as_string_constant(f)))"},
    // Java's MIME decoder skips characters outside the base64 alphabet (whitespace, line breaks)
    {"unbase64", "(s) AS " S "unbase64_text(regexp_replace(" S "as_string(s), '[^A-Za-z0-9+/=]', '', 'g'))"},
    // ... and decodes a last unit of two or three characters without its padding ('QQ' is 0x41)
    {"unbase64_text", "(t) AS from_base64(CASE WHEN contains(t, '=') THEN t ELSE t || repeat('=', CAST((4 - length(t) % 4) % 4 AS BIGINT)) END)"},
    // (chunked: CRLF after every 76 characters, none at the end; base64 text has no CR / LF of its own. No lambda: a
    // lambda's captured argument escapes the dialect's folds, so base64(CASE ... all values equal ...) evaluated its
    // conditions; seed 9158)
    {"base64", "(b) AS CASE WHEN " S "conf_bool('spark.sql.chunkBase64String.enabled') THEN rtrim(regexp_replace(to_base64(" S "as_binary(b)), '(.{76})', '\\1' || chr(13) || chr(10), 'g'), chr(13) || chr(10)) ELSE to_base64(" S "as_binary(b)) END"},
    {"unhex", "(s) AS TRY(unhex(s))"},
    {"parse_url", "(u, p) AS " S "parse_url_impl(u, p), (u, p, k) AS " S "parse_url_impl(u, p, k)"},
    {"crc32", "(b) AS " S "crc32_impl(" S "as_binary(b))"},
    {"sha", "(b) AS sha1(" S "as_binary(b))"},
    {"sha1", "(b) AS sha1(" S "as_binary(b))"},
    // SHA-256 (also bit length 0) is DuckDB's; the other lengths use the dialect's implementation. Both hash the
    // bytes (binary input need not be valid UTF-8)
    {"sha2", "(b, n) AS " S "sha2_impl(" S "as_binary(b), CAST(n AS INTEGER))"},
    {"md5", "(b) AS md5(" S "as_binary(b))"},
    {"url_decode", "(s) AS " S "url_decode_value(s)"},
    {"string", "(x) AS " S "as_string(x)"},

    // ---- math ----
    {"e", "() AS CAST(2.718281828459045 AS DOUBLE)"},
    {"arrays_zip_empty", "() AS " S "array()"},
    {"ln", "(x) AS " S "spark_call_mark(CASE WHEN " S "as_double(x) <= 0 THEN NULL ELSE " S "java_ln(" S "as_double(x)) END)"},
    {"log", "(x) AS " S "ln(x), (b, x) AS " S "spark_call_mark(CASE WHEN " S "as_double(b) <= 0 OR " S "as_double(x) <= 0 THEN NULL ELSE " S "java_ln(" S "as_double(x)) / " S "java_ln(" S "as_double(b)) END)"},
    {"log10", "(x) AS " S "spark_call_mark(CASE WHEN " S "as_double(x) <= 0 THEN NULL ELSE " S "java_log10(" S "as_double(x)) END)"},
    {"log2", "(x) AS " S "spark_call_mark(CASE WHEN " S "as_double(x) <= 0 THEN NULL ELSE " S "java_ln(" S "as_double(x)) / " S "java_ln(2.0) END)"},
    {"log1p", "(x) AS " S "spark_call_mark(CASE WHEN " S "as_double(x) <= -1 THEN NULL ELSE " S "log1p_impl(" S "as_double(x)) END)"},
    {"sqrt", "(x) AS " S "spark_call_mark(CASE WHEN " S "as_double(x) < 0 THEN CAST('NaN' AS DOUBLE) ELSE sqrt(" S "as_double(x)) END)"},
    {"csc", "(x) AS 1 / sin(" S "as_double(x))"},
    {"sec", "(x) AS 1 / cos(" S "as_double(x))"},
    {"cot", "(x) AS 1 / tan(" S "as_double(x))"},
    {"bround", "(x) AS " S "bround_value(" S "as_round_operand(x), 0), (x, d) AS " S "bround_value(" S "as_round_operand(x), CAST(d AS INTEGER))"},
    {"round", "(x) AS " S "round_value(" S "as_round_operand(x), 0), (x, d) AS " S "round_value(" S "as_round_operand(x), CAST(d AS INTEGER))"},
    {"ceil", "(x) AS " S "ceil_value(x), (x, d) AS " S "ceil_scale_value(x, d)"},
    {"ceiling", "(x) AS " S "ceil_value(x), (x, d) AS " S "ceil_scale_value(x, d)"},
    {"floor", "(x) AS " S "floor_value(x), (x, d) AS " S "floor_scale_value(x, d)"},
    {"conv", "(n, f, t) AS CASE WHEN " S "ansi_flag() THEN " S "conv_impl_ansi(" S "as_string(n), CAST(f AS INTEGER), CAST(t AS INTEGER)) ELSE " S "conv_impl(" S "as_string(n), CAST(f AS INTEGER), CAST(t AS INTEGER)) END"},
    {"pmod", "(a, b) AS " S "pmod_impl(a, b)"},
    {"width_bucket", "(v, lo, hi, n) AS " S "width_bucket_impl(v, lo, hi, n)"},
    {"rand", "() AS random(), (s) AS " S "rand_seeded(s)"},
    {"random", "() AS random(), (s) AS " S "rand_seeded(s)"},
    {"randn", "() AS sqrt(-2 * ln(random())) * cos(2 * pi() * random()), (s) AS " S "randn_seeded(s)"},
    {"try_divide", "(a, b) AS " S "try_divide_impl(a, b)"},
    {"factorial", "(n) AS CASE WHEN n < 0 OR n > 20 THEN NULL ELSE CAST(factorial(CAST(n AS INTEGER)) AS BIGINT) END"},
    {"bin", "(n) AS CASE WHEN n IS NULL THEN NULL WHEN " S "as_long(n) >= 0 THEN bin(" S "as_long(n)) ELSE bin(" S "as_long(n) + 18446744073709551616::HUGEINT) END"},
    {"bit_count", "(n) AS CAST(bit_count(CAST(n AS BIGINT)) AS INTEGER)"},
    // BitwiseGet: a position outside [0, the bit size of the input type) is an IllegalArgumentException (no class);
    // a NULL argument is NULL without the check
    {"bit_get", "(n, p) AS CASE WHEN n IS NULL OR p IS NULL THEN NULL WHEN CAST(p AS INTEGER) < 0 THEN error('Invalid bit position: ' || CAST(p AS INTEGER) || ' is less than zero') "
                "WHEN CAST(p AS INTEGER) >= CASE typeof(n) WHEN 'TINYINT' THEN 8 WHEN 'SMALLINT' THEN 16 WHEN 'INTEGER' THEN 32 ELSE 64 END "
                "THEN error('Invalid bit position: ' || CAST(p AS INTEGER) || ' exceeds the bit upper limit') "
                "ELSE CAST((CAST(n AS BIGINT) >> CAST(p AS INTEGER)) & 1 AS TINYINT) END"},
    {"getbit", "(n, p) AS " S "bit_get(n, p)"},

    // ---- date / time ----
    {"current_date", "() AS current_date"},
    {"curdate", "() AS current_date"},
    {"current_timestamp", "() AS CAST(now() AS TIMESTAMP)"},
    {"now", "() AS CAST(now() AS TIMESTAMP)"},
    {"localtimestamp", "() AS CAST(CAST(now() AS TIMESTAMP) AS system.spark.spark_timestamp_ntz)"},
    {"current_timezone", "() AS " S "spark_session_timezone()"},
    // (a call, no conditional: spark_call_mark; null-intolerant: a NULL value is NULL before the format is evaluated,
    // per row as nullSafeEval and by NullPropagation for a NULL literal: date_format(CAST(NULL AS DATE),
    // regexp_extract('0', '', 3)) over no rows is empty, date_format(ts, regexp_extract('0', '', 3)) raises; live 3.5.10)
    {"format_zoned", "(w, f) AS " S "spark_call_mark(CASE WHEN w IS NULL THEN NULL WHEN regexp_matches(f, '[zZXxVO]') OR regexp_matches(" S "spark_session_timezone(), '^(UTC|UT)?[+-]') THEN " S "format_datetime_zone(w, f, " S "spark_session_timezone(), "
                     S "session_utc_or(0, CAST(epoch(timezone('UTC', w)) - epoch(" S "session_wall_instant(w)) AS INTEGER)), "
                     S "session_exact_utc_or('UTC', strftime(" S "session_wall_instant(w), '%Z'))) ELSE " S "format_datetime(w, f) END)"},
    {"date", "(x) AS " S "as_date(x)"},
    {"timestamp", "(x) AS " S "as_timestamp(x)"},
    {"to_date", "(s) AS " S "as_date_text(s), (s, f) AS " S "parse_with_format(s, f, CAST(NULL AS DATE))"},
    {"to_timestamp", "(s) AS " S "as_timestamp_gap_text(s), (s, f) AS " S "parse_with_format(s, f, CAST(NULL AS TIMESTAMP))"},
    {"to_timestamp_ltz", "(s) AS " S "as_timestamp_text(s), (s, f) AS " S "parse_ltz_with_format(s, f, CAST(NULL AS TIMESTAMP))"},
    {"to_timestamp_ntz", "(s) AS " S "as_timestamp(s, true), (s, f) AS " S "ntz_value(" S "parse_with_format(s, f, CAST(NULL AS TIMESTAMP), 3))"},
    {"try_to_timestamp", "(s) AS " S "as_timestamp_try(s), (s, f) AS " S "parse_ltz_with_format(s, f, CAST(NULL AS TIMESTAMP), 0)"},
    // to_timestamp / try_to_timestamp under spark.sql.timestampType=TIMESTAMP_NTZ (ParseToTimestamp with the session's
    // timestamp type; the grammar calls these in their place, named as the function called)
    {"ntz_to_timestamp", "(s) AS " S "as_timestamp(s, true), (s, f) AS " S "ntz_value(" S "parse_with_format(s, f, CAST(NULL AS TIMESTAMP), 3))"},
    {"ntz_try_to_timestamp", "(s) AS " S "as_timestamp_try(s, true), (s, f) AS " S "ntz_value(" S "parse_with_format(s, f, CAST(NULL AS TIMESTAMP), 2))"},
    {"date_format", "(t, f) AS " S "format_zoned(" S "as_timestamp_gap(t), f)"},
    {"from_unixtime", "(t) AS " S "format_zoned(" S "instant_wall(CASE WHEN typeof(t) IN ('BIGINT', 'INTEGER', 'SMALLINT', 'TINYINT') THEN timezone('UTC', " S "epoch_seconds_wrap(CAST(t AS BIGINT))) ELSE to_timestamp(" S "as_double_param(t)) END), 'yyyy-MM-dd HH:mm:ss'), "
                      "(t, f) AS " S "format_zoned(" S "instant_wall(CASE WHEN typeof(t) IN ('BIGINT', 'INTEGER', 'SMALLINT', 'TINYINT') THEN timezone('UTC', " S "epoch_seconds_wrap(CAST(t AS BIGINT))) ELSE to_timestamp(" S "as_double_param(t)) END), f)"},
    // the wall clock is used once (as the lambda's list element, with the zone, which keeps subqueries out of the lambda): an expression that raises (make_timestamp's range check)
    // must not be hoisted out of a conditional branch by common subexpression elimination
    {"normalize_wall", "(w) AS CASE WHEN current_setting('TimeZone') IN ('UTC', 'Etc/UTC', 'GMT') OR left(current_setting('TimeZone'), 1) IN ('+', '-') THEN w "
                       "ELSE list_transform([w], lambda __l_x: timezone(current_setting('TimeZone'), CASE WHEN timezone(current_setting('TimeZone'), timezone(current_setting('TimeZone'), __l_x) - INTERVAL 1 HOUR) = __l_x THEN timezone(current_setting('TimeZone'), __l_x) - INTERVAL 1 HOUR "
                       "WHEN timezone(current_setting('TimeZone'), timezone(current_setting('TimeZone'), __l_x) - INTERVAL 30 MINUTE) = __l_x THEN timezone(current_setting('TimeZone'), __l_x) - INTERVAL 30 MINUTE ELSE timezone(current_setting('TimeZone'), __l_x) END))[1] END"},
    {"epoch_seconds_wall", "(n) AS CAST(timezone('UTC', " S "epoch_seconds_wrap(n)) AS TIMESTAMP)"},
    {"unix_timestamp", "() AS CAST(floor(epoch(now())) AS BIGINT), "
                       "(t) AS CAST(floor(epoch(CASE WHEN typeof(t) = 'VARCHAR' THEN " S "wall_to_instant_text(" S "parse_datetime(" S "as_string(t), 'yyyy-MM-dd HH:mm:ss', 1), current_setting('TimeZone'), " S "as_string(t)) ELSE " S "unix_wall_to_instant(" S "as_timestamp(t), current_setting('TimeZone')) END)) AS BIGINT), "
                       "(t, f) AS CAST(floor(epoch(CASE WHEN typeof(t) = 'VARCHAR' THEN " S "wall_to_instant_text(" S "parse_with_format(t, f, CAST(NULL AS TIMESTAMP), 1), current_setting('TimeZone'), t) ELSE " S "unix_wall_to_instant(" S "as_timestamp(t), current_setting('TimeZone')) END)) AS BIGINT)"},
    {"to_unix_timestamp", "(t) AS " S "unix_timestamp(t), (t, f) AS " S "unix_timestamp(t, f)"},
    {"add_months", "(d, n) AS " S "date_plus_interval(" S "as_date(d), to_months(CAST(n AS INTEGER)))"},
    {"date_add", "(d, n) AS " S "date_add_days(" S "as_date(d), " S "days_arg(n, 'date_add'))"},
    {"dateadd", "(d, n) AS " S "date_add_days(" S "as_date(d), " S "days_arg(n, 'date_add'))"},
    {"date_sub", "(d, n) AS " S "date_sub_days(" S "as_date(d), " S "days_arg(n, 'date_sub'))"},
    // DateDiff is end - start in Java int arithmetic: it wraps, ANSI mode too (live 3.5.10: datediff(DATE '2024-02-29',
    // date_from_unix_date(-2147483636)) is -2147463878; conf-fuzz seed 9163)
    {"datediff", "(e, s) AS " S "int_wrap(" S "as_date(e) - " S "as_date(s))"},
    {"date_diff", "(e, s) AS " S "int_wrap(" S "as_date(e) - " S "as_date(s))"},
    {"date_from_unix_date", "(n) AS DATE '1970-01-01' + CAST(n AS INTEGER)"},
    {"unix_date", "(d) AS CAST(" S "as_date(d) - DATE '1970-01-01' AS INTEGER)"},
    {"unix_seconds", "(t) AS CAST(floor(epoch(" S "session_wall_instant(" S "as_timestamp(" S "no_ntz_arg(t, 'unix_seconds'))))) AS BIGINT)"},
    {"unix_millis", "(t) AS CAST(floor(epoch_us(" S "session_wall_instant(" S "as_timestamp(" S "no_ntz_arg(t, 'unix_millis')))) / 1000) AS BIGINT)"},
    {"unix_micros", "(t) AS epoch_us(" S "session_wall_instant(" S "as_timestamp(" S "no_ntz_arg(t, 'unix_micros'))))"},
    {"timestamp_seconds", "(n) AS " S "instant_wall(" S "seconds_exact(n))"},
    {"timestamp_millis", "(n) AS " S "instant_wall(" S "millis_exact(n))"},
    {"timestamp_micros", "(n) AS " S "instant_wall(timezone('UTC', make_timestamp(CAST(n AS BIGINT))))"},
    {"year", "(d) AS CAST(year(" S "as_date(d)) AS INTEGER)"},
    {"quarter", "(d) AS CAST(quarter(" S "as_date(d)) AS INTEGER)"},
    {"month", "(d) AS CAST(month(" S "as_date(d)) AS INTEGER)"},
    {"day", "(d) AS CAST(day(" S "as_date(d)) AS INTEGER)"},
    {"dayofmonth", "(d) AS CAST(day(" S "as_date(d)) AS INTEGER)"},
    {"dayofyear", "(d) AS CAST(dayofyear(" S "as_date(d)) AS INTEGER)"},
    {"dayofweek", "(d) AS CAST(dayofweek(" S "as_date(d)) + 1 AS INTEGER)"},
    {"weekday", "(d) AS CAST(isodow(" S "as_date(d)) - 1 AS INTEGER)"},
    {"weekofyear", "(d) AS CAST(weekofyear(" S "as_date(d)) AS INTEGER)"},
    {"hour", "(t) AS CAST(hour(" S "as_timestamp(t)) AS INTEGER)"},
    {"minute", "(t) AS CAST(minute(" S "as_timestamp(t)) AS INTEGER)"},
    {"second", "(t) AS CAST(second(" S "as_timestamp(t)) AS INTEGER)"},
    {"last_day", "(d) AS " S "last_day_impl(" S "as_date(d))"},
    {"next_day", "(d, w) AS " S "next_day_text(" S "as_date(d), " S "as_string(w))"},
    {"months_between", "(a, b) AS " S "months_between_zoned(" S "as_timestamp(a), " S "as_timestamp(b), true), "
                       "(a, b, r) AS " S "months_between_zoned(" S "as_timestamp(a), " S "as_timestamp(b), r)"},
    // the change of the session zone's offset since the wall clock's local midnight (seconds; 0 in a UTC session)
    {"wall_day_shift", "(w) AS " S "session_utc_or(0, CAST((epoch(timezone('UTC', w)) - epoch(" S "session_wall_instant(w))) - "
                       "(epoch(timezone('UTC', date_trunc('day', w))) - epoch(" S "session_wall_instant(date_trunc('day', w)))) AS INTEGER))"},
    {"months_between_zoned", "(a, b, r) AS " S "months_between_impl(a, b, r, " S "wall_day_shift(a), " S "wall_day_shift(b))"},
    // the unit is looked up in a map (a CASE on upper(f) would copy f into every branch)
    // computed on the DATE (DuckDB's date_trunc goes through TIMESTAMP and fails past its range)
    {"trunc", "(d, f) AS " S "trunc_date(" S "as_date(d), f)"},
    {"date_trunc",
     "(f, t) AS date_trunc(MAP {'YEAR': 'year', 'YYYY': 'year', 'YY': 'year', 'QUARTER': 'quarter', 'MONTH': 'month', "
     "'MM': 'month', 'MON': 'month', 'WEEK': 'week', 'DAY': 'day', 'DD': 'day', 'HOUR': 'hour', 'MINUTE': 'minute', "
     "'SECOND': 'second', 'MILLISECOND': 'millisecond', 'MICROSECOND': 'microsecond'}[upper(" S "spark_push_barrier(f))], " S "as_timestamp_gap(t))"},
    {"date_part", "(f, t) AS " S "date_part_value(f, t)"},
    {"datepart", "(f, t) AS " S "date_part_value(f, t)"},
    // `extract`(f, t), the function form called by its quoted name (EXTRACT(...) is SpExtractCall / ExtractExpression)
    {"extract", "(f, t) AS " S "date_part_value(f, t)"},
    {"regr_count", "(y, x) AS CAST(regr_count(y, x) AS BIGINT)"},
    {"uuid", "() AS CAST(uuid() AS VARCHAR)"},
    {"make_timestamp", "(y, mo, d, h, mi, s) AS " S "normalize_wall(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6)))), "
                       "(y, mo, d, h, mi, s, tz) AS CAST(timezone(current_setting('TimeZone'), " S "wall_to_instant(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6))), " S "zone_id(tz))) AS TIMESTAMP)"},
    
    {"make_timestamp_ltz", "(y, mo, d, h, mi, s) AS " S "normalize_wall(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6)))), "
                           "(y, mo, d, h, mi, s, tz) AS CAST(timezone(current_setting('TimeZone'), " S "wall_to_instant(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6))), " S "zone_id(tz))) AS TIMESTAMP)"},
    {"make_timestamp_ntz", "(y, mo, d, h, mi, s) AS " S "ntz_value(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6))))"},
    // make_timestamp under spark.sql.timestampType=TIMESTAMP_NTZ: MakeTimestamp with TIMESTAMP_NTZ ignores the zone
    {"ntz_make_timestamp", "(y, mo, d, h, mi, s) AS " S "ntz_value(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6)))), "
                           "(y, mo, d, h, mi, s, tz) AS " S "ntz_value(" S "make_timestamp_checked(CAST(y AS BIGINT), CAST(mo AS BIGINT), CAST(d AS BIGINT), CAST(h AS BIGINT), CAST(mi AS BIGINT), CAST(s AS DECIMAL(16, 6))))"},
    {"make_date", "(y, m, d) AS " S "make_date_checked(CAST(y AS BIGINT), CAST(m AS BIGINT), CAST(d AS BIGINT))"},
    // make_dt_interval / make_ym_interval are Spark's INTERVAL DAY TO SECOND / INTERVAL YEAR TO MONTH
    {"make_dt_interval", "() AS " S "interval_typed(INTERVAL 0 SECOND, 'DAY TO SECOND'), (d) AS " S "interval_typed(" S "day_time_interval_check(to_days(CAST(d AS INTEGER))), 'DAY TO SECOND'), (d, h) AS " S "interval_typed(" S "day_time_interval_check(to_days(CAST(d AS INTEGER)) + to_hours(CAST(h AS BIGINT))), 'DAY TO SECOND'), "
                         "(d, h, m) AS " S "interval_typed(" S "day_time_interval_check(to_days(CAST(d AS INTEGER)) + to_hours(CAST(h AS BIGINT)) + to_minutes(CAST(m AS BIGINT))), 'DAY TO SECOND'), "
                         "(d, h, m, s) AS " S "interval_typed(" S "day_time_interval_check(to_days(CAST(d AS INTEGER)) + to_hours(CAST(h AS BIGINT)) + to_minutes(CAST(m AS BIGINT)) + to_microseconds(CAST(round(CAST(" S "implicit_as(s, CAST(NULL AS DECIMAL(18, 6))) AS DECIMAL(38, 6)) * 1000000) AS BIGINT))), 'DAY TO SECOND')"},
    {"make_ym_interval", "() AS " S "interval_typed(INTERVAL 0 MONTH, 'YEAR TO MONTH'), (y) AS " S "interval_typed(" S "ym_interval_checked(CAST(y AS INTEGER), 0), 'YEAR TO MONTH'), (y, m) AS " S "interval_typed(" S "ym_interval_checked(CAST(y AS INTEGER), CAST(m AS INTEGER)), 'YEAR TO MONTH')"},
    {"from_utc_timestamp", "(t, tz) AS CAST(timezone('UTC', " S "instant_zone_wall(timezone('UTC', timezone('UTC', " S "wall_to_instant(" S "as_timestamp(t), current_setting('TimeZone')))), " S "zone_id(tz))) AS TIMESTAMP)"},
    {"to_utc_timestamp", "(t, tz) AS CAST(" S "wall_to_instant(timezone('UTC', " S "wall_to_instant(" S "as_timestamp(t), current_setting('TimeZone'))), " S "zone_id(tz)) AS TIMESTAMP)"},
    // Spark's ConvertTimezone returns a TIMESTAMP_NTZ
    {"convert_timezone", "(tgt, t) AS CAST(CAST(timezone(" S "zone_id(tgt), " S "wall_to_instant(" S "as_timestamp(t), current_setting('TimeZone'))) AS TIMESTAMP) AS system.spark.spark_timestamp_ntz), "
                         "(src, tgt, t) AS CAST(CAST(timezone(" S "zone_id(tgt), " S "wall_to_instant(" S "as_timestamp(t), " S "zone_id(src))) AS TIMESTAMP) AS system.spark.spark_timestamp_ntz)"},
    // Spark buckets a TIMESTAMP by its UTC epoch microseconds and shows the bounds in the session zone: under another
    // session zone the wall clock goes to its UTC wall clock, is bucketed there, and the bounds come back (tz-window)
    // invoke(lambda ...) binds a parameter that is used twice once: a macro copies its argument per use, so window()
    // nested in its own argument would bind 2^depth copies (test/fuzz/parse_budget.py)
    {"window", "(t, d) AS invoke(lambda ts, iv: " S "session_utc_or(" S "window_bounds(ts, iv), " S "window_zoned(ts, iv)), " S "as_timestamp(t), " S "window_duration(d))"},
    {"__spark_window", "(t, d) AS invoke(lambda ts, iv: " S "session_utc_or(" S "window_bounds(ts, iv), " S "window_zoned(ts, iv)), " S "as_timestamp(t), " S "window_duration(d))"},
    {"window_zoned", "(t, d) AS " S "window_from_utc(" S "window_bounds(timezone('UTC', " S "session_wall_instant(t)), d))"},
    {"window_from_utc", "(w) AS invoke(lambda b: struct_pack(\"start\" := " S "instant_wall(timezone('UTC', b['start'])), \"end\" := " S "instant_wall(timezone('UTC', b['end']))), w)"},
    {"window_time", "(w) AS w['end'] - INTERVAL 1 MICROSECOND"},

    // ---- collections ----
    {"array_contains", "(a, v) AS " S "spark_call_mark(CASE WHEN " S "null_type_check(a, 'array_contains') IS NULL OR " S "null_type_check(v, 'array_contains') IS NULL THEN NULL WHEN list_contains(" S "binary_collated(a), " S "binary_collated(" S "elem_interval_check(v, a))) THEN true WHEN " S "list_has_null(a) THEN NULL ELSE false END)"},
    {"array_append", "(a, v) AS CASE WHEN a IS NULL THEN NULL ELSE list_append(" S "elem_array(a, v), " S "elem_value(" S "elem_interval_check(v, a), a)) END"},
    {"array_prepend", "(a, v) AS CASE WHEN a IS NULL THEN NULL ELSE list_prepend(" S "elem_value(" S "elem_interval_check(v, a), a), " S "elem_array(a, v)) END"},
    // (ArrayCompact is RuntimeReplaceable by ArrayFilter, and ArraySort's default comparator a lambda: Spark higher-order
    // functions, never folded; hof_result tags them)
    {"array_compact", "(a) AS " S "hof_result(list_filter(a, lambda __l_x: __l_x IS NOT NULL))"},
    {"array_distinct", "(a) AS list_filter(a, lambda __l_x, __l_i: list_position(" S "binary_collated(list_transform(a, lambda __l_y: " S "zero_key(__l_y))), " S "binary_collated(" S "zero_key(__l_x))) = __l_i + 1)"},
    // NULL if either array is NULL (DuckDB's list functions treat a NULL list as empty); array_pair(a, b) is `a`. The
    // public macros widen both arrays to the tightest common element type first (array_widen, BINARY_ARRAY_DIFF_TYPES
    // without one); the *_typed bodies come first so that their subquery variants exist when the callers register
    {"array_union_typed", "(a, b) AS CASE WHEN " S "array_pair(a, b) IS NULL OR b IS NULL THEN NULL ELSE " S "array_distinct(list_concat(a, b)) END"},
    {"array_intersect_typed", "(a, b) AS CASE WHEN " S "array_pair(a, b) IS NULL OR b IS NULL THEN NULL ELSE list_filter(" S "array_distinct(a), lambda __l_x: list_position(" S "binary_collated(list_transform(b, lambda __l_y: " S "zero_key(__l_y))), " S "binary_collated(" S "zero_key(__l_x))) IS NOT NULL) END"},
    {"array_except_typed", "(a, b) AS CASE WHEN " S "array_pair(a, b) IS NULL OR b IS NULL THEN NULL ELSE list_filter(" S "array_distinct(a), lambda __l_x: list_position(" S "binary_collated(list_transform(b, lambda __l_y: " S "zero_key(__l_y))), " S "binary_collated(" S "zero_key(__l_x))) IS NULL) END"},
    {"arrays_overlap_typed", "(a, b) AS CASE WHEN " S "array_pair(a, b) IS NULL OR b IS NULL THEN NULL WHEN list_has_any(" S "binary_collated(a), " S "binary_collated(b)) THEN true "
                       "WHEN len(a) > 0 AND len(b) > 0 AND (list_count(a) < len(a) OR list_count(b) < len(b)) THEN NULL ELSE false END"},
    {"array_union", "(a, b) AS " S "array_union_typed(" S "array_widen(a, b, 'array_union'), " S "array_widen(b, a, 'array_union', true))"},
    {"array_intersect", "(a, b) AS " S "array_intersect_typed(" S "array_widen(a, b, 'array_intersect'), " S "array_widen(b, a, 'array_intersect', true))"},
    {"array_except", "(a, b) AS " S "array_except_typed(" S "array_widen(a, b, 'array_except'), " S "array_widen(b, a, 'array_except', true))"},
    // GetJsonObject / ArrayJoin read their json / array first and are NULL without evaluating the rest (a foldable
    // get_json_object(NULL, regexp_extract('0', '', 3)) is NULL, live 3.5.10); neither is NullIntolerant, so the test is
    // spelled NOT (x IS NOT NULL), which NullPropagatedFirst does not take for NullPropagation's: a call that is not
    // foldable folds its other children (SparkCallCase)
    {"array_join", "(a, d) AS " S "spark_call_mark(CASE WHEN NOT (a IS NOT NULL) THEN NULL ELSE " S "array_join_impl(list_transform(a, lambda __l_x: " S "as_string(__l_x)), d) END), "
                   "(a, d, r) AS " S "spark_call_mark(CASE WHEN NOT (a IS NOT NULL) THEN NULL ELSE " S "array_join_impl(list_transform(a, lambda __l_x: " S "as_string(__l_x)), d, r) END)"},
    // arrays / structs as elements: the largest / smallest non-NULL element in Spark's order (NULL fields first)
    {"array_max", "(a) AS CASE WHEN " S "simple_sort_key(a) THEN list_max(a) ELSE list_last(list_filter(" NESTED_SORT_ASC ", lambda __l_e: __l_e IS NOT NULL)) END"},
    {"array_min", "(a) AS CASE WHEN " S "simple_sort_key(a) THEN list_min(a) ELSE list_first(list_filter(" NESTED_SORT_ASC ", lambda __l_e: __l_e IS NOT NULL)) END"},
    // (the value behind spark_push_barrier, which has no statistics: DuckDB's list_position prunes a call whose
    // statistics never match to NULL without evaluating the value, where ArrayPosition evaluates it and raises:
    // if(i > 0, array_position(ai, length(regexp_extract('0', '', 3))), 0), live 3.5.10)
    {"array_position", "(a, v) AS " S "spark_call_mark(CASE WHEN a IS NULL OR " S "null_type_check(v, 'array_position', a) IS NULL THEN NULL ELSE " S "spark_call_mark(coalesce(CAST(list_position(" S "binary_collated(" S "elem_array(a, v)), " S "binary_collated(" S "elem_value(" S "spark_push_barrier(v), a))) AS BIGINT), 0)) END)"},
    {"array_remove", "(a, v) AS CASE WHEN v IS NULL THEN NULL ELSE list_filter(" S "elem_array(a, v), lambda __l_x: __l_x IS NULL OR __l_x != " S "elem_value(v, a)) END"},
    // (array_remove of a NULL literal array, spark_semantics.cpp ShareNestedArrayInsert: NULL before v is evaluated. Apart
    // from array_remove, where the second test of `a` would copy a nested call at every level)
    {"array_remove_null", "(a, v) AS CASE WHEN a IS NULL OR v IS NULL THEN NULL ELSE list_filter(" S "elem_array(a, v), lambda __l_x: __l_x IS NULL OR __l_x != " S "elem_value(v, a)) END"},
    {"array_repeat", "(v, n) AS CASE WHEN n IS NULL THEN " S "spark_eval_discard(NULL, v) ELSE list_transform(range(greatest(CAST(n AS BIGINT), 0)), lambda __l_i: v) END"},
    {"array_size", "(a) AS CAST(len(a) AS INTEGER)"},
    // arrays / structs as elements: DuckDB orders a nested NULL last, Spark first (order_key)
    {"array_sort", "(a) AS " S "hof_result(CASE WHEN " S "simple_sort_key(a) THEN list_sort(a, 'ASC', 'NULLS LAST') ELSE list_transform(list_sort(list_transform(a, lambda __l_x: {'n': __l_x IS NULL, 'k': " S "order_key(__l_x), 'v': __l_x}), 'ASC'), lambda __l_e: struct_extract(__l_e, 'v')) END)"},
    {"sort_array", "(a) AS CASE WHEN " S "sort_array_simple_key(a) THEN list_sort(a, 'ASC', 'NULLS FIRST') ELSE " NESTED_SORT_ASC " END, (a, ascending) AS CASE WHEN " S "sort_array_simple_key(a) THEN CASE WHEN ascending THEN list_sort(a, 'ASC', 'NULLS FIRST') ELSE list_sort(a, 'DESC', 'NULLS LAST') END ELSE list_transform(list_sort(list_transform(a, lambda __l_x: {'n': __l_x IS NOT NULL, 'k': " S "order_key(__l_x), 'v': __l_x}), CASE WHEN ascending THEN 'ASC' ELSE 'DESC' END), lambda __l_e: struct_extract(__l_e, 'v')) END"},
    {"arrays_overlap", "(a, b) AS " S "arrays_overlap_typed(" S "array_widen(a, b, 'arrays_overlap'), " S "array_widen(b, a, 'arrays_overlap', true))"},
    {"array_insert", "(a, p, v) AS " S "array_insert_impl(" S "elem_array(a, v), CASE WHEN p < 0 AND " S "conf_bool('spark.sql.legacy.negativeIndexInArrayInsert') THEN p - 1 ELSE p END, " S "elem_value(v, a))"},
    // array_insert nested in another call's array (conf fuzz seed 9153: array_insert(array_insert(ai, 3, bi), 0, 5S)
    // under array_intersect / arrays_overlap planned 10^depth copies, 3.9s) is bound by the semantic pass as
    // invoke(lambda __spark_ia: array_insert_shared(__spark_ia, p, v), <array>) (__spark_ia, "_" appended while taken): the array once. Its body raises through
    // raise_shared, which DuckDB does not mark VOLATILE as it does error(): an invoke whose lambda body is volatile is
    // volatile itself (folds, CSE and filter pushdown skip it). A plain array_insert keeps error() and binds as before
    {"array_insert_shared", "(a, p, v) AS " S "array_insert_shared_impl(" S "elem_array(a, v), CASE WHEN p < 0 AND " S "conf_bool('spark.sql.legacy.negativeIndexInArrayInsert') THEN p - 1 ELSE p END, " S "elem_value(v, a))"},
    {"array_insert_impl",
     "(a, p, v) AS CASE WHEN a IS NULL OR p IS NULL THEN NULL "
     // Spark's array size limit. The padding lengths are capped too: constant folding evaluates every branch
     "WHEN p > 2147483632 OR p < -2147483632 THEN error('[_LEGACY_ERROR_TEMP_2159] Unsuccessful try to concat arrays with ' || abs(p) || ' elements due to exceeding the array size limit 2147483632.') "
     "WHEN p > 0 AND p <= len(a) + 1 THEN list_concat(list_slice(a, 1, p - 1), [v], list_slice(a, p, len(a))) "
     "WHEN p > 0 THEN list_concat(a, list_transform(range(CASE WHEN p > 2147483632 THEN 0 ELSE p - 1 - len(a) END), lambda __l_i: NULL), [v]) "
     "WHEN p < 0 AND -p <= len(a) THEN list_concat(list_slice(a, 1, len(a) + p + 1), [v], list_slice(a, len(a) + p + 2, len(a))) "
     "WHEN p < 0 THEN list_concat([v], list_transform(range(CASE WHEN p < -2147483632 THEN 0 ELSE -p - len(a) - 1 END), lambda __l_i: NULL), a) "
     "ELSE error('[INVALID_INDEX_OF_ZERO] The index 0 is invalid.' || left(CAST(len(a) AS VARCHAR), 0)) END"},
    {"array_insert_shared_impl",
     "(a, p, v) AS CASE WHEN a IS NULL OR p IS NULL THEN NULL "
     // Spark's array size limit. The padding lengths are capped too: constant folding evaluates every branch
     "WHEN p > 2147483632 OR p < -2147483632 THEN " S "raise_shared('[_LEGACY_ERROR_TEMP_2159] Unsuccessful try to concat arrays with ' || abs(p) || ' elements due to exceeding the array size limit 2147483632.') "
     "WHEN p > 0 AND p <= len(a) + 1 THEN list_concat(list_slice(a, 1, p - 1), [v], list_slice(a, p, len(a))) "
     "WHEN p > 0 THEN list_concat(a, list_transform(range(CASE WHEN p > 2147483632 THEN 0 ELSE p - 1 - len(a) END), lambda __l_i: NULL), [v]) "
     "WHEN p < 0 AND -p <= len(a) THEN list_concat(list_slice(a, 1, len(a) + p + 1), [v], list_slice(a, len(a) + p + 2, len(a))) "
     "WHEN p < 0 THEN list_concat([v], list_transform(range(CASE WHEN p < -2147483632 THEN 0 ELSE -p - len(a) - 1 END), lambda __l_i: NULL), a) "
     "ELSE " S "raise_shared('[INVALID_INDEX_OF_ZERO] The index 0 is invalid.' || left(CAST(len(a) AS VARCHAR), 0)) END"},
    // the errors carry len(a) (an empty suffix) so that the count fold still sees the array once the CASE folds away
    {"slice", "(a, s, l) AS CASE WHEN a IS NULL OR s IS NULL OR l IS NULL THEN NULL WHEN l < 0 THEN error('Unexpected value for length in function slice: length must be greater than or equal to 0.' || left(CAST(len(a) AS VARCHAR), 0)) "
              "WHEN s > 0 THEN list_slice(a, s, CAST(s AS BIGINT) + l - 1) WHEN s < 0 AND len(a) + s + 1 >= 1 THEN list_slice(a, len(a) + s + 1, len(a) + s + l) "
              "WHEN s < 0 THEN [] ELSE error('Unexpected value for start in function slice: SQL array indices start at 1.' || left(CAST(len(a) AS VARCHAR), 0)) END"},
    {"shuffle", "(a) AS list_transform(list_sort(list_transform(a, lambda __l_x: {'r': random(), 'v': __l_x})), lambda __l_e: struct_extract(__l_e, 'v'))"},
    {"get", "(a, i) AS " S "get_value(a, i)"},
    {"exists", "(a, f) AS " S "exists_result(list_transform(a, f), " S "conf_bool('spark.sql.legacy.followThreeValuedLogicInArrayExists'))"},
    {"forall", "(a, f) AS " S "forall_result(list_transform(a, f), true)"},
    // (a NULL array is NULL, the finish lambda not applied: ArrayAggregate.eval)
    {"aggregate", "(a, z, m) AS " S "merge_type_check(list_reduce(a, m, z), z, 'aggregate'), "
               "(a, z, m, f) AS CASE WHEN a IS NULL THEN NULL ELSE list_transform([" S "merge_type_check(list_reduce(a, m, z), z, 'aggregate')], f)[1] END"},
    {"reduce", "(a, z, m) AS " S "merge_type_check(list_reduce(a, m, z), z, 'reduce'), "
               "(a, z, m, f) AS CASE WHEN a IS NULL THEN NULL ELSE list_transform([" S "merge_type_check(list_reduce(a, m, z), z, 'reduce')], f)[1] END"},
    // a NULL key is NULL (Spark's ArrayContains over the keys), also for an empty map
    // the map is evaluated before the lookup (ArrayContains): a NULL map never evaluates it (map_contains_key_value)
    {"map_contains_key", "(m, k) AS " S "map_contains_key_value(m, k)"},
    {"map_keys", "(m) AS map_keys(m)"},
    {"map_values", "(m) AS map_values(m)"},
    {"map_entries", "(m) AS map_entries(m)"},
    // a NULL delimiter makes the map NULL (StringToMap reads both delimiters before the text)
    {"str_to_map", "(s, p, k) AS CASE WHEN p IS NULL OR k IS NULL THEN NULL ELSE " S "map_from_entries_value(list_transform(" S "split(s, p), lambda __l_kv: {'key': " S "split(__l_kv, k, 2)[1], 'value': " S "split(__l_kv, k, 2)[2]})) END"},
    {"str_to_map_2", "(s, p) AS " S "map_from_entries_value(list_transform(" S "split(s, p), lambda __l_kv: {'key': " S "split(__l_kv, ':', 2)[1], 'value': " S "split(__l_kv, ':', 2)[2]}))"},
    {"array_agg", "(x) AS coalesce(list(x) FILTER (WHERE x IS NOT NULL), [])"},

    // ---- json ----
    {"get_json_object", "(j, p) AS " S "spark_call_mark(CASE WHEN NOT (j IS NOT NULL) THEN NULL ELSE " S "get_json_object_impl(j, p) END)"},
    {"json_array_length", "(j) AS " S "json_array_length_impl(j)"},
    {"json_object_keys", "(j) AS " S "json_object_keys_impl(j)"},

    // ---- aggregates ----
    {"collect_list", "(x) AS coalesce(list(x) FILTER (WHERE x IS NOT NULL), [])"},
    {"try_sum", "(x) AS " S "spark_try_sum(" S "as_sum_operand(x))"},
    {"try_avg", "(x) AS " S "spark_try_avg(" S "as_sum_operand(x))"},
    {"__pivot_sum", "(x) AS sum(x)"},
    {"__pivot_avg", "(x) AS avg(x)"},
    {"sliding_windows", "(t, d, s) AS " S "session_utc_or(" S "sliding_windows_impl(" S "as_timestamp(t), " S "window_duration(d), " S "window_duration(s)), "
                        "list_transform(" S "sliding_windows_impl(timezone('UTC', " S "session_wall_instant(" S "as_timestamp(t))), " S "window_duration(d), " S "window_duration(s)), lambda __l_w: " S "window_from_utc(__l_w))), "
                        "(t, d, s, o) AS " S "session_utc_or(" S "sliding_windows_impl(" S "as_timestamp(t), " S "window_duration(d), " S "window_duration(s), " S "window_duration(o)), "
                        "list_transform(" S "sliding_windows_impl(timezone('UTC', " S "session_wall_instant(" S "as_timestamp(t))), " S "window_duration(d), " S "window_duration(s), " S "window_duration(o)), lambda __l_w: " S "window_from_utc(__l_w)))"},
    {"bool_and", "(x) AS bool_and(x)"},
    {"bool_or", "(x) AS bool_or(x)"},
    {"first", "(x) AS first(x), (x, n) AS CASE WHEN n THEN first(x) FILTER (WHERE x IS NOT NULL) ELSE first(x) END"},
    {"first_value", "(x) AS first(x), (x, n) AS CASE WHEN n THEN first(x) FILTER (WHERE x IS NOT NULL) ELSE first(x) END"},
    {"any_value", "(x) AS first(x), (x, n) AS CASE WHEN n THEN first(x) FILTER (WHERE x IS NOT NULL) ELSE first(x) END"},
    {"last", "(x) AS last(x), (x, n) AS CASE WHEN n THEN last(x) FILTER (WHERE x IS NOT NULL) ELSE last(x) END"},
    {"last_value", "(x) AS last(x), (x, n) AS CASE WHEN n THEN last(x) FILTER (WHERE x IS NOT NULL) ELSE last(x) END"},
    // var_pop / stddev_pop / covar_pop / regr_*, var_samp / variance / stddev(_samp) / std / skewness / kurtosis /
    // covar_samp / corr are aggregates of the dialect (spark_aggregates.cpp)
    // ignore_args binds an argument the emulation does not use, so that its type is still checked
    {"histogram_numeric", "(x, n) AS list_transform(" S "histogram_numeric_bins(" S "histogram_input(x), n), lambda __l_e: {'x': " S "histogram_x(struct_extract(__l_e, 'x')), 'y': struct_extract(__l_e, 'y')})"},

    // ---- misc ----
    {"aes_encrypt", "(i, k) AS " S "aes_encrypt_impl(" S "as_binary(i), " S "as_binary(k), 'GCM', 'DEFAULT', ''::BLOB, ''::BLOB), "
                    "(i, k, m) AS " S "aes_encrypt_impl(" S "as_binary(i), " S "as_binary(k), m, 'DEFAULT', ''::BLOB, ''::BLOB), "
                    "(i, k, m, p) AS " S "aes_encrypt_impl(" S "as_binary(i), " S "as_binary(k), m, p, ''::BLOB, ''::BLOB), "
                    "(i, k, m, p, iv) AS " S "aes_encrypt_impl(" S "as_binary(i), " S "as_binary(k), m, p, " S "as_binary(iv), ''::BLOB), "
                    "(i, k, m, p, iv, a) AS " S "aes_encrypt_impl(" S "as_binary(i), " S "as_binary(k), m, p, " S "as_binary(iv), " S "as_binary(a))"},
    {"aes_decrypt", "(i, k) AS " S "aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), 'GCM', 'DEFAULT', ''::BLOB), "
                    "(i, k, m) AS " S "aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), m, 'DEFAULT', ''::BLOB), "
                    "(i, k, m, p) AS " S "aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), m, p, ''::BLOB), "
                    "(i, k, m, p, a) AS " S "aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), m, p, " S "as_binary(a))"},
    // TryAesDecrypt's replacement is TryEval(AesDecrypt(...)): an error anywhere in its arguments is NULL too
    {"try_aes_decrypt", "(i, k) AS TRY(" S "try_aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), 'GCM', 'DEFAULT', ''::BLOB)), "
                        "(i, k, m) AS TRY(" S "try_aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), " S "as_string_constant(m), 'DEFAULT', ''::BLOB)), "
                        "(i, k, m, p) AS TRY(" S "try_aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), " S "as_string_constant(m), " S "as_string_constant(p), ''::BLOB)), "
                        "(i, k, m, p, a) AS TRY(" S "try_aes_decrypt_impl(" S "as_binary(i), " S "as_binary(k), " S "as_string_constant(m), " S "as_string_constant(p), " S "as_binary(a)))"},
    {"count_min_sketch", "(x, e, c, s) AS " S "count_min_sketch_impl(list(x), CAST(e AS DOUBLE), CAST(c AS DOUBLE), CAST(s AS INTEGER))"},
    {"to_char", "(x, f) AS CASE WHEN typeof(x) = 'VARCHAR' AND TRY_CAST(x AS DOUBLE) IS NULL THEN NULL ELSE " S "to_char_impl(CAST(x AS VARCHAR), f) END"},
    {"to_varchar", "(x, f) AS CASE WHEN typeof(x) = 'VARCHAR' AND TRY_CAST(x AS DOUBLE) IS NULL THEN NULL ELSE " S "to_char_impl(CAST(x AS VARCHAR), f) END"},
    {"to_number", "(s, f) AS " S "to_number_value(s, f)"},
    {"try_to_number", "(s, f) AS " S "try_to_number_value(s, f)"},
    {"xpath_double", "(x, p) AS " S "xpath_number_impl(x, p)"},
    {"xpath_number", "(x, p) AS " S "xpath_number_impl(x, p)"},
    {"xpath_float", "(x, p) AS CAST(" S "xpath_number_impl(x, p) AS FLOAT)"},
    {"xpath_int", "(x, p) AS " S "xpath_int_impl(x, p)"},
    {"xpath_long", "(x, p) AS " S "xpath_long_impl(x, p)"},
    {"xpath_short", "(x, p) AS " S "xpath_short_impl(x, p)"},
    {"to_json", "(x) AS " S "to_json_impl(" S "json_zoned(x, 'yyyy-MM-dd''T''HH:mm:ss.SSSXXX'), 'yyyy-MM-dd''T''HH:mm:ss.SSSXXX', CASE WHEN " S "conf_bool('spark.sql.jsonGenerator.ignoreNullFields') THEN 'yyyy-MM-dd' ELSE chr(1) || 'yyyy-MM-dd' END), "
                "(x, o) AS " S "to_json_impl(" S "json_zoned(x, coalesce(" S "options_map(o)['timestampFormat'], 'yyyy-MM-dd''T''HH:mm:ss.SSSXXX')), coalesce(" S "options_map(o)['timestampFormat'], 'yyyy-MM-dd''T''HH:mm:ss.SSSXXX'), CASE WHEN " S "conf_bool('spark.sql.jsonGenerator.ignoreNullFields') THEN coalesce(" S "options_map(o)['dateFormat'], 'yyyy-MM-dd') ELSE chr(1) || coalesce(" S "options_map(o)['dateFormat'], 'yyyy-MM-dd') END)"},
    {"schema_of_json", "(j) AS " S "schema_of_json_impl(j), (j, o) AS " S "schema_of_json_impl(j, o)"},
    {"current_catalog", "() AS 'spark_catalog'"},
    {"current_user", "() AS current_user"},
    {"user", "() AS current_user"},
    {"session_user", "() AS current_user"},
    // (Nondeterministic in Spark, never folded: one value, marked so that the dialect's rules do not fold it either;
    // not volatile, which DuckDB rejects in a window's PARTITION BY / ORDER BY and under TRY)
    {"input_file_name", "() AS " S "spark_nondeterministic_value('')"},
    {"input_file_block_start", "() AS " S "spark_nondeterministic_value(CAST(-1 AS BIGINT))"},
    {"input_file_block_length", "() AS " S "spark_nondeterministic_value(CAST(-1 AS BIGINT))"},
    {"spark_partition_id", "() AS " S "spark_nondeterministic_value(0)"},
    {"bitmap_construct_agg", "(p) AS " S "bitmap_from_positions(list(p))"},
    {"bitmap_or_agg", "(b) AS " S "bitmap_or_list(list(b))"},
    {"bitmap_count", "(b) AS " S "bitmap_count_impl(b)"},
    {"hll_sketch_agg", "(x) AS " S "hll_from_list(list(DISTINCT CAST(hash(" S "binary_collated(" S "no_ntz_arg(" S "strict_no_interval(x, 'hll_sketch_agg', 0, 'UNEXPECTED_INPUT_TYPE'), 'hll_sketch_agg'))) >> 1 AS BIGINT)) FILTER (WHERE x IS NOT NULL)), "
                       "(x, k) AS " S "hll_from_list(list(DISTINCT CAST(hash(" S "binary_collated(" S "no_ntz_arg(" S "strict_no_interval(x, 'hll_sketch_agg', 0, 'UNEXPECTED_INPUT_TYPE'), 'hll_sketch_agg'))) >> 1 AS BIGINT)) FILTER (WHERE x IS NOT NULL), TRY_CAST(k AS INTEGER))"},
    {"hll_union_agg", "(s) AS " S "hll_union_list(list(s)), (s, b) AS " S "hll_union_list(list(s), TRY_CAST(b AS BOOLEAN))"},
    {"hll_union", "(a, b) AS CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE " S "hll_union_list([a, b]) END, (a, b, c) AS CASE WHEN a IS NULL OR b IS NULL OR c IS NULL THEN NULL ELSE " S "hll_union_list([a, b], TRY_CAST(c AS BOOLEAN)) END"},
    {"hll_sketch_estimate", "(s) AS " S "hll_estimate(s)"},
    {"version", "() AS '3.5.9 duckdb'"},
};
// clang-format on

#undef S
#undef NESTED_SORT_ASC

static const char *SPARK_SCHEMA_PREFIX = "spark.";

} // namespace

//! A body with a lambda or a TRY (DuckDB rejects a subquery inside either), or one that calls a macro that has a variant
static bool NeedsSubqueryVariant(const string &body) {
	if (StringUtil::Contains(body, "lambda") || StringUtil::Contains(StringUtil::Lower(body), "try(")) {
		return true;
	}
	size_t position = 0;
	while ((position = body.find(string(SPARK_SCHEMA_PREFIX), position)) != string::npos) {
		position += strlen(SPARK_SCHEMA_PREFIX);
		auto end = body.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_", position);
		if (IsSubqueryMacro(body.substr(position, end == string::npos ? string::npos : end - position))) {
			return true;
		}
	}
	return false;
}

namespace {

//! The aggregates the dialect defines as macros, and the aggregates their bodies call. DuckDB rejects DISTINCT and
//! FILTER on a macro call, so the grammar expands such a call (ExpandSparkMacroAggregate) and puts them on the
//! aggregates of the body.
const unordered_set<string> &MacroAggregateNames() {
	static const unordered_set<string> names = {
	    "any_value",  "array_agg",   "bitmap_construct_agg", "bitmap_or_agg", "bool_and",         "bool_or",
	    "collect_list", "count_if",  "count_min_sketch",     "first",         "first_value",      "histogram_numeric",
	    "hll_sketch_agg", "hll_union_agg", "last",           "last_value",    "regr_count"};
	return names;
}

const unordered_set<string> &MacroBodyAggregateNames() {
	static const unordered_set<string> names = {"first", "last", "list", "count", "bool_and", "bool_or", "regr_count",
	                                            "histogram_numeric_bins"};
	return names;
}

//! the parsed overloads of the macro aggregates: built once, on first use (thread-safe static initialisation), and
//! only read afterwards (every LOAD registers the macros again, possibly while another thread parses)
const unordered_map<string, vector<unique_ptr<ScalarMacroFunction>>> &MacroAggregateBodies() {
	static const auto bodies = [] {
		unordered_map<string, vector<unique_ptr<ScalarMacroFunction>>> result;
		for (auto &macro : SPARK_MACROS) {
			if (!MacroAggregateNames().count(macro.name)) {
				continue;
			}
			DefaultMacro default_macro {SPARK_SCHEMA, macro.name, macro.definition};
			auto info = DefaultFunctionGenerator::CreateInternalMacroInfo(default_macro);
			auto &overloads = result[macro.name];
			for (auto &function : info->macros) {
				if (function->type == MacroType::SCALAR_MACRO) {
					auto copy = function->Copy();
					overloads.push_back(unique_ptr<ScalarMacroFunction>(&copy.release()->Cast<ScalarMacroFunction>()));
				}
			}
		}
		return result;
	}();
	return bodies;
}

void SubstituteParameters(unique_ptr<ParsedExpression> &expr, const vector<string> &parameters,
                          const vector<unique_ptr<ParsedExpression>> &arguments) {
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &ref = expr->Cast<ColumnRefExpression>();
		if (!ref.IsQualified()) {
			for (idx_t i = 0; i < parameters.size(); i++) {
				if (StringUtil::CIEquals(ref.GetColumnName().GetIdentifierName(), parameters[i])) {
					expr = arguments[i]->Copy();
					return;
				}
			}
		}
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(
	    *expr, [&](unique_ptr<ParsedExpression> &child) { SubstituteParameters(child, parameters, arguments); });
}

void AddModifiers(ParsedExpression &expr, bool distinct, const ParsedExpression *filter) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = expr.Cast<FunctionExpression>();
		auto name = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (MacroBodyAggregateNames().count(name)) {
			if (func.GetQualifiedName().Schema().empty()) {
				// DuckDB's own aggregate, as in the macro body (the dialect's name would be the macro again)
				func.SetQualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), func.FunctionName());
			}
			func.DistinctMutable() = func.Distinct() || distinct;
			if (filter) {
				auto &existing = func.FilterMutable();
				existing = existing ? unique_ptr<ParsedExpression>(make_uniq<ConjunctionExpression>(
				                          ExpressionType::CONJUNCTION_AND, std::move(existing), filter->Copy()))
				                    : filter->Copy();
			}
			return;
		}
	}
	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](ParsedExpression &child) { AddModifiers(child, distinct, filter); });
}

} // namespace

bool IsSparkMacroAggregate(const string &lower_name) {
	return MacroAggregateNames().count(lower_name) > 0;
}

unique_ptr<ParsedExpression> ExpandSparkMacroAggregate(const string &lower_name, const FunctionExpression &call) {
	auto entry = MacroAggregateBodies().find(lower_name);
	if (entry == MacroAggregateBodies().end()) {
		return nullptr;
	}
	for (auto &overload : entry->second) {
		if (overload->parameters.size() != call.GetArguments().size() || !overload->default_parameters.empty()) {
			continue;
		}
		vector<string> parameters;
		vector<unique_ptr<ParsedExpression>> arguments;
		for (idx_t i = 0; i < overload->parameters.size(); i++) {
			if (!call.GetArguments()[i].GetName().empty()) {
				return nullptr; // a named argument: left to the macro
			}
			parameters.push_back(overload->parameters[i]->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
			arguments.push_back(call.GetArguments()[i].GetExpression().Copy());
		}
		auto body = overload->expression->Copy();
		// (the substitution does not track lambda scopes: no lambda of these bodies names a parameter, which a
		// changed body must keep true)
		SubstituteParameters(body, parameters, arguments);
		AddModifiers(*body, call.Distinct(), call.Filter().get());
		return body;
	}
	return nullptr;
}

namespace {

struct MacroEntry {
	const SparkMacro *macro;
	//! The `<name>__sq` macro, for a call with an argument that contains a subquery (see SubqueryMacroName)
	bool subquery_variant;
};

//! The overloads of a definition, `(parameters) AS body, (parameters) AS body`: the bodies
vector<string> MacroBodies(const string &definition) {
	vector<string> overloads(1);
	idx_t depth = 0;
	char quote = 0;
	for (auto c : definition) {
		if (quote) {
			quote = c == quote ? 0 : quote;
		} else if (c == '\'' || c == '"') {
			quote = c;
		} else if (c == '(' || c == '[' || c == '{') {
			depth++;
		} else if (c == ')' || c == ']' || c == '}') {
			depth--;
		} else if (c == ',' && depth == 0) {
			overloads.emplace_back();
			continue;
		}
		overloads.back() += c;
	}
	return overloads;
}

//! Every macro of the schema by its name. Which macros have a subquery variant is read off their text: parsing the
//! definitions is most of the time of a LOAD, so each one is parsed when it is first looked up. Built once
//! (thread-safe static initialisation) and only read afterwards.
const unordered_map<string, MacroEntry> &MacroEntries() {
	static const auto entries = [] {
		unordered_map<string, MacroEntry> result;
		for (auto &macro : SPARK_MACROS) {
			bool variant = true;
			for (auto &body : MacroBodies(macro.definition)) {
				variant = variant && NeedsSubqueryVariant(body);
			}
			result[macro.name] = MacroEntry {&macro, false};
			if (variant) {
				// (known to NeedsSubqueryVariant for the macros below it)
				AddSubqueryMacro(macro.name);
				result[string(macro.name) + SUBQUERY_MACRO_SUFFIX] = MacroEntry {&macro, true};
			}
		}
		return result;
	}();
	return entries;
}

//! DuckDB rejects a subquery inside a lambda, and these macros use their arguments inside one. The variant passes the
//! arguments through invoke(), which evaluates them outside the lambda
string SubqueryVariantDefinition(const CreateMacroInfo &info, const char *name) {
	string result;
	for (auto &function : info.macros) {
		auto &scalar = function->Cast<ScalarMacroFunction>();
		auto body = scalar.expression->ToString();
		if (!NeedsSubqueryVariant(body)) {
			throw InternalException("spark dialect: macro %s needs no subquery variant", name);
		}
		string names;
		for (auto &parameter : scalar.parameters) {
			names += (names.empty() ? "" : ", ") + parameter->ToString();
		}
		result += string(result.empty() ? "" : ", ") + "(" + names + ") AS invoke(lambda " + names + ": " + body +
		          (names.empty() ? "" : ", ") + names + ")";
	}
	return result;
}

//! Creates the macros of the `spark` schema when they are looked up, as DuckDB creates its own
class SparkMacroGenerator : public DefaultGenerator {
public:
	SparkMacroGenerator(Catalog &catalog, SchemaCatalogEntry &schema, Identifier extension_name)
	    : DefaultGenerator(catalog), schema(schema), extension_name(std::move(extension_name)) {
	}

	unique_ptr<CatalogEntry> CreateDefaultEntry(CatalogTransaction transaction, const Identifier &entry_name) override {
		auto name = StringUtil::Lower(entry_name.GetIdentifierName());
		auto found = MacroEntries().find(name);
		if (found == MacroEntries().end()) {
			return nullptr;
		}
		auto &macro = *found->second.macro;
		unique_ptr<CreateMacroInfo> info;
		try {
			info = DefaultFunctionGenerator::CreateInternalMacroInfo({SPARK_SCHEMA, macro.name, macro.definition});
			if (found->second.subquery_variant) {
				auto definition = SubqueryVariantDefinition(*info, macro.name);
				info = DefaultFunctionGenerator::CreateInternalMacroInfo({SPARK_SCHEMA, name.c_str(), definition.c_str()});
			}
		} catch (std::exception &ex) {
			throw InternalException("spark dialect: failed to parse macro %s: %s", name, ex.what());
		}
		info->extension_name = extension_name;
		return MacroCatalogEntry::Create(catalog, schema, *info);
	}

	vector<Identifier> GetDefaultEntries() override {
		vector<Identifier> result;
		for (auto &entry : MacroEntries()) {
			result.emplace_back(entry.first);
		}
		return result;
	}

private:
	SchemaCatalogEntry &schema;
	Identifier extension_name;
};

} // namespace

void RegisterSparkMacros(ExtensionLoader &loader) {
	MacroEntries();
	for (auto &macro : SPARK_MACROS) {
		AddSparkOverride(macro.name);
	}
	auto &db = loader.GetDatabaseInstance();
	auto &catalog = Catalog::GetSystemCatalog(db);
	auto &schema = catalog.GetSchema(CatalogTransaction::GetSystemTransaction(db), Identifier(SPARK_SCHEMA));
	schema.Cast<DuckSchemaEntry>()
	    .GetCatalogSet(CatalogType::MACRO_ENTRY)
	    .SetDefaultGenerator(make_uniq<SparkMacroGenerator>(catalog, schema, loader.GetRegisteredExtensionName()));
}

} // namespace duckdb
