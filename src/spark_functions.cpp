//===----------------------------------------------------------------------===//
// Spark function library (C++ part).
//
// Most functions here are "dispatchers": they accept any argument types and, once the argument
// types are known, rewrite themselves (bind_expression) into DuckDB functions or into small
// kernels that implement Spark's semantics for those types.
//===----------------------------------------------------------------------===//

#include "duckdb/transaction/meta_transaction.hpp"
#include "spark_dialect.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/main/client_data.hpp"
#include "spark_jdk17_fold.hpp"
#include "spark_round.hpp"
#include "spark_type_coercion.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/function/window/value_functions.hpp"

#include "duckdb/common/types/value_map.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include <array>
#include "duckdb/common/vector_operations/binary_executor.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/list.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_dependent_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/table_binding.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <charconv>
#include <cmath>
#include <atomic>
#include <mutex>
#include <shared_mutex>
#include <algorithm>

#include "spark_function_names.hpp"
#include "utf8proc.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include <functional>

namespace duckdb {

LogicalType SparkCharType(idx_t length);

using spark::ClassifySparkType;
using spark::CoercionResult;
using spark::SparkDefaultCoercion;
using spark::SparkHasMapType;
using spark::SparkTypeClass;

//===----------------------------------------------------------------------===//
// Override registry
//===----------------------------------------------------------------------===//
//! Names are added while the extension loads and only read afterwards (once per function call the parser
//! transforms, on every connection's thread): FreezeSparkOverrides publishes a read-only copy, which readers use
//! without a lock. Every load registers the same names, so a later load (another database) leaves it as it is.
static std::mutex override_lock;
static unordered_set<string> &Overrides() {
	static unordered_set<string> overrides;
	return overrides;
}
static unordered_set<string> &FrozenOverrides() {
	static unordered_set<string> frozen;
	return frozen;
}
static std::atomic<bool> overrides_frozen {false};

bool IsSparkOverride(const string &lower_name) {
	if (overrides_frozen.load(std::memory_order_acquire)) {
		return FrozenOverrides().count(lower_name) > 0;
	}
	std::lock_guard<std::mutex> guard(override_lock);
	return Overrides().count(lower_name) > 0;
}

void AddSparkOverride(const string &lower_name) {
	std::lock_guard<std::mutex> guard(override_lock);
	Overrides().insert(lower_name);
}

static unordered_set<string> &SubqueryMacros() {
	static unordered_set<string> names;
	return names;
}

void AddSubqueryMacro(const string &lower_name) {
	std::lock_guard<std::mutex> guard(override_lock);
	SubqueryMacros().insert(lower_name);
}

bool IsSubqueryMacro(const string &lower_name) {
	std::lock_guard<std::mutex> guard(override_lock);
	return SubqueryMacros().count(lower_name) > 0;
}

void FreezeSparkOverrides() {
	std::lock_guard<std::mutex> guard(override_lock);
	if (!overrides_frozen.load(std::memory_order_relaxed)) {
		FrozenOverrides() = Overrides();
		overrides_frozen.store(true, std::memory_order_release);
	}
}

bool IsSparkFunction(const string &lower_name) {
	static const unordered_set<string> names = [] {
		unordered_set<string> result;
		for (auto name : SPARK_FUNCTION_NAMES) {
			result.insert(name);
		}
		return result;
	}();
	return names.count(lower_name) > 0;
}

bool SparkIsAggregateName(const string &name);
bool SparkNameTextOf(const ParsedExpression &expr, string &out);

namespace {

using ExprP = unique_ptr<Expression>;

//===----------------------------------------------------------------------===//
// Type helpers
//===----------------------------------------------------------------------===//
//! The alias type of a TIMESTAMP_NTZ column (spark_extras.cpp): DuckDB's TIMESTAMP that remembers it is a NTZ
bool IsNtzType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIMESTAMP && type.GetAlias() == "spark_timestamp_ntz";
}

//! The TIMESTAMP_NTZ type (the alias type registered in spark_extras.cpp)
LogicalType NtzType() {
	return LogicalType(LogicalTypeId::TIMESTAMP,
	                   make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO, "spark_timestamp_ntz"));
}

//! A TIMESTAMP_NTZ column's wall clock as a plain TIMESTAMP. The registered implicit cast moves a DST gap time forward as
//! Spark's TIMESTAMP_NTZ -> TIMESTAMP cast does; a function that reads the NTZ value itself (hour, unix_timestamp, a cast
//! to string, ...) must not.
unique_ptr<Expression> RawNtzWall(unique_ptr<Expression> e) {
	return BoundCastExpression::Create(std::move(e), LogicalType::TIMESTAMP, BoundCastInfo(DefaultCasts::ReinterpretCast));
}

LogicalType Normalize(const LogicalType &type) {
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		return IntegerLiteral::GetType(type);
	}
	if (IsNtzType(type)) {
		return LogicalType::TIMESTAMP;
	}
	if (type.id() == LogicalTypeId::INTERVAL && type.HasAlias()) {
		return LogicalType::INTERVAL;
	}
	return type;
}

//! `e` (an INTERVAL) as Spark's interval type of the range start..end (0 YEAR .. 5 SECOND)
unique_ptr<Expression> AsIntervalRange(unique_ptr<Expression> e, int start, int end) {
	if (e->GetReturnType().id() != LogicalTypeId::INTERVAL) {
		return e;
	}
	auto type = SparkIntervalType(start, end);
	if (e->GetReturnType() == type) {
		return e;
	}
	return BoundCastExpression::Create(std::move(e), type, BoundCastInfo(DefaultCasts::ReinterpretCast));
}

//! The result type of an interval operation whose operand has the range `type`: the same range (negation, abs, sum),
//! or with `widest` the whole range of its family (multiplication, division, avg)
unique_ptr<Expression> KeepIntervalRange(unique_ptr<Expression> e, const LogicalType &type, bool widest) {
	if (IsCalendarInterval(type)) {
		return BoundCastExpression::Create(std::move(e), type, BoundCastInfo(DefaultCasts::ReinterpretCast));
	}
	int start, end;
	if (!SparkIntervalRange(type, start, end)) {
		return e;
	}
	if (widest) {
		start = start < 2 ? 0 : 2;
		end = start < 2 ? 1 : 5;
	}
	return AsIntervalRange(std::move(e), start, end);
}

bool IsIntegral(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return true;
	default:
		return false;
	}
}

bool IsLargeIntegral(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UTINYINT:
		return true;
	default:
		return false;
	}
}

bool IsFloating(const LogicalType &type) {
	return type.id() == LogicalTypeId::FLOAT || type.id() == LogicalTypeId::DOUBLE;
}

bool IsDecimal(const LogicalType &type) {
	return type.id() == LogicalTypeId::DECIMAL;
}

bool IsNumeric(const LogicalType &type) {
	return IsIntegral(type) || IsLargeIntegral(type) || IsFloating(type) || IsDecimal(type);
}

bool IsString(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR;
}

bool IsNull(const LogicalType &type) {
	return type.id() == LogicalTypeId::SQLNULL;
}

idx_t IntegralRank(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		return 1;
	case LogicalTypeId::SMALLINT:
		return 2;
	case LogicalTypeId::INTEGER:
		return 3;
	default:
		return 4;
	}
}

LogicalType AsDecimalType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		return LogicalType::DECIMAL(3, 0);
	case LogicalTypeId::SMALLINT:
		return LogicalType::DECIMAL(5, 0);
	case LogicalTypeId::INTEGER:
		return LogicalType::DECIMAL(10, 0);
	case LogicalTypeId::BIGINT:
		return LogicalType::DECIMAL(20, 0);
	case LogicalTypeId::DECIMAL:
		return type;
	default:
		return LogicalType::DECIMAL(38, 0);
	}
}

LogicalType WiderIntegral(const LogicalType &a, const LogicalType &b) {
	return IntegralRank(a) >= IntegralRank(b) ? a : b;
}

string SparkTypeName(const LogicalType &type_p) {
	if (IsNtzType(type_p)) {
		return "timestamp_ntz";
	}
	int interval_start, interval_end;
	if (SparkIntervalRange(type_p, interval_start, interval_end)) {
		return SparkIntervalTypeName(interval_start, interval_end);
	}
	auto type = Normalize(type_p);
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "boolean";
	case LogicalTypeId::TINYINT:
		return "tinyint";
	case LogicalTypeId::SMALLINT:
		return "smallint";
	case LogicalTypeId::INTEGER:
		return "int";
	case LogicalTypeId::BIGINT:
		return "bigint";
	case LogicalTypeId::HUGEINT:
		// DuckDB sums integers into HUGEINT where Spark uses BIGINT
		return "bigint";
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
		return "decimal(38,0)";
	case LogicalTypeId::FLOAT:
		return "float";
	case LogicalTypeId::DOUBLE:
		return "double";
	case LogicalTypeId::DECIMAL:
		return "decimal(" + to_string(DecimalType::GetWidth(type)) + "," + to_string(DecimalType::GetScale(type)) +
		       ")";
	case LogicalTypeId::VARCHAR:
		return "string";
	case LogicalTypeId::BLOB:
		return "binary";
	case LogicalTypeId::DATE:
		return "date";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_NS:
		return "timestamp";
	case LogicalTypeId::INTERVAL:
		return "interval";
	case LogicalTypeId::SQLNULL:
		return "void";
	case LogicalTypeId::LIST:
		return "array<" + SparkTypeName(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::ARRAY:
		return "array<" + SparkTypeName(ArrayType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		return "map<" + SparkTypeName(MapType::KeyType(type)) + "," + SparkTypeName(MapType::ValueType(type)) + ">";
	case LogicalTypeId::STRUCT: {
		string result = "struct<";
		auto &children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			if (i > 0) {
				result += ",";
			}
			result += SparkVisibleName(children[i].first.GetIdentifierName()) + ":" + SparkTypeName(children[i].second);
		}
		return result + ">";
	}
	default:
		if (StructType::IsStruct(type.id())) {
			// an unnamed struct (TUPLE): Spark's default field names
			string result = "struct<";
			for (idx_t i = 0; i < StructType::GetChildCount(type); i++) {
				result += (i > 0 ? ",col" : "col") + to_string(i + 1) + ":" + SparkTypeName(StructType::GetChildType(type, i));
			}
			return result + ">";
		}
		return StringUtil::Lower(type.ToString());
	}
}

//! Spark's DataType.sql for a type, the spelling a generated column name shows (`CAST(x AS DECIMAL(10,0))`,
//! `ARRAY<INT>`, `MAP<STRING, INT>`, `STRUCT<a: INT>`): upper case, a field name quoted when it is not a plain word
string SparkTypeSQLImpl(const LogicalType &type_p) {
	if (type_p.IsUnbound()) {
		// a type the default binder does not know: the extension's alias types inside a parsed nested type
		auto &expr = UnboundType::GetTypeExpression(type_p);
		auto name = expr->GetExpressionType() == ExpressionType::TYPE
		                ? StringUtil::Lower(expr->Cast<TypeExpression>().GetTypeName().GetIdentifierName())
		                : string();
		if (name == "spark_timestamp_ntz") {
			return "TIMESTAMP_NTZ";
		}
		if (StringUtil::StartsWith(name, "spark_interval_")) {
			return "INTERVAL " + StringUtil::Upper(StringUtil::Replace(name.substr(15), "_", " "));
		}
		return StringUtil::Upper(name.empty() ? type_p.ToString() : name);
	}
	if (IsNtzType(type_p)) {
		return "TIMESTAMP_NTZ";
	}
	int interval_start, interval_end;
	if (SparkIntervalRange(type_p, interval_start, interval_end)) {
		return StringUtil::Upper(SparkIntervalTypeName(interval_start, interval_end));
	}
	auto type = Normalize(type_p);
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return "ARRAY<" + SparkTypeSQLImpl(ListType::GetChildType(type)) + ">";
	case LogicalTypeId::ARRAY:
		return "ARRAY<" + SparkTypeSQLImpl(ArrayType::GetChildType(type)) + ">";
	case LogicalTypeId::MAP:
		return "MAP<" + SparkTypeSQLImpl(MapType::KeyType(type)) + ", " + SparkTypeSQLImpl(MapType::ValueType(type)) + ">";
	case LogicalTypeId::STRUCT: {
		string result = "STRUCT<";
		for (idx_t i = 0; i < StructType::GetChildCount(type); i++) {
			string name = StructType::IsUnnamed(type) ? "col" + to_string(i + 1)
			                                          : StructType::GetChildName(type, i).GetIdentifierName();
			// QuotingUtils.quoteIfNeeded
			bool plain = !name.empty();
			bool digits = true;
			for (auto c : name) {
				plain = plain && (StringUtil::CharacterIsAlphaNumeric(c) || c == '_');
				digits = digits && StringUtil::CharacterIsDigit(c);
			}
			if (!plain || digits) {
				name = "`" + StringUtil::Replace(name, "`", "``") + "`";
			}
			result += (i > 0 ? ", " : "") + name + ": " + SparkTypeSQLImpl(StructType::GetChildType(type, i));
		}
		return result + ">";
	}
	default:
		return StringUtil::Upper(SparkTypeName(type));
	}
}

//===----------------------------------------------------------------------===//
// Bound-expression builders
//===----------------------------------------------------------------------===//
struct Builder;
unique_ptr<Expression> NtzAsTimestamp(Builder &b, unique_ptr<Expression> e);

//! `type` with an explicit binary collation on every VARCHAR (also inside lists, maps and structs) that has none
LogicalType BinaryCollated(const LogicalType &type) {
	if (type.HasAlias()) {
		return type;
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return StringType::GetCollation(type).empty() ? LogicalType::VARCHAR_COLLATION("binary") : type;
	case LogicalTypeId::LIST:
		return LogicalType::LIST(BinaryCollated(ListType::GetChildType(type)));
	case LogicalTypeId::MAP:
		return LogicalType::MAP(BinaryCollated(MapType::KeyType(type)), BinaryCollated(MapType::ValueType(type)));
	case LogicalTypeId::STRUCT: {
		child_list_t<LogicalType> children;
		for (auto &child : StructType::GetChildTypes(type)) {
			children.emplace_back(child.first, BinaryCollated(child.second));
		}
		return LogicalType::STRUCT(std::move(children));
	}
	default:
		return type;
	}
}

struct Builder {
	explicit Builder(ClientContext &context_p) : context(context_p) {
	}
	ClientContext &context;

	//! A DuckDB function. Spark compares strings by their bytes: since v2.0.1 DuckDB applies its default_collation
	//! to the arguments of the functions that push collations (LIKE, contains, starts_with, instr, list_contains,
	//! ...) unless they carry a collation of their own, so their arguments carry the binary one (which DuckDB skips).
	//! None of them returns a string, so the collation does not reach a result.
	ExprP Call(const string &name, vector<ExprP> args, bool is_operator = false) {
		static const unordered_set<string> collating = {
		    "~~",          "!~~",          "~~*",          "!~~*",          "like_escape", "not_like_escape",
		    "ilike_escape", "not_ilike_escape", "glob",       "contains",      "starts_with", "prefix",
		    "instr",       "strpos",       "position",     "hash",          "list_contains", "list_has",
		    "array_contains", "array_has", "list_position", "list_indexof", "array_position", "array_indexof",
		    "list_has_any", "array_has_any", "list_has_all", "array_has_all", "&&",          "@>",
		    "<@"};
		for (auto &arg : args) {
			if (!collating.count(name)) {
				break;
			}
			// (LogicalType equality ignores the collation, so the type is replaced unconditionally)
			auto &type = arg->GetReturnType();
			if (type.id() == LogicalTypeId::VARCHAR || type.IsNested()) {
				arg->SetReturnType(BinaryCollated(type));
			}
		}
		FunctionBinder binder(context);
		return binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier(name), std::move(args), is_operator);
	}
	ExprP Call(const string &name, ExprP a) {
		vector<ExprP> args;
		args.push_back(std::move(a));
		return Call(name, std::move(args));
	}
	ExprP Call(const string &name, ExprP a, ExprP b, bool is_operator = false) {
		vector<ExprP> args;
		args.push_back(std::move(a));
		args.push_back(std::move(b));
		return Call(name, std::move(args), is_operator);
	}
	ExprP Spark(const string &name, vector<ExprP> args) {
		FunctionBinder binder(context);
		return binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier(name), std::move(args));
	}
	ExprP Spark(const string &name, ExprP a) {
		vector<ExprP> args;
		args.push_back(std::move(a));
		return Spark(name, std::move(args));
	}
	ExprP Spark(const string &name, ExprP a, ExprP b) {
		vector<ExprP> args;
		args.push_back(std::move(a));
		args.push_back(std::move(b));
		return Spark(name, std::move(args));
	}
	ExprP Op(const string &op, ExprP a, ExprP b) {
		return Call(op, std::move(a), std::move(b), true);
	}
	ExprP Kernel(const ScalarFunction &function, vector<ExprP> args) {
		return BindSparkKernel(context, function, std::move(args));
	}
	ExprP Kernel(const ScalarFunction &function, ExprP a) {
		vector<ExprP> args;
		args.push_back(std::move(a));
		return Kernel(function, std::move(args));
	}
	ExprP Kernel(const ScalarFunction &function, ExprP a, ExprP b) {
		vector<ExprP> args;
		args.push_back(std::move(a));
		args.push_back(std::move(b));
		return Kernel(function, std::move(args));
	}
	ExprP Cast(ExprP e, const LogicalType &type, bool try_cast = false) {
		if (type.id() == LogicalTypeId::TIMESTAMP && !type.HasAlias() && IsNtzType(e->GetReturnType())) {
			return RawNtzWall(std::move(e));
		}
		return BoundCastExpression::AddCastToType(context, std::move(e), type, try_cast);
	}
	//! The cast of a binary operator's operand: a TIMESTAMP_NTZ column next to a TIMESTAMP moves a DST gap time forward
	ExprP OperandCast(ExprP e, const LogicalType &type) {
		return BoundCastExpression::AddCastToType(context, std::move(e), type);
	}
	ExprP Constant(Value v) {
		return make_uniq<BoundConstantExpression>(std::move(v));
	}
	ExprP NullOf(const LogicalType &type) {
		return Constant(Value(type));
	}
	ExprP Case(ExprP when, ExprP then, ExprP otherwise) {
		auto type = then->GetReturnType();
		otherwise = Cast(std::move(otherwise), type);
		return make_uniq<BoundCaseExpression>(std::move(when), std::move(then), std::move(otherwise));
	}
	ExprP IsNotNull(ExprP e) {
		auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
		result->GetChildrenMutable().push_back(std::move(e));
		return std::move(result);
	}
	ExprP IsNull(ExprP e) {
		auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
		result->GetChildrenMutable().push_back(std::move(e));
		return std::move(result);
	}
	ExprP Or(ExprP a, ExprP b) {
		return make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(a), std::move(b));
	}
	ExprP Compare(ExpressionType type, ExprP a, ExprP b) {
		auto max_type = LogicalType::MaxLogicalType(context, a->GetReturnType(), b->GetReturnType());
		if (max_type.id() == LogicalTypeId::TIMESTAMP && !max_type.HasAlias()) {
			// a TIMESTAMP_NTZ next to a TIMESTAMP: Spark's NTZ -> TIMESTAMP cast (a DST gap time moves forward)
			if (IsNtzType(a->GetReturnType())) {
				a = NtzAsTimestamp(*this, std::move(a));
			}
			if (IsNtzType(b->GetReturnType())) {
				b = NtzAsTimestamp(*this, std::move(b));
			}
		}
		return BoundComparisonExpression::Create(type, OperandCast(std::move(a), max_type),
		                                         OperandCast(std::move(b), max_type));
	}
	ExprP Coalesce(vector<ExprP> args) {
		auto type = args[0]->GetReturnType();
		auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, type);
		for (auto &arg : args) {
			result->GetChildrenMutable().push_back(Cast(std::move(arg), type));
		}
		return std::move(result);
	}
};

LogicalType ArgType(FunctionBindExpressionInput &input, idx_t i) {
	return Normalize(input.children[i]->GetReturnType());
}

ExprP Arg(FunctionBindExpressionInput &input, idx_t i) {
	auto &child = input.children[i];
	auto type = child->GetReturnType();
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		return BoundCastExpression::AddCastToType(input.context, std::move(child), IntegerLiteral::GetType(type));
	}
	return std::move(child);
}

void NotExecutable(DataChunk &, ExpressionState &, Vector &) {
	throw InternalException("spark dispatch function was not rewritten at bind time");
}

//===----------------------------------------------------------------------===//
// Kernels created at bind time
//===----------------------------------------------------------------------===//
// The dispatchers bind ad-hoc ScalarFunctions (a kernel for the argument types at hand) that are not in the
// catalog. Some optimizers (grouping sets with DISTINCT aggregates, CTE inlining) copy a plan by serializing it,
// and deserializing a function looks it up in the catalog by name. So every kernel is bound as
// system.spark.spark_kernel, which is in the catalog, with a key in its bind data; deserialization restores
// the kernel from a process-wide registry of the kernels bound so far.
struct SparkKernelData : public FunctionData {
	explicit SparkKernelData(string key_p) : key(std::move(key_p)) {
	}
	string key;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<SparkKernelData>(key);
	}
	bool Equals(const FunctionData &other) const override {
		return key == other.Cast<SparkKernelData>().key;
	}
};

struct SparkKernelEntry {
	scalar_function_t function;
	FunctionNullHandling null_handling;
	FunctionErrors errors;
};

std::mutex &SparkKernelLock() {
	static std::mutex lock;
	return lock;
}

unordered_map<string, SparkKernelEntry> &SparkKernels() {
	static unordered_map<string, SparkKernelEntry> kernels;
	return kernels;
}

void SerializeSparkKernel(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                          const BoundScalarFunction &) {
	serializer.WriteProperty(100, "kernel", bind_data->Cast<SparkKernelData>().key);
}

unique_ptr<FunctionData> DeserializeSparkKernel(Deserializer &deserializer, BoundScalarFunction &function) {
	auto key = deserializer.ReadProperty<string>(100, "kernel");
	SparkKernelEntry entry;
	{
		std::lock_guard<std::mutex> guard(SparkKernelLock());
		auto it = SparkKernels().find(key);
		if (it == SparkKernels().end()) {
			throw SerializationException("Spark dialect kernel %s is not available in this process", key);
		}
		entry = it->second;
	}
	function.SetFunctionCallback(entry.function);
	function.SetNullHandling(entry.null_handling);
	function.SetErrorMode(entry.errors);
	return make_uniq<SparkKernelData>(key);
}

ScalarFunction SparkKernelCatalogEntry() {
	ScalarFunction fun(Identifier("spark_kernel"), {}, LogicalType::ANY, NotExecutable, nullptr, nullptr, nullptr,
	                   LogicalType::ANY);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetSerializeCallback(SerializeSparkKernel);
	fun.SetDeserializeCallback(DeserializeSparkKernel);
	return fun;
}

//! the number of kernels in the registry (a test checks that it does not grow with the statements run)
void KernelRegistrySize(DataChunk &args, ExpressionState &, Vector &result) {
	std::lock_guard<std::mutex> guard(SparkKernelLock());
	result.SetValue(0, Value::BIGINT(int64_t(SparkKernels().size())));
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
}

unique_ptr<Expression> BindSparkKernelImpl(ClientContext &context, ScalarFunction function,
                                           vector<unique_ptr<Expression>> args) {
	using raw_fn_t = void (*)(DataChunk &, ExpressionState &, Vector &);
	auto callback = function.GetFunctionCallback();
	auto raw = callback.target<raw_fn_t>();
	string key = function.GetName() + "(";
	for (auto &param : function.GetSignature().GetParameters()) {
		key += param.GetType().ToString() + ",";
	}
	// A capturing lambda has no identity of its own: DuckDB compares kernels by this key (equal keys are merged as
	// common subexpressions) and the registry keeps one entry per key, so the name of such a kernel must carry its
	// whole configuration, marked with "@@".
	string identity;
	if (raw) {
		identity = to_string(reinterpret_cast<uintptr_t>(*raw));
	} else if (function.GetName().GetIdentifierName().find("@@") != string::npos) {
		identity = "named";
	} else {
		throw InternalException("spark kernel %s is bound from a lambda without a configuration in its name",
		                        function.GetName().GetIdentifierName());
	}
	key += ")->" + function.GetReturnType().ToString() + "@" + identity;
	{
		std::lock_guard<std::mutex> guard(SparkKernelLock());
		SparkKernels()[key] = SparkKernelEntry {callback, function.GetNullHandling(), function.GetErrorMode()};
	}
	function.SetQualifiedName(
	    QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("spark_kernel")));
	function.SetSerializeCallback(SerializeSparkKernel);
	function.SetDeserializeCallback(DeserializeSparkKernel);
	for (auto &arg : args) {
		if (IsNtzType(arg->GetReturnType()) && arg->GetExpressionClass() != ExpressionClass::BOUND_SUBQUERY) {
			arg = RawNtzWall(std::move(arg));
		}
	}
	FunctionBinder binder(context);
	auto expr = binder.BindScalarFunction(function, std::move(args));
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		expr->Cast<BoundFunctionExpression>().BindInfoMutable() = make_uniq<SparkKernelData>(key);
	}
	return expr;
}

//! The bind of every dispatcher, by name (ClassifiedBind looks it up)
unordered_map<string, function_bind_expression_t> &DispatcherBinds() {
	static unordered_map<string, function_bind_expression_t> binds;
	return binds;
}

bool ContainsSubquery(const Expression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(expression, [&](const Expression &child) {
		found = found || ContainsSubquery(child);
	});
	return found;
}

//! An IN / EXISTS subquery reached through NOT / AND / OR only: the dialect's mark rewrite (RewriteMarks) reads such a
//! predicate directly under a comparison, so it is not hidden behind invoke()
bool IsBarePredicateSubquery(const Expression &expression) {
	if (!ContainsSubquery(expression)) {
		return true;
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
		return expression.Cast<BoundSubqueryExpression>().GetSubqueryType() != SubqueryType::SCALAR;
	}
	auto type = expression.GetExpressionType();
	if (type != ExpressionType::OPERATOR_NOT && type != ExpressionType::CONJUNCTION_AND &&
	    type != ExpressionType::CONJUNCTION_OR) {
		return false;
	}
	bool bare = true;
	ExpressionIterator::EnumerateChildren(expression, [&](const Expression &child) {
		bare = bare && IsBarePredicateSubquery(child);
	});
	return bare;
}

//! Is `e` one_row_value(<NULL constant>)?
bool IsOneRowNull(const Expression &e) {
	if (e.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &func = e.Cast<BoundFunctionExpression>();
	if (func.Function().GetName().GetIdentifierName() != "one_row_value" || func.GetChildren().size() != 1 ||
	    !func.GetChildren()[0]->IsFoldable()) {
		return false;
	}
	auto &child = *func.GetChildren()[0];
	if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return child.Cast<BoundConstantExpression>().GetValue().IsNull();
	}
	return false;
}

//! A NULL literal, a cast of one, or an inlined one-row subquery of one (one_row_value)
bool IsNullLiteralArgument(const Expression &e) {
	if (e.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return e.Cast<BoundConstantExpression>().GetValue().IsNull();
	}
	if (BoundCastExpression::IsCast(e)) {
		return IsNullLiteralArgument(BoundCastExpression::Child(e.Cast<BoundFunctionExpression>()));
	}
	return IsOneRowNull(e);
}

//! Spark's NullPropagation (optimizer/expressions.scala): a NullIntolerant expression with a NULL literal child is
//! NULL, so its other children are never evaluated, and a scalar subquery among them never runs (no
//! SCALAR_SUBQUERY_TOO_MANY_ROWS, no error of its own). Such a subquery argument is replaced by a NULL of its type
//! before DuckDB plans it; the call is bound with the same argument types (and keeps its analysis errors).
void NullPropagation(FunctionBindExpressionInput &input) {
	static const unordered_set<string> NULL_INTOLERANT = {
	    "add",    "subtract", "multiply", "divide", "div",    "remainder",  "mod",       "negative",  "positive",
	    "cmp_eq", "cmp_ne",   "cmp_lt",   "cmp_gt", "cmp_le", "cmp_ge",     "op_bit_and", "op_bit_or", "op_bit_xor",
	    "op_bit_not", "abs"};
	if (!NULL_INTOLERANT.count(input.bound_function.GetName().GetIdentifierName())) {
		return;
	}
	bool has_subquery = false;
	for (auto &child : input.children) {
		has_subquery = has_subquery || ContainsSubquery(*child);
	}
	if (!has_subquery) {
		return;
	}
	bool has_null = false;
	for (auto &child : input.children) {
		if (IsNullLiteralArgument(*child)) {
			has_null = true;
			break;
		}
		// a constant expression that folds to NULL (CAST(NULL AS INT) and the like: ConstantFolding runs first), also
		// as an inlined one-row subquery (one_row_value)
		const Expression *constant = child.get();
		if (constant->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &func = constant->Cast<BoundFunctionExpression>();
			if (func.Function().GetName().GetIdentifierName() == "one_row_value" && func.GetChildren().size() == 1) {
				constant = func.GetChildren()[0].get();
			}
		}
		Value value;
		if (constant->IsFoldable() && !ContainsSubquery(*constant) &&
		    ExpressionExecutor::TryEvaluateScalar(input.context, *constant, value) && value.IsNull()) {
			has_null = true;
			break;
		}
	}
	if (!has_null) {
		return;
	}
	// a subquery that reads a column two or more levels up has already registered that correlation with the
	// enclosing binder (bind_subquery_expression.cpp): dropping it would leave a needless dependent join
	std::function<bool(const Expression &)> deep_correlation = [&](const Expression &e) {
		if (e.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
			for (auto &column : e.Cast<BoundSubqueryExpression>().GetBinder()->correlated_columns) {
				if (column.depth > 1) {
					return true;
				}
			}
		}
		bool found = false;
		ExpressionIterator::EnumerateChildren(e, [&](const Expression &child) { found = found || deep_correlation(child); });
		return found;
	};
	for (auto &child : input.children) {
		if (ContainsSubquery(*child) && deep_correlation(*child)) {
			return;
		}
	}
	for (auto &child : input.children) {
		if (ContainsSubquery(*child)) {
			auto type = child->GetReturnType();
			auto alias = child->GetAlias();
			child = make_uniq<BoundConstantExpression>(Value(type));
			child->SetAlias(alias);
		}
	}
}

//! A bound subquery cannot be copied, and a dispatcher that uses an argument twice (the value and the text of its
//! error) copies it. When an argument contains a subquery, the dispatcher is bound against references to its
//! arguments and the result is wrapped in invoke(lambda, arguments...), which evaluates every argument once; constants
//! stay in place, as dispatchers read them (formats, zones).
ExprP BindSharingSubqueriesImpl(FunctionBindExpressionInput &input, const function_bind_expression_t &bind) {
	bool subquery = false;
	// these use each argument once (no copy for an error text), and a wrapper would hide the instant they read from a
	// value remembering it (or the one they remember)
	auto &name = input.bound_function.GetName().GetIdentifierName();
	NullPropagation(input);
	if (name == "element_at" || name == "try_element_at" ||
	    (name == "subtract" && input.children.size() == 2 &&
	     (ArgType(input, 0).id() == LogicalTypeId::DATE ||
	      (!input.bind_data && input.children[0]->GetReturnType() == LogicalType::TIMESTAMP)) &&
	     IsString(ArgType(input, 1)) && SparkAnsiEnabled(input.context) && !ContainsSubquery(*input.children[1]))) {
		// These binders share the left argument without eagerly sharing the right expression.
		return bind(input);
	}
	// All children have been analyzed. A literal of the result type cannot
	// become NULL through coercion; don't turn its unused scalar alternative
	// into an eager invoke() argument.
	if ((name == "coalesce_value" || name == "ifnull_value") && input.children.size() == 2 &&
	    input.children[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	    !input.children[0]->Cast<BoundConstantExpression>().GetValue().IsNull() &&
	    input.children[1]->GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY &&
	    ArgType(input, 0) == ArgType(input, 1)) {
		auto &subquery = input.children[1]->Cast<BoundSubqueryExpression>();
		if (subquery.GetSubqueryType() == SubqueryType::SCALAR && !subquery.IsCorrelated()) {
			return Arg(input, 0);
		}
	}
	bool single_use = name == "instant_wall" || name == "session_wall_instant" || name == "unix_wall_to_instant" ||
	                  name == "map_contains_key_value" || name == "by_filter" || name == "collect_set_input";
	for (auto &child : input.children) {
		subquery = subquery || (!single_use && ContainsSubquery(*child) && !IsBarePredicateSubquery(*child));
	}
	if (!subquery) {
		return bind(input);
	}
	vector<idx_t> shared;
	for (idx_t i = 0; i < input.children.size(); i++) {
		if (!input.children[i]->IsFoldable()) {
			shared.push_back(i);
		}
	}
	vector<ExprP> sources;
	vector<Identifier> names;
	for (idx_t k = 0; k < shared.size(); k++) {
		auto &child = input.children[shared[k]];
		auto type = child->GetReturnType();
		if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
			child = BoundCastExpression::AddCastToType(input.context, std::move(child), IntegerLiteral::GetType(type));
			type = child->GetReturnType();
		}
		auto name = Identifier("a" + to_string(k));
		// the lambda's parameters are numbered in reverse order
		auto reference = make_uniq<BoundReferenceExpression>(name, type, idx_t(shared.size() - 1 - k));
		reference->SetAlias(child->GetAlias());
		sources.push_back(std::move(child));
		child = std::move(reference);
		names.push_back(name);
	}
	auto body = bind(input);
	if (!body) {
		throw InternalException("spark dispatcher %s with a subquery argument was not rewritten",
		                        input.bound_function.GetName().GetIdentifierName());
	}
	// a dispatcher that hands an argument back unchanged (as_timestamp of a TIMESTAMP) is that argument itself: no invoke
	// to hide a value the callers recognize in it (the instant remembered by timestamp_seconds)
	if (body->GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto index = body->Cast<BoundReferenceExpression>().Index();
		for (idx_t k = 0; k < shared.size(); k++) {
			if (index == idx_t(shared.size() - 1 - k)) {
				return std::move(sources[k]);
			}
		}
	}
	std::reverse(names.begin(), names.end());
	auto lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body),
	                                               idx_t(shared.size()));
	lambda->SetParameterNames(names);
	vector<ExprP> arguments;
	arguments.push_back(std::move(lambda));
	for (auto &source : sources) {
		arguments.push_back(std::move(source));
	}
	FunctionBinder binder(input.context);
	return binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier("invoke"), std::move(arguments));
}

//! A dispatcher's bind, with DuckDB's unclassified type errors raised inside it (no function for these argument
//! types, no common type, no cast between the types) reported as Spark's analysis error class DATATYPE_MISMATCH.
//! Errors that already carry a class, and value errors (a string that does not convert), are unchanged.
ExprP ClassifiedBind(FunctionBindExpressionInput &input) {
	auto &binds = DispatcherBinds();
	auto entry = binds.find(input.bound_function.GetName().GetIdentifierName());
	if (entry == binds.end()) {
		throw InternalException("spark dispatcher without a bind: %s", input.bound_function.GetName().GetIdentifierName());
	}
	try {
		return BindSharingSubqueriesImpl(input, entry->second);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		auto &message = error.RawMessage();
		bool type_error = StringUtil::Contains(message, "No function matches") ||
		                  StringUtil::Contains(message, "Cannot combine types") ||
		                  StringUtil::Contains(message, "Could not choose a best candidate") ||
		                  StringUtil::Contains(message, "Unimplemented type for cast");
		bool known_type = error.Type() == ExceptionType::BINDER || error.Type() == ExceptionType::NOT_IMPLEMENTED ||
		                  error.Type() == ExceptionType::CONVERSION;
		if (type_error && known_type && !StringUtil::StartsWith(message, "[")) {
			throw BinderException("[DATATYPE_MISMATCH] %s", message);
		}
		throw;
	}
}

//! spark_strict: DuckDB's own type errors raised while a statement is bound (in a macro of the dialect: list_*,
//! bitwise operators, named_struct, stack, explode, ...) are Spark's analysis error class DATATYPE_MISMATCH. A
//! ClientContextState sees the planning error and has the statement bound again as a SELECT whose bind raises the
//! classified error. Errors that carry a class, and errors that are not type errors, are unchanged.
bool IsUnclassifiedTypeError(const ErrorData &error) {
	if (error.Type() != ExceptionType::BINDER) {
		return false;
	}
	auto &message = error.RawMessage();
	if (StringUtil::StartsWith(message, "[")) {
		return false;
	}
	static const char *const patterns[] = {
	    "No function matches",          "Cannot deduce template type",         "Invalid LIST argument",
	    "Bitwise",                      "Parameter type needs to be",          "has a template parameter type",
	    "STRUCT to STRUCT cast",        "Cannot compare values of type",       "explode: input must be",
	    "Could not choose a best candidate", "Cannot concatenate lists",       "No common super type",
	    "Cannot combine types",         "Unimplemented type for cast",         "Cannot mix",
	    "QUANTILE can only take",       "field names must be string literals", "the number of rows must be a constant"};
	for (auto pattern : patterns) {
		if (StringUtil::Contains(message, pattern)) {
			return true;
		}
	}
	return false;
}

bool InStrictDialect(ClientContext &context);

//! Every VALUES list of a query (also in subqueries, CTEs and joins)
void CollectValuesLists(QueryNode &node, vector<reference<ExpressionListRef>> &lists) {
	std::function<void(unique_ptr<ParsedExpression> &)> on_expr;
	std::function<void(TableRef &)> on_ref = [&](TableRef &ref) {
		if (ref.type == TableReferenceType::EXPRESSION_LIST) {
			lists.push_back(ref.Cast<ExpressionListRef>());
		}
	};
	on_expr = [&](unique_ptr<ParsedExpression> &child) {
		if (child->GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = child->Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				CollectValuesLists(*subquery.SubqueryMutable()->node, lists);
			}
		}
		ParsedExpressionIterator::EnumerateChildren(*child, on_expr);
	};
	for (auto &entry : node.cte_map.map) {
		if (entry.second->query_node) {
			CollectValuesLists(*entry.second->query_node, lists);
		}
	}
	ParsedExpressionIterator::EnumerateQueryNodeChildren(node, on_expr, on_ref);
}

void InlineTableTypes(LogicalOperator &op, bool strict);

//! The first VALUES operator of a bound plan
optional_ptr<LogicalOperator> FindExpressionGet(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
		return &op;
	}
	for (auto &child : op.children) {
		auto found = FindExpressionGet(*child);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

unique_ptr<SelectStatement> SelectStarFrom(unique_ptr<TableRef> ref) {
	auto node = make_uniq<SelectNode>();
	node->select_list.push_back(make_uniq<StarExpression>());
	node->from_table = std::move(ref);
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(node);
	return statement;
}

//! spark_strict, on the error path of a statement that failed to bind: Spark resolves an inline table (VALUES) before
//! the expressions over it (ResolveInlineTables), so a VALUES list that Spark rejects is the error, whatever DuckDB
//! raised: a column without a common type in DuckDB ("Cannot combine types"), or one that only string promotion
//! combines (InlineTableTypes, the check the dialect runs on a bound statement). Each VALUES list of the statement is
//! bound alone. Returns Spark's message for the first such list, or "".
string InvalidInlineTableMessage(ClientContext &context, SQLStatement &statement, const string *error_message = nullptr) {
	auto &select = statement.Cast<SelectStatement>();
	if (!select.node) {
		return string();
	}
	vector<reference<ExpressionListRef>> lists;
	try {
		CollectValuesLists(*select.node, lists);
	} catch (std::exception &) {
		return string();
	}
	// DuckDB's alias count check of a VALUES item aliased with a column list (the alias sits on the item around it)
	static const string AVAILABLE = " columns available but ";
	if (error_message && StringUtil::StartsWith(*error_message, "table ") &&
	    StringUtil::Contains(*error_message, AVAILABLE) && StringUtil::EndsWith(*error_message, " columns specified")) {
		auto first = error_message->find('"');
		auto second = first == string::npos ? string::npos : error_message->find('"', first + 1);
		auto has = error_message->find(" has ");
		auto available = error_message->find(AVAILABLE);
		if (second != string::npos && has != string::npos && available != string::npos) {
			auto alias = error_message->substr(first + 1, second - first - 1);
			auto found = error_message->substr(has + 5, available - has - 5);
			auto expected = error_message->substr(available + AVAILABLE.size(),
			                                      error_message->size() - available - AVAILABLE.size() -
			                                          string(" columns specified").size());
			bool values_alias = false;
			std::function<void(TableRef &)> visit = [&](TableRef &ref) {
				if (StringUtil::CIEquals(ref.alias.GetIdentifierName(), alias)) {
					if (ref.type == TableReferenceType::EXPRESSION_LIST) {
						values_alias = true;
					} else if (ref.type == TableReferenceType::SUBQUERY) {
						auto &subquery = ref.Cast<SubqueryRef>();
						if (subquery.subquery && subquery.subquery->node &&
						    subquery.subquery->node->type == QueryNodeType::SELECT_NODE &&
						    subquery.subquery->node->Cast<SelectNode>().from_table &&
						    subquery.subquery->node->Cast<SelectNode>().from_table->type ==
						        TableReferenceType::EXPRESSION_LIST) {
							values_alias = true;
						}
					}
				}
				if (ref.type == TableReferenceType::JOIN) {
					visit(*ref.Cast<JoinRef>().left);
					visit(*ref.Cast<JoinRef>().right);
				}
			};
			if (select.node->type == QueryNodeType::SELECT_NODE && select.node->Cast<SelectNode>().from_table) {
				visit(*select.node->Cast<SelectNode>().from_table);
			}
			if (values_alias) {
				return "[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] Invalid inline table. Inline table expected " +
				       expected + " columns but found " + found + " columns in row 0.";
			}
		}
	}
	for (auto &entry : lists) {
		auto &list = entry.get();
		// ResolveInlineTables: a row of another width than the alias list's
		if (!list.column_name_alias.empty()) {
			for (idx_t row = 0; row < list.values.size(); row++) {
				if (list.values[row].size() != list.column_name_alias.size()) {
					return StringUtil::Format("[INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH] Invalid inline table. Inline "
					                          "table expected %llu columns but found %llu columns in row %llu.",
					                          list.column_name_alias.size(), list.values[row].size(), row);
				}
			}
		}
		// an aggregate (or window) in a cell cannot be evaluated in an inline table
		for (auto &row : list.values) {
			for (auto &cell : row) {
				bool aggregate = false;
				ParsedExpressionIterator::VisitExpressionClass(*cell, ExpressionClass::FUNCTION,
				                                               [&](const ParsedExpression &child) {
					                                               auto name = StringUtil::Lower(child.Cast<FunctionExpression>().FunctionName().GetIdentifierName());
					                                               aggregate = aggregate || SparkIsAggregateName(name) || (StringUtil::StartsWith(name, "spark_") && SparkIsAggregateName(name.substr(6)));
				                                               });
				if (aggregate || cell->GetExpressionClass() == ExpressionClass::WINDOW) {
					string text;
					if (!SparkNameTextOf(*cell, text)) {
						text = cell->ToString();
					}
					return "[INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE] Invalid inline table. "
					       "Cannot evaluate the expression \"" +
					       text + "\" in inline table definition.";
				}
			}
		}
		if (list.values.size() < 2) {
			continue;
		}
		try {
			auto probe = SelectStarFrom(list.Copy());
			auto binder = Binder::CreateBinder(context);
			auto bound = binder->Bind(probe->Cast<SQLStatement>());
			auto get = bound.plan ? FindExpressionGet(*bound.plan) : nullptr;
			if (get) {
				InlineTableTypes(*get, true);
			}
			continue;
		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (StringUtil::StartsWith(error.RawMessage(), "[INVALID_INLINE_TABLE.")) {
				return error.RawMessage();
			}
			if (!StringUtil::Contains(error.RawMessage(), "Cannot combine types")) {
				continue;
			}
		}
		// DuckDB has no common type for a column: find which
		for (idx_t column = 0; column < list.values[0].size(); column++) {
			auto probe = make_uniq<ExpressionListRef>();
			for (auto &row : list.values) {
				if (column >= row.size()) {
					return string();
				}
				vector<unique_ptr<ParsedExpression>> cells;
				cells.push_back(row[column]->Copy());
				probe->values.push_back(std::move(cells));
			}
			try {
				auto statement = SelectStarFrom(std::move(probe));
				auto binder = Binder::CreateBinder(context);
				binder->Bind(statement->Cast<SQLStatement>());
			} catch (std::exception &ex) {
				ErrorData error(ex);
				if (StringUtil::Contains(error.RawMessage(), "Cannot combine types")) {
					return StringUtil::Format("[INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE] Invalid inline "
					                          "table. Found incompatible types in the column %llu for inline table.",
					                          column + 1);
				}
			}
		}
	}
	return string();
}

//! Whether the SELECT that refers to column `name` (an unqualified reference in its own clauses) has no FROM clause:
//! Spark's UNRESOLVED_COLUMN is then WITHOUT_SUGGESTION (no column in scope). Searched depth first, CTE bodies and
//! subqueries included; false when no such SELECT is found.
bool ColumnReferenceWithoutFrom(QueryNode &node, const string &name, bool &found, idx_t depth = 0) {
	if (found || depth > 200) {
		return false;
	}
	for (auto &entry : node.cte_map.map) {
		if (entry.second && entry.second->query_node) {
			auto result = ColumnReferenceWithoutFrom(*entry.second->query_node, name, found, depth + 1);
			if (found) {
				return result;
			}
		}
	}
	vector<reference<QueryNode>> nested;
	std::function<void(ParsedExpression &)> visit = [&](ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = expr.Cast<ColumnRefExpression>();
			if (!column.IsQualified() && StringUtil::CIEquals(column.GetColumnName().GetIdentifierName(), name)) {
				found = true;
			}
			return;
		}
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node) {
				nested.push_back(*subquery.Subquery()->node);
			}
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, visit);
	};
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			auto result = ColumnReferenceWithoutFrom(*child, name, found, depth + 1);
			if (found) {
				return result;
			}
		}
		return false;
	}
	if (node.type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &select = node.Cast<SelectNode>();
	for (auto &item : select.select_list) {
		visit(*item);
	}
	for (auto *clause : {select.where_clause.get(), select.having.get(), select.qualify.get()}) {
		if (clause) {
			visit(*clause);
		}
	}
	for (auto &group : select.groups.group_expressions) {
		visit(*group);
	}
	if (found) {
		return !select.from_table || select.from_table->type == TableReferenceType::EMPTY_FROM;
	}
	if (select.from_table && select.from_table->type == TableReferenceType::SUBQUERY) {
		auto &subquery = select.from_table->Cast<SubqueryRef>();
		if (subquery.subquery && subquery.subquery->node) {
			nested.push_back(*subquery.subquery->node);
		}
	}
	for (auto &child : nested) {
		auto result = ColumnReferenceWithoutFrom(child.get(), name, found, depth + 1);
		if (found) {
			return result;
		}
	}
	return false;
}

//! Whether a query block of `node` groups by an integer literal (an ordinal)
bool GroupsByOrdinal(const QueryNode &node) {
	if (node.type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	for (auto &group : node.Cast<SelectNode>().groups.group_expressions) {
		if (group->GetExpressionClass() == ExpressionClass::CONSTANT &&
		    group->Cast<ConstantExpression>().GetLiteral().ToValue().type().IsIntegral()) {
			return true;
		}
	}
	return false;
}

//! The Spark error class (as a `[CLASS] ` prefix) of a DuckDB binder error that has none, from its message; empty
//! when there is no one counterpart. Spark's analyzer (CheckAnalysis and the resolution rules) raises these:
string SparkClassOfBinderMessage(const ErrorData &error, const SelectStatement &statement) {
	auto &message = error.RawMessage();
	if (error.Type() == ExceptionType::BINDER) {
		static const vector<pair<const char *, const char *>> CONTAINS = {
		    {"Ambiguous reference to column name", "[AMBIGUOUS_REFERENCE] "},
		    {"Ambiguous reference to table", "[AMBIGUOUS_REFERENCE] "},
		    {"WHERE clause cannot contain window functions", "[_LEGACY_ERROR_TEMP_1034] "},
		    {"Circular reference to CTE", "[TABLE_OR_VIEW_NOT_FOUND] "},
		    {"GROUP BY term out of range", "[GROUP_BY_POS_OUT_OF_RANGE] "},
		    {"ORDER term out of range", "[ORDER_BY_POS_OUT_OF_RANGE] "},
		    {"WHERE clause cannot contain aggregates", "[INVALID_WHERE_CONDITION] "},
		    {"Set operations can only apply to expressions with the same number of result columns",
		     "[NUM_COLUMNS_MISMATCH] "},
		    {"HAVING clause cannot contain window functions", "[_LEGACY_ERROR_TEMP_1034] "},
		    {"This scalar function does not support lambdas", "[INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION] "},
		    {"does not support FILTER clause", "[_LEGACY_ERROR_TEMP_1023] "},
		    {"Nested UNNEST calls are not supported", "[UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS] "}};
		for (auto &entry : CONTAINS) {
			// DuckDB's messages start with these (a match further in could be quoted user text); the FILTER one
			// follows the function's name
			if (StringUtil::StartsWith(message, entry.first) ||
			    (StringUtil::StartsWith(message, "Function ") && StringUtil::EndsWith(entry.first, "FILTER clause") &&
			     StringUtil::Contains(message, entry.first))) {
				return entry.second;
			}
		}
		if (StringUtil::Contains(message, "GROUP BY clause cannot contain aggregates")) {
			// GROUP BY 1 naming an aggregate select item is GROUP_BY_POS_AGGREGATE, an aggregate written in GROUP BY
			// GROUP_BY_AGGREGATE
			return statement.node && GroupsByOrdinal(*statement.node) ? "[GROUP_BY_POS_AGGREGATE] " : "[GROUP_BY_AGGREGATE] ";
		}
		if (StringUtil::StartsWith(message, "Subquery returns ") && StringUtil::Contains(message, " columns - expected ") &&
		    !StringUtil::EndsWith(message, " expected 1")) {
			// (a tuple IN subquery; a scalar subquery also expects 1, which Spark classes otherwise)
			return "[DATATYPE_MISMATCH.IN_SUBQUERY_LENGTH_MISMATCH] ";
		}
		if (StringUtil::StartsWith(message, "Macro ") &&
		    StringUtil::Contains(message, "does not support the supplied arguments")) {
			// a function the dialect defines as a macro called with another number of arguments
			return "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] ";
		}
		if (StringUtil::StartsWith(message, "Referenced table \"") && StringUtil::Contains(message, "\" not found")) {
			// a column qualified by a relation not in scope (db1.t1.i1); a star (x.*) is CANNOT_RESOLVE_STAR_EXPAND
			auto quote = message.find('"');
			auto relation = message.substr(quote + 1, message.find('"', quote + 1) - quote - 1);
			if (statement.node && statement.node->type == QueryNodeType::SELECT_NODE) {
				for (auto &item : statement.node->Cast<SelectNode>().select_list) {
					if (item->GetExpressionClass() == ExpressionClass::STAR &&
					    StringUtil::CIEquals(item->Cast<StarExpression>().RelationName().GetIdentifierName(), relation)) {
						return "[CANNOT_RESOLVE_STAR_EXPAND] ";
					}
				}
			}
			return "[UNRESOLVED_COLUMN.WITH_SUGGESTION] ";
		}
	}
	if (error.Type() == ExceptionType::INVALID_INPUT) {
		// RE2's message for a constant pattern compiled when the call is bound: Spark's PatternSyntaxException is
		// INVALID_PARAMETER_VALUE.PATTERN
		static const char *RE2_ERRORS[] = {"invalid perl operator",        "missing )",
		                                   "missing ]",                    "unexpected )",
		                                   "invalid escape sequence",      "trailing \\",
		                                   "bad repetition operator",      "invalid repetition size",
		                                   "invalid character class",      "invalid named capture group",
		                                   "missing argument to repetition operator", "invalid nested repetition operator"};
		for (auto re2 : RE2_ERRORS) {
			if (StringUtil::StartsWith(message, re2)) {
				return "[INVALID_PARAMETER_VALUE.PATTERN] ";
			}
		}
	}
	if (error.Type() == ExceptionType::CATALOG && StringUtil::StartsWith(message, "Scalar Function with name ") &&
	    StringUtil::Contains(message, " does not exist")) {
		return "[UNRESOLVED_ROUTINE] ";
	}
	return string();
}

class SparkErrorClassState final : public ClientContextState {
public:
	//! the last statement was parsed in spark_strict (CanRequestRebind has no context to ask)
	std::atomic<bool> strict {false};
	//! the statement being bound has an IN subquery under ANSI (SparkSetAnsiStringCombine)
	std::atomic<bool> ansi_string_combine {false};
	//! the classified message for the rebind of the current statement
	string pending_message;

	bool CanRequestRebind() override {
		return strict.load();
	}
	//! The query of `statement` whose errors are classified: the statement itself, or the query of CREATE VIEW,
	//! CREATE TABLE AS and INSERT ... SELECT (`query_only`: only the errors of that query are classified, an inline table
	//! Spark rejects and a relation no catalog has; `target`: the table INSERT writes to, whose absence is not the
	//! query's)
	static optional_ptr<SelectStatement> ClassifiedQuery(SQLStatement &statement, bool &query_only, string &target) {
		query_only = statement.type != StatementType::SELECT_STATEMENT;
		switch (statement.type) {
		case StatementType::SELECT_STATEMENT:
			return &statement.Cast<SelectStatement>();
		case StatementType::CREATE_STATEMENT: {
			auto &info = *statement.Cast<CreateStatement>().info;
			if (info.type == CatalogType::VIEW_ENTRY) {
				return info.Cast<CreateViewInfo>().query.get();
			}
			if (info.type == CatalogType::TABLE_ENTRY) {
				return info.Cast<CreateTableInfo>().query.get();
			}
			return nullptr;
		}
		case StatementType::INSERT_STATEMENT: {
			auto &insert = statement.Cast<InsertStatement>();
			if (!insert.node) {
				return nullptr;
			}
			target = insert.node->qualified_name.Name().GetIdentifierName();
			return insert.node->select_statement.get();
		}
		default:
			return nullptr;
		}
	}

	RebindQueryInfo OnPlanningError(ClientContext &context, SQLStatement &outer, ErrorData &error) override {
		if (!InStrictDialect(context)) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		bool query_only;
		string target;
		auto query = ClassifiedQuery(outer, query_only, target);
		if (!query || !query->node) {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		SQLStatement &statement = *query;
		string prefix;
		string inline_table;
		if ((error.Type() == ExceptionType::BINDER || error.Type() == ExceptionType::NOT_IMPLEMENTED) &&
		    !StringUtil::StartsWith(error.RawMessage(), "[INVALID_INLINE_TABLE.")) {
			// Spark resolves an inline table before anything above it is checked
			inline_table = InvalidInlineTableMessage(context, statement, &error.RawMessage());
		}
		bool missing_relation = error.Type() == ExceptionType::CATALOG &&
		                        StringUtil::StartsWith(error.RawMessage(), "Table with name ") &&
		                        StringUtil::Contains(error.RawMessage(), " does not exist");
		if (!inline_table.empty()) {
			// the rebind raises it as is
		} else if (query_only && !missing_relation) {
			return RebindQueryInfo::DO_NOT_REBIND;
		} else if (IsUnclassifiedTypeError(error) ||
		           (error.Type() == ExceptionType::CONVERSION && !StringUtil::StartsWith(error.RawMessage(), "[") &&
		            StringUtil::Contains(error.RawMessage(), "Unimplemented type for cast"))) {
			// (a cast DuckDB has no function for, raised while the statement is bound: Spark's analyzer rejects the
			// argument type)
			prefix = "[DATATYPE_MISMATCH] ";
			auto group_by_all = [&]() {
				auto &node = statement.Cast<SelectStatement>().node;
				if (!node || node->type != QueryNodeType::SELECT_NODE) {
					return false;
				}
				auto &select = node->Cast<SelectNode>();
				auto &groups = select.groups.group_expressions;
				// GROUP BY ALL, or the lone column `all` DuckDB's Spark mode reads as it
				return select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES ||
				       (groups.size() == 1 && groups[0]->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
				        !groups[0]->Cast<ColumnRefExpression>().IsQualified() &&
				        StringUtil::CIEquals(groups[0]->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(),
				                             "all"));
			};
			if (StringUtil::Contains(error.RawMessage(), "Cannot mix aggregates with non-aggregated columns") &&
			    group_by_all()) {
				// GROUP BY ALL over an item that mixes an aggregate with a column: ResolveGroupByAll cannot infer
				prefix = "[UNRESOLVED_ALL_IN_GROUP_BY] ";
			}
		} else if (error.Type() == ExceptionType::BINDER && !StringUtil::StartsWith(error.RawMessage(), "[") &&
		           StringUtil::Contains(error.RawMessage(), "must appear in the GROUP BY clause")) {
			// a select item that is neither grouped nor aggregated: CheckAnalysis's MISSING_AGGREGATION, or
			// MISSING_GROUP_BY in an aggregate query without GROUP BY
			auto &select_statement = statement.Cast<SelectStatement>();
			bool grouped = !select_statement.node || select_statement.node->type != QueryNodeType::SELECT_NODE ||
			               !select_statement.node->Cast<SelectNode>().groups.group_expressions.empty() ||
			               !select_statement.node->Cast<SelectNode>().groups.grouping_sets.empty() ||
			               select_statement.node->Cast<SelectNode>().aggregate_handling == AggregateHandling::FORCE_AGGREGATES;
			prefix = grouped ? "[MISSING_AGGREGATION] " : "[MISSING_GROUP_BY] ";
		} else if (error.Type() == ExceptionType::BINDER &&
		           ((StringUtil::StartsWith(error.RawMessage(), "Referenced column") &&
		             StringUtil::Contains(error.RawMessage(), "not found")) ||
		            StringUtil::Contains(error.RawMessage(), "cannot be referenced before it is defined"))) {
			// a name no relation in scope has (or only a later select-list alias): Spark's UNRESOLVED_COLUMN (DuckDB's
			// message has no class), WITHOUT_SUGGESTION when no column is in scope (DuckDB: the FROM clause is missing)
			bool without_from = StringUtil::Contains(error.RawMessage(), "FROM clause is missing");
			auto quote = error.RawMessage().find('"');
			auto end = quote == string::npos ? string::npos : error.RawMessage().find('"', quote + 1);
			auto &select_statement = statement.Cast<SelectStatement>();
			if (!without_from && end != string::npos && select_statement.node) {
				// DuckDB's first error can be its lateral-alias attempt, whose message does not say: find the SELECT
				bool found = false;
				without_from = ColumnReferenceWithoutFrom(*select_statement.node,
				                                          error.RawMessage().substr(quote + 1, end - quote - 1), found);
			}
			prefix = without_from ? "[UNRESOLVED_COLUMN.WITHOUT_SUGGESTION] " : "[UNRESOLVED_COLUMN.WITH_SUGGESTION] ";
		} else if (error.Type() == ExceptionType::BINDER &&
		           StringUtil::Contains(error.RawMessage(), "\"__spark_view\" does not have a column named \"")) {
			// a column a view stored when it was created (CaptureViewSettings) that its query no longer has: Spark's
			// View checks the stored schema against the query's output
			auto &raw = error.RawMessage();
			auto start = raw.find("does not have a column named \"") + strlen("does not have a column named \"");
			auto column = raw.substr(start, raw.find('"', start) - start);
			inline_table = "[INCOMPATIBLE_VIEW_SCHEMA_CHANGE] The SQL query of a view has an incompatible schema "
			               "change and column " + column + " cannot be resolved.";
		} else if (!StringUtil::StartsWith(error.RawMessage(), "[") &&
		           !(prefix = SparkClassOfBinderMessage(error, statement.Cast<SelectStatement>())).empty()) {
			// a DuckDB binder error without a class whose Spark counterpart is known (the class is the prefix)
		} else if (missing_relation) {
			// a relation no catalog has: Spark's TABLE_OR_VIEW_NOT_FOUND
			auto start = string("Table with name ").size();
			auto name = error.RawMessage().substr(start, error.RawMessage().find(" does not exist") - start);
			if (StringUtil::CIEquals(name, target)) {
				// INSERT's own table (its query would not be bound again)
				return RebindQueryInfo::DO_NOT_REBIND;
			}
			inline_table = "[TABLE_OR_VIEW_NOT_FOUND] The table or view `" + name +
			               "` cannot be found. Verify the spelling and correctness of the schema and catalog.";
		} else {
			return RebindQueryInfo::DO_NOT_REBIND;
		}
		auto node = make_uniq<SelectNode>();
		vector<unique_ptr<ParsedExpression>> args;
		auto message = inline_table.empty() ? error.RawMessage() : inline_table;
		if (prefix == "[DATATYPE_MISMATCH] " && StringUtil::Contains(message, "in IN/ANY/ALL clause") &&
		    !SparkAnsiEnabled(context)) {
			// x IN (subquery) of types DuckDB cannot compare: InConversion's findWiderTypeForTwo has no type for them
			// either (DuckDB compares the pairs it does with a string promoted, see spark_types.cpp)
			prefix = "[DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH] ";
		}
		auto quote = message.find('"');
		auto end = quote == string::npos ? string::npos : message.find('"', quote + 1);
		if (StringUtil::Contains(message, "cannot be referenced before it is defined") && end != string::npos) {
			// the first error DuckDB plans with (its lateral-alias attempt) says the name is in the select list,
			// which it need not be: the statement's own error is the column not being found
			message = "Referenced column " + message.substr(quote, end - quote + 1) + " not found in FROM clause!";
		}
		args.push_back(ConstantExpression::String(prefix + message));
		node->select_list.push_back(make_uniq<FunctionExpression>(
		    QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA), Identifier("__spark_bind_error")),
		    std::move(args)));
		// (named: the query of a permanent view is checked for unnamed expressions before it is bound)
		node->select_list.back()->SetAlias(Identifier("__spark_bind_error"));
		node->from_table = make_uniq<EmptyTableRef>();
		statement.Cast<SelectStatement>().node = std::move(node);
		return RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
};

//! IDENTIFIER(<expr>) of an expression that is not a string literal (the tokenizer resolves those): Spark's
//! ResolveIdentifierClause checks, in order, that it is foldable, a STRING and not NULL. A constant string Spark
//! resolves as the name is not emulated (an unknown routine, as before).
ExprP BindSparkIdentifier(FunctionBindExpressionInput &input) {
	if (input.children.size() != 1) {
		throw BinderException("[UNRESOLVED_ROUTINE] Cannot resolve function `IDENTIFIER`: it is not a Spark SQL function");
	}
	auto &arg = *input.children[0];
	auto prefix = "[NOT_A_CONSTANT_STRING.";
	auto text = StringUtil::Format(" The expression `%s` used for the routine or clause IDENTIFIER must be a constant "
	                               "STRING which is NOT NULL.",
	                               arg.ToString());
	if (!arg.IsFoldable()) {
		throw BinderException(string(prefix) + "NOT_CONSTANT]" + text +
		                      " To be considered constant the expression must not depend on any columns, contain a "
		                      "subquery, or invoke a non deterministic function such as rand().");
	}
	auto type = Normalize(arg.GetReturnType());
	if (!IsString(type)) {
		throw BinderException(string(prefix) + "WRONG_TYPE]" + text + " The data type of the expression is " +
		                      StringUtil::Lower(SparkTypeName(type)) + ".");
	}
	if (ExpressionExecutor::EvaluateScalar(input.context, arg).IsNull()) {
		throw BinderException(string(prefix) + "NULL]" + text + " The expression evaluates to NULL.");
	}
	throw BinderException("[UNRESOLVED_ROUTINE] Cannot resolve function `IDENTIFIER`: it is not a Spark SQL function");
}

//! the rebind of SparkErrorClassState: raises its argument (a constant) as a binder error
ExprP BindSparkBindError(FunctionBindExpressionInput &input) {
	auto value = ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]);
	throw BinderException(value.ToString());
}


ScalarFunction Dispatcher(const string &name, function_bind_expression_t bind_expression, idx_t min_args = 0) {
	ScalarFunction fun(Identifier(name), {}, LogicalType::ANY, NotExecutable, nullptr, nullptr, nullptr,
	                   LogicalType::ANY);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetBindExpressionCallback(bind_expression);
	return fun;
}

void CheckArgs(FunctionBindExpressionInput &input, const char *name, idx_t min_args, idx_t max_args) {
	if (input.children.size() < min_args || input.children.size() > max_args) {
		throw BinderException("Invalid number of arguments for %s", name);
	}
}

//===----------------------------------------------------------------------===//
// Integer kernels with Java (two's complement) overflow semantics
//===----------------------------------------------------------------------===//
template <class T>
T WrapAdd(T a, T b) {
	using U = typename std::make_unsigned<T>::type;
	return T(U(a) + U(b));
}
template <class T>
T WrapSub(T a, T b) {
	using U = typename std::make_unsigned<T>::type;
	return T(U(a) - U(b));
}
template <class T>
T WrapMul(T a, T b) {
	using U = typename std::make_unsigned<T>::type;
	return T(U(a) * U(b));
}

struct CheckedAddOp {
	static constexpr const char *SYMBOL = "+";
	static constexpr const char *TRY_NAME = "try_add";
	template <class T>
	static bool Op(T a, T b, T &r) {
		return !__builtin_add_overflow(a, b, &r);
	}
};
struct CheckedSubOp {
	static constexpr const char *SYMBOL = "-";
	static constexpr const char *TRY_NAME = "try_subtract";
	template <class T>
	static bool Op(T a, T b, T &r) {
		return !__builtin_sub_overflow(a, b, &r);
	}
};
struct CheckedMulOp {
	static constexpr const char *SYMBOL = "*";
	static constexpr const char *TRY_NAME = "try_multiply";
	template <class T>
	static bool Op(T a, T b, T &r) {
		return !__builtin_mul_overflow(a, b, &r);
	}
};

template <class T, class OP>
void CheckedBinaryKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<T, T, T>(args.data[0], args.data[1], result, args.size(), [](T a, T b) -> optional<T> {
		T r;
		if (!OP::template Op<T>(a, b, r)) {
			return optional<T>();
		}
		return r;
	});
}

//! ANSI integral arithmetic: an overflow is an error. INT and BIGINT raise ARITHMETIC_OVERFLOW, TINYINT and SMALLINT
//! BINARY_ARITHMETIC_OVERFLOW (which prints both operands, as Spark's short literals).
template <class T, class OP>
void AnsiBinaryKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &left = args.data[0];
	auto &right = args.data[1];
	if (left.GetVectorType() == VectorType::FLAT_VECTOR && right.GetVectorType() == VectorType::FLAT_VECTOR &&
	    FlatVector::Validity(left).CannotHaveNull() && FlatVector::Validity(right).CannotHaveNull()) {
		// no NULLs: one branch-free pass that collects the overflow flag; the slow path below finds the row
		result.SetVectorType(VectorType::FLAT_VECTOR);
		auto lhs = FlatVector::GetData<T>(left);
		auto rhs = FlatVector::GetData<T>(right);
		auto out = FlatVector::GetDataMutable<T>(result);
		bool overflow = false;
		for (idx_t i = 0; i < args.size(); i++) {
			overflow |= !OP::template Op<T>(lhs[i], rhs[i], out[i]);
		}
		if (DUCKDB_LIKELY(!overflow)) {
			return;
		}
	}
	BinaryExecutor::Execute<T, T, T>(args.data[0], args.data[1], result, args.size(), [](T a, T b) -> T {
		T r;
		if (DUCKDB_UNLIKELY(!OP::template Op<T>(a, b, r))) {
			if (sizeof(T) <= 2) {
				throw OutOfRangeException("[BINARY_ARITHMETIC_OVERFLOW] %dS %s %dS caused overflow.", int(a),
				                          OP::SYMBOL, int(b));
			}
			throw OutOfRangeException("[ARITHMETIC_OVERFLOW] %s overflow. Use '%s' to tolerate overflow and return "
			                          "NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to "
			                          "bypass this error.",
			                          sizeof(T) == 4 ? "integer" : "long", OP::TRY_NAME);
		}
		return r;
	});
}

struct AddOp {
	template <class T>
	static T Op(T a, T b) {
		return WrapAdd(a, b);
	}
};
struct SubOp {
	template <class T>
	static T Op(T a, T b) {
		return WrapSub(a, b);
	}
};
struct MulOp {
	template <class T>
	static T Op(T a, T b) {
		return WrapMul(a, b);
	}
};

template <class T, class OP>
void WrapBinaryKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<T, T, T>(args.data[0], args.data[1], result, args.size(),
	                                 [](T a, T b) { return OP::template Op<T>(a, b); });
}

template <class OP, template <class, class> class KERNEL>
ScalarFunction IntegralBinaryFunction(const LogicalType &type) {
	scalar_function_t fn;
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		fn = KERNEL<int8_t, OP>::Run;
		break;
	case LogicalTypeId::SMALLINT:
		fn = KERNEL<int16_t, OP>::Run;
		break;
	case LogicalTypeId::INTEGER:
		fn = KERNEL<int32_t, OP>::Run;
		break;
	default:
		fn = KERNEL<int64_t, OP>::Run;
		break;
	}
	return ScalarFunction(Identifier("spark_integral_op"), {type, type}, type, fn);
}

template <class T, class OP>
struct WrapKernel {
	static void Run(DataChunk &args, ExpressionState &state, Vector &result) {
		WrapBinaryKernel<T, OP>(args, state, result);
	}
};
template <class T, class OP>
struct AnsiKernel {
	static void Run(DataChunk &args, ExpressionState &state, Vector &result) {
		AnsiBinaryKernel<T, OP>(args, state, result);
	}
};
template <class T, class OP>
struct CheckedKernel {
	static void Run(DataChunk &args, ExpressionState &state, Vector &result) {
		CheckedBinaryKernel<T, OP>(args, state, result);
	}
};

//! The registry key of a kernel built from a plain function (see BindSparkKernelImpl)
string RegisterPlainKernelKey(const ScalarFunction &function) {
	using raw_fn_t = void (*)(DataChunk &, ExpressionState &, Vector &);
	auto callback = function.GetFunctionCallback();
	auto raw = callback.target<raw_fn_t>();
	string key = function.GetName() + "(";
	for (auto &param : function.GetSignature().GetParameters()) {
		key += param.GetType().ToString() + ",";
	}
	key += ")->" + function.GetReturnType().ToString() + "@" + to_string(reinterpret_cast<uintptr_t>(*raw));
	std::lock_guard<std::mutex> guard(SparkKernelLock());
	SparkKernels()[key] = SparkKernelEntry {callback, function.GetNullHandling(), function.GetErrorMode()};
	return key;
}

template <class CHECKED_OP>
struct WrapOpOf;
template <>
struct WrapOpOf<CheckedAddOp> {
	using Type = AddOp;
};
template <>
struct WrapOpOf<CheckedSubOp> {
	using Type = SubOp;
};
template <>
struct WrapOpOf<CheckedMulOp> {
	using Type = MulOp;
};

//! The result range of an ANSI integral + - * from the statistics of its operands (the arithmetic of DuckDB's own
//! operators does the same): when no value overflows, the kernel that checks is replaced by the wrapping one.
template <class T, class OP>
bool IntegralRangeFits(const BaseStatistics &l, const BaseStatistics &r, hugeint_t &lo, hugeint_t &hi) {
	__int128 a = NumericStats::Min(l).GetValue<T>(), b = NumericStats::Max(l).GetValue<T>();
	__int128 c = NumericStats::Min(r).GetValue<T>(), d = NumericStats::Max(r).GetValue<T>();
	__int128 low, high;
	if (std::is_same<OP, CheckedAddOp>::value) {
		low = a + c;
		high = b + d;
	} else if (std::is_same<OP, CheckedSubOp>::value) {
		low = a - d;
		high = b - c;
	} else {
		__int128 products[] = {a * c, a * d, b * c, b * d};
		low = *std::min_element(products, products + 4);
		high = *std::max_element(products, products + 4);
	}
	if (low < __int128(NumericLimits<T>::Minimum()) || high > __int128(NumericLimits<T>::Maximum())) {
		return false;
	}
	lo = hugeint_t(int64_t(low));
	hi = hugeint_t(int64_t(high));
	return true;
}

template <class OP>
unique_ptr<BaseStatistics> AnsiIntegralStatistics(ClientContext &, FunctionStatisticsInput &input) {
	auto &stats = input.child_stats;
	auto &expr = input.expr;
	auto type = expr.GetReturnType();
	auto result = NumericStats::CreateEmpty(type);
	result.CombineValidity(stats[0], stats[1]);
	if (!NumericStats::HasMinMax(stats[0]) || !NumericStats::HasMinMax(stats[1])) {
		return result.ToUnique();
	}
	hugeint_t lo, hi;
	bool fits = false;
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		fits = IntegralRangeFits<int8_t, OP>(stats[0], stats[1], lo, hi);
		break;
	case PhysicalType::INT16:
		fits = IntegralRangeFits<int16_t, OP>(stats[0], stats[1], lo, hi);
		break;
	case PhysicalType::INT32:
		fits = IntegralRangeFits<int32_t, OP>(stats[0], stats[1], lo, hi);
		break;
	case PhysicalType::INT64:
		fits = IntegralRangeFits<int64_t, OP>(stats[0], stats[1], lo, hi);
		break;
	default:
		break;
	}
	if (!fits) {
		return result.ToUnique();
	}
	NumericStats::SetMin(result, Value::BIGINT(Hugeint::Cast<int64_t>(lo)).DefaultCastAs(type));
	NumericStats::SetMax(result, Value::BIGINT(Hugeint::Cast<int64_t>(hi)).DefaultCastAs(type));
	auto wrap = IntegralBinaryFunction<typename WrapOpOf<OP>::Type, WrapKernel>(type);
	expr.FunctionMutable().SetFunctionCallback(wrap.GetFunctionCallback());
	expr.FunctionMutable().SetErrorMode(FunctionErrors::CANNOT_ERROR);
	expr.BindInfoMutable() = make_uniq<SparkKernelData>(RegisterPlainKernelKey(wrap));
	return result.ToUnique();
}

template <class T>
void IntRemainderKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<T, T, T>(args.data[0], args.data[1], result, args.size(), [](T a, T b) -> optional<T> {
		if (b == 0) {
			return optional<T>();
		}
		if (b == -1) {
			return T(0);
		}
		return T(a % b);
	});
}

//! NULL where the value is zero (decimal divisors), so callers need not repeat the operand in a CASE:
//! copying an operand makes nested expressions grow exponentially.
template <class T>
void ZeroToNullKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T a) -> optional<T> {
		if (a == T(0)) {
			return optional<T>();
		}
		return a;
	});
}

//! Spark's 0-based array index as DuckDB's 1-based index; NULL for negative indexes (out of range in Spark)
void SparkIndexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, int64_t>(args.data[0], result, args.size(), [](int64_t i) -> optional<int64_t> {
		if (i < 0 || i == NumericLimits<int64_t>::Maximum()) {
			return optional<int64_t>();
		}
		return i + 1;
	});
}

//===----------------------------------------------------------------------===//
// ANSI mode (spark.sql.ansi.enabled): runtime errors instead of NULL / wrap-around
//===----------------------------------------------------------------------===//
bool AnsiEnabled(ClientContext &context) {
	string captured;
	if (SparkConfViewOverride(context, "spark.sql.ansi.enabled", captured)) {
		return StringUtil::CIEquals(captured, "true");
	}
	Value setting;
	if (context.TryGetCurrentSetting(Identifier("spark_ansi_enabled"), setting) && !setting.IsNull()) {
		return setting.GetValue<bool>();
	}
	return false;
}

[[noreturn]] void ThrowDivideByZero() {
	throw InvalidInputException("[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and "
	                            "return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to "
	                            "bypass this error.");
}

//! the divisor itself; an error where it is zero and the dividend is not NULL (ANSI mode)
template <class T>
void AnsiNonZeroKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<bool, T, T>(args.data[0], args.data[1], result, args.size(), [](bool dividend_present, T a) {
		if (dividend_present && a == T(0)) {
			ThrowDivideByZero();
		}
		return a;
	});
}

ExprP AnsiNonZero(Builder &b, ExprP value, ExprP dividend) {
	auto type = value->GetReturnType();
	scalar_function_t fn;
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		fn = AnsiNonZeroKernel<int8_t>;
		break;
	case PhysicalType::INT16:
		fn = AnsiNonZeroKernel<int16_t>;
		break;
	case PhysicalType::INT32:
		fn = AnsiNonZeroKernel<int32_t>;
		break;
	case PhysicalType::INT64:
		fn = AnsiNonZeroKernel<int64_t>;
		break;
	case PhysicalType::INT128:
		fn = AnsiNonZeroKernel<hugeint_t>;
		break;
	case PhysicalType::FLOAT:
		fn = AnsiNonZeroKernel<float>;
		break;
	case PhysicalType::DOUBLE:
		fn = AnsiNonZeroKernel<double>;
		break;
	default:
		return value;
	}
	ScalarFunction function(Identifier("spark_ansi_nonzero"), {LogicalType::BOOLEAN, type}, type, fn);
	function.SetFallible();
	return b.Kernel(function, b.IsNotNull(std::move(dividend)), std::move(value));
}

//! a 0-based array index checked against the array length (ANSI mode): the 1-based index, or an error
void AnsiIndexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int64_t, int64_t, int64_t>(
	    args.data[0], args.data[1], result, args.size(), [](int64_t index, int64_t length) -> int64_t {
		    if (index < 0 || index >= length) {
			    throw InvalidInputException("[INVALID_ARRAY_INDEX] The index %lld is out of bounds. The array has "
			                                "%lld elements. Use the SQL function `get()` to tolerate accessing "
			                                "element at invalid index and return NULL instead.",
			                                (long long)index, (long long)length);
		    }
		    return index + 1;
	    });
}

//! sequence(start, stop, step) over integers: the step, after checking that the array stays within Spark's size
//! limit (a huge range is Spark's error, never an attempt to allocate billions of elements)
void SequenceStepKernel(DataChunk &args, ExpressionState &, Vector &result) {
	TernaryExecutor::Execute<int64_t, int64_t, int64_t, int64_t>(
	    args.data[0], args.data[1], args.data[2], result, args.size(), [](int64_t start, int64_t stop, int64_t step) {
		    if (step != 0 && (hugeint_t(stop) - hugeint_t(start)) / hugeint_t(step) >= hugeint_t(0)) {
			    auto count = (hugeint_t(stop) - hugeint_t(start)) / hugeint_t(step) + hugeint_t(1);
			    if (count > hugeint_t(2147483632)) {
				    throw InvalidInputException("[_LEGACY_ERROR_TEMP_2161] Unsuccessful try to create array with "
				                                "%s elements due to exceeding the array size limit 2147483632.",
				                                count.ToString());
			    }
		    }
		    return step;
	    });
}

//! element_at(array, index) in ANSI mode: the index must be within -length..-1 or 1..length
//! element_at(array, index) index check, at run time like Spark (also for a constant index): 0 is INVALID_INDEX_OF_ZERO
//! (element_at and try_element_at, ANSI or not); under ANSI an index out of range is INVALID_ARRAY_INDEX_IN_ELEMENT_AT
template <bool ANSI>
void ElementAtIndexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int64_t, int64_t, int64_t>(
	    args.data[0], args.data[1], result, args.size(), [](int64_t index, int64_t length) -> int64_t {
		    if (index == 0) {
			    throw InvalidInputException("[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be "
			                                "either < 0 or > 0 (the first element has index 1).");
		    }
		    if (ANSI && (index > length || index < -length)) {
			    throw InvalidInputException("[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index %lld is out of bounds. The "
			                                "array has %lld elements. Use `try_element_at` to tolerate accessing "
			                                "element at invalid index and return NULL instead.",
			                                (long long)index, (long long)length);
		    }
		    return index;
	    });
}

//! args: a value (the non-ANSI result of an operation) and whether its inputs were all present. The value must not
//! be NULL where the inputs were present.
void AnsiNullCheckKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto count = args.size();
	UnifiedVectorFormat value_data, present_data;
	args.data[0].ToUnifiedFormat(count, value_data);
	args.data[1].ToUnifiedFormat(count, present_data);
	for (idx_t i = 0; i < count; i++) {
		auto value_index = value_data.sel->get_index(i);
		auto present_index = present_data.sel->get_index(i);
		bool present = present_data.validity.RowIsValid(present_index) &&
		               UnifiedVectorFormat::GetData<bool>(present_data)[present_index];
		if (!value_data.validity.RowIsValid(value_index) && present) {
			throw InvalidInputException("[CAST_INVALID_INPUT] The value cannot be cast to the target type because it "
			                            "is malformed or out of range. Use `try_cast` to tolerate malformed input and "
			                            "return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to "
			                            "\"false\" to bypass this error.");
		}
	}
	result.Reference(args.data[0]);
}

//! `value`, or an error where it is NULL although all of `inputs` are not
ExprP AnsiNullCheck(Builder &b, ExprP value, vector<ExprP> inputs) {
	auto type = value->GetReturnType();
	ExprP present;
	for (auto &input : inputs) {
		auto not_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
		not_null->GetChildrenMutable().push_back(std::move(input));
		if (!present) {
			present = std::move(not_null);
		} else {
			present = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(present),
			                                                std::move(not_null));
		}
	}
	vector<ExprP> args;
	args.push_back(std::move(value));
	args.push_back(std::move(present));
	ScalarFunction function(Identifier("spark_ansi_null_check"), {type, LogicalType::BOOLEAN}, type, AnsiNullCheckKernel);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	return b.Kernel(function, std::move(args));
}

//! args: a value and whether its inputs were present; NULL where they were present raises `message`
void RaiseWhereNullKernel(DataChunk &args, Vector &result, const string &message) {
	auto count = args.size();
	UnifiedVectorFormat value_data, present_data;
	args.data[0].ToUnifiedFormat(count, value_data);
	args.data[1].ToUnifiedFormat(count, present_data);
	for (idx_t i = 0; i < count; i++) {
		auto present_index = present_data.sel->get_index(i);
		bool present = present_data.validity.RowIsValid(present_index) &&
		               UnifiedVectorFormat::GetData<bool>(present_data)[present_index];
		if (present && !value_data.validity.RowIsValid(value_data.sel->get_index(i))) {
			throw InvalidInputException(message);
		}
	}
	result.Reference(args.data[0]);
}

//! `value`, or the error `message` where it is NULL although all of `inputs` are not
ExprP RaiseWhereNull(Builder &b, ExprP value, vector<ExprP> inputs, const string &message) {
	auto type = value->GetReturnType();
	ExprP present;
	for (auto &input : inputs) {
		auto not_null = b.IsNotNull(std::move(input));
		present = present ? make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(present),
		                                                          std::move(not_null))
		                  : std::move(not_null);
	}
	vector<ExprP> args;
	args.push_back(std::move(value));
	args.push_back(std::move(present));
	ScalarFunction function(Identifier("spark_raise_where_null@@" + message), {type, LogicalType::BOOLEAN}, type,
	                        [message](DataChunk &chunk, ExpressionState &, Vector &result) {
		                        RaiseWhereNullKernel(chunk, result, message);
	                        });
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	return b.Kernel(function, std::move(args));
}

//! ANSI mode: a decimal result that does not fit its type (Decimal.toPrecision without nullOnOverflow)
ExprP AnsiDecimalOverflowCheck(Builder &b, ExprP value, vector<ExprP> inputs, const LogicalType &type) {
	auto message = StringUtil::Format(
	    "[NUMERIC_VALUE_OUT_OF_RANGE] The result cannot be represented as Decimal(%d, %d). If necessary set "
	    "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead.",
	    DecimalType::GetWidth(type), DecimalType::GetScale(type));
	return RaiseWhereNull(b, std::move(value), std::move(inputs), message);
}

ExprP ZeroToNull(Builder &b, ExprP value) {
	auto type = value->GetReturnType();
	scalar_function_t fn;
	switch (type.InternalType()) {
	case PhysicalType::INT16:
		fn = ZeroToNullKernel<int16_t>;
		break;
	case PhysicalType::INT32:
		fn = ZeroToNullKernel<int32_t>;
		break;
	case PhysicalType::INT64:
		fn = ZeroToNullKernel<int64_t>;
		break;
	case PhysicalType::INT128:
		fn = ZeroToNullKernel<hugeint_t>;
		break;
	default:
		throw InternalException("ZeroToNull: unsupported type %s", type.ToString());
	}
	return b.Kernel(ScalarFunction(Identifier("spark_zero_to_null"), {type}, type, fn), std::move(value));
}

void IntDivKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<int64_t, int64_t, int64_t>(args.data[0], args.data[1], result, args.size(),
	                                                   [](int64_t a, int64_t b) -> optional<int64_t> {
		                                                   if (b == 0) {
			                                                   return optional<int64_t>();
		                                                   }
		                                                   if (b == -1) {
			                                                   return WrapSub<int64_t>(0, a);
		                                                   }
		                                                   return a / b;
	                                                   });
}

//! `div` of two decimals of one scale (DECIMAL(38, s), stored as HUGEINT): the truncated quotient of the unscaled
//! values, wrapped to 64 bits like Spark's Decimal.toLong (NULL for a zero divisor)
void DecimalIntDivKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<hugeint_t, hugeint_t, int64_t>(args.data[0], args.data[1], result, args.size(),
	                                                       [](hugeint_t a, hugeint_t b) -> optional<int64_t> {
		                                                       if (b == hugeint_t(0)) {
			                                                       return optional<int64_t>();
		                                                       }
		                                                       // |a|, |b| < 10^38: the quotient cannot overflow
		                                                       hugeint_t q = a / b;
		                                                       return int64_t(q.lower);
	                                                       });
}

// Unsigned 128-bit arithmetic for the decimal division kernel: the compiler's native type where there is one (its
// division is a single runtime call), DuckDB's portable uhugeint_t otherwise (bit-by-bit division, much slower)
#if defined(__SIZEOF_INT128__)
using U128 = unsigned __int128;
inline U128 ToU128(hugeint_t v) { // v >= 0
	return (U128(uint64_t(v.upper)) << 64) | U128(v.lower);
}
inline hugeint_t FromU128(U128 v) { // v < 2^127
	return hugeint_t(int64_t(uint64_t(v >> 64)), uint64_t(v));
}
#else
using U128 = uhugeint_t;
inline U128 ToU128(hugeint_t v) {
	return uhugeint_t(v);
}
inline hugeint_t FromU128(U128 v) {
	return hugeint_t(v);
}
#endif

//! 10^n as an unsigned 128-bit integer, n <= 38
U128 PowerOfTen(idx_t n) {
	static const auto table = [] {
		std::array<U128, 39> t;
		t[0] = U128(1);
		for (idx_t i = 1; i < t.size(); i++) {
			t[i] = t[i - 1] * U128(10);
		}
		return t;
	}();
	return table[n];
}

//! Spark's decimal division: both operands as DECIMAL(38, s1) / DECIMAL(38, s2), the quotient rounded HALF_UP to the
//! scale of the result DECIMAL(38, S) (the caller narrows it to Spark's precision); NULL when the divisor is zero or
//! the quotient has more than `precision` digits. Exact, unlike a division through DOUBLE.
void DecimalDivideKernel(DataChunk &args, ExpressionState &, Vector &result, idx_t precision) {
	auto s1 = idx_t(DecimalType::GetScale(args.data[0].GetType()));
	auto s2 = idx_t(DecimalType::GetScale(args.data[1].GetType()));
	auto scale = idx_t(DecimalType::GetScale(result.GetType()));
	auto shift = int64_t(s2) + int64_t(scale) - int64_t(s1);
	auto limit = PowerOfTen(precision);
	auto digit_limit = PowerOfTen(precision - 1);
	// the scaled dividend fits in 128 bits below this bound (fast path)
	auto fast_bound = (shift >= 0 && shift <= 38) ? PowerOfTen(idx_t(38 - shift)) : U128(0);
	auto scale_factor = (shift >= 0 && shift <= 38) ? PowerOfTen(idx_t(shift)) : U128(1);
	BinaryExecutor::Execute<hugeint_t, hugeint_t, hugeint_t>(
	    args.data[0], args.data[1], result, args.size(), [&](hugeint_t a, hugeint_t b) -> optional<hugeint_t> {
		    if (b == hugeint_t(0)) {
			    return optional<hugeint_t>();
		    }
		    bool negative = (a < hugeint_t(0)) != (b < hugeint_t(0));
		    auto ua = ToU128(a < hugeint_t(0) ? -a : a);
		    auto ub = ToU128(b < hugeint_t(0) ? -b : b);
		    auto finish = [&](U128 q) -> optional<hugeint_t> {
			    if (q >= limit) {
				    return optional<hugeint_t>();
			    }
			    auto value = FromU128(q);
			    return negative ? optional<hugeint_t>(-value) : optional<hugeint_t>(value);
		    };
		    if (ua < fast_bound) {
			    // the scaled dividend fits: one division and a HALF_UP step on the remainder
			    auto n = ua * scale_factor;
			    U128 q, r;
			    if (n <= U128(NumericLimits<uint64_t>::Maximum()) && ub <= U128(NumericLimits<uint64_t>::Maximum())) {
				    auto n64 = uint64_t(n), b64 = uint64_t(ub);
				    q = U128(n64 / b64);
				    r = U128(n64 % b64);
			    } else {
				    q = n / ub;
				    r = n % ub;
			    }
			    if (r * U128(2) >= ub) {
				    q += U128(1);
			    }
			    return finish(q);
		    }
		    auto q = ua / ub;
		    auto r = ua % ub;
		    // the next decimal digit of r / ub, without overflowing: 10 * r = digit * ub + rest
		    auto next_digit = [&]() {
			    U128 acc(0);
			    uint32_t digit = 0;
			    for (int i = 0; i < 10; i++) {
				    acc += r;
				    if (acc >= ub) {
					    acc -= ub;
					    digit++;
				    }
			    }
			    r = acc;
			    return digit;
		    };
		    if (shift >= 0) {
			    // another digit is past `precision` digits once q has precision - 1 of them
			    for (int64_t i = 0; i < shift; i++) {
				    if (q >= digit_limit) {
					    return optional<hugeint_t>();
				    }
				    q = q * U128(10) + U128(next_digit());
			    }
			    if (next_digit() >= 5) {
				    q += U128(1);
			    }
		    } else if (-shift > 38) {
			    q = U128(0);
		    } else {
			    auto p = PowerOfTen(idx_t(-shift));
			    auto rest = q % p;
			    q = q / p;
			    if (rest * U128(2) >= p) {
				    q += U128(1);
			    }
		    }
		    return finish(q);
	    });
}

void DoubleDivideKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, double, double>(args.data[0], args.data[1], result, args.size(),
	                                                [](double a, double b) -> optional<double> {
		                                                if (b == 0) {
			                                                return optional<double>();
		                                                }
		                                                return a / b;
	                                                });
}

void DoubleDivTruncKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, double, int64_t>(args.data[0], args.data[1], result, args.size(),
	                                                 [](double a, double b) -> optional<int64_t> {
		                                                 if (b == 0 || std::isnan(a / b)) {
			                                                 return optional<int64_t>();
		                                                 }
		                                                 return int64_t(std::trunc(a / b));
	                                                 });
}

//! Java's Math.signum: NaN and signed zeros are returned unchanged
void SignumKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, double>(args.data[0], result, args.size(), [](double d) {
		if (d == 0 || std::isnan(d)) {
			return d;
		}
		return d > 0 ? 1.0 : -1.0;
	});
}

void DoubleRemainderKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, double, double>(args.data[0], args.data[1], result, args.size(),
	                                                [](double a, double b) -> optional<double> {
		                                                if (b == 0) {
			                                                return optional<double>();
		                                                }
		                                                return std::fmod(a, b);
	                                                });
}

template <class T>
void WrapNegateKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T a) { return WrapSub<T>(0, a); });
}

//! ANSI unary minus of an integral type (UnaryMinus with failOnError): the minimum value overflows. TINYINT and
//! SMALLINT raise Spark's unaryMinusCauseOverflowError (_LEGACY_ERROR_TEMP_2043, "- -128 caused overflow."), INT and
//! BIGINT Math.negateExact's ARITHMETIC_OVERFLOW. The type is kept (DuckDB's own negation widens a constant).
template <class T>
void CheckedNegateKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T a) {
		if (a == NumericLimits<T>::Minimum()) {
			if (sizeof(T) <= 2) {
				throw OutOfRangeException("[_LEGACY_ERROR_TEMP_2043] - %d caused overflow.", int(a));
			}
			throw OutOfRangeException("[ARITHMETIC_OVERFLOW] %s overflow. If necessary set \"spark.sql.ansi.enabled\" "
			                          "to \"false\" to bypass this error.",
			                          sizeof(T) == 4 ? "integer" : "long");
		}
		return T(-a);
	});
}

ScalarFunction NegateFunction(const LogicalType &type, bool checked = false) {
	scalar_function_t fn;
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		fn = checked ? CheckedNegateKernel<int8_t> : WrapNegateKernel<int8_t>;
		break;
	case LogicalTypeId::SMALLINT:
		fn = checked ? CheckedNegateKernel<int16_t> : WrapNegateKernel<int16_t>;
		break;
	case LogicalTypeId::INTEGER:
		fn = checked ? CheckedNegateKernel<int32_t> : WrapNegateKernel<int32_t>;
		break;
	default:
		fn = checked ? CheckedNegateKernel<int64_t> : WrapNegateKernel<int64_t>;
		break;
	}
	ScalarFunction function(Identifier(checked ? "spark_negate_exact" : "spark_negate"), {type}, type, fn);
	if (checked) {
		function.SetFallible();
	}
	return function;
}

//! Java narrowing conversion between integral types (wraps)
template <class SRC, class DST>
void NarrowKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<SRC, DST>(args.data[0], result, args.size(), [](SRC a) { return DST(a); });
}

template <class SRC>
scalar_function_t NarrowFrom(const LogicalType &target) {
	switch (target.id()) {
	case LogicalTypeId::TINYINT:
		return NarrowKernel<SRC, int8_t>;
	case LogicalTypeId::SMALLINT:
		return NarrowKernel<SRC, int16_t>;
	case LogicalTypeId::INTEGER:
		return NarrowKernel<SRC, int32_t>;
	default:
		return NarrowKernel<SRC, int64_t>;
	}
}

ScalarFunction NarrowFunction(const LogicalType &source, const LogicalType &target) {
	scalar_function_t fn;
	switch (source.id()) {
	case LogicalTypeId::SMALLINT:
		fn = NarrowFrom<int16_t>(target);
		break;
	case LogicalTypeId::INTEGER:
		fn = NarrowFrom<int32_t>(target);
		break;
	default:
		fn = NarrowFrom<int64_t>(target);
		break;
	}
	return ScalarFunction(Identifier("spark_narrow"), {source}, target, fn);
}

//! Java (long)/(int) conversion of a double: truncate, NaN -> 0, saturate
template <class DST>
void DoubleToIntegralKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, DST>(args.data[0], result, args.size(), [](double d) -> DST {
		if (std::isnan(d)) {
			return 0;
		}
		// narrower than int: Java converts to int first, then narrows (wraps)
		using WIDE = typename std::conditional<(sizeof(DST) < 4), int32_t, DST>::type;
		WIDE wide;
		if (d >= double(NumericLimits<WIDE>::Maximum())) {
			wide = NumericLimits<WIDE>::Maximum();
		} else if (d <= double(NumericLimits<WIDE>::Minimum())) {
			wide = NumericLimits<WIDE>::Minimum();
		} else {
			wide = WIDE(std::trunc(d));
		}
		return DST(wide);
	});
}

//! floor / ceil of a double as Spark's BIGINT in one pass: NaN -> 0, saturating
template <bool CEIL>
void FloorCeilToLongKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, int64_t>(args.data[0], result, args.size(), [](double d) -> int64_t {
		if (std::isnan(d)) {
			return 0;
		}
		if (d >= double(NumericLimits<int64_t>::Maximum())) {
			return NumericLimits<int64_t>::Maximum();
		}
		if (d <= double(NumericLimits<int64_t>::Minimum())) {
			return NumericLimits<int64_t>::Minimum();
		}
		return int64_t(CEIL ? std::ceil(d) : std::floor(d));
	});
}

ScalarFunction DoubleToIntegralFunction(const LogicalType &target) {
	scalar_function_t fn;
	switch (target.id()) {
	case LogicalTypeId::TINYINT:
		fn = DoubleToIntegralKernel<int8_t>;
		break;
	case LogicalTypeId::SMALLINT:
		fn = DoubleToIntegralKernel<int16_t>;
		break;
	case LogicalTypeId::INTEGER:
		fn = DoubleToIntegralKernel<int32_t>;
		break;
	default:
		fn = DoubleToIntegralKernel<int64_t>;
		break;
	}
	return ScalarFunction(Identifier("spark_double_to_integral"), {LogicalType::DOUBLE}, target, fn);
}

//===----------------------------------------------------------------------===//
// String parsing kernels (Spark's UTF8String.toLong / toInt and friends)
//===----------------------------------------------------------------------===//
bool IsSparkWhitespace(char c) {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' || (unsigned char)c <= 0x20;
}

string_t TrimView(string_t s) {
	auto data = s.GetData();
	idx_t begin = 0, end = s.GetSize();
	while (begin < end && IsSparkWhitespace(data[begin])) {
		begin++;
	}
	while (end > begin && IsSparkWhitespace(data[end - 1])) {
		end--;
	}
	return string_t(data + begin, UnsafeNumericCast<uint32_t>(end - begin));
}

//! [+-]digits[.digits] -> truncated integer, false on invalid input or overflow
bool ParseSparkIntegral(string_t input, int64_t &result, bool allow_fraction = true) {
	// UTF8String.toLong trims ASCII whitespace and ISO controls, including DEL.
	auto trim = [](char c) { return IsSparkWhitespace(c) || c == '\x7f'; };
	auto bytes = input.GetData();
	idx_t begin = 0, end = input.GetSize();
	while (begin < end && trim(bytes[begin])) {
		begin++;
	}
	while (end > begin && trim(bytes[end - 1])) {
		end--;
	}
	auto s = string_t(bytes + begin, UnsafeNumericCast<uint32_t>(end - begin));
	auto data = s.GetData();
	idx_t n = s.GetSize();
	if (n == 0) {
		return false;
	}
	idx_t i = 0;
	bool negative = false;
	if (data[0] == '+' || data[0] == '-') {
		negative = data[0] == '-';
		i++;
	}
	if (i >= n) {
		return false;
	}
	uint64_t value = 0;
	bool any_digit = false;
	for (; i < n; i++) {
		char c = data[i];
		if (c == '.') {
			if (!allow_fraction) {
				return false;
			}
			break;
		}
		if (c < '0' || c > '9') {
			return false;
		}
		any_digit = true;
		uint64_t digit = uint64_t(c - '0');
		if (value > (NumericLimits<uint64_t>::Maximum() - digit) / 10) {
			return false;
		}
		value = value * 10 + digit;
	}
	if (i < n) {
		// fraction: digits only
		i++;
		for (; i < n; i++) {
			if (data[i] < '0' || data[i] > '9') {
				return false;
			}
		}
	}
	if (!any_digit && (i == 0)) {
		return false;
	}
	const uint64_t limit = uint64_t(NumericLimits<int64_t>::Maximum()) + (negative ? 1 : 0);
	if (value > limit) {
		return false;
	}
	result = negative ? int64_t(uint64_t(0) - value) : int64_t(value);
	return true;
}

template <class DST, bool ALLOW_FRACTION = true>
void StringToIntegralKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, DST>(args.data[0], result, args.size(), [](string_t s) -> optional<DST> {
		int64_t value;
		if (!ParseSparkIntegral(s, value, ALLOW_FRACTION) || value > int64_t(NumericLimits<DST>::Maximum()) ||
		    value < int64_t(NumericLimits<DST>::Minimum())) {
			return optional<DST>();
		}
		return DST(value);
	});
}

//! `exact`: ANSI mode, where "1.5" is not an integer
ScalarFunction StringToIntegralFunction(const LogicalType &target, bool exact = false) {
	scalar_function_t fn;
	switch (target.id()) {
	case LogicalTypeId::TINYINT:
		fn = exact ? StringToIntegralKernel<int8_t, false> : StringToIntegralKernel<int8_t>;
		break;
	case LogicalTypeId::SMALLINT:
		fn = exact ? StringToIntegralKernel<int16_t, false> : StringToIntegralKernel<int16_t>;
		break;
	case LogicalTypeId::INTEGER:
		fn = exact ? StringToIntegralKernel<int32_t, false> : StringToIntegralKernel<int32_t>;
		break;
	default:
		fn = exact ? StringToIntegralKernel<int64_t, false> : StringToIntegralKernel<int64_t>;
		break;
	}
	return ScalarFunction(Identifier("spark_string_to_integral"), {LogicalType::VARCHAR}, target, fn);
}

void StringToBooleanKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, bool>(args.data[0], result, args.size(), [](string_t s) -> optional<bool> {
		auto v = StringUtil::Lower(TrimView(s).GetString());
		if (v == "t" || v == "true" || v == "y" || v == "yes" || v == "1") {
			return true;
		}
		if (v == "f" || v == "false" || v == "n" || v == "no" || v == "0") {
			return false;
		}
		return optional<bool>();
	});
}

//! Spark's DateTimeUtils.stringToDate: yyyy, yyyy-[m]m, yyyy-[m]m-[d]d, followed by ' ' or 'T' and anything
bool ParseSparkDate(string_t input, date_t &result) {
	auto s = TrimView(input);
	auto str = s.GetString();
	int32_t segments[3] = {1, 1, 1};
	idx_t segment = 0;
	idx_t digits = 0;
	int64_t current = 0;
	idx_t i = 0;
	bool negative = false;
	if (!str.empty() && (str[0] == '-' || str[0] == '+')) {
		negative = str[0] == '-';
		i++;
	}
	// a year has 4 to 7 digits, a month or day 1 or 2
	auto valid_digits = [](idx_t segment, idx_t digits) {
		return segment == 0 ? digits >= 4 && digits <= 7 : digits > 0 && digits <= 2;
	};
	for (; i < str.size(); i++) {
		char c = str[i];
		if (c == ' ' || c == 'T') {
			break;
		}
		if (segment < 2 && c == '-') {
			if (!valid_digits(segment, digits)) {
				return false;
			}
			segments[segment] = int32_t(current);
			segment++;
			current = 0;
			digits = 0;
			continue;
		}
		if (c < '0' || c > '9') {
			return false;
		}
		current = current * 10 + (c - '0');
		digits++;
		if (digits > 7) {
			return false;
		}
	}
	if (!valid_digits(segment, digits)) {
		return false;
	}
	if (segment < 2 && i < str.size()) {
		return false; // 'yyyy' and 'yyyy-[m]m' must be the whole input
	}
	segments[segment] = int32_t(current);
	int32_t year = negative ? -segments[0] : segments[0];
	if (!Date::IsValid(year, segments[1], segments[2])) {
		return false;
	}
	result = Date::FromDate(year, segments[1], segments[2]);
	return true;
}

template <bool ANSI>
void StringToDateKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, date_t>(args.data[0], result, args.size(), [](string_t s) -> optional<date_t> {
		date_t d;
		if (!ParseSparkDate(s, d)) {
			if (ANSI) {
				throw ConversionException("[CAST_INVALID_INPUT] Cannot cast '%s' to DATE.", s.GetString());
			}
			return optional<date_t>();
		}
		return d;
	});
}

//! Spark's string -> timestamp: DuckDB's parser first, then Spark's lenient forms that DuckDB rejects:
//! 'yyyy', 'yyyy-[m]m', 'yyyy-[m]m-[d]d' with an optional ' ' / 'T' and time part
bool ParseSparkTimestamp(const string &trimmed, timestamp_t &out) {
	if (trimmed.empty() || trimmed.substr(0, trimmed.find_first_of(" T")).find('/') != string::npos) {
		return false; // DuckDB reads yyyy/mm/dd; Spark's date separator is '-' only
	}
	{
		// DuckDB reads hour 24 as the next midnight; Spark's hours stop at 23
		auto sep = trimmed.find_first_of(" T");
		if (sep != string::npos && trimmed.compare(sep + 1, 2, "24") == 0 &&
		    (sep + 3 == trimmed.size() || trimmed[sep + 3] < '0' || trimmed[sep + 3] > '9')) {
			return false;
		}
	}
	{
		// a zone designator (`Z`, `+05:30`) is applied: the result is then the instant as a naive UTC timestamp, which
		// the cast's bound expression converts to the session zone (see StringZoneKind); a zone name is left unapplied
		bool has_offset = false;
		string_t tz("", 0);
		if (Timestamp::TryConvertTimestampTZ(trimmed.c_str(), trimmed.size(), out, true, has_offset, tz) ==
		    TimestampCastResult::SUCCESS) {
			// DuckDB's 'infinity' / '-infinity' are not Spark timestamps
			return out != timestamp_t::infinity() && out != timestamp_t::ninfinity();
		}
	}
	auto sep = trimmed.find_first_of(" T");
	auto date_part = sep == string::npos ? trimmed : trimmed.substr(0, sep);
	date_t date;
	if (!ParseSparkDate(string_t(date_part.c_str(), UnsafeNumericCast<uint32_t>(date_part.size())), date)) {
		return false;
	}
	dtime_t time(0);
	if (sep != string::npos && sep + 1 == trimmed.size() && trimmed[sep] == 'T') {
		return false; // 'yyyy-mm-ddT' needs a time (a date accepts it)
	}
	if (sep != string::npos && sep + 1 < trimmed.size()) {
		// [h]h[:[m]m[:[s]s[.fraction]]]: Spark's segments, fractions beyond microseconds are dropped
		auto time_part = trimmed.substr(sep + 1);
		int32_t parts[3] = {0, 0, 0};
		idx_t part = 0, digits = 0, pos = 0;
		for (; pos < time_part.size(); pos++) {
			char c = time_part[pos];
			if (c == ':' && part < 2 && digits > 0) {
				part++;
				digits = 0;
				continue;
			}
			if (c < '0' || c > '9' || digits == 2) {
				break;
			}
			parts[part] = parts[part] * 10 + (c - '0');
			digits++;
		}
		if (digits == 0) {
			return false;
		}
		int32_t micros = 0;
		if (part == 2 && pos < time_part.size() && time_part[pos] == '.') {
			pos++;
			idx_t fraction_digits = 0;
			for (; pos < time_part.size() && time_part[pos] >= '0' && time_part[pos] <= '9'; pos++) {
				if (fraction_digits < 6) {
					micros = micros * 10 + (time_part[pos] - '0');
				}
				fraction_digits++;
			}
			if (fraction_digits == 0) {
				return false;
			}
			for (; fraction_digits < 6; fraction_digits++) {
				micros *= 10;
			}
		}
		if (pos != time_part.size() || parts[0] > 23 || parts[1] > 59 || parts[2] > 59) {
			return false;
		}
		time = Time::FromTime(parts[0], parts[1], parts[2], micros);
	}
	return Timestamp::TryFromDatetime(date, time, out);
}

//! 0: no zone designator in the string, 1: an offset (`Z`, `+05:30`; the parsed value is then a UTC instant),
//! 2: a zone name (`America/New_York`; the parsed value is the wall clock time in that zone)
int32_t StringZoneKind(const string &trimmed, string &name) {
	bool has_offset = false;
	string_t tz("", 0);
	timestamp_t ts;
	if (Timestamp::TryConvertTimestampTZ(trimmed.c_str(), trimmed.size(), ts, true, has_offset, tz) !=
	    TimestampCastResult::SUCCESS) {
		return 0;
	}
	if (tz.GetSize() > 0) {
		name = tz.GetString();
		return 2;
	}
	return has_offset ? 1 : 0;
}

void StringZoneKindKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, int32_t>(args.data[0], result, args.size(), [](string_t s) {
		auto str = s.GetString();
		StringUtil::Trim(str);
		string name;
		return StringZoneKind(str, name);
	});
}

void StringZoneNameKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		auto str = s.GetString();
		StringUtil::Trim(str);
		string name;
		StringZoneKind(str, name);
		return StringVector::AddString(result, name);
	});
}

//! SpecialDatetimeValues validates a suffix with getZoneId but never uses its offset or rules.
bool SparkTimestampZoneIsValid(const string &zone, bool special_word) {
	static const unordered_set<string> fixed = {"Z",   "UTC", "UT",  "GMT", "EST", "MST", "HST", "ACT", "AET", "AGT",
	                                            "ART", "AST", "BET", "BST", "CAT", "CNT", "CST", "CTT", "EAT", "ECT",
	                                            "IET", "IST", "JST", "MIT", "NET", "NST", "PLT", "PNT", "PRT", "PST",
	                                            "SST", "VST"};
	if (fixed.count(zone)) {
		return true;
	}
	string canonical;
	switch (SparkParseZoneOffset(zone, canonical)) {
	case ZoneOffsetForm::VALID:
		return true;
	case ZoneOffsetForm::INVALID:
		return false;
	default:
		return SparkIsRegionZoneId(zone, special_word);
	}
}

void StringWithoutNtzZoneKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) -> optional<string_t> {
		auto str = s.GetString();
		StringUtil::Trim(str);
		auto sep = str.find_first_of(" T");
		if (sep == string::npos) {
			return s;
		}
		idx_t end = sep + 1, colons = 0;
		for (; end < str.size(); end++) {
			char c = str[end];
			if (c == ':') {
				colons++;
			} else if (!((c >= '0' && c <= '9') || c == '.')) {
				break;
			}
		}
		idx_t zone_start = end;
		while (zone_start < str.size() && StringUtil::CharacterIsSpace(str[zone_start])) {
			zone_start++;
		}
		if (zone_start == str.size()) {
			return s;
		}
		if (colons < 2 || !SparkTimestampZoneIsValid(str.substr(zone_start), false)) {
			return optional<string_t>();
		}
		return StringVector::AddString(result, str.substr(0, end));
	});
}

void StringToTimestampKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, timestamp_t>(args.data[0], result, args.size(),
	                                              [](string_t s) -> optional<timestamp_t> {
		                                              timestamp_t ts;
		                                              auto str = s.GetString();
		                                              StringUtil::Trim(str);
		                                              if (!ParseSparkTimestamp(str, ts)) {
			                                              return optional<timestamp_t>();
		                                              }
		                                              return ts;
	                                              });
}

//! A timestamp text as Spark's parseTimestampString reads it: `[+-]yyyy*[-[m]m[-[d]d[( |T)time]]]`, or a time without a
//! date (`[h]h:[m]m...` or `T[h]h...`); the time is `[h]h[:[m]m[:[s]s[.[fraction]]]]`, and a zone (the rest of the text)
//! may only follow the seconds or their fraction ('10:00-08', '2024-01-01 10:00 UTC' are not timestamps)
struct SparkTimestampShape {
	bool just_time = false;
	//! where the time starts (after the date's separator, or after a leading 'T'); 0 when there is no time
	idx_t time_start = 0;
	int64_t segments[6] = {1, 1, 1, 0, 0, 0};
	//! the digits of the fraction, at most 6 (Spark drops the others)
	string fraction;
	bool has_zone = false;
	idx_t zone_start = 0;
};

//! false: Spark's parse rejects the (trimmed, non-empty) text
bool ScanSparkTimestamp(const char *bytes, idx_t size, SparkTimestampShape &out) {
	auto valid_digits = [](idx_t segment, idx_t digits) {
		return segment == 6 || (segment == 0 && digits >= 4 && digits <= 6) ||
		       (segment != 0 && segment != 6 && digits > 0 && digits <= 2);
	};
	idx_t i = 0, j = 0, digits = 0;
	int64_t value = 0;
	bool sign = bytes[0] == '-' || bytes[0] == '+';
	if (sign) {
		j = 1;
	}
	auto end_segment = [&](idx_t segment) {
		if (!valid_digits(segment, digits)) {
			return false;
		}
		if (segment < 6) {
			out.segments[segment] = value;
		}
		value = 0;
		digits = 0;
		return true;
	};
	for (; j < size; j++) {
		auto b = bytes[j];
		if (b >= '0' && b <= '9') {
			if (i == 6) {
				if (out.fraction.size() < 6) {
					out.fraction += b;
				}
			} else if (digits < 9) {
				value = value * 10 + (b - '0');
			}
			digits++;
			continue;
		}
		if (j == 0 && b == 'T') {
			out.just_time = true;
			out.time_start = 1;
			i += 3;
		} else if (i < 2) {
			if (b == '-') {
				if (!end_segment(i)) {
					return false;
				}
				i++;
			} else if (i == 0 && b == ':' && !sign) {
				out.just_time = true;
				if (!end_segment(3)) {
					return false;
				}
				i = 4;
			} else {
				return false;
			}
		} else if (i == 2) {
			if ((b != ' ' && b != 'T') || !end_segment(2)) {
				return false;
			}
			out.time_start = j + 1;
			i++;
		} else if (i == 3 || i == 4) {
			if (b != ':' || !end_segment(i)) {
				return false;
			}
			i++;
		} else if (i == 5 || i == 6) {
			if (!end_segment(i)) {
				return false;
			}
			if (b == '.' && i == 5) {
				i++;
			} else {
				out.has_zone = true;
				out.zone_start = j;
				return true;
			}
		} else {
			return false;
		}
	}
	return end_segment(i);
}

//! A zone text of a timestamp string as Spark's getZoneId reads it (ZoneId.of with SHORT_IDS): an offset as the suffix
//! `+hh:mm[:ss]` (with its seconds east in `offset`), or a region id in `name`. false: ZoneId.of rejects it
bool ResolveSparkStringZone(const string &zone, string &suffix, int64_t &offset, string &name) {
	if (zone == "Z") {
		suffix = "+00:00";
		offset = 0;
		return true;
	}
	if ((zone.size() == 5 || (zone.size() == 6 && zone[3] == ':')) && (zone[0] == '+' || zone[0] == '-')) {
		const auto m = zone.size() - 2;
		auto digit = [](char c) { return c >= '0' && c <= '9'; };
		if (digit(zone[1]) && digit(zone[2]) && digit(zone[m]) && digit(zone[m + 1])) {
			int hours = (zone[1] - '0') * 10 + (zone[2] - '0');
			int minutes = (zone[m] - '0') * 10 + (zone[m + 1] - '0');
			if (minutes >= 60 || hours > 18 || (hours == 18 && minutes != 0)) {
				return false;
			}
			offset = (hours * 3600 + minutes * 60) * (zone[0] == '-' ? -1 : 1);
			suffix = zone;
			if (m == 3) {
				suffix.insert(3, ":");
			}
			return true;
		}
	}
	string canonical;
	{
		switch (SparkParseZoneOffset(zone, canonical)) {
		case ZoneOffsetForm::INVALID:
			return false;
		case ZoneOffsetForm::VALID:
			break;
		default: {
			auto mapped = SparkNormalizeTimeZone(zone);
			if (StringUtil::StartsWith(mapped, "GMT+") || StringUtil::StartsWith(mapped, "GMT-")) {
				canonical = mapped;
			} else if (!mapped.empty()) {
				name = mapped;
				return true;
			} else if (SparkIsRegionZoneId(zone)) {
				name = zone;
				return true;
			} else {
				return false;
			}
		}
		}
	}
	// GMT+hh:mm[:ss]
	suffix = canonical.substr(3);
	auto number = [&](idx_t at) {
		return int64_t((suffix[at] - '0') * 10 + (suffix[at + 1] - '0'));
	};
	offset = number(1) * 3600 + number(4) * 60 + (suffix.size() > 6 ? number(7) : 0);
	if (suffix[0] == '-') {
		offset = -offset;
	}
	return true;
}

//! Spark's stringToTimestamp reads the text with its own segment rules (see ScanSparkTimestamp): a text it rejects is
//! NULL here, a text with a zone gets it in a form the parse below reads (`+hh:mm[:ss]`, or ` Region/Id`), and a time
//! without a date takes today's date in the zone of the text, else in the session zone (`zone`). Any other text is
//! returned as it is. Today is the date of the statement's start (as current_date())
void StringTodayTimeKernel(ClientContext &context, const string &zone, DataChunk &args, Vector &result) {
	auto now = MetaTransaction::Get(context).start_timestamp;
	unordered_map<string, string> dates;
	auto date_in = [&](const string &name, string &date) {
		auto found = dates.find(name);
		if (found == dates.end()) {
			string text;
			try {
				Builder b(context);
				auto wall = b.Call("timezone", b.Constant(Value(name)), b.Constant(Value::TIMESTAMPTZ(timestamp_tz_t(now))));
				auto value = ExpressionExecutor::EvaluateScalar(context, *wall);
				if (!value.IsNull()) {
					text = value.DefaultCastAs(LogicalType::DATE).ToString();
				}
			} catch (std::exception &) {
			}
			found = dates.emplace(name, text).first;
		}
		date = found->second;
		return !date.empty();
	};
	// the other texts are the input strings
	StringVector::AddHeapReference(result, args.data[0]);
	UnaryExecutor::Execute<string_t, string_t>(
	    args.data[0], result, args.size(), [&](string_t input) -> optional<string_t> {
		    auto data = input.GetData();
		    idx_t start = 0, end = input.GetSize();
		    while (start < end && StringUtil::CharacterIsSpace(data[start])) {
			    start++;
		    }
		    while (end > start && StringUtil::CharacterIsSpace(data[end - 1])) {
			    end--;
		    }
		    if (start == end) {
			    return input;
		    }
		    SparkTimestampShape shape;
		    if (!ScanSparkTimestamp(data + start, end - start, shape)) {
			    return optional<string_t>();
		    }
		    if (!shape.just_time && !shape.has_zone) {
			    return input;
		    }
		    auto &seg = shape.segments;
		    if (seg[3] > 23 || seg[4] > 59 || seg[5] > 59) {
			    return optional<string_t>();
		    }
		    string suffix, name, date;
		    int64_t offset = 0;
		    if (shape.has_zone) {
			    auto zone_text = string(data + start + shape.zone_start, end - start - shape.zone_start);
			    StringUtil::Trim(zone_text);
			    if (!ResolveSparkStringZone(zone_text, suffix, offset, name)) {
				    return optional<string_t>();
			    }
			    // The scanner already checked each segment. Reuse an already padded clock rather
			    // than formatting the same fields (including the fraction) again.
			    auto time_length = shape.zone_start - shape.time_start;
			    auto expected = 8 + (shape.fraction.empty() ? 0 : 1 + shape.fraction.size());
			    if (!shape.just_time && data[start] != '+' && data[start + shape.time_start - 1] == ' ' &&
			        time_length == expected && data[start + shape.time_start + 2] == ':' &&
			        data[start + shape.time_start + 5] == ':' &&
			        data[start + shape.time_start + 7] >= '0' && data[start + shape.time_start + 7] <= '9' &&
			        (expected == 8 || data[start + shape.time_start + 8] == '.')) {
				    auto text = string(data + start, shape.zone_start);
				    if (!name.empty()) {
					    text += " ";
					    text += name;
				    } else {
					    text += suffix;
				    }
				    return StringVector::AddString(result, text);
			    }
		    }
		    if (!shape.just_time) {
			    // a '+' year sign is the default (the parse below reads a zone after an unsigned year only)
			    auto sign = data[start] == '+' ? idx_t(1) : idx_t(0);
			    date = string(data + start + sign, shape.time_start - 1 - sign);
		    } else if (!suffix.empty()) {
			    date = Date::ToString(Timestamp::GetDate(timestamp_t(now.value + offset * Interval::MICROS_PER_SEC)));
		    } else if (!date_in(name.empty() ? zone : name, date)) {
			    return input;
		    }
		    char time[32];
		    snprintf(time, sizeof(time), " %02d:%02d:%02d", int(seg[3]), int(seg[4]), int(seg[5]));
		    auto text = date + time;
		    if (!shape.fraction.empty()) {
			    text += "." + shape.fraction;
		    }
		    text += name.empty() ? suffix : " " + name;
		    return StringVector::AddString(result, text);
	    });
}

void StringToBlobKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t s) {
		return StringVector::AddStringOrBlob(result, s);
	});
}

//! CAST(<integral> AS BINARY): the big-endian two's complement bytes of the value (1, 2, 4 or 8 bytes)
template <class T>
void IntegralToBlobKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, string_t>(args.data[0], result, args.size(), [&](T v) {
		auto u = typename std::make_unsigned<T>::type(v);
		char bytes[sizeof(T)];
		for (idx_t i = 0; i < sizeof(T); i++) {
			bytes[sizeof(T) - 1 - i] = char(u & 0xFF);
			u = decltype(u)(u >> 8);
		}
		return StringVector::AddStringOrBlob(result, string_t(bytes, uint32_t(sizeof(T))));
	});
}

ScalarFunction IntegralToBlobFunction(const LogicalType &source) {
	scalar_function_t fn;
	switch (source.id()) {
	case LogicalTypeId::TINYINT:
		fn = IntegralToBlobKernel<int8_t>;
		break;
	case LogicalTypeId::SMALLINT:
		fn = IntegralToBlobKernel<int16_t>;
		break;
	case LogicalTypeId::INTEGER:
		fn = IntegralToBlobKernel<int32_t>;
		break;
	default:
		fn = IntegralToBlobKernel<int64_t>;
		break;
	}
	return ScalarFunction(Identifier("spark_integral_to_binary"), {source}, LogicalType::BLOB, fn);
}

//! The low 64 bits of an integer, like Java's BigDecimal.longValue (Spark's Decimal.toLong)
void HugeintLowBitsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<hugeint_t, int64_t>(args.data[0], result, args.size(),
	                                           [](hugeint_t h) { return int64_t(h.lower); });
}

//===----------------------------------------------------------------------===//
// Spark value -> string (Cast to STRING)
//===----------------------------------------------------------------------===//

//! Java's Double.toString / Float.toString into `out` (at least 48 bytes); returns the length
template <class T>
idx_t JavaFloatingToChars(T value, char *out) {
	auto put = [&](const char *text) {
		idx_t n = idx_t(strlen(text));
		memcpy(out, text, n);
		return n;
	};
	if (std::isnan(value)) {
		return put("NaN");
	}
	if (std::isinf(value)) {
		return put(value > 0 ? "Infinity" : "-Infinity");
	}
	if (value == 0) {
		return put(std::signbit(value) ? "-0.0" : "0.0");
	}
	bool negative = std::signbit(value);
	char digits[32];
	int exponent;
	auto nd = JavaDigits(value, digits, exponent);
	idx_t n = 0;
	if (negative) {
		out[n++] = '-';
	}
	double magnitude = std::fabs(double(value));
	if (magnitude >= 1e-3 && magnitude < 1e7) {
		if (exponent >= 0) {
			idx_t int_digits = idx_t(exponent) + 1;
			for (idx_t i = 0; i < int_digits; i++) {
				out[n++] = i < nd ? digits[i] : '0';
			}
			out[n++] = '.';
			if (nd > int_digits) {
				memcpy(out + n, digits + int_digits, nd - int_digits);
				n += nd - int_digits;
			} else {
				out[n++] = '0';
			}
		} else {
			out[n++] = '0';
			out[n++] = '.';
			for (int i = 0; i < -exponent - 1; i++) {
				out[n++] = '0';
			}
			memcpy(out + n, digits, nd);
			n += nd;
		}
	} else {
		out[n++] = digits[0];
		out[n++] = '.';
		if (nd > 1) {
			memcpy(out + n, digits + 1, nd - 1);
			n += nd - 1;
		} else {
			out[n++] = '0';
		}
		out[n++] = 'E';
		auto exp_text = std::to_chars(out + n, out + n + 8, exponent);
		n = idx_t(exp_text.ptr - out);
	}
	return n;
}

template <class T>
string JavaFloatingToString(T value) {
	char buffer[64];
	return string(buffer, JavaFloatingToChars(value, buffer));
}

string SparkValueToString(const Value &value, bool nested, bool plain_decimal = false, bool legacy = false);
string CalendarIntervalString(const interval_t &iv);

//! java.time.LocalDate.toString(): a year beyond 9999 has a '+', a year before 1 AD is negative ('-0001')
string SparkDateString(date_t date) {
	if (!date.IsFinite()) {
		return Date::ToString(date);
	}
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	if (year >= 1 && year <= 9999) {
		return Date::ToString(date);
	}
	return StringUtil::Format("%s%04d-%02d-%02d", year < 0 ? "-" : year > 9999 ? "+" : "", year < 0 ? -year : year,
	                          month, day);
}

} // namespace

string SparkTypeSQL(const LogicalType &type) {
	return SparkTypeSQLImpl(type);
}

bool SparkReadDateText(const string &text, date_t &result) {
	return ParseSparkDate(string_t(text), result);
}

//! the Spark string of a scalar value (used by to_json)
string SparkScalarString(const Value &value) {
	return SparkValueToString(value, true);
}

string SparkDecimalString(hugeint_t unscaled, idx_t scale, bool plain) {
	// java.math.BigDecimal.toString(): plain unless the adjusted exponent (digits - 1 - scale) is below -6, then
	// scientific with one digit before the point (1E-7, 1.0E-7, 0E-10); toPlainString() is always plain
	bool negative = unscaled < hugeint_t(0);
	auto digits = (negative ? -unscaled : unscaled).ToString();
	auto adjusted = int64_t(digits.size()) - 1 - int64_t(scale);
	string text;
	if (scale == 0) {
		text = digits;
	} else if (plain || adjusted >= -6) {
		if (digits.size() <= scale) {
			digits = string(scale - digits.size() + 1, '0') + digits;
		}
		text = digits.substr(0, digits.size() - scale) + "." + digits.substr(digits.size() - scale);
	} else {
		text = digits.substr(0, 1) + (digits.size() > 1 ? "." + digits.substr(1) : "") + "E" + to_string(adjusted);
	}
	return negative ? "-" + text : text;
}

string SparkDecimalString(const Value &value, bool plain) {
	auto &type = value.type();
	auto scale = idx_t(DecimalType::GetScale(type));
	switch (type.InternalType()) {
	case PhysicalType::INT16:
		return SparkDecimalString(hugeint_t(value.GetValueUnsafe<int16_t>()), scale, plain);
	case PhysicalType::INT32:
		return SparkDecimalString(hugeint_t(value.GetValueUnsafe<int32_t>()), scale, plain);
	case PhysicalType::INT64:
		return SparkDecimalString(hugeint_t(value.GetValueUnsafe<int64_t>()), scale, plain);
	default:
		return SparkDecimalString(value.GetValueUnsafe<hugeint_t>(), scale, plain);
	}
}

namespace {

//! Bytes as UTF-8 text, each malformed sequence replaced by U+FFFD (like Java's new String(bytes, UTF_8))
string Utf8Lossy(const string &bytes) {
	string out;
	auto data = reinterpret_cast<const utf8proc_uint8_t *>(bytes.data());
	utf8proc_ssize_t pos = 0, len = utf8proc_ssize_t(bytes.size());
	while (pos < len) {
		utf8proc_int32_t cp;
		auto n = utf8proc_iterate(data + pos, len - pos, &cp);
		if (n <= 0) {
			out += "\xEF\xBF\xBD";
			pos++;
			continue;
		}
		out.append(bytes, size_t(pos), size_t(n));
		pos += n;
	}
	return out;
}

//! BigDecimal.valueOf(micros, 6).stripTrailingZeros().toPlainString() of a non-negative number of microseconds
string PlainSeconds(int64_t micros) {
	string seconds = std::to_string(micros / Interval::MICROS_PER_SEC);
	auto fraction = micros % Interval::MICROS_PER_SEC;
	if (fraction != 0) {
		string digits = std::to_string(fraction);
		digits = string(6 - digits.size(), '0') + digits;
		while (!digits.empty() && digits.back() == '0') {
			digits.pop_back();
		}
		seconds += "." + digits;
	}
	return seconds;
}

//! Spark's ANSI style of a year-month / day-time interval of the range `start`..`end` (0 YEAR .. 5 SECOND):
//! IntervalUtils.toYearMonthIntervalString / toDayTimeIntervalString, e.g. INTERVAL '-1-2' YEAR TO MONTH,
//! INTERVAL '1 02:03:04.5' DAY TO SECOND
string AnsiIntervalString(const interval_t &iv, int start, int end) {
	static const char *FIELDS[] = {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"};
	string range = start == end ? string(FIELDS[start]) : string(FIELDS[start]) + " TO " + FIELDS[end];
	if (start < 2) {
		int64_t months = iv.months;
		string sign = months < 0 ? "-" : "";
		int64_t magnitude = months < 0 ? -months : months;
		string year = sign + std::to_string(magnitude / 12);
		string body;
		if (start != end) {
			body = year + "-" + std::to_string(magnitude % 12);
		} else {
			body = start == 0 ? year : std::to_string(months);
		}
		return "INTERVAL '" + body + "' " + range;
	}
	int64_t micros = int64_t(iv.days) * Interval::MICROS_PER_DAY + iv.micros;
	string out = micros < 0 ? "-" : "";
	// the magnitude as unsigned: Long.MinValue microseconds (INTERVAL '-2562047788:00:54.775808' HOUR TO SECOND) has
	// no positive int64
	uint64_t magnitude = micros < 0 ? uint64_t(0) - uint64_t(micros) : uint64_t(micros);
	auto leading = int64_t(magnitude / (start == 2   ? uint64_t(Interval::MICROS_PER_DAY)
	                                    : start == 3 ? uint64_t(Interval::MICROS_PER_HOUR)
	                                    : start == 4 ? uint64_t(Interval::MICROS_PER_MINUTE)
	                                                 : uint64_t(1)));
	int64_t rest = start == 5 ? int64_t(magnitude)
	                          : int64_t(magnitude % (start == 2   ? uint64_t(Interval::MICROS_PER_DAY)
	                                                 : start == 3 ? uint64_t(Interval::MICROS_PER_HOUR)
	                                                              : uint64_t(Interval::MICROS_PER_MINUTE)));
	auto two = [](int64_t value) {
		return value < 10 ? "0" + std::to_string(value) : std::to_string(value);
	};
	auto seconds = [](int64_t value) {
		return string(value < 10 * Interval::MICROS_PER_SEC ? "0" : "") + PlainSeconds(value);
	};
	switch (start) {
	case 2:
		out += std::to_string(leading);
		break;
	case 3:
		out += two(leading);
		break;
	case 4:
		out += two(leading);
		break;
	default:
		out += seconds(rest);
		break;
	}
	if (start < 3 && 3 <= end) {
		out += " " + two(rest / Interval::MICROS_PER_HOUR);
		rest %= Interval::MICROS_PER_HOUR;
	}
	if (start < 4 && 4 <= end) {
		out += ":" + two(rest / Interval::MICROS_PER_MINUTE);
		rest %= Interval::MICROS_PER_MINUTE;
	}
	if (start < 5 && 5 <= end) {
		out += ":" + seconds(rest);
	}
	return "INTERVAL '" + out + "' " + range;
}

struct IntervalRangeCastData : public BoundCastData {
	IntervalRangeCastData(int start, int end) : start(start), end(end) {
	}
	int start, end;
	unique_ptr<BoundCastData> Copy() const override {
		return make_uniq<IntervalRangeCastData>(start, end);
	}
};

//! An interval range alias -> VARCHAR where DuckDB converts implicitly (UNION / CASE / array with a string, ...): Spark's
//! ANSI style (INTERVAL '1-2' YEAR TO MONTH), as the dialect's explicit CAST writes it
bool IntervalRangeToVarcharCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto &data = parameters.cast_data->Cast<IntervalRangeCastData>();
	UnaryExecutor::Execute<interval_t, string_t>(source, result, count, [&](interval_t value) {
		return StringVector::AddString(result, AnsiIntervalString(value, data.start, data.end));
	});
	return true;
}

string SparkValueToString(const Value &value, bool nested, bool plain_decimal, bool legacy) {
	if (value.IsNull()) {
		return "null";
	}
	auto &type = value.type();
	// spark.sql.legacy.castComplexTypesToString.enabled: maps and structs in [], a NULL element or value omitted
	auto element = [&](const Value &child, bool first) {
		if (child.IsNull()) {
			return legacy ? string() : string(first ? "null" : " null");
		}
		return (first ? "" : " ") + SparkValueToString(child, true, plain_decimal, legacy);
	};
	// an unnamed struct (TUPLE, an INSERT's named_struct) renders like a STRUCT
	switch (StructType::IsStruct(type.id()) ? LogicalTypeId::STRUCT : type.id()) {
	case LogicalTypeId::DECIMAL:
		return SparkDecimalString(value, plain_decimal);
	case LogicalTypeId::DOUBLE:
		return JavaFloatingToString(value.GetValue<double>());
	case LogicalTypeId::FLOAT:
		return JavaFloatingToString(value.GetValue<float>());
	case LogicalTypeId::BOOLEAN:
		return value.GetValue<bool>() ? "true" : "false";
	case LogicalTypeId::BLOB:
		return Utf8Lossy(StringValue::Get(value));
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY: {
		auto &children = ListValue::GetChildren(value);
		string result = "[";
		for (idx_t i = 0; i < children.size(); i++) {
			result += (i > 0 ? "," : "") + element(children[i], i == 0);
		}
		return result + "]";
	}
	case LogicalTypeId::MAP: {
		auto &children = ListValue::GetChildren(value);
		string result = legacy ? "[" : "{";
		for (idx_t i = 0; i < children.size(); i++) {
			if (i > 0) {
				result += ", ";
			}
			auto &kv = StructValue::GetChildren(children[i]);
			result += SparkValueToString(kv[0], true, plain_decimal, legacy) + " ->" + element(kv[1], false);
		}
		return result + (legacy ? "]" : "}");
	}
	case LogicalTypeId::STRUCT: {
		auto &children = StructValue::GetChildren(value);
		string result = legacy ? "[" : "{";
		for (idx_t i = 0; i < children.size(); i++) {
			result += (i > 0 ? "," : "") + element(children[i], i == 0);
		}
		return result + (legacy ? "]" : "}");
	}
	case LogicalTypeId::INTERVAL: {
		int start, end;
		if (SparkIntervalRange(type, start, end)) {
			return AnsiIntervalString(value.GetValue<interval_t>(), start, end);
		}
		if (IsCalendarInterval(type)) {
			// CalendarInterval.toString: 1 months 2 days 3 hours
			return CalendarIntervalString(value.GetValue<interval_t>());
		}
		return value.ToString();
	}
	case LogicalTypeId::DATE:
		return SparkDateString(value.GetValue<date_t>());
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ: {
		auto ts = value.GetValue<timestamp_t>();
		date_t date;
		dtime_t time;
		Timestamp::Convert(ts, date, time);
		int32_t hour, minute, second, micros;
		Time::Convert(time, hour, minute, second, micros);
		auto result = SparkDateString(date) + StringUtil::Format(" %02d:%02d:%02d", hour, minute, second);
		if (micros > 0) {
			auto frac = StringUtil::Format("%06d", micros);
			while (!frac.empty() && frac.back() == '0') {
				frac.pop_back();
			}
			result += "." + frac;
		}
		return result;
	}
	default:
		return value.ToString();
	}
}

template <class T>
void DecimalToStringKernel(DataChunk &args, Vector &result, bool plain) {
	auto scale = idx_t(DecimalType::GetScale(args.data[0].GetType()));
	UnaryExecutor::Execute<T, string_t>(args.data[0], result, args.size(), [&](T v) {
		return StringVector::AddString(result, SparkDecimalString(hugeint_t(v), scale, plain));
	});
}

//! CAST(x AS STRING) and the implicit casts to STRING: Spark's Cast renders a decimal with BigDecimal.toString(), or
//! toPlainString() under spark.sql.ansi.enabled=true (`plain`)
void ToStringKernel(DataChunk &args, ExpressionState &, Vector &result, bool plain, bool legacy) {
	auto &input = args.data[0];
	auto count = args.size();
	if (input.GetType().id() == LogicalTypeId::DECIMAL) {
		switch (input.GetType().InternalType()) {
		case PhysicalType::INT16:
			return DecimalToStringKernel<int16_t>(args, result, plain);
		case PhysicalType::INT32:
			return DecimalToStringKernel<int32_t>(args, result, plain);
		case PhysicalType::INT64:
			return DecimalToStringKernel<int64_t>(args, result, plain);
		default:
			return DecimalToStringKernel<hugeint_t>(args, result, plain);
		}
	}
	if (input.GetType().id() == LogicalTypeId::DOUBLE) {
		UnaryExecutor::Execute<double, string_t>(input, result, count, [&](double d) {
			char buffer[64];
			auto n = JavaFloatingToChars(d, buffer);
			return StringVector::AddString(result, buffer, n);
		});
		return;
	}
	if (input.GetType().id() == LogicalTypeId::DATE) {
		UnaryExecutor::Execute<date_t, string_t>(input, result, count, [&](date_t d) {
			return StringVector::AddString(result, SparkDateString(d));
		});
		return;
	}
	if (input.GetType().id() == LogicalTypeId::FLOAT) {
		UnaryExecutor::Execute<float, string_t>(input, result, count, [&](float d) {
			char buffer[64];
			auto n = JavaFloatingToChars(d, buffer);
			return StringVector::AddString(result, buffer, n);
		});
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto data = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t i = 0; i < count; i++) {
		auto value = input.GetValue(i);
		if (value.IsNull()) {
			FlatVector::ValidityMutable(result).SetInvalid(i);
			continue;
		}
		data[i] = StringVector::AddString(result, SparkValueToString(value, false, plain, legacy));
	}
	if (count == 1 && input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

ExprP ToSparkString(Builder &b, ExprP e, bool plain);

ExprP ToSparkString(Builder &b, ExprP e) {
	return ToSparkString(b, std::move(e), AnsiEnabled(b.context));
}

//! CalendarInterval.toString: '1 years 2 months 25 days 5 hours 6 minutes 7.008009 seconds', each part with its own
//! sign, '0 seconds' for zero
string CalendarIntervalString(const interval_t &iv) {
	if (iv.months == 0 && iv.days == 0 && iv.micros == 0) {
		return "0 seconds";
	}
	string out;
	auto add = [&](int64_t value, const char *unit) {
		if (value != 0) {
			out += (out.empty() ? "" : " ") + std::to_string(value) + " " + unit;
		}
	};
	add(iv.months / 12, "years");
	add(iv.months % 12, "months");
	add(iv.days, "days");
	auto rest = iv.micros;
	add(rest / Interval::MICROS_PER_HOUR, "hours");
	rest %= Interval::MICROS_PER_HOUR;
	add(rest / Interval::MICROS_PER_MINUTE, "minutes");
	rest %= Interval::MICROS_PER_MINUTE;
	if (rest != 0) {
		// BigDecimal.valueOf(rest, 6).stripTrailingZeros().toPlainString()
		auto magnitude = rest < 0 ? -rest : rest;
		string seconds = std::to_string(magnitude / Interval::MICROS_PER_SEC);
		auto fraction = magnitude % Interval::MICROS_PER_SEC;
		if (fraction != 0) {
			string digits = std::to_string(fraction);
			digits = string(6 - digits.size(), '0') + digits;
			while (!digits.empty() && digits.back() == '0') {
				digits.pop_back();
			}
			seconds += "." + digits;
		}
		out += (out.empty() ? "" : " ") + string(rest < 0 ? "-" : "") + seconds + " seconds";
	}
	return out;
}

void CalendarIntervalStringKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, string_t>(args.data[0], result, args.size(), [&](interval_t iv) {
		return StringVector::AddString(result, CalendarIntervalString(iv));
	});
}

//! NullType need not be a literal: a selected raise_error must still execute.
ExprP CastNullType(Builder &b, ExprP e, const LogicalType &target) {
	D_ASSERT(IsNull(e->GetReturnType()));
	return e->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ? b.NullOf(target)
	                                                                  : b.Cast(std::move(e), target);
}

//! `plain`: decimals as toPlainString() (an ANSI cast), else toString()
ExprP ToSparkString(Builder &b, ExprP e, bool plain) {
	auto type = Normalize(e->GetReturnType());
	int range_start, range_end;
	if (SparkIntervalRange(e->GetReturnType(), range_start, range_end)) {
		auto range_type = e->GetReturnType();
		return b.Kernel(ScalarFunction(Identifier("spark_ansi_interval_string@@" + SparkIntervalAlias(range_start, range_end)),
		                               {range_type}, LogicalType::VARCHAR,
		                               [range_start, range_end](DataChunk &args, ExpressionState &, Vector &result) {
			                               UnaryExecutor::Execute<interval_t, string_t>(
			                                   args.data[0], result, args.size(), [&](interval_t iv) {
				                                   return StringVector::AddString(
				                                       result, AnsiIntervalString(iv, range_start, range_end));
			                                   });
		                               }),
		                std::move(e));
	}
	if (IsCalendarInterval(e->GetReturnType())) {
		return b.Kernel(ScalarFunction(Identifier("spark_calendar_interval_string"), {LogicalType::INTERVAL},
		                               LogicalType::VARCHAR, CalendarIntervalStringKernel),
		                std::move(e));
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return e;
	case LogicalTypeId::SQLNULL:
		return CastNullType(b, std::move(e), LogicalType::VARCHAR);
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
		return b.Cast(std::move(e), LogicalType::VARCHAR);
	default:
		break;
	}
	bool legacy = (type.IsNested() || StructType::IsStruct(type.id())) &&
	              SparkConfBool(b.context, "spark.sql.legacy.castComplexTypesToString.enabled");
	string name = string("spark_to_string@@") + (plain ? "plain" : "") + (legacy ? "legacy" : "");
	return b.Kernel(ScalarFunction(Identifier(name), {type}, LogicalType::VARCHAR,
	                               [plain, legacy](DataChunk &args, ExpressionState &state, Vector &result) {
		                               ToStringKernel(args, state, result, plain, legacy);
	                               }),
	                std::move(e));
}

//===----------------------------------------------------------------------===//
// Values in Spark's cast error messages (QueryErrorsBase.toSQLValue), raised from the kernels: the value is only
// known at run time
//===----------------------------------------------------------------------===//
//! Spark's Literal.sql of a value: 1Y, 1S, 1, 1L, 1.0E10D, 1.5BD, 'text', DATE '...', TIMESTAMP '...'
string SparkLiteralSql(const Value &value) {
	if (value.IsNull()) {
		return "NULL";
	}
	auto &type = value.type();
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		return value.ToString() + "Y";
	case LogicalTypeId::SMALLINT:
		return value.ToString() + "S";
	case LogicalTypeId::BIGINT:
		return value.ToString() + "L";
	case LogicalTypeId::FLOAT:
		// Float.toString, without a suffix
		return JavaFloatingToString(value.GetValue<float>());
	case LogicalTypeId::DOUBLE: {
		auto d = value.GetValue<double>();
		return std::isfinite(d) ? JavaFloatingToString(d) + "D" : JavaFloatingToString(d);
	}
	case LogicalTypeId::DECIMAL:
		return SparkDecimalString(value, false) + "BD";
	case LogicalTypeId::VARCHAR: {
		string out = "'";
		for (auto c : StringValue::Get(value)) {
			if (c == '\\' || c == '\'') {
				out += '\\';
			}
			out += c;
		}
		return out + "'";
	}
	case LogicalTypeId::DATE:
		return "DATE '" + SparkValueToString(value, false) + "'";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return "TIMESTAMP '" + SparkValueToString(value, false) + "'";
	default:
		return SparkValueToString(value, false);
	}
}

//! The number in NUMERIC_VALUE_OUT_OF_RANGE: Spark's Decimal of the value (a double through Double.toString, with a
//! negative scale set to 0)
string SparkDecimalOfValue(const Value &value) {
	switch (value.type().id()) {
	case LogicalTypeId::DECIMAL:
		return SparkDecimalString(value, false);
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE: {
		auto text = JavaFloatingToString(value.GetValue<double>());
		auto e = text.find('E');
		if (e == string::npos) {
			return StringUtil::EndsWith(text, ".0") ? text.substr(0, text.size() - 2) : text;
		}
		auto exponent = std::stoi(text.substr(e + 1));
		auto mantissa = text.substr(0, e);
		bool negative = !mantissa.empty() && mantissa[0] == '-';
		if (negative) {
			mantissa = mantissa.substr(1);
		}
		auto point = mantissa.find('.');
		auto digits = mantissa.substr(0, point) + (point == string::npos ? "" : mantissa.substr(point + 1));
		int int_digits = int(point == string::npos ? mantissa.size() : point) + exponent;
		while (digits.size() > 1 && digits.back() == '0' && int(digits.size()) > int_digits) {
			digits.pop_back();
		}
		string out;
		if (int_digits <= 0) {
			out = "0." + string(size_t(-int_digits), '0') + digits;
		} else if (int(digits.size()) <= int_digits) {
			out = digits + string(size_t(int_digits - int(digits.size())), '0');
		} else {
			out = digits.substr(0, size_t(int_digits)) + "." + digits.substr(size_t(int_digits));
		}
		return (negative ? "-" : "") + out;
	}
	default:
		return value.ToString();
	}
}

enum class SparkCastError : uint8_t { INVALID_INPUT, OVERFLOW, DECIMAL_RANGE };

//! A decimal string beyond the DECIMAL(38,18) parse: Spark's BigDecimal of the text. With more than 38 integer
//! digits (precision - scale, so '1e38' and '0e40' too) the error is NUMERIC_OUT_OF_SUPPORTED_RANGE, otherwise the
//! value is only out of range for the target; returns false where the text is not a number.
bool WideDecimalText(const string &raw, string &plain, bool &unsupported) {
	string text = raw;
	StringUtil::Trim(text);
	size_t i = 0;
	bool negative = false;
	if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
		negative = text[i] == '-';
		i++;
	}
	string digits;
	int64_t scale = 0;
	bool any = false, point = false;
	for (; i < text.size() && (isdigit((unsigned char)text[i]) || (text[i] == '.' && !point)); i++) {
		if (text[i] == '.') {
			point = true;
			continue;
		}
		any = true;
		digits += text[i];
		scale += point ? 1 : 0;
	}
	if (!any) {
		return false;
	}
	if (i < text.size() && (text[i] == 'e' || text[i] == 'E')) {
		i++;
		bool exponent_negative = false;
		if (i < text.size() && (text[i] == '+' || text[i] == '-')) {
			exponent_negative = text[i] == '-';
			i++;
		}
		if (i >= text.size() || text.size() - i > 9) {
			return false;
		}
		int64_t exponent = 0;
		for (; i < text.size(); i++) {
			if (!isdigit((unsigned char)text[i])) {
				return false;
			}
			exponent = exponent * 10 + (text[i] - '0');
		}
		scale -= exponent_negative ? -exponent : exponent;
	}
	if (i != text.size()) {
		return false;
	}
	auto first = digits.find_first_not_of('0');
	digits = first == string::npos ? "0" : digits.substr(first);
	int64_t precision = int64_t(digits.size());
	unsupported = precision - scale > 38;
	if (unsupported) {
		return true;
	}
	string out;
	if (scale <= 0) {
		out = digits + string(size_t(-scale), '0');
	} else if (precision > scale) {
		out = digits.substr(0, size_t(precision - scale)) + "." + digits.substr(size_t(precision - scale));
	} else {
		out = "0." + string(size_t(scale - precision), '0') + digits;
	}
	plain = (negative ? "-" : "") + out;
	return true;
}

//! a numeric string with an exponent that has more than 38 integer digits is not a decimal (NULL), even when zero
void WideDecimalGuardKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(),
	                                           [&](string_t input) -> optional<string_t> {
		                                           auto text = input.GetString();
		                                           string plain;
		                                           bool unsupported = false;
		                                           if (text.find_first_of("eE") != string::npos &&
		                                               WideDecimalText(text, plain, unsupported) && unsupported) {
			                                           return optional<string_t>();
		                                           }
		                                           return StringVector::AddString(result, input);
	                                           });
}

string SparkCastErrorMessage(SparkCastError kind, const Value &value, const LogicalType &source,
                             const LogicalType &target) {
	if (kind == SparkCastError::INVALID_INPUT && target.id() == LogicalTypeId::DECIMAL &&
	    value.type().id() == LogicalTypeId::VARCHAR && !value.IsNull()) {
		// a string that is a number but does not fit the decimal type is out of range, not malformed
		string error;
		string wide;
		bool unsupported = false;
		bool wide_text = WideDecimalText(value.ToString(), wide, unsupported);
		if (wide_text && unsupported) {
			return StringUtil::Format("[NUMERIC_OUT_OF_SUPPORTED_RANGE] The value %s cannot be interpreted as a "
			                          "numeric since it has more than 38 digits.",
			                          value.ToString());
		}
		if (wide_text && !value.DefaultTryCastAs(LogicalType::DECIMAL(38, 18), &error, false)) {
			return StringUtil::Format("[NUMERIC_VALUE_OUT_OF_RANGE] %s cannot be represented as Decimal(%d, %d). If "
			                          "necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and "
			                          "return NULL instead.",
			                          wide, DecimalType::GetWidth(target), DecimalType::GetScale(target));
		}
		if (auto parsed = value.DefaultTryCastAs(LogicalType::DECIMAL(38, 18), &error, false)) {
			// Spark prints the BigDecimal of the text: the digits as written, an exponent expanded
			auto text = SparkDecimalString(*parsed, false);
			auto written = value.ToString();
			StringUtil::Trim(written);
			if (written.find_first_of("eE") == string::npos) {
				auto point = written.find('.');
				auto scale = point == string::npos ? 0 : written.size() - point - 1;
				if (scale <= 18) {
					auto exact = value.DefaultTryCastAs(LogicalType::DECIMAL(38, uint8_t(scale)), &error, false);
					text = exact ? SparkDecimalString(*exact, false) : text;
				}
			} else if (text.find('.') != string::npos) {
				while (text.back() == '0') {
					text.pop_back();
				}
				if (text.back() == '.') {
					text.pop_back();
				}
			}
			return StringUtil::Format("[NUMERIC_VALUE_OUT_OF_RANGE] %s cannot be represented as Decimal(%d, %d). If "
			                          "necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and "
			                          "return NULL instead.",
			                          text, DecimalType::GetWidth(target), DecimalType::GetScale(target));
		}
	}
	switch (kind) {
	case SparkCastError::INVALID_INPUT:
		return StringUtil::Format(
		    "[CAST_INVALID_INPUT] The value %s of the type \"%s\" cannot be cast to \"%s\" because it is malformed. "
		    "Correct the value as per the syntax, or change its target type. Use `try_cast` to tolerate malformed "
		    "input and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this "
		    "error.",
		    SparkLiteralSql(value), StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(target)));
	case SparkCastError::OVERFLOW:
		return StringUtil::Format(
		    "[CAST_OVERFLOW] The value %s of the type \"%s\" cannot be cast to \"%s\" due to an overflow. Use "
		    "`try_cast` to tolerate overflow and return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to "
		    "\"false\" to bypass this error.",
		    SparkLiteralSql(value), StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(target)));
	default:
		return StringUtil::Format("[NUMERIC_VALUE_OUT_OF_RANGE] %s cannot be represented as Decimal(%d, %d). If "
		                          "necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and "
		                          "return NULL instead.",
		                          SparkDecimalOfValue(value), DecimalType::GetWidth(target),
		                          DecimalType::GetScale(target));
	}
}

//! args: the result of a cast and the value cast; a NULL result for a present value raises Spark's error naming the
//! value
void RaiseCastErrorKernel(DataChunk &args, Vector &result, SparkCastError kind, const LogicalType &source,
                          const LogicalType &target) {
	auto count = args.size();
	UnifiedVectorFormat value_data, input_data;
	args.data[0].ToUnifiedFormat(count, value_data);
	args.data[1].ToUnifiedFormat(count, input_data);
	for (idx_t i = 0; i < count; i++) {
		if (input_data.validity.RowIsValid(input_data.sel->get_index(i)) &&
		    !value_data.validity.RowIsValid(value_data.sel->get_index(i))) {
			if (target.id() == LogicalTypeId::DECIMAL && IsFloating(source)) {
				// Spark 3.5's ANSI cast of NaN or an infinity to a decimal is NULL, not an error
				auto input = args.data[1].GetValue(i).GetValue<double>();
				if (!std::isfinite(input)) {
					continue;
				}
			}
			throw InvalidInputException(SparkCastErrorMessage(kind, args.data[1].GetValue(i), source, target));
		}
	}
	result.Reference(args.data[0]);
}

//! `value` (the non-ANSI cast of `input` to `target`), or Spark's ANSI cast error naming the input where it is NULL
//! although the input is not
ExprP RaiseCastError(Builder &b, ExprP value, ExprP input, SparkCastError kind) {
	auto type = value->GetReturnType();
	auto source = Normalize(input->GetReturnType());
	auto input_type = input->GetReturnType();
	auto name = StringUtil::Format("spark_cast_error@@%d_%s_%s", int(kind), source.ToString(), type.ToString());
	ScalarFunction function(Identifier(name), {type, input_type}, type,
	                        [kind, source, type](DataChunk &chunk, ExpressionState &, Vector &result) {
		                        RaiseCastErrorKernel(chunk, result, kind, source, type);
	                        });
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	vector<ExprP> args;
	args.push_back(std::move(value));
	args.push_back(std::move(input));
	return b.Kernel(function, std::move(args));
}

//! A DuckDB interval as a number in the end unit of Spark's ANSI interval type, which the dialect does not know: it is
//! guessed from the value, like the interval literal that wrote it. Months are a MONTH interval (YEAR for whole
//! years), days alone a DAY interval, a time alone the largest of HOUR / MINUTE / SECOND that divides it, days and a
//! time DAY TO SECOND (seconds). `value` has `scale` decimal digits (6 for seconds). False for months mixed with days
//! or a time (a CalendarInterval, which Spark does not cast to a number).
bool IntervalInEndUnit(const interval_t &interval, hugeint_t &value, int &scale, string &type_name, string &literal) {
	scale = 0;
	auto quote = [](const string &text) {
		return "'" + text + "'";
	};
	if (interval.months != 0 || (interval.days == 0 && interval.micros == 0)) {
		if (interval.days != 0 || interval.micros != 0) {
			return false;
		}
		bool years = interval.months != 0 && interval.months % 12 == 0;
		value = hugeint_t(years ? interval.months / 12 : interval.months);
		type_name = years ? "INTERVAL YEAR" : "INTERVAL MONTH";
		literal = "INTERVAL " + quote(value.ToString()) + (years ? " YEAR" : " MONTH");
		return true;
	}
	auto total = hugeint_t(interval.days) * hugeint_t(Interval::MICROS_PER_DAY) + hugeint_t(interval.micros);
	auto seconds_text = [&](hugeint_t micros, bool pad) {
		bool negative = micros < hugeint_t(0);
		auto magnitude = negative ? -micros : micros;
		auto whole = (magnitude / hugeint_t(Interval::MICROS_PER_SEC)).ToString();
		auto fraction = StringUtil::Format("%06lld", (long long)Hugeint::Cast<int64_t>(magnitude % hugeint_t(Interval::MICROS_PER_SEC)));
		while (!fraction.empty() && fraction.back() == '0') {
			fraction.pop_back();
		}
		if (pad && whole.size() < 2) {
			whole = "0" + whole;
		}
		return string(negative ? "-" : "") + whole + (fraction.empty() ? "" : "." + fraction);
	};
	if (interval.micros == 0) {
		value = hugeint_t(interval.days);
		type_name = "INTERVAL DAY";
		literal = "INTERVAL " + quote(value.ToString()) + " DAY";
		return true;
	}
	if (interval.days == 0) {
		const pair<int64_t, const char *> units[] = {{Interval::MICROS_PER_HOUR, "HOUR"},
		                                             {Interval::MICROS_PER_MINUTE, "MINUTE"}};
		for (auto &unit : units) {
			if (interval.micros % unit.first == 0) {
				value = hugeint_t(interval.micros / unit.first);
				type_name = string("INTERVAL ") + unit.second;
				literal = "INTERVAL " + quote(value.ToString()) + " " + unit.second;
				return true;
			}
		}
		value = total;
		scale = 6;
		type_name = "INTERVAL SECOND";
		literal = "INTERVAL " + quote(seconds_text(total, true)) + " SECOND";
		return true;
	}
	value = total;
	scale = 6;
	type_name = "INTERVAL DAY TO SECOND";
	bool negative = total < hugeint_t(0);
	auto magnitude = negative ? -total : total;
	auto days = magnitude / hugeint_t(Interval::MICROS_PER_DAY);
	auto rest = Hugeint::Cast<int64_t>(magnitude % hugeint_t(Interval::MICROS_PER_DAY));
	auto hms = StringUtil::Format("%02lld:%02lld:", (long long)(rest / Interval::MICROS_PER_HOUR),
	                              (long long)(rest % Interval::MICROS_PER_HOUR / Interval::MICROS_PER_MINUTE));
	literal = "INTERVAL " +
	          quote(string(negative ? "-" : "") + days.ToString() + " " + hms +
	                seconds_text(hugeint_t(rest % Interval::MICROS_PER_MINUTE), true)) +
	          " DAY TO SECOND";
	return true;
}

//! The number of end units of an interval of the range start..end (Spark's yearMonthIntervalToInt /
//! dayTimeIntervalToLong / dayTimeIntervalToDecimal): years or months, or the microseconds divided by the end field's
//! unit (seconds keep 6 fraction digits)
bool IntervalRangeInEndUnit(const interval_t &interval, int start, int end, hugeint_t &value, int &scale,
                            string &type_name, string &literal) {
	static const char *FIELDS[] = {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"};
	scale = 0;
	type_name = start == end ? string("INTERVAL ") + FIELDS[start]
	                         : string("INTERVAL ") + FIELDS[start] + " TO " + FIELDS[end];
	literal = AnsiIntervalString(interval, start, end);
	if (start < 2) {
		value = hugeint_t(end == 0 ? interval.months / 12 : interval.months);
		return true;
	}
	auto total = hugeint_t(interval.days) * hugeint_t(Interval::MICROS_PER_DAY) + hugeint_t(interval.micros);
	static const int64_t UNITS[] = {Interval::MICROS_PER_DAY, Interval::MICROS_PER_HOUR, Interval::MICROS_PER_MINUTE};
	if (end == 5) {
		value = total;
		scale = 6;
	} else {
		value = total / hugeint_t(UNITS[end - 2]);
	}
	return true;
}

//! CAST(interval AS integral / DECIMAL): the number of end units (see IntervalInEndUnit), truncated toward zero for an
//! integral type, rounded HALF_UP for a decimal. Out of range is CAST_OVERFLOW / NUMERIC_VALUE_OUT_OF_RANGE whatever
//! spark.sql.ansi.enabled says (NULL for TRY_CAST, `raise` false).
void IntervalToNumberKernel(DataChunk &args, Vector &result, bool raise, int range_start, int range_end) {
	auto &target = result.GetType();
	auto count = args.size();
	UnifiedVectorFormat input_data;
	args.data[0].ToUnifiedFormat(count, input_data);
	auto inputs = UnifiedVectorFormat::GetData<interval_t>(input_data);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto &validity = FlatVector::ValidityMutable(result);
	hugeint_t lower, upper;
	int target_scale = 0;
	if (IsDecimal(target)) {
		target_scale = DecimalType::GetScale(target);
		upper = Hugeint::POWERS_OF_TEN[DecimalType::GetWidth(target)] - hugeint_t(1);
	} else {
		switch (target.id()) {
		case LogicalTypeId::TINYINT:
			upper = hugeint_t(NumericLimits<int8_t>::Maximum());
			break;
		case LogicalTypeId::SMALLINT:
			upper = hugeint_t(NumericLimits<int16_t>::Maximum());
			break;
		case LogicalTypeId::INTEGER:
			upper = hugeint_t(NumericLimits<int32_t>::Maximum());
			break;
		default:
			upper = hugeint_t(NumericLimits<int64_t>::Maximum());
			break;
		}
	}
	lower = IsDecimal(target) ? -upper : -upper - hugeint_t(1);
	for (idx_t i = 0; i < count; i++) {
		auto index = input_data.sel->get_index(i);
		hugeint_t value;
		int scale;
		string type_name, literal;
		if (!input_data.validity.RowIsValid(index) ||
		    !(range_start >= 0
		          ? IntervalRangeInEndUnit(inputs[index], range_start, range_end, value, scale, type_name, literal)
		          : IntervalInEndUnit(inputs[index], value, scale, type_name, literal))) {
			validity.SetInvalid(i);
			continue;
		}
		hugeint_t number;
		if (IsDecimal(target) && target_scale >= scale) {
			number = value * Hugeint::POWERS_OF_TEN[target_scale - scale];
		} else {
			auto divisor = Hugeint::POWERS_OF_TEN[scale - target_scale];
			number = value / divisor;
			if (IsDecimal(target)) {
				auto remainder = value % divisor;
				auto twice = remainder * hugeint_t(2);
				if (twice >= divisor) {
					number += hugeint_t(1);
				} else if (-twice >= divisor) {
					number -= hugeint_t(1);
				}
			}
		}
		if (number < lower || number > upper) {
			if (!raise) {
				validity.SetInvalid(i);
				continue;
			}
			if (IsDecimal(target)) {
				string digits = value.ToString();
				if (scale > 0) {
					bool negative = !digits.empty() && digits[0] == '-';
					auto magnitude = negative ? digits.substr(1) : digits;
					while (magnitude.size() <= size_t(scale)) {
						magnitude = "0" + magnitude;
					}
					digits = (negative ? "-" : "") + magnitude.substr(0, magnitude.size() - scale) + "." +
					         magnitude.substr(magnitude.size() - scale);
				}
				throw InvalidInputException("[NUMERIC_VALUE_OUT_OF_RANGE] %s cannot be represented as Decimal(%d, %d). "
				                            "If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this "
				                            "error, and return NULL instead.",
				                            digits, DecimalType::GetWidth(target), DecimalType::GetScale(target));
			}
			throw InvalidInputException("[CAST_OVERFLOW] The value %s of the type \"%s\" cannot be cast to \"%s\" due "
			                            "to an overflow. Use `try_cast` to tolerate overflow and return NULL instead. If "
			                            "necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error.",
			                            literal, type_name, StringUtil::Upper(SparkTypeName(target)));
		}
		switch (target.InternalType()) {
		case PhysicalType::INT8:
			FlatVector::GetDataMutable<int8_t>(result)[i] = Hugeint::Cast<int8_t>(number);
			break;
		case PhysicalType::INT16:
			FlatVector::GetDataMutable<int16_t>(result)[i] = Hugeint::Cast<int16_t>(number);
			break;
		case PhysicalType::INT32:
			FlatVector::GetDataMutable<int32_t>(result)[i] = Hugeint::Cast<int32_t>(number);
			break;
		case PhysicalType::INT64:
			FlatVector::GetDataMutable<int64_t>(result)[i] = Hugeint::Cast<int64_t>(number);
			break;
		default:
			FlatVector::GetDataMutable<hugeint_t>(result)[i] = number;
			break;
		}
	}
	if (count == 1 && args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

ExprP IntervalToNumber(Builder &b, ExprP e, const LogicalType &target, bool raise) {
	// an interval range counts its end field; a plain INTERVAL the end field its value suggests
	int start = -1, end = -1;
	auto source = SparkIntervalRange(e->GetReturnType(), start, end) ? e->GetReturnType() : LogicalType::INTERVAL;
	auto name = string(raise ? "spark_interval_to_number@@" : "spark_try_interval_to_number@@") +
	            (start >= 0 ? SparkIntervalAlias(start, end) : "");
	ScalarFunction function(Identifier(name), {source}, target,
	                        [raise, start, end](DataChunk &args, ExpressionState &, Vector &result) {
		                        IntervalToNumberKernel(args, result, raise, start, end);
	                        });
	function.SetFallible();
	return b.Kernel(function, std::move(e));
}

//===----------------------------------------------------------------------===//
// CAST
//===----------------------------------------------------------------------===//
//! The UTC offsets of one time zone, learned from ICU's timezone() and shared by every thread of the process: the
//! offset is probed on a grid of instants (3 hours) in chunks of 90 days, a change between two probes is bisected to
//! the microsecond, so a wall clock resolves with arithmetic and no ICU call once its chunks are learned. Chunks are
//! learned (batched, under the table's exclusive lock) only while the probes spent stay within what the rows that had to
//! be resolved by ICU cost, so a zone that sees few rows per chunk of time is never worse than ICU row by row. A row
//! whose chunk is not learned makes its vector go through ICU: results never depend on what the table holds.
struct ZoneOffsets {
	static constexpr int64_t STEP = 3 * Interval::MICROS_PER_HOUR;
	static constexpr int64_t CHUNK = 720 * STEP;
	static constexpr int64_t DAY = Interval::MICROS_PER_DAY;
	static constexpr idx_t MAX_CHUNKS = 1000;
	static constexpr idx_t MAX_WANTED = 12;
	static constexpr int64_t MAX_WALL = 250000000000000000LL;
	static constexpr int64_t CHUNK_PROBES = CHUNK / STEP + 1;
	static constexpr int64_t FREE_PROBES = 4000;

	enum class Status { OK, MISS, ICU };

	//! the walls [stable_from, stable_to) are at least 2 days from any transition and have the offset stable_offset;
	//! kept by the caller so that readers share nothing mutable
	struct Cursor {
		int64_t stable_from = 1, stable_to = 0, stable_offset = 0;
	};

	mutable std::shared_mutex lock;
	std::map<int64_t, int64_t> start_offset; // chunk index -> offset at the chunk's first grid instant
	std::map<int64_t, int64_t> transitions;  // first instant of an offset -> the offset
	bool disabled = false;
	int64_t probes = 0;
	std::atomic<int64_t> icu_rows {0};
	std::atomic<idx_t> loaded {0}; // chunks learned: a zone with none is answered MISS without taking the lock

	static int64_t ChunkOf(int64_t t) {
		return t >= 0 ? t / CHUNK : -((-t + CHUNK - 1) / CHUNK);
	}

	static void AddWanted(vector<int64_t> &wanted, int64_t chunk) {
		if (wanted.size() < MAX_WANTED && std::find(wanted.begin(), wanted.end(), chunk) == wanted.end()) {
			wanted.push_back(chunk);
		}
	}

	//! the offsets at the instants, one executor call per slice
	static void ProbeMany(ExpressionExecutor &executor, const vector<int64_t> &instants, vector<int64_t> &offsets) {
		offsets.resize(instants.size());
		for (idx_t start = 0; start < instants.size(); start += STANDARD_VECTOR_SIZE) {
			idx_t count = MinValue<idx_t>(STANDARD_VECTOR_SIZE, instants.size() - start);
			DataChunk in;
			in.Initialize(Allocator::DefaultAllocator(), {LogicalType::TIMESTAMP_TZ}, count);
			auto input = FlatVector::GetDataMutable<timestamp_t>(in.data[0]);
			for (idx_t i = 0; i < count; i++) {
				input[i] = timestamp_t(instants[start + i]);
			}
			in.SetCardinality(count);
			Vector out(LogicalType::TIMESTAMP, count);
			executor.ExecuteExpression(in, out);
			auto walls = FlatVector::GetData<timestamp_t>(out);
			for (idx_t i = 0; i < count; i++) {
				offsets[start + i] = walls[i].value - instants[start + i];
			}
		}
	}

	//! learns the chunks (exclusive lock held); ICU's errors propagate (an unknown zone), nothing is kept then
	void Learn(ClientContext &context, const string &zone, vector<int64_t> chunks, idx_t rows) {
		icu_rows += int64_t(rows);
		std::sort(chunks.begin(), chunks.end());
		chunks.erase(std::unique(chunks.begin(), chunks.end()), chunks.end());
		vector<int64_t> todo;
		for (auto chunk : chunks) {
			if (start_offset.count(chunk)) {
				continue;
			}
			if (start_offset.size() + todo.size() >= MAX_CHUNKS) {
				disabled = true;
				return;
			}
			if (probes + int64_t(todo.size() + 1) * CHUNK_PROBES > icu_rows.load() / 2 + FREE_PROBES) {
				break;
			}
			todo.push_back(chunk);
		}
		if (todo.empty()) {
			return;
		}
		Builder b(context);
		auto expression = b.Call("timezone", b.Constant(Value(zone)),
		                         make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP_TZ, 0));
		ExpressionExecutor executor(context, *expression);
		vector<int64_t> grid;
		for (auto chunk : todo) {
			for (int64_t i = 0; i < CHUNK_PROBES; i++) {
				grid.push_back(chunk * CHUNK + i * STEP);
			}
		}
		vector<int64_t> offsets;
		ProbeMany(executor, grid, offsets);
		int64_t spent = int64_t(grid.size());
		// the transitions of every chunk are bisected together, one executor call per step
		struct Bisect {
			int64_t lo, hi, before, after;
		};
		vector<Bisect> pending;
		for (idx_t c = 0; c < todo.size(); c++) {
			auto base = c * CHUNK_PROBES;
			for (int64_t i = 0; i + 1 < CHUNK_PROBES; i++) {
				if (offsets[base + i] != offsets[base + i + 1]) {
					pending.push_back({grid[base + i], grid[base + i + 1], offsets[base + i], offsets[base + i + 1]});
				}
			}
		}
		vector<Bisect> found;
		while (!pending.empty()) {
			vector<int64_t> mids, mid_offsets;
			for (auto &p : pending) {
				mids.push_back(p.lo + (p.hi - p.lo) / 2);
			}
			ProbeMany(executor, mids, mid_offsets);
			spent += int64_t(mids.size());
			vector<Bisect> next;
			for (idx_t i = 0; i < pending.size(); i++) {
				auto p = pending[i];
				if (mid_offsets[i] == p.before) {
					p.lo = mids[i];
				} else {
					p.hi = mids[i];
				}
				(p.hi - p.lo > 1 ? next : found).push_back(p);
			}
			pending = std::move(next);
		}
		for (auto &f : found) {
			transitions[f.hi] = f.after;
		}
		for (idx_t c = 0; c < todo.size(); c++) {
			start_offset[todo[c]] = offsets[c * CHUNK_PROBES];
		}
		probes += spent;
		loaded = start_offset.size();
	}

	//! the offset at `instant` (its chunk is loaded)
	int64_t OffsetAt(int64_t instant) const {
		auto chunk = ChunkOf(instant);
		auto it = transitions.upper_bound(instant);
		if (it != transitions.begin()) {
			--it;
			if (it->first >= chunk * CHUNK) {
				return it->second;
			}
		}
		return start_offset.at(chunk);
	}

	//! the offset at `instant` (shared lock held): MISS records the chunk to learn, ICU when the zone must be resolved by ICU
	Status OffsetOf(int64_t instant, int64_t &offset, vector<int64_t> &wanted) const {
		if (disabled || instant > MAX_WALL || instant < -MAX_WALL) {
			return Status::ICU;
		}
		auto chunk = ChunkOf(instant);
		if (!start_offset.count(chunk)) {
			AddWanted(wanted, chunk);
			return Status::MISS;
		}
		offset = OffsetAt(instant);
		return Status::OK;
	}

	//! the instant of the wall clock with java.time's ofLocal rules (shared lock held)
	Status Resolve(Cursor &cursor, int64_t wall, int64_t &instant, vector<int64_t> &wanted) const {
		if (wall > cursor.stable_from - 1 && wall < cursor.stable_to) {
			instant = wall - cursor.stable_offset;
			return Status::OK;
		}
		if (disabled || wall > MAX_WALL || wall < -MAX_WALL) {
			return Status::ICU;
		}
		auto chunk = ChunkOf(wall);
		bool missing = false;
		for (int64_t c = chunk - 1; c <= chunk + 1; c++) {
			if (!start_offset.count(c)) {
				AddWanted(wanted, c);
				missing = true;
			}
		}
		if (missing) {
			return Status::MISS;
		}
		int64_t window_from = wall - 2 * DAY, window_to = wall + 2 * DAY;
		auto next = transitions.upper_bound(window_from);
		if (next == transitions.end() || next->first > window_to) {
			// no transition within 2 days of the wall clock: stable until the transitions around it
			int64_t offset = OffsetAt(wall);
			auto before = next == transitions.begin() ? transitions.end() : std::prev(next);
			int64_t from = (chunk - 1) * CHUNK, to = (chunk + 2) * CHUNK;
			if (before != transitions.end()) {
				from = MaxValue<int64_t>(from, before->first);
			}
			if (next != transitions.end()) {
				to = MinValue<int64_t>(to, next->first);
			}
			cursor.stable_from = from + 2 * DAY;
			cursor.stable_to = to - 2 * DAY;
			cursor.stable_offset = offset;
			instant = wall - offset;
			return Status::OK;
		}
		// near a transition: the segments of constant offset around the wall clock
		int64_t seg_start = window_from, offset = OffsetAt(window_from);
		int64_t previous_offset = offset;
		for (auto it = next;; ++it) {
			int64_t seg_end = it != transitions.end() && it->first <= window_to ? it->first : window_to + 1;
			int64_t candidate = wall - offset;
			if (candidate >= seg_start && candidate < seg_end) {
				instant = candidate;
				return Status::OK;
			}
			if (seg_end > window_to) {
				break;
			}
			previous_offset = offset;
			offset = it->second;
			seg_start = seg_end;
			// a time in a gap: java.time moves it forward by the gap, the instant of the old offset
			if (wall >= seg_end + previous_offset && wall < seg_end + offset) {
				instant = wall - previous_offset;
				return Status::OK;
			}
		}
		return Status::ICU;
	}
};

bool IsUtcName(const string &name) {
	return name == "UTC" || name == "Etc/UTC" || name == "GMT";
}

//! The offset tables of the process, by zone name. A zone ICU does not know never keeps an entry; past MAX_ZONES
//! zones the rows of further zones go through ICU.
class ZoneTables {
public:
	static constexpr idx_t MAX_ZONES = 1024;

	static ZoneTables &Instance() {
		static ZoneTables tables;
		return tables;
	}

	shared_ptr<ZoneOffsets> Get(const string &zone) {
		{
			std::shared_lock<std::shared_mutex> read(mutex);
			auto found = zones.find(zone);
			if (found != zones.end()) {
				return found->second;
			}
		}
		std::unique_lock<std::shared_mutex> write(mutex);
		auto found = zones.find(zone);
		if (found != zones.end()) {
			return found->second;
		}
		if (zones.size() >= MAX_ZONES) {
			return nullptr;
		}
		return zones.emplace(zone, make_shared_ptr<ZoneOffsets>()).first->second;
	}

	void Forget(const string &zone, const shared_ptr<ZoneOffsets> &table) {
		std::unique_lock<std::shared_mutex> write(mutex);
		auto found = zones.find(zone);
		if (found != zones.end() && found->second == table) {
			zones.erase(found);
		}
	}

private:
	std::shared_mutex mutex;
	std::unordered_map<string, shared_ptr<ZoneOffsets>> zones;
};

//! Resolves the rows of a chunk through the process-wide offset tables: Select() names the zone of the rows that
//! follow (the zone of the previous row is remembered), Resolve() / OffsetOf() answer from the table while holding its
//! shared lock. A row whose chunk of time is not learned (MISS) or that ICU must evaluate makes Finish() return false:
//! the caller evaluates the whole vector with ICU, after the missing chunks were learned for the next vectors.
class RowZoneResolver {
public:
	using Status = ZoneOffsets::Status;

	explicit RowZoneResolver(ClientContext &context_p) : context(context_p) {
	}

	void Select(string_t zone) {
		if (has_last && zone.GetSize() == last_zone.size() &&
		    memcmp(zone.GetData(), last_zone.data(), last_zone.size()) == 0) {
			return;
		}
		guard.reset();
		last_zone = zone.GetString();
		has_last = true;
		cursor = ZoneOffsets::Cursor();
		utc = IsUtcName(last_zone);
		table.reset();
		if (utc) {
			return;
		}
		auto known = tables.find(last_zone);
		if (known == tables.end()) {
			known = tables.emplace(last_zone, ZoneTables::Instance().Get(last_zone)).first;
		}
		table = known->second;
		cold = table && table->loaded.load() == 0;
		if (table && !cold) {
			guard = make_uniq<std::shared_lock<std::shared_mutex>>(table->lock);
		}
		current_rows = &rows[last_zone];
	}

	Status Resolve(int64_t wall, int64_t &instant) {
		if (utc) {
			instant = wall;
			return Status::OK;
		}
		if (!table) {
			return Status::ICU;
		}
		++*current_rows;
		if (misses > MAX_MISSES) {
			return Status::MISS; // the vector goes to ICU: only the rows are counted
		}
		scratch.clear();
		if (cold) {
			if (wall > ZoneOffsets::MAX_WALL || wall < -ZoneOffsets::MAX_WALL) {
				return Status::ICU;
			}
			for (int64_t c = ZoneOffsets::ChunkOf(wall) - 1; c <= ZoneOffsets::ChunkOf(wall) + 1; c++) {
				scratch.push_back(c);
			}
			return Note(Status::MISS);
		}
		return Note(table->Resolve(cursor, wall, instant, scratch));
	}

	Status OffsetOf(int64_t at, int64_t &offset) {
		if (utc) {
			offset = 0;
			return Status::OK;
		}
		if (!table) {
			return Status::ICU;
		}
		++*current_rows;
		if (misses > MAX_MISSES) {
			return Status::MISS; // the vector goes to ICU: only the rows are counted
		}
		scratch.clear();
		if (cold) {
			if (at > ZoneOffsets::MAX_WALL || at < -ZoneOffsets::MAX_WALL) {
				return Status::ICU;
			}
			scratch.push_back(ZoneOffsets::ChunkOf(at));
			return Note(Status::MISS);
		}
		return Note(table->OffsetOf(at, offset, scratch));
	}

	//! the wall clock as Spark's TIMESTAMP_NTZ -> TIMESTAMP cast leaves it in the selected zone: unchanged except in a
	//! spring-forward gap, where it moves forward by the gap
	Status ResolveLocal(int64_t wall, int64_t &local) {
		if (utc) {
			local = wall;
			return Status::OK;
		}
		if (!table) {
			return Status::ICU;
		}
		if (wall > cursor.stable_from - 1 && wall < cursor.stable_to) {
			local = wall;
			return Status::OK;
		}
		int64_t instant = 0, offset = 0;
		auto status = Resolve(wall, instant);
		if (status == Status::OK) {
			status = OffsetOf(instant, offset);
		}
		local = instant + offset;
		return status;
	}

	//! true when every row was answered by the tables; otherwise the missing chunks are learned (a failing probe, an
	//! unknown zone, forgets the zone) and the caller must evaluate the vector with ICU
	bool Finish(bool icu) {
		guard.reset();
		for (auto &entry : wanted) {
			auto &table_entry = tables[entry.first];
			if (!table_entry) {
				continue;
			}
			std::unique_lock<std::shared_mutex> write(table_entry->lock);
			try {
				table_entry->Learn(context, entry.first, entry.second, rows[entry.first]);
			} catch (std::exception &) {
				write.unlock();
				ZoneTables::Instance().Forget(entry.first, table_entry);
			}
		}
		return !icu && wanted.empty();
	}

private:
	Status Note(Status status) {
		if (scratch.empty()) {
			return status;
		}
		auto &chunks = wanted[last_zone];
		for (auto chunk : scratch) {
			ZoneOffsets::AddWanted(chunks, chunk);
		}
		++misses;
		return status;
	}

	ClientContext &context;
	string last_zone;
	static constexpr idx_t MAX_MISSES = 16;
	bool has_last = false, utc = false, cold = false;
	idx_t misses = 0;
	idx_t *current_rows = nullptr;
	std::unordered_map<string, idx_t> rows;
	shared_ptr<ZoneOffsets> table;
	unique_ptr<std::shared_lock<std::shared_mutex>> guard;
	ZoneOffsets::Cursor cursor;
	vector<int64_t> scratch;
	std::unordered_map<string, shared_ptr<ZoneOffsets>> tables;
	std::unordered_map<string, vector<int64_t>> wanted;
};

//! The rows `rows` of `args` that the offset tables could not answer, evaluated by ICU (`evaluate` fills a vector for
//! the sliced chunk) and written into the flat vector `out`; the other rows of `out` are kept
void EvaluateFallbackRows(DataChunk &args, const vector<sel_t> &rows, Vector &out,
                          const std::function<void(DataChunk &, Vector &)> &evaluate) {
	if (rows.empty()) {
		return;
	}
	SelectionVector sel(rows.size());
	for (idx_t k = 0; k < rows.size(); k++) {
		sel.set_index(k, rows[k]);
	}
	DataChunk slice;
	slice.InitializeEmpty(args.GetTypes());
	slice.Slice(args, sel, rows.size());
	Vector part(out.GetType(), rows.size());
	evaluate(slice, part);
	UnifiedVectorFormat part_data;
	part.ToUnifiedFormat(rows.size(), part_data);
	auto values = UnifiedVectorFormat::GetData<timestamp_t>(part_data);
	auto results = FlatVector::GetDataMutable<timestamp_t>(out);
	auto &validity = FlatVector::ValidityMutable(out);
	for (idx_t k = 0; k < rows.size(); k++) {
		auto idx = part_data.sel->get_index(k);
		if (part_data.validity.RowIsValid(idx)) {
			validity.SetValid(rows[k]);
			results[rows[k]] = values[idx];
		} else {
			validity.SetInvalid(rows[k]);
		}
	}
}

//! ICU resolves a wall clock in an overlap to the later offset; java.time takes the earlier one. `out` holds ICU's
//! instants: each is replaced by the instant of the wall clock under the offset in force 2 days earlier when that
//! instant maps back to the same wall clock
void ExecuteEarlierOverlap(ClientContext &context, const Expression &zone_wall, DataChunk &args, Vector &out) {
	auto count = args.size();
	if (count == 0) {
		return;
	}
	out.Flatten(count);
	UnifiedVectorFormat wall_data;
	args.data[0].ToUnifiedFormat(count, wall_data);
	auto walls = UnifiedVectorFormat::GetData<timestamp_t>(wall_data);
	auto instants = FlatVector::GetDataMutable<timestamp_t>(out);
	auto &out_validity = FlatVector::ValidityMutable(out);
	constexpr int64_t BACK = 2 * Interval::MICROS_PER_DAY;
	constexpr int64_t LIMIT = 250000000000000000LL;
	vector<bool> active(count, false);
	DataChunk probe;
	probe.Initialize(Allocator::DefaultAllocator(), {LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR}, count);
	probe.data[1].Reference(args.data[1]);
	probe.SetCardinality(count);
	auto probe_instants = FlatVector::GetDataMutable<timestamp_t>(probe.data[0]);
	ExpressionExecutor executor(context, zone_wall);
	Vector probe_walls(LogicalType::TIMESTAMP, count);
	vector<int64_t> candidate(count, 0);
	bool any = false;
	for (idx_t i = 0; i < count; i++) {
		auto idx = wall_data.sel->get_index(i);
		probe_instants[i] = timestamp_t(0);
		if (!out_validity.RowIsValid(i) || !wall_data.validity.RowIsValid(idx) || instants[i].value > LIMIT ||
		    instants[i].value < -LIMIT) {
			continue;
		}
		probe_instants[i] = timestamp_t(instants[i].value - BACK);
		active[i] = any = true;
	}
	if (!any) {
		return;
	}
	executor.ExecuteExpression(probe, probe_walls);
	auto before = FlatVector::GetData<timestamp_t>(probe_walls);
	auto &before_validity = FlatVector::Validity(probe_walls);
	any = false;
	for (idx_t i = 0; i < count; i++) {
		if (!active[i] || !before_validity.RowIsValid(i)) {
			active[i] = false;
			continue;
		}
		auto idx = wall_data.sel->get_index(i);
		int64_t earlier_offset = before[i].value - probe_instants[i].value;
		candidate[i] = walls[idx].value - earlier_offset;
		if (candidate[i] == instants[i].value || candidate[i] > LIMIT || candidate[i] < -LIMIT) {
			active[i] = false;
			continue;
		}
		probe_instants[i] = timestamp_t(candidate[i]);
		any = true;
	}
	if (!any) {
		return;
	}
	Vector probe_back(LogicalType::TIMESTAMP, count);
	executor.ExecuteExpression(probe, probe_back);
	auto after = FlatVector::GetData<timestamp_t>(probe_back);
	auto &after_validity = FlatVector::Validity(probe_back);
	for (idx_t i = 0; i < count; i++) {
		if (active[i] && after_validity.RowIsValid(i) && after[i].value == walls[wall_data.sel->get_index(i)].value) {
			instants[i] = timestamp_t(candidate[i]);
		}
	}
}

//! The instant of a wall clock TIMESTAMP in the zone `zone` (an expression) as java.time's ZonedDateTime.ofLocal: a
//! time in a gap moves forward by the gap (ICU does too), a time in an overlap takes the earlier offset (ICU takes the
//! later one). Without the offset tables the earlier offset is the one in force 2 days before ICU's instant (whatever
//! the length of the overlap), accepted when it maps the wall clock back to itself
ExprP WallToInstantJava(Builder &b, ExprP zone, ExprP wall, bool session_value = false) {
	// the wall clock is a kernel argument, used once: an expression that raises (an ANSI parse error) must not be
	// hoisted out of a conditional branch by common subexpression elimination, as it would be if it were repeated
	auto wall_ref = make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP, 0);
	auto zone_ref = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 1);
	auto instant = b.Call("timezone", zone_ref->Copy(), wall_ref->Copy());
	auto instant_ref = make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP_TZ, 0);
	shared_ptr<Expression> expression = b.Call("timezone", zone_ref->Copy(), instant_ref->Copy());
	shared_ptr<Expression> utc_expression = std::move(instant);
	// a constant zone is part of the kernel's name (a capturing kernel carries its whole configuration)
	string constant_zone;
	bool has_constant_zone = false;
	if (zone->IsFoldable() && !zone->HasSubquery()) {
		Value value;
		if (ExpressionExecutor::TryEvaluateScalar(b.context, *zone, value) && !value.IsNull()) {
			constant_zone = value.ToString();
			has_constant_zone = !constant_zone.empty();
		}
	}
	ScalarFunction function(
	    Identifier(string(session_value ? "spark_session_wall_to_instant@@" : "spark_wall_to_instant@@") + constant_zone),
	    {LogicalType::TIMESTAMP, LogicalType::VARCHAR}, LogicalType::TIMESTAMP_TZ,
	    [expression, utc_expression, constant_zone, has_constant_zone](DataChunk &args, ExpressionState &state, Vector &out) {
		    // UTC has no gaps or overlaps: skip the transition checks (a constant zone, the common case)
		    bool utc = false;
		    if (args.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR && !ConstantVector::IsNull(args.data[1])) {
			    auto name = ConstantVector::GetData<string_t>(args.data[1])[0].GetString();
			    utc = name == "UTC" || name == "Etc/UTC" || name == "GMT";
		    }
		    if (!utc) {
			    // one table per zone for the whole process; ICU is only asked for the chunks of time the rows reach
			    auto count = args.size();
			    UnifiedVectorFormat wall_data, zone_data;
			    args.data[0].ToUnifiedFormat(count, wall_data);
			    args.data[1].ToUnifiedFormat(count, zone_data);
			    auto walls = UnifiedVectorFormat::GetData<timestamp_t>(wall_data);
			    auto zones = UnifiedVectorFormat::GetData<string_t>(zone_data);
			    RowZoneResolver resolver(state.GetContext());
			    if (has_constant_zone) {
				    resolver.Select(string_t(constant_zone.c_str(), UnsafeNumericCast<uint32_t>(constant_zone.size())));
			    }
			    out.SetVectorType(VectorType::FLAT_VECTOR);
			    auto results = FlatVector::GetDataMutable<timestamp_t>(out);
			    auto &validity = FlatVector::ValidityMutable(out);
			    // the rows the tables cannot answer (out of their range, not learned yet) go through ICU
			    vector<sel_t> fallback;
			    for (idx_t i = 0; i < count; i++) {
				    auto idx = wall_data.sel->get_index(i), zidx = zone_data.sel->get_index(i);
				    if (!wall_data.validity.RowIsValid(idx) || !zone_data.validity.RowIsValid(zidx)) {
					    validity.SetInvalid(i);
					    continue;
				    }
				    if (!has_constant_zone) {
					    resolver.Select(zones[zidx]);
				    }
				    int64_t instant = 0;
				    if (resolver.Resolve(walls[idx].value, instant) != ZoneOffsets::Status::OK) {
					    fallback.push_back(sel_t(i));
				    }
				    validity.SetValid(i);
				    results[i] = timestamp_t(instant);
			    }
			    resolver.Finish(false);
			    if (fallback.empty() && count == 1 && args.AllConstant()) {
				    out.SetVectorType(VectorType::CONSTANT_VECTOR);
			    }
			    EvaluateFallbackRows(args, fallback, out, [&](DataChunk &rows, Vector &part) {
				    ExpressionExecutor executor(state.GetContext(), *utc_expression);
				    executor.ExecuteExpression(rows, part);
				    ExecuteEarlierOverlap(state.GetContext(), *expression, rows, part);
			    });
			    return;
		    }
		    ExpressionExecutor executor(state.GetContext(), *utc_expression);
		    executor.ExecuteExpression(args, out);
		    if (utc) {
			    return;
		    }
		    ExecuteEarlierOverlap(state.GetContext(), *expression, args, out);
	    });
	function.SetFallible();
	return b.Kernel(function, b.Cast(std::move(wall), LogicalType::TIMESTAMP), b.Cast(std::move(zone), LogicalType::VARCHAR));
}

//! The wall clock of an instant (TIMESTAMP WITH TIME ZONE) in the zone `zone` (an expression, constant or per row), as
//! ICU's timezone() gives it, from the per-thread offset tables
ExprP InstantToZoneWall(Builder &b, ExprP instant, ExprP zone) {
	auto instant_ref = make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP_TZ, 0);
	auto zone_ref = make_uniq<BoundReferenceExpression>(LogicalType::VARCHAR, 1);
	shared_ptr<Expression> expression = b.Call("timezone", zone_ref->Copy(), instant_ref->Copy());
	ScalarFunction function(
	    Identifier("spark_instant_zone_wall@@"), {LogicalType::TIMESTAMP_TZ, LogicalType::VARCHAR}, LogicalType::TIMESTAMP,
	    [expression](DataChunk &args, ExpressionState &state, Vector &out) {
		    auto count = args.size();
		    UnifiedVectorFormat instant_data, zone_data;
		    args.data[0].ToUnifiedFormat(count, instant_data);
		    args.data[1].ToUnifiedFormat(count, zone_data);
		    auto instants = UnifiedVectorFormat::GetData<timestamp_t>(instant_data);
		    auto zones = UnifiedVectorFormat::GetData<string_t>(zone_data);
		    RowZoneResolver resolver(state.GetContext());
		    out.SetVectorType(VectorType::FLAT_VECTOR);
		    auto results = FlatVector::GetDataMutable<timestamp_t>(out);
		    auto &validity = FlatVector::ValidityMutable(out);
		    // the rows the tables cannot answer (out of their range, infinities, not learned yet) go through ICU
		    vector<sel_t> fallback;
		    for (idx_t i = 0; i < count; i++) {
			    auto idx = instant_data.sel->get_index(i), zidx = zone_data.sel->get_index(i);
			    if (!instant_data.validity.RowIsValid(idx) || !zone_data.validity.RowIsValid(zidx)) {
				    validity.SetInvalid(i);
				    continue;
			    }
			    validity.SetValid(i);
			    if (instants[idx] == timestamp_t::infinity() || instants[idx] == timestamp_t::ninfinity()) {
				    fallback.push_back(sel_t(i));
				    continue;
			    }
			    resolver.Select(zones[zidx]);
			    int64_t offset = 0;
			    if (resolver.OffsetOf(instants[idx].value, offset) != ZoneOffsets::Status::OK) {
				    fallback.push_back(sel_t(i));
			    }
			    results[i] = timestamp_t(instants[idx].value + offset);
		    }
		    resolver.Finish(false);
		    if (fallback.empty() && count == 1 && args.AllConstant()) {
			    out.SetVectorType(VectorType::CONSTANT_VECTOR);
		    }
		    EvaluateFallbackRows(args, fallback, out, [&](DataChunk &rows, Vector &part) {
			    ExpressionExecutor executor(state.GetContext(), *expression);
			    executor.ExecuteExpression(rows, part);
		    });
	    });
	function.SetFallible();
	return b.Kernel(function, b.Cast(std::move(instant), LogicalType::TIMESTAMP_TZ),
	                b.Cast(std::move(zone), LogicalType::VARCHAR));
}

ExprP NormalizeWall(Builder &b, ExprP e);
string NonUtcSessionZone(ClientContext &context);

//! The wall clock TIMESTAMP, or NULL when the time does not exist in the session zone (a spring-forward gap); with
//! `text` (the string the wall clock was parsed from) and ANSI mode a gap time raises, as Spark's legacy parser does
ExprP ExistingWall(Builder &b, ExprP wall, ExprP text = nullptr, bool ansi = false) {
	auto wall_ref = make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP, 0);
	auto same = b.Compare(ExpressionType::COMPARE_EQUAL, NormalizeWall(b, wall_ref->Copy()), wall_ref->Copy());
	shared_ptr<Expression> expression = b.Case(std::move(same), wall_ref->Copy(), b.NullOf(LogicalType::TIMESTAMP));
	bool raise = ansi && text;
	vector<LogicalType> types {LogicalType::TIMESTAMP};
	if (raise) {
		types.push_back(LogicalType::VARCHAR);
	}
	ScalarFunction function(Identifier(string(raise ? "spark_existing_wall_ansi@@" : "spark_existing_wall@@") + NonUtcSessionZone(b.context)), types,
	                        LogicalType::TIMESTAMP,
	                        [expression, raise](DataChunk &args, ExpressionState &state, Vector &out) {
		                        ExpressionExecutor executor(state.GetContext(), *expression);
		                        DataChunk wall_only;
		                        wall_only.InitializeEmpty({LogicalType::TIMESTAMP});
		                        wall_only.data[0].Reference(args.data[0]);
		                        wall_only.SetCardinality(args.size());
		                        executor.ExecuteExpression(wall_only, out);
		                        if (!raise) {
			                        return;
		                        }
		                        UnifiedVectorFormat wall_data, text_data, out_data;
		                        args.data[0].ToUnifiedFormat(args.size(), wall_data);
		                        args.data[1].ToUnifiedFormat(args.size(), text_data);
		                        out.ToUnifiedFormat(args.size(), out_data);
		                        for (idx_t i = 0; i < args.size(); i++) {
			                        auto w = wall_data.sel->get_index(i), o = out_data.sel->get_index(i);
			                        if (wall_data.validity.RowIsValid(w) && !out_data.validity.RowIsValid(o)) {
				                        auto t = text_data.sel->get_index(i);
				                        auto value = text_data.validity.RowIsValid(t)
				                                         ? UnifiedVectorFormat::GetData<string_t>(text_data)[t].GetString()
				                                         : string();
				                        throw InvalidInputException(
				                            "[CANNOT_PARSE_TIMESTAMP] Unparseable date: \"" + value +
				                            "\". If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error.");
			                        }
		                        }
	                        });
	function.SetFallible();
	if (raise) {
		return b.Kernel(function, std::move(wall), b.Cast(std::move(text), LogicalType::VARCHAR));
	}
	return b.Kernel(function, std::move(wall));
}

const Expression *KnownInstant(const Expression &expr);
//! the instant of a KnownInstant value, moved out of it (a subquery cannot be copied)
ExprP TakeInstant(ExprP wall);

//! The wall clock TIMESTAMP of the Spark TIMESTAMP type as an instant in the session time zone (unchanged under UTC)
ExprP WallToInstant(Builder &b, ExprP e) {
	Value zone;
	if (b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
		auto name = zone.ToString();
		if (name != "UTC" && name != "Etc/UTC" && name != "GMT") {
			if (KnownInstant(*e)) {
				return TakeInstant(std::move(e));
			}
			return WallToInstantJava(b, b.Constant(Value(name)), std::move(e), true);
		}
	}
	return e;
}

//! A wall clock TIMESTAMP created from text or fields: a time that does not exist in the session zone (a spring-forward
//! gap) is the wall clock of the instant Spark moves it to
ExprP NormalizeWall(Builder &b, ExprP e) {
	Value zone;
	if (b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
		auto name = zone.ToString();
		if (name != "UTC" && name != "Etc/UTC" && name != "GMT" && !name.empty() && name[0] != '+' && name[0] != '-') {
			auto instant = WallToInstantJava(b, b.Constant(Value(name)), std::move(e));
			return b.Cast(b.Call("timezone", b.Constant(Value(name)), std::move(instant)), LogicalType::TIMESTAMP, true);
		}
	}
	return e;
}

//! Spark's TIMESTAMP_NTZ -> TIMESTAMP cast of wall clocks in `zone`: a wall clock is only changed inside a spring-forward
//! gap. The zone's offset table (shared with wall_to_instant) tells which values those are without calling ICU;
//! `normalize` (NormalizeWall over column 0) converts the vector when the table cannot resolve a value.
void ShiftGapWalls(ClientContext &context, const string &zone, const Expression &normalize, Vector &source,
                   Vector &result, idx_t count) {
	UnifiedVectorFormat wall_data;
	source.ToUnifiedFormat(count, wall_data);
	auto walls = UnifiedVectorFormat::GetData<timestamp_t>(wall_data);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto results = FlatVector::GetDataMutable<timestamp_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	RowZoneResolver resolver(context);
	resolver.Select(string_t(zone.c_str(), UnsafeNumericCast<uint32_t>(zone.size())));
	// the rows the table cannot answer (out of its range, not learned yet) go through ICU
	vector<sel_t> fallback;
	for (idx_t i = 0; i < count; i++) {
		auto idx = wall_data.sel->get_index(i);
		if (!wall_data.validity.RowIsValid(idx)) {
			validity.SetInvalid(i);
			continue;
		}
		int64_t local = 0;
		if (resolver.ResolveLocal(walls[idx].value, local) != ZoneOffsets::Status::OK) {
			fallback.push_back(sel_t(i));
		}
		validity.SetValid(i);
		results[i] = timestamp_t(local);
	}
	resolver.Finish(false);
	if (fallback.empty()) {
		return;
	}
	DataChunk wall_only;
	wall_only.InitializeEmpty({LogicalType::TIMESTAMP});
	wall_only.data[0].Reference(source);
	wall_only.SetCardinality(count);
	EvaluateFallbackRows(wall_only, fallback, result, [&](DataChunk &rows, Vector &part) {
		ExpressionExecutor executor(context, normalize);
		executor.ExecuteExpression(rows, part);
	});
}

//! A TIMESTAMP_NTZ value as a TIMESTAMP (Spark's implicit and explicit cast): a DST gap wall clock moves forward. Bound
//! as a kernel rather than a cast, so that DuckDB's comparison / IN simplifications, which treat a TIMESTAMP alias cast
//! as invertible, do not move it onto a constant and compare the stored wall clock.
ExprP NtzAsTimestamp(Builder &b, ExprP e) {
	auto reference = make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP, 0);
	auto normalized = NormalizeWall(b, reference->Copy());
	Value zone;
	if (normalized->GetExpressionClass() == ExpressionClass::BOUND_REF ||
	    !b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) || zone.IsNull()) {
		return RawNtzWall(std::move(e));
	}
	auto name = zone.ToString();
	auto normalize = shared_ptr<Expression>(std::move(normalized));
	ScalarFunction function(Identifier("spark_ntz_as_timestamp@@" + name), {LogicalType::TIMESTAMP},
	                        LogicalType::TIMESTAMP,
	                        [name, normalize](DataChunk &args, ExpressionState &state, Vector &result) {
		                        ShiftGapWalls(state.GetContext(), name, *normalize, args.data[0], result, args.size());
		                        if (args.size() == 1 && args.AllConstant()) {
			                        result.SetVectorType(VectorType::CONSTANT_VECTOR);
		                        }
	                        });
	return b.Kernel(function, std::move(e));
}

bool SessionZoneIsUtc(Builder &b) {
	Value zone;
	if (b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
		auto name = zone.ToString();
		return name == "UTC" || name == "Etc/UTC" || name == "GMT";
	}
	return true;
}

//! The elements of a LIST / MAP converted by a bound expression over the element (a reference to column 0), in
//! batches of the vector size: Spark converts nested values element by element with its own leaf conversion.
void NestedListConvertKernel(DataChunk &args, ExpressionState &state, Vector &result, const Expression &element,
                             const LogicalType &element_target) {
	auto count = args.size();
	auto &input = args.data[0];
	auto constant = count == 1 && args.AllConstant();
	// only the elements of the rows that are present are converted: the child of a filtered or sliced list still holds
	// the elements of other rows, which Spark never evaluates (an ANSI cast of them would raise)
	UnifiedVectorFormat data;
	input.ToUnifiedFormat(count, data);
	auto in_entries = UnifiedVectorFormat::GetData<list_entry_t>(data);
	auto &child = ListVector::GetChild(input);
	vector<sel_t> gathered;
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out_entries = FlatVector::GetDataMutable<list_entry_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto index = data.sel->get_index(i);
		if (!data.validity.RowIsValid(index)) {
			validity.SetInvalid(i);
			out_entries[i] = list_entry_t(gathered.size(), 0);
			continue;
		}
		auto entry = in_entries[index];
		out_entries[i] = list_entry_t(gathered.size(), entry.length);
		for (idx_t k = 0; k < entry.length; k++) {
			gathered.push_back(sel_t(entry.offset + k));
		}
	}
	idx_t child_size = gathered.size();
	ListVector::Reserve(result, child_size);
	auto &result_child = ListVector::GetChildMutable(result);
	ExpressionExecutor executor(state.GetContext(), element);
	for (idx_t offset = 0; offset < child_size; offset += STANDARD_VECTOR_SIZE) {
		auto len = MinValue<idx_t>(STANDARD_VECTOR_SIZE, child_size - offset);
		SelectionVector batch(len);
		for (idx_t k = 0; k < len; k++) {
			batch.set_index(k, gathered[offset + k]);
		}
		DataChunk chunk;
		chunk.InitializeEmpty(vector<LogicalType> {child.GetType()});
		chunk.data[0].Slice(child, batch, len);
		chunk.SetCardinality(len);
		Vector converted(element_target, len);
		executor.ExecuteExpression(chunk, converted);
		VectorOperations::Copy(converted, result_child, len, 0, offset);
	}
	ListVector::SetListSize(result, child_size);
	if (constant) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! The expression as text, with the keys of the kernels in it
string ExpressionFingerprint(const Expression &expr) {
	string out = expr.ToString();
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expr.Cast<BoundFunctionExpression>();
		if (auto *kernel = dynamic_cast<const SparkKernelData *>(function.BindInfo().get())) {
			out += "{" + kernel->key + "}";
		}
	}
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { out += "(" + ExpressionFingerprint(child) + ")"; });
	return out;
}

//! A leaf conversion: the value, its target type and its column path in Spark's error messages (`c`.`element`.`x`,
//! empty where there is no column)
using LeafConvert = std::function<ExprP(Builder &, ExprP, const LogicalType &, const string &)>;

//! `e` converted to `target` with `leaf` for every non-nested value: structs field by field (by position), lists and
//! maps element by element (DuckDB's own nested cast would convert the leaves with DuckDB's rules). `path` is the
//! column path of `e`, extended with the target field names, `element`, `key` and `value`.
ExprP ConvertNested(Builder &b, ExprP e, const LogicalType &target, const LeafConvert &leaf, const string &path = "") {
	auto source = Normalize(e->GetReturnType());
	if (source == target && IsNtzType(e->GetReturnType()) == IsNtzType(target)) {
		// (a TIMESTAMP_NTZ leaf and a TIMESTAMP one are not the same: the leaf conversion casts between them)
		return e;
	}
	auto sid = source.id(), tid = target.id();
	if (StructType::IsStruct(sid) && StructType::IsStruct(tid) &&
	    StructType::GetChildCount(source) == StructType::GetChildCount(target)) {
		// by position (also an unnamed ROW / TUPLE)
		auto &target_fields = StructType::GetChildTypes(target);
		vector<ExprP> fields;
		for (idx_t i = 0; i < target_fields.size(); i++) {
			auto field = b.Call("struct_extract_at", e->Copy(), b.Constant(Value::BIGINT(int64_t(i + 1))));
			auto field_path = path + ".`" + target_fields[i].first.GetIdentifierName() + "`";
			fields.push_back(ConvertNested(b, std::move(field), target_fields[i].second, leaf, field_path));
		}
		auto packed = b.Cast(b.Call("row", std::move(fields)), target);
		return b.Case(b.IsNull(std::move(e)), b.NullOf(target), std::move(packed));
	}
	if ((sid == LogicalTypeId::LIST && tid == LogicalTypeId::LIST) || (sid == LogicalTypeId::MAP && tid == LogicalTypeId::MAP)) {
		// a MAP is a LIST of STRUCT(key, value)
		auto source_child = ListType::GetChildType(source), target_child = ListType::GetChildType(target);
		shared_ptr<Expression> element =
		    ConvertNested(b, make_uniq<BoundReferenceExpression>(source_child, 0), target_child, leaf,
		                  sid == LogicalTypeId::LIST ? path + ".`element`" : path);
		// the element conversion is part of the name (with the keys of its kernels, which print alike):
		// kernels with the same name and arguments are deduplicated
		auto name = "spark_nested_convert@@" + ExpressionFingerprint(*element);
		ScalarFunction function(Identifier(name), {source}, target,
		                        [element, target_child](DataChunk &args, ExpressionState &state, Vector &result) {
			                        NestedListConvertKernel(args, state, result, *element, target_child);
		                        });
		function.SetFallible();
		return b.Kernel(function, std::move(e));
	}
	return leaf(b, std::move(e), target, path);
}

//! Spark widens integral seconds to long before TimeUnit.SECONDS.toMicros saturates.
void IntegralSecondsToTimestampKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto convert = [](int64_t seconds) -> optional<timestamp_t> {
		if (seconds < NumericLimits<int64_t>::Minimum() / Interval::MICROS_PER_SEC) {
			return timestamp_t(NumericLimits<int64_t>::Minimum());
		}
		if (seconds > NumericLimits<int64_t>::Maximum() / Interval::MICROS_PER_SEC) {
			// LONG_MAX is DuckDB's positive infinity, not a finite Spark instant. Keep NULL.
			return optional<timestamp_t>();
		}
		return timestamp_t(seconds * Interval::MICROS_PER_SEC);
	};
	UnaryExecutor::Execute<int64_t, timestamp_t>(args.data[0], result, args.size(), convert);
}

//! seconds since the epoch (a DOUBLE or a DECIMAL) as an instant: Spark's doubleToTimestamp (NaN and infinities
//! NULL, (long)(d * 1e6) saturating) and decimalToTimestamp ((d * 1e6).longValue: truncated, the low 64 bits)
void NumberToInstantKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &input = args.data[0];
	auto &type = input.GetType();
	auto count = args.size();
	UnifiedVectorFormat data;
	input.ToUnifiedFormat(count, data);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<timestamp_tz_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < count; i++) {
		auto index = data.sel->get_index(i);
		if (!data.validity.RowIsValid(index)) {
			validity.SetInvalid(i);
			continue;
		}
		int64_t micros;
		if (type.id() == LogicalTypeId::DOUBLE) {
			auto d = UnifiedVectorFormat::GetData<double>(data)[index];
			if (!std::isfinite(d)) {
				validity.SetInvalid(i);
				continue;
			}
			auto scaled = d * double(Interval::MICROS_PER_SEC);
			micros = scaled >= 9.223372036854775807e18    ? NumericLimits<int64_t>::Maximum()
			         : scaled <= -9.223372036854775808e18 ? NumericLimits<int64_t>::Minimum()
			                                              : int64_t(scaled);
		} else {
			hugeint_t unscaled;
			switch (type.InternalType()) {
			case PhysicalType::INT16:
				unscaled = hugeint_t(UnifiedVectorFormat::GetData<int16_t>(data)[index]);
				break;
			case PhysicalType::INT32:
				unscaled = hugeint_t(UnifiedVectorFormat::GetData<int32_t>(data)[index]);
				break;
			case PhysicalType::INT64:
				unscaled = hugeint_t(UnifiedVectorFormat::GetData<int64_t>(data)[index]);
				break;
			default:
				unscaled = UnifiedVectorFormat::GetData<hugeint_t>(data)[index];
				break;
			}
			int scale = DecimalType::GetScale(type);
			// Spark multiplies a Scala BigDecimal (MathContext DECIMAL128) by 1000000: a product of more than 34
			// digits is rounded HALF_EVEN to 34 digits. The six trailing zeros go first, so only an unscaled value
			// of more than 34 digits is rounded (to 34)
			hugeint_t magnitude = unscaled < hugeint_t(0) ? -unscaled : unscaled;
			if (magnitude >= Hugeint::POWERS_OF_TEN[34]) {
				int drop = 0;
				while (drop + 34 < 38 && magnitude >= Hugeint::POWERS_OF_TEN[34 + drop]) {
					drop++;
				}
				auto divisor = Hugeint::POWERS_OF_TEN[drop];
				hugeint_t q = magnitude / divisor, r = magnitude - q * divisor;
				hugeint_t twice = r * hugeint_t(2);
				if (twice > divisor || (twice == divisor && (q.lower & 1))) {
					q += hugeint_t(1);
				}
				unscaled = unscaled < hugeint_t(0) ? -q : q;
				scale -= drop; // the same value with `drop` fewer digits (scale may become negative)
			}
			uint64_t low;
			if (scale < 0) {
				uint64_t factor = 1;
				for (int k = 0; k < 6 - scale; k++) {
					factor *= 10; // wraps like the low 64 bits of 10^(6 - scale)
				}
				low = unscaled.lower * factor;
			} else if (scale >= 6) {
				low = (unscaled / Hugeint::POWERS_OF_TEN[scale - 6]).lower;
			} else {
				// the low 64 bits of a product only depend on the low 64 bits of its factors
				low = unscaled.lower * uint64_t(Hugeint::POWERS_OF_TEN[6 - scale].lower);
			}
			micros = int64_t(low);
		}
		if (!timestamp_t(micros).IsFinite()) {
			// DuckDB's infinities: not a Spark timestamp
			validity.SetInvalid(i);
			continue;
		}
		out[i] = timestamp_tz_t(micros);
	}
	if (count == 1 && args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! microseconds as DECIMAL(25, 6) seconds (the unscaled value is the microseconds)
void MicrosAsSecondsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, hugeint_t>(args.data[0], result, args.size(),
	                                           [](int64_t micros) { return hugeint_t(micros); });
}

ExprP SparkDecimalResult(Builder &b, ExprP value, const LogicalType &target);

ExprP SparkCast(Builder &b, ExprP e, const LogicalType &target, bool ntz = false) {
	if (IsNtzType(e->GetReturnType()) && target.id() == LogicalTypeId::TIMESTAMP) {
		// TIMESTAMP_NTZ to TIMESTAMP moves a DST gap time forward; to its own type nothing changes
		return IsNtzType(target) ? std::move(e) : b.OperandCast(std::move(e), target);
	}
	auto source = Normalize(e->GetReturnType());
	if (source == target) {
		return e;
	}
	if (IsNull(source)) {
		return CastNullType(b, std::move(e), target);
	}
	if (IsString(target)) {
		return ToSparkString(b, std::move(e));
	}
	if (source.id() == LogicalTypeId::INTERVAL && (IsIntegral(target) || IsDecimal(target))) {
		return IntervalToNumber(b, std::move(e), target, true);
	}
	if (IsIntegral(target)) {
		if (IsString(source)) {
			return b.Kernel(StringToIntegralFunction(target), std::move(e));
		}
		if (IsFloating(source)) {
			return b.Kernel(DoubleToIntegralFunction(target), b.Cast(std::move(e), LogicalType::DOUBLE));
		}
		if (IsIntegral(source)) {
			if (IntegralRank(source) <= IntegralRank(target)) {
				return b.Cast(std::move(e), target);
			}
			return b.Kernel(NarrowFunction(source, target), std::move(e));
		}
		if (IsDecimal(source)) {
			// Spark's Decimal.toLong keeps the low 64 bits of the integer part; narrower types wrap from there
			auto whole = b.Cast(b.Call("trunc", std::move(e)), LogicalType::HUGEINT);
			auto as_long = b.Kernel(ScalarFunction(Identifier("spark_low_bits"), {LogicalType::HUGEINT},
			                                       LogicalType::BIGINT, HugeintLowBitsKernel),
			                        std::move(whole));
			if (target.id() == LogicalTypeId::BIGINT) {
				return as_long;
			}
			return b.Kernel(NarrowFunction(LogicalType::BIGINT, target), std::move(as_long));
		}
		if (IsDecimal(source) || IsLargeIntegral(source)) {
			auto truncated = IsDecimal(source) ? b.Call("trunc", std::move(e)) : std::move(e);
			auto as_long = b.Cast(std::move(truncated), LogicalType::BIGINT, true);
			if (target.id() == LogicalTypeId::BIGINT) {
				return as_long;
			}
			return b.Kernel(NarrowFunction(LogicalType::BIGINT, target), std::move(as_long));
		}
		if (source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ) {
			if (source.id() == LogicalTypeId::TIMESTAMP) {
				e = WallToInstant(b, std::move(e));
			}
			auto seconds = b.Call("floor", b.Call("epoch", std::move(e)));
			auto as_long = b.Cast(std::move(seconds), LogicalType::BIGINT, true);
			if (target.id() == LogicalTypeId::BIGINT) {
				return as_long;
			}
			return b.Kernel(NarrowFunction(LogicalType::BIGINT, target), std::move(as_long));
		}
		if (source.id() == LogicalTypeId::DATE) {
			return b.NullOf(target);
		}
	}
	if (IsFloating(target)) {
		if (IsString(source)) {
			return b.Cast(b.Call("trim", std::move(e)), target, true);
		}
		if (source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ) {
			if (source.id() == LogicalTypeId::TIMESTAMP) {
				e = WallToInstant(b, std::move(e));
			}
			return b.Cast(b.Call("epoch", std::move(e)), target, true);
		}
		if (source.id() == LogicalTypeId::DATE) {
			return b.NullOf(target);
		}
	}
	if (IsDecimal(target)) {
		if (IsString(source)) {
			auto trimmed = b.Kernel(ScalarFunction(Identifier("spark_wide_decimal_guard"), {LogicalType::VARCHAR},
			                                       LogicalType::VARCHAR, WideDecimalGuardKernel),
			                        b.Call("trim", std::move(e)));
			vector<ExprP> options;
			options.push_back(b.Cast(trimmed->Copy(), target, true));
			options.push_back(b.Cast(b.Cast(std::move(trimmed), LogicalType::DOUBLE, true), target, true));
			return b.Coalesce(std::move(options));
		}
		if (source.id() == LogicalTypeId::DATE) {
			return b.NullOf(target);
		}
		if (source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ) {
			// Spark: the exact seconds (microseconds / 10^6) changed to the target's precision (HALF_UP, NULL when
			// out of range)
			if (source.id() == LogicalTypeId::TIMESTAMP) {
				e = WallToInstant(b, std::move(e));
			}
			// Spark: Decimal(timestampToDouble(t)), and Decimal(Double) goes through Double.toString (the shortest
			// decimal that reads back as the double: 1709202600.123456, not the double's binary expansion)
			return b.Cast(b.Cast(b.Call("epoch", std::move(e)), LogicalType::VARCHAR), target, true);
		}
	}
	if (target.id() == LogicalTypeId::BOOLEAN) {
		if (source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ) {
			// Spark: the instant's microseconds since the epoch are not 0
			if (source.id() == LogicalTypeId::TIMESTAMP) {
				e = WallToInstant(b, std::move(e));
			}
			return b.Compare(ExpressionType::COMPARE_NOTEQUAL, b.Call("epoch_us", std::move(e)),
			                 b.Constant(Value::BIGINT(0)));
		}
		if (IsString(source)) {
			return b.Kernel(ScalarFunction(Identifier("spark_string_to_boolean"), {LogicalType::VARCHAR},
			                               LogicalType::BOOLEAN, StringToBooleanKernel),
			                std::move(e));
		}
		if (source.id() == LogicalTypeId::DATE) {
			return b.NullOf(target);
		}
		if (source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ) {
			// Spark: true unless the instant is the epoch itself
			if (source.id() == LogicalTypeId::TIMESTAMP) {
				e = WallToInstant(b, std::move(e));
			}
			return b.Compare(ExpressionType::COMPARE_NOTEQUAL, b.Call("epoch_us", std::move(e)),
			                 b.Constant(Value::BIGINT(0)));
		}
	}
	if (target.id() == LogicalTypeId::DATE) {
		if (IsString(source)) {
			return b.Kernel(ScalarFunction(Identifier("spark_string_to_date"), {LogicalType::VARCHAR},
			                               LogicalType::DATE, StringToDateKernel<false>),
			                std::move(e));
		}
		if (IsNumeric(source) || source.id() == LogicalTypeId::BOOLEAN) {
			return b.NullOf(target);
		}
	}
	if (target.id() == LogicalTypeId::TIMESTAMP) {
		if (IsString(source)) {
			Value session_zone;
			if (!ntz && b.context.TryGetCurrentSetting(Identifier("TimeZone"), session_zone) && !session_zone.IsNull()) {
				// a time without a date is on today's date
				auto zone = session_zone.ToString();
				ScalarFunction today(Identifier("spark_string_today_time@@" + zone), {LogicalType::VARCHAR},
				                     LogicalType::VARCHAR, [zone](DataChunk &args, ExpressionState &state, Vector &result) {
					                     StringTodayTimeKernel(state.GetContext(), zone, args, result);
				                     });
				e = b.Kernel(today, b.Cast(std::move(e), LogicalType::VARCHAR));
			}
			auto wall = [&](ExprP arg) {
				return b.Kernel(ScalarFunction(Identifier("spark_string_to_timestamp"), {LogicalType::VARCHAR},
				                               LogicalType::TIMESTAMP, StringToTimestampKernel),
				                std::move(arg));
			};
			// a zone designator in the string (offset or zone name) is applied: the result is the wall clock time of
			// the instant in the session time zone
			auto kind = b.Kernel(ScalarFunction(Identifier("spark_string_zone_kind"), {LogicalType::VARCHAR},
			                                    LogicalType::INTEGER, StringZoneKindKernel),
			                     e->Copy());
			auto name = b.Kernel(ScalarFunction(Identifier("spark_string_zone_name"), {LogicalType::VARCHAR},
			                                    LogicalType::VARCHAR, StringZoneNameKernel),
			                     e->Copy());
			auto offset_case = b.Cast(b.Call("timezone", b.Constant(Value("UTC")), wall(e->Copy())), LogicalType::TIMESTAMP);
			// no zone text: a placeholder zone keeps constant folding from evaluating ICU's timezone with ''
			auto no_name = b.Compare(ExpressionType::COMPARE_EQUAL, name->Copy(), b.Constant(Value("")));
			auto safe_name = b.Case(std::move(no_name), b.Constant(Value("UTC")), std::move(name));
			auto named_case = b.Cast(WallToInstantJava(b, std::move(safe_name), wall(e->Copy())), LogicalType::TIMESTAMP, true);
			auto is_kind = [&](int32_t k) {
				return b.Compare(ExpressionType::COMPARE_EQUAL, kind->Copy(), b.Constant(Value::INTEGER(k)));
			};
			if (ntz) {
				// Spark's cast to TIMESTAMP_NTZ (stringToTimestampWithoutTimeZone) validates a zone in the text and
				// ignores it; an invalid zone is NULL (CAST_INVALID_INPUT under ANSI)
				return wall(b.Kernel(ScalarFunction(Identifier("spark_string_without_ntz_zone"), {LogicalType::VARCHAR},
				                                    LogicalType::VARCHAR, StringWithoutNtzZoneKernel),
				                     std::move(e)));
			}
			return b.Case(is_kind(0), NormalizeWall(b, wall(e->Copy())),
			              b.Case(is_kind(1), std::move(offset_case), std::move(named_case)));
		}
		if (IsIntegral(source) && SessionZoneIsUtc(b)) {
			// seconds since the epoch as the wall clock of a UTC session; the TIMESTAMPTZ path below depends on the
			// ICU calendar setting
			ScalarFunction function(Identifier("spark_integral_seconds_to_timestamp"), {LogicalType::BIGINT},
			                        LogicalType::TIMESTAMP, IntegralSecondsToTimestampKernel);
			function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
			return b.Kernel(function, b.Cast(std::move(e), LogicalType::BIGINT));
		}
		if (IsFloating(source) || IsDecimal(source)) {
			// Spark's doubleToTimestamp / decimalToTimestamp: NaN and infinities are NULL, a double saturates, a
			// decimal keeps the low 64 bits of its microseconds
			auto input = IsFloating(source) ? b.Cast(std::move(e), LogicalType::DOUBLE) : std::move(e);
			auto input_type = input->GetReturnType();
			auto instant = b.Kernel(ScalarFunction(Identifier("spark_number_to_instant"), {input_type},
			                                       LogicalType::TIMESTAMP_TZ, NumberToInstantKernel),
			                        std::move(input));
			return b.Cast(std::move(instant), target, true);
		}
		if (IsIntegral(source)) {
			// seconds since the epoch as an instant, saturating like Spark's TimeUnit.SECONDS.toMicros (DuckDB's
			// to_timestamp raises past its range); the session zone's wall clock of it
			ScalarFunction function(Identifier("spark_integral_seconds_to_instant"), {LogicalType::BIGINT},
			                        LogicalType::TIMESTAMP_TZ, IntegralSecondsToTimestampKernel);
			function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
			return b.Cast(b.Kernel(function, b.Cast(std::move(e), LogicalType::BIGINT)), target, true);
		}
		if (IsNumeric(source)) {
			auto tz = b.Call("to_timestamp", b.Cast(std::move(e), LogicalType::DOUBLE));
			return b.Cast(std::move(tz), target, true);
		}
		if (source.id() == LogicalTypeId::BOOLEAN) {
			// true is the instant one microsecond after the epoch, false the epoch itself, as session wall clocks
			auto seconds_type = LogicalType::DECIMAL(7, 6);
			auto seconds = b.Case(e->Copy(), b.Constant(Value::DECIMAL(int32_t(1), 7, 6)),
			                      b.Constant(Value::DECIMAL(int32_t(0), 7, 6)));
			auto instant = b.Kernel(ScalarFunction(Identifier("spark_number_to_instant"), {seconds_type},
			                                       LogicalType::TIMESTAMP_TZ, NumberToInstantKernel),
			                        std::move(seconds));
			return b.Case(b.IsNull(std::move(e)), b.NullOf(target), b.Cast(std::move(instant), target, true));
		}
	}
	if (target.id() == LogicalTypeId::BLOB && IsIntegral(source)) {
		return b.Kernel(IntegralToBlobFunction(source), std::move(e));
	}
	if (target.id() == LogicalTypeId::BLOB && IsString(source)) {
		return b.Kernel(
		    ScalarFunction(Identifier("spark_string_to_binary"), {LogicalType::VARCHAR}, LogicalType::BLOB, StringToBlobKernel),
		    std::move(e));
	}
	if ((StructType::IsStruct(source.id()) && StructType::IsStruct(target.id()) &&
	     StructType::GetChildCount(source) == StructType::GetChildCount(target)) ||
	    (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) ||
	    (source.id() == LogicalTypeId::MAP && target.id() == LogicalTypeId::MAP)) {
		// Spark casts structs by position and every leaf with its own CAST rules
		return ConvertNested(b, std::move(e), target, [](Builder &b, ExprP leaf, const LogicalType &type, const string &) {
			return SparkCast(b, std::move(leaf), type, IsNtzType(type));
		});
	}
	return b.Cast(std::move(e), target, true);
}

//! limit_value(n): the LIMIT count. Spark rejects a LIMIT that is not an integer when it analyzes the query; DuckDB
//! (since v2.0.1) evaluates a constant LIMIT at run time, so a value it cannot use as a count (LIMIT 'a', LIMIT
//! DATE'2024-01-01', LIMIT array(1)) is checked here, while binding, as DuckDB v2.0.0 did.
ExprP BindLimitValue(FunctionBindExpressionInput &input) {
	CheckArgs(input, "limit_value", 1, 2);
	auto e = Arg(input, 0);
	if (e->HasParameter()) {
		return e;
	}
	if (InStrictDialect(input.context) && input.children.size() == 2 && input.children[1]->IsFoldable() &&
	    !ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).GetValue<bool>()) {
		throw BinderException("[INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE] The limit like expression \"%s\" is "
		                      "invalid. The limit expression must evaluate to a constant value.",
		                      e->ToString());
	}
	if (InStrictDialect(input.context)) {
		// CheckAnalysis: the limit expression must be an INT (not a BIGINT, a decimal, a string or a NULL)
		auto &type = e->GetReturnType();
		bool is_int = type.id() == LogicalTypeId::INTEGER && !type.HasAlias();
		if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
			is_int = IntegerLiteral::GetType(type).id() == LogicalTypeId::INTEGER;
		}
		if (!is_int) {
			throw BinderException("[INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE] The limit like expression \"%s\" is "
			                      "invalid. The limit expression must be integer type, but got \"%s\".",
			                      e->ToString(), StringUtil::Upper(SparkTypeName(e->GetReturnType())));
		}
	}
	if (!e->IsFoldable()) {
		return e;
	}
	Value value;
	if (ExpressionExecutor::TryEvaluateScalar(input.context, *e, value) &&
	    value.TryCastAs(input.context, LogicalType::BIGINT)) {
		return e;
	}
	throw BinderException("[INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE] The limit like expression \"%s\" is invalid. The "
	                      "limit expression must be integer type, but got \"%s\".",
	                      e->ToString(), StringUtil::Upper(SparkTypeName(e->GetReturnType())));
}

//! typed_literal(CAST(n AS BIGINT)): the value of a typed integral literal (1L, 1S, 1Y) as a constant
ExprP BindTypedLiteral(FunctionBindExpressionInput &input) {
	CheckArgs(input, "typed_literal", 1, 1);
	auto e = Arg(input, 0);
	if (!e->IsFoldable()) {
		return e;
	}
	// a cast of the number as a constant: what DecimalOperandType recognizes as a literal (a CAST the user wrote is
	// not one, see BindCastValue); kept as a cast node so VALUES lists type it like before
	auto target = e->GetReturnType();
	auto value = ExpressionExecutor::EvaluateScalar(input.context, *e);
	auto number = make_uniq<BoundConstantExpression>(value.IsNull() ? Value(LogicalType::BIGINT)
	                                                                : value.DefaultCastAs(LogicalType::BIGINT));
	return BoundCastExpression::AddCastToType(input.context, std::move(number), target);
}

void IdentityKernel(DataChunk &args, ExpressionState &, Vector &result) {
	// Reinterpret, not Reference: the result can be an alias of the argument's type (MarkNtz: TIMESTAMP in,
	// spark_timestamp_ntz out), which Reference rejects in builds with assertions; the physical type is the same
	result.Reinterpret(args.data[0]);
}

//! TIMESTAMP_NTZ and TIMESTAMP are one DuckDB type: a value known to be a TIMESTAMP_NTZ (a typed literal, a CAST to
//! TIMESTAMP_NTZ, to_timestamp_ntz, make_timestamp_ntz) is wrapped in this identity kernel for the functions that read it
//! value_type: the type of the marked value. A function argument (as_timestamp) is a plain TIMESTAMP; a value produced as a
//! TIMESTAMP_NTZ (a literal, a CAST, to_timestamp_ntz, make_timestamp_ntz) has the TIMESTAMP_NTZ alias type, so that
//! combining it with a TIMESTAMP (VALUES rows, INSERT into a TIMESTAMP column) casts it as Spark does.
ExprP MarkNtz(Builder &b, ExprP e, bool produced = false) {
	return b.Kernel(ScalarFunction(Identifier("spark_ntz_value"), {LogicalType::TIMESTAMP},
	                               produced ? NtzType() : LogicalType::TIMESTAMP, IdentityKernel),
	                b.Cast(std::move(e), LogicalType::TIMESTAMP));
}

bool IsKnownNtz(const Expression &expr) {
	if (IsNtzType(expr.GetReturnType())) {
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &bind_info = expr.Cast<BoundFunctionExpression>().BindInfo();
	auto kernel = dynamic_cast<const SparkKernelData *>(bind_info.get());
	return kernel && StringUtil::StartsWith(kernel->key, "spark_ntz_value");
}

//! The value of a known TIMESTAMP_NTZ without the marker: an explicit CAST to TIMESTAMP makes it a plain TIMESTAMP
ExprP StripNtz(Builder &b, ExprP e) {
	if (IsNtzType(e->GetReturnType())) {
		return b.Cast(std::move(e), LogicalType::TIMESTAMP);
	}
	if (IsKnownNtz(*e)) {
		return std::move(e->Cast<BoundFunctionExpression>().GetChildrenMutable()[0]);
	}
	return e;
}

//===----------------------------------------------------------------------===//
// spark_strict: argument types Spark's analyzer rejects (generated from Spark's answers, spark_arg_types.inc)
//===----------------------------------------------------------------------===//
namespace ArgKind {
enum : uint32_t {
	NULL_ = 1u << 0, BOOLEAN = 1u << 1, TINYINT = 1u << 2, SMALLINT = 1u << 3, INTEGER = 1u << 4, BIGINT = 1u << 5,
	FLOAT = 1u << 6, DOUBLE = 1u << 7, DECIMAL = 1u << 8, STRING = 1u << 9, BINARY = 1u << 10, DATE = 1u << 11,
	TIMESTAMP = 1u << 12, INTERVAL = 1u << 13, LIST = 1u << 14, MAP = 1u << 15, STRUCT = 1u << 16
};
} // namespace ArgKind
#define NULL NULL_
struct ArgTypeRule {
	const char *function;
	idx_t position;
	uint32_t rejected;
};
const ArgTypeRule ARG_TYPE_RULES[] = {
#include "spark_arg_types.inc"
};
#undef NULL

const unordered_map<string, uint32_t> &ArgTypeRules() {
	static const auto rules = [] {
		unordered_map<string, uint32_t> map;
		for (auto &rule : ARG_TYPE_RULES) {
			map[string(rule.function) + "/" + to_string(rule.position)] = rule.rejected;
		}
		return map;
	}();
	return rules;
}

uint32_t ArgKindOf(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::SQLNULL:
		return ArgKind::NULL_;
	case LogicalTypeId::BOOLEAN:
		return ArgKind::BOOLEAN;
	case LogicalTypeId::TINYINT:
		return ArgKind::TINYINT;
	case LogicalTypeId::SMALLINT:
		return ArgKind::SMALLINT;
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::INTEGER_LITERAL:
		return ArgKind::INTEGER;
	case LogicalTypeId::BIGINT:
		return ArgKind::BIGINT;
	case LogicalTypeId::FLOAT:
		return ArgKind::FLOAT;
	case LogicalTypeId::DOUBLE:
		return ArgKind::DOUBLE;
	case LogicalTypeId::DECIMAL:
		return ArgKind::DECIMAL;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::STRING_LITERAL:
		return ArgKind::STRING;
	case LogicalTypeId::BLOB:
		return ArgKind::BINARY;
	case LogicalTypeId::DATE:
		return ArgKind::DATE;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return ArgKind::TIMESTAMP;
	case LogicalTypeId::INTERVAL:
		return ArgKind::INTERVAL;
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
		return ArgKind::LIST;
	case LogicalTypeId::MAP:
		return ArgKind::MAP;
	case LogicalTypeId::STRUCT:
		return ArgKind::STRUCT;
	default:
		return 0;
	}
}

//===----------------------------------------------------------------------===//
// Spark's declared input types of function arguments (spark_arg_specs.inc, generated by scripts/gen_arg_type_rules.py
// from the `inputTypes` of Spark's expression classes, test/spark35_arg_types.json): which argument types an argument
// slot accepts and the implicit cast Spark's analyzer applies (TypeCoercion / AnsiTypeCoercion.implicitCast)
//===----------------------------------------------------------------------===//
namespace {

//! Spark's data types, as far as an argument check tells them apart
enum class SparkKind : uint8_t {
	VOID, BOOLEAN, BYTE, SHORT, INT, LONG, FLOAT, DOUBLE, DECIMAL, STRING, BINARY, DATE, TIMESTAMP, TIMESTAMP_NTZ,
	INTERVAL_DT, INTERVAL_YM, CALENDAR,
	INTERVAL, // a DuckDB INTERVAL whose Spark type is not known (a table column): never rejected for its kind
	ARRAY, MAP, STRUCT, OTHER
};

bool KindIsNumeric(SparkKind k) {
	return k >= SparkKind::BYTE && k <= SparkKind::DECIMAL;
}
bool KindIsIntegral(SparkKind k) {
	return k >= SparkKind::BYTE && k <= SparkKind::LONG;
}
bool KindIsDatetime(SparkKind k) {
	return k == SparkKind::DATE || k == SparkKind::TIMESTAMP || k == SparkKind::TIMESTAMP_NTZ;
}
//! Spark's AtomicType (numbers, strings, binary, boolean, datetimes and the ANSI intervals, not CalendarInterval)
bool KindIsAtomic(SparkKind k) {
	return (k >= SparkKind::BOOLEAN && k <= SparkKind::INTERVAL_YM) || k == SparkKind::INTERVAL;
}

SparkKind KindOfType(const LogicalType &type) {
	if (IsNtzType(type)) {
		return SparkKind::TIMESTAMP_NTZ;
	}
	if (IsCalendarInterval(type)) {
		return SparkKind::CALENDAR;
	}
	int start, end;
	if (SparkIntervalRange(type, start, end)) {
		return start < 2 ? SparkKind::INTERVAL_YM : SparkKind::INTERVAL_DT;
	}
	switch (type.id()) {
	case LogicalTypeId::SQLNULL:
		return SparkKind::VOID;
	case LogicalTypeId::BOOLEAN:
		return SparkKind::BOOLEAN;
	case LogicalTypeId::TINYINT:
		return SparkKind::BYTE;
	case LogicalTypeId::SMALLINT:
		return SparkKind::SHORT;
	case LogicalTypeId::INTEGER:
		return SparkKind::INT;
	case LogicalTypeId::INTEGER_LITERAL:
		return KindOfType(IntegerLiteral::GetType(type));
	case LogicalTypeId::BIGINT:
		return SparkKind::LONG;
	case LogicalTypeId::FLOAT:
		return SparkKind::FLOAT;
	case LogicalTypeId::DOUBLE:
		return SparkKind::DOUBLE;
	case LogicalTypeId::DECIMAL:
		return SparkKind::DECIMAL;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::STRING_LITERAL:
		return SparkKind::STRING;
	case LogicalTypeId::BLOB:
		return SparkKind::BINARY;
	case LogicalTypeId::DATE:
		return SparkKind::DATE;
	case LogicalTypeId::TIMESTAMP:
		return SparkKind::TIMESTAMP;
	case LogicalTypeId::INTERVAL:
		return SparkKind::INTERVAL;
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
		return SparkKind::ARRAY;
	case LogicalTypeId::MAP:
		return SparkKind::MAP;
	case LogicalTypeId::STRUCT:
		return SparkKind::STRUCT;
	default:
		return SparkKind::OTHER;
	}
}

//! One of Spark's AbstractDataTypes, parsed from the spec text of spark_arg_specs.inc
struct TypeSpec {
	enum Tag : uint8_t {
		CONCRETE, NUMERIC, INTEGRAL, FRACTIONAL, DECIMAL_ANY, ANY_TIMESTAMP, ANY, ARRAY_ANY, MAP_ANY, STRUCT_ANY,
		DT_ANY, YM_ANY, ARRAY_OF, COLLECTION
	} tag = ANY;
	SparkKind kind = SparkKind::OTHER; // CONCRETE
	uint8_t width = 0, scale = 0;      // CONCRETE DECIMAL
	bool elements_not_null = false;    // ARRAY_OF: ArrayType(element, containsNull = false)
	vector<TypeSpec> children;         // COLLECTION members, ARRAY_OF element
};

TypeSpec ParseTypeSpec(const string &text) {
	TypeSpec spec;
	if (!text.empty() && text.front() == '(' && text.back() == ')') {
		spec.tag = TypeSpec::COLLECTION;
		idx_t depth = 0, start = 1;
		for (idx_t i = 1; i + 1 < text.size(); i++) {
			char c = text[i];
			depth += (c == '(' || c == '<') ? 1 : 0;
			depth -= (c == ')' || c == '>') ? 1 : 0;
			if (c == '|' && depth == 0) {
				spec.children.push_back(ParseTypeSpec(text.substr(start, i - start)));
				start = i + 1;
			}
		}
		spec.children.push_back(ParseTypeSpec(text.substr(start, text.size() - 1 - start)));
		return spec;
	}
	if (StringUtil::StartsWith(text, "array<") || StringUtil::StartsWith(text, "array!<")) {
		spec.tag = TypeSpec::ARRAY_OF;
		spec.elements_not_null = text[5] == '!';
		auto start = spec.elements_not_null ? 7 : 6;
		spec.children.push_back(ParseTypeSpec(text.substr(start, text.size() - start - 1)));
		return spec;
	}
	if (StringUtil::StartsWith(text, "decimal(")) {
		spec.tag = TypeSpec::CONCRETE;
		spec.kind = SparkKind::DECIMAL;
		auto comma = text.find(',');
		spec.width = uint8_t(std::stoi(text.substr(8, comma - 8)));
		spec.scale = uint8_t(std::stoi(text.substr(comma + 1)));
		return spec;
	}
	static const unordered_map<string, TypeSpec::Tag> ABSTRACT = {
	    {"numeric", TypeSpec::NUMERIC},     {"integral", TypeSpec::INTEGRAL},   {"fractional", TypeSpec::FRACTIONAL},
	    {"decimal", TypeSpec::DECIMAL_ANY}, {"any_timestamp", TypeSpec::ANY_TIMESTAMP}, {"any", TypeSpec::ANY},
	    {"array", TypeSpec::ARRAY_ANY},     {"map", TypeSpec::MAP_ANY},         {"struct", TypeSpec::STRUCT_ANY},
	    {"interval_dt", TypeSpec::DT_ANY},  {"interval_ym", TypeSpec::YM_ANY}};
	auto abstract = ABSTRACT.find(text);
	if (abstract != ABSTRACT.end()) {
		spec.tag = abstract->second;
		return spec;
	}
	static const unordered_map<string, SparkKind> CONCRETE = {
	    {"void", SparkKind::VOID},       {"boolean", SparkKind::BOOLEAN},  {"tinyint", SparkKind::BYTE},
	    {"smallint", SparkKind::SHORT},  {"int", SparkKind::INT},          {"bigint", SparkKind::LONG},
	    {"float", SparkKind::FLOAT},     {"double", SparkKind::DOUBLE},    {"string", SparkKind::STRING},
	    {"binary", SparkKind::BINARY},   {"date", SparkKind::DATE},        {"timestamp", SparkKind::TIMESTAMP},
	    {"timestamp_ntz", SparkKind::TIMESTAMP_NTZ}, {"interval", SparkKind::CALENDAR}};
	auto concrete = CONCRETE.find(text);
	spec.tag = TypeSpec::CONCRETE;
	spec.kind = concrete == CONCRETE.end() ? SparkKind::OTHER : concrete->second;
	return spec;
}

//! The element type of a LIST or a fixed-size ARRAY (both are Spark arrays)
const LogicalType &ElementType(const LogicalType &type) {
	return type.id() == LogicalTypeId::ARRAY ? ArrayType::GetChildType(type) : ListType::GetChildType(type);
}

//! Spark's AbstractDataType.acceptsType
bool SpecAccepts(const TypeSpec &spec, const LogicalType &type) {
	auto kind = KindOfType(type);
	switch (spec.tag) {
	case TypeSpec::ANY:
		return true;
	case TypeSpec::NUMERIC:
		return KindIsNumeric(kind);
	case TypeSpec::INTEGRAL:
		return KindIsIntegral(kind);
	case TypeSpec::FRACTIONAL:
		return kind == SparkKind::FLOAT || kind == SparkKind::DOUBLE || kind == SparkKind::DECIMAL;
	case TypeSpec::DECIMAL_ANY:
		return kind == SparkKind::DECIMAL;
	case TypeSpec::ANY_TIMESTAMP:
		return kind == SparkKind::TIMESTAMP || kind == SparkKind::TIMESTAMP_NTZ;
	case TypeSpec::ARRAY_ANY:
		return kind == SparkKind::ARRAY;
	case TypeSpec::MAP_ANY:
		return kind == SparkKind::MAP;
	case TypeSpec::STRUCT_ANY:
		return kind == SparkKind::STRUCT;
	case TypeSpec::DT_ANY:
		return kind == SparkKind::INTERVAL_DT || kind == SparkKind::INTERVAL;
	case TypeSpec::YM_ANY:
		return kind == SparkKind::INTERVAL_YM || kind == SparkKind::INTERVAL;
	case TypeSpec::ARRAY_OF:
		return kind == SparkKind::ARRAY && SpecAccepts(spec.children[0], ElementType(type));
	case TypeSpec::COLLECTION:
		for (auto &child : spec.children) {
			if (SpecAccepts(child, type)) {
				return true;
			}
		}
		return false;
	case TypeSpec::CONCRETE:
		if (kind == SparkKind::INTERVAL) {
			return spec.kind == SparkKind::CALENDAR;
		}
		if (kind != spec.kind) {
			return false;
		}
		return kind != SparkKind::DECIMAL ||
		       (DecimalType::GetWidth(type) == spec.width && DecimalType::GetScale(type) == spec.scale);
	}
	return false;
}

//! The DuckDB type of a concrete Spark type (OTHER: none)
bool ConcreteLogicalType(SparkKind kind, uint8_t width, uint8_t scale, LogicalType &result) {
	switch (kind) {
	case SparkKind::BOOLEAN:
		result = LogicalType::BOOLEAN;
		return true;
	case SparkKind::BYTE:
		result = LogicalType::TINYINT;
		return true;
	case SparkKind::SHORT:
		result = LogicalType::SMALLINT;
		return true;
	case SparkKind::INT:
		result = LogicalType::INTEGER;
		return true;
	case SparkKind::LONG:
		result = LogicalType::BIGINT;
		return true;
	case SparkKind::FLOAT:
		result = LogicalType::FLOAT;
		return true;
	case SparkKind::DOUBLE:
		result = LogicalType::DOUBLE;
		return true;
	case SparkKind::DECIMAL:
		result = LogicalType::DECIMAL(width, scale);
		return true;
	case SparkKind::STRING:
		result = LogicalType::VARCHAR;
		return true;
	case SparkKind::BINARY:
		result = LogicalType::BLOB;
		return true;
	case SparkKind::DATE:
		result = LogicalType::DATE;
		return true;
	case SparkKind::TIMESTAMP:
		result = LogicalType::TIMESTAMP;
		return true;
	case SparkKind::TIMESTAMP_NTZ:
		result = NtzType();
		return true;
	default:
		return false;
	}
}

//! The outcome of Spark's implicit cast of an argument: KEEP (accepted as it is, or a cast the dialect does not
//! express), CAST to `target`, or REJECT (DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE)
enum class ArgCoercion : uint8_t { KEEP, CAST, REJECT };

//! AbstractDataType.defaultConcreteType
ArgCoercion DefaultConcrete(const TypeSpec &spec, LogicalType &target) {
	switch (spec.tag) {
	case TypeSpec::NUMERIC:
	case TypeSpec::FRACTIONAL:
		target = LogicalType::DOUBLE;
		return ArgCoercion::CAST;
	case TypeSpec::INTEGRAL:
		target = LogicalType::BIGINT;
		return ArgCoercion::CAST;
	case TypeSpec::DECIMAL_ANY:
		target = LogicalType::DECIMAL(38, 18);
		return ArgCoercion::CAST;
	case TypeSpec::ANY_TIMESTAMP:
		target = LogicalType::TIMESTAMP;
		return ArgCoercion::CAST;
	case TypeSpec::COLLECTION:
		return DefaultConcrete(spec.children[0], target);
	case TypeSpec::CONCRETE:
		return ConcreteLogicalType(spec.kind, spec.width, spec.scale, target) ? ArgCoercion::CAST : ArgCoercion::KEEP;
	case TypeSpec::ARRAY_ANY:
		// ArrayType.defaultConcreteType: array<void>
		target = LogicalType::LIST(LogicalType::SQLNULL);
		return ArgCoercion::CAST;
	default:
		return ArgCoercion::KEEP; // a NULL of a map / struct / interval type: the function's own bind types it
	}
}

LogicalType DecimalForKind(SparkKind kind) {
	switch (kind) {
	case SparkKind::BYTE:
		return LogicalType::DECIMAL(3, 0);
	case SparkKind::SHORT:
		return LogicalType::DECIMAL(5, 0);
	case SparkKind::INT:
		return LogicalType::DECIMAL(10, 0);
	case SparkKind::LONG:
		return LogicalType::DECIMAL(20, 0);
	case SparkKind::FLOAT:
		return LogicalType::DECIMAL(14, 7);
	default:
		return LogicalType::DECIMAL(30, 15);
	}
}

//! Cast.canANSIStoreAssign for a concrete target
bool AnsiStoreAssign(const LogicalType &type, SparkKind from, SparkKind to) {
	if (from == to || from == SparkKind::VOID) {
		return true;
	}
	return (KindIsNumeric(from) && KindIsNumeric(to)) ||
	       ((KindIsAtomic(from) || from == SparkKind::CALENDAR) && to == SparkKind::STRING) ||
	       (KindIsDatetime(from) && KindIsDatetime(to));
}

//! TypeCoercion.implicitCast (ansi: AnsiTypeCoercion.implicitCast) of an argument of `type` to `spec`
ArgCoercion ImplicitArgCast(const LogicalType &type, const TypeSpec &spec, bool ansi, LogicalType &target,
                            bool no_null_elements = false) {
	if (SpecAccepts(spec, type)) {
		return ArgCoercion::KEEP;
	}
	auto kind = KindOfType(type);
	if (kind == SparkKind::OTHER) {
		return ArgCoercion::KEEP; // not a Spark type: the function's own bind decides
	}
	bool concrete = spec.tag == TypeSpec::CONCRETE && spec.kind != SparkKind::OTHER;
	if (spec.tag == TypeSpec::ARRAY_OF) {
		if (kind != SparkKind::ARRAY) {
			return kind == SparkKind::VOID ? ArgCoercion::KEEP : ArgCoercion::REJECT;
		}
		LogicalType element;
		auto child = ElementType(type);
		auto inner = ImplicitArgCast(child, spec.children[0], ansi, element);
		bool string_elements = KindOfType(child) == SparkKind::STRING;
		if (inner == ArgCoercion::REJECT || (ansi && inner == ArgCoercion::CAST && string_elements)) {
			return ArgCoercion::REJECT; // ANSI store assignment: no string to number elements
		}
		if (spec.elements_not_null && inner == ArgCoercion::CAST && (!no_null_elements || string_elements)) {
			// ArrayType(_, containsNull = false): only from an array without NULL elements (here: a constant one), by
			// a cast that cannot make an element NULL (Cast.forceNullable: not from strings)
			return ArgCoercion::REJECT;
		}
		if (inner == ArgCoercion::CAST) {
			target = LogicalType::LIST(element);
		}
		return inner;
	}
	if (!ansi) {
		if (kind == SparkKind::VOID) {
			return DefaultConcrete(spec, target);
		}
		if (kind == SparkKind::STRING && spec.tag == TypeSpec::NUMERIC) {
			target = LogicalType::DOUBLE;
			return ArgCoercion::CAST;
		}
		if (KindIsNumeric(kind) && spec.tag == TypeSpec::DECIMAL_ANY) {
			target = DecimalForKind(kind);
			return ArgCoercion::CAST;
		}
		if (concrete && (KindIsNumeric(kind) || kind == SparkKind::STRING) && KindIsNumeric(spec.kind)) {
			ConcreteLogicalType(spec.kind, spec.width, spec.scale, target);
			return ArgCoercion::CAST;
		}
		if (concrete && (KindIsDatetime(kind) || kind == SparkKind::STRING) && KindIsDatetime(spec.kind)) {
			ConcreteLogicalType(spec.kind, spec.width, spec.scale, target);
			return ArgCoercion::CAST;
		}
		if ((KindIsDatetime(kind) || kind == SparkKind::STRING) && spec.tag == TypeSpec::ANY_TIMESTAMP) {
			target = LogicalType::TIMESTAMP;
			return ArgCoercion::CAST;
		}
		if (kind == SparkKind::STRING && spec.tag == TypeSpec::DECIMAL_ANY) {
			target = LogicalType::DECIMAL(38, 18);
			return ArgCoercion::CAST;
		}
		if (kind == SparkKind::STRING && concrete && spec.kind == SparkKind::BINARY) {
			target = LogicalType::BLOB;
			return ArgCoercion::CAST;
		}
		if (KindIsAtomic(kind) && kind != SparkKind::STRING && concrete && spec.kind == SparkKind::STRING) {
			target = LogicalType::VARCHAR;
			return ArgCoercion::CAST;
		}
	} else {
		if (KindIsNumeric(kind) && spec.tag == TypeSpec::DECIMAL_ANY) {
			target = DecimalForKind(kind);
			return ArgCoercion::CAST;
		}
		if (kind == SparkKind::VOID && spec.tag != TypeSpec::COLLECTION) {
			return DefaultConcrete(spec, target);
		}
		if (kind == SparkKind::STRING && concrete && KindIsAtomic(spec.kind)) {
			ConcreteLogicalType(spec.kind, spec.width, spec.scale, target);
			return ArgCoercion::CAST;
		}
		if (kind == SparkKind::STRING && spec.tag == TypeSpec::NUMERIC) {
			target = LogicalType::DOUBLE;
			return ArgCoercion::CAST;
		}
		if (kind == SparkKind::STRING && spec.tag == TypeSpec::DECIMAL_ANY) {
			target = LogicalType::DECIMAL(38, 18);
			return ArgCoercion::CAST;
		}
		if ((kind == SparkKind::STRING || kind == SparkKind::DATE) && spec.tag == TypeSpec::ANY_TIMESTAMP) {
			target = LogicalType::TIMESTAMP;
			return ArgCoercion::CAST;
		}
		if (concrete) {
			if (!AnsiStoreAssign(type, kind, spec.kind)) {
				return ArgCoercion::REJECT;
			}
			return ConcreteLogicalType(spec.kind, spec.width, spec.scale, target) ? ArgCoercion::CAST
			                                                                      : ArgCoercion::KEEP;
		}
	}
	if (spec.tag == TypeSpec::COLLECTION) {
		for (auto &child : spec.children) {
			auto result = ImplicitArgCast(type, child, ansi, target, no_null_elements);
			if (result != ArgCoercion::REJECT) {
				return result;
			}
		}
	}
	if (kind == SparkKind::INTERVAL && (spec.tag == TypeSpec::DT_ANY || spec.tag == TypeSpec::YM_ANY)) {
		return ArgCoercion::KEEP;
	}
	return ArgCoercion::REJECT;
}

//! A row of spark_arg_specs.inc
struct ArgSpecRow {
	const char *function;
	uint8_t arity;
	uint8_t position;
	const char *spec;
	uint8_t flags;
	uint32_t rejected;       // ArgKind bits Spark rejects here although the declared type casts them (ANSI off)
	uint32_t rejected_ansi;  // the same with ANSI on
	uint32_t allowed;        // ArgKind bits Spark accepts here although the declared type does not (an
	                         // expression-specific coercion rule; the expression casts them itself) (ANSI off)
	uint32_t allowed_ansi;   // the same with ANSI on
	const char *error;       // Spark's error class for a rejected type ("": UNEXPECTED_INPUT_TYPE)
	const char *extra_error; // Spark's error class for the kinds of `rejected` ("": the same as `error`)
};
//! flags: the slot's expression casts implicitly (ImplicitCastInputTypes); else it only expects the type
static constexpr uint8_t ARG_IMPLICIT = 1;
//! Spark's expression rejects a NULL value here when the call is analyzed (DATATYPE_MISMATCH.UNEXPECTED_NULL)
static constexpr uint8_t ARG_NOT_NULL = 8;
//! The function's arguments get a common type first (FunctionArgumentConversion): a NULL argument is left to it
static constexpr uint8_t ARG_NULL_COMMON = 16;

#define NULL NULL_
const ArgSpecRow ARG_SPEC_ROWS[] = {
#include "spark_arg_specs.inc"
};
#undef NULL

struct ArgSpec {
	TypeSpec type;
	const ArgSpecRow *row;
};

//! function -> its spec rows (a few per function: looked up by name only, then scanned)
const unordered_map<string, vector<ArgSpec>> &ArgSpecs() {
	static const auto specs = [] {
		unordered_map<string, vector<ArgSpec>> map;
		for (auto &row : ARG_SPEC_ROWS) {
			map[row.function].push_back(ArgSpec {ParseTypeSpec(row.spec), &row});
		}
		return map;
	}();
	return specs;
}

const ArgSpec *FindArgSpec(const string &function, idx_t arity, idx_t position) {
	auto &specs = ArgSpecs();
	auto entry = specs.find(function);
	if (entry == specs.end()) {
		return nullptr;
	}
	const ArgSpec *any_arity = nullptr;
	for (auto &spec : entry->second) {
		if (spec.row->position != position) {
			continue;
		}
		if (spec.row->arity == arity) {
			return &spec;
		}
		if (spec.row->arity == 0 && position < arity) {
			// arity 0: the row of every arity without its own (one expression class, see gen_arg_type_rules.py)
			any_arity = &spec;
		}
	}
	return any_arity;
}

//! Spark's name of an AbstractDataType in an error message: "INT", ("STRING" or "BINARY"), "NUMERIC", ...
string SpecDisplay(const string &text) {
	if (!text.empty() && text.front() == '(') {
		auto parts = StringUtil::Split(text.substr(1, text.size() - 2), '|');
		string result = "(";
		for (idx_t i = 0; i < parts.size(); i++) {
			result += (i ? " or " : "") + SpecDisplay(parts[i]);
		}
		return result + ")";
	}
	static const unordered_map<string, string> NAMES = {
	    {"any_timestamp", "(\"TIMESTAMP\" or \"TIMESTAMP_NTZ\")"},
	    {"interval_dt", "\"INTERVAL DAY TO SECOND\""}, {"interval_ym", "\"INTERVAL YEAR TO MONTH\""}};
	auto name = NAMES.find(text);
	return name != NAMES.end() ? name->second : "\"" + StringUtil::Upper(text) + "\"";
}

} // namespace

namespace {
const char *const SPARK_NOT_FOLDABLE[] = {
#define SPARK_NOT_FOLDABLE_ROWS
#include "spark_foldable.inc"
#undef SPARK_NOT_FOLDABLE_ROWS
};
const SparkConstantArgument SPARK_CONSTANT_ARGS[] = {
#include "spark_foldable.inc"
};
struct SparkNullArgument {
	const char *function;
	uint8_t arity;
	uint8_t position;
	const char *error;
};
const SparkNullArgument SPARK_NULL_ARGS[] = {
#define SPARK_NULL_ARG_ROWS
#include "spark_foldable.inc"
#undef SPARK_NULL_ARG_ROWS
};
} // namespace

bool SparkFunctionNotFoldableImpl(const string &lower_name) {
	static const unordered_set<string> names(std::begin(SPARK_NOT_FOLDABLE), std::end(SPARK_NOT_FOLDABLE));
	return names.count(lower_name) > 0;
}

const SparkConstantArgument *FindSparkConstantArgumentImpl(const string &lower_name, idx_t arity, idx_t position) {
	static const auto rows = [] {
		unordered_map<string, vector<const SparkConstantArgument *>> map;
		for (auto &row : SPARK_CONSTANT_ARGS) {
			map[row.function].push_back(&row);
		}
		return map;
	}();
	auto entry = rows.find(lower_name);
	if (entry == rows.end()) {
		return nullptr;
	}
	// the rows of this arity; a call with another number of arguments uses the rule of the same position
	const SparkConstantArgument *other = nullptr;
	for (auto row : entry->second) {
		if (row->position == position) {
			if (row->arity == arity) {
				return row;
			}
			other = row;
		}
	}
	return other;
}

bool HasArgSpec(const string &lower_name, idx_t arity, idx_t position) {
	return FindArgSpec(lower_name, arity, position) != nullptr;
}

bool HasArgTypeRuleImpl(const string &lower_name, idx_t position) {
	return (position == 0 && (lower_name == "min" || lower_name == "max")) ||
	       ArgTypeRules().count(lower_name + "/" + to_string(position)) > 0;
}

bool ContainsCalendarInterval(const LogicalType &type);
[[noreturn]] void RaiseNotOrderable(const string &function, const string &type);

bool InvalidOrderedArgument(const string &function, const LogicalType &type, bool strict) {
	return ContainsCalendarInterval(type) ||
	       (strict && (function == "min" || function == "max") && TypeVisitor::Contains(type, LogicalTypeId::MAP));
}

//! check_arg(value, 'function', position): the value unchanged, or Spark's analysis error when Spark rejects an
//! argument of its type at that position (spark_strict only wraps arguments that have a rule)
//! Spark's implicit cast of a function argument (ImplicitCastInputTypes) to `target`, with ANSI semantics under ANSI
ExprP AnsiCastValue(Builder &b, ExprP e, const LogicalType &target, bool ntz);

ExprP ArgumentImplicitCast(Builder &b, ExprP e, const LogicalType &target) {
	if (e->IsVolatile()) {
		// Spark's casts read their input more than once (the ANSI error text; string to timestamp / decimal): a volatile
		// input (rand()) is evaluated once, through invoke(x -> cast(x), input)
		auto type = e->GetReturnType();
		auto name = Identifier("a0");
		auto body = ArgumentImplicitCast(b, make_uniq<BoundReferenceExpression>(name, type, idx_t(0)), target);
		auto lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body),
		                                               idx_t(1));
		lambda->SetParameterNames({name});
		vector<ExprP> arguments;
		arguments.push_back(std::move(lambda));
		arguments.push_back(std::move(e));
		FunctionBinder binder(b.context);
		return binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier("invoke"), std::move(arguments));
	}
	bool ntz = IsNtzType(target);
	auto plain = ntz ? LogicalType::TIMESTAMP : target;
	auto result = AnsiEnabled(b.context) ? AnsiCastValue(b, std::move(e), plain, ntz) : SparkCast(b, std::move(e), plain, ntz);
	return ntz ? MarkNtz(b, std::move(result), true) : std::move(result);
}

ExprP FoldConstantArgument(ClientContext &context, ExprP result);
const SparkConstantArgument *FindSparkConstantArgumentImpl(const string &lower_name, idx_t arity, idx_t position);
void CheckConstantArgumentValue(ClientContext &context, const string &function, idx_t position, const Expression &arg);

//! The argument checked against the type its Spark expression declares (spark_arg_specs.inc): cast as Spark's
//! analyzer casts it, or (spark_strict) rejected with UNEXPECTED_INPUT_TYPE
ExprP ApplyArgSpec(FunctionBindExpressionInput &input, const string &function, idx_t arity, idx_t position) {
	auto spec = FindArgSpec(function, arity, position);
	if (!spec) {
		return nullptr;
	}
	auto &row = *spec->row;
	bool ansi = AnsiEnabled(input.context);
	auto type = input.children[0]->GetReturnType();
	if (IsKnownNtz(*input.children[0])) {
		type = NtzType();
	}
	LogicalType target;
	ArgCoercion coercion;
	const char *error = *row.error ? row.error : "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE";
	if (ArgKindOf(type) & (ansi ? row.rejected_ansi : row.rejected)) {
		coercion = ArgCoercion::REJECT; // Spark's expression checks more than its declared type
		error = *row.extra_error ? row.extra_error : error;
	} else if ((row.flags & ARG_NULL_COMMON) && KindOfType(type) == SparkKind::VOID) {
		coercion = ArgCoercion::KEEP;
	} else if (row.flags & ARG_IMPLICIT) {
		bool no_null_elements = false;
		Value value;
		if (type.id() == LogicalTypeId::LIST && StringUtil::Contains(row.spec, "array!") &&
		    !SpecAccepts(spec->type, type) && input.children[0]->IsFoldable() &&
		    ExpressionExecutor::TryEvaluateScalar(input.context, *input.children[0], value) && !value.IsNull()) {
			no_null_elements = true;
			for (auto &element : ListValue::GetChildren(value)) {
				no_null_elements = no_null_elements && !element.IsNull();
			}
		}
		coercion = ImplicitArgCast(type, spec->type, ansi, target, no_null_elements);
	} else if (SpecAccepts(spec->type, type) || KindOfType(type) == SparkKind::OTHER) {
		coercion = ArgCoercion::KEEP;
	} else if (KindOfType(type) == SparkKind::VOID) {
		coercion = DefaultConcrete(spec->type, target); // ImplicitTypeCasts: a NULL of an ExpectsInputTypes argument
	} else {
		coercion = ArgCoercion::REJECT;
	}
	if (coercion == ArgCoercion::REJECT) {
		if (InStrictDialect(input.context) && !(ArgKindOf(type) & (ansi ? row.allowed_ansi : row.allowed))) {
			throw BinderException("[%s] Cannot resolve \"%s\" due to data type mismatch: Parameter %llu requires the %s "
			                      "type, however the argument has the type \"%s\".",
			                      error, function,
			                      (unsigned long long)position + 1, SpecDisplay(row.spec),
			                      StringUtil::Upper(SparkTypeName(type)));
		}
		return std::move(input.children[0]);
	}
	ExprP result;
	if (coercion != ArgCoercion::CAST || target == input.children[0]->GetReturnType()) {
		result = std::move(input.children[0]);
	} else {
		Builder b(input.context);
		result = ArgumentImplicitCast(b, Arg(input, 0), target);
		// split_part's replacement ElementAt evaluates a foldable index for its nullability during analysis
		// (computeNullabilityFromArray), so its implicit cast fails there
		// (a string index is cast when the query runs)
		bool analysis_eval = function == "split_part" && position == 2 && !IsString(type);
		if ((analysis_eval || FindSparkConstantArgumentImpl(function, arity, position)) && result->IsFoldable() &&
		    !result->HasParameter() && !result->HasSubquery()) {
			// Spark evaluates this argument when the call is analyzed: a conversion that fails is an analysis error
			result = make_uniq<BoundConstantExpression>(ExpressionExecutor::EvaluateScalar(input.context, *result));
		} else {
			result = FoldConstantArgument(input.context, std::move(result));
		}
	}
	if ((row.flags & ARG_NOT_NULL) && result->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	    result->Cast<BoundConstantExpression>().GetValue().IsNull()) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"%s\" due to data type mismatch: "
		                      "Parameter %llu of %s must not be null.",
		                      function, (unsigned long long)position + 1, function);
	}
	return result;
}

//! A constant argument converted now, so the function's bind sees a constant (Spark's analyzer folds the foldable
//! arguments it reads: a format, a scale, an accuracy); a conversion that fails runs with the query
ExprP FoldConstantArgument(ClientContext &context, ExprP result) {
	if (result->IsFoldable() && !result->HasParameter() && !result->HasSubquery()) {
		// a constant argument is converted now, so the function's bind sees a constant (Spark's analyzer folds
		// foldable arguments it needs: a format, a scale, an accuracy); a conversion that fails runs with the query
		Value value;
		if (ExpressionExecutor::TryEvaluateScalar(context, *result, value)) {
			return make_uniq<BoundConstantExpression>(value);
		}
	}
	return result;
}

//! Spark's checks of a foldable argument's value when the call is analyzed (ToBinary's format; try_to_binary returns
//! NULL for another format)
//! spark_strict: the range Spark's checkInputDataTypes allows for a foldable argument, after the implicit cast
//! (HistogramNumeric's nb: [2, Int.MaxValue]; ApproximatePercentile's accuracy: (0, Int.MaxValue])
struct ArgValueRange {
	const char *function;
	idx_t position;
	const char *name;
	int64_t min;
	const char *range;
	bool null_out_of_range; // a NULL (also a string that is not a number) is out of range (NthValue's offset)
};
const ArgValueRange *FindArgValueRange(const string &function, idx_t position) {
	static const ArgValueRange RANGES[] = {{"histogram_numeric", 1, "nb", 2, "[2, 2147483647]", false},
	                                       {"approx_percentile", 2, "accuracy", 1, "(0, 2147483647]", false},
	                                       {"percentile_approx", 2, "accuracy", 1, "(0, 2147483647]", false},
	                                       {"nth_value", 1, "offset", 1, "(0, 2147483647]", true},
	                                       // RegExpReplace.checkInputDataTypes: a position below 1
	                                       {"regexp_replace", 3, "position", 1, "[1, 2147483647]", false}};
	for (auto &range : RANGES) {
		if (function == range.function && position == range.position) {
			return &range;
		}
	}
	return nullptr;
}

bool HasConstantValueCheck(const string &function, idx_t position) {
	return (function == "to_binary" && position == 1) || FindArgValueRange(function, position);
}

void CheckConstantArgumentValue(ClientContext &context, const string &function, idx_t position, const Expression &arg) {
	if (!HasConstantValueCheck(function, position) || !arg.IsFoldable() ||
	    arg.HasParameter()) {
		return;
	}
	Value value;
	if (auto range = FindArgValueRange(function, position)) {
		int64_t number;
		if (!InStrictDialect(context) || !(arg.GetReturnType().IsIntegral() || IsNull(arg.GetReturnType())) ||
		    !ExpressionExecutor::TryEvaluateScalar(context, arg, value)) {
			return;
		}
		if (value.IsNull()) {
			if (range->null_out_of_range) {
				throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"%s\" due to data type "
				                      "mismatch: The %s must be in the range %s, but got NULL.",
				                      function, range->name, range->range);
			}
			return;
		}
		number = value.GetValue<int64_t>();
		if (number < range->min || number > NumericLimits<int32_t>::Maximum()) {
			throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: The %s must be in the range %s, but got %lld.",
			                      function, range->name, range->range, (long long)number);
		}
		return;
	}
	if (!IsString(arg.GetReturnType()) || !ExpressionExecutor::TryEvaluateScalar(context, arg, value) || value.IsNull()) {
		return;
	}
	auto format = StringUtil::Lower(value.ToString());
	if (format != "hex" && format != "utf-8" && format != "utf8" && format != "base64") {
		throw BinderException("[DATATYPE_MISMATCH.INVALID_ARG_VALUE] Cannot resolve \"%s\" due to data type mismatch: "
		                      "The fmt value of `%s` should be one of the following: \"hex\", \"utf-8\", \"utf8\", "
		                      "or \"base64\", but got '%s'.",
		                      function, function, value.ToString());
	}
}

ExprP BindCheckArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, "check_arg", 2, 4);
	for (idx_t i = 1; i < input.children.size(); i++) {
		auto &child = *input.children[i];
		if (child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
		    child.Cast<BoundConstantExpression>().GetValue().IsNull()) {
			throw BinderException("check_arg: argument %llu must be a non-NULL constant", (unsigned long long)i + 1);
		}
	}
	string function;
	int64_t position;
	idx_t arity = 0;
	if (input.children.size() == 2) {
		// check_arg(value, 'function:position[:arity]'): one constant (each argument of the wrapper costs binding)
		auto key = input.children[1]->Cast<BoundConstantExpression>().GetValue().ToString();
		auto first = key.find(':');
		auto second = first == string::npos ? string::npos : key.find(':', first + 1);
		if (first == string::npos || first == 0) {
			throw BinderException("check_arg: the key must be 'function:position[:arity]'");
		}
		function = key.substr(0, first);
		auto number = [&](const string &text) {
			// up to 9 digits: a call can have 10,000 arguments or more (format_string(fmt, <9,999 values>) has arity
			// 10000), and Spark sets no limit
			if (text.empty() || text.size() > 9 || text.find_first_not_of("0123456789") != string::npos) {
				throw BinderException("check_arg: the key must be 'function:position[:arity]'");
			}
			return std::stoll(text);
		};
		position = number(key.substr(first + 1, second == string::npos ? string::npos : second - first - 1));
		if (second != string::npos) {
			arity = idx_t(number(key.substr(second + 1)));
		}
	} else {
		// the form of earlier versions (views store the parsed query): check_arg(value, 'function', position[, arity])
		function = input.children[1]->Cast<BoundConstantExpression>().GetValue().ToString();
		position = input.children[2]->Cast<BoundConstantExpression>().GetValue().GetValue<int64_t>();
		arity = input.children.size() > 3
		            ? idx_t(input.children[3]->Cast<BoundConstantExpression>().GetValue().GetValue<int64_t>())
		            : 0;
	}
	if (!InStrictDialect(input.context)) {
		// the lenient dialect applies Spark's implicit casts and rejects nothing Spark accepts
		if (arity) {
			if (auto result = ApplyArgSpec(input, function, arity, idx_t(position))) {
				CheckConstantArgumentValue(input.context, function, idx_t(position), *result);
				return result;
			}
		}
		return std::move(input.children[0]);
	}
	auto entry = ArgTypeRules().find(function + "/" + to_string(position));
	auto type = input.children[0]->GetReturnType();
	if (arity && IsNull(type) && input.children[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		// an untyped NULL where Spark's analyzer rejects one (the calls the parse-time check does not see: exists)
		if (auto error = FindSparkNullArgumentError(function, arity, idx_t(position))) {
			throw BinderException("[%s] Cannot resolve \"%s\" due to data type mismatch: Parameter %lld of %s does not "
			                      "accept an untyped NULL.",
			                      error, function, (long long)position + 1, function);
		}
	}
	if (function == "assert_true") {
		if (!InStrictDialect(input.context)) {
			return std::move(input.children[0]);
		}
		// Catalyst uses IF(predicate, NULL, RaiseError(message)). IF requires BOOLEAN;
		// RaiseError takes STRING, with implicit casts from atomic types. CalendarInterval
		// is not atomic; ANSI string coercion also admits this legacy interval type.
		bool condition = position == 0;
		if (condition ? (!IsNull(type) && type.id() != LogicalTypeId::BOOLEAN)
		              : (type.IsNested() || (IsCalendarInterval(type) && !AnsiEnabled(input.context)))) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter %lld of assert_true requires "
			                      "the \"%s\" type, however the argument has the type \"%s\".",
			                      (long long)position + 1, condition ? "BOOLEAN" : "STRING",
			                      StringUtil::Upper(SparkTypeName(type)));
		}
		if (!condition && !IsString(type) && !IsNull(type)) {
			Builder b(input.context);
			return ToSparkString(b, Arg(input, 0));
		}
		return std::move(input.children[0]);
	}
	if (position == 0 && (function == "min" || function == "max" || function == "sort_array" ||
	                      function == "array_min" || function == "array_max") &&
	    InvalidOrderedArgument(function, type, InStrictDialect(input.context))) {
		RaiseNotOrderable(function, StringUtil::Upper(SparkTypeName(type)));
	}
	// a slot with a declared type is decided by it (spark_arg_specs.inc); the answers of spark_arg_types.inc are for
	// the slots without one
	bool spec_decides = arity && FindArgSpec(function, arity, idx_t(position));
	if (entry != ArgTypeRules().end() && (entry->second & ArgKindOf(type)) && InStrictDialect(input.context) &&
	    !spec_decides) {
		// a time zone argument: Spark's ExpectsInputTypes (STRING) reports UNEXPECTED_INPUT_TYPE
		const char *zone_type = nullptr;
		if (function == "to_utc_timestamp" || function == "from_utc_timestamp") {
			zone_type = position == 1 ? "STRING" : nullptr;
		} else if (function == "convert_timezone") {
			// position 1 is the zone of the three-argument form, the timestamp of the two-argument form
			zone_type = position == 0 ? "STRING" : "STRING\" or \"TIMESTAMP_NTZ";
		}
		if (zone_type) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: Parameter %lld requires the \"%s\" type, however the argument has the "
			                      "type \"%s\".",
			                      function, (long long)position + 1, zone_type, StringUtil::Upper(SparkTypeName(type)));
		}
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
		                      "mismatch: Parameter %lld does not accept the \"%s\" type.",
		                      function, (long long)position + 1, StringUtil::Upper(SparkTypeName(type)));
	}
	if (arity) {
		if (auto result = ApplyArgSpec(input, function, arity, idx_t(position))) {
			CheckConstantArgumentValue(input.context, function, idx_t(position), *result);
			return result;
		}
		// a slot without a declared type can still have a value range (regexp_replace's position)
		CheckConstantArgumentValue(input.context, function, idx_t(position), *input.children[0]);
	}
	return std::move(input.children[0]);
}

//! no_ntz_arg(value, function): Spark's functions that require a TIMESTAMP (unix_seconds, unix_millis, unix_micros) reject
//! a TIMESTAMP_NTZ, which the dialect would otherwise accept as the same DuckDB type
ExprP BindNoNtzArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, "no_ntz_arg", 2, 2);
	auto function = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
	if (IsKnownNtz(*input.children[0])) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type mismatch: "
		                      "Parameter 1 requires the \"TIMESTAMP\" type, however the argument has the type "
		                      "\"TIMESTAMP_NTZ\".",
		                      function);
	}
	return std::move(input.children[0]);
}

//! The spark_strict dialect is selected
bool InStrictDialect(ClientContext &context) {
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	return dialect.has_value() && *dialect == "spark_strict";
}

bool InSparkDialect(ClientContext &context) {
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	return dialect.has_value() && (*dialect == "spark" || *dialect == "spark_strict");
}

bool IntegralDecimalDigits(const LogicalType &type, int &digits);

//! Spark's Cast.canNullSafeCastToDecimal: every value of `from` fits the decimal type `to`
bool SparkCanNullSafeCastToDecimal(const LogicalType &from, const LogicalType &to) {
	int to_scale = DecimalType::GetScale(to), to_digits = DecimalType::GetWidth(to) - to_scale;
	if (from.id() == LogicalTypeId::BOOLEAN) {
		return to_digits >= 1;
	}
	if (IsDecimal(from)) {
		int scale = DecimalType::GetScale(from), digits = DecimalType::GetWidth(from) - scale;
		return (to_digits >= digits && to_scale >= scale) || to_digits > digits;
	}
	int digits;
	return IntegralDecimalDigits(from, digits) && to_digits >= digits;
}

//! Spark's Cast.forceNullable: a cast of a non-NULL value of `from` to `to` may be NULL. An INTERVAL target is
//! taken as an ANSI interval (CalendarInterval is not distinguishable).
bool SparkCastForceNullable(const LogicalType &from_p, const LogicalType &to_p) {
	auto from = Normalize(from_p), to = Normalize(to_p);
	if (IsNull(from) || from == to) {
		return false;
	}
	auto fid = from.id(), tid = to.id();
	bool f_ts = fid == LogicalTypeId::TIMESTAMP || fid == LogicalTypeId::TIMESTAMP_TZ;
	bool t_ts = tid == LogicalTypeId::TIMESTAMP || tid == LogicalTypeId::TIMESTAMP_TZ;
	if (IsString(from)) {
		return tid != LogicalTypeId::BLOB;
	}
	if (IsString(to)) {
		return false;
	}
	if (IsFloating(from) && t_ts) {
		return true;
	}
	if (tid == LogicalTypeId::DATE) {
		return !f_ts;
	}
	if (fid == LogicalTypeId::DATE) {
		return !t_ts;
	}
	if (IsDecimal(to) && !SparkCanNullSafeCastToDecimal(from, to)) {
		return true;
	}
	// a FractionalType (also a decimal) to an integral type: NaN, infinities, overflow
	return (IsFloating(from) || IsDecimal(from)) && IsIntegral(to);
}

//! Spark 3.5's Cast.canCast (ansi = false), Cast.canAnsiCast (ansi = true) and Cast.canTryCast (try_cast: nested
//! types with canCast, a map key that may become NULL rejected, other types with canAnsiCast) over the DuckDB types
//! the dialect maps Spark's types to. TIMESTAMP_NTZ and the interval kinds are not distinguishable here: they are
//! checked as TIMESTAMP and as an interval of the matching kind.
bool SparkCanCast(const LogicalType &source_p, const LogicalType &target_p, bool ansi, bool try_cast = false) {
	auto source = Normalize(source_p), target = Normalize(target_p);
	if (IsNull(source) || source == target || IsString(target)) {
		return true;
	}
	// TIMESTAMP_NTZ (an element of a nested type: a top-level target is a TIMESTAMP here, CheckNtzTargetCast): Cast.canCast
	// and canAnsiCast have no number, boolean or binary conversion to or from it
	if (IsNtzType(target_p)) {
		auto sid = source.id();
		return IsString(source) || sid == LogicalTypeId::DATE || sid == LogicalTypeId::TIMESTAMP ||
		       sid == LogicalTypeId::TIMESTAMP_TZ;
	}
	if (IsNtzType(source_p) && (IsNumeric(target) || target.id() == LogicalTypeId::BOOLEAN ||
	                            target.id() == LogicalTypeId::BLOB)) {
		return false;
	}
	auto nested_id = [](LogicalTypeId id) {
		return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY || id == LogicalTypeId::MAP ||
		       StructType::IsStruct(id);
	};
	if (try_cast && nested_id(source.id()) && nested_id(target.id())) {
		ansi = false;
	} else if (try_cast) {
		ansi = true;
	}
	auto sid = source.id(), tid = target.id();
	bool s_string = IsString(source), s_bool = sid == LogicalTypeId::BOOLEAN, s_date = sid == LogicalTypeId::DATE;
	bool s_ts = sid == LogicalTypeId::TIMESTAMP || sid == LogicalTypeId::TIMESTAMP_TZ;
	bool s_interval = sid == LogicalTypeId::INTERVAL, s_binary = sid == LogicalTypeId::BLOB;
	bool s_integral = IsIntegral(source), s_numeric = IsNumeric(source);
	auto nested = [](LogicalTypeId id) {
		return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY || id == LogicalTypeId::MAP ||
		       StructType::IsStruct(id);
	};
	bool s_known = nested(sid) || IsString(source) || sid == LogicalTypeId::BOOLEAN || sid == LogicalTypeId::DATE ||
	               sid == LogicalTypeId::TIMESTAMP || sid == LogicalTypeId::TIMESTAMP_TZ ||
	               sid == LogicalTypeId::INTERVAL || sid == LogicalTypeId::BLOB || IsNumeric(source);
	if (!s_known) {
		return true; // a type the dialect does not map from Spark (rejected elsewhere in spark_strict, if at all)
	}
	if (nested(tid) || nested(sid)) {
		if ((tid == LogicalTypeId::LIST || tid == LogicalTypeId::ARRAY) &&
		    (sid == LogicalTypeId::LIST || sid == LogicalTypeId::ARRAY)) {
			auto child = [](const LogicalType &t) {
				return t.id() == LogicalTypeId::LIST ? ListType::GetChildType(t) : ArrayType::GetChildType(t);
			};
			return SparkCanCast(child(source), child(target), ansi);
		}
		if (tid == LogicalTypeId::MAP && sid == LogicalTypeId::MAP) {
			// without ANSI a key must not become NULL (map(1.9D, 'v') AS MAP<INT, STRING>)
			auto &source_key = MapType::KeyType(source), &target_key = MapType::KeyType(target);
			return SparkCanCast(source_key, target_key, ansi) &&
			       (ansi || !SparkCastForceNullable(source_key, target_key)) &&
			       SparkCanCast(MapType::ValueType(source), MapType::ValueType(target), ansi);
		}
		if (StructType::IsStruct(tid) && StructType::IsStruct(sid)) {
			if (StructType::GetChildCount(source) != StructType::GetChildCount(target)) {
				return false;
			}
			for (idx_t i = 0; i < StructType::GetChildCount(source); i++) {
				if (!SparkCanCast(StructType::GetChildType(source, i), StructType::GetChildType(target, i), ansi)) {
					return false;
				}
			}
			return true;
		}
		return false;
	}
	if (!(s_string || s_bool || s_date || s_ts || s_interval || s_binary || s_numeric)) {
		return true; // a DuckDB-only type: rejected elsewhere in spark_strict
	}
	switch (tid) {
	case LogicalTypeId::BLOB:
		return s_string || (s_integral && !ansi);
	case LogicalTypeId::BOOLEAN:
		return s_string || s_numeric || (!ansi && (s_date || s_ts));
	case LogicalTypeId::DATE:
		return s_string || s_ts;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return s_string || s_date || s_numeric || (!ansi && s_bool);
	case LogicalTypeId::INTERVAL:
		return s_string || s_interval || s_integral || IsDecimal(source);
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
		return s_string || s_numeric || s_bool || s_ts || (!ansi && s_date);
	default:
		if (IsIntegral(target) || IsDecimal(target)) {
			return s_string || s_numeric || s_bool || s_ts || s_interval || (!ansi && s_date);
		}
		return true;
	}
}

//! spark_strict: Spark's analysis error for a cast its analyzer refuses
void CheckSparkCast(ClientContext &context, const LogicalType &source, const LogicalType &target, bool ansi,
                    bool try_cast = false) {
	if (InStrictDialect(context) && !SparkCanCast(source, target, ansi, try_cast)) {
		auto has_ntz = [](const LogicalType &type) {
			return TypeVisitor::Contains(type, [](const LogicalType &t) { return IsNtzType(t); });
		};
		if (has_ntz(source) || has_ntz(target)) {
			// Cast.canCast has no conversion for TIMESTAMP_NTZ (nested), whatever spark.sql.ansi.enabled says
			throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data "
			                      "type mismatch: cannot cast \"%s\" to \"%s\".",
			                      StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(target)));
		}
		throw BinderException("[DATATYPE_MISMATCH] Cannot resolve the cast due to data type mismatch: cannot cast "
		                      "\"%s\" to \"%s\".",
		                      StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(target)));
	}
}

//! Spark's ANSI CAST of `e` to `target` (spark.sql.ansi.enabled): a value that does not convert raises; nested values
//! are converted element by element with the same rules
ExprP InvokeBoundValues(Builder &b, ExprP body, vector<ExprP> sources);

ExprP AnsiCastValue(Builder &b, ExprP e, const LogicalType &target, bool ntz = false) {
	auto source = Normalize(e->GetReturnType());
	if (source != target && !IsNull(source) && e->IsVolatile()) {
		// the checks below read the input twice (the converted value and the value the error names): a volatile input
		// (rand(), nextval) is evaluated once, through invoke(a0 -> cast(a0), input)
		auto ref = make_uniq<BoundReferenceExpression>(e->GetReturnType(), idx_t(0));
		vector<ExprP> sources;
		sources.push_back(std::move(e));
		return InvokeBoundValues(b, AnsiCastValue(b, std::move(ref), target, ntz), std::move(sources));
	}
	if (source != target && !IsNull(source) &&
	    ((StructType::IsStruct(source.id()) && StructType::IsStruct(target.id()) &&
	      StructType::GetChildCount(source) == StructType::GetChildCount(target)) ||
	     (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) ||
	     (source.id() == LogicalTypeId::MAP && target.id() == LogicalTypeId::MAP))) {
		return ConvertNested(b, std::move(e), target, [](Builder &b, ExprP leaf, const LogicalType &type, const string &) {
			return AnsiCastValue(b, std::move(leaf), type, IsNtzType(type));
		});
	}
	if (source != target && !IsNull(source) &&
	    (IsIntegral(target) || IsFloating(target) || IsDecimal(target) || target.id() == LogicalTypeId::BOOLEAN ||
	     target.id() == LogicalTypeId::DATE || target.id() == LogicalTypeId::TIMESTAMP)) {
		if (IsIntegral(target) && IsString(source)) {
			// a string must be an integer: "1.5" is malformed
			auto copy = e->Copy();
			auto parsed = b.Kernel(StringToIntegralFunction(target, true), std::move(e));
			return RaiseCastError(b, std::move(parsed), std::move(copy), SparkCastError::INVALID_INPUT);
		}
		if (IsIntegral(target) && target.id() != LogicalTypeId::BIGINT && source.id() == LogicalTypeId::TIMESTAMP &&
		    !IsNtzType(e->GetReturnType())) {
			// the whole seconds since the epoch (a LONG) must fit the type (Cast.castToByte / Short / Int under ANSI)
			auto copy = e->Copy();
			auto seconds = SparkCast(b, std::move(e), LogicalType::BIGINT, ntz);
			return RaiseCastError(b, b.Cast(std::move(seconds), target, true), std::move(copy), SparkCastError::OVERFLOW);
		}
		if (IsIntegral(target) && (IsIntegral(source) || IsFloating(source) || IsDecimal(source))) {
			// overflow (and NaN) is an error naming the value; fractions are dropped
			auto copy = e->Copy();
			if (IsFloating(source) && target.id() == LogicalTypeId::BIGINT) {
				// Spark compares in floating point: Long.MaxValue rounds to 2^63, which the JVM
				// then converts to Long.MaxValue. Never cast that boundary to an int64_t in C++.
				auto checked = b.Kernel(ScalarFunction(Identifier("spark_fp_to_long_exact"), {LogicalType::DOUBLE},
				                                    LogicalType::BIGINT, +[](DataChunk &args, ExpressionState &, Vector &out) {
					UnaryExecutor::Execute<double, int64_t>(args.data[0], out, args.size(), [](double v) -> optional<int64_t> {
						const double bound = 0x1p63;
						if (!(v >= -bound && v <= bound)) {
							return {};
						}
						return v == bound ? NumericLimits<int64_t>::Maximum() : static_cast<int64_t>(v);
					});
				}), b.Cast(std::move(e), LogicalType::DOUBLE));
				return RaiseCastError(b, std::move(checked), std::move(copy), SparkCastError::OVERFLOW);
			}
			if (!IsIntegral(source)) {
				e = b.Call("trunc", b.Cast(std::move(e), IsDecimal(source) ? source : LogicalType::DOUBLE));
			}
			return RaiseCastError(b, b.Cast(std::move(e), target, true), std::move(copy), SparkCastError::OVERFLOW);
		}
		auto copy = e->Copy();
		auto result = SparkCast(b, std::move(e), target, ntz);
		if (IsDecimal(target) && (IsIntegral(source) || IsFloating(source) || IsDecimal(source) ||
		                          source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ)) {
			// a number that does not fit the decimal type: NUMERIC_VALUE_OUT_OF_RANGE (Decimal.toPrecision)
			return RaiseCastError(b, std::move(result), std::move(copy), SparkCastError::DECIMAL_RANGE);
		}
		if (IsString(source)) {
			return RaiseCastError(b, std::move(result), std::move(copy), SparkCastError::INVALID_INPUT);
		}
		vector<ExprP> inputs;
		inputs.push_back(std::move(copy));
		return AnsiNullCheck(b, std::move(result), std::move(inputs));
	}
	return SparkCast(b, std::move(e), target, ntz);
}

//! Spark does not cast a TIMESTAMP_NTZ to a number or a boolean
//! spark_strict: Spark's Cast.canCast to TIMESTAMP_NTZ (`ntz`: the target the user wrote is TIMESTAMP_NTZ, DuckDB's
//! TIMESTAMP): only from a string, a DATE, a TIMESTAMP (either kind) or NULL
void CheckNtzTargetCast(ClientContext &context, const LogicalType &source, bool ntz) {
	auto id = source.id();
	if (ntz && InStrictDialect(context) && !IsNull(source) && !IsString(source) && id != LogicalTypeId::DATE &&
	    id != LogicalTypeId::TIMESTAMP && id != LogicalTypeId::TIMESTAMP_TZ) {
		throw BinderException("[DATATYPE_MISMATCH] Cannot resolve the cast due to data type mismatch: cannot cast "
		                      "\"%s\" to \"TIMESTAMP_NTZ\".",
		                      StringUtil::Upper(SparkTypeName(source)));
	}
}

void RejectNtzCast(const Expression &value, const LogicalType &target) {
	if (IsKnownNtz(value) && (IsIntegral(target) || IsFloating(target) || IsDecimal(target) ||
	                          target.id() == LogicalTypeId::BOOLEAN)) {
		throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data type "
		                      "mismatch: cannot cast \"TIMESTAMP_NTZ\" to \"%s\".",
		                      StringUtil::Upper(SparkTypeName(target)));
	}
}

ExprP BindCastValueInner(FunctionBindExpressionInput &input) {
	CheckArgs(input, "cast", 2, 3);
	Builder b(input.context);
	auto target = input.children[1]->GetReturnType();
	auto e = Arg(input, 0);
	auto source = Normalize(e->GetReturnType());
	CheckSparkCast(input.context, source, target, AnsiEnabled(input.context));
	CheckNtzTargetCast(input.context, source, input.children.size() > 2);
	RejectNtzCast(*e, target);
	if (source == target && target.id() == LogicalTypeId::TIMESTAMP && input.children.size() < 3 &&
	    KnownInstant(*e)) {
		// CAST(<TIMESTAMP> AS TIMESTAMP) is a no-op: the value keeps the instant it was built from
		return e;
	}
	if (source == target && target.id() == LogicalTypeId::TIMESTAMP && input.children.size() < 3) {
		// an explicit CAST(x AS TIMESTAMP) of a value that may be a TIMESTAMP_NTZ (the same DuckDB type, its wall clock
		// not normalised): Spark's NTZ -> TIMESTAMP cast moves a DST gap time forward (idempotent for a TIMESTAMP)
		return NormalizeWall(b, StripNtz(b, std::move(e)));
	}
	bool ntz_target = target.id() == LogicalTypeId::TIMESTAMP && input.children.size() > 2;
	auto result = AnsiEnabled(input.context) ? AnsiCastValue(b, std::move(e), target, input.children.size() > 2)
	                                         : SparkCast(b, std::move(e), target, input.children.size() > 2);
	return ntz_target ? MarkNtz(b, std::move(result), true) : std::move(result);
}

ExprP BindCastValue(FunctionBindExpressionInput &input) {
	auto target = input.children[1]->GetReturnType();
	if (input.children.size() > 2 && target.id() == LogicalTypeId::TIMESTAMP && input.children[2]->IsFoldable() &&
	    input.children[0]->IsFoldable() && IsString(Normalize(input.children[0]->GetReturnType())) &&
	    IsString(Normalize(input.children[2]->GetReturnType()))) {
		// TIMESTAMP_NTZ '...' (also TIMESTAMP '...' under spark.sql.timestampType=TIMESTAMP_NTZ): the grammar passes
		// 'literal'; a text that is no timestamp is INVALID_TYPED_LITERAL when the query is analyzed (Spark's parser)
		auto mode = ExpressionExecutor::EvaluateScalar(input.context, *input.children[2]);
		if (!mode.IsNull() && mode.ToString() == "literal") {
			auto text = ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]);
			if (!text.IsNull()) {
				Builder b(input.context);
				auto parse = SparkCast(b, input.children[0]->Copy(), LogicalType::TIMESTAMP, true);
				Value value;
				if (!ExpressionExecutor::TryEvaluateScalar(input.context, *parse, value) || value.IsNull()) {
					throw ParserException("[INVALID_TYPED_LITERAL] The value of the typed literal \"TIMESTAMP_NTZ\" is "
					                      "invalid: '%s'.",
					                      text.ToString());
				}
			}
		}
	}
	auto result = BindCastValueInner(input);
	if (result->IsFoldable() && IsIntegral(target)) {
		// a cast is not a literal for Spark's decimal precision rules (CAST(1 AS INT) counts as DECIMAL(10,0)):
		// keep it from looking like one; the optimizer folds it later
		Builder b(input.context);
		return b.Kernel(ScalarFunction(Identifier("spark_cast_result"), {target}, target, IdentityKernel),
		                std::move(result));
	}
	return result;
}

//===----------------------------------------------------------------------===//
// INSERT: Spark's store assignment (spark.sql.storeAssignmentPolicy: ANSI, the default, also LEGACY and STRICT),
// whatever spark.sql.ansi.enabled says
//===----------------------------------------------------------------------===//
//! Cast.canANSIStoreAssign over the DuckDB types the dialect maps Spark's types to
bool SparkCanStoreAssign(const LogicalType &source_p, const LogicalType &target_p, bool offset_default = false) {
	// Offset windows require the same Spark interval type, including at a nested leaf.
	// INSERT keeps its ordinary assignment rule. Normalize erases these logical aliases.
	if (offset_default && source_p.id() == LogicalTypeId::INTERVAL && target_p.id() == LogicalTypeId::INTERVAL &&
	    source_p.HasAlias() && target_p.HasAlias()) {
		return source_p == target_p;
	}
	auto source = Normalize(source_p), target = Normalize(target_p);
	if (IsNull(source) || source == target) {
		return true;
	}
	auto sid = source.id(), tid = target.id();
	auto nested = [](LogicalTypeId id) {
		return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY || id == LogicalTypeId::MAP ||
		       StructType::IsStruct(id);
	};
	if (nested(sid) || nested(tid)) {
		if ((sid == LogicalTypeId::LIST || sid == LogicalTypeId::ARRAY) &&
		    (tid == LogicalTypeId::LIST || tid == LogicalTypeId::ARRAY)) {
			auto child = [](const LogicalType &t) {
				return t.id() == LogicalTypeId::LIST ? ListType::GetChildType(t) : ArrayType::GetChildType(t);
			};
			return SparkCanStoreAssign(child(source), child(target), offset_default);
		}
		if (sid == LogicalTypeId::MAP && tid == LogicalTypeId::MAP) {
			return SparkCanStoreAssign(MapType::KeyType(source), MapType::KeyType(target), offset_default) &&
			       SparkCanStoreAssign(MapType::ValueType(source), MapType::ValueType(target), offset_default);
		}
		if (StructType::IsStruct(sid) && StructType::IsStruct(tid)) {
			if (StructType::GetChildCount(source) != StructType::GetChildCount(target)) {
				return false;
			}
			for (idx_t i = 0; i < StructType::GetChildCount(source); i++) {
				if (!SparkCanStoreAssign(StructType::GetChildType(source, i), StructType::GetChildType(target, i),
				                         offset_default)) {
					return false;
				}
			}
			return true;
		}
		return false;
	}
	bool s_ts = sid == LogicalTypeId::TIMESTAMP || sid == LogicalTypeId::TIMESTAMP_TZ;
	bool t_ts = tid == LogicalTypeId::TIMESTAMP || tid == LogicalTypeId::TIMESTAMP_TZ;
	bool s_known = IsString(source) || IsNumeric(source) || sid == LogicalTypeId::BOOLEAN ||
	               sid == LogicalTypeId::DATE || s_ts || sid == LogicalTypeId::INTERVAL || sid == LogicalTypeId::BLOB;
	bool t_known = IsString(target) || IsNumeric(target) || tid == LogicalTypeId::BOOLEAN ||
	               tid == LogicalTypeId::DATE || t_ts || tid == LogicalTypeId::INTERVAL || tid == LogicalTypeId::BLOB;
	if (!s_known || !t_known) {
		return true; // a DuckDB-only type: rejected elsewhere in spark_strict, if at all
	}
	if (IsString(target) || (IsNumeric(source) && IsNumeric(target))) {
		return true;
	}
	if ((sid == LogicalTypeId::DATE && t_ts) || (s_ts && tid == LogicalTypeId::DATE) || (s_ts && t_ts)) {
		return true;
	}
	// one DuckDB INTERVAL for Spark's year-month and day-time intervals: their mutual store assignment is not
	// decided here
	return sid == LogicalTypeId::INTERVAL && tid == LogicalTypeId::INTERVAL;
}

//! Spark's DecimalType.forType of an integral type, as (integer digits, scale)
bool IntegralDecimalDigits(const LogicalType &type, int &digits) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		digits = 3;
		return true;
	case LogicalTypeId::SMALLINT:
		digits = 5;
		return true;
	case LogicalTypeId::INTEGER:
		digits = 10;
		return true;
	case LogicalTypeId::BIGINT:
		digits = 20;
		return true;
	default:
		return false;
	}
}

//! Cast.canUpCast (spark.sql.storeAssignmentPolicy=STRICT) over the DuckDB types the dialect maps Spark's types to
bool SparkCanUpCast(const LogicalType &source_p, const LogicalType &target_p) {
	auto source = Normalize(source_p), target = Normalize(target_p);
	if (source == target) {
		return true;
	}
	if (IsNull(source)) {
		// DataTypeUtils.canWrite under STRICT: VOID is not an AtomicType and only the same type is writable (a NULL
		// literal, array(), map(), a NULL struct field)
		return false;
	}
	auto sid = source.id(), tid = target.id();
	if ((sid == LogicalTypeId::LIST || sid == LogicalTypeId::ARRAY) &&
	    (tid == LogicalTypeId::LIST || tid == LogicalTypeId::ARRAY)) {
		auto child = [](const LogicalType &t) {
			return t.id() == LogicalTypeId::LIST ? ListType::GetChildType(t) : ArrayType::GetChildType(t);
		};
		return SparkCanUpCast(child(source), child(target));
	}
	if (sid == LogicalTypeId::MAP && tid == LogicalTypeId::MAP) {
		return SparkCanUpCast(MapType::KeyType(source), MapType::KeyType(target)) &&
		       SparkCanUpCast(MapType::ValueType(source), MapType::ValueType(target));
	}
	if (StructType::IsStruct(sid) && StructType::IsStruct(tid)) {
		if (StructType::GetChildCount(source) != StructType::GetChildCount(target)) {
			return false;
		}
		for (idx_t i = 0; i < StructType::GetChildCount(source); i++) {
			if (!SparkCanUpCast(StructType::GetChildType(source, i), StructType::GetChildType(target, i))) {
				return false;
			}
		}
		return true;
	}
	auto nested = [](LogicalTypeId id) {
		return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY || id == LogicalTypeId::MAP ||
		       StructType::IsStruct(id);
	};
	if (nested(sid) || nested(tid)) {
		// an array / map / struct and a value of another shape (also into STRING: only atomic types up-cast to it)
		return false;
	}
	bool s_ts = sid == LogicalTypeId::TIMESTAMP || sid == LogicalTypeId::TIMESTAMP_TZ;
	bool t_ts = tid == LogicalTypeId::TIMESTAMP || tid == LogicalTypeId::TIMESTAMP_TZ;
	bool s_atomic = IsString(source) || IsNumeric(source) || sid == LogicalTypeId::BOOLEAN ||
	                sid == LogicalTypeId::DATE || s_ts || sid == LogicalTypeId::INTERVAL || sid == LogicalTypeId::BLOB;
	if (IsString(target)) {
		return s_atomic;
	}
	if ((sid == LogicalTypeId::DATE && t_ts) || (s_ts && t_ts) ||
	    (sid == LogicalTypeId::INTERVAL && tid == LogicalTypeId::INTERVAL)) {
		return true;
	}
	int digits;
	if (IsDecimal(target) && (IsIntegral(source) || IsDecimal(source))) {
		// DecimalType.isWiderThan
		int target_scale = DecimalType::GetScale(target), target_digits = DecimalType::GetWidth(target) - target_scale;
		if (IsDecimal(source)) {
			int scale = DecimalType::GetScale(source);
			return target_digits >= DecimalType::GetWidth(source) - scale && target_scale >= scale;
		}
		return IntegralDecimalDigits(source, digits) && target_digits >= digits;
	}
	if (IsDecimal(source) && IsIntegral(target)) {
		// DecimalType.isTighterThan an integral type: fewer digits than DecimalType.forType (DECIMAL(10,0) may not
		// fit an INT), no fraction
		return IntegralDecimalDigits(target, digits) && DecimalType::GetWidth(source) < digits &&
		       DecimalType::GetScale(source) == 0;
	}
	if ((sid == LogicalTypeId::BIGINT && t_ts) || (s_ts && tid == LogicalTypeId::BIGINT)) {
		// UpCastRule: LongType <-> TimestampType (seconds since the epoch)
		return true;
	}
	if (IsNumeric(source) && IsNumeric(target) && !IsDecimal(source) && !IsDecimal(target)) {
		// legalNumericPrecedence: byte < short < int < long < float < double
		auto rank = [](LogicalTypeId id) {
			switch (id) {
			case LogicalTypeId::TINYINT:
				return 1;
			case LogicalTypeId::SMALLINT:
				return 2;
			case LogicalTypeId::INTEGER:
				return 3;
			case LogicalTypeId::BIGINT:
				return 4;
			case LogicalTypeId::FLOAT:
				return 5;
			case LogicalTypeId::DOUBLE:
				return 6;
			default:
				return 0;
			}
		};
		return rank(sid) != 0 && rank(tid) != 0 && rank(sid) <= rank(tid);
	}
	bool t_atomic = IsNumeric(target) || tid == LogicalTypeId::BOOLEAN || tid == LogicalTypeId::DATE || t_ts ||
	                tid == LogicalTypeId::INTERVAL || tid == LogicalTypeId::BLOB;
	// two Spark atomic types without an up-cast; a DuckDB-only type is not decided here
	return !(s_atomic && t_atomic);
}

void DoubleToFloatKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, float>(args.data[0], result, args.size(), [](double d) { return float(d); });
}

[[noreturn]] void ThrowIncompatibleData(const string &table, const string &kind, const string &detail) {
	throw BinderException("[INCOMPATIBLE_DATA_FOR_TABLE.%s] Cannot write incompatible data for the table "
	                      "`spark_catalog`.`default`.`%s`: %s.",
	                      kind, table, detail);
}

//! INSERT with a column list (TableOutputResolver.resolveOutputColumns byName = true after the positional rename of
//! ResolveInsertionBase): the top-level struct (and struct-in-struct) fields are renamed by position when the field
//! counts agree; every other struct (inside arrays and maps, or of another arity) is matched by name, case-insensitively:
//! no match is CANNOT_FIND_DATA, two are AMBIGUOUS_COLUMN_NAME, unmatched input fields EXTRA_STRUCT_FIELDS. Returns the
//! source type rearranged to the target's fields (the leaf types stay the source's, for store assignment), and sets
//! `renamed` to the type with only the positional renames applied.
LogicalType ReshapeByName(const LogicalType &source, const LogicalType &target, const string &table, const string &path,
                          bool top, LogicalType &renamed) {
	renamed = source;
	if (source.id() == LogicalTypeId::STRUCT && target.id() == LogicalTypeId::STRUCT) {
		auto count = StructType::GetChildCount(target);
		child_list_t<LogicalType> fields, renamed_fields;
		if (top && StructType::GetChildCount(source) == count) {
			for (idx_t i = 0; i < count; i++) {
				auto &name = StructType::GetChildName(target, i);
				LogicalType inner_renamed;
				fields.emplace_back(name, ReshapeByName(StructType::GetChildType(source, i), StructType::GetChildType(target, i),
				                                        table, path + ".`" + name.GetIdentifierName() + "`", true,
				                                        inner_renamed));
				renamed_fields.emplace_back(name, inner_renamed);
			}
			renamed = LogicalType::STRUCT(std::move(renamed_fields));
			return LogicalType::STRUCT(std::move(fields));
		}
		vector<bool> used(StructType::GetChildCount(source), false);
		for (idx_t i = 0; i < count; i++) {
			auto &name = StructType::GetChildName(target, i).GetIdentifierName();
			optional_idx match;
			for (idx_t j = 0; j < StructType::GetChildCount(source); j++) {
				if (!StringUtil::CIEquals(StructType::GetChildName(source, j).GetIdentifierName(), name)) {
					continue;
				}
				if (match.IsValid()) {
					throw BinderException("[AMBIGUOUS_COLUMN_NAME] Name `%s` is ambiguous in %s.", name, path);
				}
				match = j;
			}
			auto field_path = path + ".`" + name + "`";
			if (!match.IsValid()) {
				ThrowIncompatibleData(table, "CANNOT_FIND_DATA",
				                      "Cannot find data for the output column " + field_path);
			}
			used[match.GetIndex()] = true;
			LogicalType unused;
			fields.emplace_back(StructType::GetChildName(target, i),
			                    ReshapeByName(StructType::GetChildType(source, match.GetIndex()),
			                                  StructType::GetChildType(target, i), table, field_path, false, unused));
		}
		for (idx_t j = 0; j < used.size(); j++) {
			if (!used[j]) {
				ThrowIncompatibleData(table, "EXTRA_STRUCT_FIELDS",
				                      "Cannot write extra fields `" + StructType::GetChildName(source, j).GetIdentifierName() +
				                          "` to the struct " + path);
			}
		}
		return LogicalType::STRUCT(std::move(fields));
	}
	if (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) {
		LogicalType unused;
		return LogicalType::LIST(ReshapeByName(ListType::GetChildType(source), ListType::GetChildType(target), table,
		                                       path + ".`element`", false, unused));
	}
	if (source.id() == LogicalTypeId::MAP && target.id() == LogicalTypeId::MAP) {
		LogicalType unused;
		auto key = ReshapeByName(MapType::KeyType(source), MapType::KeyType(target), table, path + ".`key`", false, unused);
		auto value =
		    ReshapeByName(MapType::ValueType(source), MapType::ValueType(target), table, path + ".`value`", false, unused);
		return LogicalType::MAP(key, value);
	}
	return source;
}

//! insert_by_name(value, 'table', 'column', CAST(NULL AS column type)): spark_semantics.cpp wraps the values of an
//! INSERT with a column list whose target column has a struct inside an array or map (see ReshapeByName)
ExprP BindInsertByName(FunctionBindExpressionInput &input) {
	CheckArgs(input, "insert_by_name", 4, 4);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto constant = [&](idx_t i) {
		return input.children[i]->Cast<BoundConstantExpression>().GetValue().ToString();
	};
	auto table = constant(1), column = constant(2);
	auto target = input.children[3]->GetReturnType();
	auto source = value->GetReturnType();
	LogicalType renamed;
	auto reshaped = ReshapeByName(source, target, table, "`" + column + "`", true, renamed);
	if (reshaped == source) {
		return value;
	}
	if (renamed != source) {
		// the positional renames first, through an unnamed row (DuckDB casts an unnamed struct by position)
		child_list_t<LogicalType> unnamed;
		for (auto &child : StructType::GetChildTypes(source)) {
			unnamed.emplace_back(Identifier(), child.second);
		}
		value = b.Cast(b.Cast(std::move(value), LogicalType::TUPLE(std::move(unnamed))), renamed);
	}
	// the rest by name (DuckDB casts a named struct to a named struct by name)
	return b.Cast(std::move(value), reshaped);
}

//! Spark's store assignment check (DataTypeUtils.canWrite, TableOutputResolver by position) of a value of type
//! `source_p` written to `path` of type `target_p`: structs field by field, lists and maps element by element. A
//! struct of another arity is STRUCT_MISSING_FIELDS / EXTRA_STRUCT_FIELDS under every policy; a leaf Spark refuses is
//! CANNOT_SAFELY_CAST naming the leaf (only checked in spark_strict, `check_leaves`). `void_ok`: a NULL value
//! (VOID) at the top is a NULL row of a VALUES list whose other rows decide the column type.
void CheckStoreAssign(const LogicalType &source_p, const LogicalType &target_p, bool strict_policy, bool check_leaves,
                      const string &table, const string &path, bool void_ok) {
	auto source = Normalize(source_p), target = Normalize(target_p);
	if (source == target) {
		return;
	}
	auto sid = source.id(), tid = target.id();
	auto is_list = [](LogicalTypeId id) {
		return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY;
	};
	auto child = [](const LogicalType &t) {
		return t.id() == LogicalTypeId::LIST ? ListType::GetChildType(t) : ArrayType::GetChildType(t);
	};
	if (is_list(sid) && is_list(tid)) {
		CheckStoreAssign(child(source), child(target), strict_policy, check_leaves, table, path + ".`element`", false);
		return;
	}
	if (sid == LogicalTypeId::MAP && tid == LogicalTypeId::MAP) {
		CheckStoreAssign(MapType::KeyType(source), MapType::KeyType(target), strict_policy, check_leaves, table,
		                 path + ".`key`", false);
		CheckStoreAssign(MapType::ValueType(source), MapType::ValueType(target), strict_policy, check_leaves, table,
		                 path + ".`value`", false);
		return;
	}
	if (StructType::IsStruct(sid) && StructType::IsStruct(tid)) {
		auto source_count = StructType::GetChildCount(source), target_count = StructType::GetChildCount(target);
		auto names = [](const LogicalType &type, idx_t from, idx_t to) {
			string result;
			for (idx_t i = from; i < to; i++) {
				auto name = StructType::GetChildName(type, i).GetIdentifierName();
				result += (i > from ? ", `" : "`") + (name.empty() ? "col" + to_string(i + 1) : name) + "`";
			}
			return result;
		};
		if (source_count < target_count) {
			ThrowIncompatibleData(table, "STRUCT_MISSING_FIELDS",
			                      StringUtil::Format("Struct %s missing fields: %s", path,
			                                         names(target, source_count, target_count)));
		}
		if (source_count > target_count) {
			ThrowIncompatibleData(table, "EXTRA_STRUCT_FIELDS",
			                      StringUtil::Format("Cannot write extra fields %s to the struct %s",
			                                         names(source, target_count, source_count), path));
		}
		for (idx_t i = 0; i < source_count; i++) {
			CheckStoreAssign(StructType::GetChildType(source, i), StructType::GetChildType(target, i), strict_policy,
			                 check_leaves, table, path + ".`" + StructType::GetChildName(target, i).GetIdentifierName() + "`",
			                 false);
		}
		return;
	}
	if (!check_leaves || (void_ok && IsNull(source))) {
		return;
	}
	if (!(strict_policy ? SparkCanUpCast(source, target) : SparkCanStoreAssign(source, target))) {
		ThrowIncompatibleData(table, "CANNOT_SAFELY_CAST",
		                      StringUtil::Format("Cannot safely cast %s \"%s\" to \"%s\"", path,
		                                         StringUtil::Upper(SparkTypeName(source)),
		                                         StringUtil::Upper(SparkTypeName(target))));
	}
}

//! Spark's store assignment check of `e` (of type `source`) written to `path` of type `target` under
//! spark.sql.storeAssignmentPolicy: the analysis error Spark raises, or nothing
void SparkStoreAssignCheck(Builder &b, const Expression &e, const LogicalType &source, const LogicalType &target,
                           const string &table, const string &path, bool void_ok) {
	auto policy = StringUtil::Upper(SparkConfGet(b.context, "spark.sql.storeAssignmentPolicy"));
	bool legacy = policy == "LEGACY", strict_policy = policy == "STRICT";
	if (strict_policy &&
	    ((IsNtzType(target) && source.id() == LogicalTypeId::BIGINT) ||
	     (IsKnownNtz(e) && Normalize(target).id() == LogicalTypeId::BIGINT))) {
		// STRICT's BIGINT <-> TIMESTAMP up-cast does not extend to TIMESTAMP_NTZ (STRICT is asked for explicitly:
		// both dialects, like CheckStoreAssign below)
		ThrowIncompatibleData(table, "CANNOT_SAFELY_CAST",
		                      StringUtil::Format("Cannot safely cast %s \"%s\" to \"%s\"", path,
		                                         IsKnownNtz(e) ? "TIMESTAMP_NTZ" : "BIGINT",
		                                         IsKnownNtz(e) ? "BIGINT" : "TIMESTAMP_NTZ"));
	}
	// Spark's analysis error for a value it cannot safely store, in both dialects (the lenient dialect wrote rows that
	// Spark's INSERT never writes, and the table's later reads differed)
	CheckStoreAssign(source, target, strict_policy, !legacy, table, path, void_ok);
	if (legacy) {
		// Spark's CAST (not ANSI): anything Cast.canCast allows, values converted like CAST. What it refuses is an
		// analysis error in both dialects (the lenient dialect would store NULL)
		bool numeric_or_bool = [](const LogicalType &t) {
			return IsNumeric(t) || t.id() == LogicalTypeId::BOOLEAN;
		}(Normalize(target));
		bool ntz_refused = (IsNtzType(target) && (IsNumeric(source) || source.id() == LogicalTypeId::BOOLEAN)) ||
		                   (IsKnownNtz(e) && numeric_or_bool);
		if (ntz_refused || !SparkCanCast(source, target, false)) {
			throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data "
			                      "type mismatch: cannot cast \"%s\" to \"%s\".",
			                      StringUtil::Upper(IsKnownNtz(e) ? "timestamp_ntz" : SparkTypeName(source)),
			                      StringUtil::Upper(SparkTypeName(target)));
		}
	}
}

//! insert_store_check(value, 'table', 'column', CAST(NULL AS column type), inline column): spark_semantics.cpp wraps a value of a
//! positional INSERT that holds a row constructor (the tokenizer makes an unnamed row of named_struct there) when its
//! column holds a map or a struct. DuckDB refuses some casts of an unnamed row while it binds the INSERT (to a MAP; to
//! a STRUCT of another size: tuple_cast.cpp, struct_cast.cpp), before StoreAssignPlan sees the value: Spark's store
//! assignment error is raised here instead (or, for a VALUES column that also holds rows of another type, `inline
//! column` > 0, Spark's inline table error). The value is returned unchanged.
ExprP BindInsertStoreCheck(FunctionBindExpressionInput &input) {
	CheckArgs(input, "insert_store_check", 5, 5);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto constant = [&](idx_t i) {
		return input.children[i]->Cast<BoundConstantExpression>().GetValue().ToString();
	};
	auto table = constant(1), column = constant(2);
	auto target = input.children[3]->GetReturnType();
	auto source = value->GetReturnType();
	if (source == target || IsNull(Normalize(source))) {
		return value;
	}
	try {
		GetCastFunctionInput get_input(input.context);
		CastFunctionSet::Get(input.context).GetCastFunction(source, target, get_input);
	} catch (std::exception &) {
		// DuckDB cannot cast it: Spark's error where Spark has one, else DuckDB's (rethrown)
		auto inline_column = input.children[4]->Cast<BoundConstantExpression>().GetValue().GetValue<int64_t>();
		if (inline_column > 0) {
			throw BinderException("[INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE] Invalid inline table. "
			                      "Found incompatible types in the column %lld for inline table.",
			                      (long long)inline_column);
		}
		SparkStoreAssignCheck(b, *value, Normalize(source), target, table, "`" + column + "`", false);
		throw;
	}
	return value;
}

//! The value `e` stored into `path` (a column, or a field / element of one) of type `target`, or nullptr where
//! DuckDB's cast is kept. `checked`: the store assignment check was done for an enclosing value.
//! `local`: the value is a cell of a VALUES list, which Spark's optimizer evaluates on the driver
//! (ConvertToLocalRelation); `driver`: the statement reads no relation, so a value outside an array or a map is a
//! constant Spark folds on the driver. A failure elsewhere runs in the write task.
ExprP SparkStoreAssign(Builder &b, ExprP &e, const LogicalType &target, const string &table, const string &path,
                       bool void_ok = false, bool checked = false, bool local = false, bool driver = false) {
	auto source = Normalize(e->GetReturnType());
	auto policy = StringUtil::Upper(SparkConfGet(b.context, "spark.sql.storeAssignmentPolicy"));
	bool legacy = policy == "LEGACY", strict_policy = policy == "STRICT";
	if (!checked && !legacy && IsCalendarInterval(e->GetReturnType())) {
		// a CalendarInterval is never store-assigned under ANSI / STRICT, not even to a string (an ANSI interval
		// column and the CalendarInterval are both DuckDB's INTERVAL once normalized)
		ThrowIncompatibleData(table, "CANNOT_SAFELY_CAST",
		                      StringUtil::Format("Cannot safely cast %s \"INTERVAL\" to \"%s\"", path,
		                                         StringUtil::Upper(SparkTypeName(target))));
	}
	if (!checked) {
		SparkStoreAssignCheck(b, *e, source, target, table, path, void_ok);
	}
	if (IsNull(source) || source == Normalize(target)) {
		return nullptr;
	}
	if (legacy) {
		auto value = SparkCast(b, std::move(e), target);
		return value->GetReturnType() == target ? std::move(value) : b.Cast(std::move(value), target);
	}
	if (IsString(target) && !IsString(source)) {
		// the store assignment is an ANSI cast: decimals are plain
		auto text = ToSparkString(b, std::move(e), true);
		return text->GetReturnType() == target ? std::move(text) : b.Cast(std::move(text), target);
	}
	bool both_structs = StructType::IsStruct(source.id()) && StructType::IsStruct(target.id()) &&
	                    StructType::GetChildCount(source) == StructType::GetChildCount(target);
	bool both_lists = (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) ||
	                  (source.id() == LogicalTypeId::MAP && target.id() == LogicalTypeId::MAP);
	if (both_structs || both_lists) {
		// element by element, with the store assignment of each leaf
		auto converted = ConvertNested(
		    b, std::move(e), target,
		    [&](Builder &b, ExprP leaf, const LogicalType &type, const string &leaf_path) {
			    auto replacement = SparkStoreAssign(b, leaf, type, table, leaf_path, false, true, local, driver);
			    return replacement ? std::move(replacement) : b.Cast(std::move(leaf), type);
		    },
		    path);
		return converted;
	}
	bool source_ts = source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ;
	bool target_ts = target.id() == LogicalTypeId::TIMESTAMP || target.id() == LogicalTypeId::TIMESTAMP_TZ;
	if (strict_policy &&
	    ((source.id() == LogicalTypeId::BIGINT && target_ts) || (source_ts && target.id() == LogicalTypeId::BIGINT))) {
		// STRICT's LongType <-> TimestampType up-cast: seconds since the epoch, like CAST
		auto value = SparkCast(b, std::move(e), target);
		return value->GetReturnType() == target ? std::move(value) : b.Cast(std::move(value), target);
	}
	if (!IsNumeric(source) || !IsNumeric(target)) {
		return nullptr;
	}
	if (IsFloating(target)) {
		if (target.id() == LogicalTypeId::FLOAT && source.id() == LogicalTypeId::DOUBLE) {
			// Java's (float) d: out of range is +-Infinity
			return b.Kernel(ScalarFunction(Identifier("spark_double_to_float"), {LogicalType::DOUBLE},
			                               LogicalType::FLOAT, DoubleToFloatKernel),
			                std::move(e));
		}
		return b.Cast(std::move(e), target);
	}
	// integral and decimal columns: fractions are dropped (integral) or rounded HALF_UP (decimal), a value out of
	// range is CAST_OVERFLOW_IN_TABLE_INSERT: NaN and infinities too for an integral column, while Spark's cast of a
	// NaN or an infinity to a decimal is NULL in every mode (Cast.changePrecision catches Decimal's
	// NumberFormatException), so that row stores NULL
	auto input = e->Copy();
	if (IsDecimal(target) && IsFloating(source)) {
		auto finite = b.Call("isfinite", input->Copy());
		auto null = b.NullOf(input->GetReturnType());
		input = b.Case(std::move(finite), std::move(input), std::move(null));
	}
	ExprP value = std::move(e);
	if (IsIntegral(target) && IsFloating(source)) {
		value = b.Call("trunc", b.Cast(std::move(value), LogicalType::DOUBLE));
	} else if (IsIntegral(target) && IsDecimal(source)) {
		value = b.Call("trunc", std::move(value));
	}
	value = b.Cast(std::move(value), target, true);
	auto message = StringUtil::Format(
	    "[CAST_OVERFLOW_IN_TABLE_INSERT] Fail to insert a value of \"%s\" type into the \"%s\" type column %s due to "
	    "an overflow. Use `try_cast` on the input value to tolerate overflow and return NULL instead.",
	    StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(target)), path);
	// a leaf of an array or a map is converted in a lambda over the element (a BoundReference)
	bool in_collection = false;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(*input, [&](const BoundReferenceExpression &) {
		in_collection = true;
	});
	if (!local && !(driver && !in_collection)) {
		// TableOutputResolver wraps every leaf cast in CheckOverflowInTableInsert, at any depth; the error is raised
		// as is where the optimizer evaluates the cast on the driver (a constant, ConstantFolding; a VALUES list), and
		// FileFormatWriter.executeTask wraps it in TASK_WRITE_FAILED where a write task does (a column, an array
		// element or a map key or value: the lambda of ArrayTransform is never foldable)
		message = StringUtil::Format("[TASK_WRITE_FAILED] Task failed while writing rows to `%s`. ", table) + message;
	}
	vector<ExprP> inputs;
	inputs.push_back(std::move(input));
	return RaiseWhereNull(b, std::move(value), std::move(inputs), message);
}

struct StoreAssignRewriter {
	Builder &b;
	const string &table;
	//! the source reads no relation (no scan): its constants are folded on the driver
	bool driver;

	//! Replace the cast DuckDB added for the column (at the root of `expr`) by Spark's store assignment; follow a
	//! plain column reference into a VALUES list (directly or through projections that only pass columns on). In a
	//! VALUES list the cast DuckDB adds has the location of the value it converts; a cast with a location of its own
	//! is part of the value (a typed literal such as DATE '2024-01-01').
	void Rewrite(ExprP &expr, LogicalOperator &op, const string &column, bool in_values = false, bool void_ok = false) {
		if (BoundCastExpression::IsCast(*expr)) {
			auto &cast = expr->Cast<BoundFunctionExpression>();
			if (BoundCastExpression::IsTryCast(cast)) {
				return;
			}
			auto cast_location = cast.GetQueryLocation(), value_location = BoundCastExpression::Child(cast).GetQueryLocation();
			if (in_values && (cast_location.offset != value_location.offset || cast_location.length != value_location.length)) {
				return;
			}
			auto target = cast.GetReturnType();
			auto replacement = SparkStoreAssign(b, BoundCastExpression::ChildMutable(cast), target, table,
			                                    "`" + column + "`", void_ok, false, in_values, driver);
			if (replacement) {
				expr = std::move(replacement);
			}
			return;
		}
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return;
		}
		auto binding = expr->Cast<BoundColumnRefExpression>().Binding();
		idx_t index = binding.column_index;
		for (auto &child : op.children) {
			if (child->type == LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
				auto &get = child->Cast<LogicalExpressionGet>();
				if (get.table_index != binding.table_index) {
					continue;
				}
				// a NULL row is VOID only where every row is (otherwise the VALUES column has the other rows' type)
				bool all_null = true;
				for (auto &row : get.expressions) {
					if (index < row.size()) {
						auto &value = BoundCastExpression::IsCast(*row[index])
						                  ? BoundCastExpression::Child(row[index]->Cast<BoundFunctionExpression>())
						                  : *row[index];
						all_null = all_null && IsNull(Normalize(value.GetReturnType()));
					}
				}
				for (auto &row : get.expressions) {
					if (index < row.size()) {
						Rewrite(row[index], get, column, true, !all_null);
					}
				}
				return;
			}
			if (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
				auto &projection = child->Cast<LogicalProjection>();
				if (projection.table_index != binding.table_index || index >= projection.expressions.size()) {
					continue;
				}
				for (auto &e : projection.expressions) {
					if (e->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
						return; // a query's own expressions: their casts are the query's
					}
				}
				Rewrite(projection.expressions[index], projection, column);
				return;
			}
		}
	}
};

//! Parquet's write of a datetime Spark 3 calls ancient (spark.sql.parquet.datetimeRebaseModeInWrite /
//! int96RebaseModeInWrite = EXCEPTION, the default): a DATE before 1582-10-15 or a TIMESTAMP before the instant
//! 1900-01-01T00:00:00Z, also nested, fails the write task (DataSourceUtils.newRebaseExceptionInWrite, checked per
//! value by ParquetWriteSupport); TIMESTAMP_NTZ and NULL are not checked. CORRECTED writes the value as it is; LEGACY's
//! rebase to the hybrid calendar is not emulated (the value is written as it is).
struct ParquetAncientCheck {
	bool dates, timestamps;
	string table;

	static constexpr int32_t LAST_SWITCH_GREGORIAN_DAY = -141427;               // 1582-10-15
	static constexpr int64_t LAST_SWITCH_GREGORIAN_TS = -2208988800000000LL;  // 1900-01-01T00:00:00Z

	[[noreturn]] void Raise() const {
		throw InvalidInputException(
		    "[TASK_WRITE_FAILED] Task failed while writing rows to %s. [INCONSISTENT_BEHAVIOR_CROSS_VERSION."
		    "WRITE_ANCIENT_DATETIME] You may get a different result due to the upgrading to Spark >= 3.0: writing dates "
		    "before 1582-10-15 or timestamps before 1900-01-01T00:00:00Z into Parquet files can be dangerous, as the "
		    "files may be read by Spark 2.x or legacy versions of Hive later, which uses a legacy hybrid calendar that "
		    "is different from Spark 3.0+'s Proleptic Gregorian calendar.",
		    table);
	}
	void Check(const Value &value, const LogicalType &type) const {
		if (value.IsNull()) {
			return;
		}
		switch (type.id()) {
		case LogicalTypeId::DATE:
			if (dates && value.GetValue<date_t>().days < LAST_SWITCH_GREGORIAN_DAY) {
				Raise();
			}
			return;
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
			if (timestamps && !IsNtzType(type) && Timestamp::GetEpochMicroSeconds(value.GetValue<timestamp_t>()) < LAST_SWITCH_GREGORIAN_TS) {
				Raise();
			}
			return;
		case LogicalTypeId::LIST:
			for (auto &child : ListValue::GetChildren(value)) {
				Check(child, ListType::GetChildType(type));
			}
			return;
		case LogicalTypeId::MAP:
			for (auto &entry : ListValue::GetChildren(value)) {
				auto &kv = StructValue::GetChildren(entry);
				Check(kv[0], MapType::KeyType(type));
				Check(kv[1], MapType::ValueType(type));
			}
			return;
		case LogicalTypeId::STRUCT: {
			auto &children = StructValue::GetChildren(value);
			for (idx_t i = 0; i < children.size(); i++) {
				Check(children[i], StructType::GetChildType(type, i));
			}
			return;
		}
		default:
			return;
		}
	}
};

//! Whether `type` holds a DATE (`dates`) or a TIMESTAMP that is not a TIMESTAMP_NTZ (`timestamps`)
bool HasAncientCandidate(const LogicalType &type, bool dates, bool timestamps) {
	return TypeVisitor::Contains(type, [&](const LogicalType &t) {
		return (dates && t.id() == LogicalTypeId::DATE) ||
		       (timestamps && (t.id() == LogicalTypeId::TIMESTAMP || t.id() == LogicalTypeId::TIMESTAMP_TZ) &&
		        !IsNtzType(t));
	});
}

ExprP ParquetAncientCheckKernel(Builder &b, ExprP value, const LogicalType &column_type, ParquetAncientCheck check) {
	auto type = value->GetReturnType();
	ScalarFunction function(Identifier("spark_parquet_write_check@@" + check.table), {type}, type,
	                        [check, column_type](DataChunk &args, ExpressionState &, Vector &result) {
		                        auto &input = args.data[0];
		                        auto count = args.size();
		                        auto id = column_type.id();
		                        if (id == LogicalTypeId::DATE || id == LogicalTypeId::TIMESTAMP ||
		                            id == LogicalTypeId::TIMESTAMP_TZ) {
			                        UnifiedVectorFormat data;
			                        input.ToUnifiedFormat(count, data);
			                        for (idx_t i = 0; i < count; i++) {
				                        auto index = data.sel->get_index(i);
				                        if (!data.validity.RowIsValid(index)) {
					                        continue;
				                        }
				                        if (id == LogicalTypeId::DATE) {
					                        if (UnifiedVectorFormat::GetData<date_t>(data)[index].days <
					                            ParquetAncientCheck::LAST_SWITCH_GREGORIAN_DAY) {
						                        check.Raise();
					                        }
				                        } else if (Timestamp::GetEpochMicroSeconds(
				                                       UnifiedVectorFormat::GetData<timestamp_t>(data)[index]) <
				                                   ParquetAncientCheck::LAST_SWITCH_GREGORIAN_TS) {
					                        check.Raise();
				                        }
			                        }
		                        } else {
			                        for (idx_t i = 0; i < count; i++) {
				                        check.Check(input.GetValue(i), column_type);
			                        }
		                        }
		                        result.Reference(input);
	                        });
	function.SetFallible();
	vector<ExprP> args;
	args.push_back(std::move(value));
	return b.Kernel(function, std::move(args));
}

//! whether a plan scans a table or a table function (a constant query has a dummy scan, a VALUES list an expression
//! get)
bool ReadsRelation(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		return true;
	}
	for (auto &child : op.children) {
		if (ReadsRelation(*child)) {
			return true;
		}
	}
	return false;
}

void StoreAssignPlan(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		StoreAssignPlan(context, *child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_INSERT || op.children.empty() ||
	    op.children[0]->type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return;
	}
	auto &insert = op.Cast<LogicalInsert>();
	auto &projection = op.children[0]->Cast<LogicalProjection>();
	vector<string> names;
	for (auto &column : insert.table.GetColumns().Physical()) {
		names.push_back(column.Name().GetIdentifierName());
	}
	if (names.size() != projection.expressions.size()) {
		return;
	}
	Builder b(context);
	auto table = insert.table.name.GetIdentifierName();
	StoreAssignRewriter rewriter {b, table, !ReadsRelation(*op.children[0])};
	for (idx_t i = 0; i < names.size(); i++) {
		rewriter.Rewrite(projection.expressions[i], projection, names[i]);
	}
	if (StringUtil::CIEquals(SparkTag(insert.table, "spark.provider"), "parquet")) {
		auto mode = [&](const char *key) {
			return StringUtil::Upper(SparkConfGet(context, key)) == "EXCEPTION";
		};
		bool dates = mode("spark.sql.parquet.datetimeRebaseModeInWrite");
		bool int96 = StringUtil::Upper(SparkConfGet(context, "spark.sql.parquet.outputTimestampType")) == "INT96";
		bool timestamps = mode(int96 ? "spark.sql.parquet.int96RebaseModeInWrite"
		                             : "spark.sql.parquet.datetimeRebaseModeInWrite");
		idx_t i = 0;
		for (auto &column : insert.table.GetColumns().Physical()) {
			auto &type = column.Type();
			if (i < projection.expressions.size() && HasAncientCandidate(type, dates, timestamps)) {
				projection.expressions[i] = ParquetAncientCheckKernel(
				    b, std::move(projection.expressions[i]), type, ParquetAncientCheck {dates, timestamps, "`" + table + "`"});
			}
			i++;
		}
	}
}

//===----------------------------------------------------------------------===//
// DATE '...' / TIMESTAMP '...' typed literals: Spark's stringToDate / stringToTimestamp (the forms of CAST: 'yyyy',
// 'yyyy-[m]m', signed and extended years, text after ' ' or 'T', a zone), a value Spark rejects is
// INVALID_TYPED_LITERAL. DuckDB binds the literal as a cast of the string (the cast has the literal's location, the
// string none) and folds it in the optimizer, after this hook.
//===----------------------------------------------------------------------===//
void RewriteTypedLiterals(Builder &b, ExprP &expr) {
	if (BoundCastExpression::IsCast(*expr)) {
		auto &cast = expr->Cast<BoundFunctionExpression>();
		auto &child = BoundCastExpression::Child(cast);
		auto target = cast.GetReturnType();
		if (!BoundCastExpression::IsTryCast(cast) && child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		    child.GetReturnType().id() == LogicalTypeId::VARCHAR &&
		    (target.id() == LogicalTypeId::DATE || target.id() == LogicalTypeId::TIMESTAMP) &&
		    cast.GetQueryLocation().IsValid() && !child.GetQueryLocation().IsValid()) {
			auto &text = child.Cast<BoundConstantExpression>().GetValue();
			if (!text.IsNull()) {
				auto parse = SparkCast(b, child.Copy(), target);
				auto value = ExpressionExecutor::EvaluateScalar(b.context, *parse);
				if (value.IsNull()) {
					throw ParserException("[INVALID_TYPED_LITERAL] The value of the typed literal \"%s\" is invalid: '%s'.",
					                      target.id() == LogicalTypeId::DATE ? "DATE" : "TIMESTAMP", text.ToString());
				}
				auto location = cast.GetQueryLocation();
				expr = make_uniq<BoundConstantExpression>(value);
				expr->SetQueryLocation(location);
				return;
			}
		}
	}
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { RewriteTypedLiterals(b, child); });
}

void TypedLiteralPlan(Builder &b, LogicalOperator &op) {
	for (auto &child : op.children) {
		TypedLiteralPlan(b, *child);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { RewriteTypedLiterals(b, *expr); });
}

//===----------------------------------------------------------------------===//
// x [NOT] IN (subquery): Spark plans it as an existence join, so it is never NULL: IN is true where a row matches and
// false otherwise (also for a NULL x or a NULL in the subquery); NOT IN (Not(InSubquery), null-aware) is false where
// a row matches or compares NULL, true otherwise (also for a NULL x against an empty subquery). A NULL literal x
// stays NULL (Spark folds it). DuckDB plans the subquery as a MARK join whose mark column is NULL in these cases:
// references to the mark become coalesce(mark, false), or coalesce(mark, true) under an odd number of NOTs (see
// RewriteMarks). Filter predicates made of AND / OR / NOT are left alone so DuckDB still plans semi / anti joins.
//===----------------------------------------------------------------------===//
struct InSubqueryMark {
	ColumnBinding binding;
	bool null_value;
	//! read by an expression (which coalesced it or, in a filter, left it alone)
	bool consumed = false;
	//! a projection's expression that only passes the mark on (coalesced if nothing above reads the column)
	ExprP *passed = nullptr;
	//! read by the condition of an outer join from its preserved side: Spark keeps the IN there and evaluates it with
	//! InSubqueryExec (NULL when no row matches and the subquery has a NULL), as DuckDB's mark does
	bool keep = false;
};

void CollectInSubqueryMarks(ClientContext &context, LogicalOperator &op, vector<InSubqueryMark> &marks) {
	for (auto &child : op.children) {
		CollectInSubqueryMarks(context, *child, marks);
	}
	if ((op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op.type != LogicalOperatorType::LOGICAL_DELIM_JOIN)) {
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::MARK) {
		return;
	}
	bool equality = false, null_value = false;
	idx_t equalities = 0;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		equality = true;
		equalities++;
		auto &left = condition.GetLHS();
		if (left.IsFoldable() && ExpressionExecutor::EvaluateScalar(context, left).IsNull()) {
			null_value = true;
		}
	}
	if (equality) {
		// Spark folds a NULL value to NULL only for a single-column IN (NullPropagation); (1, NULL) IN (...) is a join
		marks.push_back({ColumnBinding(join.mark_index, ProjectionIndex(0)), null_value && equalities == 1});
	}
}

optional_ptr<InSubqueryMark> FindMark(vector<InSubqueryMark> &marks, const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &binding = expr.Cast<BoundColumnRefExpression>().Binding();
	for (auto &mark : marks) {
		if (mark.binding == binding) {
			return &mark;
		}
	}
	return nullptr;
}

ExprP CoalesceMark(ExprP ref, const InSubqueryMark &mark, bool otherwise) {
	if (mark.null_value) {
		return make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
	}
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, LogicalType::BOOLEAN);
	result->GetChildrenMutable().push_back(std::move(ref));
	result->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(otherwise)));
	return std::move(result);
}

//! Spark pushes NOT through AND / OR and removes double negation (BooleanSimplification) before it rewrites IN
//! subqueries, so an IN under an odd number of NOTs (counted through AND / OR / NOT only) is the null-aware
//! Not(InSubquery): its mark becomes coalesce(mark, true) under those NOTs, otherwise coalesce(mark, false).
//! `logic_only`: the expression is reached from a filter's root through AND / OR / NOT only; there three-valued logic
//! already keeps the rows Spark keeps (and DuckDB still plans semi / anti joins), so the marks are left alone.
void RewriteMarks(vector<InSubqueryMark> &marks, ExprP &expr, bool negated, bool logic_only) {
	auto type = expr->GetExpressionType();
	if (type == ExpressionType::CONJUNCTION_AND || type == ExpressionType::CONJUNCTION_OR) {
		ExpressionIterator::EnumerateChildren(*expr,
		                                      [&](ExprP &child) { RewriteMarks(marks, child, negated, logic_only); });
		return;
	}
	if (type == ExpressionType::OPERATOR_NOT && expr->Cast<BoundOperatorExpression>().GetChildrenMutable().size() == 1) {
		RewriteMarks(marks, expr->Cast<BoundOperatorExpression>().GetChildrenMutable()[0], !negated, logic_only);
		return;
	}
	if ((type == ExpressionType::COMPARE_EQUAL || type == ExpressionType::COMPARE_NOTEQUAL) &&
	    expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		// BooleanSimplification: x = true is x and x = false is NOT x; x != true is NOT x and x != false is x (an IN
		// below is the null-aware Not(InSubquery))
		bool equal = type == ExpressionType::COMPARE_EQUAL;
		auto &cmp = expr->Cast<BoundFunctionExpression>();
		auto &left = BoundComparisonExpression::LeftMutable(cmp);
		auto &right = BoundComparisonExpression::RightMutable(cmp);
		for (auto side : {&left, &right}) {
			auto &other = side == &left ? right : left;
			if ((*side)->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				auto &value = (*side)->Cast<BoundConstantExpression>().GetValue();
				if (value.type().id() == LogicalTypeId::BOOLEAN && !value.IsNull()) {
					RewriteMarks(marks, other, value.GetValue<bool>() == equal ? negated : !negated, false);
					return;
				}
			}
		}
	}
	auto mark = FindMark(marks, *expr);
	if (mark) {
		mark->consumed = true;
		if (mark->keep && !mark->null_value) {
			return;
		}
		if (!logic_only || mark->null_value) {
			expr = CoalesceMark(std::move(expr), *mark, negated);
		}
		return;
	}
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { RewriteMarks(marks, child, false, false); });
}

void InSubqueryPlan(vector<InSubqueryMark> &marks, LogicalOperator &op) {
	for (auto &child : op.children) {
		InSubqueryPlan(marks, *child);
	}
	bool filter = op.type == LogicalOperatorType::LOGICAL_FILTER;
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		// a projection that passes the mark on (the decorrelated plan of a correlated IN projects it up to the filter)
		// is a mark itself: the coalesce belongs to the expression that reads it
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			auto mark = FindMark(marks, *projection.expressions[i]);
			if (mark) {
				mark->consumed = true;
				InSubqueryMark passed {ColumnBinding(projection.table_index, ProjectionIndex(i)), mark->null_value};
				passed.passed = &projection.expressions[i];
				marks.push_back(passed);
			}
		}
		for (auto &expr : projection.expressions) {
			if (!FindMark(marks, *expr)) {
				RewriteMarks(marks, expr, false, false);
			}
		}
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_ANY_JOIN || op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		// an outer join's condition that reads a mark from the side the join preserves stays a join condition in
		// Spark (PushPredicateThroughJoin cannot push it into that side): the IN keeps its NULL
		auto &join = op.Cast<LogicalJoin>();
		bool left = join.join_type == JoinType::LEFT || join.join_type == JoinType::OUTER;
		bool right = join.join_type == JoinType::RIGHT || join.join_type == JoinType::OUTER;
		if ((left || right) && op.children.size() == 2) {
			for (auto &mark : marks) {
				for (idx_t side = 0; side < 2; side++) {
					if (!(side == 0 ? left : right)) {
						continue;
					}
					for (auto &binding : op.children[side]->GetColumnBindings()) {
						if (binding == mark.binding) {
							mark.keep = true;
						}
					}
				}
			}
			LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { RewriteMarks(marks, *expr, false, false); });
			for (auto &mark : marks) {
				mark.keep = false;
			}
			return;
		}
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { RewriteMarks(marks, *expr, false, filter); });
}

//! spark_strict: an IN / EXISTS subquery in the select list of an aggregate query whose value is not an aggregate
//! (SELECT a, a IN (SELECT ...) FROM t GROUP BY a) passes Spark 3.5's analysis, but its planner fails with
//! IllegalStateException "Couldn't find exists#.. in [..]" when the query runs (RewritePredicateSubquery). DuckDB plans
//! it as a MARK join over the aggregate that the projection reads; HAVING (a filter), a predicate that is itself a
//! grouping expression and `max(a) IN (...)` work in Spark too and are not matched.
void StrictInSubqueryOverAggregate(LogicalOperator &op) {
	for (auto &child : op.children) {
		StrictInSubqueryOverAggregate(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_PROJECTION || op.children.empty()) {
		return;
	}
	vector<reference<LogicalComparisonJoin>> joins;
	auto current = op.children[0].get();
	// a HAVING predicate is a filter between the mark joins and the aggregate
	while (current->type == LogicalOperatorType::LOGICAL_FILTER ||
	       ((current->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	         current->type == LogicalOperatorType::LOGICAL_DELIM_JOIN) &&
	        current->Cast<LogicalComparisonJoin>().join_type == JoinType::MARK)) {
		if (current->type != LogicalOperatorType::LOGICAL_FILTER) {
			joins.push_back(current->Cast<LogicalComparisonJoin>());
		}
		current = current->children[0].get();
	}
	if (joins.empty() || current->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	auto aggregate_index = current->Cast<LogicalAggregate>().aggregate_index;
	unordered_set<idx_t> referenced, condition_referenced;
	auto *target = &referenced;
	std::function<void(Expression &)> collect = [&](Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			target->insert(expr.Cast<BoundColumnRefExpression>().Binding().table_index.index);
		}
		ExpressionIterator::EnumerateChildren(expr, collect);
	};
	for (auto &expr : op.expressions) {
		collect(*expr);
	}
	target = &condition_referenced;
	bool any_marks = false, any_over_aggregate = false;
	for (auto &join_ref : joins) {
		auto &join = join_ref.get();
		if (!referenced.count(join.mark_index.index)) {
			continue;
		}
		any_marks = true;
		for (auto &condition : join.conditions) {
			if (condition.IsComparison()) {
				condition_referenced.clear();
				collect(condition.GetLHS());
				any_over_aggregate = any_over_aggregate || condition_referenced.count(aggregate_index.index);
			}
		}
	}
	// Spark 3.5 plans all of them when one of the subqueries is over an aggregate (max(a) IN (...), a IN (...))
	if (any_marks && !any_over_aggregate) {
		throw InvalidInputException(
		    "IllegalStateException: Spark 3.5 cannot plan an IN / EXISTS subquery over grouping columns in the "
		    "select list of an aggregate query (Couldn't find exists in the aggregate's output); use it in HAVING "
		    "or GROUP BY the predicate");
	}
}

//! The mark set by spark_strict's parser on a CREATE TABLE without USING. The parse and the execution can run in
//! different dialects (RESET current_dialect later in the script), so the mark never reaches the catalog.
void CheckHiveTableMark(LogicalOperator &op, bool strict) {
	if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN && !op.children.empty()) {
		CheckHiveTableMark(*op.children[0], strict);
		return;
	}
	if (op.type != LogicalOperatorType::LOGICAL_CREATE_TABLE) {
		return;
	}
	auto &base = *op.Cast<LogicalCreateTable>().info->base;
	auto replace = base.tags.find("spark_replace_table");
	if (replace != base.tags.end()) {
		auto text = replace->second;
		base.tags.erase(replace);
		if (strict) {
			auto bar = text.find('|');
			throw ParserException("[UNSUPPORTED_FEATURE.TABLE_OPERATION] The feature is not supported: Table %s does "
			                      "not support %s. Please check the current catalog and namespace to make sure the "
			                      "qualified table name is expected, and also check the catalog implementation which "
			                      "is configured by \"spark.sql.catalog\".",
			                      text.substr(0, bar), text.substr(bar + 1));
		}
		return;
	}
	auto mark = base.tags.find("spark_hive_table");
	if (mark == base.tags.end()) {
		return;
	}
	base.tags.erase(mark);
	if (strict) {
		// Spark's AnalysisException text; EXPLAIN there returns it as the plan text instead of raising it
		throw ParserException("[NOT_SUPPORTED_COMMAND_WITHOUT_HIVE_SUPPORT] CREATE Hive TABLE (AS SELECT) is not "
		                      "supported, if you want to enable it, please set \"spark.sql.catalogImplementation\" to "
		                      "\"hive\". (add a USING clause, for example USING parquet, to create a data source table)");
	}
}

//===----------------------------------------------------------------------===//
// spark_strict: Spark's CalendarIntervalType is not orderable: max / min, sort_array, array_max / array_min (the
// plan pass) and ORDER BY (found in the plan too). An interval is recognized by
// its origin: make_interval, CAST(string AS INTERVAL), or a constant with months and a time part; a column of
// them is not.
//===----------------------------------------------------------------------===//
using ProjectionMap = unordered_map<idx_t, LogicalProjection *>;

ExprP MakeOrderKey(Builder &b, ExprP value);

//! Sort orders of arrays / structs through order_key (Spark orders a NULL element / field first): applied to the
//! resolved keys, so names, ordinals, aliases, ORDER BY ALL and DISTINCT / UNION keep DuckDB's resolution
bool NeedsOrderKey(const LogicalType &type);

//! max / min of an array / struct: arg_max / arg_min of the value by its order key (a NULL element sorts first); of a
//! float, by the value with -0.0 as 0.0
unique_ptr<BoundAggregateExpression> NestedMaxMin(Builder &b, const string &name, const Expression &argument,
                                                  unique_ptr<Expression> *filter, AggregateType aggregate_type) {
	auto type = Normalize(argument.GetReturnType());
	bool floating = type.id() == LogicalTypeId::FLOAT || type.id() == LogicalTypeId::DOUBLE;
	if ((name != "max" && name != "min") || (!NeedsOrderKey(type) && !floating)) {
		return nullptr;
	}
	if (floating) {
		// Spark's max / min keep the first of equal values (0.0 and -0.0 are equal in its ordering); DuckDB's keep
		// the last
		vector<ExprP> children;
		children.push_back(argument.Copy());
		FunctionBinder binder(b.context);
		return binder.BindAggregateFunction(SparkFloatMaxMin(name == "max", type), std::move(children),
		                                    filter ? std::move(*filter) : nullptr, aggregate_type);
	}
	auto value = argument.Copy();
	auto key = MakeOrderKey(b, value->Copy());
	vector<LogicalType> types {value->GetReturnType(), key->GetReturnType()};
	auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    b.context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA),
	                             Identifier(name == "max" ? "arg_max" : "arg_min")),
	    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
	auto core = entry->functions.GetFunctionByArguments(b.context, types);
	vector<ExprP> children;
	children.push_back(std::move(value));
	children.push_back(std::move(key));
	FunctionBinder binder(b.context);
	return binder.BindAggregateFunction(*core, std::move(children), filter ? std::move(*filter) : nullptr, aggregate_type);
}

//! max_by / min_by (arg_max_null / arg_min_null) with an array / struct ordering key: the same function over the key's
//! order key
unique_ptr<BoundAggregateExpression> NestedArgMaxMin(Builder &b, const string &name, const Expression &value,
                                                     const Expression &ordering, unique_ptr<Expression> *filter,
                                                     AggregateType aggregate_type) {
	// the bound arg_max_null / arg_min_null carry the names max_by / min_by
	string target = name == "max_by" ? "arg_max_null" : name == "min_by" ? "arg_min_null" : name;
	if ((target != "arg_max_null" && target != "arg_min_null" && target != "arg_max" && target != "arg_min") ||
	    !NeedsOrderKey(Normalize(ordering.GetReturnType()))) {
		return nullptr;
	}
	auto key = MakeOrderKey(b, ordering.Copy());
	vector<LogicalType> types {value.GetReturnType(), key->GetReturnType()};
	auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    b.context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(target)),
	    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
	auto core = entry->functions.GetFunctionByArguments(b.context, types);
	vector<ExprP> children;
	children.push_back(value.Copy());
	children.push_back(std::move(key));
	FunctionBinder binder(b.context);
	return binder.BindAggregateFunction(*core, std::move(children), filter ? std::move(*filter) : nullptr, aggregate_type);
}

void NestedMaxMinPlan(Builder &b, LogicalOperator &op) {
	for (auto &expr : op.expressions) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
			auto &aggregate = expr->Cast<BoundAggregateExpression>();
			if (aggregate.GetChildren().size() == 2) {
				auto replaced = NestedArgMaxMin(b, aggregate.Function().GetName().GetIdentifierName(),
				                                *aggregate.GetChildren()[0], *aggregate.GetChildren()[1],
				                                &aggregate.GetFilterMutable(), aggregate.GetAggregateType());
				if (replaced) {
					replaced->SetAlias(aggregate.GetAlias());
					expr = std::move(replaced);
				}
				continue;
			}
			if (aggregate.GetChildren().size() != 1) {
				continue;
			}
			auto replaced = NestedMaxMin(b, aggregate.Function().GetName().GetIdentifierName(),
			                             *aggregate.GetChildren()[0], &aggregate.GetFilterMutable(),
			                             aggregate.GetAggregateType());
			if (replaced) {
				replaced->SetAlias(aggregate.GetAlias());
				expr = std::move(replaced);
			}
		} else if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
			auto &window = expr->Cast<BoundWindowExpression>();
			if (!window.AggregateFunction() || window.GetChildren().size() > 2 || window.GetChildren().empty()) {
				continue;
			}
			auto name = window.AggregateFunction()->GetName().GetIdentifierName();
			auto replaced = window.GetChildren().size() == 2
			                    ? NestedArgMaxMin(b, name, *window.GetChildren()[0], *window.GetChildren()[1], nullptr,
			                                      AggregateType::NON_DISTINCT)
			                    : NestedMaxMin(b, name, *window.GetChildren()[0], nullptr, AggregateType::NON_DISTINCT);
			if (replaced) {
				window.AggregateFunctionMutable() = make_uniq<BoundAggregateFunction>(replaced->Function());
				window.BindInfoMutable() = replaced->BindInfo() ? replaced->BindInfo()->Copy() : nullptr;
				window.GetChildrenMutable() = std::move(replaced->GetChildrenMutable());
			}
		}
	}
}

void OrderKeyPlan(Builder &b, LogicalOperator &op) {
	for (auto &child : op.children) {
		OrderKeyPlan(b, *child);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || op.type == LogicalOperatorType::LOGICAL_WINDOW) {
		NestedMaxMinPlan(b, op);
	}
	auto wrap = [&](vector<BoundOrderByNode> &orders) {
		for (auto &order : orders) {
			order.expression = MakeOrderKey(b, std::move(order.expression));
		}
	};
	if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		wrap(op.Cast<LogicalOrder>().orders);
	} else if (op.type == LogicalOperatorType::LOGICAL_TOP_N) {
		wrap(op.Cast<LogicalTopN>().orders);
	} else if (op.type == LogicalOperatorType::LOGICAL_WINDOW) {
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
				wrap(expr->Cast<BoundWindowExpression>().OrderByMutable());
			}
		}
	}
}

//===----------------------------------------------------------------------===//
// CAST between a year-month and a day-time interval is rejected at analysis. Both are one INTERVAL type here, so the
// kind of a non-constant operand is inferred from where it comes from: a constant or VALUES value, make_ym_interval /
// make_dt_interval, a CAST to an interval range, arithmetic on those. A column of a table is not known.
//===----------------------------------------------------------------------===//
enum class IntervalKind { UNKNOWN, YEAR_MONTH, DAY_TIME, CALENDAR };

struct IntervalSources {
	ProjectionMap projections;
	unordered_map<idx_t, LogicalExpressionGet *> expression_gets;
	unordered_map<idx_t, LogicalColumnDataGet *> data_gets;
	unordered_map<idx_t, LogicalSetOperation *> set_operations;
	unordered_map<idx_t, LogicalOperator *> ctes;         //! CTE index -> the CTE definition
	unordered_map<idx_t, idx_t> cte_references;           //! CTE reference table index -> CTE index
	unordered_map<idx_t, LogicalAggregate *> aggregates;  //! aggregate and group table indexes
	unordered_map<idx_t, LogicalAggregate *> groups;
	unordered_map<idx_t, LogicalWindow *> windows;
	//! kind per (table, column): a VALUES list is not re-evaluated for every cast
	mutable unordered_map<idx_t, unordered_map<idx_t, int>> cache;
};

void CollectIntervalSources(LogicalOperator &op, IntervalSources &sources) {
	for (auto &child : op.children) {
		CollectIntervalSources(*child, sources);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		sources.projections[projection.table_index.index] = &projection;
		break;
	}
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET: {
		auto &get = op.Cast<LogicalExpressionGet>();
		sources.expression_gets[get.table_index.index] = &get;
		break;
	}
	case LogicalOperatorType::LOGICAL_CHUNK_GET: {
		auto &get = op.Cast<LogicalColumnDataGet>();
		sources.data_gets[get.table_index.index] = &get;
		break;
	}
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT: {
		auto &set_operation = op.Cast<LogicalSetOperation>();
		sources.set_operations[set_operation.table_index.index] = &set_operation;
		break;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		if (!op.children.empty()) {
			sources.ctes[op.Cast<LogicalMaterializedCTE>().table_index.index] = op.children[0].get();
		}
		break;
	case LogicalOperatorType::LOGICAL_CTE_REF: {
		auto &reference = op.Cast<LogicalCTERef>();
		sources.cte_references[reference.table_index.index] = reference.cte_index.index;
		break;
	}
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &aggregate = op.Cast<LogicalAggregate>();
		sources.aggregates[aggregate.aggregate_index.index] = &aggregate;
		sources.groups[aggregate.group_index.index] = &aggregate;
		break;
	}
	case LogicalOperatorType::LOGICAL_WINDOW: {
		auto &window = op.Cast<LogicalWindow>();
		sources.windows[window.window_index.index] = &window;
		break;
	}
	default:
		break;
	}
}

IntervalKind IntervalValueKind(const Value &value) {
	if (IsCalendarInterval(value.type())) {
		return IntervalKind::CALENDAR;
	}
	if (value.IsNull()) {
		return IntervalKind::UNKNOWN;
	}
	auto interval = value.GetValue<interval_t>();
	if (interval.months != 0 && interval.days == 0 && interval.micros == 0) {
		return IntervalKind::YEAR_MONTH;
	}
	if (interval.months == 0 && (interval.days != 0 || interval.micros != 0)) {
		return IntervalKind::DAY_TIME;
	}
	return IntervalKind::UNKNOWN;
}

IntervalKind MergeIntervalKinds(IntervalKind a, IntervalKind b) {
	return a == IntervalKind::UNKNOWN ? b : a;
}

bool IntervalRangeKind(const string &text, bool &year_month, string &name);

//! the first and last field (0 YEAR .. 5 SECOND) of a range such as DAY TO SECOND
bool IntervalRangeFields(const string &text, int &lo, int &hi);

string IntervalRangeOfKey(const string &key, const string &prefix) {
	auto name = key.substr(prefix.size());
	return name.substr(0, std::min(name.find("@@"), name.find('(')));
}

IntervalKind IntervalKindOf(Builder &b, const Expression &expr, const IntervalSources &sources, int depth = 0);

IntervalKind IntervalBindingKind(Builder &b, const ColumnBinding &binding, const IntervalSources &sources, int depth);

IntervalKind IntervalBindingKindUncached(Builder &b, idx_t table, idx_t column, const IntervalSources &sources,
                                         int depth) {
	auto projection = sources.projections.find(table);
	if (projection != sources.projections.end()) {
		if (column >= projection->second->expressions.size()) {
			return IntervalKind::UNKNOWN;
		}
		return IntervalKindOf(b, *projection->second->expressions[column], sources, depth + 1);
	}
	auto expression_get = sources.expression_gets.find(table);
	if (expression_get != sources.expression_gets.end()) {
		auto kind = IntervalKind::UNKNOWN;
		for (auto &row : expression_get->second->expressions) {
			if (column < row.size()) {
				kind = MergeIntervalKinds(kind, IntervalKindOf(b, *row[column], sources, depth + 1));
			}
		}
		return kind;
	}
	auto data_get = sources.data_gets.find(table);
	if (data_get != sources.data_gets.end()) {
		if (!data_get->second->collection || data_get->second->collection->Count() > 10000 ||
		    column >= data_get->second->chunk_types.size()) {
			return IntervalKind::UNKNOWN;
		}
		auto kind = IntervalKind::UNKNOWN;
		for (auto &row : data_get->second->collection->Rows()) {
			kind = MergeIntervalKinds(kind, IntervalValueKind(row.GetValue(column)));
		}
		return kind;
	}
	// UNION / UNION ALL / INTERSECT / EXCEPT: Spark's operands have one interval kind (mixed kinds are rejected)
	auto set_operation = sources.set_operations.find(table);
	if (set_operation != sources.set_operations.end()) {
		auto kind = IntervalKind::UNKNOWN;
		for (auto &child : set_operation->second->children) {
			auto bindings = child->GetColumnBindings();
			if (column < bindings.size()) {
				kind = MergeIntervalKinds(kind, IntervalBindingKind(b, bindings[column], sources, depth + 1));
			}
		}
		return kind;
	}
	auto reference = sources.cte_references.find(table);
	if (reference != sources.cte_references.end()) {
		auto cte = sources.ctes.find(reference->second);
		if (cte == sources.ctes.end()) {
			return IntervalKind::UNKNOWN;
		}
		auto bindings = cte->second->GetColumnBindings();
		return column < bindings.size() ? IntervalBindingKind(b, bindings[column], sources, depth + 1)
		                                : IntervalKind::UNKNOWN;
	}
	auto aggregate = sources.aggregates.find(table);
	if (aggregate != sources.aggregates.end()) {
		auto &expressions = aggregate->second->expressions;
		return column < expressions.size() ? IntervalKindOf(b, *expressions[column], sources, depth + 1)
		                                   : IntervalKind::UNKNOWN;
	}
	auto group = sources.groups.find(table);
	if (group != sources.groups.end()) {
		auto &groups = group->second->groups;
		return column < groups.size() ? IntervalKindOf(b, *groups[column], sources, depth + 1) : IntervalKind::UNKNOWN;
	}
	auto window = sources.windows.find(table);
	if (window != sources.windows.end()) {
		auto &expressions = window->second->expressions;
		return column < expressions.size() ? IntervalKindOf(b, *expressions[column], sources, depth + 1)
		                                   : IntervalKind::UNKNOWN;
	}
	return IntervalKind::UNKNOWN;
}

IntervalKind IntervalBindingKind(Builder &b, const ColumnBinding &binding, const IntervalSources &sources, int depth) {
	idx_t table = binding.table_index.index, column = binding.column_index.GetIndexUnsafe();
	if (depth > 16) {
		return IntervalKind::UNKNOWN;
	}
	auto &columns = sources.cache[table];
	auto found = columns.find(column);
	if (found != columns.end()) {
		return IntervalKind(found->second);
	}
	auto kind = IntervalBindingKindUncached(b, table, column, sources, depth);
	columns[column] = int(kind);
	return kind;
}

IntervalKind IntervalKindOf(Builder &b, const Expression &expr, const IntervalSources &sources, int depth) {
	if (depth > 16 || expr.GetReturnType().id() != LogicalTypeId::INTERVAL) {
		return IntervalKind::UNKNOWN;
	}
	int type_start, type_end;
	if (SparkIntervalRange(expr.GetReturnType(), type_start, type_end)) {
		return type_start < 2 ? IntervalKind::YEAR_MONTH : IntervalKind::DAY_TIME;
	}
	if (IsCalendarInterval(expr.GetReturnType())) {
		return IntervalKind::CALENDAR;
	}
	if (BoundCastExpression::IsCast(expr)) {
		// an implicit widening of a range to INTERVAL (a set operation, CASE, coalesce) keeps the kind
		auto &child = BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
		if (child.GetReturnType().id() == LogicalTypeId::INTERVAL) {
			return IntervalKindOf(b, child, sources, depth + 1);
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return IntervalBindingKind(b, expr.Cast<BoundColumnRefExpression>().Binding(), sources, depth);
	}
	if (expr.IsFoldable()) {
		Value folded;
		// a failing constant (1 DAY / 0) falls through to the structural rules
		if (ExpressionExecutor::TryEvaluateScalar(b.context, expr, folded)) {
			return IntervalValueKind(folded);
		}
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE || expr.GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
		// sum / avg / min / max / first ... of an interval keep its kind
		const vector<unique_ptr<Expression>> *children;
		string aggregate_name;
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
			auto &aggregate = expr.Cast<BoundAggregateExpression>();
			children = &aggregate.GetChildren();
			aggregate_name = aggregate.Function().GetName().GetIdentifierName();
		} else {
			auto &window = expr.Cast<BoundWindowExpression>();
			children = &window.GetChildren();
			aggregate_name = window.AggregateFunction() ? window.AggregateFunction()->GetName().GetIdentifierName() : "";
			if (!window.AggregateFunction() && (expr.GetReturnType().id() == LogicalTypeId::INTERVAL)) {
				// lag / lead / first_value / last_value / nth_value take the interval from the first child
				aggregate_name = "value";
			}
		}
		if (children->empty() || (*children)[0]->GetReturnType().id() != LogicalTypeId::INTERVAL ||
		    expr.GetReturnType().id() != LogicalTypeId::INTERVAL) {
			return IntervalKind::UNKNOWN;
		}
		static const unordered_set<string> keep = {"sum",  "avg",       "mean",      "min",   "max",   "first",
		                                           "last", "any_value", "try_sum",    "try_avg", "arg_min", "arg_max",
		                                           "value", "sum_no_overflow", "first_value", "last_value"};
		auto stripped = StringUtil::Lower(aggregate_name);
		if (StringUtil::StartsWith(stripped, "spark_")) {
			stripped = stripped.substr(6);
		}
		stripped = stripped.substr(0, stripped.find("@@"));
		if (!keep.count(stripped)) {
			return IntervalKind::UNKNOWN;
		}
		return IntervalKindOf(b, *(*children)[0], sources, depth + 1);
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CASE) {
		auto &case_expr = expr.Cast<BoundCaseExpression>();
		auto kind = IntervalKindOf(b, case_expr.Else(), sources, depth + 1);
		for (auto &check : case_expr.CaseChecks()) {
			kind = MergeIntervalKinds(kind, IntervalKindOf(b, *check.then_expr, sources, depth + 1));
		}
		return kind;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR && expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
		auto kind = IntervalKind::UNKNOWN;
		for (auto &child : expr.Cast<BoundOperatorExpression>().GetChildren()) {
			kind = MergeIntervalKinds(kind, IntervalKindOf(b, *child, sources, depth + 1));
		}
		return kind;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return IntervalKind::UNKNOWN;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	string name = function.Function().GetName().GetIdentifierName();
	auto kernel = dynamic_cast<const SparkKernelData *>(function.BindInfo().get());
	if (kernel) {
		name = kernel->key;
	}
	const string prefix = "spark_interval_range_cast@@";
	if (StringUtil::StartsWith(name, prefix)) {
		bool year_month;
		string range_name;
		if (IntervalRangeKind(IntervalRangeOfKey(name, prefix), year_month, range_name)) {
			return year_month ? IntervalKind::YEAR_MONTH : IntervalKind::DAY_TIME;
		}
		return IntervalKind::UNKNOWN;
	}
	if (name == "to_years" || name == "to_months" || name == "ym_interval_checked") {
		return IntervalKind::YEAR_MONTH;
	}
	if (name == "to_days" || name == "to_hours" || name == "to_minutes" || name == "to_seconds" ||
	    name == "to_milliseconds" || name == "to_microseconds" || name == "day_time_interval_check") {
		return IntervalKind::DAY_TIME;
	}
	auto kind = IntervalKind::UNKNOWN;
	if (name == "interval_multiply" || name == "try_interval_multiply" || name == "interval_divide" ||
	    name == "try_interval_divide" || name == "interval_divide_integral") {
		return function.GetChildren().empty() ? kind : IntervalKindOf(b, *function.GetChildren()[0], sources, depth + 1);
	}
	if (name == "-" && function.GetChildren().size() == 2) {
		// date - date, timestamp - timestamp: a day-time interval
		auto left = function.GetChildren()[0]->GetReturnType().id(), right = function.GetChildren()[1]->GetReturnType().id();
		auto temporal = [](LogicalTypeId id) {
			return id == LogicalTypeId::DATE || id == LogicalTypeId::TIMESTAMP || id == LogicalTypeId::TIMESTAMP_TZ;
		};
		if (temporal(left) && temporal(right)) {
			return IntervalKind::DAY_TIME;
		}
	}
	if (name == "+" || name == "-" || name == "interval_add" || name == "interval_subtract" ||
	    name == "try_interval_add" || name == "try_interval_subtract") {
		for (auto &child : function.GetChildren()) {
			kind = MergeIntervalKinds(kind, IntervalKindOf(b, *child, sources, depth + 1));
		}
	}
	return kind;
}

//! The written fields (0 YEAR .. 5 SECOND) of an interval expression, for the set-operation error message. Only
//! typed literals, range casts, make_ym_interval / make_dt_interval and their sums are known; false otherwise.
bool IntervalFieldsOfBinding(const ColumnBinding &binding, const IntervalSources &sources, int &lo, int &hi, int depth);

bool IntervalFieldsOf(const Expression &expr, const IntervalSources &sources, int &lo, int &hi, int depth) {
	if (depth > 16 || expr.GetReturnType().id() != LogicalTypeId::INTERVAL) {
		return false;
	}
	if (SparkIntervalRange(expr.GetReturnType(), lo, hi)) {
		return true;
	}
	if (BoundCastExpression::IsCast(expr) &&
	    BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>()).GetReturnType().id() == LogicalTypeId::INTERVAL) {
		return IntervalFieldsOf(BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>()), sources, lo, hi, depth + 1);
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return IntervalFieldsOfBinding(expr.Cast<BoundColumnRefExpression>().Binding(), sources, lo, hi, depth);
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	string name = function.Function().GetName().GetIdentifierName();
	auto kernel = dynamic_cast<const SparkKernelData *>(function.BindInfo().get());
	if (kernel) {
		name = kernel->key;
	}
	static const unordered_map<string, std::pair<int, int>> FIELDS = {
	    {"to_years", {0, 0}},        {"to_months", {1, 1}},       {"to_days", {2, 2}},
	    {"to_hours", {3, 3}},        {"to_minutes", {4, 4}},      {"to_seconds", {5, 5}},
	    {"to_milliseconds", {5, 5}}, {"to_microseconds", {5, 5}}, {"ym_interval_checked", {0, 1}},
	    {"day_time_interval_check", {2, 5}}};
	auto known = FIELDS.find(name);
	if (known != FIELDS.end()) {
		lo = known->second.first;
		hi = known->second.second;
		return true;
	}
	const string prefix = "spark_interval_range_cast@@";
	if (StringUtil::StartsWith(name, prefix)) {
		return IntervalRangeFields(IntervalRangeOfKey(name, prefix), lo, hi);
	}
	if (name == "make_ym_interval" || name == "make_dt_interval") {
		lo = name == "make_ym_interval" ? 0 : 2;
		hi = name == "make_ym_interval" ? 1 : 5;
		return true;
	}
	if (name == "+" || name == "-" || name == "interval_add" || name == "interval_subtract") {
		bool any = false;
		for (auto &child : function.GetChildren()) {
			int child_lo, child_hi;
			if (!IntervalFieldsOf(*child, sources, child_lo, child_hi, depth + 1)) {
				return false;
			}
			lo = any ? MinValue(lo, child_lo) : child_lo;
			hi = any ? MaxValue(hi, child_hi) : child_hi;
			any = true;
		}
		return any;
	}
	return false;
}

bool IntervalFieldsOfBinding(const ColumnBinding &binding, const IntervalSources &sources, int &lo, int &hi,
                             int depth) {
	idx_t table = binding.table_index.index, column = binding.column_index.GetIndexUnsafe();
	auto projection = sources.projections.find(table);
	if (projection != sources.projections.end()) {
		return column < projection->second->expressions.size() &&
		       IntervalFieldsOf(*projection->second->expressions[column], sources, lo, hi, depth + 1);
	}
	auto expression_get = sources.expression_gets.find(table);
	if (expression_get != sources.expression_gets.end()) {
		bool any = false;
		for (auto &row : expression_get->second->expressions) {
			int row_lo, row_hi;
			if (column >= row.size() || !IntervalFieldsOf(*row[column], sources, row_lo, row_hi, depth + 1)) {
				return false;
			}
			lo = any ? MinValue(lo, row_lo) : row_lo;
			hi = any ? MaxValue(hi, row_hi) : row_hi;
			any = true;
		}
		return any;
	}
	auto set_operation = sources.set_operations.find(table);
	if (set_operation != sources.set_operations.end() && !set_operation->second->children.empty()) {
		auto bindings = set_operation->second->children[0]->GetColumnBindings();
		return column < bindings.size() && IntervalFieldsOfBinding(bindings[column], sources, lo, hi, depth + 1);
	}
	auto reference = sources.cte_references.find(table);
	if (reference != sources.cte_references.end()) {
		auto cte = sources.ctes.find(reference->second);
		if (cte == sources.ctes.end()) {
			return false;
		}
		auto bindings = cte->second->GetColumnBindings();
		return column < bindings.size() && IntervalFieldsOfBinding(bindings[column], sources, lo, hi, depth + 1);
	}
	return false;
}

string IntervalFieldsText(int lo, int hi) {
	static const char *FIELD_NAMES[] = {"YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND"};
	return lo == hi ? string("INTERVAL ") + FIELD_NAMES[lo]
	                : string("INTERVAL ") + FIELD_NAMES[lo] + " TO " + FIELD_NAMES[hi];
}

void IntervalRangeCastCheck(Builder &b, const Expression &expr, const IntervalSources &sources) {
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { IntervalRangeCastCheck(b, child, sources); });
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	auto kernel = dynamic_cast<const SparkKernelData *>(function.BindInfo().get());
	const string prefix = "spark_interval_range_cast@@";
	if (!kernel || !StringUtil::StartsWith(kernel->key, prefix) || function.GetChildren().size() != 1 ||
	    function.GetChildren()[0]->GetReturnType().id() != LogicalTypeId::INTERVAL) {
		return;
	}
	bool year_month;
	string range_name;
	if (!IntervalRangeKind(IntervalRangeOfKey(kernel->key, prefix), year_month, range_name)) {
		return;
	}
	auto kind = IntervalKindOf(b, *function.GetChildren()[0], sources);
	if (kind == IntervalKind::CALENDAR) {
		throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data type "
		                      "mismatch: cannot cast \"INTERVAL\" to \"INTERVAL %s\".", range_name);
	}
	if (kind == IntervalKind::UNKNOWN || (kind == IntervalKind::YEAR_MONTH) == year_month) {
		return;
	}
	throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data type "
	                      "mismatch: cannot cast \"INTERVAL %s\" to \"INTERVAL %s\".",
	                      year_month ? "DAY TO SECOND" : "YEAR TO MONTH", range_name);
}

string SetOperationOrdinal(idx_t n) {
	static const char *names[] = {"first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth", "ninth",
	                              "tenth"};
	return n < 10 ? string(names[n]) : to_string(n + 1) + "th";
}

//! UNION / INTERSECT / EXCEPT of a year-month and a day-time interval column: Spark has no common type
void IntervalSetOperationCheck(Builder &b, LogicalOperator &op, const IntervalSources &sources) {
	if (op.type != LogicalOperatorType::LOGICAL_UNION && op.type != LogicalOperatorType::LOGICAL_EXCEPT &&
	    op.type != LogicalOperatorType::LOGICAL_INTERSECT) {
		return;
	}
	for (auto &child : op.children) {
		child->ResolveOperatorTypes();
		// DuckDB's set binder has already projected a cast to its chosen common type.
		// Under ANSI use Spark's checked wall-clock parser for conversions to NTZ.
		if (op.type == LogicalOperatorType::LOGICAL_UNION && child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			for (auto &expr : child->expressions) {
				if (!BoundCastExpression::IsCast(*expr)) {
					continue;
				}
				auto &cast = expr->Cast<BoundFunctionExpression>();
				auto source = BoundCastExpression::SourceType(cast);
				auto target = cast.GetReturnType();
				if (IsNtzType(target) && IsString(source) && !BoundCastExpression::IsTryCast(cast) &&
				    AnsiEnabled(b.context)) {
					auto alias = expr->GetAlias();
					auto input = std::move(BoundCastExpression::ChildMutable(cast));
					expr = MarkNtz(b, AnsiCastValue(b, std::move(input), LogicalType::TIMESTAMP, true), true);
					expr->SetAlias(alias);
				}
			}
		}
	}
	auto first = op.children[0]->GetColumnBindings();
	auto &first_types = op.children[0]->types;

	for (idx_t column = 0; column < first.size() && column < first_types.size(); column++) {
		if (first_types[column].id() != LogicalTypeId::INTERVAL) {
			continue;
		}
		auto expected = IntervalBindingKind(b, first[column], sources, 0);
		if (expected == IntervalKind::UNKNOWN) {
			continue;
		}
		for (idx_t i = 1; i < op.children.size(); i++) {
			auto bindings = op.children[i]->GetColumnBindings();
			if (column >= bindings.size() || column >= op.children[i]->types.size() ||
			    op.children[i]->types[column].id() != LogicalTypeId::INTERVAL) {
				continue;
			}
			auto kind = IntervalBindingKind(b, bindings[column], sources, 0);
			if (kind == IntervalKind::UNKNOWN || kind == expected) {
				continue;
			}
			auto spelling = [&](IntervalKind k, const ColumnBinding &binding) {
				if (k == IntervalKind::CALENDAR) {
					return string("INTERVAL");
				}
				int lo, hi;
				if (IntervalFieldsOfBinding(binding, sources, lo, hi, 0) && (lo < 2) == (k == IntervalKind::YEAR_MONTH)) {
					return IntervalFieldsText(lo, hi);
				}
				return string(k == IntervalKind::YEAR_MONTH ? "INTERVAL YEAR TO MONTH" : "INTERVAL DAY TO SECOND");
			};
			auto name = op.type == LogicalOperatorType::LOGICAL_UNION    ? "UNION"
			            : op.type == LogicalOperatorType::LOGICAL_EXCEPT ? "EXCEPT"
			                                                             : "INTERSECT";
			throw BinderException("[INCOMPATIBLE_COLUMN_TYPE] %s can only be performed on tables with compatible "
			                      "column types. The %s column of the %s table is \"%s\" type which is not "
			                      "compatible with \"%s\" at the same column of the first table.",
			                      name, SetOperationOrdinal(column), SetOperationOrdinal(i), spelling(kind, bindings[column]),
			                      spelling(expected, first[column]));
		}
	}
}

void IntervalRangeCastPlan(Builder &b, LogicalOperator &op, const IntervalSources &sources) {
	for (auto &child : op.children) {
		IntervalRangeCastPlan(b, *child, sources);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { IntervalRangeCastCheck(b, **expr, sources); });
}

[[noreturn]] void RaiseNotOrderable(const string &function, const string &type) {
	throw BinderException("[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve the call due to data type "
	                      "mismatch: The `%s` does not support ordering on type \"%s\".",
	                      function, type);
}

bool ContainsCalendarInterval(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return ContainsCalendarInterval(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return ContainsCalendarInterval(ArrayType::GetChildType(type));
	case LogicalTypeId::STRUCT:
		for (auto &field : StructType::GetChildTypes(type)) {
			if (ContainsCalendarInterval(field.second)) {
				return true;
			}
		}
		return false;
	default:
		return IsCalendarInterval(type);
	}
}

//! whether the bound call is Spark's max / min / sort_array / array_max / array_min (or ordered like them), and which
bool OrderedArgument(const Expression &expr, string &function) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
		auto &name = expr.Cast<BoundAggregateExpression>().Function().GetName().GetIdentifierName();
		if (name == "max" || name == "min") {
			function = name;
			return true;
		}
		return false;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
		auto &window = expr.Cast<BoundWindowExpression>();
		auto name = window.AggregateFunction() ? window.AggregateFunction()->GetName().GetIdentifierName() : string();
		if (name == "max" || name == "min") {
			function = name;
			return true;
		}
		return false;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &name = expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName();
	if (name == "list_sort" || name == "list_reverse_sort") {
		function = "sort_array";
		return true;
	}
	auto &children = expr.Cast<BoundFunctionExpression>().GetChildren();
	if ((name == "list_aggr" || name == "list_aggregate") && children.size() == 2 &&
	    children[1]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		// array_max / array_min are list_aggr(list, 'max' / 'min')
		auto aggregate = StringUtil::Lower(children[1]->Cast<BoundConstantExpression>().GetValue().ToString());
		if (aggregate == "max" || aggregate == "min") {
			function = "array_" + aggregate;
			return true;
		}
	}
	return false;
}

void CheckOrderedArguments(const Expression &expr, bool strict) {
	const Expression *first = nullptr;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		first = first ? first : &child;
		CheckOrderedArguments(child, strict);
	});
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
		// the partition and order expressions are enumerated before the argument
		auto &children = expr.Cast<BoundWindowExpression>().GetChildren();
		first = children.empty() ? nullptr : children[0].get();
	}
	string function;
	if (first && OrderedArgument(expr, function) && InvalidOrderedArgument(function, first->GetReturnType(), strict)) {
		RaiseNotOrderable(function, StringUtil::Upper(SparkTypeName(first->GetReturnType())));
	}
}

const LogicalType &OrderInputType(const Expression &key) {
	// DuckDB binds ORDER BY on an interval to normalized_interval(ref), casting a range
	// ref to plain INTERVAL for that function. Spark validates the projected column, not the key.
	if (key.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &fn = key.Cast<BoundFunctionExpression>();
		if (fn.Function().GetName().GetIdentifierName() == "normalized_interval" && fn.GetChildren().size() == 1) {
			auto &arg = *fn.GetChildren()[0];
			if (BoundCastExpression::IsCast(arg)) {
				auto &source = BoundCastExpression::Child(arg.Cast<BoundFunctionExpression>());
				if (source.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
				    source.GetReturnType().id() == LogicalTypeId::INTERVAL) {
					return source.GetReturnType();
				}
			}
			return arg.GetReturnType();
		}
	}
	return key.GetReturnType();
}

//! The type a grouping key or DISTINCT target was made from: the dialect groups an interval by
//! normalized_interval(CAST(x AS INTERVAL)), which hides a CalendarInterval
LogicalType GroupedInputType(const Expression &expr) {
	const Expression *node = &expr;
	for (int depth = 0; depth < 8; depth++) {
		if (ContainsCalendarInterval(node->GetReturnType())) {
			return node->GetReturnType();
		}
		if (BoundCastExpression::IsCast(*node)) {
			node = &BoundCastExpression::Child(node->Cast<BoundFunctionExpression>());
			continue;
		}
		if (node->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &func = node->Cast<BoundFunctionExpression>();
			if (func.Function().GetName().GetIdentifierName() == "normalized_interval" && func.GetChildren().size() == 1) {
				node = func.GetChildren()[0].get();
				continue;
			}
		}
		break;
	}
	return expr.GetReturnType();
}

void CheckOrderabilityPlan(LogicalOperator &op, bool strict) {
	for (auto &child : op.children) {
		CheckOrderabilityPlan(*child, strict);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || op.type == LogicalOperatorType::LOGICAL_PROJECTION ||
	    op.type == LogicalOperatorType::LOGICAL_WINDOW) {
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { CheckOrderedArguments(**expr, strict); });
	}
	if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		for (auto &order : op.Cast<LogicalOrder>().orders) {
			auto &type = OrderInputType(*order.expression);
			if (ContainsCalendarInterval(type)) {
				RaiseNotOrderable("sortorder", StringUtil::Upper(SparkTypeName(type)));
			}
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		// CheckAnalysis: a CalendarInterval is not orderable, so it cannot be grouped
		for (auto &group : op.Cast<LogicalAggregate>().groups) {
			if (ContainsCalendarInterval(GroupedInputType(*group))) {
				throw BinderException("[GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE] The expression \"%s\" cannot be used "
				                      "as a grouping expression because its data type \"%s\" is not an orderable data "
				                      "type.",
				                      group->ToString(), StringUtil::Upper(SparkTypeName(GroupedInputType(*group))));
			}
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_CREATE_TABLE && op.children.size() == 1) {
		// a data source table cannot store a CalendarInterval (DataSourceUtils.verifySchema)
		op.children[0]->ResolveOperatorTypes();
		for (auto &type : op.children[0]->types) {
			if (ContainsCalendarInterval(type)) {
				throw BinderException("[_LEGACY_ERROR_TEMP_1136] Cannot save interval data type into external storage.");
			}
		}
	}
}

//! DISTINCT over a CalendarInterval: Spark's analyzer lets it through and code generation fails when the query runs
//! (IllegalArgumentException, _LEGACY_ERROR_TEMP_2015's message)
//! The relation has at most one row (Spark's maxRows <= 1: a single-row VALUES, no FROM, a global aggregate)
bool AtMostOneRow(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		return true;
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		return op.Cast<LogicalExpressionGet>().expressions.size() <= 1;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return op.Cast<LogicalAggregate>().groups.empty() && op.Cast<LogicalAggregate>().grouping_sets.size() <= 1;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		return op.children.size() == 1 && AtMostOneRow(*op.children[0]);
	default:
		return false;
	}
}

void CalendarDistinctPlan(LogicalOperator &op) {
	for (auto &child : op.children) {
		CalendarDistinctPlan(*child);
	}
	// Spark's OptimizeOneRowPlan drops the DISTINCT of a relation of at most one row before code generation
	if (op.type == LogicalOperatorType::LOGICAL_DISTINCT && !(op.children.size() == 1 && AtMostOneRow(*op.children[0]))) {
		for (auto &target : op.Cast<LogicalDistinct>().distinct_targets) {
			if (ContainsCalendarInterval(GroupedInputType(*target))) {
				throw InvalidInputException("[_LEGACY_ERROR_TEMP_2015] Cannot generate equality code for incomparable type: "
				                            "interval.");
			}
		}
	}
}

//! decimal sum / avg without GROUP BY, and in a window, keep the exact running total (and raise another error class
//! under ANSI) than a grouped one
void UngroupedDecimalPlan(LogicalOperator &op, bool ansi) {
	for (auto &child : op.children) {
		UngroupedDecimalPlan(*child, ansi);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggregate = op.Cast<LogicalAggregate>();
		if (aggregate.grouping_sets.size() > 1) {
			// Keep the cascade for buffers with all ten extra digits. When p+10 is clamped,
			// combining finer groups can lose a sticky intermediate overflow.
			for (auto &expr : aggregate.expressions) {
				if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
					continue;
				}
				auto &bound = expr->Cast<BoundAggregateExpression>();
				auto &function = bound.FunctionMutable();
				if (bound.StateExportMode() != AggregateStateExportMode::NONE || function.GetArguments().size() != 1) {
					continue;
				}
				auto &arg = function.GetArguments()[0];
				if (arg.id() != LogicalTypeId::DECIMAL || DecimalType::GetWidth(arg) + 10 <= Decimal::MAX_WIDTH_DECIMAL) {
					continue;
				}
				auto &name = function.GetName().GetIdentifierName();
				if (name == "spark_sum" || name == "spark_avg" || name == "spark_try_sum" || name == "spark_try_avg") {
					function.GetCallbacks().get_state_type = nullptr;
				}
			}
		}
		if (aggregate.groups.empty() && aggregate.grouping_sets.empty()) {
			// Spark plans DISTINCT aggregates with the other aggregates pre-aggregated grouped by the distinct
			// columns; with a FILTER on a DISTINCT aggregate or several distinct column sets (Expand), all of them
			// in one group
			vector<const BoundAggregateExpression *> key_sets;
			bool expand = false;
			auto same_set = [](const vector<unique_ptr<Expression>> &a, const vector<unique_ptr<Expression>> &b) {
				auto covers = [](const vector<unique_ptr<Expression>> &x, const vector<unique_ptr<Expression>> &y) {
					for (auto &e : x) {
						bool found = false;
						for (auto &f : y) {
							found = found || e->Equals(*f);
						}
						if (!found) {
							return false;
						}
					}
					return true;
				};
				return covers(a, b) && covers(b, a);
			};
			for (auto &expr : aggregate.expressions) {
				if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE ||
				    !expr->Cast<BoundAggregateExpression>().IsDistinct()) {
					continue;
				}
				auto &distinct = expr->Cast<BoundAggregateExpression>();
				expand = expand || distinct.GetFilter();
				bool known = false;
				for (auto *other : key_sets) {
					known = known || same_set(other->GetChildren(), distinct.GetChildren());
				}
				if (!known) {
					key_sets.push_back(&distinct);
				}
			}
			expand = expand || key_sets.size() > 1;
			for (auto &expr : aggregate.expressions) {
				if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
					continue;
				}
				auto &bound = expr->Cast<BoundAggregateExpression>();
				// a DISTINCT sum / avg is summed in the final, ungrouped aggregate (single-partition Spark; with
				// more partitions its partial sums are grouped too). Next to one distinct column set without FILTER
				// the class of the others depends on the data (a partial sum of one distinct key that overflows is
				// the grouped class, a total that does not fit the ungrouped one): the sum of the distinct column
				// itself (count(DISTINCT x), sum(x)) is taken as grouped, others as ungrouped.
				bool grouped = false;
				if (!bound.IsDistinct() && !key_sets.empty()) {
					grouped = expand || (bound.GetChildren().size() == 1 &&
					                     same_set(bound.GetChildren(), key_sets[0]->GetChildren()));
				}
				if (!grouped) {
					SparkUngroupedDecimalAggregate(bound.FunctionMutable(), ansi);
				}
			}
		}
	}
	std::function<void(Expression &)> visit = [&](Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
			auto &window = expr.Cast<BoundWindowExpression>();
			if (window.AggregateFunction()) {
				SparkUngroupedDecimalAggregate(*window.AggregateFunctionMutable(), ansi);
			}
		}
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { visit(child); });
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { visit(**expr); });
}

//! A cast between two interval types (Spark's ranges are aliases of INTERVAL) keeps the value. DuckDB binds some casts
//! with its built-in cast set only (the column of an IN subquery), which has no cast between the aliases.
void IntervalAliasCast(ExprP &expr) {
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { IntervalAliasCast(child); });
	if (!BoundCastExpression::IsCast(*expr) || expr->GetReturnType().id() != LogicalTypeId::INTERVAL) {
		return;
	}
	auto &function = expr->Cast<BoundFunctionExpression>();
	auto &child = BoundCastExpression::ChildMutable(function);
	if (child->GetReturnType().id() != LogicalTypeId::INTERVAL || child->GetReturnType() == expr->GetReturnType()) {
		return;
	}
	auto target = expr->GetReturnType();
	auto alias = expr->GetAlias();
	expr = BoundCastExpression::Create(std::move(child), target, BoundCastInfo(DefaultCasts::ReinterpretCast));
	expr->SetAlias(alias);
}

void IntervalAliasCastPlan(LogicalOperator &op) {
	for (auto &child : op.children) {
		IntervalAliasCastPlan(*child);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { IntervalAliasCast(*expr); });
}

//! The n of a CHAR(n) column's type (spark_char_n), or -1
int64_t CharLength(const LogicalType &type) {
	if (type.id() != LogicalTypeId::VARCHAR || !type.HasAlias() || !StringUtil::StartsWith(type.GetAlias(), "spark_char_")) {
		return -1;
	}
	return std::stoll(type.GetAlias().substr(11));
}

//! A CHAR column under the cast DuckDB put on it for a comparison (CHAR(n) to the other side's CHAR(m) is a
//! reinterpretation): the column, or nullptr when the operand is something else
Expression *CharColumnOperand(Expression &expr) {
	Expression *operand = &expr;
	if (BoundCastExpression::IsCast(*operand)) {
		operand = BoundCastExpression::ChildMutable(operand->Cast<BoundFunctionExpression>()).get();
	}
	if (operand->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF || CharLength(operand->GetReturnType()) < 0) {
		return nullptr;
	}
	return operand;
}

//! ApplyCharTypePadding (readSideCharPadding): a comparison or IN of CHAR columns only (attributes, not expressions)
//! pads the shorter ones to the longest length with blanks, rpad(c7, 8) = c8. UNION / coalesce / CASE keep the values.
//! (A CHAR column next to a string literal pads the literal through the CHAR cast; next to another string, nothing.)
void CharComparisonPadding(ClientContext &context, ExprP &expr) {
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { CharComparisonPadding(context, child); });
	vector<ExprP *> operands;
	if (BoundComparisonExpression::IsComparison(*expr) && expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &cmp = expr->Cast<BoundFunctionExpression>();
		operands.push_back(&BoundComparisonExpression::LeftMutable(cmp));
		operands.push_back(&BoundComparisonExpression::RightMutable(cmp));
	} else if ((expr->GetExpressionType() == ExpressionType::COMPARE_IN ||
	            expr->GetExpressionType() == ExpressionType::COMPARE_NOT_IN) &&
	           expr->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
		for (auto &child : expr->Cast<BoundOperatorExpression>().GetChildrenMutable()) {
			operands.push_back(&child);
		}
	}
	if (operands.size() < 2) {
		return;
	}
	// a string that is not a literal is compared as it is (or padded below): DuckDB's cast of it to the other side's
	// CHAR type (which pads or trims) becomes a reinterpretation
	for (auto operand : operands) {
		auto &e = **operand;
		if (!BoundCastExpression::IsCast(e) || CharLength(e.GetReturnType()) < 0) {
			continue;
		}
		auto &child = BoundCastExpression::ChildMutable(e.Cast<BoundFunctionExpression>());
		if (child->GetReturnType().id() != LogicalTypeId::VARCHAR || child->IsFoldable()) {
			continue;
		}
		auto type = e.GetReturnType();
		*operand = BoundCastExpression::Create(std::move(child), type, BoundCastInfo(DefaultCasts::ReinterpretCast));
	}
	int64_t longest = -1;
	bool differ = false;
	for (auto operand : operands) {
		auto column = CharColumnOperand(**operand);
		if (!column) {
			return;
		}
		auto n = CharLength(column->GetReturnType());
		differ = differ || (longest >= 0 && n != longest);
		longest = MaxValue(longest, n);
	}
	if (!differ) {
		return;
	}
	for (auto operand : operands) {
		auto type = (*operand)->GetReturnType();
		auto column = CharColumnOperand(**operand)->Copy();
		if (CharLength(column->GetReturnType()) < longest) {
			// the CHAR(m) cast of the string pads it to m
			auto text = BoundCastExpression::Create(std::move(column), LogicalType::VARCHAR,
			                                        BoundCastInfo(DefaultCasts::ReinterpretCast));
			column = BoundCastExpression::AddCastToType(context, std::move(text), SparkCharType(idx_t(longest)));
		}
		*operand = BoundCastExpression::Create(std::move(column), type, BoundCastInfo(DefaultCasts::ReinterpretCast));
	}
}

//! spark.sql.legacy.charVarcharAsString=true: a value cast to a CHAR(n) / VARCHAR(n) column type (an INSERT's store
//! assignment, a literal compared with a CHAR column) is taken as it is: no padding, no length check
//! (TableOutputResolver, ApplyCharTypePadding read the setting when the statement is analyzed)
void CharVarcharAsString(ExprP &expr) {
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { CharVarcharAsString(child); });
	if (!BoundCastExpression::IsCast(*expr)) {
		return;
	}
	auto &type = expr->GetReturnType();
	if (type.id() != LogicalTypeId::VARCHAR || !type.HasAlias() ||
	    !(StringUtil::StartsWith(type.GetAlias(), "spark_char_") ||
	      StringUtil::StartsWith(type.GetAlias(), "spark_varchar_"))) {
		return;
	}
	auto &child = BoundCastExpression::ChildMutable(expr->Cast<BoundFunctionExpression>());
	if (child->GetReturnType().id() != LogicalTypeId::VARCHAR) {
		return;
	}
	auto result_type = type;
	expr = BoundCastExpression::Create(std::move(child), result_type, BoundCastInfo(DefaultCasts::ReinterpretCast));
}

void CharVarcharAsStringPlan(LogicalOperator &op) {
	for (auto &child : op.children) {
		CharVarcharAsStringPlan(*child);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { CharVarcharAsString(*expr); });
}

void CharComparisonPlan(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		CharComparisonPlan(context, *child);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { CharComparisonPadding(context, *expr); });
}

bool NtzToTimestampCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters);

//! A cast of a TIMESTAMP_NTZ (the spark_timestamp_ntz alias) to a plain TIMESTAMP that DuckDB bound with its built-in
//! cast set only (the column of an IN / ANY subquery: plan_subquery.cpp, AddDefaultCastToType), which has no cast from
//! the alias ("Unimplemented type for cast" when it runs). Rebound with the registered cast, which is Spark's
//! TIMESTAMP_NTZ -> TIMESTAMP cast (a DST gap time moves forward, InConversion's findWiderTypeForTwo).
void NtzAliasCast(ClientContext &context, ExprP &expr, bool spark) {
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { NtzAliasCast(context, child, spark); });
	if (!BoundCastExpression::IsCast(*expr) || expr->GetReturnType().id() != LogicalTypeId::TIMESTAMP) {
		return;
	}
	auto &function = expr->Cast<BoundFunctionExpression>();
	auto &child = BoundCastExpression::ChildMutable(function);
	if (spark && IsNtzType(expr->GetReturnType()) && child->GetReturnType().id() == LogicalTypeId::VARCHAR &&
	    !BoundCastExpression::IsTryCast(function)) {
		// a string compared with a TIMESTAMP_NTZ under ANSI (the common type is TIMESTAMP_NTZ): Spark's string to
		// TIMESTAMP_NTZ cast (CAST_INVALID_INPUT for a malformed string), not DuckDB's built-in one
		Builder b(context);
		vector<ExprP> args;
		args.push_back(std::move(child));
		args.push_back(b.NullOf(LogicalType::TIMESTAMP));
		args.push_back(b.Constant(Value::BOOLEAN(true)));
		auto alias = expr->GetAlias();
		expr = b.Spark("cast_value", std::move(args));
		expr->SetAlias(alias);
		return;
	}
	if (expr->GetReturnType().HasAlias()) {
		return;
	}
	// the extension's own casts of the alias: RawNtzWall (the wall clock as it is) and the registered cast
	auto &bound = BoundCastExpression::GetBoundCast(function);
	if (!IsNtzType(child->GetReturnType()) || bound.Equals(BoundCastInfo(DefaultCasts::ReinterpretCast)) ||
	    bound.Equals(BoundCastInfo(NtzToTimestampCast))) {
		return;
	}
	auto target = expr->GetReturnType();
	auto alias = expr->GetAlias();
	bool try_cast = BoundCastExpression::IsTryCast(function);
	expr = BoundCastExpression::AddCastToType(context, std::move(child), target, try_cast);
	expr->SetAlias(alias);
}

void NtzAliasCastPlan(ClientContext &context, LogicalOperator &op, bool spark) {
	for (auto &child : op.children) {
		NtzAliasCastPlan(context, *child, spark);
	}
	if (spark && (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	              op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN)) {
		// the string conversion only in the conditions of a join (an IN / ANY subquery): an INSERT's casts are its
		// store assignment's (StoreAssignPlan)
		for (auto &condition : op.Cast<LogicalComparisonJoin>().conditions) {
			if (condition.IsComparison()) {
				NtzAliasCast(context, condition.LeftReference(), true);
				NtzAliasCast(context, condition.RightReference(), true);
			}
		}
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { NtzAliasCast(context, *expr, false); });
}

LogicalType StoredIntervalType(const LogicalType &type) {
	return TypeVisitor::VisitReplace(type, [](const LogicalType &t) {
		int start, end;
		return IsCalendarInterval(t) || SparkIntervalRange(t, start, end) ? LogicalType::INTERVAL : t;
	});
}

//! A table stores DuckDB's INTERVAL for Spark's interval ranges (like CREATE TABLE t (x INTERVAL DAY)): the alias types
//! only exist while the extension is loaded, and DuckDB's own functions (+, comparisons, casts) do not take them, so a
//! CTAS column of a range type would make the database file barely usable without the extension.
void StoredIntervalPlan(Binder &binder, LogicalOperator &op) {
	for (auto &child : op.children) {
		StoredIntervalPlan(binder, *child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_CREATE_TABLE) {
		return;
	}
	auto &columns = op.Cast<LogicalCreateTable>().info->Base().columns;
	if (op.children.empty()) {
		// CREATE TABLE t (a ARRAY<INTERVAL DAY>): the declared nested range types are stored as INTERVAL too
		for (idx_t i = 0; i < columns.PhysicalColumnCount(); i++) {
			auto &column = columns.GetColumnMutable(PhysicalIndex(i));
			column.SetType(StoredIntervalType(column.Type()));
		}
		return;
	}
	if (op.children.size() != 1) {
		return;
	}
	bool changed = false;
	for (idx_t i = 0; i < columns.PhysicalColumnCount(); i++) {
		auto &column = columns.GetColumnMutable(PhysicalIndex(i));
		auto stored = StoredIntervalType(column.Type());
		if (stored != column.Type()) {
			column.SetType(stored);
			changed = true;
		}
	}
	if (!changed) {
		return;
	}
	auto &child = op.children[0];
	child->ResolveOperatorTypes();
	auto bindings = child->GetColumnBindings();
	vector<ExprP> expressions;
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto &type = child->types[i];
		ExprP ref = make_uniq<BoundColumnRefExpression>(type, bindings[i]);
		auto stored = StoredIntervalType(type);
		if (stored != type) {
			ref = BoundCastExpression::Create(std::move(ref), stored, BoundCastInfo(DefaultCasts::ReinterpretCast));
		}
		expressions.push_back(std::move(ref));
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
	projection->children.push_back(std::move(child));
	child = std::move(projection);
}

//! An uncorrelated scalar subquery is planned as CASE WHEN count(*) > 1 THEN error('<DuckDB text>') ...: the error
//! gets Spark's class and text (a correlated one that is not aggregated is an analysis error in Spark)
void ScalarSubqueryErrorPlan(LogicalOperator &op) {
	for (auto &child : op.children) {
		ScalarSubqueryErrorPlan(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return;
	}
	for (auto &expr : op.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_CASE) {
			continue;
		}
		for (auto &check : expr->Cast<BoundCaseExpression>().CaseChecksMutable()) {
			if (check.then_expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
				continue;
			}
			auto &function = check.then_expr->Cast<BoundFunctionExpression>();
			auto &children = function.GetChildrenMutable();
			if (function.Function().GetName().GetIdentifierName() != "error" || children.size() != 1 ||
			    children[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				continue;
			}
			auto &constant = children[0]->Cast<BoundConstantExpression>();
			auto &value = constant.GetValue();
			if (value.type().id() == LogicalTypeId::VARCHAR && !value.IsNull() &&
			    StringUtil::StartsWith(StringValue::Get(value), "More than one row returned by a subquery")) {
				constant.SetValue(Value(
				    "[SCALAR_SUBQUERY_TOO_MANY_ROWS] More than one row returned by a subquery used as an expression."));
			}
		}
	}
}

//! With DuckDB's scalar_subquery_error_on_multiple_rows=false an uncorrelated scalar subquery is planned without the
//! row-count check: an ungrouped aggregate of first() alone without a GROUPING index (a SELECT's own aggregate always
//! has one). The Spark dialects add the check back: count(*) next to first(), and every reference to its value
//! becomes CASE WHEN count > 1 THEN error(SCALAR_SUBQUERY_TOO_MANY_ROWS) ELSE value END.
void ScalarSubqueryCountPlan(Builder &b, LogicalOperator &root) {
	if (Settings::Get<ScalarSubqueryErrorOnMultipleRowsSetting>(b.context)) {
		return;
	}
	vector<LogicalAggregate *> candidates;
	std::function<void(LogicalOperator &)> find = [&](LogicalOperator &op) {
		for (auto &child : op.children) {
			find(*child);
		}
		if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return;
		}
		auto &aggregate = op.Cast<LogicalAggregate>();
		// a SELECT's aggregate has a GROUPING index, the one the subquery planner adds does not
		if (!aggregate.groups.empty() || !aggregate.grouping_sets.empty() || aggregate.groupings_index.IsValid() ||
		    aggregate.expressions.size() != 1 ||
		    aggregate.expressions[0]->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return;
		}
		auto &first = aggregate.expressions[0]->Cast<BoundAggregateExpression>();
		if (first.Function().GetName().GetIdentifierName() == "first" && !first.IsDistinct() && !first.GetFilter()) {
			candidates.push_back(&aggregate);
		}
	};
	find(root);
	if (candidates.empty()) {
		return;
	}
	vector<LogicalAggregate *> checked;
	std::function<void(ExprP &)> rewrite = [&](ExprP &expr) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto &ref = expr->Cast<BoundColumnRefExpression>();
			if (ref.Binding().column_index.GetIndex() != 0) {
				return;
			}
			for (auto *aggregate : candidates) {
				if (ref.Binding().table_index != aggregate->aggregate_index) {
					continue;
				}
				if (std::find(checked.begin(), checked.end(), aggregate) == checked.end()) {
					checked.push_back(aggregate);
				}
				auto type = expr->GetReturnType();
				auto count = make_uniq<BoundColumnRefExpression>(
				    LogicalType::BIGINT, ColumnBinding(aggregate->aggregate_index, ProjectionIndex(1)));
				auto check = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(count),
				                                               b.Constant(Value::BIGINT(1)));
				auto error = b.Call("error", b.Constant(Value("[SCALAR_SUBQUERY_TOO_MANY_ROWS] More than one row "
				                                              "returned by a subquery used as an expression.")));
				error->SetReturnType(type);
				expr = make_uniq<BoundCaseExpression>(std::move(check), std::move(error), std::move(expr));
				return;
			}
			return;
		}
		ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { rewrite(child); });
	};
	std::function<void(LogicalOperator &)> visit = [&](LogicalOperator &op) {
		for (auto &child : op.children) {
			visit(*child);
		}
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { rewrite(*expr); });
	};
	visit(root);
	for (auto *aggregate : checked) {
		auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
		    b.context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier("count_star")),
		    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
		auto core = entry->functions.GetFunctionByArguments(b.context, {});
		FunctionBinder binder(b.context);
		aggregate->expressions.push_back(
		    binder.BindAggregateFunction(*core, vector<ExprP>(), nullptr, AggregateType::NON_DISTINCT));
	}
}

//! GROUPING SETS / ROLLUP / CUBE with the empty grouping set: Spark plans them as an Expand under a grouped Aggregate,
//! which outputs no row for an empty input (`GROUP BY GROUPING SETS ((a), ())` over no rows is empty; an aggregate
//! without GROUP BY still has its one row). DuckDB returns the empty set's row, which counts no input row; every other
//! group counts at least one, so a hidden count_star() > 0 above the aggregate removes exactly that row.
static void EmptyGroupingSetPlan(ClientContext &context, unique_ptr<LogicalOperator> &op) {
	for (auto &child : op->children) {
		EmptyGroupingSetPlan(context, child);
	}
	if (op->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	auto &aggregate = op->Cast<LogicalAggregate>();
	bool empty_set = false;
	for (auto &set : aggregate.grouping_sets) {
		empty_set = empty_set || set.empty();
	}
	if (!empty_set) {
		return;
	}
	auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier("count_star")),
	    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
	auto core = entry->functions.GetFunctionByArguments(context, {});
	FunctionBinder binder(context);
	auto column = aggregate.expressions.size();
	aggregate.expressions.push_back(binder.BindAggregateFunction(*core, vector<ExprP>(), nullptr, AggregateType::NON_DISTINCT));
	auto count = make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT,
	                                                 ColumnBinding(aggregate.aggregate_index, ProjectionIndex(column)));
	auto condition = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(count),
	                                                   make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	auto filter = make_uniq<LogicalFilter>(std::move(condition));
	filter->AddChild(std::move(op));
	op = unique_ptr<LogicalOperator>(std::move(filter));
}

//===----------------------------------------------------------------------===//
// Spark's correlation rules for subqueries (CheckAnalysis.checkCorrelationsInSubquery and the LATERAL checks), on the
// dependent joins of the bound plan before decorrelation: a correlated IN / EXISTS (MARK join), scalar (SINGLE join)
// or LATERAL (INNER / LEFT join) subquery is the right child, its outer references are column references of depth > 0
// to tables the subquery does not produce
//===----------------------------------------------------------------------===//
struct CorrelationScope {
	//! the tables (and marks) produced inside the subquery
	unordered_set<TableIndex> produced;
	//! the tables the outer side of the dependent join produces (what one level of outer reference can reach)
	unordered_set<TableIndex> outer;
	//! scalar and LATERAL subqueries use DecorrelateInnerQuery (spark.sql.optimizer.decorrelateInnerQuery.enabled)
	bool framework = false;
	bool lateral = false;
};

void CollectProducedTables(LogicalOperator &op, unordered_set<TableIndex> &tables) {
	for (auto &index : op.GetTableIndex()) {
		tables.insert(index);
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.type == LogicalOperatorType::LOGICAL_ANY_JOIN ||
	    op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN || op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
		auto &join = op.Cast<LogicalJoin>();
		if (join.join_type == JoinType::MARK) {
			tables.insert(join.mark_index);
		}
	}
	for (auto &child : op.children) {
		CollectProducedTables(*child, tables);
	}
}

bool IsOuterReference(const BoundColumnRefExpression &ref, const CorrelationScope &scope) {
	return ref.Depth() > 0 && !scope.produced.count(ref.Binding().table_index);
}

bool ExpressionHasOuter(const Expression &expr, const CorrelationScope &scope) {
	bool found = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    expr, [&](const BoundColumnRefExpression &ref) { found = found || IsOuterReference(ref, scope); });
	return found;
}

//! The operator's own expressions refer to the outer query (a dependent join's right side is another subquery)
bool OperatorHasOuter(LogicalOperator &op, const CorrelationScope &scope) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		found = found || ExpressionHasOuter(**expr, scope);
	});
	return found;
}

[[noreturn]] void ThrowCorrelatedReference() {
	throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_REFERENCE] Unsupported subquery "
	                      "expression: Expressions referencing the outer query are not supported outside of "
	                      "WHERE/HAVING clauses.");
}

const Expression &WithoutCasts(const Expression &expr);

//! A column of the subquery itself (not an outer reference)
bool ExpressionHasInner(const Expression &expr, const CorrelationScope &scope) {
	bool found = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    expr, [&](const BoundColumnRefExpression &ref) { found = found || !IsOuterReference(ref, scope); });
	return found;
}

//! A bare column of the subquery, or a widening (non-string) cast of one
bool IsInnerColumn(const Expression &expr, const CorrelationScope &scope) {
	auto &column = WithoutCasts(expr);
	if (&column != &expr && expr.GetReturnType().id() == LogicalTypeId::VARCHAR) {
		return false;
	}
	return column.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	       !IsOuterReference(column.Cast<BoundColumnRefExpression>(), scope);
}

//! Below an Aggregate of an IN / EXISTS subquery (CheckAnalysis' failOnNonEqualCorrelatedPredicate with
//! DecorrelateInnerQuery.canPullUpOverAgg): each correlated conjunct reads no column of the subquery, or is `=` /
//! `<=>` between a bare column of the subquery (or a widening cast of one) and an expression without one
void CheckCorrelatedPredicateBelowAggregate(const Expression &condition, const CorrelationScope &scope) {
	if (condition.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : condition.Cast<BoundConjunctionExpression>().GetChildren()) {
			CheckCorrelatedPredicateBelowAggregate(*child, scope);
		}
		return;
	}
	if (!ExpressionHasOuter(condition, scope) || !ExpressionHasInner(condition, scope)) {
		return;
	}
	// (Spark's a <> b is Not(EqualTo(a, b)): NOT (a <> b) is the equality)
	auto *equality = &condition;
	if (condition.GetExpressionType() == ExpressionType::OPERATOR_NOT &&
	    condition.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
	    condition.Cast<BoundOperatorExpression>().GetChildren().size() == 1 &&
	    condition.Cast<BoundOperatorExpression>().GetChildren()[0]->GetExpressionType() ==
	        ExpressionType::COMPARE_NOTEQUAL) {
		equality = condition.Cast<BoundOperatorExpression>().GetChildren()[0].get();
	}
	if (equality != &condition || condition.GetExpressionType() == ExpressionType::COMPARE_EQUAL ||
	    condition.GetExpressionType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		auto &comparison = equality->Cast<BoundFunctionExpression>();
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		if ((IsInnerColumn(left, scope) && !ExpressionHasInner(right, scope)) ||
		    (IsInnerColumn(right, scope) && !ExpressionHasInner(left, scope))) {
			return;
		}
	}
	throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE] "
	                      "Unsupported subquery expression: Correlated column is not allowed in predicate: %s",
	                      condition.ToString());
}

//! Spark's checkPlan (pre-order: the first operator in error from the top is reported)
void CheckCorrelationPath(LogicalOperator &op, const CorrelationScope &scope, bool aggregated, bool can_contain_outer) {
	bool has_outer = OperatorHasOuter(op, scope);
	if (!can_contain_outer && has_outer) {
		throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED] "
		                      "Unsupported subquery expression: Accessing outer query column is not allowed in this "
		                      "location.");
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
	case LogicalOperatorType::LOGICAL_DELIM_GET:
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return;
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		// spark.sql.optimizer.decorrelateSetOps.enabled (true): only under DecorrelateInnerQuery
		for (auto &child : op.children) {
			CheckCorrelationPath(*child, scope, aggregated, can_contain_outer && scope.framework);
		}
		return;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		if (has_outer && !scope.framework) {
			ThrowCorrelatedReference();
		}
		break;
	case LogicalOperatorType::LOGICAL_FILTER:
		// below an Aggregate of an IN / EXISTS subquery (not under DecorrelateInnerQuery), a correlated predicate
		// must be an equality (CheckAnalysis' failOnNonEqualCorrelatedPredicate)
		if (has_outer && aggregated && !scope.framework) {
			for (auto &condition : op.expressions) {
				CheckCorrelatedPredicateBelowAggregate(*condition, scope);
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		// (a WITH inside the subquery: Spark substitutes its definitions where they are referenced)
		break;
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		if (has_outer) {
			ThrowCorrelatedReference();
		}
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		if (has_outer) {
			ThrowCorrelatedReference();
		}
		aggregated = true;
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT:
		aggregated = scope.lateral;
		break;
	case LogicalOperatorType::LOGICAL_UNNEST:
		// Spark's Generate (explode in a select list, a LATERAL generator): the correlation passes below it, and its
		// generator may read the outer row (Generate of the subquery's one row)
		break;
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		// a subquery (or LATERAL join) inside this one: its right side is checked as a subquery of its own
		if (!op.children.empty()) {
			CheckCorrelationPath(*op.children[0], scope, aggregated, can_contain_outer);
		}
		return;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto join_type = op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ? JoinType::INNER
		                                                                        : op.Cast<LogicalJoin>().join_type;
		if (join_type == JoinType::MARK || join_type == JoinType::SINGLE) {
			// an uncorrelated IN / EXISTS / scalar subquery inside this one, planned as a join: its left side and
			// condition belong to the operator that holds the subquery expression (a Filter or Project above), the
			// right side is a subquery of its own without outer references
			if (op.children.size() == 2) {
				CheckCorrelationPath(*op.children[0], scope, aggregated, can_contain_outer);
				CheckCorrelationPath(*op.children[1], scope, aggregated, false);
			}
			return;
		}
		if (has_outer) {
			ThrowCorrelatedReference();
		}
		bool left = can_contain_outer, right = can_contain_outer;
		switch (join_type) {
		case JoinType::INNER:
			break;
		case JoinType::LEFT:
		case JoinType::SEMI:
		case JoinType::ANTI:
		case JoinType::MARK:
			right = false;
			break;
		case JoinType::RIGHT:
			left = false;
			break;
		default:
			left = right = false;
			break;
		}
		if (op.children.size() == 2) {
			CheckCorrelationPath(*op.children[0], scope, aggregated, left);
			CheckCorrelationPath(*op.children[1], scope, aggregated, right);
		}
		return;
	}
	default:
		// Spark's "category 4" (Window, Limit, Offset, Expand, ...): no outer reference below
		for (auto &child : op.children) {
			CheckCorrelationPath(*child, scope, aggregated, false);
		}
		return;
	}
	for (auto &child : op.children) {
		CheckCorrelationPath(*child, scope, aggregated, can_contain_outer);
	}
}

//! An aggregate with both outer and local references (Spark's analyzer, SubExprUtils.getOuterReferences)
void CheckMixedAggregates(LogicalOperator &op, const CorrelationScope &scope) {
	if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
		if (!op.children.empty()) {
			CheckMixedAggregates(*op.children[0], scope);
		}
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		for (auto &expr : op.Cast<LogicalAggregate>().expressions) {
			bool outer = false, local = false;
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*expr, [&](const BoundColumnRefExpression &ref) {
				if (IsOuterReference(ref, scope)) {
					outer = true;
				} else {
					local = true;
				}
			});
			if (outer && local) {
				throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_"
				                      "REFERENCES] Unsupported subquery expression: Found an aggregate function in a "
				                      "correlated predicate that has both outer and local references, which is not "
				                      "supported.");
			}
		}
	}
	for (auto &child : op.children) {
		CheckMixedAggregates(*child, scope);
	}
}

//! The subquery reads a relation (Spark then suggests its columns for an unresolved name)
bool SubqueryHasInput(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return true;
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		return !op.children.empty() && SubqueryHasInput(*op.children[0]);
	default:
		break;
	}
	for (auto &child : op.children) {
		if (SubqueryHasInput(*child)) {
			return true;
		}
	}
	return false;
}

//! Spark 3.5 resolves an outer reference one query level out only: a column of a query further out is unresolved
void CheckOuterReach(LogicalOperator &op, const CorrelationScope &scope, bool has_input) {
	if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
		if (!op.children.empty()) {
			CheckOuterReach(*op.children[0], scope, has_input);
		}
		return;
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(**expr, [&](const BoundColumnRefExpression &ref) {
			if (IsOuterReference(ref, scope) && !scope.outer.count(ref.Binding().table_index)) {
				throw BinderException("[UNRESOLVED_COLUMN.%s] A column or function parameter with name %s cannot be "
				                      "resolved.",
				                      has_input ? "WITH_SUGGESTION" : "WITHOUT_SUGGESTION", SQLIdentifier(ref.GetName()));
			}
		});
	});
	for (auto &child : op.children) {
		CheckOuterReach(*child, scope, has_input);
	}
}

//! The operator produces at most one row, for NON_DETERMINISTIC_LATERAL_SUBQUERIES (Spark's maxRows <= 1)
bool AtMostOneRow(LogicalOperator &op);

//! Expression::IsVolatile, except DuckDB's error() (VOLATILE so that it is not folded; raise_error and assert_true
//! are deterministic in Spark), as plan_subquery.cpp's IsVolatileIgnoringError
bool SparkIsNondeterministic(const Expression &expr) {
	bool own = false;
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &func = expr.Cast<BoundFunctionExpression>();
		own = func.Function().GetStability() == FunctionStability::VOLATILE &&
		      func.Function().GetName().GetIdentifierName() != "error";
	} else if (expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
		own = expr.Cast<BoundAggregateExpression>().Function().GetStability() == FunctionStability::VOLATILE;
	} else if (expr.IsVolatile()) {
		// another expression class that is volatile itself: volatile unless only its children make it so
		bool child_volatile = false;
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
			child_volatile = child_volatile || child.IsVolatile();
		});
		own = !child_volatile;
	}
	bool found = own;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		found = found || SparkIsNondeterministic(child);
	});
	return found;
}

bool PlanIsNondeterministic(LogicalOperator &op) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
		found = found || SparkIsNondeterministic(**expr);
	});
	for (auto &child : op.children) {
		found = found || PlanIsNondeterministic(*child);
	}
	return found;
}

enum class CorrelationPass { REACH, MIXED, PATH };

void CheckSubqueryCorrelations(LogicalOperator &op, CorrelationPass pass) {
	for (auto &child : op.children) {
		CheckSubqueryCorrelations(*child, pass);
	}
	if (op.type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN || op.children.size() != 2) {
		return;
	}
	auto &join = op.Cast<LogicalDependentJoin>();
	CorrelationScope scope;
	scope.lateral = join.join_type == JoinType::INNER || join.join_type == JoinType::LEFT;
	scope.framework = scope.lateral || join.join_type == JoinType::SINGLE;
	if (!scope.lateral && join.join_type != JoinType::SINGLE && join.join_type != JoinType::MARK) {
		return;
	}
	CollectProducedTables(*op.children[1], scope.produced);
	switch (pass) {
	case CorrelationPass::REACH:
		CollectProducedTables(*op.children[0], scope.outer);
		CheckOuterReach(*op.children[1], scope, SubqueryHasInput(*op.children[1]));
		break;
	case CorrelationPass::MIXED:
		CheckMixedAggregates(*op.children[1], scope);
		break;
	case CorrelationPass::PATH:
		if (scope.lateral && !AtMostOneRow(*op.children[0])) {
			if (PlanIsNondeterministic(*op.children[1])) {
				throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.NON_DETERMINISTIC_LATERAL_SUBQUERIES] "
				                      "Unsupported subquery expression: Non-deterministic lateral subqueries are not "
				                      "supported when joining with outer relations that produce more than one row.");
			}
		}
		if (scope.lateral && join.condition && SparkIsNondeterministic(*join.condition)) {
			throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.LATERAL_JOIN_CONDITION_NON_DETERMINISTIC] "
			                      "Unsupported subquery expression: Lateral join condition cannot be non-deterministic.");
		}
		CheckCorrelationPath(*op.children[1], scope, false, true);
		break;
	}
}

//! Spark's order: names first (an outer reference out of reach), the analyzer's mixed aggregates, then CheckAnalysis
void CheckSubqueryCorrelationsPlan(LogicalOperator &plan) {
	CheckSubqueryCorrelations(plan, CorrelationPass::REACH);
	CheckSubqueryCorrelations(plan, CorrelationPass::MIXED);
	CheckSubqueryCorrelations(plan, CorrelationPass::PATH);
}

//! Check simple correlated SELECTs before decorrelation removes their dependent join.
//! Do not infer a maximum cardinality from an estimated row count.
void CheckScalarSubquery(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
	    op.Cast<LogicalDependentJoin>().join_type != JoinType::SINGLE || op.children.size() != 2) {
		return;
	}
	auto *rhs = op.children[1].get();
	while (rhs->children.size() == 1 && (rhs->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	                                     rhs->type == LogicalOperatorType::LOGICAL_FILTER ||
	                                     rhs->type == LogicalOperatorType::LOGICAL_ORDER_BY)) {
		rhs = rhs->children[0].get();
	}
	if ((rhs->type == LogicalOperatorType::LOGICAL_EXPRESSION_GET && rhs->Cast<LogicalExpressionGet>().expressions.size() > 1) ||
	    (rhs->type == LogicalOperatorType::LOGICAL_CHUNK_GET && rhs->Cast<LogicalColumnDataGet>().collection->Count() > 1) ||
	    (rhs->type == LogicalOperatorType::LOGICAL_GET && rhs->Cast<LogicalGet>().GetTable())) {
		throw BinderException("[UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY] "
		                      "Unsupported subquery expression: Correlated scalar subqueries must be aggregated to return at most one row.");
	}
}

//===----------------------------------------------------------------------===//
// spark_strict: set operations of types without a Spark common type (WidenSetOperationTypes + CheckAnalysis)
//===----------------------------------------------------------------------===//
enum class SetOpWiden { OK, NONE, UNKNOWN };

enum class SetOpKind { NONE, NUMBER, BOOLEAN, DATETIME, BINARY, STRING, INTERVAL, LIST, MAP, STRUCT, OTHER };

SetOpKind SetOpKindOf(const LogicalType &type) {
	auto t = Normalize(type);
	if (IsNull(t)) {
		return SetOpKind::NONE;
	}
	if (IsIntegral(t) || IsFloating(t) || IsDecimal(t)) {
		return SetOpKind::NUMBER;
	}
	switch (t.id()) {
	case LogicalTypeId::BOOLEAN:
		return SetOpKind::BOOLEAN;
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return SetOpKind::DATETIME;
	case LogicalTypeId::BLOB:
		return SetOpKind::BINARY;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::STRING_LITERAL:
		return SetOpKind::STRING;
	case LogicalTypeId::INTERVAL:
		return SetOpKind::INTERVAL;
	case LogicalTypeId::LIST:
		return SetOpKind::LIST;
	case LogicalTypeId::MAP:
		return SetOpKind::MAP;
	case LogicalTypeId::STRUCT:
		return SetOpKind::STRUCT;
	default:
		return SetOpKind::OTHER;
	}
}

//! Spark's DataType.equalsStructurally (field names ignored); `false` for types outside the model
bool SetOpStructurallyEqual(const LogicalType &a_p, const LogicalType &b_p) {
	auto a = Normalize(a_p), b = Normalize(b_p);
	if (a.id() == LogicalTypeId::STRING_LITERAL) {
		a = LogicalType::VARCHAR;
	}
	if (b.id() == LogicalTypeId::STRING_LITERAL) {
		b = LogicalType::VARCHAR;
	}
	if (a.id() != b.id()) {
		return false;
	}
	switch (a.id()) {
	case LogicalTypeId::LIST:
		return SetOpStructurallyEqual(ListType::GetChildType(a), ListType::GetChildType(b));
	case LogicalTypeId::MAP:
		return SetOpStructurallyEqual(MapType::KeyType(a), MapType::KeyType(b)) &&
		       SetOpStructurallyEqual(MapType::ValueType(a), MapType::ValueType(b));
	case LogicalTypeId::STRUCT:
		if (StructType::GetChildCount(a) != StructType::GetChildCount(b)) {
			return false;
		}
		for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
			if (!SetOpStructurallyEqual(StructType::GetChildType(a, i), StructType::GetChildType(b, i))) {
				return false;
			}
		}
		return true;
	default:
		return a == b;
	}
}

//! Whether Spark's findWiderTypeForTwo (TypeCoercion, or AnsiTypeCoercion under ANSI) finds a type for two column
//! types; `result` is a stand-in of the right kind (only kinds matter for the later steps). UNKNOWN for types the
//! model does not cover (intervals, DuckDB-only types): the caller then leaves the set operation alone.
SetOpWiden SetOpWiderType(const LogicalType &a, const LogicalType &b, bool ansi, LogicalType &result,
                          bool string_promotion = true) {
	auto ka = SetOpKindOf(a), kb = SetOpKindOf(b);
	int a_start, a_end, b_start, b_end;
	bool a_range = SparkIntervalRange(a, a_start, a_end), b_range = SparkIntervalRange(b, b_start, b_end);
	if ((a_range && (b_range || kb != SetOpKind::INTERVAL)) || (b_range && ka != SetOpKind::INTERVAL)) {
		// an ANSI interval: the same family widens to the wider range, a string promotes outside ANSI
		// (stringPromotion), and nothing else has a common type with it
		if (a_range && b_range) {
			if ((a_start < 2) != (b_start < 2)) {
				return SetOpWiden::NONE;
			}
			result = SparkIntervalType(MinValue(a_start, b_start), MaxValue(a_end, b_end));
			return SetOpWiden::OK;
		}
		auto other = a_range ? kb : ka;
		if (other == SetOpKind::NONE) {
			result = a_range ? a : b;
			return SetOpWiden::OK;
		}
		if (other == SetOpKind::OTHER) {
			return SetOpWiden::UNKNOWN;
		}
		if (other == SetOpKind::STRING && string_promotion && !ansi) {
			result = LogicalType::VARCHAR;
			return SetOpWiden::OK;
		}
		return SetOpWiden::NONE;
	}
	if (ka == SetOpKind::OTHER || kb == SetOpKind::OTHER || ka == SetOpKind::INTERVAL || kb == SetOpKind::INTERVAL) {
		return SetOpWiden::UNKNOWN;
	}
	if (ka == SetOpKind::NONE) {
		result = b;
		return SetOpWiden::OK;
	}
	if (kb == SetOpKind::NONE) {
		result = a;
		return SetOpWiden::OK;
	}
	if (ka == kb) {
		switch (ka) {
		case SetOpKind::LIST: {
			LogicalType child;
			auto r = SetOpWiderType(ListType::GetChildType(Normalize(a)), ListType::GetChildType(Normalize(b)), ansi,
			                        child, string_promotion);
			if (r == SetOpWiden::OK) {
				result = LogicalType::LIST(child);
			}
			return r;
		}
		case SetOpKind::MAP: {
			LogicalType key, value;
			auto r = SetOpWiderType(MapType::KeyType(Normalize(a)), MapType::KeyType(Normalize(b)), ansi, key, string_promotion);
			if (r != SetOpWiden::OK) {
				return r;
			}
			r = SetOpWiderType(MapType::ValueType(Normalize(a)), MapType::ValueType(Normalize(b)), ansi, value, string_promotion);
			if (r == SetOpWiden::OK) {
				result = LogicalType::MAP(key, value);
			}
			return r;
		}
		case SetOpKind::STRUCT: {
			auto sa = Normalize(a), sb = Normalize(b);
			if (StructType::GetChildCount(sa) != StructType::GetChildCount(sb)) {
				return SetOpWiden::NONE;
			}
			child_list_t<LogicalType> fields;
			for (idx_t i = 0; i < StructType::GetChildCount(sa); i++) {
				// the session's resolver (case-insensitive) compares the field names
				if (!StringUtil::CIEquals(StructType::GetChildName(sa, i).GetIdentifierName(),
				                          StructType::GetChildName(sb, i).GetIdentifierName())) {
					return SetOpWiden::NONE;
				}
				LogicalType field;
				auto r = SetOpWiderType(StructType::GetChildType(sa, i), StructType::GetChildType(sb, i), ansi, field,
			                        string_promotion);
				if (r != SetOpWiden::OK) {
					return r;
				}
				fields.emplace_back(StructType::GetChildName(sa, i), field);
			}
			result = LogicalType::STRUCT(std::move(fields));
			return SetOpWiden::OK;
		}
		default:
			result = a; // numbers widen to a number, a date with a timestamp to a timestamp, ...
			return SetOpWiden::OK;
		}
	}
	if ((ka == SetOpKind::STRING || kb == SetOpKind::STRING) && string_promotion) {
		auto other = ka == SetOpKind::STRING ? kb : ka;
		auto &other_type = ka == SetOpKind::STRING ? b : a;
		if (ansi) {
			// findWiderTypeForString: the string takes an atomic type (an integer as BIGINT, a fraction as DOUBLE)
			if (other == SetOpKind::NUMBER || other == SetOpKind::BOOLEAN || other == SetOpKind::DATETIME ||
			    other == SetOpKind::BINARY) {
				result = other_type;
				return SetOpWiden::OK;
			}
			return SetOpWiden::NONE;
		}
		// stringPromotion: a string with an atomic type other than BINARY and BOOLEAN is a string
		if (other == SetOpKind::NUMBER || other == SetOpKind::DATETIME) {
			result = LogicalType::VARCHAR;
			return SetOpWiden::OK;
		}
		return SetOpWiden::NONE;
	}
	return SetOpWiden::NONE;
}

//! The type a set operation's input column had before DuckDB's set binder cast it to its common type: the binder adds
//! the cast at the top of the input's projection, with the location of the value it converts (a cast the query wrote
//! has a location of its own)
LogicalType SetOpInputType(LogicalOperator &child, idx_t column) {
	if (child.type == LogicalOperatorType::LOGICAL_PROJECTION && column < child.expressions.size()) {
		auto &expr = *child.expressions[column];
		if (BoundCastExpression::IsCast(expr)) {
			auto &cast = expr.Cast<BoundFunctionExpression>();
			auto cast_location = cast.GetQueryLocation(), value_location = BoundCastExpression::Child(cast).GetQueryLocation();
			if (!BoundCastExpression::IsTryCast(cast) && cast_location.offset == value_location.offset &&
			    cast_location.length == value_location.length) {
				return BoundCastExpression::SourceType(cast);
			}
		}
		return expr.GetReturnType();
	}
	return column < child.types.size() ? child.types[column] : LogicalType::SQLNULL;
}

bool SetOpHasMap(const LogicalType &type) {
	auto t = Normalize(type);
	switch (t.id()) {
	case LogicalTypeId::MAP:
		return true;
	case LogicalTypeId::LIST:
		return SetOpHasMap(ListType::GetChildType(t));
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < StructType::GetChildCount(t); i++) {
			if (SetOpHasMap(StructType::GetChildType(t, i))) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

//! UNION / EXCEPT / INTERSECT: Spark widens each column of the inputs to a common type (left to right, as Spark's
//! nested binary set operations) and rejects the query at analysis when there is none and the types are not equal up
//! to field names (DuckDB picks a type and fails, or not, when it casts the rows)
void StrictSetOperationTypes(LogicalOperator &op, bool ansi) {
	if (op.type != LogicalOperatorType::LOGICAL_UNION && op.type != LogicalOperatorType::LOGICAL_EXCEPT &&
	    op.type != LogicalOperatorType::LOGICAL_INTERSECT) {
		return;
	}
	if (op.children.size() < 2) {
		return;
	}
	auto name = op.type == LogicalOperatorType::LOGICAL_UNION    ? "UNION"
	            : op.type == LogicalOperatorType::LOGICAL_EXCEPT ? "EXCEPT"
	                                                             : "INTERSECT";
	op.children[0]->ResolveOperatorTypes();
	auto columns = op.children[0]->types.size();
	for (idx_t column = 0; column < columns; column++) {
		auto current = SetOpInputType(*op.children[0], column);
		for (idx_t i = 1; i < op.children.size(); i++) {
			auto &child = *op.children[i];
			child.ResolveOperatorTypes();
			if (column >= child.types.size()) {
				break;
			}
			auto next = SetOpInputType(child, column);
			if (SetOpStructurallyEqual(current, next)) {
				continue;
			}
			LogicalType wider;
			auto r = SetOpWiderType(current, next, ansi, wider);
			if (r == SetOpWiden::UNKNOWN) {
				break;
			}
			if (r == SetOpWiden::NONE) {
				throw BinderException("[INCOMPATIBLE_COLUMN_TYPE] %s can only be performed on tables with compatible "
				                      "column types. The %s column of the %s table is \"%s\" type which is not "
				                      "compatible with \"%s\" at the same column of the first table.",
				                      name, SetOperationOrdinal(column), SetOperationOrdinal(i),
				                      StringUtil::Upper(SparkTypeName(next)), StringUtil::Upper(SparkTypeName(current)));
			}
			current = wider;
		}
	}
}

ExprP *BinderCastInput(ExprP &expr);

//! The set-operation model leaves intervals unresolved. For strict VALUES the null and same-family cases stay in the
//! fold: stopping at the first interval would let DuckDB adapt a later string literal to that interval.
SetOpWiden StrictInlineWiderType(const LogicalType &a, const LogicalType &b, LogicalType &result) {
	if (a.id() != LogicalTypeId::INTERVAL && b.id() != LogicalTypeId::INTERVAL) {
		return SetOpWiderType(a, b, false, result, false);
	}
	if (IsNull(a) || IsNull(b) || a == b) {
		result = IsNull(a) ? b : a;
		return SetOpWiden::OK;
	}
	if (a.id() == LogicalTypeId::INTERVAL && b.id() == LogicalTypeId::INTERVAL) {
		int a_start, a_end, b_start, b_end;
		if (!SparkIntervalRange(a, a_start, a_end) || !SparkIntervalRange(b, b_start, b_end)) {
			return SetOpWiden::UNKNOWN;
		}
		if ((a_start < 2) != (b_start < 2)) {
			return SetOpWiden::NONE;
		}
		result = SparkIntervalType(MinValue(a_start, b_start), MaxValue(a_end, b_end));
		return SetOpWiden::OK;
	}
	auto other = SetOpKindOf(a.id() == LogicalTypeId::INTERVAL ? b : a);
	return other == SetOpKind::OTHER ? SetOpWiden::UNKNOWN : SetOpWiden::NONE;
}

//! VALUES: Spark's ResolveInlineTables widens each column without string promotion
//! (findWiderTypeWithoutStringPromotion): a string with a number or a date is INVALID_INLINE_TABLE at analysis, where
//! the dialect's common type (string promotion, as in a UNION) would make it a string column
void InlineTableTypes(LogicalOperator &op, bool strict) {
	if (op.type != LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
		return;
	}
	auto &get = op.Cast<LogicalExpressionGet>();
	if (get.expressions.size() < 2) {
		return;
	}
	for (idx_t column = 0; column < get.expr_types.size(); column++) {
		LogicalType current = LogicalType::SQLNULL;
		for (auto &row : get.expressions) {
			if (column >= row.size()) {
				return;
			}
			auto input = BinderCastInput(row[column]);
			auto next = (input ? *input : row[column])->GetReturnType();
			LogicalType wider;
			auto r = strict ? StrictInlineWiderType(current, next, wider)
			                : SetOpWiderType(current, next, false, wider, false);
			if (r == SetOpWiden::UNKNOWN) {
				break;
			}
			LogicalType promoted;
			if (r == SetOpWiden::NONE &&
			    (strict || SetOpWiderType(current, next, false, promoted, true) == SetOpWiden::OK)) {
				// outside spark_strict only the pairs that the dialect's string promotion combines (a string with a
				// number or a date: DuckDB had no common type for them either)
				throw BinderException("[INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE] Invalid inline table. "
				                      "Found incompatible types in the column %llu for inline table.",
				                      column + 1);
			}
			current = wider;
		}
	}
}

//! VALUES: Spark's ResolveInlineTables evaluates every cell (cast to its column's type) while the statement is
//! analyzed, and an error doing so is INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION at analysis
//! (`VALUES (CAST('nan' AS INT))` under ANSI). The cells that are constants already cannot fail; the others that are
//! foldable are evaluated once here, for the error only.
void InlineTableEvaluation(ClientContext &context, LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
		return;
	}
	auto &get = op.Cast<LogicalExpressionGet>();
	for (auto &row : get.expressions) {
		for (auto &cell : row) {
			// the cast DuckDB adds to a VALUES column (the column's common type, or an INSERT's column type) has the
			// location of the value it converts: an INSERT converts with Spark's store assignment after the inline
			// table is evaluated (StoreAssignPlan), so the value is evaluated without it
			Expression *value = cell.get();
			if (BoundCastExpression::IsCast(*value)) {
				auto &cast = value->Cast<BoundFunctionExpression>();
				auto &child = BoundCastExpression::Child(cast);
				auto cast_location = cast.GetQueryLocation(), value_location = child.GetQueryLocation();
				if (cast_location.offset == value_location.offset && cast_location.length == value_location.length) {
					value = BoundCastExpression::ChildMutable(cast).get();
				}
			}
			if (value->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT || value->HasParameter()) {
				continue;
			}
			if (!value->IsFoldable()) {
				// ResolveInlineTables.validateInputEvaluable: a column (of an enclosing query) or a nondeterministic
				// call is not foldable
				// (a column of this level is a planned subquery's result)
				bool column = false;
				ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
				    *value, [&](const BoundColumnRefExpression &ref) { column = column || ref.Depth() > 0; });
				if (column || SparkIsNondeterministic(*value)) {
					throw BinderException("[INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE] Invalid "
					                      "inline table. Cannot evaluate the expression \"%s\" in inline table "
					                      "definition.",
					                      value->ToString());
				}
				continue;
			}
			try {
				ExpressionExecutor::EvaluateScalar(context, *value);
			} catch (std::exception &ex) {
				ErrorData error(ex);
				if (error.Type() == ExceptionType::INTERNAL || error.Type() == ExceptionType::INTERRUPT ||
				    error.Type() == ExceptionType::FATAL) {
					throw;
				}
				throw BinderException("[INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION] Invalid inline table. "
				                      "Failed to evaluate the SQL expression \"%s\". Please check your syntax and "
				                      "ensure all required tables and columns are available.",
				                      value->ToString());
			}
		}
	}
}

void CheckUnionColumnTypes(LogicalOperator &op) {
	// The set binder projects casts to the common type on the inputs of a native UNION.
	for (auto &child : op.children) {
		if (child->type != LogicalOperatorType::LOGICAL_PROJECTION) {
			continue;
		}
		for (auto &expr : child->expressions) {
			if (!BoundCastExpression::IsCast(*expr)) {
				continue;
			}
			auto &cast = expr->Cast<BoundFunctionExpression>();
			auto source = BoundCastExpression::SourceType(cast);
			auto target = cast.GetReturnType();
			if (!BoundCastExpression::IsTryCast(cast) &&
			    ((source.id() == LogicalTypeId::INTERVAL && target.id() == LogicalTypeId::TIMESTAMP) ||
			     (source.id() == LogicalTypeId::TIMESTAMP && target.id() == LogicalTypeId::INTERVAL))) {
				throw BinderException("[INCOMPATIBLE_COLUMN_TYPE] UNION cannot combine %s and %s",
				                      SparkTypeName(source), SparkTypeName(target));
			}
		}
	}
}

//! The expression under a cast DuckDB's binder added to unify the operands of a comparison (it has the location of the
//! value it converts; a cast the query wrote has a location of its own); nullptr when there is none
ExprP *BinderCastInput(ExprP &expr) {
	if (!BoundCastExpression::IsCast(*expr)) {
		return nullptr;
	}
	auto &cast = expr->Cast<BoundFunctionExpression>();
	auto cast_location = cast.GetQueryLocation(), value_location = BoundCastExpression::Child(cast).GetQueryLocation();
	if (BoundCastExpression::IsTryCast(cast) || cast_location.offset != value_location.offset ||
	    cast_location.length != value_location.length) {
		return nullptr;
	}
	return &BoundCastExpression::ChildMutable(cast);
}

//! spark_strict: x IN (subquery) of a year-month and a day-time interval (the mark join DuckDB plans for it compares
//! both as plain INTERVAL): Spark has no common type, IN_SUBQUERY_DATA_TYPE_MISMATCH at analysis
[[noreturn]] void ThrowInSubqueryIntervalFamilies(const LogicalType &left, const LogicalType &right) {
	throw BinderException("[DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH] Cannot resolve the IN subquery due to data "
	                      "type mismatch: the data type of the left side (\"%s\") does not match the data type of the "
	                      "subquery's column (\"%s\").",
	                      StringUtil::Upper(SparkTypeName(left)), StringUtil::Upper(SparkTypeName(right)));
}

bool DifferentIntervalFamilies(const LogicalType &left, const LogicalType &right) {
	int l_start, l_end, r_start, r_end;
	return SparkIntervalRange(left, l_start, l_end) && SparkIntervalRange(right, r_start, r_end) &&
	       (l_start < 2) != (r_start < 2);
}

void InSubqueryIntervalFamilies(LogicalOperator &op) {
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) {
		std::function<void(Expression &)> visit = [&](Expression &e) {
			if (e.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
				auto &subquery = e.Cast<BoundSubqueryExpression>();
				auto &types = subquery.Subquery().types;
				if (subquery.GetSubqueryType() == SubqueryType::ANY && !subquery.GetChildren().empty() &&
				    !types.empty() && DifferentIntervalFamilies(subquery.GetChildren()[0]->GetReturnType(), types[0])) {
					ThrowInSubqueryIntervalFamilies(subquery.GetChildren()[0]->GetReturnType(), types[0]);
				}
			}
			ExpressionIterator::EnumerateChildren(e, visit);
		};
		visit(**expr);
	});
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::MARK) {
		return;
	}
	for (auto &cond : join.conditions) {
		if (!cond.IsComparison()) {
			continue;
		}
		// DuckDB compares normalized_interval(CAST(side AS INTERVAL)), the plain INTERVAL it combined the two types to
		auto input = [](Expression &e) -> Expression & {
			Expression *current = &e;
			if (current->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
			    current->Cast<BoundFunctionExpression>().Function().GetName() == "normalized_interval" &&
			    current->Cast<BoundFunctionExpression>().GetChildren().size() == 1) {
				current = current->Cast<BoundFunctionExpression>().GetChildren()[0].get();
			}
			if (BoundCastExpression::IsCast(*current) && current->GetReturnType() == LogicalType::INTERVAL) {
				current = BoundCastExpression::ChildMutable(current->Cast<BoundFunctionExpression>()).get();
			}
			return *current;
		};
		auto &l = input(*cond.LeftReference());
		auto &r = input(*cond.RightReference());
		if (DifferentIntervalFamilies(l.GetReturnType(), r.GetReturnType())) {
			ThrowInSubqueryIntervalFamilies(l.GetReturnType(), r.GetReturnType());
		}
		// a constant side was folded to a plain INTERVAL by the binder's cast. In the Spark dialects such a constant
		// is a folded interval range or CalendarInterval (table columns are not constants), and Spark compares
		// neither with the other family: a month part against a day-time range, or a day / time part against a
		// year-month range, is the mismatch (a zero value cannot be told apart and is left alone)
		for (auto pair : {std::make_pair(&l, &r), std::make_pair(&r, &l)}) {
			auto &constant = *pair.first;
			int start, end;
			if (constant.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
			    constant.GetReturnType() != LogicalType::INTERVAL ||
			    !SparkIntervalRange(pair.second->GetReturnType(), start, end)) {
				continue;
			}
			auto &value = constant.Cast<BoundConstantExpression>().GetValue();
			if (value.IsNull()) {
				continue;
			}
			auto interval = value.GetValue<interval_t>();
			if ((start < 2 && (interval.days != 0 || interval.micros != 0)) || (start >= 2 && interval.months != 0)) {
				ThrowInSubqueryIntervalFamilies(pair.first == &l ? constant.GetReturnType() : pair.second->GetReturnType(),
				                                pair.first == &l ? pair.second->GetReturnType() : constant.GetReturnType());
			}
		}
	}
}

//! JOIN ... USING / NATURAL JOIN: DuckDB's binder builds the key comparison itself (the query's `=` goes through the
//! dialect's comparison), with DuckDB's casts: a string that does not convert to the other key's type is an error, and
//! keys of types Spark cannot compare are compared through some common type. Spark compares them as its `=` does
//! (TypeCoercion.findCommonTypeForBinaryComparison): a string key is cast to the other key's type (NULL when it does
//! not convert; with a decimal both compare as DOUBLE), a boolean with a number as the number; other pairs of
//! different kinds are DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES at analysis (spark_strict). Under ANSI mode a string that
//! does not convert is an error, as DuckDB's cast.
bool AnsiStringComparison(Builder &b, ExprP &l, ExprP &r);

void JoinKeyCoercion(Builder &b, LogicalOperator &op, bool strict, bool ansi) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.join_type == JoinType::MARK || join.join_type == JoinType::SINGLE) {
		return; // subqueries
	}
	for (auto &cond : join.conditions) {
		if (!cond.IsComparison()) {
			continue;
		}
		auto comparison = cond.GetComparisonType();
		if (comparison != ExpressionType::COMPARE_EQUAL && comparison != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			continue;
		}
		auto &left = cond.LeftReference();
		auto &right = cond.RightReference();
		auto left_input = BinderCastInput(left), right_input = BinderCastInput(right);
		if (!left_input && !right_input) {
			continue;
		}
		auto &l = left_input ? *left_input : left;
		auto &r = right_input ? *right_input : right;
		auto lk = SetOpKindOf(l->GetReturnType()), rk = SetOpKindOf(r->GetReturnType());
		auto atomic = [](SetOpKind k) {
			return k == SetOpKind::NUMBER || k == SetOpKind::BOOLEAN || k == SetOpKind::DATETIME ||
			       k == SetOpKind::BINARY;
		};
		if (lk == SetOpKind::NONE || rk == SetOpKind::NONE || lk == SetOpKind::OTHER || rk == SetOpKind::OTHER ||
		    lk == SetOpKind::INTERVAL || rk == SetOpKind::INTERVAL || lk == rk) {
			continue;
		}
		if ((lk == SetOpKind::STRING && atomic(rk)) || (rk == SetOpKind::STRING && atomic(lk))) {
			if (ansi) {
				// ANSI: the string is cast to the other type and a value that does not convert is an error
				ExprP new_left = std::move(l), new_right = std::move(r);
				if (AnsiStringComparison(b, new_left, new_right)) {
					left = std::move(new_left);
					right = std::move(new_right);
				} else {
					l = std::move(new_left);
					r = std::move(new_right);
				}
				continue;
			}
			bool string_left = lk == SetOpKind::STRING;
			auto other_type = (string_left ? r : l)->GetReturnType();
			ExprP new_left, new_right;
			if (IsDecimal(Normalize(other_type))) {
				new_left = SparkCast(b, std::move(l), LogicalType::DOUBLE);
				new_right = SparkCast(b, std::move(r), LogicalType::DOUBLE);
			} else if (string_left) {
				new_left = SparkCast(b, std::move(l), other_type);
				new_right = std::move(r);
			} else {
				new_left = std::move(l);
				new_right = SparkCast(b, std::move(r), other_type);
			}
			left = std::move(new_left);
			right = std::move(new_right);
			continue;
		}
		if ((lk == SetOpKind::BOOLEAN && rk == SetOpKind::NUMBER) || (rk == SetOpKind::BOOLEAN && lk == SetOpKind::NUMBER)) {
			if (ansi && !strict) {
				continue;
			}
			if (ansi) {
				// AnsiTypeCoercion has no BooleanEquality: a boolean and a number have no common type
				throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(%s = %s)\" due to "
				                      "data type mismatch: the left and right operands of the binary operator have "
				                      "incompatible types (\"%s\" and \"%s\").",
				                      l->GetAlias(), r->GetAlias(), StringUtil::Upper(SparkTypeName(l->GetReturnType())),
				                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
			}
			// BooleanEquality: the boolean is cast to the number's type
			auto number_type = (lk == SetOpKind::NUMBER ? l : r)->GetReturnType();
			ExprP new_left = lk == SetOpKind::BOOLEAN ? b.Cast(std::move(l), number_type) : std::move(l);
			ExprP new_right = rk == SetOpKind::BOOLEAN ? b.Cast(std::move(r), number_type) : std::move(r);
			left = std::move(new_left);
			right = std::move(new_right);
			continue;
		}
		if (strict && atomic(lk) && atomic(rk)) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(%s = %s)\" due to data "
			                      "type mismatch: the left and right operands of the binary operator have incompatible "
			                      "types (\"%s\" and \"%s\").",
			                      l->GetAlias(), r->GetAlias(), StringUtil::Upper(SparkTypeName(l->GetReturnType())),
			                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
		}
	}
}

//! A cast to STRING that DuckDB's binder added (a set operation's common type, an IN (subquery)'s comparison type)
//! renders the value as Spark does (1.0E10, not 10000000000.0)
void SparkStringOfBinderCast(Builder &b, ExprP &expr) {
	auto input = BinderCastInput(expr);
	if (!input || !IsString(expr->GetReturnType()) || expr->GetReturnType().HasAlias()) {
		return;
	}
	auto source = Normalize((*input)->GetReturnType());
	if (IsString(source) || IsNull(source) || source.id() == LogicalTypeId::STRING_LITERAL) {
		return;
	}
	auto alias = expr->GetAlias();
	expr = ToSparkString(b, std::move(*input));
	expr->SetAlias(alias);
}

ExprP SparkImplicitCast(Builder &b, ExprP e, const LogicalType &target);

//! the type is, or holds, a STRING
bool HasStringLeaf(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::LIST:
		return HasStringLeaf(ListType::GetChildType(type));
	case LogicalTypeId::MAP:
		return HasStringLeaf(MapType::KeyType(type)) || HasStringLeaf(MapType::ValueType(type));
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (HasStringLeaf(child.second)) {
				return true;
			}
		}
		return false;
	default:
		return IsString(type) && !type.HasAlias();
	}
}

bool IsNestedType(const LogicalType &type) {
	return type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::MAP || type.id() == LogicalTypeId::STRUCT;
}

//! Under ANSI a set operation's input converts a string to the common type (AnsiTypeCoercion.findWiderTypeForString,
//! the combine rule in spark_types.cpp) with an ANSI cast: a value that does not convert is CAST_INVALID_INPUT when
//! the row is read (WidenSetOperationTypes adds a Cast in a Project over the input)
void AnsiSetOperationCasts(Builder &b, LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_UNION && op.type != LogicalOperatorType::LOGICAL_EXCEPT &&
	    op.type != LogicalOperatorType::LOGICAL_INTERSECT) {
		return;
	}
	for (auto &child : op.children) {
		if (child->type != LogicalOperatorType::LOGICAL_PROJECTION) {
			continue;
		}
		for (auto &expr : child->expressions) {
			auto input = BinderCastInput(expr);
			if (!input) {
				continue;
			}
			auto source = (*input)->GetReturnType();
			auto target = expr->GetReturnType();
			if (!HasStringLeaf(source) || IsString(target) || target.HasAlias() || source.HasAlias()) {
				continue;
			}
			auto alias = expr->GetAlias();
			expr = IsNestedType(target) ? AnsiCastValue(b, std::move(*input), target)
			                        : SparkImplicitCast(b, std::move(*input), target);
			expr->SetAlias(alias);
		}
	}
}

void SparkStringCasts(Builder &b, LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_UNION || op.type == LogicalOperatorType::LOGICAL_EXCEPT ||
	    op.type == LogicalOperatorType::LOGICAL_INTERSECT) {
		for (auto &child : op.children) {
			if (child->type == LogicalOperatorType::LOGICAL_PROJECTION) {
				for (auto &expr : child->expressions) {
					SparkStringOfBinderCast(b, expr);
				}
			}
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	    op.Cast<LogicalComparisonJoin>().join_type == JoinType::MARK) {
		for (auto &cond : op.Cast<LogicalComparisonJoin>().conditions) {
			if (cond.IsComparison()) {
				SparkStringOfBinderCast(b, cond.LeftReference());
				SparkStringOfBinderCast(b, cond.RightReference());
			}
		}
	}
}

//! The value under a cast to BOOLEAN that DuckDB's binder added to a condition (WHERE, HAVING, JOIN ON, an aggregate's
//! FILTER) when the value is not a boolean; nullptr otherwise
ExprP *NonBooleanCondition(ExprP &expr) {
	auto input = BinderCastInput(expr);
	if (!input || expr->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
		return nullptr;
	}
	auto source = Normalize((*input)->GetReturnType());
	if (source.id() == LogicalTypeId::BOOLEAN || IsNull(source)) {
		return nullptr;
	}
	return input;
}

//! A volatile call (rand(), uuid(), ...), Spark's Nondeterministic: one_row_value() is volatile only to stay opaque
//! to the binders, its argument decides
bool IsSparkNondeterministic(const Expression &e) {
	if (e.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		// Spark's Nondeterministic expressions (Spark expert, phase 6): rand / randn, uuid, shuffle, input_file_*,
		// monotonically_increasing_id, spark_partition_id, reflect / java_method. The current-time functions,
		// date_format, from_unixtime, unix_timestamp, ... are deterministic (ComputeCurrentTime fixes the time once
		// per query), whatever DuckDB's stability of their implementation.
		auto &func = e.Cast<BoundFunctionExpression>();
		auto name = StringUtil::Lower(func.Function().GetName().GetIdentifierName());
		if (name == "spark_kernel" && func.BindInfo()) {
			auto &key = func.BindInfo()->Cast<SparkKernelData>().key;
			name = StringUtil::Lower(key.substr(0, key.find('(')));
		}
		if (func.Function().GetStability() == FunctionStability::VOLATILE &&
		    (name.find("rand") != string::npos || name.find("uuid") != string::npos ||
		     name.find("shuffle") != string::npos || name.find("input_file") != string::npos ||
		     name.find("monotonically_increasing_id") != string::npos ||
		     name.find("spark_partition_id") != string::npos || name.find("reflect") != string::npos ||
		     name.find("java_method") != string::npos)) {
			return true;
		}
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(e, [&](const Expression &child) {
		found = found || IsSparkNondeterministic(child);
	});
	return found;
}

//! Conditions that are not booleans. Spark rejects them at analysis in WHERE (FILTER_NOT_BOOLEAN) and an aggregate's
//! FILTER (_LEGACY_ERROR_TEMP_1025): spark_strict raises those (JOIN ... ON is checked by spark.join_condition's bind),
//! the lenient dialect keeps DuckDB's cast. A HAVING condition is cast to BOOLEAN with Spark's cast (a string that is
//! not a boolean, a date: NULL; under ANSI the string is an error) in both dialects.
void BooleanConditions(Builder &b, LogicalOperator &op, bool strict, bool ansi) {
	auto type_name = [](ExprP &input) {
		return StringUtil::Upper(SparkTypeName(input->GetReturnType()));
	};
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		bool having = !op.children.empty() && op.children[0]->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;
		for (auto &expr : op.expressions) {
			auto input = NonBooleanCondition(expr);
			if (!input) {
				continue;
			}
			if (having && ansi && IsString(Normalize((*input)->GetReturnType()))) {
				// ANSI: the explicit cast of HAVING's condition; a string that is not a boolean is CAST_INVALID_INPUT
				expr = AnsiCastValue(b, std::move(*input), LogicalType::BOOLEAN);
				continue;
			}
			if (having && strict && IsKnownNtz(**input)) {
				// the implicit cast of HAVING's condition to BOOLEAN: Cast.canCast has none from TIMESTAMP_NTZ
				throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the HAVING condition "
				                      "due to data type mismatch: cannot cast \"TIMESTAMP_NTZ\" to \"BOOLEAN\".");
			}
			if (having) {
				auto source = Normalize((*input)->GetReturnType()).id();
				if (strict && (source == LogicalTypeId::BLOB || source == LogicalTypeId::LIST ||
				               source == LogicalTypeId::STRUCT || source == LogicalTypeId::MAP)) {
					// Spark's parser wraps a HAVING condition that is not a predicate in an explicit CAST to BOOLEAN
					// (AstBuilder.withHavingClause): Cast.canCast has none from binary data or a nested type
					throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to "
					                      "data type mismatch: cannot cast \"%s\" to \"BOOLEAN\".",
					                      type_name(*input));
				}
				if (strict && source == LogicalTypeId::INTERVAL) {
					// Cast.canCast has no interval -> BOOLEAN: the HAVING condition's cast fails at analysis
					throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to "
					                      "data type mismatch: cannot cast \"%s\" to \"BOOLEAN\".",
					                      type_name(*input));
				}
				if (strict && ansi &&
				    (source == LogicalTypeId::DATE || source == LogicalTypeId::TIMESTAMP ||
				     source == LogicalTypeId::TIMESTAMP_TZ)) {
					// under ANSI the cast is Cast.canAnsiCast's, which has no datetime -> BOOLEAN (allowed with ANSI off)
					throw BinderException("[DATATYPE_MISMATCH.CAST_WITH_CONF_SUGGESTION] Cannot resolve the cast due to "
					                      "data type mismatch: cannot cast \"%s\" to \"BOOLEAN\" with ANSI mode on.",
					                      type_name(*input));
				}
				if (source == LogicalTypeId::TIMESTAMP || source == LogicalTypeId::TIMESTAMP_TZ) {
					// a timestamp is true unless it is the epoch (Spark's cast of the microseconds)
					expr = b.Compare(ExpressionType::COMPARE_NOTEQUAL, b.Call("epoch_us", std::move(*input)),
					                 b.Constant(Value::BIGINT(0)));
				} else {
					expr = SparkCast(b, std::move(*input), LogicalType::BOOLEAN);
				}
			} else if (strict) {
				throw BinderException("[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] Cannot resolve the filter condition due "
				                      "to data type mismatch: Filter expression of type \"%s\" is not a boolean.",
				                      type_name(*input));
			}
		}
	}
	if (strict) {
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) {
			std::function<void(Expression &)> visit = [&](Expression &e) {
				if (e.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
					auto &filter = e.Cast<BoundAggregateExpression>().GetFilterMutable();
					if (filter && NonBooleanCondition(filter)) {
						throw BinderException("[_LEGACY_ERROR_TEMP_1025] FILTER expression is not of type boolean. It "
						                      "cannot be used in an aggregate function.");
					}
					if (filter && IsSparkNondeterministic(*filter)) {
						throw BinderException("[_LEGACY_ERROR_TEMP_1024] FILTER expression is non-deterministic, it "
						                      "cannot be used in aggregate functions.");
					}
				}
				ExpressionIterator::EnumerateChildren(e, visit);
			};
			visit(**expr);
		});
	}
}

//===----------------------------------------------------------------------===//
// Spark's type coercion outside function arguments, checked on the bound plan (spark_strict). The common types come
// from the one rule set of spark_type_coercion.cpp.
//===----------------------------------------------------------------------===//
string UpperSparkTypeName(const LogicalType &type) {
	return StringUtil::Upper(SparkTypeName(type));
}

//! The operand DuckDB's binder cast to BOOLEAN for AND / OR / NOT, when it is not a boolean or an untyped NULL
Expression *NonBooleanOperand(ExprP &child) {
	auto input = BinderCastInput(child);
	if (!input || child->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
		return nullptr;
	}
	auto source = ClassifySparkType((*input)->GetReturnType());
	if (source == SparkTypeClass::BOOLEAN || source == SparkTypeClass::NULL_TYPE) {
		return nullptr;
	}
	return input->get();
}

//! AND / OR (a BinaryOperator: ImplicitTypeCasts takes findTightestCommonType of the operands, which has no type for a
//! boolean with anything but a NULL) and NOT (ImplicitCastInputTypes: only a NULL converts to BOOLEAN). Under ANSI a
//! string converts to BOOLEAN (AnsiTypeCoercion.PromoteStrings / implicitCast) with the ANSI cast.
void StrictBooleanOperators(Builder &b, Expression &e, bool ansi) {
	ExpressionIterator::EnumerateChildren(e, [&](Expression &child) { StrictBooleanOperators(b, child, ansi); });
	auto type = e.GetExpressionType();
	vector<ExprP> *children = nullptr;
	if ((type == ExpressionType::CONJUNCTION_AND || type == ExpressionType::CONJUNCTION_OR) &&
	    e.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		children = &e.Cast<BoundConjunctionExpression>().GetChildrenMutable();
	} else if (type == ExpressionType::OPERATOR_NOT && e.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
		children = &e.Cast<BoundOperatorExpression>().GetChildrenMutable();
	} else {
		return;
	}
	for (auto &child : *children) {
		auto operand = NonBooleanOperand(child);
		if (!operand) {
			continue;
		}
		auto source = ClassifySparkType(operand->GetReturnType());
		if (ansi && source == SparkTypeClass::STRING) {
			// AnsiTypeCoercion: the string is cast to BOOLEAN (CAST_INVALID_INPUT when it is not a boolean)
			child = AnsiCastValue(b, std::move(*BinderCastInput(child)), LogicalType::BOOLEAN);
			continue;
		}
		if (type == ExpressionType::OPERATOR_NOT) {
			throw BinderException(e.GetQueryLocation(),
			                      "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"(NOT %s)\" due to data "
			                      "type mismatch: Parameter 1 requires the \"BOOLEAN\" type, however \"%s\" has the "
			                      "type \"%s\".",
			                      operand->ToString(), operand->ToString(), UpperSparkTypeName(operand->GetReturnType()));
		}
		auto &other = child.get() == (*children)[0].get() ? (*children)[1] : (*children)[0];
		auto left = child.get() == (*children)[0].get() ? operand->GetReturnType() : other->GetReturnType();
		auto right = child.get() == (*children)[0].get() ? other->GetReturnType() : operand->GetReturnType();
		throw BinderException(e.GetQueryLocation(),
		                      "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(%s)\" due to data type "
		                      "mismatch: the left and right operands of the binary operator have incompatible types "
		                      "(\"%s\" and \"%s\").",
		                      e.ToString(), UpperSparkTypeName(left), UpperSparkTypeName(right));
	}
}

[[noreturn]] void ThrowMapSetOperation(const LogicalType &type) {
	throw BinderException("[UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE] The feature is not supported: Cannot have "
	                      "MAP type columns in DataFrame which calls set operations (INTERSECT, EXCEPT, etc.), but the "
	                      "type of column is \"%s\".",
	                      UpperSparkTypeName(type));
}

//! Expressions that compare or order their operands (In.checkInputDataTypes, BinaryComparison, SortOrder of a window):
//! a MAP (also nested) is not orderable. The pre-bind or bind of the comparison itself reports the other cases.
bool SparkTupleFieldNames(const Expression &expr, vector<string> &names);

//! spark_strict: a tuple's fields are named like Spark's CreateStruct ((id, id + 1) is struct<id, col2>), which DuckDB's
//! row() does not record. Two struct operands with different field names have no common type in Spark: a comparison
//! requires the same type (BINARY_OP_DIFF_TYPES); IN, coalesce, CASE and array() need one once a cast is needed
//! (DATA_DIFF_TYPES). Checked when a tuple is among the operands (named structs carry their names in DuckDB's type).
void StrictTupleFieldNames(const Expression &e) {
	vector<const Expression *> operands;
	bool comparison = false;
	const char *context = "in";
	if (BoundComparisonExpression::IsComparison(e) && e.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &cmp = e.Cast<BoundFunctionExpression>();
		operands.push_back(&BoundComparisonExpression::Left(cmp));
		operands.push_back(&BoundComparisonExpression::Right(cmp));
		comparison = true;
	} else switch (e.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR: {
		auto type = e.GetExpressionType();
		if (type != ExpressionType::COMPARE_IN && type != ExpressionType::COMPARE_NOT_IN &&
		    type != ExpressionType::OPERATOR_COALESCE) {
			return;
		}
		context = type == ExpressionType::OPERATOR_COALESCE ? "coalesce" : "in";
		for (auto &child : e.Cast<BoundOperatorExpression>().GetChildren()) {
			operands.push_back(child.get());
		}
		break;
	}
	case ExpressionClass::BOUND_CASE: {
		auto &expr = e.Cast<BoundCaseExpression>();
		for (auto &check : expr.CaseChecks()) {
			operands.push_back(check.then_expr.get());
		}
		operands.push_back(&expr.Else());
		context = "casewhen";
		break;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto &name = e.Cast<BoundFunctionExpression>().Function().GetName();
		if (name != "list_value") {
			return;
		}
		for (auto &child : e.Cast<BoundFunctionExpression>().GetChildren()) {
			operands.push_back(child.get());
		}
		context = "array";
		break;
	}
	default:
		return;
	}
	bool tuple = false, cast = false;
	vector<vector<string>> names;
	for (auto operand : operands) {
		auto inner = operand;
		while (BoundCastExpression::IsCast(*inner)) {
			auto &target = inner->GetReturnType();
			bool named = target.id() == LogicalTypeId::STRUCT && StructType::GetChildCount(target) > 0;
			for (idx_t i = 0; named && i < StructType::GetChildCount(target); i++) {
				named = !StructType::GetChildName(target, i).GetIdentifierName().empty();
			}
			if (named) {
				break; // a cast to a struct with field names gives them (CAST(row(...) AS STRUCT<a, b>))
			}
			cast = true;
			inner = &BoundCastExpression::Child(inner->Cast<BoundFunctionExpression>());
		}
		tuple = tuple || (inner->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
		                  inner->Cast<BoundFunctionExpression>().Function().GetName() == "row");
		vector<string> fields;
		if (SparkTupleFieldNames(*inner, fields)) {
			names.push_back(std::move(fields));
		}
	}
	if (!tuple || names.size() < 2 || (!comparison && !cast)) {
		return;
	}
	for (auto &fields : names) {
		bool differ = fields.size() != names[0].size();
		for (idx_t i = 0; !differ && i < fields.size(); i++) {
			differ = !StringUtil::CIEquals(fields[i], names[0][i]);
		}
		if (!differ) {
			continue;
		}
		auto render = [](const vector<string> &f) {
			return "STRUCT<" + StringUtil::Join(f, ", ") + ">";
		};
		if (comparison) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"%s\" due to data type "
			                      "mismatch: the left and right operands of the binary operator have incompatible "
			                      "types (\"%s\" and \"%s\").",
			                      e.ToString(), render(names[0]), render(fields));
		}
		throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"%s\" due to data type mismatch: "
		                      "Input to `%s` should all be the same type, but it's (\"%s\" or \"%s\").",
		                      e.ToString(), context, render(names[0]), render(fields));
	}
}

void StrictOrderableExpression(const Expression &e) {
	ExpressionIterator::EnumerateChildren(e, [&](const Expression &child) { StrictOrderableExpression(child); });
	StrictTupleFieldNames(e);
	auto type = e.GetExpressionType();
	if ((type == ExpressionType::COMPARE_IN || type == ExpressionType::COMPARE_NOT_IN) &&
	    e.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
		auto &children = e.Cast<BoundOperatorExpression>().GetChildren();
		if (!children.empty() && SparkHasMapType(children[0]->GetReturnType())) {
			RaiseNotOrderable("in", UpperSparkTypeName(children[0]->GetReturnType()));
		}
	}
	if (e.GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
		for (auto &order : e.Cast<BoundWindowExpression>().OrderBy()) {
			if (SparkHasMapType(OrderInputType(*order.expression))) {
				RaiseNotOrderable("sortorder", UpperSparkTypeName(OrderInputType(*order.expression)));
			}
		}
	}
}

//! CheckAnalysis: MAP columns cannot be grouped (GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE), sorted (SortOrder's
//! INVALID_ORDERING_TYPE), compared, or made distinct by DISTINCT / UNION / INTERSECT / EXCEPT
//! (SET_OPERATION_ON_MAP_TYPE); UNION ALL is allowed. The plan is checked bottom-up like Spark's foreachUp, the
//! expressions of an operator before the operator.
void StrictMapOrderability(LogicalOperator &op) {
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { StrictOrderableExpression(**expr); });
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		for (auto &group : op.Cast<LogicalAggregate>().groups) {
			if (SparkHasMapType(group->GetReturnType())) {
				throw BinderException("[GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE] The expression \"%s\" cannot be used "
				                      "as a grouping expression because its data type \"%s\" is not an orderable "
				                      "data type.",
				                      group->ToString(), UpperSparkTypeName(group->GetReturnType()));
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		for (auto &order : op.Cast<LogicalOrder>().orders) {
			auto &type = OrderInputType(*order.expression);
			if (SparkHasMapType(type)) {
				RaiseNotOrderable("sortorder", UpperSparkTypeName(type));
			}
		}
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT: {
		auto &distinct = op.Cast<LogicalDistinct>();
		for (auto &target : distinct.distinct_targets) {
			if (SparkHasMapType(target->GetReturnType())) {
				ThrowMapSetOperation(target->GetReturnType());
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
		if (op.type != LogicalOperatorType::LOGICAL_UNION || !op.Cast<LogicalSetOperation>().setop_all) {
			op.ResolveOperatorTypes();
			for (auto &type : op.types) {
				if (SparkHasMapType(type)) {
					ThrowMapSetOperation(type);
				}
			}
		}
		break;
	default:
		break;
	}
}

//! The comparisons of the mark join DuckDB plans for x IN (subquery): the conditions of a MARK comparison join, or the
//! condition of the dependent MARK join of a correlated subquery (decorrelated after the post-bind pass)
void ForEachInSubqueryComparison(LogicalOperator &op, const std::function<void(ExprP &, ExprP &)> &callback) {
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	    op.Cast<LogicalComparisonJoin>().join_type == JoinType::MARK) {
		for (auto &cond : op.Cast<LogicalComparisonJoin>().conditions) {
			if (cond.IsComparison()) {
				callback(cond.LeftReference(), cond.RightReference());
			}
		}
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
		auto &join = op.Cast<LogicalDependentJoin>();
		if (join.join_type == JoinType::MARK && join.any_join && join.condition &&
		    BoundComparisonExpression::IsComparison(*join.condition)) {
			auto &cmp = join.condition->Cast<BoundFunctionExpression>();
			callback(BoundComparisonExpression::LeftMutable(cmp), BoundComparisonExpression::RightMutable(cmp));
		}
	}
}

//! x IN (subquery): InConversion widens both sides with findWiderTypeForTwo; without a type, spark_strict raises
//! IN_SUBQUERY_DATA_TYPE_MISMATCH at analysis (non-ANSI; ANSI's rules are not modelled yet). The types are those before
//! the binder's casts to its comparison type.
void StrictInSubqueryJoin(LogicalOperator &op) {
	ForEachInSubqueryComparison(op, [&](ExprP &l, ExprP &r) {
		auto source = [](ExprP &e) {
			auto input = BinderCastInput(e);
			return input ? (*input)->GetReturnType() : e->GetReturnType();
		};
		auto left = source(l);
		auto right = source(r);
		LogicalType wider;
		if (SparkDefaultCoercion().WiderTypeForTwo(left, right, wider) != CoercionResult::NONE) {
			return;
		}
		throw BinderException("[DATATYPE_MISMATCH.IN_SUBQUERY_DATA_TYPE_MISMATCH] Cannot resolve the IN subquery due "
		                      "to data type mismatch: The data type of one or more elements in the left hand side of "
		                      "an IN subquery is not compatible with the data type of the output of the subquery. "
		                      "Mismatched columns: [(%s, %s)].",
		                      StringUtil::Lower(UpperSparkTypeName(left)), StringUtil::Lower(UpperSparkTypeName(right)));
	});
}

//! x IN (subquery) under ANSI (both dialects): InConversion with AnsiTypeCoercion casts a string next to a number, a
//! boolean or a datetime with ANSI semantics, as a comparison does (DuckDB's binder cast raises no Spark error class)
void AnsiInSubqueryStrings(Builder &b, LogicalOperator &op) {
	ForEachInSubqueryComparison(op, [&](ExprP &left, ExprP &right) {
		auto left_input = BinderCastInput(left), right_input = BinderCastInput(right);
		if (!left_input && !right_input) {
			return;
		}
		ExprP l = std::move(left_input ? *left_input : left);
		ExprP r = std::move(right_input ? *right_input : right);
		if (AnsiStringComparison(b, l, r)) {
			left = std::move(l);
			right = std::move(r);
		} else {
			(left_input ? *left_input : left) = std::move(l);
			(right_input ? *right_input : right) = std::move(r);
		}
	});
}

//! The integer digits a decimal (or the decimal form of an integral type, DecimalType.forType) holds; -1 otherwise
int IntegerDigits(const LogicalType &type) {
	auto c = ClassifySparkType(type);
	if (c == SparkTypeClass::DECIMAL) {
		return DecimalType::GetWidth(type) - DecimalType::GetScale(type);
	}
	if (spark::IsSparkIntegral(c)) {
		return DecimalType::GetWidth(spark::SparkDecimalForIntegral(c));
	}
	return -1;
}

//! A cast DuckDB's binder added to a DECIMAL with fewer integer digits than the value has (a common type of Spark's
//! DecimalPrecision.widerDecimalType keeps the fraction digits and drops integer digits beyond precision 38): Spark's
//! non-ANSI cast makes a value that does not fit NULL, where DuckDB's cast raises an error. Such casts become
//! TRY_CASTs (only narrowing ones: the other casts and the plans around them are unchanged).
void SparkDecimalNarrowing(ClientContext &context, ExprP &expr) {
	ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { SparkDecimalNarrowing(context, child); });
	auto input = BinderCastInput(expr);
	if (!input || expr->GetReturnType().id() != LogicalTypeId::DECIMAL) {
		return;
	}
	auto source = (*input)->GetReturnType();
	auto digits = IntegerDigits(source);
	if (digits < 0 || digits <= IntegerDigits(expr->GetReturnType())) {
		return;
	}
	auto target = expr->GetReturnType();
	auto alias = expr->GetAlias();
	expr = BoundCastExpression::AddCastToType(context, std::move(*input), target, true);
	expr->SetAlias(alias);
}

void SparkDecimalNarrowingPlan(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		SparkDecimalNarrowingPlan(context, *child);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { SparkDecimalNarrowing(context, *expr); });
}

void StrictCoercionChecks(Builder &b, LogicalOperator &op, bool ansi) {
	if (!ansi) {
		StrictInSubqueryJoin(op);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { StrictBooleanOperators(b, **expr, ansi); });
	StrictMapOrderability(op);
}

//! SpecifiedWindowFrame.checkInputDataTypes: a ROWS frame offset is an INT (RowFrame.inputType; only RANGE frames are
//! coerced): DuckDB casts it to BIGINT, an offset of another type, such as the BIGINT literal 2147483648 or a SMALLINT,
//! is SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE
void RowsFrameBoundTypes(BoundWindowExpression &window) {
	auto check = [&](WindowBoundary boundary, const unique_ptr<Expression> &bound, const char *which) {
		if (!bound || (boundary != WindowBoundary::EXPR_PRECEDING_ROWS && boundary != WindowBoundary::EXPR_FOLLOWING_ROWS)) {
			return;
		}
		auto &expr = const_cast<unique_ptr<Expression> &>(bound);
		auto input = BinderCastInput(expr);
		auto type = Normalize(input ? (*input)->GetReturnType() : expr->GetReturnType());
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::HUGEINT:
		case LogicalTypeId::UBIGINT:
		case LogicalTypeId::UHUGEINT:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
			throw BinderException("[DATATYPE_MISMATCH.SPECIFIED_WINDOW_FRAME_UNACCEPTED_TYPE] Cannot resolve the window "
			                      "frame due to data type mismatch: The data type of the %s bound \"%s\" does not "
			                      "match the expected data type \"INT\".",
			                      which, StringUtil::Upper(SparkTypeName(type)));
		default:
			return;
		}
	};
	check(window.WindowStart(), window.StartExpr(), "lower");
	check(window.WindowEnd(), window.EndExpr(), "upper");
}

//! The ROWS frame offsets of the plan's windows (the ranking functions' ORDER BY is checked on the written query,
//! spark_semantics.cpp: DuckDB's own table macros use row_number() OVER ())
void WindowFrameTypes(LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_WINDOW) {
		return;
	}
	for (auto &expr : op.expressions) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
			RowsFrameBoundTypes(expr->Cast<BoundWindowExpression>());
		}
	}
}

void CheckPostBindPlan(Builder &b, LogicalOperator &op, bool strict, bool ansi) {
	for (auto &child : op.children) {
		CheckPostBindPlan(b, *child, strict, ansi);
	}
	JoinKeyCoercion(b, op, strict, ansi);
	if (ansi) {
		AnsiInSubqueryStrings(b, op);
	}
	BooleanConditions(b, op, strict, ansi);
	if (strict) {
		InSubqueryIntervalFamilies(op);
		StrictCoercionChecks(b, op, ansi);
		StrictSetOperationTypes(op, ansi);
	}
	InlineTableTypes(op, strict);
	InlineTableEvaluation(b.context, op);
	WindowFrameTypes(op);
	if (ansi) {
		AnsiSetOperationCasts(b, op);
	}
	SparkStringCasts(b, op);
	if (op.type == LogicalOperatorType::LOGICAL_UNION) {
		CheckUnionColumnTypes(op);
	}
	CheckScalarSubquery(op);
}

//! The casts between an interval / TIMESTAMP_NTZ alias and a type DuckDB has none for (SparkRejectedAliasCast), left in
//! the plan by an implicit conversion (UNION, IN, a comparison, a boolean context, a function argument): Spark's
//! analyzer rejects them. Runs after the INSERT store assignment replaced the casts of its columns; TRY_CAST is NULL.
void RejectedAliasCast(const Expression &expr) {
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { RejectedAliasCast(child); });
	if (!BoundCastExpression::IsCast(expr)) {
		return;
	}
	auto &cast = expr.Cast<BoundFunctionExpression>();
	if (BoundCastExpression::IsTryCast(cast) || !BoundCastExpression::GetBoundCast(cast).Equals(BoundCastInfo(SparkRejectedAliasCast))) {
		return;
	}
	auto source = BoundCastExpression::SourceType(cast);
	auto target = cast.GetReturnType();
	throw BinderException(cast.GetQueryLocation(),
	                      "[DATATYPE_MISMATCH] Cannot resolve the implicit cast due to data type mismatch: cannot cast "
	                      "\"%s\" to \"%s\".",
	                      StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(target)));
}

bool IsRejectedAliasCast(const Expression &expr) {
	return BoundCastExpression::IsCast(expr) && !BoundCastExpression::IsTryCast(expr.Cast<BoundFunctionExpression>()) &&
	       BoundCastExpression::GetBoundCast(expr.Cast<BoundFunctionExpression>()).Equals(BoundCastInfo(SparkRejectedAliasCast));
}

//! A set operation whose inputs DuckDB's set binder casts to a common type through a cast Spark has no rule for (an
//! interval or TIMESTAMP_NTZ column with another type): Spark's WidenSetOperationTypes finds no common type, and
//! CheckAnalysis reports INCOMPATIBLE_COLUMN_TYPE for the first input whose column differs from the first input's
void RejectedSetOperationCast(LogicalOperator &op) {
	if ((op.type != LogicalOperatorType::LOGICAL_UNION && op.type != LogicalOperatorType::LOGICAL_EXCEPT &&
	     op.type != LogicalOperatorType::LOGICAL_INTERSECT) ||
	    op.children.size() < 2) {
		return;
	}
	auto input_type = [&](idx_t child, idx_t column, bool &rejected) {
		auto &input = *op.children[child];
		if (input.type == LogicalOperatorType::LOGICAL_PROJECTION && column < input.expressions.size() &&
		    IsRejectedAliasCast(*input.expressions[column])) {
			rejected = true;
			return BoundCastExpression::SourceType(input.expressions[column]->Cast<BoundFunctionExpression>());
		}
		input.ResolveOperatorTypes();
		return column < input.types.size() ? input.types[column] : LogicalType(LogicalTypeId::INVALID);
	};
	auto columns = op.children[0]->GetColumnBindings().size();
	for (idx_t column = 0; column < columns; column++) {
		bool rejected = false;
		vector<LogicalType> types;
		for (idx_t i = 0; i < op.children.size(); i++) {
			types.push_back(input_type(i, column, rejected));
		}
		if (!rejected) {
			continue;
		}
		for (idx_t i = 1; i < types.size(); i++) {
			if (types[i] == types[0] || types[i].id() == LogicalTypeId::INVALID) {
				continue;
			}
			auto name = op.type == LogicalOperatorType::LOGICAL_UNION    ? "UNION"
			            : op.type == LogicalOperatorType::LOGICAL_EXCEPT ? "EXCEPT"
			                                                             : "INTERSECT";
			throw BinderException("[INCOMPATIBLE_COLUMN_TYPE] %s can only be performed on tables with compatible "
			                      "column types. The %s column of the %s table is \"%s\" type which is not "
			                      "compatible with \"%s\" at the same column of the first table.",
			                      name, SetOperationOrdinal(column), SetOperationOrdinal(i),
			                      StringUtil::Upper(SparkTypeName(types[i])), StringUtil::Upper(SparkTypeName(types[0])));
		}
	}
}

void RejectedAliasCastPlan(LogicalOperator &op) {
	bool set_operation = op.type == LogicalOperatorType::LOGICAL_UNION || op.type == LogicalOperatorType::LOGICAL_EXCEPT ||
	                     op.type == LogicalOperatorType::LOGICAL_INTERSECT;
	if (set_operation) {
		// bottom up, as CheckAnalysis: below the inputs, then the casts the set binder projected on them, then the rest
		for (auto &child : op.children) {
			for (auto &grandchild : child->children) {
				RejectedAliasCastPlan(*grandchild);
			}
		}
		RejectedSetOperationCast(op);
		for (auto &child : op.children) {
			LogicalOperatorVisitor::EnumerateExpressions(*child, [&](ExprP *expr) { RejectedAliasCast(**expr); });
		}
	} else {
		for (auto &child : op.children) {
			RejectedAliasCastPlan(*child);
		}
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) { RejectedAliasCast(**expr); });
}

bool HasInsert(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_INSERT) {
		return true;
	}
	for (auto &child : op.children) {
		if (HasInsert(*child)) {
			return true;
		}
	}
	return false;
}

//! The projection whose expressions are the statement's result columns (below ORDER BY / LIMIT / DISTINCT), or null
optional_ptr<LogicalProjection> ResultProjection(LogicalOperator &plan, idx_t columns) {
	auto *op = &plan;
	while (true) {
		if ((op->type == LogicalOperatorType::LOGICAL_ORDER_BY || op->type == LogicalOperatorType::LOGICAL_LIMIT ||
		     op->type == LogicalOperatorType::LOGICAL_DISTINCT || op->type == LogicalOperatorType::LOGICAL_TOP_N) &&
		    op->children.size() == 1) {
			op = op->children[0].get();
		} else if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op->children.size() == 2) {
			op = op->children[1].get(); // the query that reads the CTE
		} else {
			break;
		}
	}
	if (op->type != LogicalOperatorType::LOGICAL_PROJECTION || op->expressions.size() < columns) {
		return nullptr;
	}
	return &op->Cast<LogicalProjection>();
}

const Expression &WithoutCasts(const Expression &expr) {
	auto *e = &expr;
	while (BoundCastExpression::IsCast(*e)) {
		e = &BoundCastExpression::Child(e->Cast<BoundFunctionExpression>());
	}
	return *e;
}

//! A RANGE frame offset printed as Spark does once its type is known: `n PRECEDING` when the offset already has the
//! ORDER BY key's type (or the key is a DATE / TIMESTAMP), else coerced and printed signed, `(- n) FOLLOWING`.
//! The parser names it by a guess (an INT literal matches); `bound` is the text of the frame side as named.
string RangeOffsetText(const string &bound, const unique_ptr<Expression> &frame_bound, const LogicalType &order_type) {
	// the binder makes the bound `key - offset` (DuckDB's arithmetic, with its casts): the offset as written is the
	// second argument without them
	if (!frame_bound || frame_bound->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    frame_bound->Cast<BoundFunctionExpression>().GetChildren().size() != 2) {
		return bound;
	}
	auto offset_type = WithoutCasts(*frame_bound->Cast<BoundFunctionExpression>().GetChildren()[1]).GetReturnType();
	if (offset_type.id() == LogicalTypeId::VARCHAR) {
		offset_type = LogicalType::DOUBLE; // UnaryMinus casts a string offset to DOUBLE first
	}
	auto key = order_type.id();
	bool datetime_key = key == LogicalTypeId::DATE || key == LogicalTypeId::TIMESTAMP || key == LogicalTypeId::TIMESTAMP_TZ;
	// an interval offset of a number key (the dialect binds it as a day count) is coerced as Spark does: FOLLOWING
	bool interval = bound.find("INTERVAL '") != string::npos;
	bool kept = datetime_key || (!interval && offset_type == order_type);
	static const string PRECEDING = " PRECEDING", FOLLOWING = ") FOLLOWING";
	if (kept && StringUtil::StartsWith(bound, "(- ") && StringUtil::EndsWith(bound, FOLLOWING)) {
		return bound.substr(3, bound.size() - 3 - FOLLOWING.size()) + PRECEDING;
	}
	if (!kept && StringUtil::EndsWith(bound, PRECEDING) && !StringUtil::StartsWith(bound, "UNBOUNDED")) {
		return "(- " + bound.substr(0, bound.size() - PRECEDING.size()) + FOLLOWING;
	}
	return bound;
}

string RangeFrameName(const string &name, const BoundWindowExpression &window) {
	static const string RANGE = " RANGE BETWEEN ";
	auto start = name.rfind(RANGE);
	if (start == string::npos || !StringUtil::EndsWith(name, ")")) {
		return name;
	}
	auto frame = name.substr(start + RANGE.size(), name.size() - 1 - start - RANGE.size());
	auto and_at = frame.find(" AND ");
	if (and_at == string::npos || frame.find(" AND ", and_at + 1) != string::npos) {
		return name;
	}
	auto lower = frame.substr(0, and_at), upper = frame.substr(and_at + 5);
	auto &order_type = window.SQLRangeOrderType();
	if (window.WindowStart() == WindowBoundary::EXPR_PRECEDING_RANGE) {
		lower = RangeOffsetText(lower, window.StartExpr(), order_type);
	}
	if (window.WindowEnd() == WindowBoundary::EXPR_PRECEDING_RANGE) {
		upper = RangeOffsetText(upper, window.EndExpr(), order_type);
	}
	return name.substr(0, start + RANGE.size()) + lower + " AND " + upper + ")";
}

//! The lpad / rpad calls under `expr` (bound as lpad_impl / rpad_impl), and how many pad with the zero byte the
//! dialect's default pad gives a binary value
void CountPads(const Expression &expr, idx_t &pads, idx_t &zero_byte, idx_t depth = 0) {
	if (depth > 128) {
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &func = expr.Cast<BoundFunctionExpression>();
		auto name = func.Function().GetName().GetIdentifierName();
		if ((name == "lpad_impl" || name == "rpad_impl") && func.GetChildren().size() == 3) {
			pads++;
			auto &pad = *func.GetChildren()[2];
			if (pad.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				auto &value = pad.Cast<BoundConstantExpression>().GetValue();
				if (value.type().id() == LogicalTypeId::BLOB && !value.IsNull() && value.GetValueUnsafe<string_t>().GetSize() == 1 &&
				    value.GetValueUnsafe<string_t>().GetData()[0] == '\0') {
					zero_byte++;
				}
			}
		}
	}
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { CountPads(child, pads, zero_byte, depth + 1); });
}

//! The window expression a column of `op`'s input refers to (a LogicalWindow's output), or null
const BoundWindowExpression *WindowOfColumn(LogicalOperator &op, const ColumnBinding &binding, idx_t depth = 0) {
	if (depth > 64) {
		return nullptr;
	}
	for (auto &child : op.children) {
		if (child->type == LogicalOperatorType::LOGICAL_WINDOW) {
			auto &window = child->Cast<LogicalWindow>();
			if (window.window_index == binding.table_index && binding.column_index < window.expressions.size() &&
			    window.expressions[binding.column_index]->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
				return &window.expressions[binding.column_index]->Cast<BoundWindowExpression>();
			}
		}
		if (auto found = WindowOfColumn(*child, binding, depth + 1)) {
			return found;
		}
	}
	return nullptr;
}

//! TIMESTAMP '<text>' as Spark names it: the literal's instant (its own zone or offset, else the wall time in the
//! session zone, moved out of a DST gap) shown as a wall time of the session zone. ICU's casts do both.
string ResolveZonedTimestampNames(ClientContext &context, const string &name) {
	static const string OPEN = "TIMESTAMP '";
	string result;
	idx_t pos = 0;
	while (true) {
		auto start = name.find(OPEN, pos);
		auto end = start == string::npos ? string::npos : name.find('\'', start + OPEN.size());
		if (end == string::npos) {
			result += name.substr(pos);
			return result;
		}
		auto text = name.substr(start + OPEN.size(), end - start - OPEN.size());
		result += name.substr(pos, start - pos);
		optional<Value> wall;
		if (SparkIsZonedTimestampLiteral(context, text)) {
			try {
				auto instant = Value(text).TryCastAs(context, LogicalType::TIMESTAMP_TZ);
				if (instant && !instant->IsNull()) {
					// a wall time that occurs twice (a DST overlap): Spark (java.time) takes the earlier offset, ICU
					// the later. The earlier instance is the wall time an hour before, converted, plus that hour.
					timestamp_t parsed;
					bool has_offset = false;
					string_t zone("", 0);
					if (Timestamp::TryConvertTimestampTZ(text.c_str(), text.size(), parsed, false, has_offset, zone) ==
					        TimestampCastResult::SUCCESS &&
					    !has_offset) {
						auto zone_text = zone.GetString();
						// the instant ICU gives the wall time `delta` earlier, plus delta
						auto shifted_instant = [&](int64_t delta, int64_t &out) {
							auto shifted = Timestamp::ToString(timestamp_t(parsed.value - delta)) +
							               (zone_text.empty() ? "" : " " + zone_text);
							auto before = Value(shifted).TryCastAs(context, LogicalType::TIMESTAMP_TZ);
							if (!before || before->IsNull()) {
								return false;
							}
							out = before->GetValue<timestamp_tz_t>().value + delta;
							return true;
						};
						auto later = instant->GetValue<timestamp_tz_t>().value;
						int64_t candidate, check;
						// a transition within the hour before the wall time shifts by delta = later - candidate; the
						// wall time is in the overlap (it also occurs before the transition) when the wall time delta
						// earlier does not lead back to ICU's instant (after the overlap it does)
						if (shifted_instant(Interval::MICROS_PER_HOUR, candidate) && candidate < later &&
						    shifted_instant(later - candidate, check) && check != later) {
							instant = Value::TIMESTAMPTZ(timestamp_tz_t(later - (later - candidate)));
						}
					}
					wall = instant->TryCastAs(context, LogicalType::TIMESTAMP);
				}
			} catch (std::exception &) {
				wall = optional<Value>(); // a cast that cannot be bound (disable_timestamptz_casts): the name as parsed
			}
		}
		if (wall && !wall->IsNull()) {
			result += OPEN + SparkScalarString(*wall) + "'";
		} else {
			result += name.substr(start, end - start + 1);
		}
		pos = end + 1;
	}
}

//! The base-table column a result column reads (through projections only), or empty
string TracedTableColumnName(LogicalOperator &plan, const ColumnBinding &binding, bool &unknown, idx_t depth = 0) {
	if (depth > 64) {
		unknown = true;
		return string();
	}
	LogicalOperator *found = nullptr;
	std::function<void(LogicalOperator &)> find = [&](LogicalOperator &op) {
		if (found) {
			return;
		}
		auto indexes = op.GetTableIndex();
		for (auto &index : indexes) {
			if (index == binding.table_index) {
				found = &op;
				return;
			}
		}
		for (auto &child : op.children) {
			find(*child);
		}
	};
	find(plan);
	if (!found) {
		unknown = true; // a correlated subquery's plan, not attached yet
		return string();
	}
	switch (found->type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_GET:
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_RECURSIVE_CTE:
	case LogicalOperatorType::LOGICAL_PIVOT:
	case LogicalOperatorType::LOGICAL_UNNEST:
		unknown = true; // a group or a set operation of columns that may be a table's
		return string();
	default:
		return string(); // VALUES, a CTE reference, a table function: names the statement text spells
	}
	idx_t column = binding.column_index;
	if (found->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = found->Cast<LogicalProjection>();
		if (column >= projection.expressions.size()) {
			return string();
		}
		auto &expr = WithoutCasts(*projection.expressions[column]);
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return string();
		}
		return TracedTableColumnName(plan, expr.Cast<BoundColumnRefExpression>().Binding(), unknown, depth + 1);
	}
	auto &get = found->Cast<LogicalGet>();
	auto &ids = get.GetColumnIds();
	if (column >= ids.size() || ids[column].IsRowIdColumn() || ids[column].GetPrimaryIndex() >= get.names.size()) {
		return string();
	}
	return get.names[ids[column].GetPrimaryIndex()].GetIdentifierName();
}

//! Spark keeps duplicate column names through a subquery or CTE (SELECT * FROM (SELECT a, a ...) is a, a; a reference
//! is ambiguous); DuckDB's BindContext::AliasColumnNames renames the later ones `a_1`, `a_2`. A result name `stem_<n>`
//! is DuckDB's when an earlier result column is `stem`, the query text never spells `stem_<n>`, and the column is not a
//! table's column of that name: it gets the name back (only the result's names; the binding keeps its unique names).
void UndoDuplicateNameSuffixes(ClientContext &context, BoundStatement &statement, LogicalProjection *projection) {
	if (statement.plan->type == LogicalOperatorType::LOGICAL_EXECUTE ||
	    statement.plan->type == LogicalOperatorType::LOGICAL_PREPARE || !projection) {
		// the prepared statement's names were settled when it was bound; without a result projection (a set
		// operation) the columns cannot be traced, so the names stay
		return;
	}
	// the text without string literals and comments (a name spelled there is not a written column name)
	string lower_query;
	{
		auto text = StringUtil::Lower(SparkStatementTextState::Get(context).text);
		for (idx_t i = 0; i < text.size(); i++) {
			if (text[i] == '\'') {
				for (i++; i < text.size(); i++) {
					if (text[i] == '\'' && i + 1 < text.size() && text[i + 1] == '\'') {
						i++;
					} else if (text[i] == '\'') {
						break;
					}
				}
				lower_query += ' ';
			} else if (text[i] == '-' && i + 1 < text.size() && text[i + 1] == '-') {
				while (i < text.size() && text[i] != '\n') {
					i++;
				}
				lower_query += ' ';
			} else if (text[i] == '/' && i + 1 < text.size() && text[i + 1] == '*') {
				auto end = text.find("*/", i + 2);
				i = end == string::npos ? text.size() : end + 1;
				lower_query += ' ';
			} else {
				lower_query += text[i];
			}
		}
	}
	if (lower_query.empty()) {
		return; // the statement's text is unknown: every name could be written
	}
	auto spelled = [&](const string &name) {
		auto lower = StringUtil::Lower(name);
		for (auto pos = lower_query.find(lower); pos != string::npos; pos = lower_query.find(lower, pos + 1)) {
			auto before = pos == 0 ? ' ' : lower_query[pos - 1];
			auto after = pos + lower.size() >= lower_query.size() ? ' ' : lower_query[pos + lower.size()];
			auto word = [](char c) {
				return StringUtil::CharacterIsAlphaNumeric(c) || c == '_' || static_cast<unsigned char>(c) >= 0x80;
			};
			if (!word(before) && !word(after)) {
				return true;
			}
		}
		return false;
	};
	vector<string> original;
	for (auto &name : statement.names) {
		original.push_back(name.GetIdentifierName());
	}
	for (idx_t i = 0; i < original.size(); i++) {
		auto &name = original[i];
		auto underscore = name.rfind('_');
		if (underscore == string::npos || underscore == 0 || underscore + 1 >= name.size() ||
		    name.find_first_not_of("0123456789", underscore + 1) != string::npos || name[underscore + 1] == '0') {
			continue;
		}
		auto stem = name.substr(0, underscore);
		bool earlier = false;
		for (idx_t j = 0; j < i && !earlier; j++) {
			earlier = StringUtil::CIEquals(original[j], stem);
		}
		if (!earlier || spelled(name)) {
			continue;
		}
		if (projection && i < projection->expressions.size()) {
			auto &expr = WithoutCasts(*projection->expressions[i]);
			if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				bool unknown = false;
				auto traced =
				    TracedTableColumnName(*statement.plan, expr.Cast<BoundColumnRefExpression>().Binding(), unknown);
				if (unknown || StringUtil::CIEquals(traced, name)) {
					continue; // a column whose origin is not a projection or a table (an aggregate, a set operation)
				}
			}
		}
		statement.names[i] = Identifier(stem);
	}
}

//! Generated column names that depend on what binding finds (the parser names the statement before any types are
//! known): a RANGE frame's offset against the ORDER BY key's type; a bare CURRENT_DATE / CURRENT_TIMESTAMP /
//! CURRENT_USER / USER that resolved to the function, not a column. Only the result's names change, not the plan.
void SparkResultNames(ClientContext &context, BoundStatement &statement) {
	if (!statement.plan || statement.names.empty()) {
		return;
	}
	// Spark's empty name: the placeholder the tokenizer and the name builder use (DuckDB keeps a result name as given),
	// also as DuckDB deduplicated it in a derived table (__spark_empty_name_1)
	for (auto &name : statement.names) {
		auto &text = name.GetIdentifierName();
		auto prefix = string(SPARK_EMPTY_NAME) + "_";
		if (text == SPARK_EMPTY_NAME ||
		    (StringUtil::StartsWith(text, prefix) && text.size() > prefix.size() &&
		     text.find_first_not_of("0123456789", prefix.size()) == string::npos)) {
			name = Identifier(string());
		}
	}
	// a function over a quoted regex column name: the columns it expanded to (spark_grammar.cpp); needs no projection
	// (the first branch of a set operation names it)
	for (auto &name : statement.names) {
		if (name.GetIdentifierName().find("__regexcols_") != string::npos) {
			name = Identifier(SparkResolveRegexColumnNames(name.GetIdentifierName()));
		}
	}

	auto projection = ResultProjection(*statement.plan, statement.names.size());
	UndoDuplicateNameSuffixes(context, statement, projection.get());
	if (!projection) {
		return;
	}
	static const unordered_map<string, string> BARE = {{"current_date", "current_date()"},
	                                                    {"current_timestamp", "current_timestamp()"},
	                                                    {"current_user", "current_user()"},
	                                                    {"user", "current_user()"}};
	for (idx_t i = 0; i < statement.names.size(); i++) {
		auto &expr = WithoutCasts(*projection->expressions[i]);
		auto name = statement.names[i].GetIdentifierName();
		if (name.find("__regexcols_") != string::npos) {
			continue; // resolved above
		}
		const BoundWindowExpression *window = nullptr;
		if (name.find(" RANGE BETWEEN ") != string::npos) {
			// (a RANGE frame whose bound can wrap is CASE WHEN range_frame_empty(...) THEN ... ELSE <window> END)
			auto *target = &expr;
			if (target->GetExpressionClass() == ExpressionClass::BOUND_CASE) {
				auto &case_expr = target->Cast<BoundCaseExpression>();
				if (case_expr.CaseChecks().size() == 1) {
					target = &WithoutCasts(case_expr.Else());
				}
			}
			window = target->GetExpressionClass() == ExpressionClass::BOUND_WINDOW
			             ? &target->Cast<BoundWindowExpression>()
			             : target->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF
			                   ? WindowOfColumn(*projection, target->Cast<BoundColumnRefExpression>().Binding())
			                   : nullptr;
		}
		if (window) {
			auto fixed = RangeFrameName(name, *window);
			if (fixed != name) {
				statement.names[i] = Identifier(fixed);
			}
			continue;
		}
		// lpad(b, n) of a binary column: the default pad is X'00' (the parser named it with a space)
		if (name.find(",  )") != string::npos && name.find(",  )") == name.rfind(",  )")) {
			idx_t pads = 0, zero_byte = 0;
			CountPads(expr, pads, zero_byte);
			if (pads == 1 && zero_byte == 1) {
				name.replace(name.find(",  )"), 4, ", X'00')");
				statement.names[i] = Identifier(name);
				continue;
			}
		}
		// IDENTIFIER('m').k of a map column (named `m.k` by the parser, which does not know the type): Spark extracts
		// the key, m[k]
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &args = expr.Cast<BoundFunctionExpression>().GetChildren();
			if (args.size() == 2 && WithoutCasts(*args[0]).GetReturnType().id() == LogicalTypeId::MAP &&
			    args[1]->IsFoldable()) {
				auto key = ExpressionExecutor::EvaluateScalar(context, *args[1]);
				auto dot = name.rfind('.');
				if (!key.IsNull() && dot != string::npos && dot > 0 && name.substr(dot + 1) == key.ToString()) {
					statement.names[i] = Identifier(name.substr(0, dot) + "[" + key.ToString() + "]");
					continue;
				}
			}
		}
		// a DATE plus or minus a day interval is DateAdd(date, ExtractANSIIntervalDays(i)) (the parser knows the type
		// of a DATE literal only)
		bool computed = expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF; // not a stored column's name
		if (computed && name.find("TIMESTAMP '") != string::npos && SparkHasZonedTimestampLiterals(context)) {
			auto resolved = ResolveZonedTimestampNames(context, name);
			if (resolved != name) {
				statement.names[i] = Identifier(resolved);
				name = resolved;
			}
		}
		if (computed && projection->expressions[i]->GetReturnType().id() == LogicalTypeId::DATE) {
			auto plus = name.rfind(" + INTERVAL '"), minus = name.rfind(" - INTERVAL '");
			auto at = plus == string::npos ? minus : minus == string::npos ? plus : MaxValue(plus, minus);
			if (at != string::npos && at > 0 && StringUtil::EndsWith(name, "' DAY")) {
				auto left = name.substr(0, at), interval = name.substr(at + 3);
				// INTERVAL 'n' DAY: one quoted value, and a left operand that is not itself datetime + interval
				if (interval.find('\'', 10) == interval.size() - 5 && left.find(" INTERVAL ") == string::npos) {
					auto days = "extractansiintervaldays(" + interval + ")";
					statement.names[i] = Identifier("date_add(" + left + ", " + (at == plus ? days : "(- " + days + ")") + ")");
					continue;
				}
			}
		}
		// a datetime plus or minus an interval column: TimeAdd / DateAddInterval print `d + i` without parentheses
		// (the parser parenthesizes an arithmetic of columns it cannot type)
		auto result_type = projection->expressions[i]->GetReturnType().id();
		// (a string next to a day-time interval gives the string of TimeAdd / DatetimeSub, printed the same)
		if (computed && (result_type == LogicalTypeId::TIMESTAMP || result_type == LogicalTypeId::DATE ||
		                 result_type == LogicalTypeId::TIMESTAMP_TZ || result_type == LogicalTypeId::VARCHAR) &&
		    name.size() > 2 && name.front() == '(' && name.back() == ')' && expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &func = expr.Cast<BoundFunctionExpression>();
			bool interval_operand = false;
			for (auto &child : func.GetChildren()) {
				interval_operand = interval_operand || WithoutCasts(*child).GetReturnType().id() == LogicalTypeId::INTERVAL;
			}
			if (result_type == LogicalTypeId::VARCHAR) {
				// the string of the sum (ToSparkString over TimeAdd, in a session zone through timezone()): the
				// interval is an operand of a two-argument call a few levels down
				interval_operand = false;
				// (a bounded walk: the string kernels nest CASE expressions around the sum)
				idx_t visited = 0;
				std::function<void(const Expression &)> find_sum = [&](const Expression &node) {
					if (interval_operand || ++visited > 4096) {
						return;
					}
					if (node.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
						auto &children = node.Cast<BoundFunctionExpression>().GetChildren();
						for (auto &child : children) {
							if (children.size() == 2 && WithoutCasts(*child).GetReturnType().id() == LogicalTypeId::INTERVAL) {
								interval_operand = true;
								return;
							}
						}
					}
					ExpressionIterator::EnumerateChildren(node, [&](const Expression &child) { find_sum(child); });
				};
				find_sum(expr);
			}
			auto inner = name.substr(1, name.size() - 2);
			idx_t depth = 0, operators = 0;
			for (idx_t k = 0; k < inner.size(); k++) {
				depth += inner[k] == '(';
				depth -= inner[k] == ')' && depth > 0;
				if (depth == 0 && k + 3 <= inner.size() && (inner.compare(k, 3, " + ") == 0 || inner.compare(k, 3, " - ") == 0)) {
					operators++;
				}
			}
			if (interval_operand && (func.GetChildren().size() == 2 || result_type == LogicalTypeId::VARCHAR) &&
			    operators == 1 && depth == 0) {
				statement.names[i] = Identifier(inner);
				continue;
			}
		}
		// count(t.*) (spark.sql.legacy.allowStarWithSingleTableIdentifierInCount): the columns are known once bound,
		// named by DuckDB as count("system".spark.all_not_null(t.x, t.y)); Spark's name is count(x, y)
		// count(DISTINCT t.*) is count(DISTINCT CASE WHEN all_not_null(t.x, t.y) THEN struct_pack(t.x, t.y) ... END)
		static const string COUNTED = "count(\"system\".spark.all_not_null(";
		static const string COUNTED_DISTINCT = "count(DISTINCT CASE  WHEN (\"system\".spark.all_not_null(";
		bool distinct_count = StringUtil::StartsWith(name, COUNTED_DISTINCT);
		if (distinct_count || StringUtil::StartsWith(name, COUNTED)) {
			auto start = distinct_count ? COUNTED_DISTINCT.size() : COUNTED.size();
			auto close = name.find(')', start);
			// the end of the count(...) call: its matching parenthesis
			idx_t end = string::npos;
			int64_t depth = 0;
			for (idx_t k = 5; k < name.size(); k++) {
				depth += name[k] == '(';
				depth -= name[k] == ')';
				if (depth == 0) {
					end = k;
					break;
				}
			}
			if (close != string::npos && end != string::npos &&
			    (distinct_count || (close + 1 < name.size() && name[close + 1] == ')'))) {
				auto columns = StringUtil::Split(name.substr(start, close - start), ", ");
				string text;
				for (auto &column : columns) {
					auto dot = column.rfind('.');
					auto part = dot == string::npos ? column : column.substr(dot + 1);
					if (part.size() >= 2 && part.front() == '"' && part.back() == '"') {
						part = part.substr(1, part.size() - 2);
					}
					text += (text.empty() ? "" : ", ") + part;
				}
				auto suffix = name.substr(end + 1);
				if (suffix == " OVER ()") {
					// a window without ORDER BY: Spark prints the frame it uses
					suffix = " OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
				}
				statement.names[i] =
				    Identifier(string("count(") + (distinct_count ? "DISTINCT " : "") + text + ")" + suffix);
				continue;
			}
		}
		// the word as written (CURRENT_DATE, current_date): DuckDB keeps its case as the item's name
		auto bare = BARE.find(StringUtil::Lower(name));
		if (bare != BARE.end() && expr.GetAlias().empty() &&
		    (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION ||
		     expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT)) {
			statement.names[i] = Identifier(bare->second);
		}
	}
}

void SparkPostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	if (auto state = input.context.registered_state->Get<SparkErrorClassState>("spark_error_classes")) {
		state->ansi_string_combine = false; // for the statement just bound (SparkSetAnsiStringCombine)
	}
	auto &dialect = ClientConfig::GetConfig(input.context).current_dialect;
	if (statement.plan && dialect.has_value() && (*dialect == "spark" || *dialect == "spark_strict")) {
		Builder b(input.context);
		if (statement.plan->type != LogicalOperatorType::LOGICAL_UPDATE &&
		    statement.plan->type != LogicalOperatorType::LOGICAL_DELETE) {
			// (UPDATE and DELETE are DuckDB statements here: Spark 3.5 has none for session-catalog tables)
			CheckSubqueryCorrelationsPlan(*statement.plan);
		}
		CheckPostBindPlan(b, *statement.plan, *dialect == "spark_strict", AnsiEnabled(input.context));
		if (!AnsiEnabled(input.context) && !HasInsert(*statement.plan)) {
			// (an INSERT's casts of its values to the columns are store assignment, StoreAssignPlan's)
			SparkDecimalNarrowingPlan(input.context, *statement.plan);
		}
		if (!HasInsert(*statement.plan)) {
			// when the statement is bound, as Spark's analyzer; an INSERT after its store assignment (SparkPreOptimize)
			RejectedAliasCastPlan(*statement.plan);
		}
		CheckOrderabilityPlan(*statement.plan, *dialect == "spark_strict");
		// an invalid DATE / TIMESTAMP literal is INVALID_TYPED_LITERAL when the query is analyzed (Spark's parser raises
		// it); the pre-optimizer pass below finds the literals already folded
		TypedLiteralPlan(b, *statement.plan);
		IntervalSources sources;
		CollectIntervalSources(*statement.plan, sources);
		for (auto &entry : sources.set_operations) {
			IntervalSetOperationCheck(b, *entry.second, sources);
		}
		// a cast of a year-month interval to a day-time range (or back) is rejected when the statement is bound, as
		// Spark's analyzer does (SparkPreOptimize checks again after its rewrites)
		IntervalRangeCastPlan(b, *statement.plan, sources);
		SparkResultNames(input.context, statement);
	}
	// the matches of quoted regex column names noted while this statement was bound (only its names read them)
	SparkClearRegexColumnMatches();
}

void PropagateInstants(Builder &b, LogicalOperator &plan);

//! one_row_value(e) -> e (an inlined one-row subquery, spark_semantics.cpp). The marker only keeps binders from
//! treating the value as a literal or foldable, like Spark's analyzer; Spark's optimizer then folds it, so it leaves the
//! plan before DuckDB's optimizers run (constant folding, filter pushdown, CSE, statistics).
void StripOneRowValues(unique_ptr<Expression> &expr) {
	if (expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &func = expr->Cast<BoundFunctionExpression>();
		if (func.Function().GetName().GetIdentifierName() == "one_row_value" && func.GetChildren().size() == 1) {
			auto alias = expr->GetAlias();
			auto child = std::move(func.GetChildrenMutable()[0]);
			if (!alias.empty()) {
				child->SetAlias(alias);
			}
			expr = std::move(child);
			StripOneRowValues(expr);
			return;
		}
	}
	ExpressionIterator::EnumerateChildren(*expr, [](unique_ptr<Expression> &child) { StripOneRowValues(child); });
}

void StripOneRowValuesPlan(LogicalOperator &op) {
	LogicalOperatorVisitor::EnumerateExpressions(op, [](unique_ptr<Expression> *expr) { StripOneRowValues(*expr); });
	for (auto &child : op.children) {
		StripOneRowValuesPlan(*child);
	}
}

//! collect_set: DISTINCT has no effect in Spark (EliminateDistinct), so it is chosen for speed. An ungrouped
//! collect_set lets DuckDB's parallel DISTINCT remove duplicates first (the aggregate then sees distinct values); a
//! grouped one keeps no DISTINCT (its own set is faster per group). An INTERVAL anywhere in the type never takes
//! DISTINCT: DuckDB's equality equates one month and thirty days, Spark's does not.
void CollectSetDistinctPlan(LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggregate = op.Cast<LogicalAggregate>();
		bool ungrouped = aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
		for (auto &expr : aggregate.expressions) {
			if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				continue;
			}
			auto &aggr = expr->Cast<BoundAggregateExpression>();
			if (aggr.Function().GetName().GetIdentifierName() != "collect_set" || aggr.GetChildren().size() != 1) {
				continue;
			}
			auto &type = aggr.GetChildren()[0]->GetReturnType();
			bool distinct = ungrouped && !TypeVisitor::Contains(type, LogicalTypeId::INTERVAL) &&
			                !TypeVisitor::Contains(type, LogicalTypeId::MAP);
			aggr.GetAggregateTypeMutable() = distinct ? AggregateType::DISTINCT : AggregateType::NON_DISTINCT;
			if (distinct && !aggr.GetFilter()) {
				SparkCollectSetDistinctInput(aggr.FunctionMutable(), aggr.GetChildren()[0]->GetReturnType());
			}
		}
	}
	for (auto &child : op.children) {
		CollectSetDistinctPlan(*child);
	}
}

//! Errors Spark's physical planning or execution raises without an error class, whatever spark.sql.ansi.enabled says:
//! a DISTINCT aggregate over a MAP ("grouping/join/window partition keys cannot be map type", raised when the plan is
//! made) and lag / lead with a NULL offset (its frame factory has no case for it: "Unsupported factory", raised when
//! the window runs)
//! The operator produces at most one row (Spark's maxRows <= 1: a one-row VALUES, an ungrouped aggregate, a projection or
//! filter of one)
bool AtMostOneRow(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		return op.Cast<LogicalExpressionGet>().expressions.size() <= 1;
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		return true;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		return op.children.size() == 1 && AtMostOneRow(*op.children[0]);
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return op.Cast<LogicalAggregate>().groups.empty();
	default:
		return false;
	}
}

void PlanningErrors(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		PlanningErrors(context, *child);
	}
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				continue;
			}
			auto &aggregate = expr->Cast<BoundAggregateExpression>();
			// over at most one row Spark's optimizer (OptimizeOneRowPlan) removes the aggregate before planning it
			if (!aggregate.IsDistinct() || (op.children.size() == 1 && AtMostOneRow(*op.children[0]))) {
				continue;
			}
			if (aggregate.Function().GetName() == "list" || aggregate.Function().GetName() == "collect_set") {
				// collect_set (spark_aggregates.cpp): Spark rejects a MAP there at analysis (spark_strict's own
				// check); the lenient dialect keeps DuckDB's result
				continue;
			}
			for (auto &arg : aggregate.GetChildren()) {
				if (spark::SparkHasMapType(arg->GetReturnType())) {
					throw InvalidInputException("java.lang.IllegalStateException: grouping/join/window partition keys "
					                            "cannot be map type.");
				}
			}
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_WINDOW) {
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionType() != ExpressionType::WINDOW_LAG &&
			    expr->GetExpressionType() != ExpressionType::WINDOW_LEAD) {
				continue;
			}
			auto &window = expr->Cast<BoundWindowExpression>();
			if (window.GetChildren().size() < 2 || !window.GetChildren()[1]->IsFoldable()) {
				continue;
			}
			Value offset;
			if (ExpressionExecutor::TryEvaluateScalar(context, *window.GetChildren()[1], offset) && offset.IsNull()) {
				// raised when the window processes a row (no rows: no error), as Spark's window frame factory does
				Builder b(context);
				auto type = window.GetChildren()[1]->GetReturnType();
				window.GetChildrenMutable()[1] = b.Cast(
				    b.Call("error", make_uniq<BoundConstantExpression>(
				                        Value("java.lang.IllegalStateException: Unsupported factory: "
				                              "(FRAME_LESS_OFFSET,RowFrame,null,null,List())"))),
				    type);
			}
		}
	}
}

//! The table indexes any column reference of the plan reads
void CollectReferencedTables(LogicalOperator &op, unordered_set<idx_t> &tables) {
	std::function<void(Expression &)> visit = [&](Expression &e) {
		if (e.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			tables.insert(e.Cast<BoundColumnRefExpression>().Binding().table_index.index);
		}
		ExpressionIterator::EnumerateChildren(e, visit);
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { visit(**expr); });
	for (auto &child : op.children) {
		CollectReferencedTables(*child, tables);
	}
}

//! Spark's ColumnPruning drops the columns of a UNION ALL that nothing reads, with the casts its inputs apply to
//! them (WidenSetOperationTypes): `SELECT count(*) FROM (SELECT 'abc' UNION ALL SELECT 1)` is 2 under ANSI, and a
//! folded typeof(v) reads no value either. DuckDB keeps a union's first column (RemoveUnusedColumns), so the cast of
//! 'abc' to BIGINT fails. Where a UNION ALL's output is read only through FILTER / ORDER BY / LIMIT / WINDOW by a
//! projection or an aggregate, and no column reference reads it, the fallible expressions of its inputs' projections
//! become NULLs of their type (their values are never read).
void UnusedUnionColumnsPlan(LogicalOperator &op, const unordered_set<idx_t> &referenced, bool consumed) {
	bool child_consumed = false;
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		child_consumed = true;
		break;
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_WINDOW:
		child_consumed = consumed;
		break;
	case LogicalOperatorType::LOGICAL_UNION: {
		auto &setop = op.Cast<LogicalSetOperation>();
		bool unused = consumed && setop.setop_all && !referenced.count(setop.table_index.index);
		if (unused) {
			for (auto &child : op.children) {
				if (child->type != LogicalOperatorType::LOGICAL_PROJECTION) {
					continue;
				}
				for (auto &expr : child->expressions) {
					if (expr->CanThrow() && !expr->IsVolatile()) {
						auto alias = expr->GetAlias();
						expr = make_uniq<BoundConstantExpression>(Value(expr->GetReturnType()));
						expr->SetAlias(alias);
					}
				}
			}
		}
		// an input union's columns are read by this one, positionally
		child_consumed = unused;
		break;
	}
	default:
		break;
	}
	for (auto &child : op.children) {
		UnusedUnionColumnsPlan(*child, referenced, child_consumed);
	}
}

[[noreturn]] void ThrowCartesianProduct(const string &join_type) {
	throw BinderException("[_LEGACY_ERROR_TEMP_1211] Detected implicit cartesian product for %s join between logical "
	                      "plans. Join condition is missing or trivial. Either: use the CROSS JOIN syntax to allow "
	                      "cartesian products between these relations, or: enable implicit cartesian products by "
	                      "setting the configuration variable spark.sql.crossJoin.enabled=true.",
	                      join_type);
}

void CartesianProductErrorKernel(DataChunk &args, ExpressionState &, Vector &) {
	ThrowCartesianProduct(args.data[0].GetValue(0).ToString());
}

//! spark.sql.crossJoin.enabled=false (Spark's CheckCartesianProducts, an optimizer rule: raised when the query runs,
//! read from the session then, also for a view): the marker the pre-bind pass put on a SELECT with a cartesian product
void CartesianProductErrorPlan(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		CartesianProductErrorPlan(context, *child);
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](ExprP *expr) {
		std::function<void(Expression &)> visit = [&](Expression &e) {
			if (e.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
				auto &func = e.Cast<BoundFunctionExpression>();
				if (func.Function().GetName().GetIdentifierName() == "cartesian_product_error" &&
				    !func.GetChildren().empty() && func.GetChildren()[0]->IsFoldable()) {
					ThrowCartesianProduct(ExpressionExecutor::EvaluateScalar(context, *func.GetChildren()[0]).ToString());
				}
			}
			ExpressionIterator::EnumerateChildren(e, visit);
		};
		visit(**expr);
	});
}

//! typeof(v) of a struct column, kept as a function until TypeOfThroughUnionPlan (BindTypeOf)
static constexpr const char *TYPEOF_UNION_MARKER = "spark_typeof_union@@";

//! The analyzed type name a typeof marker stands for, or false when expr is no marker
static bool TypeOfUnionMarker(const Expression &expr, string &name) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	auto &bind_info = function.BindInfo();
	if (function.Function().GetName().GetIdentifierName() != "spark_kernel" || !bind_info) {
		return false;
	}
	auto &key = bind_info->Cast<SparkKernelData>().key;
	if (!StringUtil::StartsWith(key, TYPEOF_UNION_MARKER) || function.GetChildren().size() != 1) {
		return false;
	}
	// the marker's argument is the unchanged column: its type gives the name (a field name may hold any character)
	name = SparkTypeName(function.GetChildren()[0]->GetReturnType());
	return true;
}

//! The input's own value of a column a UNION ALL input projects, where the union only renames its struct fields: the
//! positional struct rebuild CASE WHEN x IS NULL THEN NULL ELSE row(x.1, x.2, ...) END. Spark's analyzer adds the
//! widening casts inside each input (WidenSetOperationTypes) before the projection is pushed, so a cast stays.
static const Expression &UnionInputValue(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CASE) {
		auto &checks = expr.Cast<BoundCaseExpression>().CaseChecks();
		if (checks.size() == 1 && checks[0].when_expr->GetExpressionType() == ExpressionType::OPERATOR_IS_NULL) {
			auto &is_null = checks[0].when_expr->Cast<BoundOperatorExpression>();
			if (is_null.GetChildren().size() == 1) {
				// only a renaming: the same field types in the same order
				auto &inner = is_null.GetChildren()[0]->GetReturnType();
				auto &outer = expr.GetReturnType();
				bool renamed = inner.id() == LogicalTypeId::STRUCT && outer.id() == LogicalTypeId::STRUCT &&
				               StructType::GetChildCount(inner) == StructType::GetChildCount(outer);
				for (idx_t i = 0; renamed && i < StructType::GetChildCount(inner); i++) {
					renamed = StructType::GetChildType(inner, i) == StructType::GetChildType(outer, i);
				}
				if (renamed) {
					return *is_null.GetChildren()[0];
				}
			}
		}
	}
	return expr;
}

//! The Spark type names of `column` in every projection under a tree of UNION ALLs (false for another shape)
static bool UnionInputTypeNames(LogicalOperator &op, idx_t column, vector<string> &names) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		if (column >= op.expressions.size()) {
			return false;
		}
		names.push_back(SparkTypeName(UnionInputValue(*op.expressions[column]).GetReturnType()));
		return true;
	}
	if (op.type != LogicalOperatorType::LOGICAL_UNION || !op.Cast<LogicalSetOperation>().setop_all) {
		return false;
	}
	for (auto &child : op.children) {
		if (!UnionInputTypeNames(*child, column, names)) {
			return false;
		}
	}
	return true;
}

//! Append the type names (in UnionInputTypeNames' order) as a new last column of every projection and union
static void AddUnionTypeNameColumn(LogicalOperator &op, const vector<string> &names, idx_t &next) {
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		op.expressions.push_back(make_uniq<BoundConstantExpression>(Value(names[next++])));
	} else {
		for (auto &child : op.children) {
			AddUnionTypeNameColumn(*child, names, next);
		}
		op.Cast<LogicalSetOperation>().column_count++;
	}
	op.ResolveOperatorTypes();
}

//! Spark's PushProjectionThroughUnion: a projection over a UNION ALL is evaluated in each input, so typeof(v) of a
//! union column shows each input's own struct field names (the union's type has the first input's). typeof(v) of
//! such a column becomes a new union column, the type name of v in each input before its conversion to the union's
//! type; any other typeof marker becomes its constant.
void TypeOfThroughUnionPlan(LogicalOperator &op) {
	for (auto &child : op.children) {
		TypeOfThroughUnionPlan(*child);
	}
	optional_ptr<LogicalSetOperation> setop;
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1 &&
	    op.children[0]->type == LogicalOperatorType::LOGICAL_UNION &&
	    op.children[0]->Cast<LogicalSetOperation>().setop_all) {
		setop = op.children[0]->Cast<LogicalSetOperation>();
	}
	std::function<void(unique_ptr<Expression> &)> visit = [&](unique_ptr<Expression> &expr) {
			    string name;
			    if (!TypeOfUnionMarker(*expr, name)) {
				    ExpressionIterator::EnumerateChildren(*expr, [&](unique_ptr<Expression> &child) { visit(child); });
				    return;
			    }
			    auto &argument = expr->Cast<BoundFunctionExpression>().GetChildren()[0];
			    if (setop && argument->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				    auto binding = argument->Cast<BoundColumnRefExpression>().Binding();
				    vector<string> names;
				    if (binding.table_index == setop->table_index &&
				        UnionInputTypeNames(*setop, binding.column_index.GetIndex(), names)) {
					    bool differ = false;
					    for (auto &input_name : names) {
						    differ = differ || input_name != name;
					    }
					    if (differ) {
						    auto column = setop->column_count;
						    idx_t next = 0;
						    AddUnionTypeNameColumn(*setop, names, next);
						    expr = make_uniq<BoundColumnRefExpression>(LogicalType::VARCHAR,
						                                              ColumnBinding(setop->table_index, ProjectionIndex(column)));
						    return;
					    }
				    }
			    }
			    expr = make_uniq<BoundConstantExpression>(Value(name));
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *root) { visit(*root); });
}

static void RaiseFoldErrors(ClientContext &context, Expression &expr);

//! The operands of an And / Or (or a filter's conditions, DuckDB's split WHERE), left-associative as Spark parses them
static void RaiseFoldErrorsConjunction(ClientContext &context, const vector<unique_ptr<Expression>> &operands,
                                       bool is_or) {
	bool leading = true;
	bool decided = false;
	for (auto &child : operands) {
		bool foldable = child->IsFoldable() && !child->IsVolatile() && !ContainsSubquery(*child);
		leading = leading && foldable;
		if (leading && decided) {
			continue;
		}
		RaiseFoldErrors(context, *child);
		Value value;
		if (leading && ExpressionExecutor::TryEvaluateScalar(context, *child, value) && !value.IsNull() &&
		    value.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>() == is_or) {
			decided = true;
		}
	}
}

//! Spark's ConstantFolding evaluates every foldable expression of a plan while optimizing it, rows or no rows: an
//! ANSI cast of 'bad' fails `SELECT CAST('bad' AS INT) WHERE false`, which DuckDB never evaluates. A foldable,
//! fallible part of a projection's column that something reads (ColumnPruning drops the others first) is evaluated
//! here and its error raised; the branches a conditional does not always take (CASE's THEN / ELSE and later WHENs,
//! COALESCE's later arguments) are not, as Spark does not fold them.
static void RaiseFoldErrors(ClientContext &context, Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		// And / Or (left-associative in Spark; flattened here): the leading run of foldable operands is one foldable
		// subtree, evaluated left to right up to the first operand that decides (true OR x is true without x); every
		// later operand is folded on its own (id > 5 AND CAST('x' AS INT) = 1 fails)
		RaiseFoldErrorsConjunction(context, expr.Cast<BoundConjunctionExpression>().GetChildren(),
		                           expr.GetExpressionType() == ExpressionType::CONJUNCTION_OR);
		return;
	}
	if (expr.IsFoldable() && !expr.IsVolatile() && expr.CanThrow() && !ContainsSubquery(expr)) {
		try {
			ExpressionExecutor::EvaluateScalar(context, expr);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			auto type = error.Type();
			if (type == ExceptionType::INVALID_INPUT || type == ExceptionType::CONVERSION ||
			    type == ExceptionType::OUT_OF_RANGE) {
				throw;
			}
		}
		return;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CASE) {
		auto &checks = expr.Cast<BoundCaseExpression>().CaseChecks();
		if (!checks.empty()) {
			RaiseFoldErrors(context, *checks[0].when_expr);
		}
		return;
	}
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
		auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		if (!children.empty()) {
			RaiseFoldErrors(context, *children[0]);
		}
		return;
	}
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { RaiseFoldErrors(context, child); });
}

using NeededColumns = std::set<std::pair<idx_t, idx_t>>;

static void AddReferencedColumns(Expression &expr, NeededColumns &needed) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto binding = expr.Cast<BoundColumnRefExpression>().Binding();
		needed.emplace(binding.table_index.index, binding.column_index.GetIndex());
	}
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { AddReferencedColumns(child, needed); });
}

static void AddAllColumns(LogicalOperator &op, NeededColumns &needed) {
	for (auto &binding : op.GetColumnBindings()) {
		needed.emplace(binding.table_index.index, binding.column_index.GetIndex());
	}
}

//! Top down, like ColumnPruning (and DuckDB's RemoveUnusedColumns): which columns of a projection are read. A UNION ALL
//! reads its inputs' columns by position; an operator that consumes its input positionally (INSERT, a CTE, the other
//! set operations) reads all of them; a LIMIT 0 reads nothing below it (Spark's OptimizeLimitZero runs first).
static void FoldErrorsPlan(ClientContext &context, LogicalOperator &op, NeededColumns &needed) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < op.expressions.size(); i++) {
			if (needed.count({projection.table_index.index, i})) {
				RaiseFoldErrors(context, *op.expressions[i]);
				AddReferencedColumns(*op.expressions[i], needed);
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_UNION: {
		auto &setop = op.Cast<LogicalSetOperation>();
		for (idx_t i = 0; i < setop.column_count; i++) {
			if (!setop.setop_all || needed.count({setop.table_index.index, i})) {
				for (auto &child : op.children) {
					auto bindings = child->GetColumnBindings();
					if (i < bindings.size()) {
						needed.emplace(bindings[i].table_index.index, bindings[i].column_index.GetIndex());
					}
				}
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_LIMIT: {
		auto &limit = op.Cast<LogicalLimit>();
		if (limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE && limit.limit_val.GetConstantValue() == 0) {
			return;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		// a filter's condition is always evaluated (ColumnPruning keeps it)
		RaiseFoldErrorsConjunction(context, op.expressions, false);
		break;
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_UNNEST:
		// the columns pass through by their bindings; the operator's own expressions read theirs
		break;
	default:
		for (auto &child : op.children) {
			AddAllColumns(*child, needed);
		}
		break;
	}
	if (op.type != LogicalOperatorType::LOGICAL_PROJECTION) {
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) {
			AddReferencedColumns(**expr, needed);
		});
	}
	for (auto &child : op.children) {
		FoldErrorsPlan(context, *child, needed);
	}
}

void SparkPreOptimize(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &dialect = ClientConfig::GetConfig(input.context).current_dialect;
	bool strict = dialect.has_value() && *dialect == "spark_strict";
	// spark.sql.legacy.createHiveTableByDefault=false: CREATE TABLE without USING is a data source table
	CheckHiveTableMark(*plan, strict && SparkConfBool(input.context, "spark.sql.legacy.createHiveTableByDefault"));
	if (!dialect.has_value() || (*dialect != "spark" && *dialect != "spark_strict")) {
		// the interval range types also reach DuckDB's dialect (views, the Spark functions)
		IntervalAliasCastPlan(*plan);
		NtzAliasCastPlan(input.context, *plan, false);
		StoredIntervalPlan(input.optimizer.binder, *plan);
		return;
	}
	if (!SparkConfBool(input.context, "spark.sql.crossJoin.enabled")) {
		CartesianProductErrorPlan(input.context, *plan);
	}
	CalendarDistinctPlan(*plan);
	StripOneRowValuesPlan(*plan);
	TypeOfThroughUnionPlan(*plan);
	if (plan->type != LogicalOperatorType::LOGICAL_PREPARE) {
		NeededColumns needed;
		AddAllColumns(*plan, needed);
		FoldErrorsPlan(input.context, *plan, needed);
	} else if (!plan->children.empty()) {
		// a PREPARE keeps its errors for EXECUTE, which may rebind under other settings; one whose fold would fail
		// is not kept as a plan, so every EXECUTE binds and optimizes it again (and raises there)
		auto &prepare = plan->Cast<LogicalPrepare>();
		try {
			NeededColumns needed;
			AddAllColumns(*plan->children[0], needed);
			FoldErrorsPlan(input.context, *plan->children[0], needed);
		} catch (std::exception &) {
			prepare.prepared->properties.always_require_rebind = true;
		}
	}
	CollectSetDistinctPlan(*plan);
	{
		unordered_set<idx_t> referenced;
		CollectReferencedTables(*plan, referenced);
		UnusedUnionColumnsPlan(*plan, referenced, false);
	}
	if (strict) {
		StrictInSubqueryOverAggregate(*plan);
	}
	ScalarSubqueryErrorPlan(*plan);
	PlanningErrors(input.context, *plan);
	Builder b(input.context);
	ScalarSubqueryCountPlan(b, *plan);
	UngroupedDecimalPlan(*plan, SparkAnsiEnabled(input.context));
	EmptyGroupingSetPlan(input.context, plan);
	TypedLiteralPlan(b, *plan);
	IntervalAliasCastPlan(*plan);
	bool char_as_string = SparkConfBool(input.context, "spark.sql.legacy.charVarcharAsString");
	if (!char_as_string) {
		CharComparisonPlan(input.context, *plan);
	}
	NtzAliasCastPlan(input.context, *plan, true);
	{
		IntervalSources sources;
		CollectIntervalSources(*plan, sources);
		IntervalRangeCastPlan(b, *plan, sources);
	}
	OrderKeyPlan(b, *plan);
	StoreAssignPlan(input.context, *plan);
	if (char_as_string) {
		CharVarcharAsStringPlan(*plan);
	}
	if (HasInsert(*plan)) {
		RejectedAliasCastPlan(*plan);
	}
	vector<InSubqueryMark> marks;
	CollectInSubqueryMarks(input.context, *plan, marks);
	if (!marks.empty()) {
		InSubqueryPlan(marks, *plan);
		for (auto &mark : marks) {
			if (mark.passed && !mark.consumed) {
				// the output of the plan (or of an operator that reads no expressions) is the passed mark
				*mark.passed = CoalesceMark(std::move(*mark.passed), mark, false);
			}
		}
	}
	StoredIntervalPlan(input.optimizer.binder, *plan);
	PropagateInstants(b, *plan);
}

//===----------------------------------------------------------------------===//
// Arithmetic
//===----------------------------------------------------------------------===//
//! Spark's implicit cast of a string operand in arithmetic: DOUBLE
ExprP NumericOperand(Builder &b, ExprP e) {
	auto type = Normalize(e->GetReturnType());
	if (IsString(type)) {
		return b.Cast(b.Call("trim", std::move(e)), LogicalType::DOUBLE, true);
	}
	if (IsNull(type)) {
		return b.Cast(std::move(e), LogicalType::INTEGER);
	}
	return e;
}

//! Spark's implicit cast of a function argument to a parameter type (ImplicitCastInputTypes): under ANSI a string
//! converts with ANSI semantics (CAST_INVALID_INPUT when it is malformed, abs('a')), otherwise like CAST (NULL)
ExprP SparkArgumentCast(Builder &b, ExprP e, const LogicalType &target) {
	if (AnsiEnabled(b.context) && IsString(Normalize(e->GetReturnType())) &&
	    (IsNumeric(target) || target.id() == LogicalTypeId::BOOLEAN)) {
		return AnsiCastValue(b, std::move(e), target);
	}
	return SparkCast(b, std::move(e), target);
}

//! The operand of a unary numeric function (abs, negative, positive, sign, ceil, floor): a string is a DOUBLE
ExprP UnaryNumericOperand(Builder &b, ExprP e) {
	auto type = Normalize(e->GetReturnType());
	if (IsNull(type)) {
		// Spark's NumericType defaults to DOUBLE when there is no other operand to supply the type.
		return b.Cast(std::move(e), LogicalType::DOUBLE);
	}
	if (AnsiEnabled(b.context) && IsString(type)) {
		return SparkArgumentCast(b, std::move(e), LogicalType::DOUBLE);
	}
	return NumericOperand(b, std::move(e));
}

//! Spark's implicit cast of a value to a common type: Spark's CAST semantics, and under ANSI a string that does not
//! convert is CAST_INVALID_INPUT when it is evaluated (an untaken CASE branch does not fail)
ExprP SparkImplicitCast(Builder &b, ExprP e, const LogicalType &target) {
	auto source = Normalize(e->GetReturnType());
	if (IsNtzType(target) && IsString(source)) {
		// a string to TIMESTAMP_NTZ (ANSI's common type of the two): Spark's cast to TIMESTAMP_NTZ, no zone applied
		auto result = AnsiEnabled(b.context) ? AnsiCastValue(b, std::move(e), LogicalType::TIMESTAMP, true)
		                                     : SparkCast(b, std::move(e), LogicalType::TIMESTAMP, true);
		return MarkNtz(b, std::move(result), true);
	}
	if (AnsiEnabled(b.context) && IsString(source) && IsIntegral(target)) {
		return AnsiCastValue(b, std::move(e), target); // the string must be an integer ('1.0' is malformed)
	}
	if (AnsiEnabled(b.context) && IsNestedType(source) && IsNestedType(target) && source.id() == target.id() &&
	    HasStringLeaf(source) && source != target) {
		// a nested value with strings to a common type of other leaves (array<string> with array<int> is
		// array<bigint>): the implicit Cast is an ANSI cast, leaf by leaf
		return AnsiCastValue(b, std::move(e), target);
	}
	if (AnsiEnabled(b.context) && IsString(source) && !IsString(target) && !IsNull(target)) {
		auto copy = e->Copy();
		vector<ExprP> inputs;
		inputs.push_back(std::move(copy));
		return AnsiNullCheck(b, SparkCast(b, std::move(e), target), std::move(inputs));
	}
	return SparkCast(b, std::move(e), target);
}

//! The operands of a binary arithmetic operator: strings convert like Spark's implicit cast (non-ANSI: DOUBLE; ANSI:
//! BIGINT next to an integer, DOUBLE next to a fraction, and two strings are an analysis error)
//! try_eval: inside TryEval (try_add, try_divide, ...) a string that does not convert is NULL, not an error
void NumericOperands(Builder &b, ExprP &left, ExprP &right, const char *op, bool try_eval = false) {
	auto lt = Normalize(left->GetReturnType()), rt = Normalize(right->GetReturnType());
	if (AnsiEnabled(b.context) && (IsString(lt) || IsString(rt))) {
		if (IsString(lt) && IsString(rt)) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: the binary operator requires numeric or interval operands, not two "
			                      "strings.",
			                      op);
		}
		if (IsNull(lt) || IsNull(rt)) {
			// a string next to an untyped NULL has no numeric type to take (AnsiTypeCoercion promotes the string only
			// next to a typed operand)
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: the binary operator requires the input type (\"NUMERIC\" or "
			                      "\"INTERVAL\"), not \"STRING\".",
			                      op);
		}
		auto &other = IsString(lt) ? rt : lt;
		if (IsNumeric(other)) {
			auto target = IsIntegral(other) ? LogicalType::BIGINT : LogicalType::DOUBLE;
			auto &operand = IsString(lt) ? left : right;
			operand = try_eval ? SparkCast(b, std::move(operand), target)
			                   : SparkImplicitCast(b, std::move(operand), target);
			return;
		}
		if (other.id() == LogicalTypeId::INTERVAL && (string(op) == "*" || string(op) == "/")) {
			// an interval multiplied or divided by a string: the string is the NumericType operand, a DOUBLE
			// (AnsiTypeCoercion.implicitCast of a string to NumericType)
			auto &operand = IsString(lt) ? left : right;
			operand = try_eval ? SparkCast(b, std::move(operand), LogicalType::DOUBLE)
			                   : SparkImplicitCast(b, std::move(operand), LogicalType::DOUBLE);
			return;
		}
	}
	left = NumericOperand(b, std::move(left));
	right = NumericOperand(b, std::move(right));
}

//! The operand types Spark's analyzer accepts for `/`, `%` and `div` (checked against the C3 matrix):
//! numbers and strings for `/` and `%` (an interval divided by one of them for `/`), integers and decimals for `div`
//! (or two intervals); booleans, binaries, dates, timestamps, FLOAT / DOUBLE with `div` and the rest are rejected
void StrictArithmeticOperands(ClientContext &context, const char *op, const LogicalType &left_p,
                              const LogicalType &right_p) {
	// (both dialects: the lenient dialect rejects what Spark's analyzer rejects)
	if (!InSparkDialect(context)) {
		return;
	}
	auto lt = Normalize(left_p), rt = Normalize(right_p);
	string name = op;
	auto number = [&](const LogicalType &t) {
		if (IsNull(t)) {
			return true;
		}
		if (name == "div") {
			return IsIntegral(t) || IsLargeIntegral(t) || IsDecimal(t);
		}
		return IsNumeric(t) || IsString(t);
	};
	bool ok;
	if (lt.id() == LogicalTypeId::INTERVAL) {
		ok = name == "div" ? (rt.id() == LogicalTypeId::INTERVAL || IsNull(rt)) : name == "/" && number(rt);
	} else if (rt.id() == LogicalTypeId::INTERVAL) {
		ok = name == "div" && IsNull(lt);
	} else {
		ok = number(lt) && number(rt);
		if (!ok && name == "div" && AnsiEnabled(context)) {
			// ANSI: a string next to an integer is read as a BIGINT
			ok = (IsString(lt) && (IsIntegral(rt) || IsLargeIntegral(rt))) ||
			     (IsString(rt) && (IsIntegral(lt) || IsLargeIntegral(lt)));
		}
	}
	if (!ok) {
		throw BinderException("[DATATYPE_MISMATCH] Cannot resolve \"%s\" due to data type mismatch: the operator does "
		                      "not accept the operand types (\"%s\" and \"%s\").",
		                      name, StringUtil::Upper(SparkTypeName(left_p)), StringUtil::Upper(SparkTypeName(right_p)));
	}
}

//! Spark's DecimalType.adjustPrecisionScale (allowPrecisionLoss = true)
LogicalType AdjustDecimal(int precision, int scale, bool allow_precision_loss = true) {
	if (precision <= 38) {
		return LogicalType::DECIMAL(uint8_t(precision), uint8_t(scale));
	}
	if (!allow_precision_loss) {
		// DecimalType.bounded: keep the scale, cap the precision (overflow becomes NULL)
		return LogicalType::DECIMAL(38, uint8_t(MinValue(scale, 38)));
	}
	int int_digits = precision - scale;
	int min_scale = MinValue(scale, 6);
	return LogicalType::DECIMAL(38, uint8_t(MaxValue(38 - int_digits, min_scale)));
}

//! The decimal type Spark gives an operand of a binary arithmetic operator (DecimalPrecision.nondecimalAndDecimal):
//! SMALLINT, INT and BIGINT literals get the precision of their digits (DataTypeUtils.fromLiteral) while
//! spark.sql.legacy.literal.pickMinimumPrecision is true (the default), the precision of their type otherwise; a
//! TINYINT literal (5Y) always gets DECIMAL(3,0), fromLiteral has no case for bytes
LogicalType DecimalOperandType(ClientContext &context, const Expression &expr, const LogicalType &type) {
	if (IsDecimal(type)) {
		return type;
	}
	if (type.id() == LogicalTypeId::TINYINT ||
	    !SparkConfBool(context, "spark.sql.legacy.literal.pickMinimumPrecision")) {
		return AsDecimalType(type);
	}
	// a literal: a constant, or a typed literal (1L, 1S, 1Y: a cast of a constant, see BindTypedLiteral)
	auto *constant = &expr;
	if (BoundCastExpression::IsCast(expr)) {
		constant = &BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>());
	}
	if (constant->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT && IsIntegral(type)) {
		auto &value = constant->Cast<BoundConstantExpression>().GetValue();
		if (!value.IsNull()) {
			// the magnitude in unsigned arithmetic: std::abs(INT64_MIN) overflows
			auto v = value.GetValue<int64_t>();
			auto text = to_string(v < 0 ? 0 - uint64_t(v) : uint64_t(v));
			return LogicalType::DECIMAL(uint8_t(MaxValue<idx_t>(text.size(), 1)), 0);
		}
	}
	return AsDecimalType(type);
}

//! An untyped NULL next to a decimal takes the decimal's type (Spark's implicit cast to the tightest common type)
void NullDecimalOperand(FunctionBindExpressionInput &input, LogicalType &left_decimal, LogicalType &right_decimal) {
	if (IsNull(ArgType(input, 0)) && IsDecimal(ArgType(input, 1))) {
		left_decimal = right_decimal;
	} else if (IsNull(ArgType(input, 1)) && IsDecimal(ArgType(input, 0))) {
		right_decimal = left_decimal;
	}
}

ExprP SparkDecimalResult(Builder &b, ExprP value, const LogicalType &target);
ExprP SparkWideDecimalMultiply(Builder &b, ExprP left, int s1, ExprP right, int s2, const LogicalType &target);
ExprP SparkWideDecimalAddSub(Builder &b, ExprP left, int s1, ExprP right, int s2, const LogicalType &target,
                             bool subtract);
ExprP SparkExactDecimalMultiply(Builder &b, ExprP left, const LogicalType &lt, ExprP right, const LogicalType &rt,
                                const LogicalType &target);
ExprP SparkExactDecimalAddSub(Builder &b, ExprP left, const LogicalType &lt, ExprP right, const LogicalType &rt,
                              const LogicalType &target, bool subtract);

//! the interval of a non-constant DATE +/- INTERVAL: Spark's result type comes from the interval's type (a DATE for
//! days and year-month intervals, a TIMESTAMP for day-time intervals with hours, minutes or seconds), which a
//! DuckDB INTERVAL does not carry; a time part is an error rather than a truncated date
void DateIntervalNoTimeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, interval_t>(args.data[0], result, args.size(), [](interval_t iv) {
		if (iv.micros != 0) {
			throw InvalidInputException("Cannot add hours, minutes or seconds, milliseconds, microseconds to a date: "
			                            "the interval is not a constant, so its Spark type (and the result type, "
			                            "DATE or TIMESTAMP) is unknown; add it to CAST(date AS TIMESTAMP) instead");
		}
		return iv;
	});
}

//! ANSI DateAddInterval: a calendar interval with a time part cannot be added to a DATE
void DateCalendarIntervalAnsiKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, interval_t>(args.data[0], result, args.size(), [](interval_t iv) {
		if (iv.micros != 0) {
			throw InvalidInputException("[_LEGACY_ERROR_TEMP_2000] Cannot add hours, minutes or seconds, "
			                            "milliseconds, microseconds to a date. If necessary set "
			                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.");
		}
		return iv;
	});
}

//! DATE +/- INTERVAL (ResolveBinaryArithmetic). A day or year-month interval gives a DATE (DateAdd /
//! DateAddYMInterval); a day-time interval with a time part gives TimeAdd(CAST(date AS TIMESTAMP), interval), a
//! TIMESTAMP: Spark adds its whole days to the local date-time and the rest to the instant
//! (timestampAddDayTime), so across a DST change in the session time zone the wall clock moves by the elapsed time.
//! The interval type is known only for a constant: a constant with microseconds (and no months) is a day-time
//! interval; a non-constant one with microseconds raises at run time.
ExprP SparkDateAddInterval(Builder &b, ExprP date, ExprP interval, bool subtract) {
	int range_start, range_end;
	if (IsCalendarInterval(interval->GetReturnType())) {
		// DateAddInterval: non-ANSI drops the time part, ANSI raises
		if (AnsiEnabled(b.context)) {
			ScalarFunction check(Identifier("spark_date_calendar_interval_ansi"), {LogicalType::INTERVAL},
			                     LogicalType::INTERVAL, DateCalendarIntervalAnsiKernel);
			check.SetFallible();
			interval = b.Kernel(check, std::move(interval));
		}
		return b.Cast(b.Op(subtract ? "-" : "+", std::move(date), std::move(interval)), LogicalType::DATE);
	}
	if (interval->IsFoldable()) {
		auto value = ExpressionExecutor::EvaluateScalar(b.context, *interval);
		if (!value.IsNull()) {
			auto iv = value.GetValue<interval_t>();
			static const int64_t MAX_DAYS = 106751991; // the range of a day-time interval (int64 microseconds)
			if (iv.micros != 0 && iv.months == 0 && iv.days <= MAX_DAYS && iv.days >= -MAX_DAYS) {
				auto total = int64_t(iv.days) * Interval::MICROS_PER_DAY + iv.micros;
				if (subtract) {
					total = -total;
				}
				auto days = total / Interval::MICROS_PER_DAY;
				auto micros = total - days * Interval::MICROS_PER_DAY;
				auto wall = b.Op("+", b.Cast(std::move(date), LogicalType::TIMESTAMP),
				                 b.Call("to_days", b.Constant(Value::INTEGER(int32_t(days)))));
				auto time = b.Call("to_microseconds", b.Constant(Value::BIGINT(micros)));
				Value zone;
				string name;
				if (b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
					name = zone.ToString();
				}
				if (name.empty() || name == "UTC" || name == "Etc/UTC" || name == "GMT") {
					return b.Op("+", std::move(wall), std::move(time));
				}
				auto instant = b.Call("timezone", b.Constant(Value(name)), std::move(wall));
				return b.Call("timezone", b.Constant(Value(name)), b.Op("+", std::move(instant), std::move(time)));
			}
		}
	} else if (SparkIntervalRange(interval->GetReturnType(), range_start, range_end)) {
		// a column of a known range: DAY and year-month ranges give a DATE, other day-time ranges TimeAdd of the date
		// as a TIMESTAMP
		if (range_start >= 2 && range_end > 2) {
			return b.Spark(subtract ? "subtract" : "add", b.Cast(std::move(date), LogicalType::TIMESTAMP),
			               std::move(interval));
		}
	} else {
		ScalarFunction check(Identifier("spark_date_interval_no_time"), {LogicalType::INTERVAL}, LogicalType::INTERVAL,
		                     DateIntervalNoTimeKernel);
		check.SetFallible();
		interval = b.Kernel(check, std::move(interval));
	}
	return b.Cast(b.Op(subtract ? "-" : "+", std::move(date), std::move(interval)), LogicalType::DATE);
}

void CaptureGuardedInputs(ExprP &expr, vector<ExprP> &sources);
ExprP InvokeBoundValues(Builder &b, ExprP body, vector<ExprP> sources);

//! Catalyst's SpecialDatetimeValues applies to a foldable STRING cast, not to values
//! discovered by column propagation. Keep the session date as an expression.
enum class SubtractDateKind { RHS_SUBQUERY, EPOCH, TODAY, YESTERDAY, TOMORROW };

struct SubtractDateData : FunctionData {
	explicit SubtractDateData(SubtractDateKind value) : value(value) {}
	SubtractDateKind value;
	unique_ptr<FunctionData> Copy() const override { return make_uniq<SubtractDateData>(value); }
	bool Equals(const FunctionData &other) const override { return value == other.Cast<SubtractDateData>().value; }
};

unique_ptr<FunctionData> BindSubtractDateText(BindScalarFunctionInput &input) {
	auto &args = input.GetArguments();
	auto &context = input.GetClientContext();
	if (args.size() != 2 || (args[0]->GetReturnType().id() != LogicalTypeId::DATE &&
	                         args[0]->GetReturnType() != LogicalType::TIMESTAMP) ||
	    !IsString(Normalize(args[1]->GetReturnType())) || !AnsiEnabled(context)) {
		return nullptr;
	}
	// Before subquery sharing replaces operands by references, mark this case to
	// keep the baseline numeric binding path. A scalar subplan is not a lazy CASE child.
	if (ContainsSubquery(*args[1])) {
		return make_uniq<SubtractDateData>(SubtractDateKind::RHS_SUBQUERY);
	}
	if (!args[1]->IsFoldable() || args[1]->HasParameter()) {
		return nullptr;
	}
	Value value;
	if (!ExpressionExecutor::TryEvaluateScalar(context, *args[1], value) || value.IsNull()) {
		return nullptr;
	}
	auto text = value.ToString();
	// Java String.trim(), then (\p{Alpha}+)\p{Blank}*(.*).
	idx_t begin = 0, end = text.size();
	while (begin < end && uint8_t(text[begin]) <= 32) begin++;
	while (end > begin && uint8_t(text[end - 1]) <= 32) end--;
	idx_t pos = begin;
	while (pos < end && ((text[pos] >= 'a' && text[pos] <= 'z') || (text[pos] >= 'A' && text[pos] <= 'Z'))) pos++;
	auto word = StringUtil::Lower(text.substr(begin, pos - begin));
	SubtractDateKind kind;
	if (word == "epoch") kind = SubtractDateKind::EPOCH;
	else if (word == "today" || word == "now") kind = SubtractDateKind::TODAY;
	else if (word == "yesterday") kind = SubtractDateKind::YESTERDAY;
	else if (word == "tomorrow") kind = SubtractDateKind::TOMORROW;
	else return nullptr;
	while (pos < end && (text[pos] == ' ' || text[pos] == '\t')) pos++;
	if (pos < end && (word == "now" || !SparkTimestampZoneIsValid(text.substr(pos, end - pos), true))) {
		return nullptr;
	}
	if (kind != SubtractDateKind::EPOCH && input.HasBinder()) {
		input.GetBinder().SetAlwaysRequireRebind();
	}
	return make_uniq<SubtractDateData>(kind);
}

//! Evaluate the right child only on rows with a non-null left child. Share a volatile left value across
//! the null test and the calculation without evaluating right-side scalar expressions outside the CASE.
ExprP SparkAnsiDatetimeMinusString(Builder &b, ExprP left, ExprP right) {
	vector<ExprP> sources;
	auto timestamp = left->GetReturnType() == LogicalType::TIMESTAMP;
	if ((timestamp || left->IsVolatile() || ContainsSubquery(*left)) &&
	    left->GetExpressionClass() != ExpressionClass::BOUND_REF &&
	    left->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		auto ref = make_uniq<BoundReferenceExpression>(left->GetReturnType(), 0);
		sources.push_back(std::move(left));
		left = std::move(ref);
		CaptureGuardedInputs(right, sources);
	}
	auto guard = b.IsNull(left->Copy());
	if (timestamp) {
		// The LTZ parser inspects both the wall time and the zone. Share the string
		// inside the non-null arm, not as an eager argument alongside the timestamp.
		vector<ExprP> text;
		auto ref = make_uniq<BoundReferenceExpression>(right->GetReturnType(), 0);
		text.push_back(std::move(right));
		right = InvokeBoundValues(b, AnsiCastValue(b, std::move(ref), LogicalType::TIMESTAMP), std::move(text));
	} else {
		ScalarFunction parse(Identifier("spark_ansi_date_operand"), {LogicalType::VARCHAR}, LogicalType::DATE,
		                     StringToDateKernel<true>);
		parse.SetFallible();
		right = b.Kernel(parse, std::move(right));
	}
	auto value = b.Spark("subtract", std::move(left), std::move(right));
	auto missing = b.NullOf(value->GetReturnType());
	return InvokeBoundValues(b, b.Case(std::move(guard), std::move(missing), std::move(value)), std::move(sources));
}

//! A CalendarInterval times / divided by a number (MultiplyInterval / DivideInterval, IntervalUtils.fromDoubles): the
//! months and days are truncated, a day's fraction moves to the microseconds. Without ANSI (or under try_) an
//! ArithmeticException is NULL, as is a division by zero; with ANSI the division by zero is INTERVAL_DIVIDED_BY_ZERO
//! and an overflow Java's ArithmeticException.
template <bool DIVIDE, bool EXACT>
void CalendarNumKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<interval_t, double, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](interval_t a, double n) -> optional<interval_t> {
		    if (DIVIDE && n == 0) {
			    if (!EXACT) {
				    return optional<interval_t>();
			    }
			    throw InvalidInputException("[INTERVAL_DIVIDED_BY_ZERO] Division by zero. Use `try_divide` to tolerate "
			                                "divisor being 0 and return NULL instead.");
		    }
		    double months = DIVIDE ? a.months / n : a.months * n;
		    double days = DIVIDE ? a.days / n : a.days * n;
		    double micros = DIVIDE ? double(a.micros) / n : double(a.micros) * n;
		    // Java's double.toLong (saturating, toward zero) then Math.toIntExact
		    auto to_long = [](double v) -> int64_t {
			    if (std::isnan(v)) {
				    return 0;
			    }
			    if (v >= 9.223372036854775807e18) {
				    return NumericLimits<int64_t>::Maximum();
			    }
			    if (v <= -9.223372036854775808e18) {
				    return NumericLimits<int64_t>::Minimum();
			    }
			    return int64_t(v);
		    };
		    auto whole_months = to_long(months), whole_days = to_long(days);
		    if (whole_months > NumericLimits<int32_t>::Maximum() || whole_months < NumericLimits<int32_t>::Minimum() ||
		        whole_days > NumericLimits<int32_t>::Maximum() || whole_days < NumericLimits<int32_t>::Minimum()) {
			    if (!EXACT) {
				    return optional<interval_t>();
			    }
			    throw InvalidInputException("integer overflow");
		    }
		    // Math.round: floor(x + 0.5), saturating
		    double total = micros + double(Interval::MICROS_PER_DAY) * (days - double(whole_days));
		    auto rounded = to_long(std::floor(total + 0.5));
		    return interval_t {int32_t(whole_months), int32_t(whole_days), rounded};
	    });
}

ExprP CalendarNumOperation(Builder &b, bool divide, bool exact, ExprP interval, ExprP number) {
	ScalarFunction fn(Identifier(divide ? "divide_interval" : "multiply_interval"),
	                  {LogicalType::INTERVAL, LogicalType::DOUBLE}, LogicalType::INTERVAL,
	                  divide ? (exact ? CalendarNumKernel<true, true> : CalendarNumKernel<true, false>)
	                         : (exact ? CalendarNumKernel<false, true> : CalendarNumKernel<false, false>));
	fn.SetFallible();
	return b.Cast(b.Kernel(fn, b.Cast(std::move(interval), LogicalType::INTERVAL), b.Cast(std::move(number), LogicalType::DOUBLE)),
	              SparkCalendarIntervalType());
}

template <class OP, class CHECKED_OP, bool CHECKED>
ExprP BindAddSubMul(FunctionBindExpressionInput &input, const char *duck_op) {
	CheckArgs(input, duck_op, 2, 2);
	Builder b(input.context);
	auto left_decimal = DecimalOperandType(input.context, *input.children[0], ArgType(input, 0));
	auto right_decimal = DecimalOperandType(input.context, *input.children[1], ArgType(input, 1));
	NullDecimalOperand(input, left_decimal, right_decimal);
	if (IsNull(Normalize(input.children[0]->GetReturnType())) && IsNull(Normalize(input.children[1]->GetReturnType()))) {
		// NULL + NULL: both untyped operands are DOUBLE in Spark
		return b.NullOf(LogicalType::DOUBLE);
	}
	auto left = Arg(input, 0);
	auto right = Arg(input, 1);
	if (InSparkDialect(input.context)) {
		// +, - and * are numeric (or datetime / interval) operators: an array, map or struct operand is
		// BINARY_OP_WRONG_TYPE (DuckDB's + concatenates two lists)
		auto complex = [](const LogicalType &t) {
			auto id = Normalize(t).id();
			return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY || id == LogicalTypeId::MAP ||
			       id == LogicalTypeId::STRUCT;
		};
		if (complex(left->GetReturnType()) && left->GetReturnType() == right->GetReturnType()) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_WRONG_TYPE] Cannot resolve \"(%s %s %s)\" due to data "
			                      "type mismatch: the binary operator requires the input type \"NUMERIC\", not \"%s\".",
			                      left->ToString(), duck_op, right->ToString(),
			                      StringUtil::Upper(SparkTypeName(left->GetReturnType())));
		}
	}
	if (string(duck_op) == "+" || string(duck_op) == "-") {
		bool subtract = string(duck_op) == "-";
		auto l0 = left->GetReturnType(), r0 = right->GetReturnType();
		auto lid = Normalize(l0).id(), rid = Normalize(r0).id();
		// an untyped NULL next to an interval is NULL of that interval type; a TIMESTAMP (either kind) minus NULL, or
		// NULL minus one, is a NULL INTERVAL DAY TO SECOND (Spark reads the NULL as the other operand's type)
		if (lid == LogicalTypeId::INTERVAL && IsNull(Normalize(r0))) {
			return b.NullOf(l0);
		}
		if (rid == LogicalTypeId::INTERVAL && IsNull(Normalize(l0))) {
			return b.NullOf(r0);
		}
		if (subtract && ((lid == LogicalTypeId::TIMESTAMP && IsNull(Normalize(r0))) ||
		                 (rid == LogicalTypeId::TIMESTAMP && IsNull(Normalize(l0))))) {
			return b.NullOf(SparkIntervalType(2, 5));
		}
		// a string next to a day-time interval is a TIMESTAMP, and the result its string (DateTimeOperations:
		// Cast(TimeAdd(Cast(str AS TIMESTAMP), interval) AS STRING)); a year-month interval with a string is an error
		int start, end;
		bool string_left = IsString(Normalize(l0)) && SparkIntervalRange(r0, start, end) && start >= 2;
		bool string_right = !subtract && IsString(Normalize(r0)) && SparkIntervalRange(l0, start, end) && start >= 2;
		if (string_left || string_right) {
			auto text = string_left ? std::move(left) : std::move(right);
			auto interval = string_left ? std::move(right) : std::move(left);
			auto ts = AnsiEnabled(input.context) ? AnsiCastValue(b, std::move(text), LogicalType::TIMESTAMP)
			                                     : SparkCast(b, std::move(text), LogicalType::TIMESTAMP);
			Value zone;
			string name;
			if (input.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
				name = zone.ToString();
			}
			if (!name.empty() && name != "UTC" && name != "Etc/UTC" && name != "GMT") {
				// TimeAdd: the days in the session's calendar, the time to the instant (across a DST change the wall
				// clock moves by the elapsed time), as TIMESTAMPTZ + INTERVAL does in the session time zone
				auto instant = b.Call("timezone", b.Constant(Value(name)), std::move(ts));
				auto plain = b.Cast(std::move(interval), LogicalType::INTERVAL);
				auto moved = b.Op(subtract ? "-" : "+", std::move(instant), std::move(plain));
				return ToSparkString(b, b.Call("timezone", b.Constant(Value(name)), std::move(moved)));
			}
			auto sum = b.Spark(subtract ? "subtract" : "add", std::move(ts), std::move(interval));
			return ToSparkString(b, std::move(sum));
		}
	}
	if (string(duck_op) == "-") {
		// Spark's implicit casts for a datetime difference: a string or NULL minus a DATE is read as a DATE, a NULL
		// next to a TIMESTAMP as a TIMESTAMP (the result is an interval, not a number)
		auto raw_l = Normalize(left->GetReturnType()), raw_r = Normalize(right->GetReturnType());
		if (!CHECKED && raw_l.id() == LogicalTypeId::DATE && IsString(raw_r) && AnsiEnabled(input.context)) {
			// ANSI resolves ordinary DATE - STRING as a date difference before numeric promotion (also for a scalar
			// subquery, which reaches here as an invoke() parameter).
			// TRY_SUBTRACT needs a different error boundary around evaluation of both operands.
			if (input.bind_data && input.bind_data->Cast<SubtractDateData>().value != SubtractDateKind::RHS_SUBQUERY) {
				auto kind = input.bind_data->Cast<SubtractDateData>().value;
				if (kind == SubtractDateKind::EPOCH) {
					right = b.Constant(Value::DATE(date_t(0)));
				} else {
					right = b.Call("current_date", vector<ExprP>());
					if (kind != SubtractDateKind::TODAY) {
						right = b.Op("+", std::move(right), b.Constant(Value::INTEGER(kind == SubtractDateKind::TOMORROW ? 1 : -1)));
					}
				}
				return b.Spark("subtract", std::move(left), std::move(right));
			}
			return SparkAnsiDatetimeMinusString(b, std::move(left), std::move(right));
		}
		if (raw_r.id() == LogicalTypeId::DATE && (IsString(raw_l) || IsNull(raw_l))) {
			left = SparkImplicitCast(b, std::move(left), LogicalType::DATE);
		} else if (raw_r.id() == LogicalTypeId::TIMESTAMP && IsNull(raw_l)) {
			left = b.Cast(std::move(left), right->GetReturnType());
		} else if (raw_l.id() == LogicalTypeId::TIMESTAMP && IsNull(raw_r)) {
			right = b.Cast(std::move(right), left->GetReturnType());
		}
	}
	NumericOperands(b, left, right, duck_op, CHECKED);
	auto lt = Normalize(left->GetReturnType());
	auto rt = Normalize(right->GetReturnType());
	bool ansi = !CHECKED && AnsiEnabled(input.context);
	if (IsIntegral(lt) && IsIntegral(rt)) {
		auto type = WiderIntegral(lt, rt);
		if (ansi) {
			auto fn = IntegralBinaryFunction<CHECKED_OP, AnsiKernel>(type);
			fn.SetFallible();
			fn.SetStatisticsCallback(AnsiIntegralStatistics<CHECKED_OP>);
			return b.Kernel(fn, b.Cast(std::move(left), type), b.Cast(std::move(right), type));
		}
		auto fn = CHECKED ? IntegralBinaryFunction<CHECKED_OP, CheckedKernel>(type)
		                  : IntegralBinaryFunction<OP, WrapKernel>(type);
		return b.Kernel(fn, b.Cast(std::move(left), type), b.Cast(std::move(right), type));
	}
	string op = duck_op;
	if (op != "*") {
		// date +/- days
		if (InSparkDialect(input.context) &&
		    ((lt.id() == LogicalTypeId::DATE && rt.id() == LogicalTypeId::BIGINT) ||
		     (op == "+" && lt.id() == LogicalTypeId::BIGINT && rt.id() == LogicalTypeId::DATE))) {
			// date_add / date_sub take an INT number of days
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"date_add\": parameter 2 "
			                      "requires the (\"INT\" or \"SMALLINT\" or \"TINYINT\") type, however it has the "
			                      "type \"BIGINT\".");
		}
		if (lt.id() == LogicalTypeId::DATE && IsIntegral(rt)) {
			return b.Op(op, std::move(left), b.Cast(std::move(right), LogicalType::INTEGER));
		}
		if (op == "+" && IsIntegral(lt) && rt.id() == LogicalTypeId::DATE) {
			return b.Op("+", std::move(right), b.Cast(std::move(left), LogicalType::INTEGER));
		}
		if (op == "-" && lt.id() == LogicalTypeId::DATE && rt.id() == LogicalTypeId::DATE) {
			// Spark: an interval of days (INTERVAL DAY)
			return AsIntervalRange(
			    b.Call("to_days", b.Cast(b.Op("-", std::move(left), std::move(right)), LogicalType::INTEGER)), 2, 2);
		}
		if (lt.id() == LogicalTypeId::DATE && rt.id() == LogicalTypeId::INTERVAL) {
			return SparkDateAddInterval(b, std::move(left), std::move(right), op == "-");
		}
		if (op == "+" && lt.id() == LogicalTypeId::INTERVAL && rt.id() == LogicalTypeId::DATE) {
			return SparkDateAddInterval(b, std::move(right), std::move(left), false);
		}
	}
	if ((op == "+" || op == "-") && lt.id() == LogicalTypeId::INTERVAL && rt.id() == LogicalTypeId::INTERVAL) {
		// two ranges of one family: the range from the first start to the last end (DAY + HOUR is DAY TO HOUR)
		int left_start, left_end, right_start, right_end;
		bool left_range = SparkIntervalRange(left->GetReturnType(), left_start, left_end);
		bool right_range = SparkIntervalRange(right->GetReturnType(), right_start, right_end);
		bool ranges = left_range && right_range;
		bool calendar = IsCalendarInterval(left->GetReturnType()) || IsCalendarInterval(right->GetReturnType());
		if (((calendar && (left_range || right_range)) || (ranges && (left_start < 2) != (right_start < 2))) &&
		    InSparkDialect(input.context)) {
			auto lhs = StringUtil::Upper(SparkTypeName(left->GetReturnType()));
			auto rhs = StringUtil::Upper(SparkTypeName(right->GetReturnType()));
			if (op == "-" && right_range && right_start < 2) {
				throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] The left and right operands of the "
				                      "binary operator have incompatible types (\"%s\" and \"%s\").", lhs, rhs);
			}
			// ResolveBinaryArithmetic puts the year-month operand first in TimeAdd.
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter 1 requires the "
			                      "\"(TIMESTAMP OR TIMESTAMP WITHOUT TIME ZONE)\" type, however the operand has "
			                      "the type \"%s\".", op == "+" && right_range && right_start < 2 ? rhs : lhs);
		}
		auto result = b.Spark(string(CHECKED ? "try_" : "") + (op == "+" ? "interval_add" : "interval_subtract"),
		                      std::move(left), std::move(right));
		if (ranges && (left_start < 2) == (right_start < 2)) {
			result = AsIntervalRange(std::move(result), MinValue(left_start, right_start), MaxValue(left_end, right_end));
		} else if (calendar) {
			result = b.Cast(std::move(result), SparkCalendarIntervalType());
		}
		return result;
	}
	if (string(duck_op) == "*" && ((lt.id() == LogicalTypeId::INTERVAL && IsNumeric(rt)) ||
	                               (rt.id() == LogicalTypeId::INTERVAL && IsNumeric(lt)))) {
		bool interval_left = lt.id() == LogicalTypeId::INTERVAL;
		auto interval = interval_left ? std::move(left) : std::move(right);
		auto number = interval_left ? std::move(right) : std::move(left);
		auto interval_type = interval->GetReturnType();
		if (IsCalendarInterval(interval_type)) {
			return CalendarNumOperation(b, false, !CHECKED && AnsiEnabled(input.context), std::move(interval),
			                            std::move(number));
		}
		return KeepIntervalRange(b.Spark(CHECKED ? "try_interval_multiply" : "interval_multiply", std::move(interval),
		                                 b.Cast(std::move(number), LogicalType::DOUBLE)),
		                         interval_type, true);
	}
	bool float_with_integer = (lt.id() == LogicalTypeId::FLOAT && IsIntegral(rt)) ||
	                          (rt.id() == LogicalTypeId::FLOAT && IsIntegral(lt));
	if ((IsDecimal(lt) && IsFloating(rt)) || (IsFloating(lt) && IsDecimal(rt)) ||
	    (float_with_integer && AnsiEnabled(input.context))) {
		// Spark: decimal with FLOAT or DOUBLE is DOUBLE (DuckDB: FLOAT); under ANSI an integer with FLOAT too
		return b.Op(duck_op, b.Cast(std::move(left), LogicalType::DOUBLE), b.Cast(std::move(right), LogicalType::DOUBLE));
	}
	bool decimal_math = (IsDecimal(lt) || IsDecimal(rt)) && (IsDecimal(lt) || IsIntegral(lt) || IsLargeIntegral(lt)) &&
	                    (IsDecimal(rt) || IsIntegral(rt) || IsLargeIntegral(rt));
	if (decimal_math) {
		// Spark's DecimalPrecision rules; overflow of the result type is NULL (non-ANSI)
		auto ld = IsDecimal(lt) ? lt : left_decimal;
		auto rd = IsDecimal(rt) ? rt : right_decimal;
		int p1 = DecimalType::GetWidth(ld), s1 = DecimalType::GetScale(ld);
		int p2 = DecimalType::GetWidth(rd), s2 = DecimalType::GetScale(rd);
		int precision, scale;
		if (op == "*") {
			precision = p1 + p2 + 1;
			scale = s1 + s2;
		} else {
			scale = MaxValue(s1, s2);
			precision = MaxValue(p1 - s1, p2 - s2) + scale + 1;
		}
		auto result_type = AdjustDecimal(precision, scale, SparkConfBool(input.context, "spark.sql.decimalOperations.allowPrecisionLoss"));
		ExprP left_copy, right_copy;
		if (ansi) {
			left_copy = left->Copy();
			right_copy = right->Copy();
		}
		auto finish = [&](ExprP result) {
			if (!ansi) {
				return result;
			}
			// the overflow of the result type is an error, not NULL
			vector<ExprP> inputs;
			inputs.push_back(std::move(left_copy));
			inputs.push_back(std::move(right_copy));
			return AnsiDecimalOverflowCheck(b, std::move(result), std::move(inputs), result_type);
		};
		ExprP value;
		if (op == "*") {
			if (precision <= 38) {
				// the exact product fits Spark's result type: multiply the stored integers directly
				return SparkExactDecimalMultiply(b, std::move(left), ld, std::move(right), rd, result_type);
			}
			if (p1 + p2 <= 38) {
				auto wide_left = LogicalType::DECIMAL(uint8_t(MinValue(38, MaxValue(p1, 38 - p2))), uint8_t(s1));
				value = b.Op("*", b.Cast(std::move(left), wide_left), b.Cast(std::move(right), rd));
			} else {
				return finish(SparkWideDecimalMultiply(b, std::move(left), s1, std::move(right), s2, result_type));
			}
		} else {
			if (precision <= 38 && (op == "+" || op == "-")) {
				// the exact sum fits Spark's result type: align the scales and add the stored integers
				return SparkExactDecimalAddSub(b, std::move(left), ld, std::move(right), rd, result_type, op == "-");
			}
			return finish(SparkWideDecimalAddSub(b, std::move(left), s1, std::move(right), s2, result_type, op == "-"));
		}
		return finish(SparkDecimalResult(b, std::move(value), result_type));
	}
	auto datetime = [](const LogicalType &type) {
		return type.id() == LogicalTypeId::DATE || type.id() == LogicalTypeId::TIMESTAMP ||
		       type.id() == LogicalTypeId::TIMESTAMP_TZ;
	};
	if (op == "-" && datetime(lt) && datetime(rt)) {
		// a timestamp difference is an INTERVAL DAY TO SECOND
		return AsIntervalRange(b.Op(duck_op, std::move(left), std::move(right)), 2, 5);
	}
	return b.Op(duck_op, std::move(left), std::move(right));
}

//! Decimal result of Spark arithmetic: lower the scale with HALF_UP rounding and NULL on overflow. DuckDB's
//! TRY_CAST does the same but is ~500x slower for 38-digit decimals when the scale goes down.
template <class IN, class OUT>
void DecimalRescaleKernel(DataChunk &args, ExpressionState &, Vector &result, hugeint_t divisor, hugeint_t limit) {
	bool small_divisor = divisor < hugeint_t(NumericLimits<int64_t>::Maximum());
	int64_t divisor64 = small_divisor ? Hugeint::Cast<int64_t>(divisor) : 0;
	bool small_limit = limit < hugeint_t(NumericLimits<int64_t>::Maximum());
	int64_t limit64 = small_limit ? Hugeint::Cast<int64_t>(limit) : 0;
	UnaryExecutor::Execute<IN, OUT>(args.data[0], result, args.size(), [&](IN in) -> optional<OUT> {
		hugeint_t value(in);
		// fast path: the value fits in 63 bits (the common case) - 64-bit division instead of 128-bit
		if (small_divisor && value < hugeint_t(NumericLimits<int64_t>::Maximum()) &&
		    value > hugeint_t(NumericLimits<int64_t>::Minimum())) {
			int64_t v = Hugeint::Cast<int64_t>(value);
			int64_t q = divisor64 > 1 ? v / divisor64 : v;
			if (divisor64 > 1) {
				int64_t r = v % divisor64;
				if ((r < 0 ? -r : r) * 2 >= divisor64) {
					q += v < 0 ? -1 : 1;
				}
			}
			if (small_limit && (q >= limit64 || q <= -limit64)) {
				return optional<OUT>();
			}
			return OUT(q);
		}
		if (divisor > hugeint_t(1)) {
			hugeint_t quotient = value / divisor;
			hugeint_t remainder = value - quotient * divisor;
			if (remainder < hugeint_t(0)) {
				remainder = -remainder;
			}
			if (remainder * hugeint_t(2) >= divisor) {
				quotient += value < hugeint_t(0) ? hugeint_t(-1) : hugeint_t(1);
			}
			value = quotient;
		}
		if (value >= limit || value <= -limit) {
			return optional<OUT>();
		}
		return Hugeint::Cast<OUT>(value);
	});
}

template <class IN>
scalar_function_t DecimalRescaleFor(PhysicalType out, hugeint_t divisor, hugeint_t limit) {
	switch (out) {
	case PhysicalType::INT16:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalRescaleKernel<IN, int16_t>(a, st, r, divisor, limit); };
	case PhysicalType::INT32:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalRescaleKernel<IN, int32_t>(a, st, r, divisor, limit); };
	case PhysicalType::INT64:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalRescaleKernel<IN, int64_t>(a, st, r, divisor, limit); };
	default:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalRescaleKernel<IN, hugeint_t>(a, st, r, divisor, limit); };
	}
}

ExprP SparkDecimalResult(Builder &b, ExprP value, const LogicalType &target) {
	auto source = value->GetReturnType();
	if (source == target) {
		return value;
	}
	if (source.id() != LogicalTypeId::DECIMAL || target.id() != LogicalTypeId::DECIMAL ||
	    DecimalType::GetScale(target) > DecimalType::GetScale(source)) {
		return b.Cast(std::move(value), target, true);
	}
	auto divisor = Hugeint::POWERS_OF_TEN[DecimalType::GetScale(source) - DecimalType::GetScale(target)];
	auto limit = Hugeint::POWERS_OF_TEN[DecimalType::GetWidth(target)];
	scalar_function_t fn;
	switch (source.InternalType()) {
	case PhysicalType::INT16:
		fn = DecimalRescaleFor<int16_t>(target.InternalType(), divisor, limit);
		break;
	case PhysicalType::INT32:
		fn = DecimalRescaleFor<int32_t>(target.InternalType(), divisor, limit);
		break;
	case PhysicalType::INT64:
		fn = DecimalRescaleFor<int64_t>(target.InternalType(), divisor, limit);
		break;
	default:
		fn = DecimalRescaleFor<hugeint_t>(target.InternalType(), divisor, limit);
		break;
	}
	return b.Kernel(ScalarFunction(Identifier("spark_decimal_result@@"), {source}, target, fn), std::move(value));
}

//! Decimal multiplication whose operand precisions add up to more than 38: the exact 128-bit product (NULL when
//! it overflows), then rounded HALF_UP to Spark's result scale (NULL when it does not fit). Both inputs are
//! DECIMAL(38, s).
//! The exact product of two decimals whose 128-bit product overflows (|a|, |b| < 10^38: at most 254 bits), rounded
//! HALF_UP after dropping `drop` digits: false when the result is not below `limit` (Spark's BigDecimal product)
bool WideProductRound(hugeint_t a, hugeint_t b, int drop, hugeint_t limit, hugeint_t &out) {
#if defined(__SIZEOF_INT128__)
	if (drop <= 0) {
		return false;
	}
	bool negative = (a < hugeint_t(0)) != (b < hugeint_t(0));
	U128 ua = ToU128(a < hugeint_t(0) ? -a : a), ub = ToU128(b < hugeint_t(0) ? -b : b);
	uint64_t x[2] = {uint64_t(ua), uint64_t(ua >> 64)}, y[2] = {uint64_t(ub), uint64_t(ub >> 64)};
	uint64_t limbs[4] = {0, 0, 0, 0};
	for (int i = 0; i < 2; i++) {
		U128 carry = 0;
		for (int j = 0; j < 2; j++) {
			U128 t = U128(x[i]) * y[j] + limbs[i + j] + carry;
			limbs[i + j] = uint64_t(t);
			carry = t >> 64;
		}
		limbs[i + 2] += uint64_t(carry);
	}
	auto divide = [&](uint64_t d) {
		U128 rem = 0;
		for (int i = 3; i >= 0; i--) {
			U128 cur = (rem << 64) | limbs[i];
			limbs[i] = uint64_t(cur / d);
			rem = cur % d;
		}
		return uint64_t(rem);
	};
	int left = drop - 1;
	while (left > 0) {
		int step = MinValue(left, 19);
		uint64_t d = 1;
		for (int i = 0; i < step; i++) {
			d *= 10;
		}
		divide(d);
		left -= step;
	}
	if (divide(10) >= 5) {
		for (int i = 0; i < 4 && ++limbs[i] == 0; i++) {
		}
	}
	if (limbs[3] != 0 || limbs[2] != 0) {
		return false;
	}
	U128 value = (U128(limbs[1]) << 64) | limbs[0];
	if (value >= ToU128(limit)) {
		return false;
	}
	out = FromU128(value);
	if (negative) {
		out = -out;
	}
	return true;
#else
	return false;
#endif
}

template <class OUT>
void DecimalMultiplyKernel(DataChunk &args, ExpressionState &, Vector &result, hugeint_t divisor, hugeint_t limit,
                           int drop) {
	bool small_divisor = divisor < hugeint_t(NumericLimits<int64_t>::Maximum());
	int64_t divisor64 = small_divisor ? Hugeint::Cast<int64_t>(divisor) : 0;
	bool small_limit = limit < hugeint_t(NumericLimits<int64_t>::Maximum());
	int64_t limit64 = small_limit ? Hugeint::Cast<int64_t>(limit) : 0;
	const hugeint_t int64_max(NumericLimits<int64_t>::Maximum());
	const hugeint_t int64_min(NumericLimits<int64_t>::Minimum());
	BinaryExecutor::Execute<hugeint_t, hugeint_t, OUT>(
	    args.data[0], args.data[1], result, args.size(), [&](hugeint_t a, hugeint_t b) -> optional<OUT> {
		    // fast path: both operands and the product fit in 64 bits (the common case)
		    if (small_divisor && a < int64_max && a > int64_min && b < int64_max && b > int64_min) {
			    int64_t product;
			    if (TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(Hugeint::Cast<int64_t>(a),
			                                                                   Hugeint::Cast<int64_t>(b), product) &&
			        product != NumericLimits<int64_t>::Minimum()) {
				    int64_t q = product;
				    if (divisor64 > 1) {
					    q = product / divisor64;
					    int64_t r = product % divisor64;
					    if ((r < 0 ? -r : r) >= divisor64 - (r < 0 ? -r : r)) {
						    q += product < 0 ? -1 : 1;
					    }
				    }
				    if (small_limit && (q >= limit64 || q <= -limit64)) {
					    return optional<OUT>();
				    }
				    return OUT(q);
			    }
		    }
		    hugeint_t value;
		    if (!Hugeint::TryMultiply(a, b, value)) {
			    hugeint_t rounded;
			    if (!WideProductRound(a, b, drop, limit, rounded)) {
				    return optional<OUT>();
			    }
			    return Hugeint::Cast<OUT>(rounded);
		    }
		    if (divisor > hugeint_t(1)) {
			    hugeint_t quotient = value / divisor;
			    hugeint_t remainder = value - quotient * divisor;
			    if (remainder < hugeint_t(0)) {
				    remainder = -remainder;
			    }
			    if (remainder * hugeint_t(2) >= divisor) {
				    quotient += value < hugeint_t(0) ? hugeint_t(-1) : hugeint_t(1);
			    }
			    value = quotient;
		    }
		    if (value >= limit || value <= -limit) {
			    return optional<OUT>();
		    }
		    return Hugeint::Cast<OUT>(value);
	    });
}

ExprP SparkWideDecimalMultiply(Builder &b, ExprP left, int s1, ExprP right, int s2, const LogicalType &target) {
	int drop = s1 + s2 - DecimalType::GetScale(target);
	auto divisor = Hugeint::POWERS_OF_TEN[drop];
	auto limit = Hugeint::POWERS_OF_TEN[DecimalType::GetWidth(target)];
	scalar_function_t fn;
	switch (target.InternalType()) {
	case PhysicalType::INT16:
		fn = [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalMultiplyKernel<int16_t>(a, st, r, divisor, limit, drop); };
		break;
	case PhysicalType::INT32:
		fn = [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalMultiplyKernel<int32_t>(a, st, r, divisor, limit, drop); };
		break;
	case PhysicalType::INT64:
		fn = [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalMultiplyKernel<int64_t>(a, st, r, divisor, limit, drop); };
		break;
	default:
		fn = [=](DataChunk &a, ExpressionState &st, Vector &r) { DecimalMultiplyKernel<hugeint_t>(a, st, r, divisor, limit, drop); };
		break;
	}
	auto lt = LogicalType::DECIMAL(38, uint8_t(s1));
	auto rt = LogicalType::DECIMAL(38, uint8_t(s2));
	return b.Kernel(ScalarFunction(Identifier("spark_decimal_multiply@@" + to_string(s1) + "_" + to_string(s2)), {lt, rt}, target, fn),
	                b.Cast(std::move(left), lt), b.Cast(std::move(right), rt));
}

template <class OUT, class A, class B>
inline typename std::enable_if<std::is_same<OUT, hugeint_t>::value && (std::is_same<A, hugeint_t>::value || std::is_same<B, hugeint_t>::value), OUT>::type
ExactProduct(A a, B b) {
	return hugeint_t(a) * hugeint_t(b);
}

template <class OUT, class A, class B>
inline typename std::enable_if<std::is_same<OUT, hugeint_t>::value && !(std::is_same<A, hugeint_t>::value || std::is_same<B, hugeint_t>::value), OUT>::type
ExactProduct(A a, B b) {
	__int128 p = static_cast<__int128>(int64_t(a)) * static_cast<__int128>(int64_t(b));
	hugeint_t r;
	r.lower = uint64_t(p);
	r.upper = int64_t(p >> 64);
	return r;
}

template <class OUT, class A, class B>
inline typename std::enable_if<!std::is_same<OUT, hugeint_t>::value, OUT>::type ExactProduct(A a, B b) {
	return OUT(int64_t(a) * int64_t(b));
}

//! Decimal multiplication whose exact result fits the result type (p1 + p2 + 1 <= 38): no rounding and no overflow
//! are possible, so the product of the stored integers is the answer.
template <class A, class B, class OUT>
void ExactDecimalMultiplyKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<A, B, OUT>(args.data[0], args.data[1], result, args.size(),
	                                   [](A a, B b) -> OUT { return ExactProduct<OUT, A, B>(a, b); });
}

template <class A, class B>
scalar_function_t ExactMultiplyFor(PhysicalType out) {
	switch (out) {
	case PhysicalType::INT16:
		return ExactDecimalMultiplyKernel<A, B, int16_t>;
	case PhysicalType::INT32:
		return ExactDecimalMultiplyKernel<A, B, int32_t>;
	case PhysicalType::INT64:
		return ExactDecimalMultiplyKernel<A, B, int64_t>;
	default:
		return ExactDecimalMultiplyKernel<A, B, hugeint_t>;
	}
}

template <class A>
scalar_function_t ExactMultiplyFor(PhysicalType right, PhysicalType out) {
	switch (right) {
	case PhysicalType::INT16:
		return ExactMultiplyFor<A, int16_t>(out);
	case PhysicalType::INT32:
		return ExactMultiplyFor<A, int32_t>(out);
	case PhysicalType::INT64:
		return ExactMultiplyFor<A, int64_t>(out);
	default:
		return ExactMultiplyFor<A, hugeint_t>(out);
	}
}

ExprP SparkExactDecimalMultiply(Builder &b, ExprP left, const LogicalType &lt, ExprP right, const LogicalType &rt,
                                const LogicalType &target) {
	scalar_function_t fn;
	switch (lt.InternalType()) {
	case PhysicalType::INT16:
		fn = ExactMultiplyFor<int16_t>(rt.InternalType(), target.InternalType());
		break;
	case PhysicalType::INT32:
		fn = ExactMultiplyFor<int32_t>(rt.InternalType(), target.InternalType());
		break;
	case PhysicalType::INT64:
		fn = ExactMultiplyFor<int64_t>(rt.InternalType(), target.InternalType());
		break;
	default:
		fn = ExactMultiplyFor<hugeint_t>(rt.InternalType(), target.InternalType());
		break;
	}
	return b.Kernel(ScalarFunction(Identifier("spark_decimal_multiply_exact@@"), {lt, rt}, target, fn),
	                b.Cast(std::move(left), lt), b.Cast(std::move(right), rt));
}

inline __int128 To128(hugeint_t v) {
	// shifted as unsigned: a left shift of a negative upper half is undefined
	return static_cast<__int128>((static_cast<unsigned __int128>(uint64_t(v.upper)) << 64) | v.lower);
}
inline __int128 To128(int16_t v) { return v; }
inline __int128 To128(int32_t v) { return v; }
inline __int128 To128(int64_t v) { return v; }

template <class OUT>
inline OUT From128(__int128 v) {
	return OUT(int64_t(v));
}
template <>
inline hugeint_t From128<hugeint_t>(__int128 v) {
	hugeint_t r;
	r.lower = uint64_t(v);
	r.upper = int64_t(v >> 64);
	return r;
}

//! Decimal + / - whose exact result fits the result type (precision <= 38): align the scales by multiplying with
//! powers of ten and add the stored integers. Nothing can overflow or need rounding.
template <class A, class B, class OUT, bool SUBTRACT>
void ExactDecimalAddSubKernel(DataChunk &args, ExpressionState &, Vector &result, __int128 scale_a, __int128 scale_b) {
	BinaryExecutor::Execute<A, B, OUT>(args.data[0], args.data[1], result, args.size(), [&](A a, B b) -> OUT {
		__int128 x = To128(a) * scale_a, y = To128(b) * scale_b;
		return From128<OUT>(SUBTRACT ? x - y : x + y);
	});
}

template <class A, class B, bool SUBTRACT>
scalar_function_t ExactAddSubFor(PhysicalType out, __int128 sa, __int128 sb) {
	switch (out) {
	case PhysicalType::INT16:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { ExactDecimalAddSubKernel<A, B, int16_t, SUBTRACT>(a, st, r, sa, sb); };
	case PhysicalType::INT32:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { ExactDecimalAddSubKernel<A, B, int32_t, SUBTRACT>(a, st, r, sa, sb); };
	case PhysicalType::INT64:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { ExactDecimalAddSubKernel<A, B, int64_t, SUBTRACT>(a, st, r, sa, sb); };
	default:
		return [=](DataChunk &a, ExpressionState &st, Vector &r) { ExactDecimalAddSubKernel<A, B, hugeint_t, SUBTRACT>(a, st, r, sa, sb); };
	}
}

template <class A, bool SUBTRACT>
scalar_function_t ExactAddSubFor(PhysicalType right, PhysicalType out, __int128 sa, __int128 sb) {
	switch (right) {
	case PhysicalType::INT16:
		return ExactAddSubFor<A, int16_t, SUBTRACT>(out, sa, sb);
	case PhysicalType::INT32:
		return ExactAddSubFor<A, int32_t, SUBTRACT>(out, sa, sb);
	case PhysicalType::INT64:
		return ExactAddSubFor<A, int64_t, SUBTRACT>(out, sa, sb);
	default:
		return ExactAddSubFor<A, hugeint_t, SUBTRACT>(out, sa, sb);
	}
}

template <bool SUBTRACT>
scalar_function_t ExactAddSubDispatch(PhysicalType left, PhysicalType right, PhysicalType out, __int128 sa, __int128 sb) {
	switch (left) {
	case PhysicalType::INT16:
		return ExactAddSubFor<int16_t, SUBTRACT>(right, out, sa, sb);
	case PhysicalType::INT32:
		return ExactAddSubFor<int32_t, SUBTRACT>(right, out, sa, sb);
	case PhysicalType::INT64:
		return ExactAddSubFor<int64_t, SUBTRACT>(right, out, sa, sb);
	default:
		return ExactAddSubFor<hugeint_t, SUBTRACT>(right, out, sa, sb);
	}
}

//! Decimal + / - whose exact result can exceed 38 digits: the exact sum rounded HALF_UP to the result's scale, NULL
//! when it does not fit (or an operand does not fit 128 bits at that scale). Each operand is split at the result
//! scale into a quotient and a remainder, so nothing is scaled beyond the operands' own digits.
void WideDecimalAddSubKernel(DataChunk &args, ExpressionState &, Vector &result, int s1, int s2, int scale,
                             idx_t precision, bool subtract) {
	auto limit = To128(Hugeint::POWERS_OF_TEN[precision]);
	int fine = MaxValue(MaxValue(s1, s2), scale);
	auto unit = To128(Hugeint::POWERS_OF_TEN[fine - scale]);
	auto split = [&](__int128 v, int s, __int128 &q, __int128 &r) {
		if (s <= scale) {
			r = 0;
			return !__builtin_mul_overflow(v, To128(Hugeint::POWERS_OF_TEN[scale - s]), &q);
		}
		auto d = To128(Hugeint::POWERS_OF_TEN[s - scale]);
		q = v / d;
		r = (v % d) * To128(Hugeint::POWERS_OF_TEN[fine - s]);
		return true;
	};
	BinaryExecutor::Execute<hugeint_t, hugeint_t, hugeint_t>(
	    args.data[0], args.data[1], result, args.size(), [&](hugeint_t a, hugeint_t b) -> optional<hugeint_t> {
		    __int128 qa, ra, qb, rb;
		    if (!split(To128(a), s1, qa, ra) || !split(To128(b), s2, qb, rb)) {
			    return optional<hugeint_t>();
		    }
		    if (subtract) {
			    qb = -qb;
			    rb = -rb;
		    }
		    __int128 q, rem = ra + rb;
		    if (__builtin_add_overflow(qa, qb, &q) || __builtin_add_overflow(q, rem / unit, &q)) {
			    return optional<hugeint_t>();
		    }
		    rem %= unit;
		    if (q > 0 && rem < 0) {
			    q -= 1;
			    rem += unit;
		    } else if (q < 0 && rem > 0) {
			    q += 1;
			    rem -= unit;
		    }
		    if ((rem < 0 ? -rem : rem) * 2 >= unit) {
			    q += rem < 0 ? -1 : 1;
		    }
		    if (q >= limit || q <= -limit) {
			    return optional<hugeint_t>();
		    }
		    return From128<hugeint_t>(q);
	    });
}

ExprP SparkWideDecimalAddSub(Builder &b, ExprP left, int s1, ExprP right, int s2, const LogicalType &target,
                             bool subtract) {
	auto scale = int(DecimalType::GetScale(target));
	auto precision = idx_t(DecimalType::GetWidth(target));
	auto wide_left = LogicalType::DECIMAL(38, uint8_t(s1)), wide_right = LogicalType::DECIMAL(38, uint8_t(s2));
	auto wide_target = LogicalType::DECIMAL(38, uint8_t(scale));
	// distinct names: equal-looking expressions are deduplicated by name and arguments
	auto name = string(subtract ? "spark_decimal_subtract_wide@@" : "spark_decimal_add_wide@@") + to_string(precision);
	auto sum = b.Kernel(ScalarFunction(Identifier(name), {wide_left, wide_right}, wide_target,
	                                   [=](DataChunk &args, ExpressionState &state, Vector &out) {
		                                   WideDecimalAddSubKernel(args, state, out, s1, s2, scale, precision, subtract);
	                                   }),
	                    b.Cast(std::move(left), wide_left), b.Cast(std::move(right), wide_right));
	return b.Cast(std::move(sum), target);
}

ExprP SparkExactDecimalAddSub(Builder &b, ExprP left, const LogicalType &lt, ExprP right, const LogicalType &rt,
                              const LogicalType &target, bool subtract) {
	int scale = DecimalType::GetScale(target);
	__int128 sa = 1, sb = 1;
	for (int i = DecimalType::GetScale(lt); i < scale; i++) {
		sa *= 10;
	}
	for (int i = DecimalType::GetScale(rt); i < scale; i++) {
		sb *= 10;
	}
	auto fn = subtract ? ExactAddSubDispatch<true>(lt.InternalType(), rt.InternalType(), target.InternalType(), sa, sb)
	                   : ExactAddSubDispatch<false>(lt.InternalType(), rt.InternalType(), target.InternalType(), sa, sb);
	return b.Kernel(ScalarFunction(Identifier(subtract ? "spark_decimal_subtract_exact@@" : "spark_decimal_add_exact@@"),
	                               {lt, rt}, target, fn),
	                b.Cast(std::move(left), lt), b.Cast(std::move(right), rt));
}

//! In UTC a day-time interval is elapsed microseconds. Check the finite sum before constructing a timestamp:
//! DuckDB reserves +/-INT64_MAX for infinity, but Spark can produce either as a finite result.
template <bool SUBTRACT, bool CHECKED>
void UtcDayTimeOffset(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<timestamp_t, interval_t, timestamp_t>(
	    args.data[0], args.data[1], result, args.size(), [](timestamp_t ts, interval_t interval) -> optional<timestamp_t> {
		    if (!ts.IsFinite()) {
			    return ts;
		    }
		    // A stored INTERVAL loses its Spark range and may also contain calendar months.
		    // Move the date using DuckDB's calendar rules; don't materialize an intermediate timestamp.
		    auto base = hugeint_t(ts.value);
		    if (interval.months != 0) {
			    interval_t months {interval.months, 0, 0};
			    auto date = Timestamp::GetDate(ts);
			    auto shifted = Interval::Add(date, SUBTRACT ? Interval::Invert(months) : months);
			    base += hugeint_t(int64_t(shifted.days) - date.days) * hugeint_t(Interval::MICROS_PER_DAY);
		    }
		    auto delta = hugeint_t(interval.days) * hugeint_t(Interval::MICROS_PER_DAY) + hugeint_t(interval.micros);
		    // Spark subtracts by negating the interval first, even when the final sum would fit.
		    if (SUBTRACT && delta == hugeint_t(NumericLimits<int64_t>::Minimum())) {
			    if (CHECKED) {
				    return optional<timestamp_t>();
			    }
			    throw OutOfRangeException("[INTERVAL_ARITHMETIC_OVERFLOW] long overflow.");
		    }
		    auto sum = SUBTRACT ? base - delta : base + delta;
		    int64_t micros;
		    if (!Hugeint::TryCast(sum, micros)) {
			    if (CHECKED) {
				    return optional<timestamp_t>();
			    }
			    throw OutOfRangeException("long overflow in timestamp arithmetic");
		    }
		    auto value = timestamp_t(micros);
		    return value.IsFinite() ? optional<timestamp_t>(value) : optional<timestamp_t>();
	    });
}

template <bool CHECKED>
void UtcTimestampDifference(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<timestamp_t, timestamp_t, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](timestamp_t end, timestamp_t start) -> optional<interval_t> {
		    if (!end.IsFinite() || !start.IsFinite()) {
			    throw InvalidInputException("Cannot subtract infinite timestamps");
		    }
		    int64_t micros;
		    if (!Hugeint::TryCast(hugeint_t(end.value) - hugeint_t(start.value), micros)) {
			    if (CHECKED) {
				    return optional<interval_t>();
			    }
			    throw OutOfRangeException("long overflow in timestamp subtraction");
		    }
		    return Interval::FromMicro(micros);
	    });
}

//! + / - with a TIMESTAMP_NTZ operand: Spark computes with its wall clock (a TIMESTAMP next to it is cast to
//! TIMESTAMP_NTZ, which keeps the wall clock), never moving a DST gap time; NTZ +/- interval is a TIMESTAMP_NTZ
template <class OP, class CHECKED_OP, bool CHECKED>
ExprP BindNtzAddSub(FunctionBindExpressionInput &input, const char *duck_op) {
	auto subtract = string(duck_op) == "-";
	if (input.children.size() == 2) {
		Builder b(input.context);
		if (subtract && input.children[0]->GetReturnType() == LogicalType::TIMESTAMP &&
		    input.children[1]->GetReturnType() == LogicalType::TIMESTAMP && SessionZoneIsUtc(b)) {
			ScalarFunction fn(Identifier("spark_utc_timestamp_difference"), {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP},
			                  LogicalType::INTERVAL, UtcTimestampDifference<CHECKED>);
			fn.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
			fn.SetFallible();
			return AsIntervalRange(b.Kernel(fn, Arg(input, 0), Arg(input, 1)), 2, 5);
		}
		idx_t ts = !subtract && input.children[1]->GetReturnType() == LogicalType::TIMESTAMP ? 1 : 0;
		auto &interval = input.children[1 - ts]->GetReturnType();
		int start, end;
		if (input.children[ts]->GetReturnType() == LogicalType::TIMESTAMP &&
		    (interval == LogicalType::INTERVAL || (SparkIntervalRange(interval, start, end) && start >= 2)) &&
		    SessionZoneIsUtc(b)) {
			ScalarFunction fn(Identifier(subtract ? "spark_utc_subtract_day_time" : "spark_utc_add_day_time"),
			                  {LogicalType::TIMESTAMP, interval}, LogicalType::TIMESTAMP,
			                  subtract ? UtcDayTimeOffset<true, CHECKED> : UtcDayTimeOffset<false, CHECKED>);
			fn.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
			if (!CHECKED || interval == LogicalType::INTERVAL) {
				fn.SetFallible();
			}
			return b.Kernel(fn, Arg(input, ts), Arg(input, 1 - ts));
		}
	}
	if (input.children.size() == 2) {
		// TimeAdd of a TIMESTAMP in another session zone: months and days in the session's calendar, the rest added to
		// the instant, so across a DST change the wall clock moves by the elapsed time (TIMESTAMP '2024-03-10 00:00' +
		// INTERVAL '5' HOUR is 06:00 in America/Los_Angeles); TIMESTAMPTZ +/- INTERVAL does exactly that in DuckDB's
		// TimeZone, the session zone. A TIMESTAMP_NTZ (an alias type, not equal to TIMESTAMP) keeps its wall clock.
		Builder b(input.context);
		idx_t ts = !subtract && input.children[1]->GetReturnType() == LogicalType::TIMESTAMP ? 1 : 0;
		if (input.children[ts]->GetReturnType() == LogicalType::TIMESTAMP &&
		    input.children[1 - ts]->GetReturnType().id() == LogicalTypeId::INTERVAL && !SessionZoneIsUtc(b) &&
		    InSparkDialect(input.context)) {
			Value zone;
			if (input.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
				auto name = zone.ToString();
				auto interval = b.Cast(Arg(input, 1 - ts), LogicalType::INTERVAL);
				auto instant = b.Call("timezone", b.Constant(Value(name)), Arg(input, ts));
				auto moved = b.Op(duck_op, std::move(instant), std::move(interval));
				return b.Call("timezone", b.Constant(Value(name)), std::move(moved));
			}
		}
	}
	bool ntz = false, interval = false;
	for (auto &child : input.children) {
		if (IsNtzType(child->GetReturnType())) {
			child = RawNtzWall(std::move(child));
			ntz = true;
		} else if (child->GetReturnType().id() == LogicalTypeId::INTERVAL) {
			interval = true;
		}
	}
	auto result = BindAddSubMul<OP, CHECKED_OP, CHECKED>(input, duck_op);
	if (ntz && interval && result->GetReturnType().id() == LogicalTypeId::TIMESTAMP) {
		Builder b(input.context);
		return MarkNtz(b, std::move(result), true);
	}
	return result;
}

ExprP BindAdd(FunctionBindExpressionInput &input) {
	return BindNtzAddSub<AddOp, CheckedAddOp, false>(input, "+");
}
//! spark.sql.legacy.interval.enabled: DATE - DATE is SubtractDates' CalendarInterval of months and days
//! (DateTimeUtils.subtractDates: java.time.Period.between(start, end))
void LegacySubtractDatesKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<date_t, date_t, interval_t>(
	    args.data[0], args.data[1], result, args.size(), [](date_t end, date_t start) {
		    if (!end.IsFinite() || !start.IsFinite()) {
			    throw InvalidInputException("Cannot subtract infinite dates");
		    }
		    int32_t ey, em, ed, sy, sm, sd;
		    Date::Convert(end, ey, em, ed);
		    Date::Convert(start, sy, sm, sd);
		    int64_t months = (int64_t(ey) * 12 + em) - (int64_t(sy) * 12 + sm);
		    int64_t days = ed - sd;
		    if (months > 0 && days < 0) {
			    // the start moved by the months but one (plusMonths keeps the day within the month), then whole days
			    months--;
			    int64_t proleptic = int64_t(sy) * 12 + (sm - 1) + months;
			    auto year = int32_t(proleptic >= 0 ? proleptic / 12 : -((-proleptic + 11) / 12));
			    auto month = int32_t(proleptic - int64_t(year) * 12) + 1;
			    auto day = MinValue<int32_t>(sd, Date::MonthDays(year, month));
			    days = int64_t(end.days) - Date::FromDate(year, month, day).days;
		    } else if (months < 0 && days > 0) {
			    months++;
			    days -= Date::MonthDays(ey, em);
		    }
		    return interval_t {int32_t(months), int32_t(days), 0};
	    });
}

//! spark.sql.legacy.interval.enabled: a timestamp difference is SubtractTimestamps' CalendarInterval of microseconds
//! only (days are never filled)
void LegacyMicrosIntervalKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<interval_t, interval_t>(args.data[0], result, args.size(), [](interval_t value) {
		int64_t micros;
		if (__builtin_mul_overflow(int64_t(value.days), Interval::MICROS_PER_DAY, &micros) ||
		    __builtin_add_overflow(micros, value.micros, &micros) || value.months != 0) {
			throw InvalidInputException("long overflow");
		}
		return interval_t {0, 0, micros};
	});
}

ExprP BindSubtractBase(FunctionBindExpressionInput &input);

//! DATE / TIMESTAMP / TIMESTAMP_NTZ - DATE / TIMESTAMP / TIMESTAMP_NTZ under spark.sql.legacy.interval.enabled (read
//! when the subtraction is bound, like Spark's analyzer building SubtractDates / SubtractTimestamps): a
//! CalendarInterval
ExprP BindSubtract(FunctionBindExpressionInput &input) {
	if (input.children.size() != 2) {
		return BindSubtractBase(input);
	}
	auto kind = [](const LogicalType &type) {
		auto id = type.id();
		return id == LogicalTypeId::DATE ? 1 : (id == LogicalTypeId::TIMESTAMP || id == LogicalTypeId::TIMESTAMP_TZ) ? 2 : 0;
	};
	auto left_kind = kind(ArgType(input, 0)), right_kind = kind(ArgType(input, 1));
	if (!left_kind || !right_kind || !InSparkDialect(input.context) ||
	    !SparkConfBool(input.context, "spark.sql.legacy.interval.enabled")) {
		return BindSubtractBase(input);
	}
	Builder b(input.context);
	if (left_kind == 1 && right_kind == 1) {
		ScalarFunction fn(Identifier("spark_legacy_subtract_dates"), {LogicalType::DATE, LogicalType::DATE},
		                  LogicalType::INTERVAL, LegacySubtractDatesKernel);
		fn.SetFallible();
		return b.Cast(b.Kernel(fn, Arg(input, 0), Arg(input, 1)), SparkCalendarIntervalType());
	}
	auto result = BindSubtractBase(input);
	if (result->GetReturnType().id() != LogicalTypeId::INTERVAL || IsCalendarInterval(result->GetReturnType())) {
		return result;
	}
	ScalarFunction fn(Identifier("spark_legacy_micros_interval"), {LogicalType::INTERVAL}, LogicalType::INTERVAL,
	                  LegacyMicrosIntervalKernel);
	fn.SetFallible();
	return b.Cast(b.Kernel(fn, b.Cast(std::move(result), LogicalType::INTERVAL)), SparkCalendarIntervalType());
}

ExprP BindSubtractBase(FunctionBindExpressionInput &input) {
	// Dispatch before BindNtzAddSub strips the NTZ alias. String coercion for
	// NTZ, the reverse operand order and TRY_SUBTRACT have separate semantics.
	if (input.children.size() == 2 && input.children[0]->GetReturnType() == LogicalType::TIMESTAMP &&
	    IsString(ArgType(input, 1)) && AnsiEnabled(input.context)) {
		Builder b(input.context);
		if (!input.bind_data) {
			return SparkAnsiDatetimeMinusString(b, Arg(input, 0), Arg(input, 1));
		}
		if (input.bind_data->Cast<SubtractDateData>().value == SubtractDateKind::EPOCH) {
			auto epoch = b.Cast(b.Constant(Value::TIMESTAMPTZ(timestamp_tz_t(0))), LogicalType::TIMESTAMP);
			return b.Spark("subtract", Arg(input, 0), std::move(epoch));
		}
		// Keep query-relative special words and RHS subplans on the existing path.
	}
	if (input.children.size() == 2 && input.children[1]->GetReturnType() == LogicalType::TIMESTAMP &&
	    IsString(ArgType(input, 0)) && AnsiEnabled(input.context) && !input.bind_data) {
		// ANSI STRING - TIMESTAMP (AnsiTypeCoercion.DateTimeOperations casts the string to TIMESTAMP): the negation of
		// TIMESTAMP - STRING, which parses the string the same way
		Builder b(input.context);
		return b.Spark("negative", SparkAnsiDatetimeMinusString(b, Arg(input, 1), Arg(input, 0)));
	}
	if (input.children.size() == 2 && !AnsiEnabled(input.context) &&
	    ((IsKnownNtz(*input.children[0]) && IsString(ArgType(input, 1))) ||
	     (IsKnownNtz(*input.children[1]) && IsString(ArgType(input, 0))))) {
		// without ANSI the string is a DOUBLE (PromoteStrings), which a timestamp difference does not take
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the subtraction due to data "
		                      "type mismatch: it requires the (\"TIMESTAMP\" or \"TIMESTAMP WITHOUT TIME ZONE\") "
		                      "type, however a \"DOUBLE\" operand was given.");
	}
	if (input.children.size() == 2 && AnsiEnabled(input.context)) {
		// ANSI: a string next to a TIMESTAMP_NTZ takes its type (AnsiTypeCoercion.DateTimeOperations), and the
		// difference of the two is an INTERVAL DAY TO SECOND; a malformed string is CAST_INVALID_INPUT
		bool ntz_left = IsKnownNtz(*input.children[0]) && IsString(ArgType(input, 1));
		bool ntz_right = IsKnownNtz(*input.children[1]) && IsString(ArgType(input, 0));
		if (ntz_left || ntz_right) {
			Builder b(input.context);
			auto left = Arg(input, 0), right = Arg(input, 1);
			if (ntz_left) {
				right = SparkImplicitCast(b, std::move(right), NtzType());
			} else {
				left = SparkImplicitCast(b, std::move(left), NtzType());
			}
			return b.Spark("subtract", std::move(left), std::move(right));
		}
	}
	return BindNtzAddSub<SubOp, CheckedSubOp, false>(input, "-");
}
ExprP BindMultiply(FunctionBindExpressionInput &input) {
	return BindAddSubMul<MulOp, CheckedMulOp, false>(input, "*");
}
ExprP BindTryAdd(FunctionBindExpressionInput &input) {
	return BindNtzAddSub<AddOp, CheckedAddOp, true>(input, "+");
}
ExprP BindTrySubtract(FunctionBindExpressionInput &input) {
	return BindNtzAddSub<SubOp, CheckedSubOp, true>(input, "-");
}
ExprP BindTryMultiply(FunctionBindExpressionInput &input) {
	return BindAddSubMul<MulOp, CheckedMulOp, true>(input, "*");
}

//! Spark decimal division result type: DecimalPrecision rules with allowPrecisionLoss = true
LogicalType DecimalDivideType(const LogicalType &l, const LogicalType &r, bool allow_precision_loss = true) {
	int p1 = DecimalType::GetWidth(l), s1 = DecimalType::GetScale(l);
	int p2 = DecimalType::GetWidth(r), s2 = DecimalType::GetScale(r);
	int scale = MaxValue(6, s1 + p2 + 1);
	int precision = p1 - s1 + s2 + scale;
	if (!allow_precision_loss) {
		// DecimalPrecision (allowPrecisionLoss = false): integral and fraction digits capped at 38 each; when both
		// do not fit, the fraction gives up half the excess plus one digit
		int int_digits = MinValue(38, p1 - s1 + s2);
		int dec_digits = MinValue(38, MaxValue(6, s1 + p2 + 1));
		int diff = int_digits + dec_digits - 38;
		if (diff > 0) {
			dec_digits -= diff / 2 + 1;
			int_digits = 38 - dec_digits;
		}
		return LogicalType::DECIMAL(uint8_t(MinValue(int_digits + dec_digits, 38)), uint8_t(MinValue(dec_digits, 38)));
	}
	if (precision > 38) {
		int int_digits = precision - scale;
		int min_scale = MinValue(scale, 6);
		scale = MaxValue(38 - int_digits, min_scale);
		precision = 38;
	}
	return LogicalType::DECIMAL(uint8_t(precision), uint8_t(scale));
}

LogicalType AsDecimal(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		return LogicalType::DECIMAL(3, 0);
	case LogicalTypeId::SMALLINT:
		return LogicalType::DECIMAL(5, 0);
	case LogicalTypeId::INTEGER:
		return LogicalType::DECIMAL(10, 0);
	case LogicalTypeId::BIGINT:
		return LogicalType::DECIMAL(20, 0);
	case LogicalTypeId::DECIMAL:
		return type;
	default:
		return LogicalType::DECIMAL(38, 0);
	}
}

template <bool TRY>
ExprP BindDivideImpl(FunctionBindExpressionInput &input) {
	CheckArgs(input, "/", 2, 2);
	Builder b(input.context);
	auto left_decimal = DecimalOperandType(input.context, *input.children[0], ArgType(input, 0));
	auto right_decimal = DecimalOperandType(input.context, *input.children[1], ArgType(input, 1));
	NullDecimalOperand(input, left_decimal, right_decimal);
	auto left = Arg(input, 0);
	auto right = Arg(input, 1);
	// try_divide is TryEval(Divide): the operand types are checked when the call is analyzed, like `/`
	StrictArithmeticOperands(input.context, "/", left->GetReturnType(), right->GetReturnType());
	NumericOperands(b, left, right, "/", TRY);
	auto lt = Normalize(left->GetReturnType());
	auto rt = Normalize(right->GetReturnType());
	if (lt.id() == LogicalTypeId::INTERVAL && IsNumeric(rt)) {
		auto interval_type = left->GetReturnType();
		if (IsCalendarInterval(interval_type)) {
			return CalendarNumOperation(b, true, !TRY && AnsiEnabled(input.context), std::move(left), std::move(right));
		}
		const char *name = TRY ? "try_interval_divide" : IsIntegral(rt) ? "interval_divide_integral" : "interval_divide";
		return KeepIntervalRange(b.Spark(name, std::move(left),
		                                 b.Cast(std::move(right), LogicalType::DOUBLE)),
		                         interval_type, true);
	}
	if (!TRY && AnsiEnabled(input.context) && IsNumeric(rt)) {
		right = AnsiNonZero(b, std::move(right), left->Copy());
	}
	if ((IsDecimal(lt) || IsDecimal(rt)) && !IsFloating(lt) && !IsFloating(rt)) {
		auto result_type = DecimalDivideType(IsDecimal(lt) ? lt : left_decimal, IsDecimal(rt) ? rt : right_decimal,
		                                     SparkConfBool(input.context, "spark.sql.decimalOperations.allowPrecisionLoss"));
		auto left_type = IsDecimal(lt) ? lt : left_decimal;
		auto right_type = IsDecimal(rt) ? rt : right_decimal;
		auto wide_left = LogicalType::DECIMAL(38, DecimalType::GetScale(left_type));
		auto wide_right = LogicalType::DECIMAL(38, DecimalType::GetScale(right_type));
		auto precision = idx_t(DecimalType::GetWidth(result_type));
		vector<ExprP> inputs;
		if (!TRY && AnsiEnabled(input.context)) {
			inputs.push_back(left->Copy());
			inputs.push_back(right->Copy());
		}
		auto quotient = b.Kernel(
		    ScalarFunction(Identifier("spark_decimal_divide@@" + to_string(precision)), {wide_left, wide_right},
		                   LogicalType::DECIMAL(38, DecimalType::GetScale(result_type)),
		                   [precision](DataChunk &args, ExpressionState &state, Vector &out) {
			                   DecimalDivideKernel(args, state, out, precision);
		                   }),
		    b.Cast(std::move(left), wide_left), b.Cast(std::move(right), wide_right));
		auto result = b.Cast(std::move(quotient), result_type);
		if (!inputs.empty()) {
			// the divisor is not zero here (AnsiNonZero): NULL is an overflow
			return AnsiDecimalOverflowCheck(b, std::move(result), std::move(inputs), result_type);
		}
		return result;
	}
	return b.Kernel(ScalarFunction(Identifier("spark_divide"), {LogicalType::DOUBLE, LogicalType::DOUBLE},
	                               LogicalType::DOUBLE, DoubleDivideKernel),
	                b.Cast(std::move(left), LogicalType::DOUBLE), b.Cast(std::move(right), LogicalType::DOUBLE));
}

ExprP BindDivide(FunctionBindExpressionInput &input) {
	return BindDivideImpl<false>(input);
}
ExprP BindTryDivide(FunctionBindExpressionInput &input) {
	return BindDivideImpl<true>(input);
}

ExprP BindDiv(FunctionBindExpressionInput &input) {
	CheckArgs(input, "div", 2, 2);
	Builder b(input.context);
	auto left_decimal = DecimalOperandType(input.context, *input.children[0], ArgType(input, 0));
	auto right_decimal = DecimalOperandType(input.context, *input.children[1], ArgType(input, 1));
	NullDecimalOperand(input, left_decimal, right_decimal);
	auto left = Arg(input, 0);
	auto right = Arg(input, 1);
	StrictArithmeticOperands(input.context, "div", left->GetReturnType(), right->GetReturnType());
	NumericOperands(b, left, right, "div");
	auto lt = Normalize(left->GetReturnType());
	auto rt = Normalize(right->GetReturnType());
	if (lt.id() == LogicalTypeId::INTERVAL && rt.id() == LogicalTypeId::INTERVAL) {
		int l_start, l_end, r_start, r_end;
		if (SparkIntervalRange(left->GetReturnType(), l_start, l_end) &&
		    SparkIntervalRange(right->GetReturnType(), r_start, r_end) && (l_start < 2) != (r_start < 2)) {
			// IntegralDivide's operands need a common type: none between year-month and day-time
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"div\" due to data type "
			                      "mismatch: the left and right operands of the binary operator have incompatible types "
			                      "(\"%s\" and \"%s\").",
			                      StringUtil::Upper(SparkTypeName(left->GetReturnType())),
			                      StringUtil::Upper(SparkTypeName(right->GetReturnType())));
		}
		return b.Spark("interval_div", std::move(left), std::move(right));
	}
	if (AnsiEnabled(input.context) && IsNumeric(rt)) {
		right = AnsiNonZero(b, std::move(right), left->Copy());
	}
	if (IsIntegral(lt) && IsIntegral(rt)) {
		return b.Kernel(ScalarFunction(Identifier("spark_div"), {LogicalType::BIGINT, LogicalType::BIGINT},
		                               LogicalType::BIGINT, IntDivKernel),
		                b.Cast(std::move(left), LogicalType::BIGINT), b.Cast(std::move(right), LogicalType::BIGINT));
	}
	if ((IsDecimal(lt) || IsDecimal(rt)) && (IsDecimal(lt) || IsIntegral(lt)) && (IsDecimal(rt) || IsIntegral(rt))) {
		// Spark: both operands are cast (NULL on overflow) to the wider decimal type, the quotient is truncated and
		// wrapped to a BIGINT (Decimal.toLong)
		auto ld = IsDecimal(lt) ? lt : left_decimal;
		auto rd = IsDecimal(rt) ? rt : right_decimal;
		int s1 = DecimalType::GetScale(ld), s2 = DecimalType::GetScale(rd);
		int scale = MaxValue(s1, s2);
		int precision = MaxValue(DecimalType::GetWidth(ld) - s1, DecimalType::GetWidth(rd) - s2) + scale;
		auto wider = LogicalType::DECIMAL(uint8_t(MinValue(precision, 38)), uint8_t(MinValue(scale, 38)));
		auto common = LogicalType::DECIMAL(38, uint8_t(MinValue(scale, 38)));
		auto l = b.Cast(SparkCast(b, std::move(left), wider), common);
		auto r = b.Cast(SparkCast(b, std::move(right), wider), common);
		return b.Kernel(ScalarFunction(Identifier("spark_div_decimal"), {common, common}, LogicalType::BIGINT,
		                               DecimalIntDivKernel),
		                std::move(l), std::move(r));
	}
	return b.Kernel(ScalarFunction(Identifier("spark_div"), {LogicalType::DOUBLE, LogicalType::DOUBLE},
	                               LogicalType::BIGINT, DoubleDivTruncKernel),
	                b.Cast(std::move(left), LogicalType::DOUBLE), b.Cast(std::move(right), LogicalType::DOUBLE));
}

ExprP BindRemainder(FunctionBindExpressionInput &input) {
	CheckArgs(input, "%", 2, 2);
	Builder b(input.context);
	auto left_decimal = DecimalOperandType(input.context, *input.children[0], ArgType(input, 0));
	auto right_decimal = DecimalOperandType(input.context, *input.children[1], ArgType(input, 1));
	NullDecimalOperand(input, left_decimal, right_decimal);
	auto left = Arg(input, 0);
	auto right = Arg(input, 1);
	if (IsNull(left->GetReturnType()) && IsNull(right->GetReturnType())) {
		// two untyped NULLs: Remainder's NumericType takes its default, DOUBLE (mod(null, null) is DOUBLE)
		left = b.Cast(std::move(left), LogicalType::DOUBLE);
		right = b.Cast(std::move(right), LogicalType::DOUBLE);
	}
	StrictArithmeticOperands(input.context, "%", left->GetReturnType(), right->GetReturnType());
	NumericOperands(b, left, right, "%");
	auto lt = Normalize(left->GetReturnType());
	auto rt = Normalize(right->GetReturnType());
	if (AnsiEnabled(input.context) && IsNumeric(rt)) {
		right = AnsiNonZero(b, std::move(right), left->Copy());
	}
	if (IsIntegral(lt) && IsIntegral(rt)) {
		auto type = WiderIntegral(lt, rt);
		scalar_function_t fn;
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			fn = IntRemainderKernel<int8_t>;
			break;
		case LogicalTypeId::SMALLINT:
			fn = IntRemainderKernel<int16_t>;
			break;
		case LogicalTypeId::INTEGER:
			fn = IntRemainderKernel<int32_t>;
			break;
		default:
			fn = IntRemainderKernel<int64_t>;
			break;
		}
		return b.Kernel(ScalarFunction(Identifier("spark_remainder"), {type, type}, type, fn),
		                b.Cast(std::move(left), type), b.Cast(std::move(right), type));
	}
	if (IsFloating(lt) || IsFloating(rt)) {
		// FLOAT with FLOAT or an integer stays FLOAT in Spark; DOUBLE or a decimal makes it DOUBLE
		bool stays_float = (lt.id() == LogicalTypeId::FLOAT || IsIntegral(lt)) && (rt.id() == LogicalTypeId::FLOAT || IsIntegral(rt));
		if (AnsiEnabled(input.context) && !(lt.id() == LogicalTypeId::FLOAT && rt.id() == LogicalTypeId::FLOAT)) {
			stays_float = false; // AnsiTypeCoercion: an integer with FLOAT widens to DOUBLE
		}
		auto result = b.Kernel(ScalarFunction(Identifier("spark_remainder"), {LogicalType::DOUBLE, LogicalType::DOUBLE},
		                                      LogicalType::DOUBLE, DoubleRemainderKernel),
		                       b.Cast(std::move(left), LogicalType::DOUBLE), b.Cast(std::move(right), LogicalType::DOUBLE));
		return stays_float ? b.Cast(std::move(result), LogicalType::FLOAT) : std::move(result);
	}
	// integers mixed with decimals; anything else (intervals, ...) is a type error as in Spark
	if (!(IsDecimal(lt) || IsIntegral(lt)) || !(IsDecimal(rt) || IsIntegral(rt))) {
		throw BinderException("[DATATYPE_MISMATCH] %% requires numeric operands, got %s and %s", SparkTypeName(lt),
		                      SparkTypeName(rt));
	}
	// decimals: NULL when dividing by zero; the type is Spark's DecimalPrecision rule for `%`:
	// scale max(s1, s2), precision min(p1 - s1, p2 - s2) + scale, reduced to 38 digits
	auto ld = IsDecimal(lt) ? lt : left_decimal;
	auto rd = IsDecimal(rt) ? rt : right_decimal;
	int s1 = DecimalType::GetScale(ld), s2 = DecimalType::GetScale(rd);
	int scale = MaxValue(s1, s2);
	int precision = MinValue(DecimalType::GetWidth(ld) - s1, DecimalType::GetWidth(rd) - s2) + scale;
	auto result_type = AdjustDecimal(precision, scale);
	auto common = LogicalType::DECIMAL(38, uint8_t(scale));
	auto remainder = b.Op("%", b.Cast(std::move(left), common), ZeroToNull(b, b.Cast(std::move(right), common)));
	return b.Cast(std::move(remainder), result_type);
}

ExprP BindNegative(FunctionBindExpressionInput &input) {
	CheckArgs(input, "negative", 1, 1);
	Builder b(input.context);
	auto child = UnaryNumericOperand(b, Arg(input, 0));
	auto type = Normalize(child->GetReturnType());
	if (type.id() == LogicalTypeId::INTERVAL) {
		// the minimum value overflows (INTERVAL_ARITHMETIC_OVERFLOW)
		auto interval_type = child->GetReturnType();
		return KeepIntervalRange(
		    b.Spark("interval_subtract", b.Constant(Value::INTERVAL(interval_t {0, 0, 0})), std::move(child)),
		    interval_type, false);
	}
	if (IsIntegral(type)) {
		return b.Kernel(NegateFunction(type, AnsiEnabled(input.context)), std::move(child));
	}
	vector<ExprP> args;
	args.push_back(std::move(child));
	return b.Call("-", std::move(args), true);
}

//! CAST(x AS INTERVAL <range>): a year-month range is a number of months, a day-time range microseconds. A number
//! counts the range's last field (CAST(5 AS INTERVAL HOUR) is 5 hours, INTERVAL YEAR TO MONTH counts months), a string
//! must have the range's layout (`[+-]d h:m:s.f`), an interval is cut to the last field.
struct IntervalRange {
	bool year_month;
	int first, last;     // 0 YEAR / DAY, 1 MONTH / HOUR, 2 MINUTE, 3 SECOND
	string name;
};

bool ParseIntervalRange(const string &text, IntervalRange &range) {
	auto upper = StringUtil::Upper(text);
	auto to = upper.find(" TO ");
	string first = to == string::npos ? upper : upper.substr(0, to);
	string last = to == string::npos ? upper : upper.substr(to + 4);
	static const char *YM[] = {"YEAR", "MONTH"};
	static const char *DT[] = {"DAY", "HOUR", "MINUTE", "SECOND"};
	range.name = upper;
	range.year_month = false;
	range.first = range.last = -1;
	for (int i = 0; i < 2; i++) {
		if (first == YM[i]) {
			range.year_month = true;
			range.first = i;
		}
		if (last == YM[i]) {
			range.last = i;
		}
	}
	if (!range.year_month) {
		for (int i = 0; i < 4; i++) {
			if (first == DT[i]) {
				range.first = i;
			}
			if (last == DT[i]) {
				range.last = i;
			}
		}
	}
	return range.first >= 0 && range.last >= range.first;
}

bool IntervalRangeKind(const string &text, bool &year_month, string &name) {
	IntervalRange range;
	if (!ParseIntervalRange(text, range)) {
		return false;
	}
	year_month = range.year_month;
	name = range.name;
	return true;
}

bool IntervalRangeFields(const string &text, int &lo, int &hi) {
	IntervalRange range;
	if (!ParseIntervalRange(text, range)) {
		return false;
	}
	int base = range.year_month ? 0 : 2;
	lo = base + range.first;
	hi = base + range.last;
	return true;
}

//! the microseconds of one unit of the range's last field (a year in months for YEAR)
int64_t IntervalRangeUnit(const IntervalRange &range) {
	if (range.year_month) {
		return range.last == 0 ? 12 : 1;
	}
	static const int64_t UNITS[] = {Interval::MICROS_PER_DAY, Interval::MICROS_PER_HOUR, Interval::MICROS_PER_MINUTE,
	                                Interval::MICROS_PER_SEC};
	return UNITS[range.last];
}

[[noreturn]] void ThrowIntervalOverflow(const string &value, const string &source, const IntervalRange &range) {
	if (source == "STRING" && range.year_month) {
		// IntervalUtils.safeToInterval: an IllegalArgumentException without an error class (ANSI or not)
		throw InvalidInputException("Error parsing interval year-month string: integer overflow");
	}
	if (source == "STRING") {
		// IntervalUtils.castStringToDTInterval: a number past a LONG does not match the pattern, a field out of its
		// range fails a requirement; both IllegalArgumentExceptions without an error class (ANSI or not)
		throw InvalidInputException("Interval string does not match day-time format when cast to interval %s: %s",
		                            StringUtil::Lower(range.name), value);
	}
	throw InvalidInputException("[CAST_OVERFLOW] The value %s of the type \"%s\" cannot be cast to \"INTERVAL %s\" due "
	                            "to an overflow. Use `try_cast` to tolerate overflow and return NULL instead.",
	                            value, source, range.name);
}

Value IntervalFromRangeValue(__int128 amount, const IntervalRange &range, const string &shown, const string &source) {
	if (range.year_month) {
		if (amount > NumericLimits<int32_t>::Maximum() || amount < NumericLimits<int32_t>::Minimum()) {
			ThrowIntervalOverflow(shown, source, range);
		}
		return Value::INTERVAL(interval_t {int32_t(amount), 0, 0});
	}
	if (amount > NumericLimits<int64_t>::Maximum() || amount < NumericLimits<int64_t>::Minimum()) {
		ThrowIntervalOverflow(shown, source, range);
	}
	int64_t micros = int64_t(amount);
	return Value::INTERVAL(interval_t {0, int32_t(micros / Interval::MICROS_PER_DAY), micros % Interval::MICROS_PER_DAY});
}

//! a decimal's text as an unscaled integer and a scale
void SplitDecimalText(const string &text, __int128 &unscaled, int &scale) {
	unscaled = 0;
	scale = 0;
	bool negative = false, fraction = false;
	for (char c : text) {
		if (c == '-') {
			negative = true;
		} else if (c == '.') {
			fraction = true;
		} else if (c >= '0' && c <= '9') {
			unscaled = unscaled * 10 + (c - '0');
			scale += fraction ? 1 : 0;
		}
	}
	if (negative) {
		unscaled = -unscaled;
	}
}

Value NumberToIntervalRange(const Value &value, const LogicalType &type, const IntervalRange &range) {
	__int128 unscaled;
	int scale = 0;
	if (type.id() == LogicalTypeId::DECIMAL) {
		SplitDecimalText(value.ToString(), unscaled, scale);
	} else {
		// built from the unsigned halves: shifting a negative signed value is undefined (UBSan)
		auto hugeint = value.GetValue<hugeint_t>();
		unscaled = __int128((static_cast<unsigned __int128>(uint64_t(hugeint.upper)) << 64) | hugeint.lower);
	}
	__int128 divisor = 1;
	for (int i = 0; i < scale; i++) {
		divisor *= 10;
	}
	__int128 product = unscaled * IntervalRangeUnit(range);
	__int128 quotient = product / divisor, remainder = product % divisor;
	if ((remainder < 0 ? -remainder : remainder) * 2 >= divisor) {
		quotient += product < 0 ? -1 : 1; // HALF_UP
	}
	return IntervalFromRangeValue(quotient, range, value.ToString(), SparkTypeName(type));
}

//! IntervalUtils.castStringToYMInterval / castStringToDTInterval also read the ANSI literal of exactly the target
//! range (INTERVAL [+|-]'[+|-]3-1' YEAR TO MONTH, any case): the quoted text, negated by the outer sign. False when
//! `text` is not of that form.
bool UnwrapIntervalLiteralText(const string &text, const IntervalRange &range, string &inner) {
	static const char *YM[] = {"YEAR", "MONTH"};
	static const char *DT[] = {"DAY", "HOUR", "MINUTE", "SECOND"};
	if (text.size() < 9 || !StringUtil::CIEquals(text.substr(0, 8), "interval") || !StringUtil::CharacterIsSpace(text[8])) {
		return false;
	}
	idx_t pos = 8;
	auto spaces = [&]() {
		idx_t start = pos;
		while (pos < text.size() && StringUtil::CharacterIsSpace(text[pos])) {
			pos++;
		}
		return pos > start;
	};
	spaces();
	bool negative = false;
	if (pos < text.size() && (text[pos] == '+' || text[pos] == '-')) {
		negative = text[pos] == '-';
		pos++;
	}
	if (pos >= text.size() || text[pos] != '\'') {
		return false;
	}
	auto close = text.find('\'', pos + 1);
	if (close == string::npos) {
		return false;
	}
	auto body = text.substr(pos + 1, close - pos - 1);
	pos = close + 1;
	vector<string> words;
	for (int field = range.first; field <= range.last; field++) {
		if (field > range.first) {
			words.push_back("TO");
		}
		words.push_back(range.year_month ? YM[field] : DT[field]);
		if (field == range.first && range.first != range.last) {
			field = range.last - 1; // FIRST TO LAST
		}
	}
	for (auto &word : words) {
		if (!spaces() || text.size() - pos < word.size() || !StringUtil::CIEquals(text.substr(pos, word.size()), word)) {
			return false;
		}
		pos += word.size();
	}
	if (pos != text.size()) {
		return false;
	}
	if (negative) {
		// the outer sign negates the inner one
		if (!body.empty() && body[0] == '-') {
			body[0] = '+';
		} else if (!body.empty() && body[0] == '+') {
			body[0] = '-';
		} else {
			body = "-" + body;
		}
	}
	inner = body;
	return true;
}

Value StringToIntervalRange(const string &raw, const IntervalRange &range, bool &valid) {
	valid = false;
	auto text = raw;
	StringUtil::Trim(text);
	string inner;
	if (UnwrapIntervalLiteralText(text, range, inner)) {
		text = inner;
	}
	size_t pos = 0;
	bool negative = false;
	if (pos < text.size() && (text[pos] == '+' || text[pos] == '-')) {
		negative = text[pos] == '-';
		pos++;
	}
	auto number = [&](__int128 &out, idx_t &digits) {
		out = 0;
		digits = 0;
		while (pos < text.size() && text[pos] >= '0' && text[pos] <= '9') {
			out = out * 10 + (text[pos] - '0');
			digits++;
			pos++;
			if (out > (__int128)1 << 100) {
				return false;
			}
		}
		return digits > 0;
	};
	auto expect = [&](char c) {
		if (pos < text.size() && text[pos] == c) {
			pos++;
			return true;
		}
		return false;
	};
	__int128 total = 0;
	if (range.year_month) {
		__int128 a, b = 0;
		idx_t digits;
		if (!number(a, digits)) {
			return Value();
		}
		if (range.first == 0 && range.last == 1) {
			if (!expect('-') || !number(b, digits) || b > 11) {
				return Value();
			}
			total = a * 12 + b;
		} else {
			total = range.first == 0 ? a * 12 : a;
		}
	} else {
		static const int64_t UNITS[] = {Interval::MICROS_PER_DAY, Interval::MICROS_PER_HOUR, Interval::MICROS_PER_MINUTE,
		                                Interval::MICROS_PER_SEC};
		for (int field = range.first; field <= range.last; field++) {
			if (field > range.first && !expect(field == 1 ? ' ' : ':')) {
				return Value();
			}
			__int128 amount;
			idx_t digits;
			if (!number(amount, digits)) {
				return Value();
			}
			if (field > range.first && ((field == 1 && amount > 23) || (field >= 2 && amount > 59))) {
				return Value();
			}
			total += amount * UNITS[field];
			if (field == 3 && expect('.')) {
				__int128 fraction;
				if (!number(fraction, digits) || digits > 9) {
					return Value();
				}
				for (idx_t i = digits; i < 6; i++) {
					fraction *= 10;
				}
				for (idx_t i = 6; i < digits; i++) {
					fraction /= 10;
				}
				total += fraction;
			}
		}
	}
	if (pos != text.size()) {
		return Value();
	}
	valid = true;
	return IntervalFromRangeValue(negative ? -total : total, range, raw, "STRING");
}

Value IntervalToIntervalRange(const interval_t &value, const IntervalRange &range) {
	if (range.year_month) {
		int64_t months = value.months;
		if (range.last == 0) {
			months = months / 12 * 12;
		}
		return Value::INTERVAL(interval_t {int32_t(months), 0, 0});
	}
	int64_t micros = int64_t(value.days) * Interval::MICROS_PER_DAY + value.micros;
	int64_t unit = range.last == 3 ? 1 : IntervalRangeUnit(range); // the seconds keep their fraction
	micros = micros / unit * unit;
	return Value::INTERVAL(interval_t {value.months, int32_t(micros / Interval::MICROS_PER_DAY), micros % Interval::MICROS_PER_DAY});
}

//! interval_typed(x, range): a typed interval literal (INTERVAL '1' DAY, INTERVAL 2 HOURS 3 MINUTES) as the Spark
//! interval type of its range (the tokenizer writes the range of the written fields)
ExprP BindIntervalTyped(FunctionBindExpressionInput &input) {
	CheckArgs(input, "interval_typed", 2, 2);
	auto value = Arg(input, 0);
	auto range_text = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
	if (value->GetReturnType().id() != LogicalTypeId::INTERVAL) {
		return value;
	}
	if (StringUtil::StartsWith(range_text, "MIXED ")) {
		// a literal mixing year-month and day-time fields the grammar did not see (ApplyLegacyIntervalToCall)
		if (!SparkConfBool(input.context, "spark.sql.legacy.interval.enabled")) {
			throw ParserException(range_text.substr(6));
		}
		range_text = "CALENDAR";
	}
	if (range_text == "CALENDAR") {
		return BoundCastExpression::Create(std::move(value), SparkCalendarIntervalType(),
		                                   BoundCastInfo(DefaultCasts::ReinterpretCast));
	}
	int start, end;
	if (!IntervalRangeFields(range_text, start, end)) {
		throw InternalException("unknown interval range " + range_text);
	}
	return BoundCastExpression::Create(std::move(value), SparkIntervalType(start, end),
	                                   BoundCastInfo(DefaultCasts::ReinterpretCast));
}

//! interval_range_cast(x, range, try)
ExprP BindIntervalRangeCast(FunctionBindExpressionInput &input) {
	CheckArgs(input, "interval_range_cast", 3, 3);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	IntervalRange range;
	auto range_text = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
	if (!ParseIntervalRange(range_text, range)) {
		throw InternalException("unknown interval range " + range_text);
	}
	bool is_try = ExpressionExecutor::EvaluateScalar(input.context, *input.children[2]).GetValue<bool>();
	int range_start, range_end;
	if (!IntervalRangeFields(range_text, range_start, range_end)) {
		throw InternalException("unknown interval range " + range_text);
	}
	auto result_type = SparkIntervalType(range_start, range_end);
	if (type.id() == LogicalTypeId::INTERVAL && value->IsFoldable()) {
		// a year-month interval is not a day-time one (the types are told apart by the value, only a constant is checked)
		Value constant;
		try {
			constant = ExpressionExecutor::EvaluateScalar(input.context, *value);
		} catch (std::exception &) {
			// a failing operand (1 DAY / 0, an overflow) raises when it is evaluated, not when a branch that is never taken is bound
		}
		if (!constant.IsNull()) {
			auto interval = constant.GetValue<interval_t>();
			bool has_months = interval.months != 0, has_time = interval.days != 0 || interval.micros != 0;
			if ((range.year_month && has_time) || (!range.year_month && has_months)) {
				throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data "
				                      "type mismatch: cannot cast \"INTERVAL %s\" to \"INTERVAL %s\".",
				                      range.year_month ? "DAY TO SECOND" : "YEAR TO MONTH", range.name);
			}
		}
	}
	bool number = IsIntegral(type) || IsDecimal(type);
	if (!number && !IsString(type) && type.id() != LogicalTypeId::INTERVAL) {
		if (IsNull(type)) {
			return b.NullOf(result_type);
		}
		throw BinderException("[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve the cast due to data type "
		                      "mismatch: cannot cast \"%s\" to \"INTERVAL %s\".",
		                      StringUtil::Upper(SparkTypeName(type)), range.name);
	}
	ScalarFunction function(Identifier("spark_interval_range_cast@@" + range.name + (is_try ? "@@try" : "")), {type}, result_type,
	                        [type, range, is_try](DataChunk &args, ExpressionState &, Vector &result) {
		                        auto count = args.size();
		                        result.SetVectorType(VectorType::FLAT_VECTOR);
		                        auto out_data = FlatVector::GetDataMutable<interval_t>(result);
		                        auto &out_validity = FlatVector::ValidityMutable(result);
		                        for (idx_t i = 0; i < count; i++) {
			                        auto item = args.data[0].GetValue(i);
			                        Value out;
			                        if (item.IsNull()) {
				                        out = Value(LogicalType::INTERVAL);
			                        } else {
				                        try {
					                        if (type.id() == LogicalTypeId::INTERVAL) {
						                        out = IntervalToIntervalRange(item.GetValue<interval_t>(), range);
					                        } else if (type.id() == LogicalTypeId::VARCHAR) {
						                        bool valid;
						                        out = StringToIntervalRange(item.ToString(), range, valid);
						                        if (!valid) {
							                        if (!is_try) {
								                        throw InvalidInputException(
								                            "Interval string does not match %s format when cast to "
								                            "interval %s: %s",
								                            range.year_month ? "year-month" : "day-time",
								                            StringUtil::Lower(range.name), item.ToString());
							                        }
							                        out = Value(LogicalType::INTERVAL);
						                        }
					                        } else {
						                        out = NumberToIntervalRange(item, type, range);
					                        }
				                        } catch (InvalidInputException &) {
					                        if (!is_try) {
						                        throw;
					                        }
					                        out = Value(LogicalType::INTERVAL);
				                        }
			                        }
			                        if (out.IsNull()) {
				                        out_validity.SetInvalid(i);
			                        } else {
				                        out_data[i] = out.GetValue<interval_t>();
			                        }
		                        }
		                        if (count == 1 && args.AllConstant()) {
			                        result.SetVectorType(VectorType::CONSTANT_VECTOR);
		                        }
	                        });
	function.SetFallible();
	return b.Kernel(function, std::move(value));
}

//! The sort key type of a nested type: DuckDB orders a NULL element or field after every value, Spark before: a
//! nested element / field becomes STRUCT(n BOOLEAN (is not NULL), v key), which DuckDB orders NULL first
bool NeedsOrderKey(const LogicalType &type) {
	auto id = type.id();
	return id == LogicalTypeId::LIST || id == LogicalTypeId::ARRAY || id == LogicalTypeId::STRUCT;
}

LogicalType OrderKeyElementType(const LogicalType &type);

LogicalType OrderKeyType(const LogicalType &type_in) {
	auto type = Normalize(type_in);
	if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
		auto child = type.id() == LogicalTypeId::LIST ? ListType::GetChildType(type) : ArrayType::GetChildType(type);
		return LogicalType::LIST(OrderKeyElementType(child));
	}
	if (type.id() == LogicalTypeId::STRUCT) {
		child_list_t<LogicalType> fields;
		for (auto &field : StructType::GetChildTypes(type)) {
			fields.emplace_back(field.first, OrderKeyElementType(field.second));
		}
		return LogicalType::STRUCT(std::move(fields));
	}
	return type;
}

//! A NULL element of one of these types is the smallest BIGINT instead of a flag next to the value: a flat key,
//! cheaper to sort and compare than STRUCT(n, v)
bool IsFlatOrderKey(const LogicalType &type_in) {
	auto type = Normalize(type_in);
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::DATE:
		return true;
	case LogicalTypeId::DECIMAL:
		return DecimalType::GetWidth(type) <= 9;
	default:
		return false;
	}
}

LogicalType OrderKeyElementType(const LogicalType &type) {
	if (IsFlatOrderKey(type)) {
		return LogicalType::BIGINT;
	}
	child_list_t<LogicalType> fields;
	fields.emplace_back("n", LogicalType::BOOLEAN);
	fields.emplace_back("v", OrderKeyType(type));
	return LogicalType::STRUCT(std::move(fields));
}

void OrderKeyConvert(Vector &in, const LogicalType &type_in, idx_t count, Vector &out);

//! out is STRUCT(n, v): n tells a NULL element / field, v is its key
template <class T>
void FlatOrderKeyValues(Vector &in, idx_t count, Vector &out) {
	auto data = FlatVector::GetData<T>(in);
	auto result = FlatVector::GetDataMutable<int64_t>(out);
	auto &validity = FlatVector::Validity(in);
	for (idx_t i = 0; i < count; i++) {
		result[i] = validity.RowIsValid(i) ? int64_t(data[i]) : NumericLimits<int64_t>::Minimum();
	}
}

void OrderKeyElement(Vector &in, const LogicalType &type, idx_t count, Vector &out) {
	in.Flatten(count);
	if (IsFlatOrderKey(type)) {
		out.SetVectorType(VectorType::FLAT_VECTOR);
		FlatVector::SetValidity(out, ValidityMask(count));
		switch (in.GetType().InternalType()) {
		case PhysicalType::BOOL:
			FlatOrderKeyValues<bool>(in, count, out);
			break;
		case PhysicalType::INT8:
			FlatOrderKeyValues<int8_t>(in, count, out);
			break;
		case PhysicalType::INT16:
			FlatOrderKeyValues<int16_t>(in, count, out);
			break;
		case PhysicalType::INT32:
			FlatOrderKeyValues<int32_t>(in, count, out);
			break;
		case PhysicalType::UINT8:
			FlatOrderKeyValues<uint8_t>(in, count, out);
			break;
		case PhysicalType::UINT16:
			FlatOrderKeyValues<uint16_t>(in, count, out);
			break;
		default:
			FlatOrderKeyValues<uint32_t>(in, count, out);
			break;
		}
		return;
	}
	auto &fields = StructVector::GetEntries(out);
	fields[0].SetVectorType(VectorType::FLAT_VECTOR);
	auto present = FlatVector::GetDataMutable<bool>(fields[0]);
	auto &validity = FlatVector::Validity(in);
	for (idx_t i = 0; i < count; i++) {
		present[i] = validity.RowIsValid(i);
	}
	OrderKeyConvert(in, type, count, fields[1]);
}

void OrderKeyConvert(Vector &in, const LogicalType &type_in, idx_t count, Vector &out) {
	auto type = Normalize(type_in);
	if (!NeedsOrderKey(type)) {
		out.Reference(in);
		return;
	}
	in.Flatten(count);
	out.SetVectorType(VectorType::FLAT_VECTOR);
	if (type.id() == LogicalTypeId::STRUCT) {
		auto &types = StructType::GetChildTypes(type);
		auto &in_fields = StructVector::GetEntries(in);
		auto &out_fields = StructVector::GetEntries(out);
		for (idx_t j = 0; j < types.size(); j++) {
			OrderKeyElement(in_fields[j], types[j].second, count, out_fields[j]);
		}
	} else {
		auto out_entries = FlatVector::GetDataMutable<list_entry_t>(out);
		idx_t child_count;
		optional_ptr<Vector> child;
		LogicalType child_type;
		if (type.id() == LogicalTypeId::LIST) {
			auto in_entries = FlatVector::GetData<list_entry_t>(in);
			for (idx_t i = 0; i < count; i++) {
				out_entries[i] = in_entries[i];
			}
			child_count = ListVector::GetListSize(in);
			child = ListVector::GetChildMutable(in);
			child_type = ListType::GetChildType(type);
		} else {
			auto size = ArrayType::GetSize(type);
			for (idx_t i = 0; i < count; i++) {
				out_entries[i] = list_entry_t(i * size, size);
			}
			child_count = count * size;
			child = ArrayVector::GetChildMutable(in);
			child_type = ArrayType::GetChildType(type);
		}
		ListVector::Reserve(out, child_count);
		ListVector::SetListSize(out, child_count);
		OrderKeyElement(*child, child_type, child_count, ListVector::GetChildMutable(out));
	}
	FlatVector::SetValidity(out, FlatVector::Validity(in));
}

//! order_key(x): x for a value DuckDB orders like Spark; a nested value with NULL elements / fields as a key that
//! sorts NULLs first (Spark's ordering of arrays and structs)
ExprP MakeOrderKey(Builder &b, ExprP value) {
	auto type = Normalize(value->GetReturnType());
	if (!NeedsOrderKey(type)) {
		return value;
	}
	auto key_type = OrderKeyType(type);
	ScalarFunction function(Identifier("spark_order_key@@" + type.ToString()), {type}, key_type,
	                        [type](DataChunk &args, ExpressionState &, Vector &result) {
		                        OrderKeyConvert(args.data[0], type, args.size(), result);
	                        });
	return b.Kernel(function, std::move(value));
}

//! generator_over_window(x): the argument of a generator (explode, posexplode) that holds a window function. Spark's
//! analyzer rejects it (ExtractGenerator / ExtractWindowExpressions); the lenient dialect evaluates it.
ExprP BindGeneratorOverWindow(FunctionBindExpressionInput &input) {
	CheckArgs(input, "generator_over_window", 1, 1);
	if (InStrictDialect(input.context)) {
		throw BinderException("[UNSUPPORTED_GENERATOR.OUTSIDE_SELECT] The generator is not supported: a generator "
		                      "over a window function (compute the window in a subquery first).");
	}
	return Arg(input, 0);
}

ExprP BindOrderKey(FunctionBindExpressionInput &input) {
	CheckArgs(input, "order_key", 1, 1);
	Builder b(input.context);
	return MakeOrderKey(b, Arg(input, 0));
}

//! AnsiTypeCoercion of a comparison of a string with a number, a boolean or a datetime (PromoteStrings,
//! findWiderTypeForString): the string is cast with ANSI semantics (CAST_INVALID_INPUT when it does not convert) to
//! BIGINT next to an integer, to DOUBLE next to a fraction or a decimal, to the other type otherwise; the number is
//! widened to that type. False (operands untouched) for other pairs. Used by comparisons, join keys and IN (subquery).
bool AnsiStringComparison(Builder &b, ExprP &l, ExprP &r) {
	auto lt = Normalize(l->GetReturnType()), rt = Normalize(r->GetReturnType());
	bool ls = IsString(lt), rs = IsString(rt);
	if (ls == rs) {
		return false;
	}
	auto other = ls ? r->GetReturnType() : l->GetReturnType();
	auto normalized = Normalize(other);
	auto id = normalized.id();
	bool datetime = id == LogicalTypeId::DATE || id == LogicalTypeId::TIMESTAMP || id == LogicalTypeId::TIMESTAMP_TZ;
	if (!IsNumeric(normalized) && id != LogicalTypeId::BOOLEAN && !datetime) {
		return false;
	}
	LogicalType target = other;
	if (IsIntegral(normalized)) {
		target = LogicalType::BIGINT;
	} else if (IsNumeric(normalized)) {
		target = LogicalType::DOUBLE;
	}
	auto &string_side = ls ? l : r;
	auto &other_side = ls ? r : l;
	string_side = SparkImplicitCast(b, std::move(string_side), target);
	if (IsNumeric(normalized)) {
		other_side = SparkCast(b, std::move(other_side), target);
	}
	return true;
}

//! Comparisons with Spark's implicit casts (TypeCoercion.findCommonTypeForBinaryComparison, non-ANSI):
//! a string compared with a decimal compares as DOUBLE; a string compared with another atomic type is cast to
//! that type (NULL when it does not parse). Everything else is DuckDB's native comparison, so filters on
//! columns still push down.
//! Spark's OptimizeRand (an optimizer rule, after analysis): rand() compared with a literal outside [0, 1) is true or
//! false (rand() >= 0 is true, rand() < 0 is false). 1 / 0 for such a comparison, -1 otherwise.
int DecidedRandComparison(ClientContext &context, const Expression &expr) {
	auto type = expr.GetExpressionType();
	if (type != ExpressionType::COMPARE_GREATERTHAN && type != ExpressionType::COMPARE_GREATERTHANOREQUALTO &&
	    type != ExpressionType::COMPARE_LESSTHAN && type != ExpressionType::COMPARE_LESSTHANOREQUALTO) {
		return -1;
	}
	vector<const Expression *> children;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { children.push_back(&child); });
	if (children.size() != 2) {
		return -1;
	}
	auto is_rand = [](const Expression &e) {
		if (e.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
			return false;
		}
		auto &function = e.Cast<BoundFunctionExpression>();
		auto name = function.Function().GetName().GetIdentifierName();
		return (name == "random" && function.GetChildren().empty()) ||
		       (name == "rand_seeded" && function.GetChildren().size() == 1 && function.GetChildren()[0]->IsFoldable());
	};
	idx_t rand_side;
	if (is_rand(*children[0])) {
		rand_side = 0;
	} else if (is_rand(*children[1])) {
		rand_side = 1;
		type = FlipComparisonExpression(type);
	} else {
		return -1;
	}
	auto &other = *children[1 - rand_side];
	if (!other.IsFoldable() || !other.GetReturnType().IsNumeric()) {
		return -1;
	}
	Value constant;
	if (!ExpressionExecutor::TryEvaluateScalar(context, other, constant) || constant.IsNull()) {
		return -1;
	}
	auto as_double = constant.DefaultTryCastAs(LogicalType::DOUBLE);
	if (!as_double || as_double->IsNull()) {
		return -1;
	}
	auto value = as_double->GetValue<double>();
	switch (type) {
	case ExpressionType::COMPARE_GREATERTHAN:
		return value < 0.0 ? 1 : value >= 1.0 ? 0 : -1;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return value <= 0.0 ? 1 : value >= 1.0 ? 0 : -1;
	case ExpressionType::COMPARE_LESSTHAN:
		return value >= 1.0 ? 1 : value <= 0.0 ? 0 : -1;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return value >= 1.0 ? 1 : value < 0.0 ? 0 : -1;
	default:
		return -1;
	}
}

//! Volatile once Spark's optimizer has run: a rand() comparison that OptimizeRand decides is not (its value is the
//! same however often it is evaluated). Analysis checks keep reading IsVolatile / nondeterminism.
bool VolatileAfterOptimizeRand(ClientContext &context, const Expression &expr) {
	if (!expr.IsVolatile()) {
		return false;
	}
	if (DecidedRandComparison(context, expr) >= 0) {
		return false;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    expr.Cast<BoundFunctionExpression>().Function().GetStability() == FunctionStability::VOLATILE) {
		return true;
	}
	// volatile, but no enumerated child is: the node itself is (a lambda body, which is not enumerated)
	bool raw_child = false, volatile_child = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (child.IsVolatile()) {
			raw_child = true;
			volatile_child = volatile_child || VolatileAfterOptimizeRand(context, child);
		}
	});
	return !raw_child || volatile_child;
}

ExprP BindComparisonAs(FunctionBindExpressionInput &input, ExpressionType type) {
	CheckArgs(input, "comparison", 2, 2);
	Builder b(input.context);
	auto l = Arg(input, 0);
	auto r = Arg(input, 1);
	auto lt = Normalize(l->GetReturnType());
	auto rt = Normalize(r->GetReturnType());
	if (InSparkDialect(input.context)) {
		// a MAP (also inside a struct or an array) is neither orderable nor comparable for equality, also next to NULL
		// (next to another type the operands differ first: BINARY_OP_DIFF_TYPES)
		bool l_map = TypeVisitor::Contains(l->GetReturnType(), LogicalTypeId::MAP);
		bool r_map = TypeVisitor::Contains(r->GetReturnType(), LogicalTypeId::MAP);
		bool maps = (l_map && (r_map || IsNull(rt))) || (r_map && IsNull(lt));
		for (auto *operand : {&l->GetReturnType(), &r->GetReturnType()}) {
			if (maps && TypeVisitor::Contains(*operand, LogicalTypeId::MAP)) {
				throw BinderException("[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] Cannot resolve \"(%s %s %s)\" due to "
				                      "data type mismatch: The `%s` does not support ordering on type \"%s\".",
				                      l->ToString(), ExpressionTypeToOperator(type), r->ToString(),
				                      ExpressionTypeToOperator(type), StringUtil::Upper(SparkTypeName(*operand)));
			}
		}
		// a boolean is ordered against a number nowhere (BooleanEquality is for = / <=> only; findCommonType has none)
		bool ordering = type == ExpressionType::COMPARE_LESSTHAN || type == ExpressionType::COMPARE_LESSTHANOREQUALTO ||
		                type == ExpressionType::COMPARE_GREATERTHAN ||
		                type == ExpressionType::COMPARE_GREATERTHANOREQUALTO;
		if (ordering && ((lt.id() == LogicalTypeId::BOOLEAN && IsNumeric(rt)) ||
		                 (rt.id() == LogicalTypeId::BOOLEAN && IsNumeric(lt)))) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(%s %s %s)\" due to data "
			                      "type mismatch: the left and right operands of the binary operator have incompatible "
			                      "types (\"%s\" and \"%s\").",
			                      l->ToString(), ExpressionTypeToOperator(type), r->ToString(),
			                      StringUtil::Upper(SparkTypeName(l->GetReturnType())),
			                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
		}
	}
	int ls_field, le_field, rs_field, re_field;
	if (SparkIntervalRange(l->GetReturnType(), ls_field, le_field) &&
	    SparkIntervalRange(r->GetReturnType(), rs_field, re_field) && (ls_field < 2) != (rs_field < 2) &&
	    InSparkDialect(input.context)) {
		throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] The left and right operands of the binary "
		                      "operator have incompatible types (\"%s\" and \"%s\").",
		                      StringUtil::Upper(SparkTypeName(l->GetReturnType())),
		                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
	}
	{
		// findCommonTypeForBinaryComparison has no type for a string and an ANSI interval (in both modes)
		int start, end;
		bool l_range = SparkIntervalRange(l->GetReturnType(), start, end);
		bool r_range = SparkIntervalRange(r->GetReturnType(), start, end);
		if (((l_range && IsString(rt)) || (r_range && IsString(lt))) && InSparkDialect(input.context)) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] The left and right operands of the binary "
			                      "operator have incompatible types (\"%s\" and \"%s\").",
			                      StringUtil::Upper(SparkTypeName(l->GetReturnType())),
			                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
		}
	}
	if (InStrictDialect(input.context)) {
		// ImplicitTypeCasts: two complex types of different types meet at their tightest common type
		// (findTightestCommonType: no string promotion, array() = array(1) with array() an ARRAY<STRING> under
		// spark.sql.legacy.createEmptyCollectionUsingStringType); without one the comparison is BINARY_OP_DIFF_TYPES
		auto is_complex = [](spark::SparkTypeClass c) {
			return c == spark::SparkTypeClass::ARRAY || c == spark::SparkTypeClass::MAP ||
			       c == spark::SparkTypeClass::STRUCT;
		};
		auto &l_type = l->GetReturnType();
		auto &r_type = r->GetReturnType();
		if (l_type != r_type && is_complex(spark::ClassifySparkType(l_type)) &&
		    is_complex(spark::ClassifySparkType(r_type))) {
			LogicalType common;
			if (spark::SparkCoercionRules(input.context).TightestCommonType(l_type, r_type, common) ==
			    spark::CoercionResult::NONE) {
				throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(%s %s %s)\" due to "
				                      "data type mismatch: the left and right operands of the binary operator have "
				                      "incompatible types (\"%s\" and \"%s\").",
				                      l->ToString(), ExpressionTypeToOperator(type), r->ToString(),
				                      StringUtil::Upper(SparkTypeName(l_type)), StringUtil::Upper(SparkTypeName(r_type)));
			}
		}
	}
	if ((IsCalendarInterval(l->GetReturnType()) || IsCalendarInterval(r->GetReturnType())) && InSparkDialect(input.context)) {
		if (lt.id() == LogicalTypeId::INTERVAL && rt.id() == LogicalTypeId::INTERVAL &&
		    l->GetReturnType() != r->GetReturnType()) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Incompatible operand types "
			                      "(\"%s\" and \"%s\").", StringUtil::Upper(SparkTypeName(l->GetReturnType())),
			                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
		}
		RaiseNotOrderable(ExpressionTypeToOperator(type), "INTERVAL");
	}
	bool ls = IsString(lt), rs = IsString(rt);
	if (AnsiEnabled(input.context) && InSparkDialect(input.context) && !IsNull(lt) && !IsNull(rt)) {
		// AnsiTypeCoercion: a boolean is not compared with a number, a binary or a datetime (no BooleanEquality), and a
		// string next to an atomic type is cast with ANSI semantics (CAST_INVALID_INPUT when it does not convert): to
		// BIGINT next to an integer, to DOUBLE next to a fraction or a decimal, to the other type otherwise
		auto is_datetime = [](const LogicalType &t) {
			return t.id() == LogicalTypeId::DATE || t.id() == LogicalTypeId::TIMESTAMP ||
			       t.id() == LogicalTypeId::TIMESTAMP_TZ;
		};
		auto boolean_with = [&](const LogicalType &a, const LogicalType &other) {
			return a.id() == LogicalTypeId::BOOLEAN &&
			       (IsNumeric(other) || other.id() == LogicalTypeId::BLOB || is_datetime(other));
		};
		if (boolean_with(lt, rt) || boolean_with(rt, lt)) {
			throw BinderException("[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot resolve \"(%s %s %s)\" due to data "
			                      "type mismatch: the left and right operands of the binary operator have "
			                      "incompatible types (\"%s\" and \"%s\").",
			                      l->ToString(), ExpressionTypeToOperator(type), r->ToString(),
			                      StringUtil::Upper(SparkTypeName(l->GetReturnType())),
			                      StringUtil::Upper(SparkTypeName(r->GetReturnType())));
		}
		if (AnsiStringComparison(b, l, r)) {
			return b.Compare(type, std::move(l), std::move(r));
		}
	}
	if (ls != rs && !IsNull(lt) && !IsNull(rt) && !AnsiEnabled(input.context)) {
		// spark.sql.legacy.typeCoercion.datetimeToString.enabled (non-ANSI PromoteStrings, read when the comparison is
		// bound): a DATE next to a string compares as strings, and so does a TIMESTAMP in <, <=, >, >= (= and <=> cast
		// the string to TIMESTAMP whatever the setting); TIMESTAMP_NTZ is never affected
		auto &other_raw = ls ? r->GetReturnType() : l->GetReturnType();
		auto other_id = Normalize(other_raw).id();
		bool ordering = type == ExpressionType::COMPARE_LESSTHAN || type == ExpressionType::COMPARE_LESSTHANOREQUALTO ||
		                type == ExpressionType::COMPARE_GREATERTHAN ||
		                type == ExpressionType::COMPARE_GREATERTHANOREQUALTO;
		bool as_string = other_id == LogicalTypeId::DATE ||
		                 (ordering && (other_id == LogicalTypeId::TIMESTAMP || other_id == LogicalTypeId::TIMESTAMP_TZ) &&
		                  !IsNtzType(other_raw));
		if (as_string && SparkConfBool(input.context, "spark.sql.legacy.typeCoercion.datetimeToString.enabled")) {
			auto &datetime_side = ls ? r : l;
			datetime_side = ToSparkString(b, std::move(datetime_side));
			return b.Compare(type, std::move(l), std::move(r));
		}
	}
	if (ls != rs && !IsNull(lt) && !IsNull(rt)) {
		auto &other = ls ? rt : lt;
		auto id = other.id();
		bool atomic = IsNumeric(other) || id == LogicalTypeId::BOOLEAN || id == LogicalTypeId::DATE ||
		              id == LogicalTypeId::TIMESTAMP || id == LogicalTypeId::TIMESTAMP_TZ || id == LogicalTypeId::BLOB;
		if (IsDecimal(other)) {
			l = SparkCast(b, std::move(l), LogicalType::DOUBLE);
			r = SparkCast(b, std::move(r), LogicalType::DOUBLE);
		} else if (atomic) {
			auto target = other;
			if (ls) {
				l = SparkCast(b, std::move(l), target);
			} else {
				r = SparkCast(b, std::move(r), target);
			}
		}
	}
	// equality of a boolean with a number (BooleanEquality): the boolean is cast to the number's type
	bool equality = type == ExpressionType::COMPARE_EQUAL || type == ExpressionType::COMPARE_NOTEQUAL ||
	                type == ExpressionType::COMPARE_NOT_DISTINCT_FROM || type == ExpressionType::COMPARE_DISTINCT_FROM;
	auto fractional = [](const LogicalType &t) {
		return IsFloating(t) || IsDecimal(t) || IsIntegral(t);
	};
	if (equality && lt.id() == LogicalTypeId::BOOLEAN && fractional(rt)) {
		l = b.Cast(std::move(l), rt);
	} else if (equality && rt.id() == LogicalTypeId::BOOLEAN && fractional(lt)) {
		r = b.Cast(std::move(r), lt);
	}
	if (!equality && NeedsOrderKey(lt) && NeedsOrderKey(rt) && lt != rt) {
		// array(NULL) next to array(1): the common type first, so that the NULL elements are keyed
		LogicalType common;
		if (LogicalType::TryGetMaxLogicalType(input.context, lt, rt, common) && NeedsOrderKey(common)) {
			l = b.Cast(std::move(l), common);
			r = b.Cast(std::move(r), common);
			lt = rt = common;
		}
	}
	if (!equality && NeedsOrderKey(lt) && lt == rt) {
		// a NULL element / field of an array / struct is the smallest value
		l = MakeOrderKey(b, std::move(l));
		r = MakeOrderKey(b, std::move(r));
	}
	return b.Compare(type, std::move(l), std::move(r));
}

template <ExpressionType TYPE>
ExprP BindComparison(FunctionBindExpressionInput &input) {
	return BindComparisonAs(input, TYPE);
}

LogicalType SparkWiderType(ClientContext &context, const LogicalType &a_p, const LogicalType &b_p);

//! greatest / least: DuckDB's, except that arrays / structs of one type are compared with Spark's ordering of NULL
//! elements / fields (a NULL argument is skipped)
template <bool GREATEST>
ExprP BindExtreme(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	vector<ExprP> args;
	LogicalType interval_type = LogicalType::SQLNULL;
	for (idx_t i = 0; i < input.children.size(); i++) {
		args.push_back(Arg(input, i));
		auto &type = args.back()->GetReturnType();
		if (type.id() == LogicalTypeId::INTERVAL) {
			interval_type = SparkWiderType(input.context, interval_type, type);
		}
	}
	{
		// findWiderTypeWithoutStringPromotion: a string and an ANSI interval have no common type (both dialects: DuckDB
		// would cast the string to the interval)
		bool has_string = false, has_range = false;
		for (auto &arg : args) {
			int start, end;
			has_string |= IsString(Normalize(arg->GetReturnType()));
			has_range |= SparkIntervalRange(arg->GetReturnType(), start, end);
		}
		if (has_string && has_range && InSparkDialect(input.context)) {
			throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"%s\" due to data type mismatch: "
			                      "Input to the function should all be the same type.",
			                      GREATEST ? "greatest" : "least");
		}
	}
	if (InStrictDialect(input.context)) {
		// Spark widens the arguments without string promotion (findWiderTypeWithoutStringPromotion): a string with a
		// number, a boolean with a number, ... are DATA_DIFF_TYPES at analysis
		LogicalType common = LogicalType::SQLNULL;
		for (auto &arg : args) {
			LogicalType wider;
			auto r = SetOpWiderType(common, arg->GetReturnType(), false, wider, false);
			if (r == SetOpWiden::UNKNOWN) {
				break;
			}
			if (r == SetOpWiden::NONE) {
				throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"%s\" due to data type "
				                      "mismatch: Input to the function should all be the same type.",
				                      GREATEST ? "greatest" : "least");
			}
			common = wider;
		}
	}
	if (AnsiEnabled(input.context)) {
		// AnsiTypeCoercion (FunctionArgumentConversion's findWiderTypeWithoutStringPromotion): an integral type with
		// FLOAT widens to DOUBLE
		bool has_float = false, has_integral = false;
		for (auto &arg : args) {
			auto type = Normalize(arg->GetReturnType());
			has_float |= type.id() == LogicalTypeId::FLOAT;
			has_integral |= IsIntegral(type) || IsLargeIntegral(type);
		}
		if (has_float && has_integral) {
			for (auto &arg : args) {
				auto type = Normalize(arg->GetReturnType());
				if (type.id() == LogicalTypeId::FLOAT || IsIntegral(type) || IsLargeIntegral(type)) {
					arg = b.Cast(std::move(arg), LogicalType::DOUBLE);
				}
			}
		}
	}
	bool has_ntz = false, only_dates_and_ntz = true;
	for (auto &arg : args) {
		auto &type = arg->GetReturnType();
		has_ntz |= IsNtzType(type);
		only_dates_and_ntz &= IsNtzType(type) || type.id() == LogicalTypeId::DATE || IsNull(type);
	}
	if (has_ntz && only_dates_and_ntz) {
		// Compare wall clocks without the NTZ -> session timestamp conversion (notably in DST gaps).
		for (auto &arg : args) {
			arg = b.Cast(std::move(arg), LogicalType::TIMESTAMP);
		}
		return MarkNtz(b, b.Call(GREATEST ? "greatest" : "least", std::move(args)), true);
	}
	// nested arguments of different types: the common type first (greatest(array(1), array(NULL)))
	if (IsCalendarInterval(interval_type) && InSparkDialect(input.context)) {
		RaiseNotOrderable(GREATEST ? "greatest" : "least", "INTERVAL");
	}
	{
		LogicalType common = LogicalType::SQLNULL;
		bool all_nested = true, differ = false;
		for (auto &arg : args) {
			auto arg_type = Normalize(arg->GetReturnType());
			if (IsNull(arg_type)) {
				continue;
			}
			all_nested = all_nested && NeedsOrderKey(arg_type);
			if (common.id() == LogicalTypeId::SQLNULL) {
				common = arg_type;
			} else if (all_nested && arg_type != common) {
				LogicalType next;
				if (!LogicalType::TryGetMaxLogicalType(input.context, common, arg_type, next)) {
					all_nested = false;
				} else {
					common = next;
					differ = true;
				}
			}
		}
		if (all_nested && differ && NeedsOrderKey(common)) {
			for (auto &arg : args) {
				if (!IsNull(Normalize(arg->GetReturnType()))) {
					arg = b.Cast(std::move(arg), common);
				}
			}
		}
	}
	// untyped NULL arguments are skipped anyway
	LogicalType type = LogicalType::SQLNULL;
	bool nested = true;
	for (auto &arg : args) {
		auto arg_type = Normalize(arg->GetReturnType());
		if (IsNull(arg_type)) {
			continue;
		}
		if (type.id() == LogicalTypeId::SQLNULL) {
			type = arg_type;
		}
		nested = nested && NeedsOrderKey(arg_type) && arg_type == type;
	}
	if (!nested || type.id() == LogicalTypeId::SQLNULL) {
		// FLOAT with DECIMAL: Spark's common type is DOUBLE (DuckDB: FLOAT)
		bool has_float = false, has_decimal = false;
		for (auto &arg : args) {
			auto arg_type = Normalize(arg->GetReturnType());
			has_float = has_float || arg_type.id() == LogicalTypeId::FLOAT;
			has_decimal = has_decimal || IsDecimal(arg_type);
		}
		if (has_float && has_decimal) {
			for (auto &arg : args) {
				arg = b.Cast(std::move(arg), LogicalType::DOUBLE);
			}
		}
		// DuckDB's greatest / least compare an INTERVAL's months, days and micros apart (greatest(INTERVAL 1 DAY,
		// INTERVAL 30 HOUR) is 1 day); its comparison operators normalise. The type comes from the typed arguments (an
		// untyped NULL would drop the interval's range).
		vector<ExprP> typed_copies;
		for (auto &arg : args) {
			if (!IsNull(Normalize(arg->GetReturnType()))) {
				typed_copies.push_back(arg->Copy());
			}
		}
		if (typed_copies.empty() ||
		    b.Call(GREATEST ? "greatest" : "least", std::move(typed_copies))->GetReturnType().id() !=
		        LogicalTypeId::INTERVAL) {
			return b.Call(GREATEST ? "greatest" : "least", std::move(args));
		}
		vector<ExprP> typed_args;
		for (auto &arg : args) {
			if (!IsNull(Normalize(arg->GetReturnType()))) {
				typed_args.push_back(arg->Copy());
			}
		}
		auto result_type = b.Call(GREATEST ? "greatest" : "least", std::move(typed_args))->GetReturnType();
		for (auto &arg : args) {
			if (!IsNull(Normalize(arg->GetReturnType()))) {
				arg = b.Cast(std::move(arg), result_type);
			}
		}
	}
	vector<ExprP> typed;
	for (auto &arg : args) {
		if (!IsNull(Normalize(arg->GetReturnType()))) {
			typed.push_back(std::move(arg));
		}
	}
	args = std::move(typed);
	auto result = std::move(args[0]);
	for (idx_t i = 1; i < args.size(); i++) {
		auto key = [&](ExprP e) { return nested ? MakeOrderKey(b, std::move(e)) : std::move(e); };
		auto better = b.Compare(GREATEST ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_LESSTHAN,
		                        key(args[i]->Copy()), key(result->Copy()));
		auto next = b.Case(b.IsNull(result->Copy()), args[i]->Copy(),
		                   b.Case(b.IsNull(args[i]->Copy()), result->Copy(),
		                          b.Case(std::move(better), args[i]->Copy(), result->Copy())));
		result = std::move(next);
	}
	return result;
}

//! The comparator of array_sort(arr, (l, r) -> ...) must return INT, like in Spark
ExprP BindComparatorResult(FunctionBindExpressionInput &input) {
	CheckArgs(input, "array_sort", 1, 1);
	Builder b(input.context);
	auto result = Arg(input, 0);
	auto type = result->GetReturnType();
	if (type.id() != LogicalTypeId::INTEGER) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_RETURN_TYPE] The array_sort comparator must return INT, "
		                      "but returns %s",
		                      SparkTypeName(type));
	}
	return result;
}

//! binary_collated(x): x, with the binary collation on its strings (see Builder::Call). The SQL macros wrap the
//! arguments of DuckDB functions that push collations in it, so that DuckDB's default_collation does not apply.
ExprP BindBinaryCollated(FunctionBindExpressionInput &input) {
	CheckArgs(input, "binary_collated", 1, 1);
	auto e = Arg(input, 0);
	e->SetReturnType(BinaryCollated(e->GetReturnType()));
	return e;
}

//! zero_key(x): for DOUBLE / FLOAT, -0.0 mapped to a value no other number has in practice (-denorm_min), so that
//! equality-based list functions tell it from 0.0 like Spark does; other types unchanged
ExprP BindZeroKey(FunctionBindExpressionInput &input) {
	CheckArgs(input, "zero_key", 1, 1);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	if (type.id() != LogicalTypeId::DOUBLE && type.id() != LogicalTypeId::FLOAT) {
		return value;
	}
	auto as_double = b.Cast(value->Copy(), LogicalType::DOUBLE);
	auto is_negative_zero = make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_AND,
	    b.Compare(ExpressionType::COMPARE_EQUAL, as_double->Copy(), b.Constant(Value::DOUBLE(0))),
	    b.Compare(ExpressionType::COMPARE_LESSTHAN, b.Call("atan2", as_double->Copy(), b.Constant(Value::DOUBLE(-1))),
	              b.Constant(Value::DOUBLE(0))));
	return b.Case(std::move(is_negative_zero), b.Constant(Value::DOUBLE(-4.9406564584124654e-324)),
	              std::move(as_double));
}

//! seconds_exact(n): the seconds of timestamp_seconds as a DOUBLE; a decimal with digits below the microsecond is
//! Spark's ArithmeticException (Decimal.longValueExact of the microseconds), whatever spark.sql.ansi.enabled says
ExprP BindSecondsExact(FunctionBindExpressionInput &input) {
	CheckArgs(input, "seconds_exact", 1, 1);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	if (IsDecimal(type) && DecimalType::GetScale(type) > 6) {
		auto scale = DecimalType::GetScale(type);
		auto wide = LogicalType::DECIMAL(38, scale);
		auto divisor = Hugeint::POWERS_OF_TEN[scale - 6];
		ScalarFunction check(Identifier("spark_micros_exact@@" + to_string(scale)), {wide}, wide,
		                     [divisor](DataChunk &args, ExpressionState &, Vector &result) {
			                     UnaryExecutor::Execute<hugeint_t, hugeint_t>(
			                         args.data[0], result, args.size(), [&](hugeint_t v) {
				                         if (v % divisor != hugeint_t(0)) {
					                         throw InvalidInputException("Rounding necessary");
				                         }
				                         return v;
			                         });
		                     });
		check.SetFallible();
		value = b.Kernel(check, b.Cast(std::move(value), wide));
	}
	if (type.id() == LogicalTypeId::FLOAT || type.id() == LogicalTypeId::DOUBLE) {
		// Spark truncates the microseconds of a fraction ((d * 1e6).toLong); DuckDB's to_timestamp rounds them, so pass
		// the truncated whole microseconds (to_timestamp's rounding gives them back exactly)
		auto micros = b.Call("trunc", b.Op("*", b.Cast(std::move(value), LogicalType::DOUBLE),
		                                   b.Constant(Value::DOUBLE(1000000.0))));
		return b.Op("/", std::move(micros), b.Constant(Value::DOUBLE(1000000.0)));
	}
	return b.Cast(std::move(value), LogicalType::DOUBLE);
}

//! days_arg(n, name): the number of days of date_add / date_sub as an INTEGER; a constant string must be an integer
//! when the query is analyzed (Spark's SECOND_FUNCTION_ARGUMENT_NOT_INTEGER; not under ANSI), other values are cast
ExprP BindDaysArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, "days_arg", 2, 2);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	Value constant;
	// (under ANSI the string is cast when the row is evaluated: CAST_INVALID_INPUT, or NULL for a NULL date)
	if (IsString(type) && !AnsiEnabled(input.context) && value->IsFoldable() && !value->HasParameter() &&
	    ExpressionExecutor::TryEvaluateScalar(input.context, *value, constant) && !constant.IsNull()) {
		auto text = constant.ToString();
		StringUtil::Trim(text);
		int32_t days;
		if (!TryCast::Operation(string_t(text), days, true)) {
			Value name;
			ExpressionExecutor::TryEvaluateScalar(input.context, *input.children[1], name);
			throw BinderException("[SECOND_FUNCTION_ARGUMENT_NOT_INTEGER] The second argument of `%s` function needs "
			                      "to be an integer.",
			                      name.IsNull() ? string("date_add") : name.ToString());
		}
		return b.Constant(Value::INTEGER(days));
	}
	if (IsString(type) && !AnsiEnabled(input.context) && !value->IsFoldable() && !value->HasParameter()) {
		// DateAdd / DateSub are ImplicitCastInputTypes over (INT | SMALLINT | TINYINT): only a literal string is cast
		// (StringLiteralCoercion above), a string column is a type mismatch without ANSI
		Value name;
		ExpressionExecutor::TryEvaluateScalar(input.context, *input.children[1], name);
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
		                      "mismatch: Parameter 2 requires the (\"INT\" or \"SMALLINT\" or \"TINYINT\") type, "
		                      "however \"%s\" has the type \"STRING\".",
		                      name.IsNull() ? string("date_add") : name.ToString(), value->ToString());
	}
	return b.Cast(std::move(value), LogicalType::INTEGER);
}

//! StringLiteralCoercion rejects the literal at analysis without ANSI. Under ANSI leave
//! the failing cast in the original date arithmetic, where a constant NULL can suppress it.
ExprP BindInvalidLiteralDays(FunctionBindExpressionInput &input) {
	CheckArgs(input, "invalid_literal_days", 2, 2);
	Builder b(input.context);
	if (!AnsiEnabled(input.context)) {
		auto name = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
		throw BinderException("[SECOND_FUNCTION_ARGUMENT_NOT_INTEGER] The second argument of `%s` function needs "
		                      "to be an integer.", name);
	}
	return AnsiCastValue(b, Arg(input, 0), LogicalType::INTEGER);
}

//! ansi_flag(): spark.sql.ansi.enabled as a constant of the bound statement (for macros whose kernel differs)
ExprP BindAnsiFlag(FunctionBindExpressionInput &input) {
	CheckArgs(input, "ansi_flag", 0, 0);
	Builder b(input.context);
	return b.Constant(Value::BOOLEAN(AnsiEnabled(input.context)));
}

//! as_type_of(x, y): x cast (Spark's cast: an overflow is NULL, an error under ANSI) to the type of y; y is not
//! evaluated (pmod: Spark's result type is the type of `%`, the macro's CASE widens it through `+`)
ExprP SparkImplicitCast(Builder &b, ExprP e, const LogicalType &target);

ExprP IntervalToNumber(Builder &b, ExprP e, const LogicalType &target, bool raise);

//! range_offset(offset, order_key): a RANGE frame offset. Spark's WindowFrameCoercion casts an ANSI interval offset to
//! an integral or decimal ORDER BY key (counted in the interval's end field: INTERVAL '1' DAY is 1); spark_strict
//! raises RANGE_FRAME_INVALID_TYPE for an interval next to a floating key and a day-time interval next to a DATE. The
//! key only gives the type.
//! range_offset(offset, key, sign): `sign` is -1 where Spark's bound negates the offset (PRECEDING ascending,
//! FOLLOWING descending). Under ANSI an integral bound key + sign * offset that leaves the type's range is
//! ARITHMETIC_OVERFLOW for that row (Spark's Add in RangeBoundOrdering); otherwise the offset is DuckDB's.
ExprP RangeBoundOverflowCheck(Builder &b, ExprP offset, ExprP key, int64_t sign) {
	auto offset_type = offset->GetReturnType(), key_type = key->GetReturnType();
	auto width = [](const LogicalType &t) {
		switch (Normalize(t).id()) {
		case LogicalTypeId::TINYINT:
			return 8;
		case LogicalTypeId::SMALLINT:
			return 16;
		case LogicalTypeId::INTEGER:
			return 32;
		default:
			return 64;
		}
	};
	int bits = MaxValue(width(offset_type), width(key_type));
	// (offset as BIGINT, key as BIGINT, offset as written): the offset is returned as it is, so that the frame keeps
	// its type (RangeOffsetText names the frame by it)
	ScalarFunction function(Identifier("spark_range_bound_check@@" + to_string(bits) + "_" + to_string(sign)),
	                        {LogicalType::BIGINT, LogicalType::BIGINT, offset_type}, offset_type,
	                        [bits, sign](DataChunk &args, ExpressionState &, Vector &result) {
		                        auto count = args.size();
		                        UnifiedVectorFormat offsets, keys;
		                        args.data[0].ToUnifiedFormat(count, offsets);
		                        args.data[1].ToUnifiedFormat(count, keys);
		                        auto o = UnifiedVectorFormat::GetData<int64_t>(offsets);
		                        auto k = UnifiedVectorFormat::GetData<int64_t>(keys);
		                        __int128 max = (__int128(1) << (bits - 1)) - 1, min = -max - 1;
		                        for (idx_t i = 0; i < count; i++) {
			                        auto oi = offsets.sel->get_index(i), ki = keys.sel->get_index(i);
			                        if (!offsets.validity.RowIsValid(oi) || !keys.validity.RowIsValid(ki)) {
				                        continue;
			                        }
			                        __int128 bound = __int128(k[ki]) + __int128(sign) * o[oi];
			                        if (bound > max || bound < min) {
				                        throw InvalidInputException(
				                            "[ARITHMETIC_OVERFLOW] %s overflow. If necessary set "
				                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.",
				                            bits == 64 ? "long" : bits == 32 ? "integer" : bits == 16 ? "short" : "byte");
			                        }
		                        }
		                        result.Reference(args.data[2]);
	                        });
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	vector<ExprP> args;
	args.push_back(b.Cast(offset->Copy(), LogicalType::BIGINT));
	args.push_back(b.Cast(std::move(key), LogicalType::BIGINT));
	args.push_back(std::move(offset));
	return b.Kernel(function, std::move(args));
}

//! Without ANSI, Spark's RANGE bound Add(key, sign * offset) of an integral key wraps past the wider type's range
//! (an empty frame, range_frame_empty). The offset DuckDB is given for such a row is 0 (DuckDB raises an overflow), and
//! the frame's value is replaced by range_frame_empty's CASE.
ExprP RangeBoundWrapCheck(Builder &b, ExprP offset, ExprP key, int64_t sign, bool clamp) {
	auto offset_type = offset->GetReturnType(), key_type = key->GetReturnType();
	auto width = [](const LogicalType &t) {
		switch (Normalize(t).id()) {
		case LogicalTypeId::TINYINT:
			return 8;
		case LogicalTypeId::SMALLINT:
			return 16;
		case LogicalTypeId::INTEGER:
			return 32;
		default:
			return 64;
		}
	};
	// Spark casts the offset to the ORDER BY key's type (WindowFrameCoercion.createBoundaryCast): Add wraps at its width
	int bits = width(key_type);
	auto wraps = [bits, sign](int64_t o, int64_t k) {
		__int128 max = (__int128(1) << (bits - 1)) - 1, min = -max - 1;
		__int128 bound = __int128(k) + __int128(sign) * o;
		return bound > max || bound < min;
	};
	if (!clamp) {
		ScalarFunction function(Identifier("spark_range_bound_wraps@@" + to_string(bits) + "_" + to_string(sign)),
		                        {LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::BOOLEAN,
		                        [wraps](DataChunk &args, ExpressionState &, Vector &result) {
			                        BinaryExecutor::Execute<int64_t, int64_t, bool>(
			                            args.data[0], args.data[1], result, args.size(),
			                            [&](int64_t o, int64_t k) { return wraps(o, k); });
		                        });
		vector<ExprP> args;
		args.push_back(b.Cast(std::move(offset), LogicalType::BIGINT));
		args.push_back(b.Cast(std::move(key), LogicalType::BIGINT));
		return b.Kernel(function, std::move(args));
	}
	// (offset as BIGINT, key as BIGINT, offset as written): the offset as written, or 0 where the bound wraps
	ScalarFunction function(Identifier("spark_range_bound_clamp@@" + to_string(bits) + "_" + to_string(sign)),
	                        {LogicalType::BIGINT, LogicalType::BIGINT, offset_type}, offset_type,
	                        [wraps](DataChunk &args, ExpressionState &, Vector &result) {
		                        auto count = args.size();
		                        UnifiedVectorFormat offsets, keys;
		                        args.data[0].ToUnifiedFormat(count, offsets);
		                        args.data[1].ToUnifiedFormat(count, keys);
		                        auto o = UnifiedVectorFormat::GetData<int64_t>(offsets);
		                        auto k = UnifiedVectorFormat::GetData<int64_t>(keys);
		                        bool any = false;
		                        for (idx_t i = 0; i < count && !any; i++) {
			                        auto oi = offsets.sel->get_index(i), ki = keys.sel->get_index(i);
			                        any = offsets.validity.RowIsValid(oi) && keys.validity.RowIsValid(ki) &&
			                              wraps(o[oi], k[ki]);
		                        }
		                        if (!any) {
			                        result.Reference(args.data[2]);
			                        return;
		                        }
		                        result.SetVectorType(VectorType::FLAT_VECTOR);
		                        for (idx_t i = 0; i < count; i++) {
			                        auto oi = offsets.sel->get_index(i), ki = keys.sel->get_index(i);
			                        bool wrapped = offsets.validity.RowIsValid(oi) && keys.validity.RowIsValid(ki) &&
			                                       wraps(o[oi], k[ki]);
			                        auto value = wrapped ? Value::BIGINT(0).DefaultCastAs(result.GetType())
			                                             : args.data[2].GetValue(i);
			                        result.SetValue(i, value);
		                        }
	                        });
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	vector<ExprP> args;
	args.push_back(b.Cast(offset->Copy(), LogicalType::BIGINT));
	args.push_back(b.Cast(std::move(key), LogicalType::BIGINT));
	args.push_back(std::move(offset));
	return b.Kernel(function, std::move(args));
}

//! A string offset next to a numeric key that Spark's cast makes NULL ('NaN' over a DECIMAL or an integral key): a NULL
//! bound, which RangeBoundOrdering sorts like a NULL key, so the frame is empty (under ANSI the cast raises
//! CAST_INVALID_INPUT, BindRangeOffset)
bool RangeOffsetCastsToNull(Builder &b, const Expression &offset, const LogicalType &key_type) {
	if (AnsiEnabled(b.context) || !IsString(Normalize(offset.GetReturnType())) || !offset.IsFoldable() ||
	    !(IsIntegral(key_type) || IsDecimal(key_type))) {
		return false;
	}
	try {
		auto value = ExpressionExecutor::EvaluateScalar(b.context, *SparkCast(b, offset.Copy(), key_type));
		return value.IsNull();
	} catch (std::exception &) {
		return false;
	}
}

//! range_frame_empty(offset, key, sign): Spark's frame is empty for this row (see RangeOffsets in spark_semantics.cpp)
ExprP BindRangeFrameEmpty(FunctionBindExpressionInput &input) {
	CheckArgs(input, "range_frame_empty", 3, 3);
	Builder b(input.context);
	auto key_type = Normalize(input.children[1]->GetReturnType());
	auto offset = Arg(input, 0);
	if (RangeOffsetCastsToNull(b, *offset, key_type)) {
		return b.Constant(Value::BOOLEAN(true));
	}
	int start, end;
	if (!AnsiEnabled(input.context) && !SparkIntervalRange(offset->GetReturnType(), start, end) &&
	    IsIntegral(key_type) && IsIntegral(Normalize(offset->GetReturnType()))) {
		auto sign = input.children[2]->Cast<BoundConstantExpression>().GetValue().GetValue<int64_t>();
		return RangeBoundWrapCheck(b, std::move(offset), Arg(input, 1), sign, false);
	}
	return b.Constant(Value::BOOLEAN(false));
}

ExprP BindRangeOffset(FunctionBindExpressionInput &input) {
	CheckArgs(input, "range_offset", 2, 3);
	Builder b(input.context);
	auto key = input.children[1]->GetReturnType();
	auto offset = Arg(input, 0);
	int start, end;
	if (!SparkIntervalRange(offset->GetReturnType(), start, end)) {
		auto key_type = Normalize(key);
		if (input.children.size() == 3 && AnsiEnabled(input.context) && IsIntegral(key_type) &&
		    IsIntegral(Normalize(offset->GetReturnType()))) {
			auto sign = input.children[2]->Cast<BoundConstantExpression>().GetValue().GetValue<int64_t>();
			return RangeBoundOverflowCheck(b, std::move(offset), Arg(input, 1), sign);
		}
		if (input.children.size() == 3 && RangeOffsetCastsToNull(b, *offset, key_type)) {
			// an empty frame (range_frame_empty): any valid offset for DuckDB
			return b.Constant(Value::INTEGER(0).DefaultCastAs(key_type));
		}
		if (input.children.size() == 3 && !AnsiEnabled(input.context) && IsIntegral(key_type) &&
		    IsIntegral(Normalize(offset->GetReturnType()))) {
			auto sign = input.children[2]->Cast<BoundConstantExpression>().GetValue().GetValue<int64_t>();
			return RangeBoundWrapCheck(b, std::move(offset), Arg(input, 1), sign, true);
		}
		if (AnsiEnabled(input.context) && IsString(Normalize(offset->GetReturnType())) &&
		    (IsIntegral(key_type) || IsDecimal(key_type) || IsFloating(key_type))) {
			// Spark casts a string offset to the key's type, with ANSI semantics under ANSI: a constant that does not
			// convert is CAST_INVALID_INPUT while the query is analyzed
			// (the offset itself is left as it is: DuckDB's binding and the frame's name keep their behavior)
			auto cast = AnsiCastValue(b, offset->Copy(), key_type);
			if (cast->IsFoldable() && !cast->HasParameter()) {
				ExpressionExecutor::EvaluateScalar(input.context, *cast);
			}
			return offset;
		}
		return offset;
	}
	auto key_type = Normalize(key);
	if (IsIntegral(key_type) || IsLargeIntegral(key_type) || IsDecimal(key_type)) {
		return IntervalToNumber(b, std::move(offset), key_type, true);
	}
	if (InStrictDialect(input.context) &&
	    (IsFloating(key_type) || (key_type.id() == LogicalTypeId::DATE && start >= 2))) {
		throw BinderException("[DATATYPE_MISMATCH.RANGE_FRAME_INVALID_TYPE] Cannot resolve the window frame due to data "
		                      "type mismatch: The data type \"%s\" used in the order specification does not match "
		                      "the data type \"%s\" which is used in the range frame.",
		                      StringUtil::Upper(SparkTypeName(key)), StringUtil::Upper(SparkTypeName(offset->GetReturnType())));
	}
	return offset;
}

//! implicit_as(x, typed_null): x with Spark's implicit cast to the type of the second argument (a malformed string is
//! NULL, CAST_INVALID_INPUT under ANSI)
ExprP BindImplicitAs(FunctionBindExpressionInput &input) {
	CheckArgs(input, "implicit_as", 2, 2);
	Builder b(input.context);
	auto type = input.children[1]->GetReturnType();
	auto value = Arg(input, 0);
	if (value->GetReturnType() == type) {
		return value;
	}
	return SparkImplicitCast(b, std::move(value), type);
}

ExprP BindAsTypeOf(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_type_of", 2, 2);
	Builder b(input.context);
	auto type = input.children[1]->GetReturnType();
	auto value = Arg(input, 0);
	if (value->GetReturnType() == type) {
		return value;
	}
	return SparkCast(b, std::move(value), type);
}

//! narrow_int(x): a BIGINT (or wider) argument wraps to INT like Spark's implicit cast; other types are unchanged
//! grouping_id_result(grouping_id(...)): an INT under spark.sql.legacy.integerGroupingId (the bit mask wraps to a
//! signed INT like Spark's bitMask.toInt, whatever ANSI says), a BIGINT otherwise; read when the call is bound
ExprP BindGroupingIdResult(FunctionBindExpressionInput &input) {
	CheckArgs(input, "grouping_id", 1, 1);
	Builder b(input.context);
	auto value = Arg(input, 0);
	if (!SparkConfBool(input.context, "spark.sql.legacy.integerGroupingId")) {
		return value;
	}
	return SparkCast(b, std::move(value), LogicalType::INTEGER);
}

//! interval_literal_error('message'): a day-time interval literal the tokenizer could not read; Spark rejects it when
//! the statement is parsed (_LEGACY_ERROR_TEMP_0063). The error waits for the statement to be bound because under
//! spark.sql.legacy.fromDayTimeString.enabled the grammar parses the statement again with the legacy pattern
ExprP BindIntervalLiteralError(FunctionBindExpressionInput &input) {
	CheckArgs(input, "interval_literal_error", 1, 1);
	throw ParserException("%s", ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]).ToString());
}

//! analysis_error(message): an error the parser detected that Spark's analyzer raises (the query is bound first, as
//! in Spark: a statement that fails to parse for another reason reports that instead)
ExprP BindAnalysisError(FunctionBindExpressionInput &input) {
	CheckArgs(input, "analysis_error", 1, 1);
	throw BinderException("%s", ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]).ToString());
}

//! histogram_input(x): histogram_numeric's input: Spark's implicit cast of a string (and an untyped NULL) to DOUBLE
ExprP BindHistogramInput(FunctionBindExpressionInput &input) {
	CheckArgs(input, "histogram_numeric", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto norm = Normalize(e->GetReturnType());
	if (IsString(norm) || IsNull(norm)) {
		return SparkImplicitCast(b, std::move(e), LogicalType::DOUBLE);
	}
	return e;
}

//! histogram_x(key): the x of a histogram_numeric bin: the input's type under
//! spark.sql.legacy.histogramNumericPropagateInputType (the default), a DOUBLE otherwise (a DATE as days since the
//! epoch, a TIMESTAMP as microseconds, a year-month interval as months, a day-time interval as microseconds). Spark
//! reads the setting when the query is analyzed for the result type and again when it runs for the value: a view
//! analyzed under the other value fails for a non-DOUBLE input with java.lang.ClassCastException (no error class)
ExprP BindHistogramX(FunctionBindExpressionInput &input) {
	CheckArgs(input, "histogram_numeric", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = e->GetReturnType();
	auto norm = Normalize(type);
	static const string key = "spark.sql.legacy.histogramNumericPropagateInputType";
	bool analyzed = SparkConfBool(input.context, key);
	bool runs = StringUtil::Lower(SparkConfGetSession(input.context, key)) == "true";
	LogicalType result_type = analyzed ? type : LogicalType::DOUBLE;
	if (analyzed != runs && norm.id() != LogicalTypeId::DOUBLE && !IsNull(norm)) {
		auto from = analyzed ? StringUtil::Upper(SparkTypeName(type)) : string("DOUBLE");
		ScalarFunction fail(Identifier("spark_histogram_class_cast@@" + result_type.ToString()), {type}, result_type,
		                    [from](DataChunk &args, ExpressionState &, Vector &result) {
			                    throw InvalidInputException("java.lang.ClassCastException: the histogram_numeric bin was "
			                                                "computed for another value of "
			                                                "spark.sql.legacy.histogramNumericPropagateInputType (%s)",
			                                                from);
		                    });
		fail.SetFallible();
		return b.Kernel(fail, std::move(e));
	}
	if (analyzed || norm.id() == LogicalTypeId::DOUBLE) {
		return e;
	}
	switch (norm.id()) {
	case LogicalTypeId::DATE:
		return b.Call("divide", b.Cast(b.Call("epoch_us", b.Cast(std::move(e), LogicalType::TIMESTAMP)), LogicalType::DOUBLE),
		              b.Constant(Value::DOUBLE(86400000000.0)));
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return b.Cast(b.Call("epoch_us", b.Cast(std::move(e), LogicalType::TIMESTAMP)), LogicalType::DOUBLE);
	case LogicalTypeId::INTERVAL: {
		int start, end;
		if (SparkIntervalRange(type, start, end) && start < 2) {
			auto years = b.Call("date_part", b.Constant(Value("year")), e->Copy());
			auto months = b.Call("date_part", b.Constant(Value("month")), std::move(e));
			return b.Cast(b.Call("add", b.Call("multiply", std::move(years), b.Constant(Value::BIGINT(12))),
			                     std::move(months)),
			              LogicalType::DOUBLE);
		}
		return b.Call("multiply", b.Call("date_part", b.Constant(Value("epoch")), std::move(e)),
		              b.Constant(Value::DOUBLE(1000000.0)));
	}
	default:
		return b.Cast(std::move(e), LogicalType::DOUBLE);
	}
}

//! size_of_constructor(constructor, n, name): size / cardinality of an array / map constructor that Spark's
//! ConstantFolding replaces with its number of elements; the constructor is bound (for its analysis errors) and not
//! evaluated
ExprP BindSizeOfConstructor(FunctionBindExpressionInput &input) {
	CheckArgs(input, "size", 4, 4);
	Builder b(input.context);
	auto cast = ExpressionExecutor::EvaluateScalar(input.context, *input.children[3]).GetValue<bool>();
	if (cast && AnsiEnabled(input.context)) {
		// an ANSI cast can fail: Spark does not fold it (hasNoSideEffect), the constructor is evaluated
		return b.Spark("size", Arg(input, 0));
	}
	auto count = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]);
	return b.Constant(Value::INTEGER(count.GetValue<int32_t>()));
}

//===----------------------------------------------------------------------===//
// array_sort(arr, comparator): java.util.Arrays.sort(Object[], Comparator), i.e. java.util.TimSort (OpenJDK 17),
// ported over the positions of the elements; compare(i, j) reads the comparator's precomputed result for (a[i], a[j])
//===----------------------------------------------------------------------===//
class JavaTimSort {
public:
	using Compare = std::function<int(int32_t, int32_t)>;

	static void Sort(vector<int32_t> &a, const Compare &c) {
		int lo = 0, hi = int(a.size());
		int n_remaining = hi - lo;
		if (n_remaining < 2) {
			return;
		}
		if (n_remaining < MIN_MERGE) {
			int init_run_len = CountRunAndMakeAscending(a, lo, hi, c);
			BinarySort(a, lo, hi, lo + init_run_len, c);
			return;
		}
		JavaTimSort ts(a, c);
		int min_run = MinRunLength(n_remaining);
		do {
			int run_len = CountRunAndMakeAscending(a, lo, hi, c);
			if (run_len < min_run) {
				int force = n_remaining <= min_run ? n_remaining : min_run;
				BinarySort(a, lo, lo + force, lo + run_len, c);
				run_len = force;
			}
			ts.PushRun(lo, run_len);
			ts.MergeCollapse();
			lo += run_len;
			n_remaining -= run_len;
		} while (n_remaining != 0);
		ts.MergeForceCollapse();
	}

private:
	static constexpr int MIN_MERGE = 32;
	static constexpr int MIN_GALLOP = 7;
	vector<int32_t> &a;
	const Compare &c;
	int min_gallop = MIN_GALLOP;
	vector<int32_t> tmp;
	vector<int> run_base, run_len;
	int stack_size = 0;

	JavaTimSort(vector<int32_t> &a_p, const Compare &c_p) : a(a_p), c(c_p) {
		run_base.resize(a.size() + 1);
		run_len.resize(a.size() + 1);
	}

	//! System.arraycopy (overlapping ranges copy as if through a temporary)
	static void ArrayCopy(const vector<int32_t> &src, int src_pos, vector<int32_t> &dst, int dst_pos, int length) {
		if (length <= 0) {
			return;
		}
		memmove(dst.data() + dst_pos, src.data() + src_pos, sizeof(int32_t) * idx_t(length));
	}

	static void BinarySort(vector<int32_t> &a, int lo, int hi, int start, const Compare &c) {
		if (start == lo) {
			start++;
		}
		for (; start < hi; start++) {
			auto pivot = a[start];
			int left = lo;
			int right = start;
			while (left < right) {
				int mid = int((unsigned(left) + unsigned(right)) >> 1);
				if (c(pivot, a[mid]) < 0) {
					right = mid;
				} else {
					left = mid + 1;
				}
			}
			ArrayCopy(a, left, a, left + 1, start - left);
			a[left] = pivot;
		}
	}

	static int CountRunAndMakeAscending(vector<int32_t> &a, int lo, int hi, const Compare &c) {
		int run_hi = lo + 1;
		if (run_hi == hi) {
			return 1;
		}
		if (c(a[run_hi++], a[lo]) < 0) {
			while (run_hi < hi && c(a[run_hi], a[run_hi - 1]) < 0) {
				run_hi++;
			}
			std::reverse(a.begin() + lo, a.begin() + run_hi);
		} else {
			while (run_hi < hi && c(a[run_hi], a[run_hi - 1]) >= 0) {
				run_hi++;
			}
		}
		return run_hi - lo;
	}

	static int MinRunLength(int n) {
		int r = 0;
		while (n >= MIN_MERGE) {
			r |= (n & 1);
			n >>= 1;
		}
		return n + r;
	}

	void PushRun(int base, int len) {
		run_base[stack_size] = base;
		run_len[stack_size] = len;
		stack_size++;
	}

	void MergeCollapse() {
		while (stack_size > 1) {
			int n = stack_size - 2;
			if ((n > 0 && run_len[n - 1] <= run_len[n] + run_len[n + 1]) ||
			    (n > 1 && run_len[n - 2] <= run_len[n] + run_len[n - 1])) {
				if (run_len[n - 1] < run_len[n + 1]) {
					n--;
				}
			} else if (n < 0 || run_len[n] > run_len[n + 1]) {
				break;
			}
			MergeAt(n);
		}
	}

	void MergeForceCollapse() {
		while (stack_size > 1) {
			int n = stack_size - 2;
			if (n > 0 && run_len[n - 1] < run_len[n + 1]) {
				n--;
			}
			MergeAt(n);
		}
	}

	void MergeAt(int i) {
		int base1 = run_base[i];
		int len1 = run_len[i];
		int base2 = run_base[i + 1];
		int len2 = run_len[i + 1];
		run_len[i] = len1 + len2;
		if (i == stack_size - 3) {
			run_base[i + 1] = run_base[i + 2];
			run_len[i + 1] = run_len[i + 2];
		}
		stack_size--;
		int k = GallopRight(a[base2], a, base1, len1, 0, c);
		base1 += k;
		len1 -= k;
		if (len1 == 0) {
			return;
		}
		len2 = GallopLeft(a[base1 + len1 - 1], a, base2, len2, len2 - 1, c);
		if (len2 == 0) {
			return;
		}
		if (len1 <= len2) {
			MergeLo(base1, len1, base2, len2);
		} else {
			MergeHi(base1, len1, base2, len2);
		}
	}

	static int GallopLeft(int32_t key, const vector<int32_t> &a, int base, int len, int hint, const Compare &c) {
		int last_ofs = 0;
		int ofs = 1;
		if (c(key, a[base + hint]) > 0) {
			int max_ofs = len - hint;
			while (ofs < max_ofs && c(key, a[base + hint + ofs]) > 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			last_ofs += hint;
			ofs += hint;
		} else {
			int max_ofs = hint + 1;
			while (ofs < max_ofs && c(key, a[base + hint - ofs]) <= 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			int t = last_ofs;
			last_ofs = hint - ofs;
			ofs = hint - t;
		}
		last_ofs++;
		while (last_ofs < ofs) {
			int m = last_ofs + int(unsigned(ofs - last_ofs) >> 1);
			if (c(key, a[base + m]) > 0) {
				last_ofs = m + 1;
			} else {
				ofs = m;
			}
		}
		return ofs;
	}

	static int GallopRight(int32_t key, const vector<int32_t> &a, int base, int len, int hint, const Compare &c) {
		int ofs = 1;
		int last_ofs = 0;
		if (c(key, a[base + hint]) < 0) {
			int max_ofs = hint + 1;
			while (ofs < max_ofs && c(key, a[base + hint - ofs]) < 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			int t = last_ofs;
			last_ofs = hint - ofs;
			ofs = hint - t;
		} else {
			int max_ofs = len - hint;
			while (ofs < max_ofs && c(key, a[base + hint + ofs]) >= 0) {
				last_ofs = ofs;
				ofs = (ofs << 1) + 1;
				if (ofs <= 0) {
					ofs = max_ofs;
				}
			}
			if (ofs > max_ofs) {
				ofs = max_ofs;
			}
			last_ofs += hint;
			ofs += hint;
		}
		last_ofs++;
		while (last_ofs < ofs) {
			int m = last_ofs + int(unsigned(ofs - last_ofs) >> 1);
			if (c(key, a[base + m]) < 0) {
				ofs = m;
			} else {
				last_ofs = m + 1;
			}
		}
		return ofs;
	}

	[[noreturn]] static void ContractViolated() {
		throw InvalidInputException("java.lang.IllegalArgumentException: Comparison method violates its general contract!");
	}

	void MergeLo(int base1, int len1, int base2, int len2) {
		tmp.assign(a.begin() + base1, a.begin() + base1 + len1);
		int cursor1 = 0;
		int cursor2 = base2;
		int dest = base1;
		a[dest++] = a[cursor2++];
		if (--len2 == 0) {
			ArrayCopy(tmp, cursor1, a, dest, len1);
			return;
		}
		if (len1 == 1) {
			ArrayCopy(a, cursor2, a, dest, len2);
			a[dest + len2] = tmp[cursor1];
			return;
		}
		int mg = min_gallop;
		while (true) {
			int count1 = 0;
			int count2 = 0;
			bool done = false;
			do {
				if (c(a[cursor2], tmp[cursor1]) < 0) {
					a[dest++] = a[cursor2++];
					count2++;
					count1 = 0;
					if (--len2 == 0) {
						done = true;
						break;
					}
				} else {
					a[dest++] = tmp[cursor1++];
					count1++;
					count2 = 0;
					if (--len1 == 1) {
						done = true;
						break;
					}
				}
			} while ((count1 | count2) < mg);
			if (done) {
				break;
			}
			do {
				count1 = GallopRight(a[cursor2], tmp, cursor1, len1, 0, c);
				if (count1 != 0) {
					ArrayCopy(tmp, cursor1, a, dest, count1);
					dest += count1;
					cursor1 += count1;
					len1 -= count1;
					if (len1 <= 1) {
						done = true;
						break;
					}
				}
				a[dest++] = a[cursor2++];
				if (--len2 == 0) {
					done = true;
					break;
				}
				count2 = GallopLeft(tmp[cursor1], a, cursor2, len2, 0, c);
				if (count2 != 0) {
					ArrayCopy(a, cursor2, a, dest, count2);
					dest += count2;
					cursor2 += count2;
					len2 -= count2;
					if (len2 == 0) {
						done = true;
						break;
					}
				}
				a[dest++] = tmp[cursor1++];
				if (--len1 == 1) {
					done = true;
					break;
				}
				mg--;
			} while ((count1 >= MIN_GALLOP) | (count2 >= MIN_GALLOP));
			if (done) {
				break;
			}
			if (mg < 0) {
				mg = 0;
			}
			mg += 2;
		}
		min_gallop = mg < 1 ? 1 : mg;
		if (len1 == 1) {
			ArrayCopy(a, cursor2, a, dest, len2);
			a[dest + len2] = tmp[cursor1];
		} else if (len1 == 0) {
			ContractViolated();
		} else {
			ArrayCopy(tmp, cursor1, a, dest, len1);
		}
	}

	void MergeHi(int base1, int len1, int base2, int len2) {
		tmp.assign(a.begin() + base2, a.begin() + base2 + len2);
		int tmp_base = 0;
		int cursor1 = base1 + len1 - 1;
		int cursor2 = tmp_base + len2 - 1;
		int dest = base2 + len2 - 1;
		a[dest--] = a[cursor1--];
		if (--len1 == 0) {
			ArrayCopy(tmp, tmp_base, a, dest - (len2 - 1), len2);
			return;
		}
		if (len2 == 1) {
			dest -= len1;
			cursor1 -= len1;
			ArrayCopy(a, cursor1 + 1, a, dest + 1, len1);
			a[dest] = tmp[cursor2];
			return;
		}
		int mg = min_gallop;
		while (true) {
			int count1 = 0;
			int count2 = 0;
			bool done = false;
			do {
				if (c(tmp[cursor2], a[cursor1]) < 0) {
					a[dest--] = a[cursor1--];
					count1++;
					count2 = 0;
					if (--len1 == 0) {
						done = true;
						break;
					}
				} else {
					a[dest--] = tmp[cursor2--];
					count2++;
					count1 = 0;
					if (--len2 == 1) {
						done = true;
						break;
					}
				}
			} while ((count1 | count2) < mg);
			if (done) {
				break;
			}
			do {
				count1 = len1 - GallopRight(tmp[cursor2], a, base1, len1, len1 - 1, c);
				if (count1 != 0) {
					dest -= count1;
					cursor1 -= count1;
					len1 -= count1;
					ArrayCopy(a, cursor1 + 1, a, dest + 1, count1);
					if (len1 == 0) {
						done = true;
						break;
					}
				}
				a[dest--] = tmp[cursor2--];
				if (--len2 == 1) {
					done = true;
					break;
				}
				count2 = len2 - GallopLeft(a[cursor1], tmp, tmp_base, len2, len2 - 1, c);
				if (count2 != 0) {
					dest -= count2;
					cursor2 -= count2;
					len2 -= count2;
					ArrayCopy(tmp, cursor2 + 1, a, dest + 1, count2);
					if (len2 <= 1) {
						done = true;
						break;
					}
				}
				a[dest--] = a[cursor1--];
				if (--len1 == 0) {
					done = true;
					break;
				}
				mg--;
			} while ((count1 >= MIN_GALLOP) | (count2 >= MIN_GALLOP));
			if (done) {
				break;
			}
			if (mg < 0) {
				mg = 0;
			}
			mg += 2;
		}
		min_gallop = mg < 1 ? 1 : mg;
		if (len2 == 1) {
			dest -= len1;
			cursor1 -= len1;
			ArrayCopy(a, cursor1 + 1, a, dest + 1, len1);
			a[dest] = tmp[cursor2];
		} else if (len2 == 0) {
			ContractViolated();
		} else {
			ArrayCopy(tmp, tmp_base, a, dest - (len2 - 1), len2);
		}
	}
};

//! comparator_sort(arr, results, legacy): arr sorted by TimSort with results[i][j] = comparator(arr[i], arr[j]) (an
//! INT, or NULL). A NULL result is 0 under spark.sql.legacy.allowNullComparisonResultInArraySort, otherwise
//! COMPARATOR_RETURNS_NULL (Java's NullPointerException when the comparison's first element is NULL: Spark formats it
//! with toString); an array of NULLs (no element type) is not sorted
void ComparatorSortKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &arrays = args.data[0];
	auto &results = args.data[1];
	bool legacy = args.data[2].GetValue(0).GetValue<bool>();
	bool untyped = ListType::GetChildType(arrays.GetType()).id() == LogicalTypeId::SQLNULL;
	for (idx_t row = 0; row < args.size(); row++) {
		auto list = arrays.GetValue(row);
		if (list.IsNull()) {
			result.SetValue(row, Value(result.GetType()));
			continue;
		}
		auto &elements = ListValue::GetChildren(list);
		if (untyped || elements.size() < 2) {
			result.SetValue(row, list);
			continue;
		}
		auto matrix = results.GetValue(row);
		auto &rows = ListValue::GetChildren(matrix);
		vector<int32_t> order(elements.size());
		for (idx_t i = 0; i < order.size(); i++) {
			order[i] = int32_t(i);
		}
		JavaTimSort::Compare compare = [&](int32_t o1, int32_t o2) -> int {
			auto &value = ListValue::GetChildren(rows[idx_t(o1)])[idx_t(o2)];
			if (!value.IsNull()) {
				return value.GetValue<int32_t>();
			}
			if (legacy) {
				return 0;
			}
			if (elements[idx_t(o1)].IsNull()) {
				throw InvalidInputException("java.lang.NullPointerException");
			}
			throw InvalidInputException("[COMPARATOR_RETURNS_NULL] The comparator has returned a NULL for a comparison "
			                            "between %s and %s. It should return a positive integer for \"greater than\", "
			                            "0 for \"equal\" and a negative integer for \"less than\". To revert to "
			                            "deprecated behavior where NULL is treated as 0 (equal), you must set "
			                            "\"spark.sql.legacy.allowNullComparisonResultInArraySort\" to \"true\".",
			                            elements[idx_t(o1)].ToString(), elements[idx_t(o1)].ToString());
		};
		JavaTimSort::Sort(order, compare);
		vector<Value> sorted;
		for (auto i : order) {
			sorted.push_back(elements[idx_t(i)]);
		}
		result.SetValue(row, Value::LIST(ListType::GetChildType(arrays.GetType()), std::move(sorted)));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! comparator_sort(arr, results): the setting is read when the call is bound (Spark keeps it in ArraySort)
ExprP BindComparatorSort(FunctionBindExpressionInput &input) {
	CheckArgs(input, "array_sort", 2, 2);
	Builder b(input.context);
	auto arr = Arg(input, 0);
	auto results = Arg(input, 1);
	auto results_type = LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER));
	bool legacy = SparkConfBool(input.context, "spark.sql.legacy.allowNullComparisonResultInArraySort");
	vector<ExprP> args;
	auto type = arr->GetReturnType();
	if (type.id() != LogicalTypeId::LIST) {
		// an untyped NULL array: the result is NULL
		return b.NullOf(type);
	}
	args.push_back(std::move(arr));
	args.push_back(b.Cast(std::move(results), results_type));
	args.push_back(b.Constant(Value::BOOLEAN(legacy)));
	ScalarFunction sort(Identifier("spark_comparator_sort"), {type, results_type, LogicalType::BOOLEAN}, type,
	                    ComparatorSortKernel);
	sort.SetFallible();
	sort.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return b.Kernel(sort, std::move(args));
}

ExprP BindNarrowInt(FunctionBindExpressionInput &input) {
	CheckArgs(input, "narrow_int", 1, 2);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	if (IsString(type) && input.children.size() == 1) {
		// a string argument is read as an INT (NULL when malformed, CAST_INVALID_INPUT under ANSI); with a second
		// argument it may be a format and stays
		if (AnsiEnabled(input.context)) {
			return b.Spark("cast_value", std::move(value), b.NullOf(LogicalType::INTEGER));
		}
		return SparkCast(b, std::move(value), LogicalType::INTEGER);
	}
	if (type.id() == LogicalTypeId::BIGINT || type.id() == LogicalTypeId::HUGEINT || IsFloating(type) || IsDecimal(type)) {
		// Spark's implicit cast to INT: wraps a BIGINT, truncates a fraction (a string argument may be a format: unchanged);
		// under ANSI an out-of-range value is CAST_OVERFLOW
		if (AnsiEnabled(input.context)) {
			return b.Spark("cast_value", std::move(value), b.NullOf(LogicalType::INTEGER));
		}
		return SparkCast(b, std::move(value), LogicalType::INTEGER);
	}
	return value;
}

//! simple_sort_key(list): true when DuckDB's sort order of the list's elements is Spark's comparison order
//! (numbers, strings, booleans, dates and timestamps; nested values may contain NULLs and are left to the slow path)
ExprP BindSimpleSortKey(FunctionBindExpressionInput &input) {
	CheckArgs(input, "simple_sort_key", 1, 2);
	Builder b(input.context);
	auto type = Normalize(Arg(input, 0)->GetReturnType());
	// the second argument asks for exact types: equal values are indistinguishable (no floating point zeros)
	bool exact = input.children.size() > 1;
	bool simple = false;
	if (type.id() == LogicalTypeId::LIST) {
		switch (Normalize(ListType::GetChildType(type)).id()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::HUGEINT:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::VARCHAR:
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
			simple = true;
			break;
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
			simple = !exact;
			break;
		default:
			break;
		}
	}
	return b.Constant(Value::BOOLEAN(simple));
}

ExprP BindSortArraySimpleKey(FunctionBindExpressionInput &input) {
	CheckArgs(input, "sort_array_simple_key", 1, 1);
	const auto &type = input.children[0]->GetReturnType();
	if (InStrictDialect(input.context) && (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) &&
	    TypeVisitor::Contains(type, [](const LogicalType &child) {
		    return child.id() == LogicalTypeId::MAP || IsCalendarInterval(child);
	    })) {
		RaiseNotOrderable("sort_array", StringUtil::Upper(SparkTypeName(type)));
	}
	return BindSimpleSortKey(input);
}

ExprP BindCollectSetInput(FunctionBindExpressionInput &input) {
	CheckArgs(input, "collect_set_input", 1, 1);
	auto &child = input.children[0];
	if (InStrictDialect(input.context) && TypeVisitor::Contains(child->GetReturnType(), LogicalTypeId::MAP)) {
		throw BinderException("[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE] The input of `collect_set` can't be "
		                      "\"MAP\" type data.");
	}
	return std::move(child);
}

//! `s [NOT] LIKE p` / `ILIKE` without an ESCAPE clause. With a constant pattern that has no backslash, Spark's
//! escape character never applies and DuckDB's own LIKE operators (`~~`, `!~~`, `~~*`, `!~~*`) give the same result.
//! They are not fallible, unlike like_escape: DuckDB moves an ON-clause filter below an outer join, and pushes
//! aggregates below it (TPC-H Q13), only when the predicate cannot fail. Other patterns keep the checked form.
template <bool NEGATE, bool CASE_INSENSITIVE>
ExprP BindLikeOperator(FunctionBindExpressionInput &input) {
	CheckArgs(input, "like", 2, 2);
	Builder b(input.context);
	auto subject = b.Spark("as_string", Arg(input, 0));
	auto pattern_arg = Arg(input, 1);
	auto pattern = b.Spark("as_string", pattern_arg->Copy());
	bool simple = false;
	if (pattern->IsFoldable()) {
		auto value = ExpressionExecutor::EvaluateScalar(input.context, *pattern);
		simple = !value.IsNull() && value.ToString().find('\\') == string::npos;
	}
	if (simple) {
		const char *name = NEGATE ? (CASE_INSENSITIVE ? "!~~*" : "!~~") : (CASE_INSENSITIVE ? "~~*" : "~~");
		return b.Call(name, std::move(subject), std::move(pattern), true);
	}
	vector<ExprP> args;
	args.push_back(std::move(subject));
	args.push_back(b.Spark("check_like_pattern", std::move(pattern)));
	args.push_back(b.Constant(Value("\\")));
	ExprP checked = b.Call(CASE_INSENSITIVE ? "ilike_escape" : "like_escape", std::move(args));
	if (!NEGATE) {
		return checked;
	}
	auto negated = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_NOT, LogicalType::BOOLEAN);
	negated->GetChildrenMutable().push_back(std::move(checked));
	return std::move(negated);
}

ExprP BindPositive(FunctionBindExpressionInput &input) {
	CheckArgs(input, "positive", 1, 1);
	Builder b(input.context);
	auto type = ArgType(input, 0);
	if (InStrictDialect(input.context) && !(IsNumeric(type) || IsString(type) || IsNull(type) ||
	                                        type.id() == LogicalTypeId::INTEGER_LITERAL ||
	                                        type.id() == LogicalTypeId::INTERVAL)) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"(+ x)\": parameter 1 requires "
		                      "the (\"NUMERIC\" or \"INTERVAL\") type, however it has the type \"%s\".",
		                      StringUtil::Upper(SparkTypeName(type)));
	}
	return UnaryNumericOperand(b, Arg(input, 0));
}

ExprP BitwiseOperands(Builder &b, FunctionBindExpressionInput &input, ExprP &right) {
	auto left = Arg(input, 0);
	right = Arg(input, 1);
	auto lt = Normalize(left->GetReturnType());
	auto rt = Normalize(right->GetReturnType());
	if (IsNull(lt)) {
		lt = LogicalType::INTEGER;
	}
	if (IsNull(rt)) {
		rt = LogicalType::INTEGER;
	}
	if (AnsiEnabled(b.context) && IsString(lt) != IsString(rt) && (IsIntegral(lt) || IsIntegral(rt))) {
		// AnsiTypeCoercion: a string next to an integer is a BIGINT (CAST_INVALID_INPUT when it is not one)
		auto &operand = IsString(lt) ? left : right;
		operand = SparkImplicitCast(b, std::move(operand), LogicalType::BIGINT);
		(IsString(lt) ? lt : rt) = LogicalType::BIGINT;
	}
	if (!IsIntegral(lt) || !IsIntegral(rt)) {
		throw BinderException("Bitwise operators require integral operands");
	}
	auto type = WiderIntegral(lt, rt);
	right = b.Cast(std::move(right), type);
	return b.Cast(std::move(left), type);
}

ExprP BindBitAnd(FunctionBindExpressionInput &input) {
	CheckArgs(input, "&", 2, 2);
	Builder b(input.context);
	ExprP right;
	auto left = BitwiseOperands(b, input, right);
	return b.Op("&", std::move(left), std::move(right));
}
ExprP BindBitOr(FunctionBindExpressionInput &input) {
	CheckArgs(input, "|", 2, 2);
	Builder b(input.context);
	ExprP right;
	auto left = BitwiseOperands(b, input, right);
	return b.Op("|", std::move(left), std::move(right));
}
ExprP BindBitXor(FunctionBindExpressionInput &input) {
	CheckArgs(input, "^", 2, 2);
	Builder b(input.context);
	ExprP right;
	auto left = BitwiseOperands(b, input, right);
	return b.Call("xor", std::move(left), std::move(right));
}
ExprP BindBitNot(FunctionBindExpressionInput &input) {
	CheckArgs(input, "~", 1, 1);
	Builder b(input.context);
	auto child = Arg(input, 0);
	auto type = Normalize(child->GetReturnType());
	if (IsNull(type)) {
		child = b.Cast(std::move(child), LogicalType::INTEGER);
	} else if (!IsIntegral(type)) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"~x\": parameter 1 requires "
		                      "the \"INTEGRAL\" type, however it has the type \"%s\".",
		                      StringUtil::Upper(SparkTypeName(type)));
	}
	vector<ExprP> args;
	args.push_back(std::move(child));
	return b.Call("~", std::move(args), true);
}

LogicalType SparkWiderType(ClientContext &context, const LogicalType &a_p, const LogicalType &b_p);

//! `a || b` and concat(): NULL if any input is NULL; arrays concatenate
ExprP BindConcat(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	if (input.children.empty()) {
		return b.Constant(Value(""));
	}
	bool all_lists = true, all_blobs = true, all_null = true;
	for (idx_t i = 0; i < input.children.size(); i++) {
		auto type = ArgType(input, i);
		all_lists = all_lists && (type.id() == LogicalTypeId::LIST || IsNull(type));
		all_blobs = all_blobs && (type.id() == LogicalTypeId::BLOB || IsNull(type));
		all_null = all_null && IsNull(type);
	}
	if (all_null) {
		// Spark's concat of untyped NULLs is a STRING
		return b.Constant(Value(LogicalType::VARCHAR));
	}
	if (InStrictDialect(input.context)) {
		// Spark's concat takes strings, binaries or arrays (all of them arrays, or none)
		for (idx_t i = 0; i < input.children.size(); i++) {
			auto type = ArgType(input, i);
			if (type.id() == LogicalTypeId::MAP || type.id() == LogicalTypeId::STRUCT) {
				throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"concat\": parameter "
				                      "%llu requires the (\"STRING\" or \"BINARY\" or \"ARRAY\") type, however it has "
				                      "the type \"%s\".",
				                      (unsigned long long)(i + 1), StringUtil::Upper(SparkTypeName(type)));
			}
			if (type.id() == LogicalTypeId::LIST && !all_lists) {
				throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"concat\": input to "
				                      "function concat should all be the same type.");
			}
		}
	}
	// spark.sql.function.concatBinaryAsString: binary inputs concatenate as strings
	if (all_blobs && SparkConfBool(input.context, "spark.sql.function.concatBinaryAsString")) {
		all_blobs = false;
	}
	vector<ExprP> args;
	for (idx_t i = 0; i < input.children.size(); i++) {
		args.push_back(Arg(input, i));
	}
	if (all_lists) {
		// Spark coerces the element types to a common type, e.g. array<int> and array<string> -> array<string>
		LogicalType element = LogicalType::SQLNULL;
		for (auto &arg : args) {
			auto type = arg->GetReturnType();
			if (type.id() == LogicalTypeId::LIST) {
				element = SparkWiderType(input.context, element, ListType::GetChildType(type));
			}
		}
		if (!IsNull(element)) {
			for (auto &arg : args) {
				auto type = arg->GetReturnType();
				if (type.id() == LogicalTypeId::LIST && IsNtzType(element) &&
				    IsString(Normalize(ListType::GetChildType(type)))) {
					// ANSI: strings take the TIMESTAMP_NTZ element type with Spark's cast (CAST_INVALID_INPUT)
					arg = ConvertNested(b, std::move(arg), LogicalType::LIST(element),
					                    [](Builder &b, ExprP leaf, const LogicalType &type, const string &) {
						                    return SparkImplicitCast(b, std::move(leaf), type);
					                    });
				} else if (type.id() == LogicalTypeId::LIST && AnsiEnabled(input.context) && HasStringLeaf(type) &&
				           ListType::GetChildType(type) != element) {
					// ConcatCoercion under ANSI: an array of strings takes the other arrays' element type with an ANSI
					// cast (concat(array('abc'), array(true)) is CAST_INVALID_INPUT)
					arg = SparkImplicitCast(b, std::move(arg), LogicalType::LIST(element));
				} else if (type.id() != LogicalTypeId::LIST || ListType::GetChildType(type) != element) {
					arg = b.Cast(std::move(arg), LogicalType::LIST(element));
				}
			}
		}
	}
	// `||` returns NULL if either side is NULL, for strings, lists and blobs alike (unlike DuckDB's concat())
	ExprP result = all_lists || all_blobs ? std::move(args[0]) : ToSparkString(b, std::move(args[0]));
	for (idx_t i = 1; i < args.size(); i++) {
		auto next = all_lists || all_blobs ? std::move(args[i]) : ToSparkString(b, std::move(args[i]));
		result = b.Op("||", std::move(result), std::move(next));
	}
	return result;
}

//===----------------------------------------------------------------------===//
// Access
//===----------------------------------------------------------------------===//
//! `checked`: under ANSI an index out of bounds is INVALID_ARRAY_INDEX ([]); get() is NULL whatever the setting
ExprP BindSubscriptImpl(FunctionBindExpressionInput &input, bool checked) {
	Builder b(input.context);
	auto base = Arg(input, 0);
	auto index = Arg(input, 1);
	auto type = Normalize(base->GetReturnType());
	if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
		// 0-based; out of range (including negative) is NULL
		auto idx = b.Cast(std::move(index), LogicalType::BIGINT);
		if (checked && AnsiEnabled(input.context)) {
			ScalarFunction check(Identifier("spark_ansi_index"), {LogicalType::BIGINT, LogicalType::BIGINT},
			                     LogicalType::BIGINT, AnsiIndexKernel);
			check.SetFallible();
			auto checked = b.Kernel(check, std::move(idx), b.Cast(b.Call("len", base->Copy()), LogicalType::BIGINT));
			return b.Call("list_extract", std::move(base), std::move(checked));
		}
		auto one_based = b.Kernel(ScalarFunction(Identifier("spark_index"), {LogicalType::BIGINT}, LogicalType::BIGINT,
		                                         SparkIndexKernel),
		                          std::move(idx));
		return b.Call("list_extract", std::move(base), std::move(one_based));
	}
	if (type.id() == LogicalTypeId::MAP) {
		auto key_type = MapType::KeyType(type);
		auto index_type = Normalize(index->GetReturnType());
		if (IsNull(key_type)) {
			// map(): Spark's key type is VOID, only a NULL key is accepted
			if (!IsNull(index_type) && InStrictDialect(input.context)) {
				throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the map lookup due to "
				                      "data type mismatch: Parameter 2 requires the \"VOID\" type, however the key has "
				                      "the type \"%s\".",
				                      StringUtil::Upper(SparkTypeName(index_type)));
			}
			return b.NullOf(MapType::ValueType(type));
		}
		if (index_type != key_type) {
			// the key is cast to the map's key type like Spark's implicit cast (a string that is not a number is NULL)
			index = SparkCast(b, std::move(index), key_type);
		}
		return b.Call("map_extract_value", std::move(base), std::move(index));
	}
	if (type.id() == LogicalTypeId::STRUCT) {
		return b.Call("struct_extract", std::move(base), std::move(index));
	}
	if (IsNull(type)) {
		if (InStrictDialect(input.context)) {
			throw BinderException("[INVALID_EXTRACT_BASE_FIELD_TYPE] Can't extract a value from \"NULL\". Need a "
			                      "complex type [STRUCT, ARRAY, MAP] but got \"VOID\".");
		}
		return b.NullOf(LogicalType::SQLNULL);
	}
	throw BinderException("[] is not supported for %s", SparkTypeName(type));
}

ExprP BindSubscript(FunctionBindExpressionInput &input) {
	CheckArgs(input, "[]", 2, 2);
	return BindSubscriptImpl(input, true);
}

//! get(array, index): like [] on an array; Spark's get takes only an array (spark_strict rejects a map or a struct)
ExprP BindGet(FunctionBindExpressionInput &input) {
	CheckArgs(input, "get", 2, 2);
	auto type = Normalize(input.children[0]->GetReturnType());
	if (InStrictDialect(input.context) && !(IsNull(type) || type.id() == LogicalTypeId::LIST ||
	                                        type.id() == LogicalTypeId::ARRAY)) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"get\" due to data type "
		                      "mismatch: Parameter 1 requires the \"ARRAY\" type, however the argument has the type "
		                      "\"%s\".",
		                      StringUtil::Upper(SparkTypeName(type)));
	}
	if (Normalize(input.children[1]->GetReturnType()).id() == LogicalTypeId::BIGINT) {
		// GetArrayItem reads a BIGINT index with Number.intValue(): it wraps (4294967297 is 1), under ANSI too
		Builder b(input.context);
		input.children[1] = SparkCast(b, Arg(input, 1), LogicalType::INTEGER);
	}
	return BindSubscriptImpl(input, false);
}

ExprP BindGetField(FunctionBindExpressionInput &input) {
	CheckArgs(input, ".", 2, 2);
	Builder b(input.context);
	auto base = Arg(input, 0);
	auto type = Normalize(base->GetReturnType());
	if (type.id() == LogicalTypeId::STRUCT && input.children[1]->IsFoldable()) {
		// Spark field names are case-insensitive
		auto name = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
		auto &children = StructType::GetChildTypes(type);
		for (idx_t i = 0; i < children.size(); i++) {
			if (StringUtil::CIEquals(children[i].first.GetIdentifierName(), name)) {
				return b.Call("struct_extract", std::move(base), b.Constant(Value(children[i].first.GetIdentifierName())));
			}
		}
		throw BinderException("No such struct field %s in %s", name, SparkTypeName(type));
	}
	return b.Call("struct_extract", std::move(base), Arg(input, 1));
}

//===----------------------------------------------------------------------===//
// typeof / array / map
//===----------------------------------------------------------------------===//
ExprP BindTypeOf(FunctionBindExpressionInput &input) {
	CheckArgs(input, "typeof", 1, 1);
	Builder b(input.context);
	auto &type = input.children[0]->GetReturnType();
	auto name = SparkTypeName(type);
	if (TypeVisitor::Contains(type, LogicalTypeId::STRUCT) &&
	    input.children[0]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		// a struct column may come from a UNION ALL whose inputs name the fields differently: keep the reference
		// until TypeOfThroughUnionPlan (Spark's PushProjectionThroughUnion) has seen the plan; the value is the
		// analyzed type's name either way
		ScalarFunction marker(Identifier(TYPEOF_UNION_MARKER + name), {type}, LogicalType::VARCHAR,
		                      [name](DataChunk &args, ExpressionState &, Vector &result) {
			                      result.SetVectorType(VectorType::CONSTANT_VECTOR);
			                      result.SetValue(0, Value(name));
		                      });
		return b.Kernel(marker, Arg(input, 0));
	}
	return b.Constant(Value(name));
}

LogicalType SparkWiderType(ClientContext &context, const LogicalType &a_p, const LogicalType &b_p);

bool HasStringType(const LogicalType &type) {
	auto t = Normalize(type);
	switch (t.id()) {
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::STRING_LITERAL:
		return true;
	case LogicalTypeId::LIST:
		return HasStringType(ListType::GetChildType(t));
	case LogicalTypeId::MAP:
		return HasStringType(MapType::KeyType(t)) || HasStringType(MapType::ValueType(t));
	case LogicalTypeId::STRUCT:
		for (idx_t i = 0; i < StructType::GetChildCount(t); i++) {
			if (HasStringType(StructType::GetChildType(t, i))) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

//! Spark's findWiderCommonType: findWiderTypeForTwo folded from the left, the types with a string first (outside ANSI
//! mode), so that CASE / coalesce / IN of a number, a date and a string is a string
LogicalType SparkWiderCommonType(ClientContext &context, const vector<LogicalType> &types) {
	vector<LogicalType> ordered;
	if (AnsiEnabled(context)) {
		ordered = types;
	} else {
		for (auto &type : types) {
			if (HasStringType(type) && std::find(ordered.begin(), ordered.end(), type) == ordered.end()) {
				ordered.push_back(type);
			}
		}
		for (auto &type : types) {
			if (!HasStringType(type)) {
				ordered.push_back(type);
			}
		}
	}
	LogicalType common = LogicalType::SQLNULL;
	for (auto &type : ordered) {
		common = SparkWiderType(context, common, type);
	}
	return common;
}

//! The operands cast to their common type (Spark's findWiderCommonType)
void CastToCommonType(Builder &b, vector<ExprP> &args) {
	vector<LogicalType> types;
	for (auto &arg : args) {
		types.push_back(arg->GetReturnType());
	}
	LogicalType common = SparkWiderCommonType(b.context, types);
	if (IsNull(common)) {
		return;
	}
	for (auto &arg : args) {
		if (arg->GetReturnType() != common) {
			if (IsNtzType(arg->GetReturnType()) && common.id() == LogicalTypeId::TIMESTAMP && !common.HasAlias()) {
				arg = NtzAsTimestamp(b, std::move(arg));
				continue;
			}
			if (arg->GetReturnType().id() == LogicalTypeId::INTERVAL && IsString(common)) {
				arg = ToSparkString(b, std::move(arg));
				continue;
			}
			arg = AnsiEnabled(b.context) ? SparkImplicitCast(b, std::move(arg), common) : b.Cast(std::move(arg), common);
		}
	}
}

//! Spark evaluates an IN list left to right and stops at the first match: under ANSI mode 1 IN ('abc', 1) raises
//! CAST_INVALID_INPUT and 1 IN (1, 'abc') is true, and a NULL value is NULL without evaluating the list. DuckDB
//! rewrites a short IN into an OR and, since v2.0.1, folds a constant OR to TRUE past a branch that cannot be
//! evaluated, so a list with an item that can raise is a CASE, whose conditions keep their order.
ExprP OrderedIn(unique_ptr<BoundOperatorExpression> in) {
	auto &children = in->GetChildrenMutable();
	bool can_throw = false;
	for (idx_t i = 0; i < children.size(); i++) {
		if (children[i]->IsVolatile()) {
			return std::move(in);
		}
		can_throw = can_throw || (i > 0 && children[i]->CanThrow());
	}
	if (!can_throw) {
		return std::move(in);
	}
	auto ordered = make_uniq<BoundCaseExpression>(LogicalType::BOOLEAN);
	auto is_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
	is_null->GetChildrenMutable().push_back(children[0]->Copy());
	BoundCaseCheck null_check;
	null_check.when_expr = std::move(is_null);
	null_check.then_expr = make_uniq<BoundConstantExpression>(Value(LogicalType::BOOLEAN));
	ordered->CaseChecksMutable().push_back(std::move(null_check));
	for (idx_t i = 1; i < children.size(); i++) {
		BoundCaseCheck check;
		check.when_expr =
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, children[0]->Copy(), children[i]->Copy());
		check.then_expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		ordered->CaseChecksMutable().push_back(std::move(check));
	}
	// no item matched, so all of them were evaluated: the IN itself is FALSE, or NULL for a NULL item
	ordered->ElseMutable() = std::move(in);
	return std::move(ordered);
}

//! The field names Spark gives a struct operand: a tuple (row(...)) names a column field by the column and another
//! field colN (CreateStruct); a struct with names keeps them. False for a value that is not a struct.
bool SparkTupleFieldNames(const Expression &expr, vector<string> &names) {
	auto type = expr.GetReturnType();
	names.clear();
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
	    expr.Cast<BoundFunctionExpression>().Function().GetName() == "row") {
		auto &children = expr.Cast<BoundFunctionExpression>().GetChildren();
		for (idx_t i = 0; i < children.size(); i++) {
			auto &child = *children[i];
			names.push_back(child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF && !child.GetAlias().empty()
			                    ? child.GetAlias().GetIdentifierName()
			                    : "col" + to_string(i + 1));
		}
		return true;
	}
	if (type.id() != LogicalTypeId::STRUCT) {
		return false;
	}
	for (idx_t i = 0; i < StructType::GetChildCount(type); i++) {
		auto name = StructType::GetChildName(type, i).GetIdentifierName();
		names.push_back(name.empty() ? "col" + to_string(i + 1) : name);
	}
	return true;
}

//! value IN (items...) after the common type of all operands. Structs compare by position like Spark; operands of
//! different kinds (a struct with a scalar, an array with a struct, ...) are Spark's analysis error, never a
//! comparison of mismatched types.
ExprP BindInListValue(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	vector<ExprP> args;
	for (idx_t i = 0; i < input.children.size(); i++) {
		args.push_back(Arg(input, i));
	}
	auto kind = [](const LogicalType &type) {
		switch (type.id()) {
		case LogicalTypeId::STRUCT:
		case LogicalTypeId::LIST:
		case LogicalTypeId::MAP:
			return type.id();
		case LogicalTypeId::ARRAY:
			return LogicalTypeId::LIST;
		default:
			return LogicalTypeId::INVALID;
		}
	};
	auto mismatch = [&]() {
		string types;
		for (auto &arg : args) {
			types += (types.empty() ? "" : ", ") + SparkTypeName(arg->GetReturnType());
		}
		return BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve IN due to data type mismatch: Input "
		                       "to `in` should all be the same type, but it's [%s]",
		                       types);
	};
	bool nested = false;
	optional_idx first;
	for (idx_t i = 0; i < args.size(); i++) {
		auto type = Normalize(args[i]->GetReturnType());
		if (IsNull(type)) {
			continue;
		}
		nested = nested || kind(type) != LogicalTypeId::INVALID;
		if (!first.IsValid()) {
			first = i;
			continue;
		}
		auto first_type = Normalize(args[first.GetIndex()]->GetReturnType());
		if (kind(type) != kind(first_type) ||
		    (type.id() == LogicalTypeId::STRUCT &&
		     StructType::GetChildCount(type) != StructType::GetChildCount(first_type))) {
			throw mismatch();
		}
	}
	if (!nested) {
		CastToCommonType(b, args);
	} else {
		// operands of the same field types compare as they are (field names do not matter); once a cast is needed,
		// Spark's common struct type requires the same field names (case-insensitive)
		std::function<bool(const LogicalType &, const LogicalType &, bool)> same;
		same = [&](const LogicalType &x, const LogicalType &y, bool names) -> bool {
			auto l = Normalize(x), r = Normalize(y);
			if (IsNull(l) || IsNull(r)) {
				return true;
			}
			if (l.id() != r.id()) {
				// with a cast, atomic types of different ids widen; nested kinds must agree
				auto is_nested = [](const LogicalType &t) {
					return t.id() == LogicalTypeId::STRUCT || t.id() == LogicalTypeId::LIST || t.id() == LogicalTypeId::MAP;
				};
				return names && !is_nested(l) && !is_nested(r);
			}
			switch (l.id()) {
			case LogicalTypeId::STRUCT: {
				if (StructType::GetChildCount(l) != StructType::GetChildCount(r)) {
					return false;
				}
				for (idx_t i = 0; i < StructType::GetChildCount(l); i++) {
					if (names && !StringUtil::CIEquals(StructType::GetChildName(l, i).GetIdentifierName(), StructType::GetChildName(r, i).GetIdentifierName())) {
						return false;
					}
					if (!same(StructType::GetChildType(l, i), StructType::GetChildType(r, i), names)) {
						return false;
					}
				}
				return true;
			}
			case LogicalTypeId::LIST:
				return same(ListType::GetChildType(l), ListType::GetChildType(r), names);
			case LogicalTypeId::MAP:
				return same(MapType::KeyType(l), MapType::KeyType(r), names) &&
				       same(MapType::ValueType(l), MapType::ValueType(r), names);
			default:
				return names || l == r;
			}
		};
		bool structurally_equal = true;
		for (auto &arg : args) {
			structurally_equal = structurally_equal && same(args[0]->GetReturnType(), arg->GetReturnType(), false);
		}
		if (!structurally_equal) {
			for (auto &arg : args) {
				if (!same(args[0]->GetReturnType(), arg->GetReturnType(), true)) {
					throw mismatch();
				}
			}
			if (InStrictDialect(input.context)) {
				// a tuple's fields are named like Spark's CreateStruct: a column keeps its name, another value is
				// colN ((id, id + 1) is struct<id, col2>), which DuckDB's row() does not record
				vector<string> first_names;
				for (idx_t i = 0; i < args.size(); i++) {
					vector<string> names;
					if (!SparkTupleFieldNames(*args[i], names)) {
						continue;
					}
					if (first_names.empty()) {
						first_names = names;
						continue;
					}
					for (idx_t f = 0; f < names.size() && f < first_names.size(); f++) {
						if (!StringUtil::CIEquals(names[f], first_names[f])) {
							throw mismatch();
						}
					}
				}
			}
		}
		LogicalType common = LogicalType::SQLNULL;
		if (structurally_equal) {
			// equal up to field names: compared by position, as the first operand's type
			for (auto &arg : args) {
				if (!IsNull(Normalize(arg->GetReturnType()))) {
					common = arg->GetReturnType();
					break;
				}
			}
		} else {
			try {
				for (auto &arg : args) {
					common = SparkWiderType(b.context, common, arg->GetReturnType());
				}
			} catch (std::exception &) {
				throw mismatch();
			}
		}
		for (auto &arg : args) {
			if (arg->GetReturnType() != common) {
				// InConversion's Cast: an ANSI cast under ANSI (array('a') with array(1): CAST_INVALID_INPUT)
				arg = AnsiEnabled(b.context) ? SparkImplicitCast(b, std::move(arg), common)
				                             : SparkCast(b, std::move(arg), common);
			}
		}
	}
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::COMPARE_IN, LogicalType::BOOLEAN);
	for (auto &arg : args) {
		result->GetChildrenMutable().push_back(std::move(arg));
	}
	return OrderedIn(std::move(result));
}

ExprP BindCoalesceValue(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	vector<ExprP> args;
	for (idx_t i = 0; i < input.children.size(); i++) {
		args.push_back(Arg(input, i));
	}
	CastToCommonType(b, args);
	return b.Coalesce(std::move(args));
}

//! Triples of (source eligibility, name, value). The ordinary binder has already resolved every child.
ExprP BindNamedStruct(FunctionBindExpressionInput &input) {
	auto &args = input.children;
	if (args.empty() || args.size() % 3 != 0) {
		throw BinderException("Invalid arguments to internal named_struct helper");
	}
	for (idx_t i = 0; i < args.size(); i += 3) {
		auto &name = *args[i + 1];
		if (args[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT || ArgType(input, i) != LogicalType::BOOLEAN) {
			throw BinderException("Invalid eligibility flag for named_struct");
		}
		auto &flag = args[i]->Cast<BoundConstantExpression>().GetValue();
		if (name.HasParameter()) {
			throw ParameterNotResolvedException();
		}
		if (flag.IsNull() || !BooleanValue::Get(flag) || !IsString(name.GetReturnType()) || !name.IsFoldable()) {
			throw BinderException("[DATATYPE_MISMATCH.CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING] Only foldable "
			                      "\"STRING\" expressions are allowed to appear at odd positions in named_struct");
		}
	}
	// Spark checks *all* names for type/foldability before evaluating any name for the null check.
	vector<pair<Identifier, ExprP>> fields;
	for (idx_t i = 0; i < args.size(); i += 3) {
		auto name = ExpressionExecutor::EvaluateScalar(input.context, *args[i + 1]);
		if (name.IsNull()) {
			continue; // A later name may still raise an evaluation error before Spark checks for nulls.
		}
		fields.emplace_back(Identifier(StringValue::Get(name)), Arg(input, i + 2));
	}
	if (fields.size() != args.size() / 3) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_NULL] Field name in named_struct must not be null");
	}
	auto &catalog = Catalog::GetSystemCatalog(input.context);
	auto &pack = catalog.GetEntry<ScalarFunctionCatalogEntry>(
	    input.context, QualifiedName(catalog.GetName(), Identifier(DEFAULT_SCHEMA), Identifier("struct_pack")));
	ErrorData error;
	auto result = FunctionBinder(input.context).BindScalarFunction(pack, std::move(fields), error);
	if (!result) {
		error.Throw();
	}
	return result;
}

ExprP BindArray(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	vector<ExprP> args;
	for (idx_t i = 0; i < input.children.size(); i++) {
		args.push_back(Arg(input, i));
	}
	CastToCommonType(b, args);
	if (args.empty()) {
		// array(): ARRAY<VOID>, ARRAY<STRING> under spark.sql.legacy.createEmptyCollectionUsingStringType (read when
		// the call is bound; map() is map_from_arrays(array(), array()))
		auto element = SparkConfBool(input.context, "spark.sql.legacy.createEmptyCollectionUsingStringType")
		                   ? LogicalType::VARCHAR
		                   : LogicalType::SQLNULL;
		return b.Constant(Value::LIST(element, {}));
	}
	return b.Call("list_value", std::move(args));
}

// spark.sql.mapKeyDedupPolicy=LAST_WIN: the 1-based positions of the entries a map keeps, in the order of the first
// occurrence of every key (LAST = false: the position of the first entry of the key, LAST = true: of its last one)
//! Spark's error for a NULL key of a map being built (DuckDB's map says "Map keys can not be NULL")
[[noreturn]] void ThrowNullMapKey() {
	throw InvalidInputException("[NULL_MAP_KEY] Cannot use null as map key.");
}

template <bool LAST, bool ENTRIES = false>
void MapDedupIndexKernel(DataChunk &args, ExpressionState &, Vector &result) {
	idx_t count = args.size();
	vector<vector<Value>> out(count);
	vector<bool> nulls(count, false);
	for (idx_t row = 0; row < count; row++) {
		auto list = args.data[0].GetValue(row);
		if (list.IsNull()) {
			nulls[row] = true;
			continue;
		}
		auto &items = ListValue::GetChildren(list);
		vector<Value> keys;
		for (auto &item : items) {
			keys.push_back(ENTRIES ? (item.IsNull() ? item : StructValue::GetChildren(item)[0]) : item);
		}
		vector<idx_t> first, last;
		for (idx_t i = 0; i < keys.size(); i++) {
			if (keys[i].IsNull() && (!ENTRIES || !items[i].IsNull())) {
				ThrowNullMapKey();
			}
			idx_t found = first.size();
			for (idx_t j = 0; j < first.size(); j++) {
				if (ValueOperations::NotDistinctFrom(keys[first[j]], keys[i])) {
					found = j;
					break;
				}
			}
			if (found == first.size()) {
				first.push_back(i);
				last.push_back(i);
			} else {
				last[found] = i;
			}
		}
		for (idx_t j = 0; j < first.size(); j++) {
			out[row].push_back(Value::BIGINT(int64_t((LAST ? last[j] : first[j]) + 1)));
		}
	}
	for (idx_t row = 0; row < count; row++) {
		result.SetValue(row, nulls[row] ? Value(LogicalType::LIST(LogicalType::BIGINT))
		                               : Value::LIST(LogicalType::BIGINT, out[row]));
	}
}

// the keys (or the {key, value} entries) of a map must be distinct: Spark's [DUPLICATED_MAP_KEY], where DuckDB's map
// only says that the keys must be unique. The list passes through unchanged.
[[noreturn]] void ThrowDuplicateMapKey(const Value &key) {
	throw InvalidInputException(
	    "[DUPLICATED_MAP_KEY] Duplicate map key %s was found, please check the input data. If you want "
	    "to remove the duplicated keys, you can set \"spark.sql.mapKeyDedupPolicy\" to \"LAST_WIN\" so "
	    "that the key inserted at last takes precedence.",
	    key.ToString());
}

//! The keys of every list in `list` (or the first field of its structs) are distinct. The keys are hashed as a
//! vector; a Value is built only for two keys with the same hash (a duplicate, or a rare collision).
template <bool ENTRIES>
void CheckDistinctMapKeys(Vector &list, idx_t count) {
	UnifiedVectorFormat list_data;
	list.ToUnifiedFormat(list_data);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(list_data);
	idx_t child_count = ListVector::GetListSize(list);
	if (child_count == 0) {
		return;
	}
	auto &child = ListVector::GetChildMutable(list);
	Vector *keys = &child;
	if (ENTRIES) {
		keys = &StructVector::GetEntries(child)[0];
	}
	// Spark's map builder checks the keys row by row and in order: a NULL key is NULL_MAP_KEY, a key seen before in
	// the row DUPLICATED_MAP_KEY; the first of the two in a row is raised
	UnifiedVectorFormat key_data, entry_data;
	keys->ToUnifiedFormat(child_count, key_data);
	child.ToUnifiedFormat(child_count, entry_data);
	bool may_have_null = key_data.validity.CanHaveNull();
	Vector hashes(LogicalType::HASH, child_count);
	if (child_count >= 2) {
		VectorOperations::Hash(*keys, hashes, child_count);
		hashes.Flatten(child_count);
	}
	auto hash = FlatVector::GetData<hash_t>(hashes);
	vector<std::pair<hash_t, idx_t>> sorted;
	for (idx_t row = 0; row < count; row++) {
		auto index = list_data.sel->get_index(row);
		if (!list_data.validity.RowIsValid(index)) {
			continue;
		}
		auto entry = entries[index];
		idx_t first_null = entry.offset + entry.length;
		if (may_have_null) {
			for (idx_t i = entry.offset; i < entry.offset + entry.length; i++) {
				if (!key_data.validity.RowIsValid(key_data.sel->get_index(i)) &&
				    (!ENTRIES || entry_data.validity.RowIsValid(entry_data.sel->get_index(i)))) {
					first_null = i;
					break;
				}
			}
		}
		idx_t first_duplicate = entry.offset + entry.length;
		Value duplicate;
		if (entry.length >= 2) {
			sorted.clear();
			for (idx_t i = 0; i < entry.length; i++) {
				sorted.emplace_back(hash[entry.offset + i], entry.offset + i);
			}
			std::sort(sorted.begin(), sorted.end());
			for (idx_t i = 1; i < sorted.size(); i++) {
				if (sorted[i].first != sorted[i - 1].first || sorted[i].second >= first_duplicate) {
					continue;
				}
				// equal hashes: the same key unless a collision (NULL keys are not checked)
				for (idx_t k = i; k > 0 && sorted[k - 1].first == sorted[i].first; k--) {
					auto a = keys->GetValue(sorted[k - 1].second);
					auto b = keys->GetValue(sorted[i].second);
					if (!a.IsNull() && !b.IsNull() && ValueOperations::NotDistinctFrom(a, b)) {
						first_duplicate = sorted[i].second;
						duplicate = a;
						break;
					}
				}
			}
		}
		if (first_null < first_duplicate) {
			ThrowNullMapKey();
		}
		if (first_duplicate < entry.offset + entry.length) {
			ThrowDuplicateMapKey(duplicate);
		}
	}
}

//! The first row with a NULL key (Spark's NULL_MAP_KEY; DuckDB's own error carries no class), or `count`
template <bool ENTRIES>
idx_t FirstNullMapKeyRow(Vector &list, idx_t count) {
	UnifiedVectorFormat list_data;
	list.ToUnifiedFormat(count, list_data);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(list_data);
	idx_t child_count = ListVector::GetListSize(list);
	if (child_count == 0) {
		return count;
	}
	auto &child = ListVector::GetChildMutable(list);
	Vector *keys = &child;
	if (ENTRIES) {
		keys = &StructVector::GetEntries(child)[0];
	}
	UnifiedVectorFormat key_data;
	keys->ToUnifiedFormat(child_count, key_data);
	for (idx_t row = 0; row < count; row++) {
		auto index = list_data.sel->get_index(row);
		if (!list_data.validity.RowIsValid(index)) {
			continue;
		}
		auto entry = entries[index];
		for (idx_t i = 0; i < entry.length; i++) {
			if (!key_data.validity.RowIsValid(key_data.sel->get_index(entry.offset + i))) {
				return row;
			}
		}
	}
	return count;
}

template <bool ENTRIES>
void MapDuplicateCheckKernel(DataChunk &args, ExpressionState &, Vector &result) {
	// rows in order: a duplicate key before the first row with a NULL key is reported first, like Spark
	auto null_row = FirstNullMapKeyRow<ENTRIES>(args.data[0], args.size());
	CheckDistinctMapKeys<ENTRIES>(args.data[0], null_row);
	if (null_row < args.size()) {
		throw InvalidInputException("[NULL_MAP_KEY] Cannot use null as map key.");
	}
	result.Reference(args.data[0]);
}

//! (map, keys of all the maps concatenated): the map, once the keys are known to be distinct
void MapConcatCheckKernel(DataChunk &args, ExpressionState &, Vector &result) {
	CheckDistinctMapKeys<false>(args.data[1], args.size());
	result.Reference(args.data[0]);
}

// map_from_entries(entries) and the other builders of a map from a list of {key, value} structs
ExprP BindMapFromEntries(FunctionBindExpressionInput &input) {
	CheckArgs(input, "map_from_entries", 1, 1);
	Builder b(input.context);
	auto entries = Arg(input, 0);
	if (SparkConfEquals(input.context, "spark.sql.mapKeyDedupPolicy", "LAST_WIN") &&
	    entries->GetReturnType().id() == LogicalTypeId::LIST &&
	    ListType::GetChildType(entries->GetReturnType()).id() == LogicalTypeId::STRUCT) {
		ScalarFunction last_fn(Identifier("map_dedup_entries"), {entries->GetReturnType()},
		                       LogicalType::LIST(LogicalType::BIGINT), MapDedupIndexKernel<true, true>);
		last_fn.SetFallible();
		auto last = b.Kernel(last_fn, entries->Copy());
		entries = b.Call("list_select", std::move(entries), std::move(last));
	} else if (entries->GetReturnType().id() == LogicalTypeId::LIST &&
	           ListType::GetChildType(entries->GetReturnType()).id() == LogicalTypeId::STRUCT) {
		ScalarFunction check_fn(Identifier("map_duplicate_check_entries"), {entries->GetReturnType()},
		                        entries->GetReturnType(), MapDuplicateCheckKernel<true>);
		check_fn.SetFallible();
		entries = b.Kernel(check_fn, std::move(entries));
	}
	return b.Call("map_from_entries", std::move(entries));
}

// elt_list(values...): the candidates of elt(); binary stays binary unless spark.sql.function.eltOutputAsString
ExprP BindEltList(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	bool all_binary = !input.children.empty();
	const bool strict = InStrictDialect(input.context);
	for (idx_t i = 0; i < input.children.size(); i++) {
		auto type = ArgType(input, i);
		if (strict && type.IsNested()) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] elt requires STRING or BINARY choices, not %s",
			                      SparkTypeName(type));
		}
		all_binary = all_binary && type.id() == LogicalTypeId::BLOB;
	}
	all_binary = all_binary && !SparkConfBool(input.context, "spark.sql.function.eltOutputAsString");
	vector<ExprP> args;
	for (idx_t i = 0; i < input.children.size(); i++) {
		auto arg = Arg(input, i);
		args.push_back(all_binary ? std::move(arg) : b.Spark("as_string", std::move(arg)));
	}
	return b.Call("list_value", std::move(args));
}

//! elt under ANSI: an index outside 1..count is INVALID_ARRAY_INDEX when the row is evaluated (NULL stays NULL)
void EltIndexErrorKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnifiedVectorFormat index;
	args.data[0].ToUnifiedFormat(args.size(), index);
	auto count = args.data[1].GetValue(0).GetValue<int32_t>();
	auto values = UnifiedVectorFormat::GetData<int32_t>(index);
	for (idx_t i = 0; i < args.size(); i++) {
		auto idx = index.sel->get_index(i);
		if (index.validity.RowIsValid(idx)) {
			throw InvalidInputException("[INVALID_ARRAY_INDEX] The index %d is out of bounds. The array has %d "
			                            "elements. Use the SQL function `get()` to tolerate accessing element at "
			                            "invalid index and return NULL instead. If necessary set "
			                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.",
			                            values[idx], count);
		}
	}
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::SetNull(result, true);
}

//! elt(n, v1, ..., vk) (Spark's Elt): only the selected choice is evaluated, like Spark, whose Elt evaluates the
//! index and then that one child. A CASE on the index, which DuckDB evaluates lazily per branch. The result is
//! BINARY when every choice is (and eltOutputAsString is off), else STRING. An index that must not be evaluated twice
//! (rand(), a subquery) is passed in through invoke(); the choices are then evaluated first, as before.
ExprP BindElt(FunctionBindExpressionInput &input) {
	if (input.children.size() < 2) {
		throw BinderException("elt requires at least two arguments");
	}
	Builder b(input.context);
	const bool strict = InStrictDialect(input.context);
	bool all_binary = true;
	for (idx_t i = 1; i < input.children.size(); i++) {
		auto type = ArgType(input, i);
		if (strict && type.IsNested()) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] elt requires STRING or BINARY choices, not %s",
			                      SparkTypeName(type));
		}
		all_binary = all_binary && type.id() == LogicalTypeId::BLOB;
	}
	all_binary = all_binary && !SparkConfBool(input.context, "spark.sql.function.eltOutputAsString");
	auto type = all_binary ? LogicalType::BLOB : LogicalType::VARCHAR;
	auto index = b.Spark("elt_index", Arg(input, 0));
	vector<ExprP> choices;
	for (idx_t i = 1; i < input.children.size(); i++) {
		auto arg = Arg(input, i);
		choices.push_back(all_binary ? b.Cast(std::move(arg), type) : b.Spark("as_string", std::move(arg)));
	}
	auto count = int32_t(choices.size());
	auto build = [&](const std::function<ExprP()> &index_of, vector<ExprP> values) -> ExprP {
		ExprP otherwise;
		if (SparkAnsiEnabled(input.context)) {
			ScalarFunction error(Identifier("elt_index_error"), {LogicalType::INTEGER, LogicalType::INTEGER}, type,
			                     EltIndexErrorKernel);
			error.SetFallible();
			error.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
			otherwise = b.Kernel(error, index_of(), b.Constant(Value::INTEGER(count)));
		} else {
			otherwise = b.NullOf(type);
		}
		auto result = make_uniq<BoundCaseExpression>(type);
		for (idx_t i = 0; i < values.size(); i++) {
			BoundCaseCheck check;
			check.when_expr = b.Compare(ExpressionType::COMPARE_EQUAL, index_of(), b.Constant(Value::INTEGER(int32_t(i + 1))));
			check.then_expr = std::move(values[i]);
			result->CaseChecksMutable().push_back(std::move(check));
		}
		result->ElseMutable() = std::move(otherwise);
		return ExprP(std::move(result));
	};
	if (!index->IsVolatile() && !ContainsSubquery(*index)) {
		auto &shared = *index;
		return build([&]() { return shared.Copy(); }, std::move(choices));
	}
	// invoke(lambda i, c...: CASE ..., index, choices that are not constants)
	vector<ExprP> sources;
	sources.push_back(std::move(index));
	vector<idx_t> slots(choices.size(), DConstants::INVALID_INDEX);
	for (idx_t i = 0; i < choices.size(); i++) {
		if (!choices[i]->IsFoldable()) {
			slots[i] = sources.size();
			sources.push_back(std::move(choices[i]));
		}
	}
	idx_t params = sources.size();
	auto reference = [&](idx_t slot) {
		return ExprP(make_uniq<BoundReferenceExpression>(Identifier("a" + to_string(slot)), sources[slot]->GetReturnType(),
		                                                 params - 1 - slot));
	};
	vector<ExprP> values;
	for (idx_t i = 0; i < choices.size(); i++) {
		values.push_back(slots[i] == DConstants::INVALID_INDEX ? std::move(choices[i]) : reference(slots[i]));
	}
	auto body = build([&]() { return reference(0); }, std::move(values));
	vector<Identifier> names;
	for (idx_t k = params; k > 0; k--) {
		names.push_back(Identifier("a" + to_string(k - 1)));
	}
	auto lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body), params);
	lambda->SetParameterNames(names);
	vector<ExprP> arguments;
	arguments.push_back(std::move(lambda));
	for (auto &source : sources) {
		arguments.push_back(std::move(source));
	}
	FunctionBinder binder(input.context);
	return binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier("invoke"), std::move(arguments));
}

// conf_bool('spark.sql.key'): the value of a boolean setting, as a constant at bind time (macros use it to branch)
ExprP BindConfBool(FunctionBindExpressionInput &input) {
	CheckArgs(input, "conf_bool", 1, 1);
	auto &child = *input.children[0];
	if (child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		throw BinderException("conf_bool: the key must be a constant");
	}
	auto key = child.Cast<BoundConstantExpression>().GetValue().ToString();
	return make_uniq<BoundConstantExpression>(Value::BOOLEAN(SparkConfBool(input.context, key)));
}

// map_concat: a NULL map makes the result NULL (DuckDB treats it as empty)
ExprP BindMapConcat(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	vector<ExprP> args;
	ExprP any_null;
	for (idx_t i = 0; i < input.children.size(); i++) {
		auto arg = Arg(input, i);
		auto is_null = b.IsNull(arg->Copy());
		any_null = any_null ? b.Or(std::move(any_null), std::move(is_null)) : std::move(is_null);
		args.push_back(std::move(arg));
	}
	if (args.empty()) {
		vector<ExprP> none;
		return b.Call("map", std::move(none));
	}
	// FunctionArgumentConversion: maps of different types are cast to their findWiderCommonType (left unchanged
	// when there is none)
	vector<LogicalType> types;
	bool all_maps = true, same = true;
	for (auto &arg : args) {
		types.push_back(arg->GetReturnType());
		all_maps = all_maps && types.back().id() == LogicalTypeId::MAP;
		same = same && types.back() == types[0];
	}
	if (all_maps && !same) {
		LogicalType common;
		auto found = spark::SparkCoercionRules(input.context).WiderCommonType(types, common);
		if (found == CoercionResult::NONE && InStrictDialect(input.context)) {
			// MapConcat.checkInputDataTypes
			string names;
			for (auto &type : types) {
				names += (names.empty() ? "\"" : ", \"") + StringUtil::Upper(SparkTypeName(type)) + "\"";
			}
			throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"map_concat\" due to data type "
			                      "mismatch: Input to `map_concat` should all be the same type, but it's [%s].",
			                      names);
		}
		if (found != CoercionResult::NONE && SparkWiderCommonType(input.context, types).id() == LogicalTypeId::MAP) {
			CastToCommonType(b, args);
		}
	}
	ExprP all_keys;
	if (!SparkConfEquals(input.context, "spark.sql.mapKeyDedupPolicy", "LAST_WIN")) {
		for (auto &arg : args) {
			auto keys = b.Call("map_keys", arg->Copy());
			all_keys = all_keys ? b.Call("list_concat", std::move(all_keys), std::move(keys)) : std::move(keys);
		}
	}
	auto result = b.Call("map_concat", std::move(args));
	if (all_keys) {
		ScalarFunction check_fn(Identifier("map_concat_duplicate_check"), {result->GetReturnType(), all_keys->GetReturnType()},
		                        result->GetReturnType(), MapConcatCheckKernel);
		check_fn.SetFallible();
		result = b.Kernel(check_fn, std::move(result), std::move(all_keys));
	}
	auto type = result->GetReturnType();
	return b.Case(std::move(any_null), b.NullOf(type), std::move(result));
}

//! (keys, values) -> keys, once each row's two lists have the same length (ArrayBasedMapBuilder.putAll checks it
//! before the keys: _LEGACY_ERROR_TEMP_2128)
void MapLengthCheckKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnifiedVectorFormat keys, values;
	args.data[0].ToUnifiedFormat(args.size(), keys);
	args.data[1].ToUnifiedFormat(args.size(), values);
	auto key_entries = UnifiedVectorFormat::GetData<list_entry_t>(keys);
	auto value_entries = UnifiedVectorFormat::GetData<list_entry_t>(values);
	for (idx_t row = 0; row < args.size(); row++) {
		auto k = keys.sel->get_index(row), v = values.sel->get_index(row);
		if (keys.validity.RowIsValid(k) && values.validity.RowIsValid(v) &&
		    key_entries[k].length != value_entries[v].length) {
			throw InvalidInputException("[_LEGACY_ERROR_TEMP_2128] The key array and value array of MapData must have "
			                            "the same length.");
		}
	}
	result.Reference(args.data[0]);
}

ExprP BindMapFromArraysImpl(FunctionBindExpressionInput &input, bool check_lengths) {
	CheckArgs(input, "map_from_arrays", 2, 2);
	Builder b(input.context);
	auto keys = Arg(input, 0);
	auto values = Arg(input, 1);
	Value constant_keys;
	if (keys->GetReturnType().id() == LogicalTypeId::LIST && keys->IsFoldable() &&
	    ExpressionExecutor::TryEvaluateScalar(input.context, *keys, constant_keys) && constant_keys.IsNull()) {
		// a NULL array (NULL, typed array<void> by the argument's implicit cast): a NULL map
		keys = make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL));
	}
	if (keys->GetReturnType().id() == LogicalTypeId::LIST &&
	    ListType::GetChildType(keys->GetReturnType()).id() == LogicalTypeId::SQLNULL) {
		// MAP(): an empty map
		vector<ExprP> none;
		return b.Call("map", std::move(none));
	}
	if (check_lengths && keys->GetReturnType().id() == LogicalTypeId::LIST &&
	    values->GetReturnType().id() == LogicalTypeId::LIST) {
		ScalarFunction length_fn(Identifier("map_length_check"), {keys->GetReturnType(), values->GetReturnType()},
		                         keys->GetReturnType(), MapLengthCheckKernel);
		length_fn.SetFallible();
		keys = b.Kernel(length_fn, std::move(keys), values->Copy());
	}
	if (SparkConfEquals(input.context, "spark.sql.mapKeyDedupPolicy", "LAST_WIN") &&
	    keys->GetReturnType().id() == LogicalTypeId::LIST) {
		auto list_type = LogicalType::LIST(LogicalType::BIGINT);
		ScalarFunction first_fn(Identifier("map_dedup_first"), {keys->GetReturnType()}, list_type,
		                        MapDedupIndexKernel<false>);
		ScalarFunction last_fn(Identifier("map_dedup_last"), {keys->GetReturnType()}, list_type,
		                       MapDedupIndexKernel<true>);
		first_fn.SetFallible();
		last_fn.SetFallible();
		auto first = b.Kernel(first_fn, keys->Copy());
		auto last = b.Kernel(last_fn, keys->Copy());
		auto new_keys = b.Call("list_select", std::move(keys), std::move(first));
		auto new_values = b.Call("list_select", std::move(values), std::move(last));
		return b.Call("map", std::move(new_keys), std::move(new_values));
	}
	if (keys->GetReturnType().id() == LogicalTypeId::LIST) {
		ScalarFunction check_fn(Identifier("map_duplicate_check_keys"), {keys->GetReturnType()}, keys->GetReturnType(),
		                        MapDuplicateCheckKernel<false>);
		check_fn.SetFallible();
		keys = b.Kernel(check_fn, std::move(keys));
	}
	return b.Call("map", std::move(keys), std::move(values));
}

//! map_from_arrays(keys, values): the two arrays may differ in length
ExprP BindMapFromArrays(FunctionBindExpressionInput &input) {
	return BindMapFromArraysImpl(input, true);
}

//! map(k1, v1, ...) (map_ctor of the two lists it was written as): equal lengths by construction
ExprP BindMapCtor(FunctionBindExpressionInput &input) {
	return BindMapFromArraysImpl(input, false);
}

//===----------------------------------------------------------------------===//
// Generators: explode / posexplode (+ _outer) rows as a list of structs, unnested by the caller
//===----------------------------------------------------------------------===//
struct ExplodeBindData : public FunctionData {
	ExplodeBindData(bool pos_p, bool outer_p) : pos(pos_p), outer(outer_p) {
	}
	bool pos;
	bool outer;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<ExplodeBindData>(pos, outer);
	}
	bool Equals(const FunctionData &other) const override {
		auto &o = other.Cast<ExplodeBindData>();
		return pos == o.pos && outer == o.outer;
	}
};

LogicalType ExplodeRowType(const LogicalType &input, bool pos, const string &aliases = "") {
	vector<std::pair<string, LogicalType>> columns;
	if (pos) {
		columns.emplace_back("pos", LogicalType::INTEGER);
	}
	if (input.id() == LogicalTypeId::MAP) {
		columns.emplace_back("key", MapType::KeyType(input));
		columns.emplace_back("value", MapType::ValueType(input));
	} else {
		columns.emplace_back("col", ListType::GetChildType(input));
	}
	if (!aliases.empty()) {
		// `generator AS name` / `generator AS (a, b)`: one alias per output column
		auto names = StringUtil::Split(aliases, ',');
		if (names.size() != columns.size()) {
			throw BinderException("[UDTF_ALIAS_NUMBER_MISMATCH] The number of aliases supplied in the AS clause does not "
			                      "match the number of columns output by the UDTF: expected %llu aliases, got %llu",
			                      (unsigned long long)columns.size(), (unsigned long long)names.size());
		}
		for (idx_t i = 0; i < columns.size(); i++) {
			columns[i].first = names[i];
		}
	}
	child_list_t<LogicalType> fields;
	for (auto &column : columns) {
		fields.emplace_back(Identifier(column.first), column.second);
	}
	return LogicalType::LIST(LogicalType::STRUCT(std::move(fields)));
}

void ExplodeRowsKernel(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<ExplodeBindData>();
	auto count = args.size();
	auto &input = args.data[0];
	bool is_map = input.GetType().id() == LogicalTypeId::MAP;
	UnifiedVectorFormat format;
	input.ToUnifiedFormat(format);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
	auto &input_child = ListVector::GetChild(input);
	auto input_child_size = ListVector::GetListSize(input);

	idx_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		auto idx = format.sel->get_index(i);
		bool valid = format.validity.RowIsValid(idx);
		idx_t length = valid ? entries[idx].length : 0;
		total += (length == 0 && info.outer) ? 1 : length;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	ListVector::Reserve(result, total);
	auto &result_child = ListVector::GetChildMutable(result);
	auto &fields = StructVector::GetEntries(result_child);
	auto result_entries = FlatVector::GetDataMutable<list_entry_t>(result);
	SelectionVector sel(MaxValue<idx_t>(total, 1));
	vector<idx_t> null_positions;
	vector<int32_t> positions(total);
	idx_t offset = 0;
	for (idx_t i = 0; i < count; i++) {
		auto idx = format.sel->get_index(i);
		bool valid = format.validity.RowIsValid(idx);
		idx_t length = valid ? entries[idx].length : 0;
		if (length == 0) {
			if (info.outer) {
				result_entries[i] = list_entry_t(offset, 1);
				sel.set_index(offset, 0);
				null_positions.push_back(offset);
				offset++;
			} else {
				result_entries[i] = list_entry_t(offset, 0);
			}
			continue;
		}
		result_entries[i] = list_entry_t(offset, length);
		for (idx_t j = 0; j < length; j++) {
			sel.set_index(offset + j, entries[idx].offset + j);
			positions[offset + j] = int32_t(j);
		}
		offset += length;
	}
	idx_t field = 0;
	if (info.pos) {
		auto &pos_vector = fields[field++];
		auto pos_data = FlatVector::GetDataMutable<int32_t>(pos_vector);
		for (idx_t k = 0; k < total; k++) {
			pos_data[k] = positions[k];
		}
	}
	vector<reference<const Vector>> sources;
	if (is_map) {
		auto &kv = StructVector::GetEntries(input_child);
		sources.push_back(kv[0]);
		sources.push_back(kv[1]);
	} else {
		sources.push_back(input_child);
	}
	for (auto &source : sources) {
		auto &target = fields[field++];
		if (input_child_size > 0 && total > 0) {
			VectorOperations::Copy(source.get(), target, sel, total, 0, 0);
		}
		if (input_child_size == 0) {
			for (idx_t k = 0; k < total; k++) {
				FlatVector::ValidityMutable(target).SetInvalid(k);
			}
		}
	}
	for (auto position : null_positions) {
		for (idx_t f = 0; f < fields.size(); f++) {
			FlatVector::ValidityMutable(fields[f]).SetInvalid(position);
		}
	}
	ListVector::SetListSize(result, total);
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

template <bool POS, bool OUTER>
unique_ptr<FunctionData> ExplodeBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();
	auto type = arguments[0]->GetReturnType();
	// an untyped NULL is rejected like in Spark (explode(CAST(NULL AS ARRAY<INT>)) is fine)
	if (type.id() != LogicalTypeId::LIST && type.id() != LogicalTypeId::MAP) {
		throw BinderException("explode: input must be an array or a map, not %s", SparkTypeName(type));
	}
	string column;
	if (arguments.size() > 1) {
		// `explode(x) AS name`: the output column is named by the alias
		if (!arguments[1]->IsFoldable()) {
			throw BinderException("explode: the column name must be a constant");
		}
		column = ExpressionExecutor::EvaluateScalar(input.GetClientContext(), *arguments[1]).ToString();
	}
	input.GetBoundFunction().SetReturnType(ExplodeRowType(type, POS, column));
	return make_uniq<ExplodeBindData>(POS, OUTER);
}

template <bool POS, bool OUTER>
ScalarFunction ExplodeRowsFunction(const string &name, bool named = false) {
	vector<LogicalType> args {LogicalType::ANY};
	if (named) {
		args.push_back(LogicalType::VARCHAR);
	}
	ScalarFunction fun(Identifier(name), args, LogicalType::ANY, ExplodeRowsKernel, ExplodeBind<POS, OUTER>);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

//! inline(array<struct>) rows: the array itself; inline_outer: a single NULL struct for NULL/empty input
void CheckInlineInput(const LogicalType &type) {
	if (type.id() != LogicalTypeId::LIST || ListType::GetChildType(type).id() != LogicalTypeId::STRUCT) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] inline requires an array of structs, not %s",
		                      SparkTypeName(type));
	}
}

ExprP BindInlineRows(FunctionBindExpressionInput &input) {
	CheckArgs(input, "inline", 1, 1);
	auto e = Arg(input, 0);
	CheckInlineInput(e->GetReturnType());
	return e;
}

//! STACK's stride is determined by the row count. Check the uncoerced field types in that layout,
//! before list_value widens the structs (which is still intentional in the lenient dialect).
//! stack_rows(n, v1, ..., vk): the rows of stack(n, v1, ..., vk) for a foldable row count that is not a literal (the
//! grammar lays out a literal count itself): n is evaluated now, as Spark's Stack does when it is analyzed, and the
//! values become n structs of ceil(k / n) fields col0, col1, ... (NULL-padded), as __stack_list expects
ExprP BindStackRows(FunctionBindExpressionInput &input) {
	CheckArgs(input, "stack", 2, NumericLimits<idx_t>::Maximum());
	Builder b(input.context);
	auto &count = *input.children[0];
	auto type = ArgType(input, 0);
	if (type.id() != LogicalTypeId::INTEGER) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"stack\" due to data type "
		                      "mismatch: Parameter 1 requires the \"INT\" type, however \"%s\" has the type \"%s\".",
		                      count.ToString(), StringUtil::Upper(SparkTypeName(type)));
	}
	auto value = ExpressionExecutor::EvaluateScalar(input.context, count);
	if (value.IsNull() || value.GetValue<int32_t>() <= 0) {
		throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"stack\" due to data type "
		                      "mismatch: The `n` must be between (0, 2147483647] (current value = %s).",
		                      value.ToString());
	}
	auto rows = idx_t(value.GetValue<int32_t>());
	idx_t values = input.children.size() - 1;
	idx_t columns = (values + rows - 1) / rows;
	auto populated = (values + columns - 1) / columns;
	vector<ExprP> structs;
	for (idx_t r = 0; r < populated; r++) {
		vector<ExprP> fields;
		for (idx_t c = 0; c < columns; c++) {
			idx_t index = 1 + r * columns + c;
			auto field = index < input.children.size() ? Arg(input, index) : b.NullOf(LogicalType::SQLNULL);
			field->SetAlias(Identifier("col" + to_string(c)));
			fields.push_back(std::move(field));
		}
		structs.push_back(b.Call("struct_pack", std::move(fields)));
	}
	auto list = b.Spark("__stack_list", std::move(structs));
	if (populated < rows) {
		list = b.Call("list_resize", std::move(list), b.Constant(Value::BIGINT(int64_t(rows))));
	}
	return list;
}

ExprP BindStackList(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	const bool strict = InStrictDialect(input.context);
	vector<ExprP> rows;
	vector<LogicalType> types;
	for (idx_t r = 0; r < input.children.size(); r++) {
		auto type = ArgType(input, r);
		if (type.id() != LogicalTypeId::STRUCT) {
			throw BinderException("Expected a struct row in __stack_list");
		}
		auto &fields = StructType::GetChildTypes(type);
		if (!r) {
			types.resize(fields.size(), LogicalType::SQLNULL);
		}
		if (types.size() != fields.size()) {
			throw BinderException("Inconsistent row width in __stack_list");
		}
		if (strict) {
			for (idx_t c = 0; c < types.size(); c++) {
				auto &field = fields[c].second;
				if (types[c] == LogicalType::SQLNULL) {
					types[c] = field;
				} else if (field != LogicalType::SQLNULL && field != types[c]) {
					throw BinderException("[DATATYPE_MISMATCH.STACK_COLUMN_DIFF_TYPES] Incompatible types %s and %s "
					                      "in column %llu of stack", types[c].ToString(), field.ToString(),
					                      (unsigned long long)c);
				}
			}
		}
		rows.push_back(Arg(input, r));
	}
	return b.Call("list_value", std::move(rows));
}

ExprP InlineOuterRows(Builder &b, ExprP arr);

ExprP BindInlineOuterRows(FunctionBindExpressionInput &input) {
	CheckArgs(input, "inline_outer", 1, 1);
	Builder b(input.context);
	return InlineOuterRows(b, Arg(input, 0));
}

ExprP InlineOuterRows(Builder &b, ExprP arr) {
	auto type = arr->GetReturnType();
	CheckInlineInput(type);
	auto empty = b.Or(b.IsNull(arr->Copy()),
	                  b.Compare(ExpressionType::COMPARE_EQUAL, b.Call("len", arr->Copy()), b.Constant(Value::BIGINT(0))));
	auto null_row = b.Constant(Value::LIST(ListType::GetChildType(type), {Value(ListType::GetChildType(type))}));
	return b.Case(std::move(empty), std::move(null_row), std::move(arr));
}

//! `inline(x) AS (a, b)` / `inline(x) AS a`: the struct fields renamed by the aliases (one per field)
template <bool OUTER>
ExprP BindInlineAsRows(FunctionBindExpressionInput &input) {
	CheckArgs(input, OUTER ? "inline_outer" : "inline", 2, 2);
	Builder b(input.context);
	auto aliases_expr = Arg(input, 1);
	auto rows = Arg(input, 0);
	CheckInlineInput(rows->GetReturnType());
	if (OUTER) {
		rows = InlineOuterRows(b, std::move(rows));
	}
	auto type = rows->GetReturnType();
	auto &fields = StructType::GetChildTypes(ListType::GetChildType(type));
	auto aliases = ExpressionExecutor::EvaluateScalar(b.context, *aliases_expr).ToString();
	auto names = StringUtil::Split(aliases, ',');
	if (names.size() != fields.size()) {
		throw BinderException("[UDTF_ALIAS_NUMBER_MISMATCH] The number of aliases supplied in the AS clause does not "
		                      "match the number of columns output by the UDTF: expected %llu aliases, got %llu",
		                      (unsigned long long)fields.size(), (unsigned long long)names.size());
	}
	child_list_t<LogicalType> renamed;
	vector<ExprP> parts;
	auto element_type = ListType::GetChildType(type);
	for (idx_t i = 0; i < fields.size(); i++) {
		renamed.emplace_back(Identifier(names[i]), fields[i].second);
		parts.push_back(b.Call("struct_extract_at", make_uniq<BoundReferenceExpression>(element_type, 0),
		                       b.Constant(Value::BIGINT(int64_t(i + 1)))));
	}
	// DuckDB casts structs by field name: the fields are renamed by position, element by element
	auto renamed_type = LogicalType::STRUCT(std::move(renamed));
	auto packed = b.Cast(b.Call("row", std::move(parts)), renamed_type);
	shared_ptr<Expression> element =
	    b.Case(b.IsNull(make_uniq<BoundReferenceExpression>(element_type, 0)), b.NullOf(renamed_type), std::move(packed));
	ScalarFunction function(Identifier("spark_inline_rename@@" + ExpressionFingerprint(*element)), {type},
	                        LogicalType::LIST(renamed_type),
	                        [element, renamed_type](DataChunk &args, ExpressionState &state, Vector &result) {
		                        NestedListConvertKernel(args, state, result, *element, renamed_type);
	                        });
	return b.Kernel(function, std::move(rows));
}

//===----------------------------------------------------------------------===//
// Conversions used by the macro library (Spark's implicit casts of function arguments)
//===----------------------------------------------------------------------===//
template <LogicalTypeId TARGET>
ExprP BindAsType(FunctionBindExpressionInput &input) {
	CheckArgs(input, "conversion", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	if (InStrictDialect(input.context) && IsKnownNtz(*e) && TARGET != LogicalTypeId::VARCHAR &&
	    TARGET != LogicalTypeId::DATE && TARGET != LogicalTypeId::TIMESTAMP) {
		// Spark has no cast, implicit or explicit, from TIMESTAMP_NTZ to a number or a boolean
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the function call due to data "
		                      "type mismatch: the parameter requires the \"%s\" type, however the argument has the "
		                      "type \"TIMESTAMP_NTZ\".",
		                      StringUtil::Upper(SparkTypeName(LogicalType(TARGET))));
	}
	// ANSI: a string that is not a date is CAST_INVALID_INPUT (to_date, year, date_add, ...)
	if (TARGET == LogicalTypeId::DATE && AnsiEnabled(input.context) && IsString(Normalize(e->GetReturnType()))) {
		return AnsiCastValue(b, std::move(e), LogicalType(TARGET));
	}
	return SparkArgumentCast(b, std::move(e), LogicalType(TARGET));
}

//! A DOUBLE parameter of a math or statistics function: numbers and strings are cast (Spark's implicit cast, NULL when
//! a string is malformed), any other type is Spark's analysis error
ExprP BindAsDoubleParam(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_double_param", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (!(IsNull(type) || IsString(type) || IsNumeric(type))) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the function call due to data "
		                      "type mismatch: the parameter requires the \"DOUBLE\" type, however the argument has the "
		                      "type \"%s\".",
		                      StringUtil::Upper(SparkTypeName(type)));
	}
	return SparkArgumentCast(b, std::move(e), LogicalType::DOUBLE);
}

//! The argument of sum / avg / try_sum / try_avg: numbers and intervals unchanged, a string or an untyped NULL as
//! DOUBLE (NULL when it is not a number), anything else Spark's analysis error
ExprP BindAsSumOperand(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_sum_operand", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (IsString(type) && AnsiEnabled(input.context)) {
		// AnsiTypeCoercion's implicit cast: a string that is not a number is CAST_INVALID_INPUT, also in try_sum /
		// try_avg (the try_ covers the aggregate's overflow, not its argument's cast)
		return SparkImplicitCast(b, std::move(e), LogicalType::DOUBLE);
	}
	if (IsNull(type) || IsString(type)) {
		return SparkCast(b, std::move(e), LogicalType::DOUBLE);
	}
	// a TIMESTAMP sums / averages as seconds since the epoch (DOUBLE), like Spark's sum / avg; TIMESTAMP_NTZ does not
	bool timestamp = type.id() == LogicalTypeId::TIMESTAMP && !IsNtzType(e->GetReturnType());
	if (!(IsNumeric(type) || type.id() == LogicalTypeId::INTERVAL || timestamp)) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the aggregate due to data type "
		                      "mismatch: Parameter 1 requires the \"NUMERIC\" or \"ANSI INTERVAL\" type, however "
		                      "the argument has the type \"%s\".",
		                      StringUtil::Upper(SparkTypeName(type)));
	}
	return e;
}

string NonUtcSessionZone(ClientContext &context);

//! to_date / to_timestamp* (value, format): Spark parses only a string with the format; a DATE or TIMESTAMP value is
//! cast and the format ignored (ParseToDate / ParseToTimestamp). The third argument carries the result type, the
//! optional fourth the flags of parse_datetime (default 1: CANNOT_PARSE_TIMESTAMP under ANSI; spark_datetime.cpp).
template <bool FORMATTED_LTZ = false>
ExprP BindParseWithFormat(FunctionBindExpressionInput &input) {
	CheckArgs(input, "parse_with_format", 3, 4);
	Builder b(input.context);
	auto target = input.children[2]->GetReturnType();
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	auto pattern = Arg(input, 1);
	if (FORMATTED_LTZ && InStrictDialect(input.context)) {
		// ParseToTimestamp's STRING format is checked before Spark resolves its GetTimestamp
		// replacement. CalendarInterval is non-atomic but ANSI string coercion accepts it.
		auto format_type = pattern->GetReturnType();
		if (format_type.IsNested() || (IsCalendarInterval(format_type) && !AnsiEnabled(input.context))) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter 2 of the formatted timestamp "
			                      "expression requires STRING, but has type %s", SparkTypeName(format_type));
		}
		pattern = SparkCast(b, std::move(pattern), LogicalType::VARCHAR);
		if (IsNumeric(type)) {
			throw BinderException("[INTERNAL_ERROR] Cannot resolve the formatted timestamp expression: "
			                      "gettimestamp has a numeric input of type %s", SparkTypeName(type));
		}
	}
	auto session_zone = NonUtcSessionZone(input.context);
	if (!session_zone.empty() && target.id() == LogicalTypeId::TIMESTAMP &&
	    (type.id() == LogicalTypeId::DATE || type.id() == LogicalTypeId::TIMESTAMP)) {
		// ToTimestamp.eval of a DATE or TIMESTAMP (the format is not used) relabels microseconds: a TIMESTAMP_NTZ's are
		// read as an instant, a TIMESTAMP's instant (a DATE's midnight in the session zone) becomes a TIMESTAMP_NTZ's
		// wall clock as UTC. The same in a UTC session.
		bool ntz_target = false;
		if (input.children.size() > 3 && input.children[3]->IsFoldable()) {
			auto flag_value = ExpressionExecutor::EvaluateScalar(input.context, *input.children[3]);
			ntz_target = !flag_value.IsNull() && (flag_value.GetValue<int32_t>() & 2) != 0;
		}
		if (!ntz_target && IsKnownNtz(*value)) {
			auto raw = b.Cast(StripNtz(b, std::move(value)), LogicalType::TIMESTAMP);
			auto instant = b.Call("timezone", b.Constant(Value("UTC")), std::move(raw));
			return b.Cast(b.Call("timezone", b.Constant(Value(session_zone)), std::move(instant)), LogicalType::TIMESTAMP);
		}
		if (ntz_target && !IsKnownNtz(*value)) {
			auto wall = type.id() == LogicalTypeId::DATE ? b.Cast(std::move(value), LogicalType::TIMESTAMP) : std::move(value);
			auto instant = b.Spark("session_wall_instant", std::move(wall));
			return b.Cast(b.Call("timezone", b.Constant(Value("UTC")), std::move(instant)), LogicalType::TIMESTAMP);
		}
	}
	if (type.id() == LogicalTypeId::DATE || type.id() == LogicalTypeId::TIMESTAMP) {
		return SparkCast(b, std::move(value), target);
	}
	if (type.id() == LogicalTypeId::TIMESTAMP_TZ) {
		return b.Cast(std::move(value), target);
	}
	auto flags = input.children.size() > 3 ? b.Cast(Arg(input, 3), LogicalType::INTEGER)
	                                       : b.Constant(Value::INTEGER(1));
	// a constant pattern without zone letters (almost always) needs no zone conversion
	bool zoned = true;
	if (pattern->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
		auto &constant = pattern->Cast<BoundConstantExpression>().GetValue();
		zoned = !constant.IsNull() && constant.ToString().find_first_of("zZXxVO") != string::npos;
	}
	// the conversion uses each argument several times: not a subquery (it cannot be copied)
	zoned = zoned && !pattern->HasSubquery() && !value->HasSubquery();
	bool ntz_flag = false;
	int32_t flags_value = 4;
	if (flags->IsFoldable()) {
		auto flag_value = ExpressionExecutor::EvaluateScalar(input.context, *flags);
		flags_value = flag_value.IsNull() ? 0 : flag_value.GetValue<int32_t>();
		zoned = zoned && !flag_value.IsNull() && (flag_value.GetValue<int32_t>() & 2) == 0;
		ntz_flag = !flag_value.IsNull() && (flag_value.GetValue<int32_t>() & 2) != 0;
	}
	auto text = b.Spark("as_string", std::move(value));
	ExprP legacy_text;
	if (!zoned && !text->HasSubquery()) {
		legacy_text = text->Copy();
	}
	if (!zoned) {
		vector<ExprP> parse_args;
		parse_args.push_back(std::move(text));
		parse_args.push_back(std::move(pattern));
		parse_args.push_back(std::move(flags));
		auto plain = b.Spark("parse_datetime", std::move(parse_args));
		if (ntz_flag) {
			return target.id() == LogicalTypeId::DATE ? b.Cast(std::move(plain), LogicalType::DATE) : std::move(plain);
		}
		if (target.id() == LogicalTypeId::DATE && !((flags_value & 4) == 0 && StringUtil::CIEquals(SparkConfGet(input.context, "spark.sql.legacy.timeParserPolicy"), "LEGACY") &&
		                                           !NonUtcSessionZone(input.context).empty())) {
			return b.Cast(std::move(plain), LogicalType::DATE);
		}
		if ((flags_value & 4) == 0 && StringUtil::CIEquals(SparkConfGet(input.context, "spark.sql.legacy.timeParserPolicy"), "LEGACY") &&
		    !NonUtcSessionZone(input.context).empty()) {
			// the legacy parser (a non-lenient SimpleDateFormat) rejects a wall clock time that does not exist and takes
			// the later offset of one that occurs twice (the instant is remembered; unix_timestamp(to_timestamp(..)))
			auto existing = ExistingWall(b, std::move(plain), std::move(legacy_text),
			                             (flags_value & 1) && AnsiEnabled(input.context));
			if (target.id() == LogicalTypeId::DATE) {
				return b.Cast(std::move(existing), LogicalType::DATE);
			}
			if (target.id() != LogicalTypeId::TIMESTAMP) {
				return existing;
			}
			return b.Spark("instant_wall", b.Call("timezone", b.Constant(Value(NonUtcSessionZone(input.context))),
			                                      std::move(existing)));
		}
		return NormalizeWall(b, std::move(plain));
	}
	ExprP parsed;
	{
		// the zone letters of the pattern read a zone from the text: the wall clock parsed in that zone is converted to
		// the session zone (parse_datetime with flag 8 returns it unconverted; TIMESTAMP_NTZ ignores the zone)
		auto session = NonUtcSessionZone(input.context);
		vector<ExprP> wall_args;
		wall_args.push_back(text->Copy());
		wall_args.push_back(pattern->Copy());
		wall_args.push_back(b.Op("|", std::move(flags), b.Constant(Value::INTEGER(8))));
		auto wall = b.Spark("parse_datetime", std::move(wall_args));
		auto zone = b.Spark("parse_zone", text->Copy(), pattern->Copy());
		auto chosen = WallToInstantJava(b, zone->Copy(), wall->Copy());
		auto converted = b.Cast(b.Call("timezone", b.Constant(Value(session.empty() ? string("UTC") : session)),
		                               std::move(chosen)),
		                        LogicalType::TIMESTAMP, true);
		parsed = b.Case(b.IsNull(std::move(zone)), std::move(wall), std::move(converted));
	}
	return target.id() == LogicalTypeId::DATE ? b.Cast(std::move(parsed), LogicalType::DATE) : std::move(parsed);
}

//! pivot_key(x): the text PIVOT compares a value by (see RewritePivotValues): numbers as canonical decimals (1, 1.0
//! and 1.00 are the same key, like Spark's comparison after casting the value to the column's type), other values as
//! DuckDB renders them
void CanonicalNumberKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, string_t>(args.data[0], result, args.size(), [&](string_t input) {
		auto text = input.GetString();
		if (text.find('.') != string::npos && text.find_first_of("eE") == string::npos) {
			auto last = text.find_last_not_of('0');
			text = text.substr(0, last + 1);
			if (!text.empty() && text.back() == '.') {
				text.pop_back();
			}
			if (text == "-0") {
				text = "0";
			}
		}
		return StringVector::AddString(result, text);
	});
}

ExprP BindPivotKey(FunctionBindExpressionInput &input) {
	CheckArgs(input, "pivot_key", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::STRUCT) {
		// a struct column and a tuple value ((1, 'a')) by Spark's text of a struct ({1, a}): the same key for the
		// same fields whatever their names, and Spark's name of the pivot column
		return ToSparkString(b, std::move(e));
	}
	auto text = b.Cast(std::move(e), LogicalType::VARCHAR);
	if (IsDecimal(type) || IsFloating(type)) {
		return b.Kernel(ScalarFunction(Identifier("spark_canonical_number"), {LogicalType::VARCHAR},
		                               LogicalType::VARCHAR, CanonicalNumberKernel),
		                std::move(text));
	}
	return text;
}

//! the value argument of round / bround: an untyped NULL or a string is a DOUBLE (Spark's implicit cast), numbers are
//! unchanged
ExprP BindAsRoundOperand(FunctionBindExpressionInput &input) {
	CheckArgs(input, "round", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (IsNull(type) || IsString(type)) {
		return SparkArgumentCast(b, std::move(e), LogicalType::DOUBLE);
	}
	return e;
}

//! round / bround of a DOUBLE or FLOAT: SparkRound (spark_round.hpp), JavaRound with an exact double fast path
template <class T, bool HALF_EVEN>
void JavaRoundKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<T, int32_t, T>(args.data[0], args.data[1], result, args.size(),
	                                       [](T value, int32_t scale) { return SparkRound<T, HALF_EVEN>(value, scale); });
}

//! Spark's round / bround of an integral value (RoundBase): BigDecimal(x).setScale(d, HALF_UP | HALF_EVEN), then
//! .toInt etc. A result outside the type wraps to its low-order bits (round(127Y, -1) = -126); under ANSI it is
//! ARITHMETIC_OVERFLOW (toIntExact).
template <class T, bool HALF_EVEN, bool ANSI>
void IntegralRoundKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<T, int32_t, T>(args.data[0], args.data[1], result, args.size(), [](T value, int32_t scale) {
		if (scale >= 0) {
			return value;
		}
		// |value| < 2^63 < 0.5 * 10^20: from 10^20 on every value rounds to 0
		if (scale <= -20) {
			return T(0);
		}
		hugeint_t divisor = Hugeint::POWERS_OF_TEN[-scale];
		bool negative = value < 0;
		hugeint_t magnitude = negative ? -hugeint_t(value) : hugeint_t(value);
		hugeint_t quotient = magnitude / divisor;
		hugeint_t twice_remainder = (magnitude % divisor) * hugeint_t(2);
		if (twice_remainder > divisor ||
		    (twice_remainder == divisor && (!HALF_EVEN || (quotient % hugeint_t(2)) == hugeint_t(1)))) {
			quotient += hugeint_t(1);
		}
		hugeint_t rounded = quotient * divisor;
		if (negative) {
			rounded = -rounded;
		}
		if (rounded >= hugeint_t(NumericLimits<T>::Minimum()) && rounded <= hugeint_t(NumericLimits<T>::Maximum())) {
			return T(int64_t(rounded.lower));
		}
		if (ANSI) {
			throw OutOfRangeException(
			    "[ARITHMETIC_OVERFLOW] Overflow. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error.");
		}
		return T(int64_t(rounded.lower));
	});
}

template <class T, bool HALF_EVEN>
scalar_function_t IntegralRoundFor(bool ansi) {
	return ansi ? IntegralRoundKernel<T, HALF_EVEN, true> : IntegralRoundKernel<T, HALF_EVEN, false>;
}

//! The constant scale argument of round / bround / floor / ceil, if it is one
bool ConstantScale(ClientContext &context, Expression &scale, int32_t &out) {
	Value value;
	if (!scale.IsFoldable() || scale.HasParameter() || !ExpressionExecutor::TryEvaluateScalar(context, scale, value) ||
	    value.IsNull()) {
		return false;
	}
	out = value.GetValue<int32_t>();
	return true;
}

//! Spark's RoundBase result type of a decimal rounded to `scale` digits (round, bround, floor / ceil with a scale)
LogicalType SparkRoundDecimalType(const LogicalType &type, int32_t scale) {
	int p = DecimalType::GetWidth(type), s = DecimalType::GetScale(type);
	int integral = p - s + 1;
	if (scale < 0) {
		int64_t precision = MaxValue<int64_t>(integral, int64_t(-int64_t(scale)) + 1);
		return LogicalType::DECIMAL(uint8_t(MinValue<int64_t>(precision, 38)), 0);
	}
	int new_scale = MinValue(s, scale);
	return LogicalType::DECIMAL(uint8_t(MinValue(integral + new_scale, 38)), uint8_t(new_scale));
}

//! floor / ceil of a DECIMAL(38, s) to `digits` fraction digits (negative: tens, hundreds, ...), as DECIMAL(38,
//! max(min(s, digits), 0)); NULL when the result does not fit
template <bool CEIL>
void DecimalFloorCeilKernel(DataChunk &args, Vector &result, hugeint_t divisor, hugeint_t multiplier) {
	UnaryExecutor::Execute<hugeint_t, hugeint_t>(args.data[0], result, args.size(), [&](hugeint_t v) -> optional<hugeint_t> {
		hugeint_t q = v / divisor;
		hugeint_t r = v - q * divisor;
		if (CEIL && r > hugeint_t(0)) {
			q += hugeint_t(1);
		} else if (!CEIL && r < hugeint_t(0)) {
			q -= hugeint_t(1);
		}
		hugeint_t out;
		if (!TryMultiplyOperator::Operation(q, multiplier, out) || out >= Hugeint::POWERS_OF_TEN[38] ||
		    out <= -Hugeint::POWERS_OF_TEN[38]) {
			return optional<hugeint_t>();
		}
		return out;
	});
}

//! round(x, d) / bround(x, d) after as_round_operand: DOUBLE and FLOAT round like Java (JavaRound); TINYINT to BIGINT
//! round like BigDecimal (IntegralRoundKernel); decimals use DuckDB's round / round_even
template <bool HALF_EVEN>
ExprP BindRoundValue(FunctionBindExpressionInput &input) {
	CheckArgs(input, HALF_EVEN ? "bround" : "round", 2, 2);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto scale = Arg(input, 1);
	auto type = Normalize(value->GetReturnType());
	if (type.id() == LogicalTypeId::DOUBLE || type.id() == LogicalTypeId::FLOAT) {
		scalar_function_t fn;
		if (type.id() == LogicalTypeId::DOUBLE) {
			fn = JavaRoundKernel<double, HALF_EVEN>;
		} else {
			fn = JavaRoundKernel<float, HALF_EVEN>;
		}
		return b.Kernel(ScalarFunction(Identifier(HALF_EVEN ? "spark_bround" : "spark_round"),
		                               {type, LogicalType::INTEGER}, type, fn),
		                b.Cast(std::move(value), type), b.Cast(std::move(scale), LogicalType::INTEGER));
	}
	scalar_function_t integral;
	bool ansi = AnsiEnabled(input.context);
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		integral = IntegralRoundFor<int8_t, HALF_EVEN>(ansi);
		break;
	case LogicalTypeId::SMALLINT:
		integral = IntegralRoundFor<int16_t, HALF_EVEN>(ansi);
		break;
	case LogicalTypeId::INTEGER:
		integral = IntegralRoundFor<int32_t, HALF_EVEN>(ansi);
		break;
	case LogicalTypeId::BIGINT:
		integral = IntegralRoundFor<int64_t, HALF_EVEN>(ansi);
		break;
	default: {
		int32_t digits;
		Value scale_value;
		if (IsDecimal(type) && scale->IsFoldable() &&
		    ExpressionExecutor::TryEvaluateScalar(input.context, *scale, scale_value) && scale_value.IsNull()) {
			// a NULL scale: NULL, of the type RoundBase gives a scale of 0 (null.asInstanceOf[Int])
			return b.NullOf(SparkRoundDecimalType(type, 0));
		}
		if (IsDecimal(type) && ConstantScale(input.context, *scale, digits)) {
			// Spark's result type: one more integral digit, the scale cut to the rounding scale
			auto target = SparkRoundDecimalType(type, digits);
			auto rounded = b.Call(HALF_EVEN ? "round_even" : "round", std::move(value), std::move(scale));
			return SparkDecimalResult(b, std::move(rounded), target);
		}
		return b.Call(HALF_EVEN ? "round_even" : "round", std::move(value), std::move(scale));
	}
	}
	ScalarFunction function(Identifier(HALF_EVEN ? "spark_bround" : "spark_round"), {type, LogicalType::INTEGER}, type,
	                        integral);
	if (ansi) {
		function.SetFallible();
	}
	return b.Kernel(function, b.Cast(std::move(value), type), b.Cast(std::move(scale), LogicalType::INTEGER));
}

//! Spark's atan2 adds 0.0 to both arguments (Atan2): -0.0 is 0.0, so atan2(0, -0.0) = 0.0 and atan2(-0.0, -1) = pi
void Atan2Kernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<double, double, double>(args.data[0], args.data[1], result, args.size(),
	                                                [](double y, double x) { return std::atan2(y + 0.0, x + 0.0); });
}

ExprP BindAtan2(FunctionBindExpressionInput &input) {
	CheckArgs(input, "atan2", 2, 2);
	Builder b(input.context);
	return b.Kernel(ScalarFunction(Identifier("spark_atan2"), {LogicalType::DOUBLE, LogicalType::DOUBLE},
	                               LogicalType::DOUBLE, Atan2Kernel),
	                b.Cast(Arg(input, 0), LogicalType::DOUBLE), b.Cast(Arg(input, 1), LogicalType::DOUBLE));
}

//! Java's Math.cbrt (StrictMath.cbrt, a port of fdlibm's s_cbrt.c): bit for bit, where DuckDB's cbrt is off by an ulp
//! for exact cubes (cbrt(27.0) = 3.0000000000000004)
double FdlibmCbrt(double x) {
	static const uint32_t B1 = 715094163; // (682 - 0.03306235651) * 2^20
	static const uint32_t B2 = 696219795; // (664 - 0.03306235651) * 2^20
	static const double C = 5.42857142857142815906e-01;  // 19/35
	static const double D = -7.05306122448979611050e-01; // -864/1225
	static const double E = 1.41428571428571436819e+00;  // 99/70
	static const double F = 1.60714285714285720630e+00;  // 45/28
	static const double G = 3.57142857142857150787e-01;  // 5/14
	auto hi = [](double d) {
		uint64_t bits;
		memcpy(&bits, &d, sizeof(bits));
		return uint32_t(bits >> 32);
	};
	auto lo = [](double d) {
		uint64_t bits;
		memcpy(&bits, &d, sizeof(bits));
		return uint32_t(bits);
	};
	auto with_hi = [](double d, uint32_t h) {
		uint64_t bits;
		memcpy(&bits, &d, sizeof(bits));
		bits = (uint64_t(h) << 32) | (bits & 0xffffffffULL);
		memcpy(&d, &bits, sizeof(bits));
		return d;
	};
	auto with_lo = [](double d, uint32_t l) {
		uint64_t bits;
		memcpy(&bits, &d, sizeof(bits));
		bits = (bits & 0xffffffff00000000ULL) | uint64_t(l);
		memcpy(&d, &bits, sizeof(bits));
		return d;
	};
	uint32_t hx = hi(x);
	uint32_t sign = hx & 0x80000000u;
	hx ^= sign;
	if (hx >= 0x7ff00000u) {
		return x + x; // NaN, infinities
	}
	if ((hx | lo(x)) == 0) {
		return x; // +-0
	}
	x = with_hi(x, hx); // |x|
	double t = 0.0;
	if (hx < 0x00100000u) { // subnormal
		t = with_hi(t, 0x43500000u); // 2^54
		t *= x;
		t = with_hi(t, hi(t) / 3 + B2);
	} else {
		t = with_hi(t, hx / 3 + B1);
	}
	// new cbrt to 23 bits
	double r = t * t / x;
	double s = C + r * t;
	t *= G + F / (s + E + D / s);
	// chopped to 20 bits and made larger than cbrt(x)
	t = with_lo(t, 0);
	t = with_hi(t, hi(t) + 1);
	// one Newton step to 53 bits
	s = t * t;
	r = x / s;
	double w = t + t;
	r = (r - t) / (w + r);
	t = t + t * r;
	return with_hi(t, hi(t) | sign);
}

void CbrtKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<double, double>(args.data[0], result, args.size(), FdlibmCbrt);
}

ExprP BindCbrt(FunctionBindExpressionInput &input) {
	CheckArgs(input, "cbrt", 1, 1);
	Builder b(input.context);
	return b.Kernel(ScalarFunction(Identifier("spark_cbrt"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, CbrtKernel),
	                b.Cast(Arg(input, 0), LogicalType::DOUBLE));
}

//! a timestamp; dates and strings convert like Spark's implicit casts
template <bool TRY>
ExprP BindAsTimestamp(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_timestamp", 1, 2);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::TIMESTAMP_TZ) {
		return b.Cast(std::move(e), LogicalType::TIMESTAMP);
	}
	if (IsNtzType(e->GetReturnType()) && input.children.size() == 1) {
		// inside an invoke() lambda (a subquery argument) the alias type itself marks the value for the caller
		return e->GetExpressionClass() == ExpressionClass::BOUND_REF ? std::move(e) : MarkNtz(b, std::move(e));
	}
	if (input.children.size() > 1 && (IsNumeric(type) || type.id() == LogicalTypeId::BOOLEAN ||
	                                  type.id() == LogicalTypeId::BLOB || type.id() == LogicalTypeId::INTERVAL)) {
		// to_timestamp_ntz takes a string, a date or a timestamp: Spark casts a number, a boolean, a binary or an
		// interval to a string first
		// (ImplicitCastInputTypes), which is then read as a timestamp text ('1' is malformed: NULL, or
		// CAST_INVALID_INPUT under ANSI)
		e = ToSparkString(b, std::move(e));
		type = LogicalType::VARCHAR;
	}
	// ANSI: a string that is not a timestamp is CAST_INVALID_INPUT, except for try_to_timestamp
	auto result = !TRY && AnsiEnabled(input.context) && IsString(type)
	                  ? AnsiCastValue(b, std::move(e), LogicalType::TIMESTAMP, input.children.size() > 1)
	                  : SparkCast(b, std::move(e), LogicalType::TIMESTAMP, input.children.size() > 1);
	return input.children.size() > 1 ? MarkNtz(b, std::move(result), true) : std::move(result);
}

//! The one-argument to_date / to_timestamp / to_timestamp_ltz (ParseToDate, ParseToTimestamp): under ANSI a value that
//! is not a string, a date or a timestamp (a boolean, a binary, an interval and, for to_date, a number) is cast to a
//! STRING first (ImplicitCastInputTypes with AnsiTypeCoercion), which is then read with the ANSI cast:
//! to_date(true) is CAST_INVALID_INPUT at run time. Without ANSI the conversion is the plain conversion's.
ExprP BindAsTimestampGap(FunctionBindExpressionInput &input);

template <int KIND> // 0: to_date, 1: to_timestamp, 2: to_timestamp_ltz
ExprP BindAsParsedText(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_parsed_text", 1, 1);
	if (AnsiEnabled(input.context)) {
		auto type = Normalize(input.children[0]->GetReturnType());
		bool interval = type.id() == LogicalTypeId::INTERVAL;
		if (type.id() == LogicalTypeId::BOOLEAN || type.id() == LogicalTypeId::BLOB || interval ||
		    (KIND == 0 && (IsNumeric(type) || type.id() == LogicalTypeId::INTEGER_LITERAL))) {
			Builder b(input.context);
			input.children[0] = ToSparkString(b, Arg(input, 0));
		}
	}
	if (KIND == 0) {
		return BindAsType<LogicalTypeId::DATE>(input);
	}
	if (KIND == 1) {
		return BindAsTimestampGap(input);
	}
	return BindAsTimestamp<false>(input);
}

//! as_timestamp for date_format: Spark casts a TIMESTAMP_NTZ to TIMESTAMP first, which moves a DST gap time forward
ExprP BindAsTimestampGap(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_timestamp_gap", 1, 1);
	if (!IsNtzType(input.children[0]->GetReturnType())) {
		return BindAsTimestamp<false>(input);
	}
	Builder b(input.context);
	return NormalizeWall(b, RawNtzWall(Arg(input, 0)));
}

//! wall_to_instant_text(wall, zone, text): the instant of a wall clock parsed from `text` (unix_timestamp of a string).
//! Under spark.sql.legacy.timeParserPolicy=LEGACY Spark's SimpleDateFormat rejects a gap time (NULL, an error under
//! ANSI) and takes the later offset of an overlap (ICU's); otherwise java.time's earlier offset
ExprP BindWallToInstantText(FunctionBindExpressionInput &input) {
	CheckArgs(input, "wall_to_instant_text", 3, 3);
	Builder b(input.context);
	auto wall = b.Cast(Arg(input, 0), LogicalType::TIMESTAMP);
	auto zone = Arg(input, 1);
	auto text = Arg(input, 2);
	if (StringUtil::CIEquals(SparkConfGet(input.context, "spark.sql.legacy.timeParserPolicy"), "LEGACY") &&
	    !NonUtcSessionZone(input.context).empty()) {
		auto existing = ExistingWall(b, std::move(wall), text->HasSubquery() ? nullptr : std::move(text),
		                             AnsiEnabled(input.context));
		return b.Call("timezone", std::move(zone), std::move(existing));
	}
	return WallToInstantJava(b, std::move(zone), std::move(wall));
}

//! wall_to_instant(wall, zone): the instant of a wall clock in a zone (java.time's rules)
ExprP BindWallToInstant(FunctionBindExpressionInput &input) {
	CheckArgs(input, "wall_to_instant", 2, 2);
	Builder b(input.context);
	auto wall = Arg(input, 0);
	return WallToInstantJava(b, Arg(input, 1), std::move(wall));
}

//! The instant a TIMESTAMP was built from (timestamp_seconds, from_unixtime): its wall clock in the session zone is
//! ambiguous in the later half of an overlap, so the instant travels with the value as the child of an identity kernel
const Expression *KnownInstant(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &function = expr.Cast<BoundFunctionExpression>();
	auto kernel = dynamic_cast<const SparkKernelData *>(function.BindInfo().get());
	if (!kernel || !StringUtil::StartsWith(kernel->key, "spark_instant_value") || function.GetChildren().size() != 1 ||
	    !BoundCastExpression::IsCast(*function.GetChildren()[0])) {
		return nullptr;
	}
	auto &instant = BoundCastExpression::Child(function.GetChildren()[0]->Cast<BoundFunctionExpression>());
	return &instant;
}

ExprP TakeInstant(ExprP wall) {
	auto &cast = wall->Cast<BoundFunctionExpression>().GetChildrenMutable()[0];
	return std::move(BoundCastExpression::ChildMutable(cast->Cast<BoundFunctionExpression>()));
}

//! Carry a TIMESTAMPTZ privately between relational operators. Public projections and ordinary
//! functions still see the session wall clock. In particular no expression is copied or re-evaluated.
struct InstantPlan {
	Builder &b;
	string zone;
	std::set<std::pair<idx_t, idx_t>> slots;
	std::map<idx_t, vector<ColumnBinding>> definitions;

	bool Marked(ColumnBinding binding) const {
		return slots.count({binding.table_index.index, binding.column_index.GetIndexUnsafe()}) != 0;
	}

	bool Expr(ExprP &expr, bool carry) {
		auto alias = expr->GetAlias();
		if (KnownInstant(*expr)) {
			if (!carry) {
				return false;
			}
			expr = TakeInstant(std::move(expr));
		} else if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		           Marked(expr->Cast<BoundColumnRefExpression>().Binding())) {
			expr->SetReturnType(LogicalType::TIMESTAMP_TZ);
		} else if (expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
			auto &args = expr->Cast<BoundOperatorExpression>().GetChildrenMutable();
			vector<bool> lifted;
			bool any = false;
			for (auto &arg : args) {
				auto lift = Expr(arg, expr->GetReturnType() == LogicalType::TIMESTAMP);
				lifted.push_back(lift);
				any |= lift;
			}
			if (!any) {
				return false;
			}
			for (idx_t i = 0; i < args.size(); i++) {
				if (!lifted[i]) {
					args[i] = WallToInstantJava(b, b.Constant(Value(zone)), std::move(args[i]));
				}
			}
			expr->SetReturnType(LogicalType::TIMESTAMP_TZ);
		} else {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
				auto &fn = expr->Cast<BoundFunctionExpression>();
				auto kernel = dynamic_cast<const SparkKernelData *>(fn.BindInfo().get());
				if (kernel && StringUtil::StartsWith(kernel->key, "spark_session_wall_to_instant@@" + zone + "(")) {
					auto &arg = fn.GetChildrenMutable()[0];
					if (Expr(arg, true)) {
						auto instant = std::move(arg);
						expr = std::move(instant);
						expr->SetAlias(alias);
					}
					return false; // this expression already returned an instant
				}
			}
			ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { Expr(child, false); });
			return false;
		}
		if (!carry) {
			expr = b.Cast(std::move(expr), LogicalType::TIMESTAMP);
		}
		expr->SetAlias(alias);
		return carry;
	}

	static bool Supported(LogicalOperator &op) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
			break;
		case LogicalOperatorType::LOGICAL_UNION:
			for (auto &child : op.children) {
				if (child->type != LogicalOperatorType::LOGICAL_PROJECTION) {
					return false;
				}
			}
			break;
		default:
			return op.children.empty();
		}
		for (auto &child : op.children) {
			if (!Supported(*child)) {
				return false;
			}
		}
		return true;
	}

	void Visit(LogicalOperator &op, bool carry) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			Visit(*op.children[0], true);
			definitions[op.Cast<LogicalMaterializedCTE>().table_index.index] = op.children[0]->GetColumnBindings();
			Visit(*op.children[1], carry);
			return;
		}
		if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto &ref = op.Cast<LogicalCTERef>();
			auto it = definitions.find(ref.cte_index.index);
			if (it != definitions.end()) {
				for (idx_t i = 0; i < ref.chunk_types.size() && i < it->second.size(); i++) {
					if (Marked(it->second[i])) {
						ref.chunk_types[i] = LogicalType::TIMESTAMP_TZ;
						slots.emplace(ref.table_index.index, i);
					}
				}
			}
			return;
		}
		for (auto &child : op.children) {
			Visit(*child, true);
		}
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto table = op.Cast<LogicalProjection>().table_index.index;
			for (idx_t i = 0; i < op.expressions.size(); i++) {
				if (Expr(op.expressions[i], carry)) {
					slots.emplace(table, i);
				}
			}
		} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			auto &agg = op.Cast<LogicalAggregate>();
			for (auto &group : agg.groups) {
				Expr(group, false);
			}
			for (idx_t i = 0; i < agg.expressions.size(); i++) {
				auto &expr = agg.expressions[i];
				auto &fn = expr->Cast<BoundAggregateExpression>();
				auto name = fn.Function().GetName();
				if (!carry || (name != "max" && name != "min") || fn.GetOrderBys() ||
				    fn.GetChildren().size() != 1 || expr->GetReturnType() != LogicalType::TIMESTAMP) {
					Expr(expr, false);
					continue;
				}
				if (fn.GetFilter()) {
					Expr(fn.GetFilterMutable(), false);
				}
				if (!Expr(fn.GetChildrenMutable()[0], true)) {
					continue;
				}
				auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
				    b.context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), name),
				    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
				auto core = entry->functions.GetFunctionByArguments(b.context, {LogicalType::TIMESTAMP_TZ});
				FunctionBinder binder(b.context);
				auto rebound = binder.BindAggregateFunction(*core, std::move(fn.GetChildrenMutable()),
				                                            std::move(fn.GetFilterMutable()), fn.GetAggregateType());
				rebound->SetAlias(expr->GetAlias());
				expr = std::move(rebound);
				slots.emplace(agg.aggregate_index.index, i);
			}
		} else if (op.type == LogicalOperatorType::LOGICAL_UNION) {
			auto &setop = op.Cast<LogicalSetOperation>();
			for (idx_t i = 0; i < setop.column_count; i++) {
				bool any = false;
				for (auto &child : op.children) {
					any |= Marked(ColumnBinding(child->Cast<LogicalProjection>().table_index, ProjectionIndex(i)));
				}
				if (!any) {
					continue;
				}
				for (auto &child : op.children) {
					auto &p = child->Cast<LogicalProjection>();
					if (!Marked(ColumnBinding(p.table_index, ProjectionIndex(i)))) {
						p.expressions[i] = WallToInstantJava(b, b.Constant(Value(zone)), std::move(p.expressions[i]));
					}
				}
				slots.emplace(setop.table_index.index, i);
			}
		}
	}
};

void PropagateInstants(Builder &b, LogicalOperator &plan) {
	// Only lift private columns under an output projection, never a stored or returned column.
	auto output = &plan;
	while (output->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		output = output->children[1].get();
	}
	if (output->type == LogicalOperatorType::LOGICAL_PROJECTION && InstantPlan::Supported(plan)) {
		auto zone = NonUtcSessionZone(b.context);
		if (!zone.empty()) {
			InstantPlan pass {b, zone, {}, {}};
			pass.Visit(plan, false);
		}
	} else {
		for (auto &child : plan.children) {
			PropagateInstants(b, *child);
		}
	}
}

//! instant_wall(instant): the session wall clock of an instant (TIMESTAMP WITH TIME ZONE), remembering the instant
ExprP BindInstantWall(FunctionBindExpressionInput &input) {
	CheckArgs(input, "instant_wall", 1, 1);
	Builder b(input.context);
	auto instant = Arg(input, 0);
	if (instant->GetReturnType().id() != LogicalTypeId::TIMESTAMP_TZ) {
		return b.Cast(std::move(instant), LogicalType::TIMESTAMP);
	}
	return b.Kernel(ScalarFunction(Identifier("spark_instant_value"), {LogicalType::TIMESTAMP}, LogicalType::TIMESTAMP,
	                               IdentityKernel),
	                b.Cast(std::move(instant), LogicalType::TIMESTAMP));
}

//! session_wall_instant(wall): the instant of a session wall clock: the remembered instant of an instant_wall value,
//! otherwise java.time's resolution (the earlier offset of an overlap) in the session zone
ExprP BindSessionWallInstant(FunctionBindExpressionInput &input) {
	CheckArgs(input, "session_wall_instant", 1, 1);
	Builder b(input.context);
	auto wall = Arg(input, 0);
	if (KnownInstant(*wall)) {
		return TakeInstant(std::move(wall));
	}
	Value zone;
	string name = "UTC";
	if (b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
		name = zone.ToString();
	}
	return WallToInstantJava(b, b.Constant(Value(name)), std::move(wall), true);
}

//! timestamp_literal('text'): TIMESTAMP '...' (spark_grammar.cpp, TypeLiteralPost). Spark converts the text when the
//! query is analyzed: a wall clock in a DST gap of the session zone is the time after the gap (DuckDB's own fold of the
//! literal keeps it), a text that is no timestamp is INVALID_TYPED_LITERAL
ExprP BindTimestampLiteral(FunctionBindExpressionInput &input) {
	CheckArgs(input, "timestamp_literal", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto location = e->GetQueryLocation();
	if (!e->IsFoldable() || !IsString(Normalize(e->GetReturnType()))) {
		return SparkCast(b, std::move(e), LogicalType::TIMESTAMP);
	}
	auto text = ExpressionExecutor::EvaluateScalar(input.context, *e);
	if (text.IsNull()) {
		return b.NullOf(LogicalType::TIMESTAMP);
	}
	auto parse = SparkCast(b, std::move(e), LogicalType::TIMESTAMP);
	Value value;
	if (!ExpressionExecutor::TryEvaluateScalar(input.context, *parse, value) || value.IsNull()) {
		throw ParserException("[INVALID_TYPED_LITERAL] The value of the typed literal \"TIMESTAMP\" is invalid: '%s'.",
		                      text.ToString());
	}
	auto result = b.Constant(value.DefaultCastAs(LogicalType::TIMESTAMP));
	result->SetQueryLocation(location);
	return result;
}

//! json_tuple_arg(x): an argument of json_tuple. spark_strict: Spark's JsonTuple takes strings only (NON_STRING_TYPE)
ExprP BindJsonTupleArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, "json_tuple_arg", 1, 1);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	// (a NULL literal is NullType, which StringType does not accept either)
	if (InStrictDialect(input.context) && !IsString(type)) {
		throw BinderException("[DATATYPE_MISMATCH.NON_STRING_TYPE] Cannot resolve \"json_tuple\" due to data type "
		                      "mismatch: all arguments must be strings.");
	}
	return e;
}

//! ignore_args(value, args...): the value; the other arguments are bound (their analysis errors are raised) and dropped
ExprP BindIgnoreArgs(FunctionBindExpressionInput &input) {
	if (input.children.empty()) {
		throw BinderException("ignore_args expects a value");
	}
	return Arg(input, 0);
}

//! json_zoned(x, format): the value of to_json with every TIMESTAMP (not TIMESTAMP_NTZ) leaf written as its text in the
//! session zone (timestampFormat, its XXX the zone's offset at that time, -07:00 in America/Los_Angeles in summer);
//! to_json_impl formats the remaining TIMESTAMP leaves without a zone (UTC). Unchanged in a UTC session.
ExprP BindJsonZoned(FunctionBindExpressionInput &input) {
	CheckArgs(input, "json_zoned", 2, 2);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto format = Arg(input, 1);
	if (NonUtcSessionZone(input.context).empty()) {
		return e;
	}
	auto plain_timestamp = [](const LogicalType &t) {
		return (t.id() == LogicalTypeId::TIMESTAMP && !IsNtzType(t)) || t.id() == LogicalTypeId::TIMESTAMP_TZ;
	};
	auto type = e->GetReturnType();
	bool timestamp_key = TypeVisitor::Contains(type, [&](const LogicalType &t) {
		return t.id() == LogicalTypeId::MAP && TypeVisitor::Contains(MapType::KeyType(t), plain_timestamp);
	});
	if (!TypeVisitor::Contains(type, plain_timestamp) || timestamp_key) {
		// (a map key is written as Spark's internal value, not formatted: left as it is)
		return e;
	}
	auto target = TypeVisitor::VisitReplace(type, [&](const LogicalType &t) {
		return plain_timestamp(t) ? LogicalType::VARCHAR : t;
	});
	shared_ptr<Expression> pattern = std::move(format);
	return ConvertNested(b, std::move(e), target, [pattern, plain_timestamp](Builder &b, ExprP leaf, const LogicalType &leaf_target, const string &) -> ExprP {
		if (!plain_timestamp(leaf->GetReturnType())) {
			return b.Cast(std::move(leaf), leaf_target);
		}
		auto wall = NormalizeWall(b, b.Cast(std::move(leaf), LogicalType::TIMESTAMP));
		auto instant = b.Spark("session_wall_instant", wall->Copy());
		auto offset = b.Cast(b.Op("-", b.Call("epoch", b.Call("timezone", b.Constant(Value("UTC")), wall->Copy())),
		                          b.Call("epoch", instant->Copy())),
		                     LogicalType::INTEGER);
		vector<ExprP> args;
		args.push_back(std::move(wall));
		args.push_back(pattern->Copy());
		args.push_back(b.Spark("spark_session_timezone", vector<ExprP>()));
		args.push_back(std::move(offset));
		args.push_back(b.Call("strftime", std::move(instant), b.Constant(Value("%Z"))));
		return b.Spark("format_datetime_zone", std::move(args));
	});
}

//! format_arg(x): an argument of format_string / printf. Spark's formatter gets the internal value of a TIMESTAMP (the
//! microseconds of its instant) or a TIMESTAMP_NTZ (the microseconds of its wall clock as UTC), a long that %d and %s
//! print; everything else is passed on unchanged
ExprP BindFormatArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, "format_arg", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = e->GetReturnType();
	if (IsKnownNtz(*e)) {
		return b.Call("epoch_us", b.Cast(StripNtz(b, std::move(e)), LogicalType::TIMESTAMP));
	}
	if (type.id() == LogicalTypeId::TIMESTAMP || type.id() == LogicalTypeId::TIMESTAMP_TZ) {
		auto wall = type.id() == LogicalTypeId::TIMESTAMP ? std::move(e) : b.Cast(std::move(e), LogicalType::TIMESTAMP);
		return b.Call("epoch_us", b.Spark("session_wall_instant", std::move(wall)));
	}
	return e;
}

//! instant_zone_wall(instant, zone): the wall clock TIMESTAMP of an instant in a zone (the zone argument is a zone id)
ExprP BindInstantZoneWall(FunctionBindExpressionInput &input) {
	CheckArgs(input, "instant_zone_wall", 2, 2);
	Builder b(input.context);
	return InstantToZoneWall(b, Arg(input, 0), Arg(input, 1));
}

//! session_utc_or(when_utc, otherwise): `when_utc` in a UTC session, else `otherwise` (decided at bind time, so the
//! zone-dependent expression costs nothing per row under UTC); session_exact_utc_or only for the zone named UTC
template <bool EXACT>
ExprP BindSessionUtcOr(FunctionBindExpressionInput &input) {
	CheckArgs(input, EXACT ? "session_exact_utc_or" : "session_utc_or", 2, 2);
	Builder b(input.context);
	Value zone;
	bool utc = !b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) || zone.IsNull();
	if (!utc) {
		auto name = zone.ToString();
		utc = name == "UTC" || (!EXACT && (name == "Etc/UTC" || name == "GMT"));
	}
	return Arg(input, utc ? 0 : 1);
}

//! unix_timestamp's instant of a timestamp: a TIMESTAMP_NTZ is read as UTC (Spark divides its microseconds), a
//! TIMESTAMP as the wall clock of the session zone
ExprP BindUnixWallToInstant(FunctionBindExpressionInput &input) {
	CheckArgs(input, "unix_wall_to_instant", 2, 2);
	Builder b(input.context);
	auto wall = Arg(input, 0);
	if (IsKnownNtz(*wall)) {
		return WallToInstantJava(b, b.Constant(Value("UTC")), std::move(wall));
	}
	if (KnownInstant(*wall)) {
		return TakeInstant(std::move(wall));
	}
	return WallToInstantJava(b, Arg(input, 1), std::move(wall), true);
}

//! ntz_value(x): x as a value known to be a TIMESTAMP_NTZ
ExprP BindNtzValue(FunctionBindExpressionInput &input) {
	CheckArgs(input, "ntz_value", 1, 1);
	Builder b(input.context);
	return MarkNtz(b, Arg(input, 0), true);
}

//! a value as BLOB: strings are their UTF-8 bytes
ExprP BindAsBinary(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_binary", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::BLOB) {
		return e;
	}
	return SparkCast(b, ToSparkString(b, std::move(e)), LogicalType::BLOB);
}

//! An implicit integral cast may need the original value for its ANSI diagnostic.
ExprP CastIntegralArgument(Builder &b, ExprP value, const LogicalType &target) {
	if (!AnsiEnabled(b.context)) {
		return SparkCast(b, std::move(value), target);
	}
	if (!value->IsVolatile() && !ContainsSubquery(*value)) {
		return AnsiCastValue(b, std::move(value), target);
	}
	vector<ExprP> source;
	auto ref = make_uniq<BoundReferenceExpression>(value->GetReturnType(), 0);
	source.push_back(std::move(value));
	return InvokeBoundValues(b, AnsiCastValue(b, std::move(ref), target), std::move(source));
}

ExprP BindEltIndex(FunctionBindExpressionInput &input) {
	CheckArgs(input, "elt_index", 1, 1);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	if (IsNull(type)) {
		return b.Cast(std::move(value), LogicalType::INTEGER);
	}
	if (IsNumeric(type) || IsString(type)) {
		return CastIntegralArgument(b, std::move(value), LogicalType::INTEGER);
	}
	throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] elt requires an INT index, not %s",
	                      SparkTypeName(type));
}

template <bool POSITION>
ExprP BindBitmapCoordinate(FunctionBindExpressionInput &input) {
	const char *name = POSITION ? "bitmap_bit_position" : "bitmap_bucket_number";
	CheckArgs(input, name, 1, 1);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto type = Normalize(value->GetReturnType());
	if (IsNull(type)) {
		value = b.Cast(std::move(value), LogicalType::BIGINT);
	} else if (IsNumeric(type) || IsString(type)) {
		value = CastIntegralArgument(b, std::move(value), LogicalType::BIGINT);
	} else if (InStrictDialect(input.context)) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] %s requires a BIGINT argument, not %s",
		                      name, SparkTypeName(type));
	} else {
		value = b.Cast(std::move(value), LogicalType::BIGINT);
	}
	return b.Kernel(ScalarFunction(Identifier(name), {LogicalType::BIGINT}, LogicalType::BIGINT,
	                               +[](DataChunk &args, ExpressionState &, Vector &out) {
		UnaryExecutor::Execute<int64_t, int64_t>(args.data[0], out, args.size(), [](int64_t n) {
			// Remainder before negation also works for INT64_MIN.
			if (POSITION) {
				return n > 0 ? (n - 1) % 32768 : -(n % 32768);
			}
			return n > 0 ? (n - 1) / 32768 + 1 : n / 32768;
		});
	}), std::move(value));
}

ExprP BindHex(FunctionBindExpressionInput &input) {
	CheckArgs(input, "hex", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (IsNull(type)) {
		return b.NullOf(LogicalType::VARCHAR);
	}
	if (IsNumeric(type)) {
		auto as_long = AnsiEnabled(input.context) ? AnsiCastValue(b, std::move(e), LogicalType::BIGINT)
		                                          : SparkCast(b, std::move(e), LogicalType::BIGINT);
		return b.Call("hex", std::move(as_long));
	}
	if (type.id() == LogicalTypeId::BLOB || IsString(type)) {
		return b.Call("hex", std::move(e));
	}
	if (type.id() == LogicalTypeId::BOOLEAN || type.id() == LogicalTypeId::DATE ||
	    type.id() == LogicalTypeId::TIMESTAMP ||
	    (type.id() == LogicalTypeId::INTERVAL && (!IsCalendarInterval(e->GetReturnType()) || AnsiEnabled(input.context)))) {
		return b.Call("hex", ToSparkString(b, std::move(e)));
	}
	throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] hex requires a string, binary or bigint argument, not %s",
	                      SparkTypeName(type));
}

//! size of an array or map in one pass: NULL input is -1 (spark.sql.legacy.sizeOfNull) or NULL (ANSI)
template <bool NULL_IS_MINUS_ONE>
void SizeKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &input = args.data[0];
	UnifiedVectorFormat format;
	input.ToUnifiedFormat(format);
	auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<int32_t>(result);
	for (idx_t i = 0; i < args.size(); i++) {
		auto idx = format.sel->get_index(i);
		if (format.validity.RowIsValid(idx)) {
			out[i] = int32_t(entries[idx].length);
		} else if (NULL_IS_MINUS_ONE) {
			out[i] = -1;
		} else {
			FlatVector::ValidityMutable(result).SetInvalid(i);
		}
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! size / cardinality: -1 for NULL (spark.sql.legacy.sizeOfNull = true)
ExprP BindSize(FunctionBindExpressionInput &input) {
	CheckArgs(input, "size", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	bool legacy = SparkConfBool(input.context, "spark.sql.legacy.sizeOfNull");
	bool ansi = AnsiEnabled(input.context) || !legacy;
	if (IsNull(type)) {
		return b.Constant(ansi ? Value(LogicalType::INTEGER) : Value::INTEGER(-1));
	}
	if (type.id() != LogicalTypeId::MAP && type.id() != LogicalTypeId::LIST && type.id() != LogicalTypeId::ARRAY) {
		throw BinderException("size: argument must be an array or a map, not %s", SparkTypeName(type));
	}
	if (type.id() == LogicalTypeId::ARRAY) {
		e = b.Cast(std::move(e), LogicalType::LIST(ArrayType::GetChildType(type)));
	}
	auto function = ScalarFunction(Identifier(ansi ? "spark_size_ansi" : "spark_size"), {e->GetReturnType()},
	                               LogicalType::INTEGER, ansi ? SizeKernel<false> : SizeKernel<true>);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return b.Kernel(function, std::move(e));
}

ExprP BindReverse(FunctionBindExpressionInput &input) {
	CheckArgs(input, "reverse", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::LIST) {
		auto length = b.Call("len", e->Copy());
		vector<ExprP> slice_args;
		slice_args.push_back(std::move(e));
		slice_args.push_back(std::move(length));
		slice_args.push_back(b.Constant(Value::BIGINT(1)));
		slice_args.push_back(b.Constant(Value::BIGINT(-1)));
		return b.Call("list_slice", std::move(slice_args));
	}
	return b.Call("reverse", ToSparkString(b, std::move(e)));
}

//! length / char_length: characters for strings, bytes for binary
ExprP BindLength(FunctionBindExpressionInput &input) {
	CheckArgs(input, "length", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::BLOB) {
		return b.Cast(b.Call("octet_length", std::move(e)), LogicalType::INTEGER);
	}
	return b.Cast(b.Call("length", ToSparkString(b, std::move(e))), LogicalType::INTEGER);
}

//! rlike / regexp / regexp_like (s, p, name): DuckDB's regexp_matches, except for a constant pattern that does not
//! compile: Spark compiles the pattern when it evaluates a row, so a NULL subject is NULL and any other subject raises
//! INVALID_PARAMETER_VALUE.PATTERN (DuckDB's regexp_matches raises when it binds)
//! The pattern has a lambda function (transform, filter, ...): Spark evaluates it interpreted, where a pattern that does
//! not compile is the bare java.util.regex.PatternSyntaxException. The grammar passes the 4th argument (interpreted)
//! because the binder can fold the lambda away. A pattern that is not a constant is rlike_value (checked per row).
ExprP BindRegexpLikeValue(FunctionBindExpressionInput &input) {
	CheckArgs(input, "regexp_like_value", 3, 4);
	Builder b(input.context);
	auto subject = Arg(input, 0), pattern = Arg(input, 1), name = Arg(input, 2);
	bool interpreted = false;
	if (input.children.size() > 3) {
		if (!input.children[3]->IsFoldable()) {
			throw BinderException("regexp_like_value: the interpreted flag must be a constant");
		}
		auto flag = ExpressionExecutor::EvaluateScalar(input.context, *input.children[3]);
		interpreted = !flag.IsNull() && flag.GetValue<bool>();
	}
	if (pattern->IsFoldable() && !pattern->HasParameter() && name->IsFoldable()) {
		auto value = ExpressionExecutor::EvaluateScalar(b.context, *pattern);
		if (!value.IsNull()) {
			auto text = value.DefaultCastAs(LogicalType::VARCHAR).GetValue<string>();
			bool compiles = true;
			try {
				auto probe = b.Call("regexp_matches", b.Constant(Value("")), b.Constant(Value(text)));
				ExpressionExecutor::EvaluateScalar(b.context, *probe);
			} catch (std::exception &) {
				compiles = false;
			}
			if (!compiles) {
				auto function = ExpressionExecutor::EvaluateScalar(b.context, *name).ToString();
				auto message = interpreted
				                   ? StringUtil::Format("java.util.regex.PatternSyntaxException: %s", text)
				                   : StringUtil::Format("[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) "
				                                        "`regexp` in `%s` is invalid: '%s'.",
				                                        function, text);
				auto raise = b.Cast(b.Call("error", b.Constant(Value(message))), LogicalType::BOOLEAN);
				return b.Case(b.IsNull(std::move(subject)), b.NullOf(LogicalType::BOOLEAN), std::move(raise));
			}
		}
	}
	if (!pattern->IsFoldable() && name->IsFoldable()) {
		// a pattern per row: Spark's message (the bare exception when it is evaluated interpreted)
		auto label = interpreted ? b.Constant(Value("")) : std::move(name);
		vector<ExprP> call;
		call.push_back(std::move(subject));
		call.push_back(std::move(pattern));
		call.push_back(std::move(label));
		return b.Spark("rlike_value", std::move(call));
	}
	return b.Call("regexp_matches", std::move(subject), std::move(pattern));
}

//! octet_length / bit_length helper: bytes of the string or binary value
ExprP BindByteLength(FunctionBindExpressionInput &input) {
	CheckArgs(input, "octet_length", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::BLOB) {
		return b.Cast(b.Call("octet_length", std::move(e)), LogicalType::INTEGER);
	}
	return b.Cast(b.Call("strlen", ToSparkString(b, std::move(e))), LogicalType::INTEGER);
}

bool SparkTightestType(ClientContext &context, const LogicalType &a, const LogicalType &b, LogicalType &out);

//! Java String.equalsIgnoreCase uses simple per-code-point upper/lower mappings, without expansions or normalization.
bool SparkFieldEqualsIgnoreCase(const string &a, const string &b) {
	if (a == b) {
		return true;
	}
	idx_t i = 0, j = 0;
	while (i < a.size() && j < b.size()) {
		utf8proc_int32_t x, y;
		auto nx = utf8proc_iterate(reinterpret_cast<const utf8proc_uint8_t *>(a.data() + i), a.size() - i, &x);
		auto ny = utf8proc_iterate(reinterpret_cast<const utf8proc_uint8_t *>(b.data() + j), b.size() - j, &y);
		// JDK 17 simple folds preserve UTF-16 width (checked by the generator), so matching
		// width at each code point implies Java's equal UTF-16 string lengths.
		if (nx <= 0 || ny <= 0 || (x > 0xFFFF) != (y > 0xFFFF) || (x != y && SparkJdk17Fold(x) != SparkJdk17Fold(y))) {
			return false;
		}
		i += idx_t(nx);
		j += idx_t(ny);
	}
	return i == a.size() && j == b.size();
}

bool ElementAtKeyType(ClientContext &context, const LogicalType &a, const LogicalType &b, LogicalType &out) {
	if (a.id() == LogicalTypeId::LIST && b.id() == LogicalTypeId::LIST) {
		LogicalType child;
		if (!ElementAtKeyType(context, ListType::GetChildType(a), ListType::GetChildType(b), child)) {
			return false;
		}
		out = LogicalType::LIST(child);
		return true;
	}
	if (a.id() != LogicalTypeId::STRUCT || b.id() != LogicalTypeId::STRUCT) {
		return SparkTightestType(context, a, b, out);
	}
	// DuckDB compares field identifiers case-insensitively even in LogicalType::operator==.
	// Resolve names first; legacy Spark cannot implicitly widen struct fields.
	if (StructType::GetChildCount(a) != StructType::GetChildCount(b) || (!AnsiEnabled(context) && a != b)) {
		return false;
	}
	auto sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
	child_list_t<LogicalType> fields;
	for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
		auto &name = StructType::GetChildName(a, i);
		auto &left = name.GetIdentifierName();
		auto &right = StructType::GetChildName(b, i).GetIdentifierName();
		LogicalType field;
		if ((sensitive ? left != right : !SparkFieldEqualsIgnoreCase(left, right)) ||
		    !ElementAtKeyType(context, StructType::GetChildType(a, i), StructType::GetChildType(b, i), field)) {
			return false;
		}
		fields.emplace_back(name, field);
	}
	out = LogicalType::STRUCT(std::move(fields));
	return true;
}

//! Only input references cross the invoke boundary; casts, errors and other scalar operations stay in the CASE arm.
void CaptureGuardedInputs(ExprP &expr, vector<ExprP> &sources) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::BOUND_COLUMN_REF:
	case ExpressionClass::BOUND_LAMBDA_REF:
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_PARAMETER:
	case ExpressionClass::BOUND_SUBQUERY: {
		auto ref = make_uniq<BoundReferenceExpression>(expr->GetReturnType(), sources.size());
		sources.push_back(std::move(expr));
		expr = std::move(ref);
		break;
	}
	case ExpressionClass::BOUND_LAMBDA:
		break; // inner lambda captures are on its owning function
	default:
		ExpressionIterator::EnumerateChildren(*expr, [&](ExprP &child) { CaptureGuardedInputs(child, sources); });
	}
}

ExprP InvokeBoundValues(Builder &b, ExprP body, vector<ExprP> sources) {
	if (sources.empty()) {
		return body;
	}
	vector<Identifier> names;
	for (idx_t i = 0; i < sources.size(); i++) {
		names.emplace_back("a" + to_string(i));
	}
	auto lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, std::move(body),
	                                               sources.size());
	lambda->SetParameterNames(std::move(names));
	// invoke's parameter slots are numbered in reverse argument order.
	std::reverse(sources.begin(), sources.end());
	sources.insert(sources.begin(), std::move(lambda));
	return b.Call("invoke", std::move(sources));
}

//! Both functions use ElementAt's input types; TRY changes only out-of-bounds handling.
template <bool TRY>
ExprP BindElementAt(FunctionBindExpressionInput &input) {
	auto name = TRY ? "try_element_at" : "element_at";
	CheckArgs(input, name, 2, 2);
	Builder b(input.context);
	auto base = Arg(input, 0);
	auto index = Arg(input, 1);
	auto type = Normalize(base->GetReturnType());
	auto index_type = index->GetReturnType();
	vector<ExprP> sources;
	auto cls = base->GetExpressionClass();
	if ((base->IsVolatile() || ContainsSubquery(*base)) && cls != ExpressionClass::BOUND_REF) {
		sources.push_back(std::move(base));
		base = make_uniq<BoundReferenceExpression>(type, 0);
		CaptureGuardedInputs(index, sources);
	}
	// BinaryExpression.nullSafeEval: evaluate the right child only on rows with a non-null left child.
	auto guard = b.IsNull(base->Copy());
	auto guarded = [&](ExprP value) -> ExprP {
		auto null_value = b.NullOf(value->GetReturnType());
		auto body = b.Case(std::move(guard), std::move(null_value), std::move(value));
		return InvokeBoundValues(b, std::move(body), std::move(sources));
	};
	if (type.id() == LogicalTypeId::MAP) {
		auto &key = MapType::KeyType(type);
		LogicalType common;
		if (!ElementAtKeyType(input.context, key, index_type, common)) {
			throw BinderException("[DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES] %s: map key type %s and lookup type "
			                      "%s have no common type.", name, SparkTypeName(key), SparkTypeName(index_type));
		}
		if (common != key) {
			base = SparkCast(b, std::move(base), LogicalType::MAP(common, MapType::ValueType(type)));
		}
		if (common != index_type) {
			// Widen the value, not its expression: nested casts read the value once for each field.
			// Keep the invocation in the non-null arm, not alongside the outer collection argument.
			vector<ExprP> key_source;
			key_source.push_back(std::move(index));
			ExprP ref = make_uniq<BoundReferenceExpression>(index_type, 0);
			auto cast = IsNull(index_type) ? b.Cast(std::move(ref), common) : SparkCast(b, std::move(ref), common);
			index = InvokeBoundValues(b, std::move(cast), std::move(key_source));
		}
		return guarded(b.Call("map_extract_value", std::move(base), std::move(index)));
	}
	if (type.id() == LogicalTypeId::LIST) {
		if (index_type.id() != LogicalTypeId::INTEGER && index_type.id() != LogicalTypeId::SMALLINT &&
		    index_type.id() != LogicalTypeId::TINYINT) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] %s: array index requires INT, not %s.",
			                      name, SparkTypeName(index_type));
		}
		auto idx = b.Cast(std::move(index), LogicalType::BIGINT);
		// the index 0 is checked when the query runs (Spark's ElementAt raises at run time); a NULL array or index is
		// NULL without a check
		bool ansi = !TRY && AnsiEnabled(input.context);
		ScalarFunction check(Identifier(ansi ? "spark_ansi_element_at" : "spark_element_at_index"),
		                     {LogicalType::BIGINT, LogicalType::BIGINT}, LogicalType::BIGINT,
		                     ansi ? ElementAtIndexKernel<true> : ElementAtIndexKernel<false>);
		check.SetFallible();
		idx = b.Kernel(check, std::move(idx), b.Cast(b.Call("len", base->Copy()), LogicalType::BIGINT));
		return guarded(b.Call("list_extract", std::move(base), std::move(idx)));
	}
	throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] %s: first argument requires ARRAY or MAP, not %s.",
	                      name, SparkTypeName(type));
}

ExprP BindCurrentDatabase(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	// the schema of USE (DuckDB's main is Spark's default database)
	auto schema = ClientData::Get(input.context).catalog_search_path->GetDefault().GetSchema().GetIdentifierName();
	if (schema.empty() || StringUtil::CIEquals(schema, "main")) {
		schema = "default";
	}
	return b.Constant(Value(schema));
}

//! concat_ws argument: arrays contribute their non-NULL elements, everything else its string value
ExprP BindConcatWsArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, "concat_ws", 2, 2);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto sep = Arg(input, 1);
	auto type = Normalize(e->GetReturnType());
	if (InStrictDialect(input.context) &&
	    ((type.id() == LogicalTypeId::LIST && !(IsString(Normalize(ListType::GetChildType(type))) ||
	                                            IsNull(Normalize(ListType::GetChildType(type))))) ||
	     type.id() == LogicalTypeId::MAP || type.id() == LogicalTypeId::STRUCT)) {
		// Spark's concat_ws takes strings and arrays of strings (other arrays are cast only when the element casts
		// implicitly to a string)
		bool nested = type.id() != LogicalTypeId::LIST || ListType::GetChildType(type).IsNested();
		if (nested) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"concat_ws\": the "
			                      "parameter requires the (\"ARRAY<STRING>\" or \"STRING\") type, however it has the "
			                      "type \"%s\".",
			                      StringUtil::Upper(SparkTypeName(type)));
		}
	}
	if (type.id() == LogicalTypeId::LIST) {
		// the array's non-NULL elements joined by the separator; NULL (skipped) when there are none
		auto strings = b.Cast(std::move(e), LogicalType::LIST(LogicalType::VARCHAR));
		return b.Spark("concat_ws_array", std::move(strings), b.Cast(std::move(sep), LogicalType::VARCHAR));
	}
	return ToSparkString(b, std::move(e));
}

ExprP BindConcatWs(FunctionBindExpressionInput &input) {
	Builder b(input.context);
	vector<ExprP> args;
	args.push_back(ToSparkString(b, Arg(input, 0)));
	for (idx_t i = 1; i < input.children.size(); i++) {
		args.push_back(b.Cast(Arg(input, i), LogicalType::VARCHAR));
	}
	return b.Call("concat_ws", std::move(args));
}

//! sequence(start, stop[, step]): inclusive; integers, dates or timestamps
ExprP BindSequence(FunctionBindExpressionInput &input) {
	CheckArgs(input, "sequence", 2, 3);
	Builder b(input.context);
	auto start = Arg(input, 0);
	auto stop = Arg(input, 1);
	if (AnsiEnabled(input.context)) {
		// AnsiTypeCoercion: a string next to an integer is a BIGINT (CAST_INVALID_INPUT when it is not one)
		auto st = Normalize(start->GetReturnType()), et = Normalize(stop->GetReturnType());
		if (IsString(st) && IsIntegral(et)) {
			start = SparkImplicitCast(b, std::move(start), LogicalType::BIGINT);
		} else if (IsString(et) && IsIntegral(st)) {
			stop = SparkImplicitCast(b, std::move(stop), LogicalType::BIGINT);
		}
	}
	if (InStrictDialect(input.context)) {
		// Sequence.checkInputDataTypes: integral start and stop (or dates / timestamps, the dialect's branch below)
		for (auto *operand : {&start, &stop}) {
			auto t = Normalize((*operand)->GetReturnType());
			if ((IsNumeric(t) && !IsIntegral(t)) || (IsString(t) && !AnsiEnabled(input.context))) {
				throw BinderException("[DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES] Cannot resolve \"sequence\" due "
				                      "to data type mismatch: `sequence` uses the wrong parameter type. The parameter "
				                      "type must conform to: 1. The start and stop expressions must resolve to the "
				                      "same type. 2. Otherwise, the type of start and stop expression must be integral "
				                      "type, \"%s\" given.",
				                      StringUtil::Upper(SparkTypeName(t)));
			}
		}
	}
	if (IsString(Normalize(start->GetReturnType())) != IsString(Normalize(stop->GetReturnType())) &&
	    !IsNull(Normalize(start->GetReturnType())) && !IsNull(Normalize(stop->GetReturnType()))) {
		// Spark has no common type for a string with a number or a date here (and the dialect's string promotion of
		// UNION would make one)
		throw BinderException("[DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES] Cannot resolve \"sequence\" due to data "
		                      "type mismatch: `sequence` uses the wrong parameter type. The parameter type must conform to: "
		                      "1. The start and stop expressions must resolve to the same type.");
	}
	auto type = Normalize(start->GetReturnType());
	if (InStrictDialect(input.context)) {
		// a date or timestamp with a number: no common type of start and stop
		auto stop_type = Normalize(stop->GetReturnType());
		auto datetime = [](const LogicalType &t) {
			return t.id() == LogicalTypeId::DATE || t.id() == LogicalTypeId::TIMESTAMP || t.id() == LogicalTypeId::TIMESTAMP_TZ;
		};
		if ((datetime(type) && IsNumeric(stop_type)) || (IsNumeric(type) && datetime(stop_type))) {
			throw BinderException("[DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES] Cannot resolve \"sequence\" due to "
			                      "data type mismatch: `sequence` uses the wrong parameter type. The parameter type "
			                      "must conform to: 1. The start and stop expressions must resolve to the same type.");
		}
	}
	if (type.id() == LogicalTypeId::DATE || type.id() == LogicalTypeId::TIMESTAMP) {
		auto start_ts = b.Cast(start->Copy(), LogicalType::TIMESTAMP);
		auto stop_ts = b.Cast(SparkCast(b, stop->Copy(), type), LogicalType::TIMESTAMP);
		ExprP step;
		if (input.children.size() == 3) {
			step = b.Cast(Arg(input, 2), LogicalType::INTERVAL);
		} else {
			auto ascending =
			    b.Compare(ExpressionType::COMPARE_LESSTHANOREQUALTO, start->Copy(), SparkCast(b, std::move(stop), type));
			step = b.Case(std::move(ascending), b.Constant(Value::INTERVAL(0, 1, 0)), b.Constant(Value::INTERVAL(0, -1, 0)));
		}
		vector<ExprP> args;
		args.push_back(std::move(start_ts));
		args.push_back(std::move(stop_ts));
		args.push_back(std::move(step));
		auto series = b.Call("generate_series", std::move(args));
		return b.Cast(std::move(series), LogicalType::LIST(type));
	}
	// the common type of start and stop (a NULL takes the other's type: sequence(NULL, 5) is ARRAY<INT>)
	auto stop_type = Normalize(stop->GetReturnType());
	auto result_type = IsNull(type) && IsIntegral(stop_type) ? stop_type
	                   : IsNull(stop_type) && IsIntegral(type)
	                       ? type
	                       : WiderIntegral(IsIntegral(type) ? type : LogicalType::BIGINT,
	                                       IsIntegral(stop_type) ? stop_type : LogicalType::BIGINT);
	ExprP step;
	if (input.children.size() == 3) {
		step = b.Cast(Arg(input, 2), LogicalType::BIGINT);
	} else {
		auto ascending = b.Compare(ExpressionType::COMPARE_LESSTHANOREQUALTO, start->Copy(), stop->Copy());
		step = b.Case(std::move(ascending), b.Constant(Value::BIGINT(1)), b.Constant(Value::BIGINT(-1)));
	}
	auto start_long = b.Cast(std::move(start), LogicalType::BIGINT);
	auto stop_long = b.Cast(std::move(stop), LogicalType::BIGINT);
	ScalarFunction check(Identifier("spark_sequence_step"), {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT},
	                     LogicalType::BIGINT, SequenceStepKernel);
	check.SetFallible();
	vector<ExprP> check_args;
	check_args.push_back(start_long->Copy());
	check_args.push_back(stop_long->Copy());
	check_args.push_back(std::move(step));
	auto checked_step = b.Kernel(check, std::move(check_args));
	vector<ExprP> args;
	args.push_back(std::move(start_long));
	args.push_back(std::move(stop_long));
	args.push_back(std::move(checked_step));
	return b.Cast(b.Call("generate_series", std::move(args)), LogicalType::LIST(result_type));
}

//===----------------------------------------------------------------------===//
// CASE / IF with Spark's type coercion
//===----------------------------------------------------------------------===//
bool IsDatetime(const LogicalType &t) {
	return t.id() == LogicalTypeId::DATE || t.id() == LogicalTypeId::TIMESTAMP || t.id() == LogicalTypeId::TIMESTAMP_TZ;
}

//! Spark's findWiderTypeForTwo with string promotion (TypeCoercion for CaseWhen / If / Coalesce)
LogicalType SparkWiderType(ClientContext &context, const LogicalType &a_p, const LogicalType &b_p) {
	if (IsNtzType(a_p) && IsNtzType(b_p)) {
		return a_p;
	}
	{
		// Spark's interval ranges: two of one family widen to the range from the first start to the last end; a NULL
		// takes the range. Different families cannot be widened, even when both inputs are zero.
		int a_start, a_end, b_start, b_end;
		bool a_range = SparkIntervalRange(a_p, a_start, a_end), b_range = SparkIntervalRange(b_p, b_start, b_end);
		if (a_range && b_range && (a_start < 2) == (b_start < 2)) {
			return SparkIntervalType(MinValue(a_start, b_start), MaxValue(a_end, b_end));
		}
		if (a_range && IsNull(Normalize(b_p))) {
			return a_p;
		}
		if (b_range && IsNull(Normalize(a_p))) {
			return b_p;
		}
		if ((a_range && b_p == LogicalType::INTERVAL) || (b_range && a_p == LogicalType::INTERVAL)) {
			return LogicalType::INTERVAL;
		}
		if (IsCalendarInterval(a_p) && (a_p == b_p || IsNull(b_p))) {
			return a_p;
		}
		if (IsCalendarInterval(b_p) && IsNull(a_p)) {
			return b_p;
		}
		if ((a_range || b_range) && InSparkDialect(context)) {
			auto &other = a_range ? b_p : a_p;
			if ((IsString(other) || other.id() == LogicalTypeId::STRING_LITERAL) && !AnsiEnabled(context)) {
				return LogicalType::VARCHAR;
			}
			// the sub-class depends on the context (DATA_DIFF_TYPES, CREATE_MAP_KEY_DIFF_TYPES, ...)
			throw BinderException("[DATATYPE_MISMATCH] Inputs should all be the same type, "
			                      "but it's [\"%s\", \"%s\"].", StringUtil::Upper(SparkTypeName(a_p)),
			                      StringUtil::Upper(SparkTypeName(b_p)));
		}
	}
	auto a = Normalize(a_p), b = Normalize(b_p);
	// TIMESTAMP_NTZ with NULL or a DATE stays TIMESTAMP_NTZ (with a TIMESTAMP it widens to TIMESTAMP below)
	if (IsNtzType(a_p) && (IsNull(b) || b.id() == LogicalTypeId::DATE)) {
		return a_p;
	}
	if (IsNtzType(b_p) && (IsNull(a) || a.id() == LogicalTypeId::DATE)) {
		return b_p;
	}
	if (IsNull(a)) {
		return b;
	}
	if (IsNull(b) || a == b) {
		return a;
	}
	// structs whose fields differ in name have no common type in Spark (DATA_DIFF_TYPES) and DuckDB would unify
	// them by name, leaving the unmatched fields NULL: the lenient dialect raises Spark's error for them too
	bool structs = TypeVisitor::Contains(a, LogicalTypeId::STRUCT) && TypeVisitor::Contains(b, LogicalTypeId::STRUCT);
	if (InStrictDialect(context) || (structs && InSparkDialect(context))) {
		// Spark's findWiderTypeForTwo finds no type: a boolean or binary value with a string (outside ANSI mode),
		// structs with different field names, kinds without a common type
		LogicalType wider;
		// under ANSI the session's rule set (AnsiTypeCoercion: a string next to an integer is a BIGINT, so map('a', 1)
		// with map(1, 'a') has no common key type, Cast.forceNullable)
		if (AnsiEnabled(context) ? spark::SparkAnsiCoercion().WiderTypeForTwo(a_p, b_p, wider) == CoercionResult::NONE
		                         : SetOpWiderType(a_p, b_p, false, wider) == SetOpWiden::NONE) {
			// the sub-class depends on the context (DATA_DIFF_TYPES, CREATE_MAP_KEY_DIFF_TYPES, ...)
			throw BinderException("[DATATYPE_MISMATCH] Input to the function should all be the same "
			                      "type, but it's [\"%s\", \"%s\"].", StringUtil::Upper(SparkTypeName(a_p)),
			                      StringUtil::Upper(SparkTypeName(b_p)));
		}
	}
	if (IsNumeric(a) && IsNumeric(b)) {
		if (a.id() == LogicalTypeId::DOUBLE || b.id() == LogicalTypeId::DOUBLE) {
			return LogicalType::DOUBLE;
		}
		if (a.id() == LogicalTypeId::FLOAT || b.id() == LogicalTypeId::FLOAT) {
			if (AnsiEnabled(context) && !(a.id() == LogicalTypeId::FLOAT && b.id() == LogicalTypeId::FLOAT)) {
				return LogicalType::DOUBLE; // AnsiTypeCoercion: an integer or a decimal with FLOAT widens to DOUBLE
			}
			return (IsDecimal(a) || IsDecimal(b)) ? LogicalType::DOUBLE : LogicalType::FLOAT;
		}
		if (IsIntegral(a) && IsIntegral(b)) {
			return WiderIntegral(a, b);
		}
		auto da = AsDecimalType(a), db = AsDecimalType(b);
		int s = MaxValue(DecimalType::GetScale(da), DecimalType::GetScale(db));
		int int_digits = MaxValue(DecimalType::GetWidth(da) - DecimalType::GetScale(da),
		                          DecimalType::GetWidth(db) - DecimalType::GetScale(db));
		return LogicalType::DECIMAL(uint8_t(MinValue(38, int_digits + s)), uint8_t(MinValue(38, s)));
	}
	if (IsDatetime(a) && IsDatetime(b)) {
		return LogicalType::TIMESTAMP;
	}
	// nested types widen element by element (array<int> with array<string> is array<string>)
	if (a.id() == LogicalTypeId::LIST && b.id() == LogicalTypeId::LIST) {
		return LogicalType::LIST(SparkWiderType(context, ListType::GetChildType(a), ListType::GetChildType(b)));
	}
	if (a.id() == LogicalTypeId::MAP && b.id() == LogicalTypeId::MAP) {
		return LogicalType::MAP(SparkWiderType(context, MapType::KeyType(a), MapType::KeyType(b)),
		                        SparkWiderType(context, MapType::ValueType(a), MapType::ValueType(b)));
	}
	if (a.id() == LogicalTypeId::STRUCT && b.id() == LogicalTypeId::STRUCT &&
	    StructType::GetChildCount(a) == StructType::GetChildCount(b)) {
		child_list_t<LogicalType> fields;
		for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
			fields.emplace_back(StructType::GetChildName(a, i),
			                    SparkWiderType(context, StructType::GetChildType(a, i), StructType::GetChildType(b, i)));
		}
		return LogicalType::STRUCT(std::move(fields));
	}
	// ANSI: a string also takes a BINARY type (AnsiTypeCoercion.findWiderTypeForString)
	bool binary_atomic = AnsiEnabled(context);
	bool a_atomic = IsNumeric(a) || IsDatetime(a) || a.id() == LogicalTypeId::BOOLEAN ||
	                (binary_atomic && a.id() == LogicalTypeId::BLOB);
	bool b_atomic = IsNumeric(b) || IsDatetime(b) || b.id() == LogicalTypeId::BOOLEAN ||
	                (binary_atomic && b.id() == LogicalTypeId::BLOB);
	if ((IsString(a) && b_atomic) || (IsString(b) && a_atomic)) {
		if (AnsiEnabled(context)) {
			// AnsiTypeCoercion: the string takes the other side's type (an integer as BIGINT, a fraction as DOUBLE)
			auto &other = IsString(a) ? b : a;
			if (IsIntegral(other)) {
				return LogicalType::BIGINT;
			}
			if (IsNumeric(other)) {
				return LogicalType::DOUBLE;
			}
			// a TIMESTAMP_NTZ keeps its type (the string becomes a TIMESTAMP_NTZ)
			return IsNtzType(IsString(a) ? b_p : a_p) ? (IsString(a) ? b_p : a_p) : other;
		}
		return LogicalType::VARCHAR;
	}
	return LogicalType::MaxLogicalType(context, a, b);
}

//! join_condition(cond): spark_strict's JOIN ... ON condition (spark_grammar.cpp); the condition itself when it is a
//! boolean, Spark's analysis error otherwise
ExprP BindJoinCondition(FunctionBindExpressionInput &input) {
	CheckArgs(input, "join_condition", 1, 1);
	auto condition = Arg(input, 0);
	auto type = Normalize(condition->GetReturnType());
	if (type.id() != LogicalTypeId::BOOLEAN) {
		// ON NULL as well: NullType is not a boolean
		throw BinderException("[JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE] The join condition has the invalid type \"%s\", "
		                      "expected \"BOOLEAN\".",
		                      StringUtil::Upper(SparkTypeName(condition->GetReturnType())));
	}
	return condition;
}

//! filter_predicate(p): the lambda body of filter(array, x -> p) (spark_grammar.cpp); p itself, except that spark_strict
//! raises Spark's analysis error for a predicate that is not a boolean (DuckDB casts it)
ExprP BindFilterPredicate(FunctionBindExpressionInput &input) {
	CheckArgs(input, "filter_predicate", 1, 1);
	auto predicate = Arg(input, 0);
	auto type = Normalize(predicate->GetReturnType());
	if (type.id() != LogicalTypeId::BOOLEAN && !IsNull(type) && InStrictDialect(input.context)) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"filter\" due to data type "
		                      "mismatch: The second parameter requires the \"BOOLEAN\" type, however the lambda "
		                      "function has the type \"%s\".",
		                      StringUtil::Upper(SparkTypeName(predicate->GetReturnType())));
	}
	return predicate;
}

//! array_pair(a, b): `a` (the element types are checked and widened by array_widen)
ExprP BindArrayPair(FunctionBindExpressionInput &input) {
	CheckArgs(input, "array_pair", 2, 2);
	return Arg(input, 0);
}

//! case_when(cond1, value1, cond2, value2, ..., else)
template <bool IS_IF>
ExprP BindCaseWhen(FunctionBindExpressionInput &input) {
	if (input.children.size() < 3 || input.children.size() % 2 == 0) {
		throw BinderException("Invalid number of arguments for CASE");
	}
	Builder b(input.context);
	vector<ExprP> args;
	for (idx_t i = 0; i < input.children.size(); i++) {
		args.push_back(Arg(input, i));
	}
	if (InStrictDialect(input.context)) {
		for (idx_t i = 0; i + 1 < args.size(); i += 2) {
			auto &type = args[i]->GetReturnType();
			// Spark coerces a NullType predicate to BOOLEAN in IF, but not in CASE WHEN.
			if (type.id() != LogicalTypeId::BOOLEAN && !(IS_IF && IsNull(type))) {
				throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter %d of %s requires the "
				                      "\"BOOLEAN\" type, however the predicate has the type \"%s\".",
				                      i + 1, IS_IF ? "IF" : "CASE WHEN", StringUtil::Upper(SparkTypeName(type)));
			}
		}
	}
	vector<LogicalType> types;
	for (idx_t i = 1; i < args.size(); i += 2) {
		types.push_back(args[i]->GetReturnType());
	}
	types.push_back(args.back()->GetReturnType());
	LogicalType type = SparkWiderCommonType(input.context, types);
	auto result = make_uniq<BoundCaseExpression>(type);
	for (idx_t i = 0; i + 1 < args.size(); i += 2) {
		BoundCaseCheck check;
		check.when_expr = b.Cast(std::move(args[i]), LogicalType::BOOLEAN);
		check.then_expr = SparkImplicitCast(b, std::move(args[i + 1]), type);
		result->CaseChecksMutable().push_back(std::move(check));
	}
	result->ElseMutable() = SparkImplicitCast(b, std::move(args.back()), type);
	return std::move(result);
}

//! binary values stay binary, everything else becomes its Spark string
ExprP BindAsTextOrBinary(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_text_or_binary", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	if (Normalize(e->GetReturnType()).id() == LogicalTypeId::BLOB) {
		return e;
	}
	return ToSparkString(b, std::move(e));
}

//! pad_operand(x, other): an operand of lpad / rpad with a padding; binary when both are BINARY (an untyped NULL is
//! not: lpad(NULL, 5, X'00') is a STRING), otherwise Spark's
//! implicit cast to STRING (lpad(X'41', 5, '??') = '????A', lpad('hi', 5, 1) = '111hi')
ExprP BindPadOperand(FunctionBindExpressionInput &input) {
	CheckArgs(input, "pad_operand", 2, 2);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType()).id();
	auto other = ArgType(input, 1).id();
	// spark.sql.legacy.lpadRpadAlwaysReturnString: binary operands are padded as strings (read when the call is bound)
	bool binary = !SparkConfBool(input.context, "spark.sql.legacy.lpadRpadAlwaysReturnString") &&
	              type == LogicalTypeId::BLOB && other == LogicalTypeId::BLOB;
	if (binary) {
		return b.Cast(std::move(e), LogicalType::BLOB);
	}
	if (type == LogicalTypeId::LIST || type == LogicalTypeId::MAP || type == LogicalTypeId::STRUCT) {
		return e; // Spark casts only atomic values to STRING implicitly: DuckDB's bind error, like before
	}
	if (!e->IsFoldable() && !(IsString(Normalize(e->GetReturnType())) || type == LogicalTypeId::BLOB)) {
		// a column of another type keeps DuckDB's bind error: C6's inline tables mix such a column with strings, which
		// Spark rejects at analysis (INVALID_INLINE_TABLE) and the dialect would reject only when the rows convert
		return e;
	}
	return ToSparkString(b, std::move(e));
}

//! as_string_constant(x): a constant as Spark's STRING (try_aes_decrypt's mode / padding: true is 'true'); anything
//! else unchanged (see pad_operand)
ExprP BindAsStringConstant(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_string_constant", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType()).id();
	if (!e->IsFoldable() || IsString(Normalize(e->GetReturnType())) || type == LogicalTypeId::LIST ||
	    type == LogicalTypeId::MAP || type == LogicalTypeId::STRUCT) {
		return e;
	}
	return ToSparkString(b, std::move(e));
}

//! pad_text_or_binary(x): the operand of a two-argument lpad / rpad: as_text_or_binary, but a STRING under
//! spark.sql.legacy.lpadRpadAlwaysReturnString
ExprP BindPadTextOrBinary(FunctionBindExpressionInput &input) {
	CheckArgs(input, "pad_text_or_binary", 1, 1);
	if (Normalize(ArgType(input, 0)).id() == LogicalTypeId::BLOB &&
	    SparkConfBool(input.context, "spark.sql.legacy.lpadRpadAlwaysReturnString")) {
		Builder b(input.context);
		return ToSparkString(b, Arg(input, 0));
	}
	return BindAsTextOrBinary(input);
}

//! lpad / rpad default padding: a space for strings, a zero byte for binary (a space under
//! spark.sql.legacy.lpadRpadAlwaysReturnString)
ExprP BindDefaultPad(FunctionBindExpressionInput &input) {
	CheckArgs(input, "default_pad", 1, 1);
	Builder b(input.context);
	if (Normalize(ArgType(input, 0)).id() == LogicalTypeId::BLOB &&
	    !SparkConfBool(input.context, "spark.sql.legacy.lpadRpadAlwaysReturnString")) {
		return b.Constant(Value::BLOB(string(1, '\0')));
	}
	return b.Constant(Value(" "));
}

//! abs: Java semantics for integers (abs(MIN_VALUE) = MIN_VALUE), intervals supported
template <class T>
void WrapAbsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T a) { return a < 0 ? WrapSub<T>(0, a) : a; });
}

//! ANSI abs of an integral type: the minimum value overflows (Spark's Math.absExact)
template <class T>
void CheckedAbsKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<T, T>(args.data[0], result, args.size(), [](T a) {
		if (DUCKDB_UNLIKELY(a == NumericLimits<T>::Minimum())) {
			if (sizeof(T) <= 2) {
				throw OutOfRangeException("[_LEGACY_ERROR_TEMP_2043] - %d caused overflow.", int(a));
			}
			throw OutOfRangeException("[ARITHMETIC_OVERFLOW] %s overflow. If necessary set \"spark.sql.ansi.enabled\" "
			                          "to \"false\" to bypass this error.",
			                          sizeof(T) == 8 ? "long" : "integer");
		}
		return T(a < 0 ? -a : a);
	});
}

ExprP BindAbs(FunctionBindExpressionInput &input) {
	CheckArgs(input, "abs", 1, 1);
	Builder b(input.context);
	auto e = UnaryNumericOperand(b, Arg(input, 0));
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::INTERVAL) {
		auto interval_type = e->GetReturnType();
		return KeepIntervalRange(b.Spark("interval_abs", std::move(e)), interval_type, false);
	}
	if (IsIntegral(type) && AnsiEnabled(input.context)) {
		scalar_function_t fn;
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			fn = CheckedAbsKernel<int8_t>;
			break;
		case LogicalTypeId::SMALLINT:
			fn = CheckedAbsKernel<int16_t>;
			break;
		case LogicalTypeId::INTEGER:
			fn = CheckedAbsKernel<int32_t>;
			break;
		default:
			fn = CheckedAbsKernel<int64_t>;
			break;
		}
		ScalarFunction abs_fn(Identifier("spark_abs_exact"), {type}, type, fn);
		abs_fn.SetFallible();
		return b.Kernel(abs_fn, std::move(e));
	}
	if (IsIntegral(type)) {
		scalar_function_t fn;
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			fn = WrapAbsKernel<int8_t>;
			break;
		case LogicalTypeId::SMALLINT:
			fn = WrapAbsKernel<int16_t>;
			break;
		case LogicalTypeId::INTEGER:
			fn = WrapAbsKernel<int32_t>;
			break;
		default:
			fn = WrapAbsKernel<int64_t>;
			break;
		}
		return b.Kernel(ScalarFunction(Identifier("spark_abs"), {type}, type, fn), std::move(e));
	}
	return b.Call("abs", std::move(e));
}

ExprP BindSign(FunctionBindExpressionInput &input) {
	CheckArgs(input, "sign", 1, 1);
	Builder b(input.context);
	auto e = UnaryNumericOperand(b, Arg(input, 0));
	if (Normalize(e->GetReturnType()).id() == LogicalTypeId::INTERVAL) {
		return b.Spark("interval_sign", std::move(e));
	}
	return b.Kernel(ScalarFunction(Identifier("spark_signum"), {LogicalType::DOUBLE}, LogicalType::DOUBLE, SignumKernel),
	                b.Cast(std::move(e), LogicalType::DOUBLE));
}

//! floor / ceil with one argument: BIGINT for integral and floating input (Java's (long) of Math.floor, so NaN
//! is 0 and huge values saturate), DECIMAL(p - s + 1, 0) for decimals
//! date_part / datepart / extract(field FROM source): the field must be a foldable string (like in Spark), which makes
//! the result type known at bind time: INT for calendar fields, DECIMAL(8,6) for the seconds
ExprP BindDatePart(FunctionBindExpressionInput &input) {
	CheckArgs(input, "date_part", 2, 2);
	Builder b(input.context);
	if (!input.children[0]->IsFoldable()) {
		// Spark 3.5: QueryCompilationErrors.nonFoldableArgumentError
		throw BinderException("[_LEGACY_ERROR_TEMP_1100] The 'field' parameter of function 'date_part' needs to be a "
		                      "string literal.");
	}
	auto field_value = ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]);
	if (field_value.IsNull()) {
		return b.NullOf(LogicalType::DOUBLE); // DatePart.toEquivalentExpr: a NULL field is a NULL DOUBLE
	}
	if (input.children[0]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
		// a foldable field of another type (1, true, DATE '...'): the same error (Spark 3.5's goldens)
		throw BinderException("[_LEGACY_ERROR_TEMP_1100] The 'field' parameter of function 'date_part' needs to be a "
		                      "string literal.");
	}
	auto field = StringUtil::Upper(field_value.ToString());
	auto source = Arg(input, 1);
	if (IsNull(source->GetReturnType())) {
		source = b.Cast(std::move(source), LogicalType::TIMESTAMP); // a NULL source: the field's type, NULL
	} else if (IsString(source->GetReturnType())) {
		// the field's expression casts a string implicitly: YEAR, MONTH, DAY, ... read a DATE, HOUR, MINUTE and SECOND
		// a TIMESTAMP (NULL for a malformed string, CAST_INVALID_INPUT under ANSI)
		static const unordered_set<string> TIME_FIELDS = {"HOUR", "H", "HOURS", "HR", "HRS", "MINUTE", "M", "MIN",
		                                                  "MINS", "MINUTES", "SECOND", "S", "SEC", "SECONDS", "SECS"};
		source = SparkImplicitCast(b, std::move(source),
		                           TIME_FIELDS.count(field) ? LogicalType::TIMESTAMP : LogicalType::DATE);
	}
	static const unordered_map<string, string> CALENDAR = {
	    {"YEAR", "year"}, {"Y", "year"}, {"YEARS", "year"}, {"YR", "year"}, {"YRS", "year"}, {"YEAROFWEEK", "isoyear"},
	    {"QUARTER", "quarter"}, {"QTR", "quarter"}, {"MONTH", "month"}, {"MON", "month"}, {"MONS", "month"},
	    {"MONTHS", "month"}, {"WEEK", "weekofyear"}, {"W", "weekofyear"}, {"WEEKS", "weekofyear"}, {"DAY", "day"},
	    {"D", "day"}, {"DAYS", "day"}, {"DAYOFWEEK_ISO", "isodow"}, {"DOW_ISO", "isodow"}, {"DOY", "dayofyear"},
	    {"HOUR", "hour"}, {"H", "hour"}, {"HOURS", "hour"}, {"HR", "hour"}, {"HRS", "hour"}, {"MINUTE", "minute"},
	    {"M", "minute"}, {"MIN", "minute"}, {"MINS", "minute"}, {"MINUTES", "minute"}};
	static const unordered_set<string> SECONDS = {"SECOND", "S", "SEC", "SECONDS", "SECS"};
	{
		// ExtractIntervalPart: an ANSI interval has the fields of its range only (YEAR of a day-time interval, DAY of
		// INTERVAL HOUR are INVALID_EXTRACT_FIELD)
		int start, end;
		if (SparkIntervalRange(source->GetReturnType(), start, end)) {
			static const unordered_map<string, int> FIELDS = {{"year", 0}, {"month", 1}, {"day", 2},
			                                                  {"hour", 3}, {"minute", 4}};
			auto entry = CALENDAR.find(field);
			int index = SECONDS.count(field) ? 5 : entry != CALENDAR.end() && FIELDS.count(entry->second)
			                                           ? FIELDS.at(entry->second)
			                                           : -1;
			if (index < start || index > end) {
				throw BinderException("[INVALID_EXTRACT_FIELD] Cannot extract `%s` from \"%s\".", field,
				                      StringUtil::Upper(SparkTypeName(source->GetReturnType())));
			}
		}
	}
	auto found = CALENDAR.find(field);
	if (found != CALENDAR.end()) {
		// Spark's ExtractANSIInterval{Months,Hours,Minutes} of a year-month / day-time interval are BYTE
		int start, end;
		bool byte_field = found->second == "month" || found->second == "hour" || found->second == "minute";
		auto type = SparkIntervalRange(source->GetReturnType(), start, end) && byte_field ? LogicalType::TINYINT
		                                                                                    : LogicalType::INTEGER;
		return b.Cast(b.Call(found->second, std::move(source)), type);
	}
	if (field == "DAYOFWEEK" || field == "DOW") {
		return b.Cast(b.Op("+", b.Call("dayofweek", std::move(source)), b.Constant(Value::BIGINT(1))), LogicalType::INTEGER);
	}
	if (SECONDS.count(field)) {
		auto micros = b.Cast(b.Call("microsecond", std::move(source)), LogicalType::DECIMAL(14, 0));
		auto seconds = b.Op("/", std::move(micros), b.Constant(Value::BIGINT(1000000)));
		return b.Cast(std::move(seconds), LogicalType::DECIMAL(8, 6));
	}
	throw BinderException("[INVALID_EXTRACT_FIELD] Cannot extract %s from the source", field);
}

template <bool CEIL>
ExprP BindFloorCeil(FunctionBindExpressionInput &input) {
	CheckArgs(input, CEIL ? "ceil" : "floor", 1, 1);
	Builder b(input.context);
	auto e = UnaryNumericOperand(b, Arg(input, 0));
	auto type = Normalize(e->GetReturnType());
	if (IsIntegral(type)) {
		return b.Cast(std::move(e), LogicalType::BIGINT);
	}
	if (IsDecimal(type)) {
		// Spark: scale 0 keeps the type, otherwise DECIMAL(p - s + 1, 0)
		int scale = DecimalType::GetScale(type);
		if (scale == 0) {
			return e;
		}
		int digits = MinValue(38, DecimalType::GetWidth(type) - scale + 1);
		return b.Cast(b.Call(CEIL ? "ceil" : "floor", std::move(e)), LogicalType::DECIMAL(uint8_t(digits), 0));
	}
	return b.Kernel(ScalarFunction(Identifier(CEIL ? "spark_ceil_to_long" : "spark_floor_to_long"), {LogicalType::DOUBLE},
	                               LogicalType::BIGINT, FloorCeilToLongKernel<CEIL>),
	                b.Cast(std::move(e), LogicalType::DOUBLE));
}

//! ceil(x, d) / floor(x, d) of the value as DECIMAL(38, s) (unscaled hugeint), result scale t: Spark's
//! Decimal.toPrecision(p, t, CEILING | FLOOR); NULL when the result does not fit `precision` digits
template <bool CEIL>
struct FloorCeilScaleKernel {
	int32_t source_scale;
	int32_t scale;
	uint8_t precision;

	bool Apply(hugeint_t value, hugeint_t &result) const {
		if (scale < source_scale) {
			// 64-bit: a scale of INT32_MIN would overflow the difference (and index POWERS_OF_TEN with a negative drop)
			int64_t drop = int64_t(source_scale) - int64_t(scale);
			bool negative = value < hugeint_t(0);
			hugeint_t magnitude = negative ? -value : value;
			hugeint_t quotient = 0;
			bool inexact = magnitude != hugeint_t(0);
			if (drop <= 38) {
				hugeint_t divisor = Hugeint::POWERS_OF_TEN[drop];
				quotient = magnitude / divisor;
				inexact = quotient * divisor != magnitude;
			}
			// round the magnitude away from zero for ceil of a positive / floor of a negative value
			if (inexact && (CEIL ? !negative : negative)) {
				quotient += hugeint_t(1);
			}
			value = negative ? -quotient : quotient;
			if (scale < 0) {
				if (value != hugeint_t(0)) {
					if (-int64_t(scale) > 38) {
						return false;
					}
					hugeint_t factor = Hugeint::POWERS_OF_TEN[-int64_t(scale)];
					hugeint_t limit = Hugeint::POWERS_OF_TEN[38] / factor;
					if (value >= limit || value <= -limit) {
						return false;
					}
					value = value * factor;
				}
			}
		}
		const auto &limit = Hugeint::POWERS_OF_TEN[precision];
		if (value >= limit || value <= -limit) {
			return false;
		}
		result = value;
		return true;
	}
};

template <bool CEIL>
void FloorCeilScaleFunction(DataChunk &args, ExpressionState &, Vector &result) {
	// arguments 1-3 are constants: the scale, the scale of the value and the result precision
	FloorCeilScaleKernel<CEIL> kernel {args.data[2].GetValue(0).GetValue<int32_t>(),
	                                   args.data[1].GetValue(0).GetValue<int32_t>(),
	                                   uint8_t(args.data[3].GetValue(0).GetValue<int32_t>())};
	UnaryExecutor::Execute<hugeint_t, hugeint_t>(args.data[0], result, args.size(),
	                                             [&](hugeint_t value) -> optional<hugeint_t> {
		                                             hugeint_t out;
		                                             if (!kernel.Apply(value, out)) {
			                                             return optional<hugeint_t>();
		                                             }
		                                             return out;
	                                             });
}

//! ceil(x, d) / floor(x, d): Spark's RoundCeil / RoundFloor. The value is a DECIMAL (integers, floating point and strings
//! convert to DecimalType.forType: INT -> DECIMAL(10,0), DOUBLE -> DECIMAL(30,15), a string -> DECIMAL(38,18)); the scale
//! must be an INT literal. DECIMAL(p, s) with scale d gives DECIMAL(p - s + 1 + min(d, s), min(d, s)) for d >= 0 and
//! DECIMAL(max(p - s + 1, 1 - d), 0) for d < 0.
template <bool CEIL>
ExprP BindFloorCeilScale(FunctionBindExpressionInput &input) {
	const char *name = CEIL ? "ceil" : "floor";
	CheckArgs(input, name, 2, 2);
	Builder b(input.context);
	auto value = Arg(input, 0);
	auto scale_expr = Arg(input, 1);
	Value scale_value;
	if (scale_expr->GetReturnType().id() != LogicalTypeId::INTEGER || !scale_expr->IsFoldable() ||
	    !ExpressionExecutor::TryEvaluateScalar(input.context, *scale_expr, scale_value) || scale_value.IsNull()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1100] The 'scale' parameter of function '%s' needs to be a int "
		                      "literal.",
		                      name);
	}
	auto scale = scale_value.GetValue<int32_t>();
	auto type = Normalize(value->GetReturnType());
	LogicalType decimal;
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		decimal = LogicalType::DECIMAL(3, 0);
		break;
	case LogicalTypeId::SMALLINT:
		decimal = LogicalType::DECIMAL(5, 0);
		break;
	case LogicalTypeId::INTEGER:
		decimal = LogicalType::DECIMAL(10, 0);
		break;
	case LogicalTypeId::BIGINT:
		decimal = LogicalType::DECIMAL(20, 0);
		break;
	case LogicalTypeId::FLOAT:
		decimal = LogicalType::DECIMAL(14, 7);
		break;
	case LogicalTypeId::DOUBLE:
		decimal = LogicalType::DECIMAL(30, 15);
		break;
	case LogicalTypeId::DECIMAL:
		decimal = type;
		break;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::SQLNULL:
		decimal = LogicalType::DECIMAL(38, 18);
		break;
	default:
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s(%s)\" due to data type "
		                      "mismatch: Parameter 1 requires the \"DECIMAL\" type, however the argument has the type "
		                      "\"%s\".",
		                      name, value->ToString(), StringUtil::Upper(type.ToString()));
	}
	int32_t p = DecimalType::GetWidth(decimal);
	int32_t s = DecimalType::GetScale(decimal);
	int32_t result_scale;
	int32_t result_precision;
	if (scale >= 0) {
		result_scale = MinValue(scale, s);
		result_precision = p - s + 1 + result_scale;
	} else {
		result_scale = 0;
		// 64-bit: 1 - INT32_MIN does not fit an int32_t
		result_precision = int32_t(MinValue<int64_t>(MaxValue<int64_t>(p - s + 1, 1 - int64_t(scale)), 39));
	}
	if (result_precision > 38) {
		// Spark raises DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION when the call runs
		result_precision = 38;
	}
	if (type.id() != LogicalTypeId::DECIMAL) {
		value = SparkCast(b, std::move(value), decimal);
	}
	auto wide = b.Cast(std::move(value), LogicalType::DECIMAL(38, uint8_t(s)));
	auto wide_type = LogicalType::DECIMAL(38, uint8_t(s));
	auto out_type = LogicalType::DECIMAL(38, uint8_t(result_scale));
	ScalarFunction function(Identifier(CEIL ? "spark_ceil_scale" : "spark_floor_scale"),
	                        {wide_type, LogicalType::INTEGER, LogicalType::INTEGER, LogicalType::INTEGER}, out_type,
	                        FloorCeilScaleFunction<CEIL>);
	vector<ExprP> children;
	children.push_back(std::move(wide));
	children.push_back(b.Constant(Value::INTEGER(scale)));
	children.push_back(b.Constant(Value::INTEGER(s)));
	children.push_back(b.Constant(Value::INTEGER(result_precision)));
	auto call = b.Kernel(function, std::move(children));
	return b.Cast(std::move(call), LogicalType::DECIMAL(uint8_t(result_precision), uint8_t(result_scale)));
}

//! to_number(s, f) / try_to_number(s, f): Spark's result type is DECIMAL(p, s) from the format (ToNumberParser): p counts
//! the digits (0 / 9) of the format, s those after the decimal point (. / D); a NULL format gives DECIMAL(10, 0). The
//! format must be foldable.
template <bool TRY>
ExprP BindToNumber(FunctionBindExpressionInput &input) {
	const char *name = TRY ? "try_to_number" : "to_number";
	CheckArgs(input, name, 2, 2);
	Builder b(input.context);
	auto text = Arg(input, 0);
	auto format = Arg(input, 1);
	Value format_value;
	if (!format->IsFoldable() || !ExpressionExecutor::TryEvaluateScalar(input.context, *format, format_value)) {
		throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"%s(%s, %s)\" due to data type "
		                      "mismatch: the input `format` should be a foldable \"STRING\" expression; however, got "
		                      "\"%s\".",
		                      name, text->ToString(), format->ToString(), format->ToString());
	}
	int32_t precision = 10;
	int32_t scale = 0;
	if (!format_value.IsNull()) {
		CheckSparkNumberFormat(format_value.ToString());
		precision = 0;
		bool after_point = false;
		for (auto c : StringUtil::Upper(format_value.ToString())) {
			if (c == '0' || c == '9') {
				precision++;
				scale += after_point ? 1 : 0;
			} else if (c == '.' || c == 'D') {
				after_point = true;
			}
		}
		// an invalid format is the kernel's error; Spark raises DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION for more than
		// 38 digits when the call runs
		precision = MinValue(MaxValue(precision, 1), 38);
		scale = MinValue(scale, precision);
	}
	auto parsed = b.Spark(TRY ? "try_to_number_impl" : "to_number_impl", std::move(text), std::move(format));
	return b.Cast(std::move(parsed), LogicalType::DECIMAL(uint8_t(precision), uint8_t(scale)));
}

//! percentile_disc_pick(values, p, legacy): Spark's PercentileDisc over the sorted non-NULL values of a group (the
//! grammar passes list(x ORDER BY x) FILTER (WHERE x IS NOT NULL)): the element at max(ceil(n * p), 1) - 1 with the
//! product an IEEE double (100 * 0.07 = 7.000000000000001 picks the 8th), or at floor((n - 1) * p) under
//! spark.sql.legacy.percentileDiscCalculation; NULL for no values; p is one fraction or an array of them
void PercentileDiscPickKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &values = args.data[0];
	auto &fractions = args.data[1];
	bool legacy = args.data[2].GetValue(0).GetValue<bool>();
	bool many = fractions.GetType().id() == LogicalTypeId::LIST;
	auto pick = [&](const Value &list, double p) {
		auto &children = ListValue::GetChildren(list);
		idx_t n = children.size();
		idx_t index;
		if (legacy) {
			index = idx_t(std::floor(double(n - 1) * p));
		} else {
			auto ceiled = std::ceil(double(n) * p);
			index = idx_t(MaxValue<double>(ceiled, 1)) - 1;
		}
		return children[MinValue<idx_t>(index, n - 1)];
	};
	for (idx_t row = 0; row < args.size(); row++) {
		auto list = values.GetValue(row);
		auto fraction = fractions.GetValue(row);
		if (list.IsNull() || ListValue::GetChildren(list).empty() || fraction.IsNull()) {
			result.SetValue(row, Value(result.GetType()));
			continue;
		}
		if (!many) {
			result.SetValue(row, pick(list, fraction.GetValue<double>()).DefaultCastAs(result.GetType()));
			continue;
		}
		vector<Value> picked;
		for (auto &p : ListValue::GetChildren(fraction)) {
			picked.push_back(p.IsNull() ? Value(ListType::GetChildType(result.GetType()))
			                            : pick(list, p.GetValue<double>()));
		}
		result.SetValue(row, Value::LIST(ListType::GetChildType(result.GetType()), std::move(picked)));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

ExprP BindPercentileDiscPick(FunctionBindExpressionInput &input) {
	CheckArgs(input, "percentile_disc", 2, 2);
	Builder b(input.context);
	auto values = Arg(input, 0);
	auto fractions = Arg(input, 1);
	auto list_type = values->GetReturnType();
	if (list_type.id() != LogicalTypeId::LIST) {
		throw InternalException("percentile_disc_pick: the values are not a list");
	}
	auto element = ListType::GetChildType(list_type);
	bool many = fractions->GetReturnType().id() == LogicalTypeId::LIST;
	// Spark checks the percentage when the query is analyzed: a constant, not NULL, each fraction in [0, 1]
	if (!fractions->IsFoldable()) {
		throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"percentile_disc\" due to data "
		                      "type mismatch: the input percentage should be a foldable expression.");
	}
	auto fraction_value = ExpressionExecutor::EvaluateScalar(input.context, *fractions);
	if (fraction_value.IsNull()) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"percentile_disc\" due to data "
		                      "type mismatch: The percentage must not be null.");
	}
	vector<Value> checked;
	if (many) {
		checked = ListValue::GetChildren(fraction_value);
	} else {
		checked.push_back(fraction_value);
	}
	for (auto &fraction : checked) {
		double p = fraction.IsNull() ? -1 : fraction.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
		if (!(p >= 0 && p <= 1)) {
			throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"percentile_disc\" due to "
			                      "data type mismatch: The percentage must be between [0.0, 1.0], but got %s.",
			                      fraction.ToString());
		}
	}
	auto fraction_type = many ? LogicalType::LIST(LogicalType::DOUBLE) : LogicalType::DOUBLE;
	auto result_type = many ? LogicalType::LIST(element) : element;
	bool legacy = SparkConfBool(input.context, "spark.sql.legacy.percentileDiscCalculation");
	vector<ExprP> args;
	args.push_back(std::move(values));
	args.push_back(b.Cast(std::move(fractions), fraction_type));
	args.push_back(b.Constant(Value::BOOLEAN(legacy)));
	return b.Kernel(ScalarFunction(Identifier("spark_percentile_disc"), {list_type, fraction_type, LogicalType::BOOLEAN},
	                               result_type, PercentileDiscPickKernel),
	                std::move(args));
}

//! percentile_cont_pick(values, p): Spark's PercentileCont (Percentile.getPercentile) over the sorted non-NULL values
//! of a group: at position (n - 1) * p, (higher - position) * lower + (position - lower) * higher, in doubles; an
//! interval is its months (year-month) or microseconds (day-time) and the result is truncated back (toInt / toLong);
//! NULL for no values; p is one fraction or an array of them
void PercentileContPickKernel(DataChunk &args, ExpressionState &, Vector &result) {
	auto &values = args.data[0];
	auto &fractions = args.data[1];
	bool many = fractions.GetType().id() == LogicalTypeId::LIST;
	auto element_type = many ? ListType::GetChildType(result.GetType()) : result.GetType();
	bool year_month = element_type.id() == LogicalTypeId::INTERVAL && args.data[2].GetValue(0).GetValue<bool>();
	auto as_double = [&](const Value &v) {
		if (v.type().id() == LogicalTypeId::INTERVAL) {
			auto interval = IntervalValue::Get(v);
			return year_month ? double(interval.months)
			                  : double(interval.days) * double(Interval::MICROS_PER_DAY) + double(interval.micros);
		}
		return v.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
	};
	auto output = [&](double d) {
		if (element_type.id() != LogicalTypeId::INTERVAL) {
			return Value::DOUBLE(d);
		}
		interval_t interval {0, 0, 0};
		if (year_month) {
			interval.months = int32_t(d);
		} else {
			interval.micros = int64_t(d);
		}
		return Value::INTERVAL(interval);
	};
	auto pick = [&](const Value &list, double p) {
		auto &children = ListValue::GetChildren(list);
		double position = double(children.size() - 1) * p;
		auto lower = idx_t(std::floor(position)), higher = idx_t(std::ceil(position));
		double low = as_double(children[lower]);
		if (lower == higher) {
			return output(low);
		}
		double high = as_double(children[higher]);
		if (low == high) {
			return output(low);
		}
		return output((double(higher) - position) * low + (position - double(lower)) * high);
	};
	for (idx_t row = 0; row < args.size(); row++) {
		auto list = values.GetValue(row);
		auto fraction = fractions.GetValue(row);
		if (list.IsNull() || ListValue::GetChildren(list).empty() || fraction.IsNull()) {
			result.SetValue(row, Value(result.GetType()));
			continue;
		}
		if (!many) {
			result.SetValue(row, pick(list, fraction.GetValue<double>()));
			continue;
		}
		vector<Value> picked;
		for (auto &p : ListValue::GetChildren(fraction)) {
			picked.push_back(p.IsNull() ? Value(element_type) : pick(list, p.GetValue<double>()));
		}
		result.SetValue(row, Value::LIST(element_type, std::move(picked)));
	}
	if (args.AllConstant()) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

ExprP BindPercentileContPick(FunctionBindExpressionInput &input) {
	CheckArgs(input, "percentile_cont", 2, 2);
	Builder b(input.context);
	auto values = Arg(input, 0);
	auto fractions = Arg(input, 1);
	auto list_type = values->GetReturnType();
	if (list_type.id() != LogicalTypeId::LIST) {
		throw InternalException("percentile_cont_pick: the values are not a list");
	}
	auto element = ListType::GetChildType(list_type);
	int start = 0, end = 0;
	bool interval = SparkIntervalRange(element, start, end);
	if (!interval && !IsNumeric(Normalize(element)) && !IsNull(element)) {
		throw BinderException(
		    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"percentile_cont\" due to data "
		    "type mismatch: Parameter 1 requires the (\"NUMERIC\" or \"ANSI INTERVAL\") type, however "
		    "the argument has the type \"%s\".",
		    StringUtil::Upper(SparkTypeName(element)));
	}
	bool many = fractions->GetReturnType().id() == LogicalTypeId::LIST;
	if (!fractions->IsFoldable()) {
		throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"percentile_cont\" due to data "
		                      "type mismatch: the input percentage should be a foldable expression.");
	}
	auto fraction_value = ExpressionExecutor::EvaluateScalar(input.context, *fractions);
	if (fraction_value.IsNull()) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"percentile_cont\" due to data "
		                      "type mismatch: The percentage must not be null.");
	}
	vector<Value> checked;
	if (many) {
		checked = ListValue::GetChildren(fraction_value);
	} else {
		checked.push_back(fraction_value);
	}
	for (auto &fraction : checked) {
		double p = fraction.IsNull() ? -1 : fraction.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
		if (!(p >= 0 && p <= 1)) {
			throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"percentile_cont\" due to "
			                      "data type mismatch: The percentage must be between [0.0, 1.0], but got %s.",
			                      fraction.ToString());
		}
	}
	auto fraction_type = many ? LogicalType::LIST(LogicalType::DOUBLE) : LogicalType::DOUBLE;
	// the kernel computes a plain INTERVAL, reinterpreted as the input's interval range alias
	auto value_type = interval ? LogicalType::INTERVAL : LogicalType::DOUBLE;
	auto result_type = many ? LogicalType::LIST(value_type) : value_type;
	vector<ExprP> args;
	args.push_back(std::move(values));
	args.push_back(b.Cast(std::move(fractions), fraction_type));
	args.push_back(b.Constant(Value::BOOLEAN(interval && start < 2)));
	auto picked =
	    b.Kernel(ScalarFunction(Identifier("spark_percentile_cont"), {list_type, fraction_type, LogicalType::BOOLEAN},
	                            result_type, PercentileContPickKernel),
	             std::move(args));
	if (!interval) {
		return picked;
	}
	return BoundCastExpression::Create(std::move(picked), many ? LogicalType::LIST(element) : element,
	                                   BoundCastInfo(DefaultCasts::ReinterpretCast));
}

//! percentile_result(x): the result of percentile_disc, a DOUBLE for numbers like Spark's (intervals are unchanged)
ExprP BindPercentileResult(FunctionBindExpressionInput &input) {
	CheckArgs(input, "percentile_disc", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto type = Normalize(e->GetReturnType());
	// an interval range: the whole range of its family, like Spark's (interval year to month / day to second)
	auto family = [](const LogicalType &t, LogicalType &out) {
		int start, end;
		if (!SparkIntervalRange(t, start, end)) {
			return false;
		}
		out = start < 2 ? SparkIntervalType(0, 1) : SparkIntervalType(2, 5);
		return true;
	};
	LogicalType range;
	auto raw = e->GetReturnType();
	if (raw.id() == LogicalTypeId::LIST && family(ListType::GetChildType(raw), range)) {
		return BoundCastExpression::Create(std::move(e), LogicalType::LIST(range),
		                                   BoundCastInfo(DefaultCasts::ReinterpretCast));
	}
	if (family(raw, range)) {
		return BoundCastExpression::Create(std::move(e), range, BoundCastInfo(DefaultCasts::ReinterpretCast));
	}
	if (type.id() == LogicalTypeId::LIST) {
		// percentile_disc(array(p1, p2)): an array of results
		auto element = Normalize(ListType::GetChildType(type));
		if (element.IsNumeric() && element.id() != LogicalTypeId::DOUBLE) {
			return b.Cast(std::move(e), LogicalType::LIST(LogicalType::DOUBLE));
		}
		return e;
	}
	if (type.IsNumeric() && type.id() != LogicalTypeId::DOUBLE) {
		return b.Cast(std::move(e), LogicalType::DOUBLE);
	}
	return e;
}

//! shiftleft / shiftright / shiftrightunsigned(base, n): Spark's parameters are (INT or BIGINT, INT). A BIGINT stays a
//! BIGINT; any other number or a string converts to INT (Spark's implicit cast: 1.5D -> 1, 'a' -> NULL), so TINYINT and
//! SMALLINT give an INT
template <int KIND>
ExprP BindShift(FunctionBindExpressionInput &input) {
	static const char *const names[] = {"shiftleft", "shiftright", "shiftrightunsigned"};
	CheckArgs(input, names[KIND], 2, 2);
	Builder b(input.context);
	auto base = Arg(input, 0);
	auto shift = Arg(input, 1);
	auto convert = [&](ExprP e, bool allow_long, int position) {
		auto type = Normalize(e->GetReturnType());
		if (allow_long && type.id() == LogicalTypeId::BIGINT) {
			return e;
		}
		if (!(type.IsNumeric() || IsString(type) || IsNull(type))) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: Parameter %d requires the %s type, however the argument has the type "
			                      "\"%s\".",
			                      names[KIND], position, allow_long ? "(\"INT\" or \"BIGINT\")" : "\"INT\"",
			                      StringUtil::Upper(type.ToString()));
		}
		if (type.id() == LogicalTypeId::INTEGER) {
			return e;
		}
		return SparkCast(b, std::move(e), LogicalType::INTEGER);
	};
	base = convert(std::move(base), true, 1);
	shift = convert(std::move(shift), false, 2);
	return b.Spark(string(names[KIND]) + "_impl", std::move(base), std::move(shift));
}

//! Spark's TypeCoercion.findTightestCommonType (no string promotion, a decimal only when it holds the integer); false
//! when there is none
bool SparkTightestType(ClientContext &context, const LogicalType &a_p, const LogicalType &b_p, LogicalType &out) {
	auto a = Normalize(a_p), b = Normalize(b_p);
	if (a_p == b_p || IsNull(b)) {
		out = a_p;
		return true;
	}
	if (IsNull(a)) {
		out = b_p;
		return true;
	}
	int a_start, a_end, b_start, b_end;
	bool a_range = SparkIntervalRange(a_p, a_start, a_end), b_range = SparkIntervalRange(b_p, b_start, b_end);
	if (a_range || b_range || IsNtzType(a_p) || IsNtzType(b_p)) {
		if ((a_range && b_range && (a_start < 2) == (b_start < 2)) ||
		    (a.id() == LogicalTypeId::INTERVAL && b.id() == LogicalTypeId::INTERVAL && (!a_range || !b_range))) {
			// two ranges of one family, or a range and an INTERVAL of unknown range (which keeps the range)
			out = a_range && b_range ? SparkWiderType(context, a_p, b_p) : a_range ? a_p : b_p;
			return true;
		}
		if ((IsNtzType(a_p) || IsNtzType(b_p)) && IsDatetime(a) && IsDatetime(b)) {
			out = SparkWiderType(context, a_p, b_p);
			return true;
		}
		return false;
	}
	if (a == b) {
		out = a;
		return true;
	}
	if (IsNumeric(a) && IsNumeric(b)) {
		if (IsDecimal(a) || IsDecimal(b)) {
			auto &decimal = IsDecimal(a) ? a : b;
			auto &other = IsDecimal(a) ? b : a;
			if (!IsIntegral(other)) {
				return false;
			}
			auto needed = AsDecimalType(other);
			if (DecimalType::GetWidth(decimal) - DecimalType::GetScale(decimal) >= DecimalType::GetWidth(needed)) {
				out = decimal;
				return true;
			}
			return false;
		}
		if (IsIntegral(a) && IsIntegral(b)) {
			out = WiderIntegral(a, b);
			return true;
		}
		out = (a.id() == LogicalTypeId::DOUBLE || b.id() == LogicalTypeId::DOUBLE) ? LogicalType::DOUBLE
		                                                                          : LogicalType::FLOAT;
		return true;
	}
	if (IsDatetime(a) && IsDatetime(b)) {
		out = LogicalType::TIMESTAMP;
		return true;
	}
	if (a.id() == LogicalTypeId::LIST && b.id() == LogicalTypeId::LIST) {
		LogicalType child;
		if (!SparkTightestType(context, ListType::GetChildType(a), ListType::GetChildType(b), child)) {
			return false;
		}
		out = LogicalType::LIST(child);
		return true;
	}
	return false;
}

//! Validation only. Inspect original bound types, including interval ranges inside complex keys.
bool CanBindMembershipKey(ClientContext &context, const LogicalType &source, const LogicalType &lookup,
                          bool exact_fields = false) {
	if (source.id() == LogicalTypeId::LIST && lookup.id() == LogicalTypeId::LIST) {
		return CanBindMembershipKey(context, ListType::GetChildType(source), ListType::GetChildType(lookup), exact_fields);
	}
	if (source.id() == LogicalTypeId::STRUCT && lookup.id() == LogicalTypeId::STRUCT) {
		if (StructType::GetChildCount(source) != StructType::GetChildCount(lookup)) {
			return false;
		}
		auto sensitive = SparkConfBool(context, "spark.sql.caseSensitive");
		// In legacy mode fields must agree without widening, but field names use Spark's resolver at every depth.
		exact_fields = !AnsiEnabled(context);
		for (idx_t i = 0; i < StructType::GetChildCount(source); i++) {
			auto &a = StructType::GetChildName(source, i).GetIdentifierName();
			auto &b = StructType::GetChildName(lookup, i).GetIdentifierName();
			if ((sensitive ? a != b : !SparkFieldEqualsIgnoreCase(a, b)) ||
			    !CanBindMembershipKey(context, StructType::GetChildType(source, i), StructType::GetChildType(lookup, i),
			                          exact_fields)) {
				return false;
			}
		}
		return true;
	}
	if (exact_fields) {
		return source == lookup;
	}
	if (source.id() == LogicalTypeId::INTERVAL || lookup.id() == LogicalTypeId::INTERVAL) {
		return source == lookup || IsNull(source) || IsNull(lookup);
	}
	LogicalType unused;
	return SetOpWiderType(source, lookup, false, unused, false) != SetOpWiden::NONE;
}

//! The common decimal has at most 38 digits. In legacy mode a cast that can overflow to NULL is not
//! an implicit cast of a map's keys. The nullable lookup itself is not subject to that constraint.
bool LegacyMembershipKeyCanOverflow(const LogicalType &source, const LogicalType &lookup) {
	if ((!IsIntegral(source) && !IsDecimal(source)) || !IsDecimal(lookup)) {
		return false;
	}
	// Catalyst's canNullSafeCastToDecimal uses DecimalType.forType for an integral source, not the key's value.
	auto decimal = AsDecimalType(source);
	return DecimalType::GetWidth(decimal) - DecimalType::GetScale(decimal) + DecimalType::GetScale(lookup) > 38;
}

//! MapContainsKey checks findWiderTypeWithoutStringPromotionForTwo even under ANSI.
//! GetMapValue (the subscript) and ElementAt have different input type rules.
ExprP BindMapContainsKey(FunctionBindExpressionInput &input) {
	CheckArgs(input, "map_contains_key", 2, 2);
	Builder b(input.context);
	auto map = Arg(input, 0);
	auto key = Arg(input, 1);
	if (InStrictDialect(input.context)) {
		auto &type = map->GetReturnType();
		auto &lookup = key->GetReturnType();
		if (IsNull(lookup)) {
			throw BinderException("[DATATYPE_MISMATCH.NULL_TYPE] Null typed values cannot be used as arguments of "
			                      "`map_contains_key`.");
		}
		if (type.id() != LogicalTypeId::MAP || !CanBindMembershipKey(input.context, MapType::KeyType(type), lookup) ||
		    (!AnsiEnabled(input.context) && LegacyMembershipKeyCanOverflow(MapType::KeyType(type), lookup))) {
			throw BinderException("[DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES] map_contains_key expects a map and a "
			                      "compatible key, but got %s and %s.", SparkTypeName(type), SparkTypeName(lookup));
		}
	}
	// Spark: ArrayContains(MapKeys(map), key) over W = findWiderTypeWithoutStringPromotionForTwo(key type, lookup
	// type). The map's keys and the lookup are cast to W (INT keys looked up with a FLOAT become FLOATs and can
	// collide; under ANSI a key that does not fit W is NUMERIC_VALUE_OUT_OF_RANGE, raised before the lookup's own
	// cast). The map is evaluated first: a NULL map is NULL without evaluating the lookup.
	auto &map_type = map->GetReturnType();
	auto lookup_type = Normalize(key->GetReturnType());
	LogicalType wider;
	if (map_type.id() == LogicalTypeId::MAP && !IsNull(lookup_type) &&
	    SparkDefaultCoercion().WiderTypeWithoutStringPromotionForTwo(MapType::KeyType(map_type), lookup_type, wider) ==
	        CoercionResult::FOUND &&
	    !TypeVisitor::Contains(wider, LogicalTypeId::INTERVAL)) {
		bool ansi = AnsiEnabled(input.context);
		auto cast = [&](ExprP e, const LogicalType &target) {
			if (e->GetReturnType() == target) {
				return e;
			}
			return ansi ? AnsiCastValue(b, std::move(e), target) : SparkCast(b, std::move(e), target);
		};
		Value constant;
		if (key->IsFoldable() && !ContainsSubquery(*key) &&
		    ExpressionExecutor::TryEvaluateScalar(input.context, *key, constant) && constant.IsNull()) {
			// NullPropagation: a NULL lookup folds the call to NULL (the map's cast never runs)
			return b.NullOf(LogicalType::BOOLEAN);
		}
		// a map that is volatile only through a rand() comparison Spark's OptimizeRand decides (if(rand() >= 0, m,
		// NULL) is m) can be evaluated twice
		bool guard = !VolatileAfterOptimizeRand(input.context, *map) && !ContainsSubquery(*map);
		bool key_copy = !key->IsVolatile() && !ContainsSubquery(*key);
		ExprP map_copy = guard ? map->Copy() : nullptr;
		bool foldable_map = map->IsFoldable() && !ContainsSubquery(*map);
		auto keys = cast(b.Call("map_keys", std::move(map)), LogicalType::LIST(wider));
		if (foldable_map) {
			try {
				auto folded_keys = ExpressionExecutor::EvaluateScalar(input.context, *keys);
				keys = make_uniq<BoundConstantExpression>(std::move(folded_keys));
			} catch (std::exception &ex) {
				ErrorData error(ex);
				auto type = error.Type();
				if (type != ExceptionType::INVALID_INPUT && type != ExceptionType::CONVERSION &&
				    type != ExceptionType::OUT_OF_RANGE) {
					throw;
				}
				// a constant map whose keys do not fit W fails for every row, before the lookup is evaluated: keep
				// the lookup a single reference (a shared copy would be computed first) and let list_contains raise
				// the keys' error
				guard = key_copy = false;
			}
		}
		ExprP lookup_copy = key_copy ? key->Copy() : nullptr;
		ExprP found = b.Call("list_contains", std::move(keys), cast(std::move(key), wider));
		if (key_copy) {
			// a NULL lookup is NULL also for an empty map (DuckDB's list_contains: false); the lookup is read again only
			// where nothing was found, after its first evaluation succeeded
			auto miss = b.Compare(ExpressionType::COMPARE_EQUAL, found->Copy(), b.Constant(Value::BOOLEAN(false)));
			auto null_lookup = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(miss),
			                                                         b.IsNull(std::move(lookup_copy)));
			found = b.Case(std::move(null_lookup), b.NullOf(LogicalType::BOOLEAN), std::move(found));
		}
		if (!guard) {
			return found;
		}
		return b.Case(b.IsNull(std::move(map_copy)), b.NullOf(LogicalType::BOOLEAN), std::move(found));
	}
	return b.Call("map_contains", std::move(map), std::move(key));
}

//! array_remove / array_position / array_append / array_prepend / array_insert(a, .., v): Spark casts the array and the
//! value to the tightest common type of the element
//! and the value (array_remove(array(1), 1L) is array<bigint>); without one Spark's analysis error
//! ARRAY_FUNCTION_DIFF_TYPES (spark_strict; the lenient dialect leaves the arguments as they are). elem_array(a, v) is
//! the array, elem_value(v, a) the value.
template <bool ARRAY>
ExprP BindArrayElementArg(FunctionBindExpressionInput &input) {
	CheckArgs(input, ARRAY ? "elem_array" : "elem_value", 2, 2);
	Builder b(input.context);
	auto e = Arg(input, 0);
	auto array_type = ARRAY ? e->GetReturnType() : ArgType(input, 1);
	auto value_type = ARRAY ? ArgType(input, 1) : e->GetReturnType();
	if (Normalize(array_type).id() != LogicalTypeId::LIST) {
		return e;
	}
	auto element = ListType::GetChildType(array_type);
	LogicalType common;
	if (!SparkTightestType(input.context, element, value_type, common)) {
		if (InStrictDialect(input.context)) {
			throw BinderException("[DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES] Cannot resolve the array function due "
			                      "to data type mismatch: Input to the function should have been \"ARRAY\" followed by a "
			                      "value with same element type, but it's [\"ARRAY<%s>\", \"%s\"].",
			                      StringUtil::Upper(SparkTypeName(element)), StringUtil::Upper(SparkTypeName(value_type)));
		}
		return e;
	}
	auto target = ARRAY ? LogicalType::LIST(common) : common;
	if (e->GetReturnType() == target || IsNull(Normalize(target)) || IsNull(Normalize(common))) {
		return e;
	}
	return SparkCast(b, std::move(e), target);
}

//! nanvl_impl(a, b): Spark's NaNvl. Each argument is implicitly cast to TypeCollection(DoubleType, FloatType) (numbers
//! and strings convert; booleans, datetimes, binary data, intervals and nested types are UNEXPECTED_INPUT_TYPE in
//! spark_strict); the value is coalesce(nanvl_left(a), {'v': b}).v, so that `b` is
//! only evaluated where `a` is NaN. The result has the left operand's type after the casts: FLOAT when `a` is a FLOAT
//! and `b` a FLOAT or a NULL (FunctionArgumentConversion casts a NULL `b` to `a`'s type), DOUBLE otherwise.
ExprP BindNanvl(FunctionBindExpressionInput &input) {
	CheckArgs(input, "nanvl", 2, 2);
	Builder b(input.context);
	auto a_class = ClassifySparkType(ArgType(input, 0)), b_class = ClassifySparkType(ArgType(input, 1));
	for (idx_t i = 0; i < 2; i++) {
		auto c = i == 0 ? a_class : b_class;
		if (InStrictDialect(input.context) && !spark::IsSparkNumeric(c) && c != SparkTypeClass::STRING &&
		    c != SparkTypeClass::NULL_TYPE) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"nanvl\" due to data type "
			                      "mismatch: Parameter %llu requires the (\"DOUBLE\" or \"FLOAT\") type, however the "
			                      "argument has the type \"%s\".",
			                      (unsigned long long)i + 1, StringUtil::Upper(SparkTypeName(ArgType(input, i))));
		}
	}
	auto left = b.Spark("nanvl_left", b.Spark("as_double", Arg(input, 0)));
	auto right = b.Spark("as_double", Arg(input, 1));
	right->SetAlias(Identifier("v"));
	vector<ExprP> fields;
	fields.push_back(std::move(right));
	auto packed = b.Call("struct_pack", std::move(fields));
	auto coalesce = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, left->GetReturnType());
	coalesce->GetChildrenMutable().push_back(std::move(left));
	coalesce->GetChildrenMutable().push_back(b.Cast(std::move(packed), coalesce->GetReturnType()));
	auto result = b.Call("struct_extract", std::move(coalesce), b.Constant(Value("v")));
	if (a_class == SparkTypeClass::FLOAT && (b_class == SparkTypeClass::FLOAT || b_class == SparkTypeClass::NULL_TYPE)) {
		return b.Cast(std::move(result), LogicalType::FLOAT);
	}
	return result;
}

//! array_widen(x, other, 'function'): the array x cast to an array of the tightest common element type of x and
//! other (BinaryArrayExpressionWithImplicitCast of array_union / array_intersect / array_except / arrays_overlap,
//! TypeCoercion.findTightestCommonType in both modes); without one spark_strict raises BINARY_ARRAY_DIFF_TYPES and the
//! lenient dialect keeps x
//! Cast.forceNullable for numeric key types: a cast that can overflow (to a decimal without room for the value)
bool SparkCastForcesNull(const LogicalType &from_p, const LogicalType &to_p) {
	auto from = Normalize(from_p), to = Normalize(to_p);
	if (from == to) {
		return false;
	}
	auto integral_digits = [](const LogicalType &type) -> int64_t {
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
			return 3;
		case LogicalTypeId::SMALLINT:
			return 5;
		case LogicalTypeId::INTEGER:
			return 10;
		case LogicalTypeId::BIGINT:
			return 20;
		case LogicalTypeId::DECIMAL:
			return DecimalType::GetWidth(type) - DecimalType::GetScale(type);
		default:
			return -1;
		}
	};
	if (IsDecimal(to)) {
		auto digits = integral_digits(from);
		if (IsFloating(from) || digits < 0) {
			return IsNumeric(from);
		}
		auto room = int64_t(DecimalType::GetWidth(to)) - DecimalType::GetScale(to);
		return digits > room || (IsDecimal(from) && DecimalType::GetScale(from) > DecimalType::GetScale(to));
	}
	return IsFloating(from) && IsIntegral(to);
}

//! map_zip_keys(keys1, keys2): list_concat of the two maps' keys (map_zip_with). Spark's TypeCoercion casts both key
//! types to findWiderTypeForTwo unless a cast can overflow (Cast.forceNullable); MapZipWith then requires equal key
//! types: MAP_ZIP_WITH_DIFF_TYPES
ExprP BindMapZipKeys(FunctionBindExpressionInput &input) {
	CheckArgs(input, "map_zip_keys", 2, 2);
	Builder b(input.context);
	auto left = input.children[0]->GetReturnType(), right = input.children[1]->GetReturnType();
	if (left.id() == LogicalTypeId::LIST && right.id() == LogicalTypeId::LIST) {
		auto &l = ListType::GetChildType(left), &r = ListType::GetChildType(right);
		LogicalType wider;
		if (!IsNull(Normalize(l)) && !IsNull(Normalize(r)) && Normalize(l) != Normalize(r)) {
			auto found = SparkDefaultCoercion().WiderTypeForTwo(l, r, wider);
			if (found == CoercionResult::NONE ||
			    (found != CoercionResult::UNKNOWN && (SparkCastForcesNull(l, wider) || SparkCastForcesNull(r, wider)))) {
				throw BinderException("[DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES] Cannot resolve \"map_zip_with\" due "
				                      "to data type mismatch: Input to the `map_zip_with` should have been two maps "
				                      "with compatible key types, but it's [\"%s\", \"%s\"].",
				                      StringUtil::Upper(SparkTypeName(l)), StringUtil::Upper(SparkTypeName(r)));
			}
		}
	}
	return b.Call("list_concat", Arg(input, 0), Arg(input, 1));
}

ExprP BindArrayWiden(FunctionBindExpressionInput &input) {
	CheckArgs(input, "array_widen", 3, 3);
	auto x = Arg(input, 0);
	auto xt = x->GetReturnType(), ot = ArgType(input, 1);
	if (xt.id() != LogicalTypeId::LIST || ot.id() != LogicalTypeId::LIST) {
		return x;
	}
	LogicalType element;
	auto r = SparkDefaultCoercion().TightestCommonType(ListType::GetChildType(xt), ListType::GetChildType(ot), element);
	if (r == CoercionResult::NONE) {
		// the lenient dialect also refuses structs without a common type (DuckDB would unify them by name, leaving
		// fields NULL)
		bool structs = TypeVisitor::Contains(xt, LogicalTypeId::STRUCT) && TypeVisitor::Contains(ot, LogicalTypeId::STRUCT);
		if (InStrictDialect(input.context) || structs) {
			auto function = ExpressionExecutor::EvaluateScalar(input.context, *input.children[2]).ToString();
			throw BinderException("[DATATYPE_MISMATCH.BINARY_ARRAY_DIFF_TYPES] Cannot resolve \"%s\" due to data type "
			                      "mismatch: Input to function `%s` should have been two \"ARRAY\" with same element "
			                      "type, but it's [\"%s\", \"%s\"].",
			                      function, function, StringUtil::Upper(SparkTypeName(xt)),
			                      StringUtil::Upper(SparkTypeName(ot)));
		}
		return x;
	}
	if (r == CoercionResult::UNKNOWN || ClassifySparkType(element) == SparkTypeClass::NULL_TYPE) {
		return x;
	}
	auto target = LogicalType::LIST(element);
	if (xt == target) {
		return x;
	}
	Builder b(input.context);
	return SparkCast(b, std::move(x), target);
}

//! unname_struct(x): a struct as an unnamed row of its fields (NULL stays NULL), so that its cast to another struct
//! type is by position: ArrayAggregate reinterprets the merge lambda's result under the accumulator's field names
//! (the grammar wraps aggregate / reduce's merge lambda body); any other value unchanged
ExprP BindUnnameStruct(FunctionBindExpressionInput &input) {
	CheckArgs(input, "unname_struct", 1, 1);
	Builder b(input.context);
	auto x = Arg(input, 0);
	auto type = x->GetReturnType();
	if (type.id() != LogicalTypeId::STRUCT || StructType::IsUnnamed(type)) {
		return x;
	}
	// one cast to the unnamed struct of the same field types: DuckDB casts an unnamed struct by position, and the
	// value is evaluated once (also a volatile one)
	child_list_t<LogicalType> fields;
	for (idx_t i = 0; i < StructType::GetChildCount(type); i++) {
		fields.emplace_back("", StructType::GetChildType(type, i));
	}
	return b.Cast(std::move(x), LogicalType::STRUCT(std::move(fields)));
}

//! strict_no_interval(x, 'function', position, 'SUBCLASS'): x unchanged; spark_strict raises
//! DATATYPE_MISMATCH.SUBCLASS for an ANSI interval or a CalendarInterval, which Spark never casts implicitly to the
//! numeric or string-only parameter at that position (the macros of these functions would convert it)
ExprP BindStrictNoInterval(FunctionBindExpressionInput &input) {
	CheckArgs(input, "strict_no_interval", 4, 4);
	auto &type = input.children[0]->GetReturnType();
	if (InStrictDialect(input.context) && type.id() == LogicalTypeId::INTERVAL) {
		auto function = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
		auto position = ExpressionExecutor::EvaluateScalar(input.context, *input.children[2]).GetValue<int64_t>();
		auto subclass = ExpressionExecutor::EvaluateScalar(input.context, *input.children[3]).ToString();
		throw BinderException("[DATATYPE_MISMATCH.%s] Cannot resolve \"%s\" due to data type mismatch: Parameter %lld "
		                      "does not accept the \"%s\" type.",
		                      subclass, function, (long long)position + 1, StringUtil::Upper(SparkTypeName(type)));
	}
	return Arg(input, 0);
}

//! overlay_replace(replace, input): the replacement as overlay() concatenates it; spark_strict: Overlay's input and
//! replacement must both be strings or both binaries (DATA_DIFF_TYPES)
ExprP BindOverlayReplace(FunctionBindExpressionInput &input) {
	CheckArgs(input, "overlay_replace", 2, 2);
	Builder b(input.context);
	auto replace = Normalize(input.children[0]->GetReturnType());
	auto source = Normalize(input.children[1]->GetReturnType());
	if (InStrictDialect(input.context) && ((replace.id() == LogicalTypeId::BLOB && IsString(source)) ||
	                                       (source.id() == LogicalTypeId::BLOB && IsString(replace)))) {
		throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"overlay\" due to data type "
		                      "mismatch: Input to `overlay` should all be the same type, but it's (\"%s\" or \"%s\").",
		                      StringUtil::Upper(SparkTypeName(source)), StringUtil::Upper(SparkTypeName(replace)));
	}
	return b.Spark("as_text_or_binary", Arg(input, 0));
}

//! regexp_extract_index(s, p, i): DuckDB's regexp_extract for a constant group index, the per-row kernel otherwise
//! (Spark's idx can be a column)
ExprP BindRegexpExtractIndex(FunctionBindExpressionInput &input) {
	CheckArgs(input, "regexp_extract_index", 3, 3);
	Builder b(input.context);
	if (input.children[2]->IsFoldable()) {
		auto index = b.Cast(input.children[2]->Copy(), LogicalType::INTEGER);
		Value folded;
		// DuckDB's regexp_extract takes a group 0-9 and rejects others while binding; Spark checks the group index
		// against the pattern when the query runs (REGEX_GROUP_INDEX): the row kernel does
		// a constant index whose cast fails (ANSI 'a', 4294967297L) fails when the query runs, as in Spark
		// (RegExpExtract does not evaluate its index during analysis): the row kernel casts it there
		bool constant = index->IsFoldable() && ExpressionExecutor::TryEvaluateScalar(input.context, *index, folded);
		bool group_0_9 =
		    constant && (folded.IsNull() || (folded.GetValue<int32_t>() >= 0 && folded.GetValue<int32_t>() <= 9));
		if (!index->IsFoldable() || group_0_9) {
			vector<ExprP> args;
			args.push_back(Arg(input, 0));
			args.push_back(Arg(input, 1));
			args.push_back(std::move(index));
			return b.Call("regexp_extract", std::move(args));
		}
	}
	vector<ExprP> args;
	args.push_back(b.Cast(Arg(input, 0), LogicalType::VARCHAR));
	args.push_back(b.Cast(Arg(input, 1), LogicalType::VARCHAR));
	args.push_back(b.Cast(Arg(input, 2), LogicalType::BIGINT));
	return b.Spark("regexp_extract_row", std::move(args));
}

//! percentile_accuracy(p, accuracy): the percentage (or array of percentages) as Spark's QuantileSummaries.query
//! answers it at relativeError = 1 / accuracy: p <= relativeError is the minimum, p >= 1 - relativeError the maximum
//! (exact whatever the partitioning); other percentages are left to the exact quantile
ExprP BindPercentileAccuracy(FunctionBindExpressionInput &input) {
	CheckArgs(input, "percentile_accuracy", 2, 2);
	Value percentages, accuracy;
	if (!input.children[0]->IsFoldable() || !input.children[1]->IsFoldable() ||
	    !ExpressionExecutor::TryEvaluateScalar(input.context, *input.children[0], percentages) ||
	    !ExpressionExecutor::TryEvaluateScalar(input.context, *input.children[1], accuracy) || percentages.IsNull() ||
	    accuracy.IsNull()) {
		return Arg(input, 0);
	}
	auto as_long = accuracy.DefaultTryCastAs(LogicalType::BIGINT);
	if (!as_long || as_long->GetValue<int64_t>() <= 0) {
		return Arg(input, 0);
	}
	double relative_error = 1.0 / double(as_long->GetValue<int64_t>());
	// a percentage outside [0, 1] is left to the range check (VALUE_OUT_OF_RANGE)
	auto in_range = [](const Value &p) {
		auto as_double = p.IsNull() ? optional<Value>() : p.DefaultTryCastAs(LogicalType::DOUBLE);
		return !as_double || (as_double->GetValue<double>() >= 0 && as_double->GetValue<double>() <= 1);
	};
	if (input.children[0]->GetReturnType().id() == LogicalTypeId::LIST) {
		for (auto &p : ListValue::GetChildren(percentages)) {
			if (!in_range(p)) {
				return Arg(input, 0);
			}
		}
	} else if (!in_range(percentages)) {
		return Arg(input, 0);
	}
	auto adjust = [&](const Value &p) {
		if (p.IsNull()) {
			return p;
		}
		auto as_double = p.DefaultTryCastAs(LogicalType::DOUBLE);
		if (!as_double) {
			return p;
		}
		auto d = as_double->GetValue<double>();
		if (d <= relative_error) {
			return Value(0).DefaultCastAs(p.type());
		}
		if (d >= 1 - relative_error) {
			return Value(1).DefaultCastAs(p.type());
		}
		return p;
	};
	auto type = input.children[0]->GetReturnType();
	if (type.id() == LogicalTypeId::LIST) {
		vector<Value> adjusted;
		for (auto &p : ListValue::GetChildren(percentages)) {
			adjusted.push_back(adjust(p));
		}
		return make_uniq<BoundConstantExpression>(Value::LIST(ListType::GetChildType(type), std::move(adjusted)));
	}
	if (type.IsNumeric()) {
		return make_uniq<BoundConstantExpression>(adjust(percentages));
	}
	return Arg(input, 0);
}

//! non_foldable_error(x, message): spark_strict's error for an argument Spark requires to be foldable, raised when the
//! argument is bound (after the FROM clause, whose errors Spark's analyzer reports first)
ExprP BindNonFoldableError(FunctionBindExpressionInput &input) {
	CheckArgs(input, "non_foldable_error", 2, 3);
	auto message = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).ToString();
	if (input.children.size() == 3) {
		// Spark's checkInputDataTypes checks the argument's type (the slot's check_arg) before its foldability
		vector<ExprP> check;
		check.push_back(std::move(input.children[0]));
		check.push_back(std::move(input.children[2]));
		FunctionBindExpressionInput check_input(input.context, input.bound_function, input.bind_data, check);
		BindCheckArg(check_input);
	}
	throw BinderException(message);
}

//! stack_count_error(n): a row count of stack() that is not foldable: Spark's UNEXPECTED_INPUT_TYPE when it is not an
//! INT (checked first), else NON_FOLDABLE_INPUT
ExprP BindStackCountError(FunctionBindExpressionInput &input) {
	CheckArgs(input, "stack_count_error", 1, 100000);
	auto type = ArgType(input, 0);
	if (type.id() != LogicalTypeId::INTEGER && type.id() != LogicalTypeId::INTEGER_LITERAL) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"stack\" due to data type "
		                      "mismatch: Parameter 1 requires the \"INT\" type, however \"%s\" has the type \"%s\".",
		                      input.children[0]->ToString(), StringUtil::Upper(SparkTypeName(type)));
	}
	throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"stack\" due to data type "
	                      "mismatch: the input n should be a foldable \"INT\" expression; however, got \"%s\".",
	                      input.children[0]->ToString());
}

//! range_bound(v, parameter): an argument of the range() table function as Range's constructor reads it
//! (Range.castAndEval: Spark's implicit cast to BIGINT, which truncates a fraction); spark_strict rejects a NULL and a
//! type without that cast (a boolean, a date, ...) as Spark does
ExprP BindRangeBound(FunctionBindExpressionInput &input) {
	CheckArgs(input, "range_bound", 2, 2);
	Builder b(input.context);
	auto type = ArgType(input, 0);
	auto parameter = ExpressionExecutor::EvaluateScalar(input.context, *input.children[1]).GetValue<int64_t>();
	auto reject = [&]() {
		throw BinderException("[UNEXPECTED_INPUT_TYPE] Parameter %lld of function `range` requires the \"BIGINT\" type, "
		                      "however \"%s\" has the type \"%s\".",
		                      (long long)parameter, input.children[0]->ToString(),
		                      IsNull(type) ? "VOID" : StringUtil::Upper(SparkTypeName(type)));
	};
	if (InStrictDialect(input.context) && IsString(type) && !AnsiEnabled(input.context) &&
	    input.children[0]->IsFoldable()) {
		// Range.castAndEval: the string cast to BIGINT and evaluated; a value that is not a number is NULL, which
		// Spark reports as the wrong input type (under ANSI the cast itself raises)
		Builder cast_builder(input.context);
		Value value;
		auto cast = SparkImplicitCast(cast_builder, input.children[0]->Copy(), LogicalType::BIGINT);
		if (ExpressionExecutor::TryEvaluateScalar(input.context, *cast, value) && value.IsNull()) {
			reject();
		}
	}
	if (InStrictDialect(input.context) && !IsNumeric(Normalize(type)) && !IsString(type) &&
	    type.id() != LogicalTypeId::INTEGER_LITERAL) {
		throw BinderException("[UNEXPECTED_INPUT_TYPE] Parameter %lld of function `range` requires the \"BIGINT\" type, "
		                      "however \"%s\" has the type \"%s\".",
		                      (long long)parameter, input.children[0]->ToString(),
		                      IsNull(type) ? "VOID" : StringUtil::Upper(SparkTypeName(type)));
	}
	if (parameter == 3 && input.children[0]->IsFoldable() && !input.children[0]->HasParameter()) {
		// Range's constructor requires a step other than 0 (require(step != 0)): the call fails when the query is analyzed
		Builder cast_builder(input.context);
		Value step;
		auto cast = SparkImplicitCast(cast_builder, input.children[0]->Copy(), LogicalType::BIGINT);
		if (ExpressionExecutor::TryEvaluateScalar(input.context, *cast, step) && !step.IsNull() &&
		    step.GetValue<int64_t>() == 0) {
			throw BinderException("[FAILED_FUNCTION_CALL] Failed preparing of the function `range` for call. Please, "
			                      "double check function's arguments.");
		}
	}
	if (!IsNumeric(Normalize(type)) && !IsString(type)) {
		// Spark has no implicit cast to BIGINT for these (spark_strict rejected them above); the lenient dialect keeps
		// DuckDB's cast (a TIMESTAMP is not read as billions of epoch seconds)
		return b.Cast(Arg(input, 0), LogicalType::BIGINT);
	}
	return SparkImplicitCast(b, Arg(input, 0), LogicalType::BIGINT);
}

//! merge_type_check(list_reduce(a, m, z), z, name): the reduction unchanged; Spark's ArrayAggregate
//! requires the merge lambda's type to equal the zero's (DataType.equalsStructurally, ignoring nullability) and raises
//! UNEXPECTED_INPUT_TYPE otherwise. list_reduce types its result as the wider of the two, so a result type other than
//! the zero's means the merge type differs. Both dialects: atomic types by Spark name, nested types structurally (by
//! position, field names ignored; an untyped NULL element or field adapts), so a struct merge of other field types
//! does not reach list_reduce's cast.
ExprP BindMergeTypeCheck(FunctionBindExpressionInput &input) {
	CheckArgs(input, "merge_type_check", 3, 3);
	// (both dialects: a struct merge of other field types fails inside list_reduce otherwise)
	if (InSparkDialect(input.context)) {
		LogicalType result = input.children[0]->GetReturnType();
		auto &zero = input.children[1]->GetReturnType();
		// list_reduce casts the merge lambda to the common accumulator type; Spark compares the lambda's own type
		const Expression *reduce = input.children[0].get();
		while (BoundCastExpression::IsCast(*reduce)) {
			reduce = &BoundCastExpression::Child(reduce->Cast<BoundFunctionExpression>());
		}
		if (reduce->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &info = reduce->Cast<BoundFunctionExpression>().BindInfo();
			if (auto *lambda = dynamic_cast<const ListLambdaBindData *>(info.get())) {
				if (lambda->lambda_expr) {
					auto *body = lambda->lambda_expr.get();
					result = BoundCastExpression::IsCast(*body)
					             ? BoundCastExpression::Child(body->Cast<BoundFunctionExpression>()).GetReturnType()
					             : body->GetReturnType();
				}
			}
		}
		auto atomic = [](const LogicalType &type) {
			return !type.IsNested() && !IsNull(type) && type.id() != LogicalTypeId::UNKNOWN;
		};
		// equalsStructurally: nested types by position (field names ignored), atomic types by Spark name
		std::function<bool(const LogicalType &, const LogicalType &)> same = [&](const LogicalType &a,
		                                                                         const LogicalType &b) {
			auto record = [](const LogicalType &t) {
				return t.id() == LogicalTypeId::STRUCT || t.id() == LogicalTypeId::TUPLE;
			};
			if (record(a) && record(b)) {
				auto &ac = StructType::GetChildTypes(a);
				auto &bc = StructType::GetChildTypes(b);
				if (ac.size() != bc.size()) {
					return false;
				}
				for (idx_t i = 0; i < ac.size(); i++) {
					if (!same(ac[i].second, bc[i].second)) {
						return false;
					}
				}
				return true;
			}
			if (a.id() == LogicalTypeId::LIST && b.id() == LogicalTypeId::LIST) {
				return same(ListType::GetChildType(a), ListType::GetChildType(b));
			}
			if (a.id() == LogicalTypeId::MAP && b.id() == LogicalTypeId::MAP) {
				return same(MapType::KeyType(a), MapType::KeyType(b)) && same(MapType::ValueType(a), MapType::ValueType(b));
			}
			if (IsNull(a) || IsNull(b) || a.id() == LogicalTypeId::UNKNOWN || b.id() == LogicalTypeId::UNKNOWN) {
				return true; // (an untyped NULL element / field adapts)
			}
			if (a.IsNested() || b.IsNested()) {
				return a.id() == b.id();
			}
			return SparkTypeName(a) == SparkTypeName(b);
		};
		bool void_zero = IsNull(zero) && atomic(result);
		bool nested = result.IsNested() && zero.IsNested();
		if (void_zero || (atomic(result) && atomic(zero) && SparkTypeName(result) != SparkTypeName(zero)) ||
		    (nested && !same(result, zero))) {
			auto function = ExpressionExecutor::EvaluateScalar(input.context, *input.children[2]).ToString();
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: Parameter 3 requires the \"%s\" type, however the merge function has the "
			                      "type \"%s\".",
			                      function, StringUtil::Upper(SparkTypeName(zero)),
			                      StringUtil::Upper(SparkTypeName(result)));
		}
	}
	return Arg(input, 0);
}

//! strict_interval_mix(v, lo, hi): v unchanged; spark_strict: width_bucket's value and bounds are numbers or ANSI
//! intervals of one family, an interval next to a number is DATA_DIFF_TYPES
ExprP BindStrictIntervalMix(FunctionBindExpressionInput &input) {
	CheckArgs(input, "strict_interval_mix", 3, 3);
	if (InStrictDialect(input.context)) {
		idx_t intervals = 0, year_month = 0, nulls = 0;
		for (auto &child : input.children) {
			auto &type = child->GetReturnType();
			int start, end;
			if (type.id() == LogicalTypeId::INTERVAL) {
				intervals++;
				year_month += SparkIntervalRange(type, start, end) && start < 2;
			} else if (IsNull(type)) {
				nulls++;
			}
		}
		if (intervals > 0 && (intervals + nulls < input.children.size() || (year_month > 0 && year_month < intervals))) {
			throw BinderException("[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Cannot resolve \"width_bucket\" due to data type "
			                      "mismatch: Input to the function should all be the same type.");
		}
	}
	return Arg(input, 0);
}

//! elem_interval_check(v, a): v unchanged; spark_strict: ARRAY_FUNCTION_DIFF_TYPES for an array of strings with an ANSI
//! interval or TIMESTAMP_NTZ value or the reverse (array_append / array_prepend / array_contains widen without string
//! promotion, while DuckDB's template deduction would promote the interval to a string, or under ANSI the strings to
//! TIMESTAMP_NTZ)
ExprP BindElemIntervalCheck(FunctionBindExpressionInput &input) {
	CheckArgs(input, "elem_interval_check", 2, 2);
	auto value_type = input.children[0]->GetReturnType(), array_type = input.children[1]->GetReturnType();
	if (InStrictDialect(input.context) && Normalize(array_type).id() == LogicalTypeId::LIST) {
		auto element = ListType::GetChildType(Normalize(array_type));
		int start, end;
		// a TIMESTAMP_NTZ with a string too: under ANSI DuckDB would convert the strings to TIMESTAMP_NTZ
		if ((IsString(Normalize(element)) && (SparkIntervalRange(value_type, start, end) || IsNtzType(value_type))) ||
		    (IsString(Normalize(value_type)) && (SparkIntervalRange(element, start, end) || IsNtzType(element)))) {
			throw BinderException("[DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES] Cannot resolve the array function due "
			                      "to data type mismatch: Input to the function should have been \"ARRAY\" followed by a "
			                      "value with same element type, but it's [\"ARRAY<%s>\", \"%s\"].",
			                      StringUtil::Upper(SparkTypeName(element)), StringUtil::Upper(SparkTypeName(value_type)));
		}
	}
	return Arg(input, 0);
}

//! try_cast: like cast, but numeric conversions that overflow are NULL (Spark's ANSI cast semantics)
//! TRY_CAST of one value: overflow and malformed input are NULL; nested values leaf by leaf
ExprP SparkTryCast(Builder &b, ExprP e, const LogicalType &target, bool ntz = false) {
	auto source = Normalize(e->GetReturnType());
	if ((StructType::IsStruct(source.id()) && StructType::IsStruct(target.id()) &&
	     StructType::GetChildCount(source) == StructType::GetChildCount(target)) ||
	    (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) ||
	    (source.id() == LogicalTypeId::MAP && target.id() == LogicalTypeId::MAP)) {
		return ConvertNested(b, std::move(e), target, [](Builder &b, ExprP leaf, const LogicalType &type, const string &) {
			return SparkTryCast(b, std::move(leaf), type);
		});
	}
	if (IsIntegral(target) && IsString(source)) {
		// TRY_CAST is an ANSI cast (Cast.canUseLegacyCastForTryCast only for strings into fractional and datetime
		// types): "1.5" is malformed
		return b.Kernel(StringToIntegralFunction(target, true), std::move(e));
	}
	if (IsIntegral(target) && target.id() != LogicalTypeId::BIGINT &&
	    (source.id() == LogicalTypeId::TIMESTAMP || source.id() == LogicalTypeId::TIMESTAMP_TZ)) {
		// the seconds overflow the narrower type: NULL (the CAST wraps)
		return b.Cast(SparkCast(b, std::move(e), LogicalType::BIGINT), target, true);
	}
	if (source.id() == LogicalTypeId::INTERVAL && (IsIntegral(target) || IsDecimal(target))) {
		return IntervalToNumber(b, std::move(e), target, false);
	}
	if (IsIntegral(target) && IsNumeric(source) && source != target) {
		if (!IsIntegral(source)) {
			e = b.Call("trunc", b.Cast(std::move(e), IsDecimal(source) ? source : LogicalType::DOUBLE));
		}
		return b.Cast(std::move(e), target, true);
	}
	return SparkCast(b, std::move(e), target, ntz);
}

ExprP BindTryCastValue(FunctionBindExpressionInput &input) {
	CheckArgs(input, "try_cast", 2, 3);
	Builder b(input.context);
	auto target = input.children[1]->GetReturnType();
	auto e = Arg(input, 0);
	auto source = Normalize(e->GetReturnType());
	CheckSparkCast(input.context, source, target, true, true);
	CheckNtzTargetCast(input.context, source, input.children.size() > 2);
	RejectNtzCast(*e, target);
	if (source == target && target.id() == LogicalTypeId::TIMESTAMP && input.children.size() < 3) {
		// same gap normalisation as an explicit CAST (an NTZ source shares DuckDB's TIMESTAMP type)
		return NormalizeWall(b, StripNtz(b, std::move(e)));
	}
	bool ntz_target = target.id() == LogicalTypeId::TIMESTAMP && input.children.size() > 2;
	auto result = SparkTryCast(b, std::move(e), target, input.children.size() > 2);
	// a plain TIMESTAMP marked NTZ: from_json / from_csv build their TIMESTAMP_NTZ fields with it; a TRY_CAST the user
	// wrote (the grammar passes 'ntz') has the TIMESTAMP_NTZ type, like CAST
	bool produced = ntz_target && input.children[2]->GetReturnType().id() == LogicalTypeId::VARCHAR;
	return ntz_target ? MarkNtz(b, std::move(result), produced) : std::move(result);
}

//! intervals as numbers (months or microseconds), everything else unchanged
ExprP BindAsNumber(FunctionBindExpressionInput &input) {
	CheckArgs(input, "as_number", 1, 1);
	Builder b(input.context);
	auto e = NumericOperand(b, Arg(input, 0));
	if (Normalize(e->GetReturnType()).id() == LogicalTypeId::INTERVAL) {
		return b.Spark("interval_number", std::move(e));
	}
	return e;
}

//! from_number(n, sample): back to an interval when the sample is one, DOUBLE otherwise
ExprP BindFromNumber(FunctionBindExpressionInput &input) {
	CheckArgs(input, "from_number", 2, 2);
	Builder b(input.context);
	auto n = Arg(input, 0);
	auto sample = Arg(input, 1);
	if (Normalize(sample->GetReturnType()).id() == LogicalTypeId::INTERVAL) {
		// Spark: the result is the whole range of the input's family (interval year to month / day to second)
		auto sample_type = sample->GetReturnType();
		if (n->GetReturnType().id() == LogicalTypeId::LIST) {
			auto list = b.Spark("numbers_to_intervals", b.Cast(std::move(n), LogicalType::LIST(LogicalType::DOUBLE)),
			                    std::move(sample));
			int start, end;
			if (!SparkIntervalRange(sample_type, start, end)) {
				return list;
			}
			auto element = start < 2 ? SparkIntervalType(0, 1) : SparkIntervalType(2, 5);
			return BoundCastExpression::Create(std::move(list), LogicalType::LIST(element),
			                                   BoundCastInfo(DefaultCasts::ReinterpretCast));
		}
		return KeepIntervalRange(
		    b.Spark("number_to_interval", b.Cast(std::move(n), LogicalType::DOUBLE), std::move(sample)), sample_type,
		    true);
	}
	// Spark's median / percentile of numbers (decimals too) are DOUBLE
	if (n->GetReturnType().id() == LogicalTypeId::LIST) {
		return b.Cast(std::move(n), LogicalType::LIST(LogicalType::DOUBLE));
	}
	return b.Cast(std::move(n), LogicalType::DOUBLE);
}

//===----------------------------------------------------------------------===//
// timestampadd / timestampdiff (and the 3-argument dateadd / date_add / datediff / date_diff), make_interval,
// raise_error
//===----------------------------------------------------------------------===//
//! The session time zone when it is not UTC (DuckDB's TimeZone setting, kept equal to spark.sql.session.timeZone)
string NonUtcSessionZone(ClientContext &context) {
	Value zone;
	if (context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
		auto name = zone.ToString();
		if (name != "UTC" && name != "Etc/UTC" && name != "GMT") {
			return name;
		}
	}
	return string();
}

//! The instant of a wall clock TIMESTAMP in `zone` as java.time's ZonedDateTime.ofLocal: a time in a gap moves
//! forward by the gap, a time in an overlap takes the earlier offset (ICU takes the later one)
ExprP WallToInstantEarlier(Builder &b, const string &zone, ExprP wall) {
	return WallToInstantJava(b, b.Constant(Value(zone)), std::move(wall));
}

enum class DatetimeUnit : uint8_t {
	MICROSECOND,
	MILLISECOND,
	SECOND,
	MINUTE,
	HOUR,
	DAY,
	DAYOFYEAR,
	WEEK,
	MONTH,
	QUARTER,
	YEAR
};

bool ParseDatetimeUnit(const string &text, DatetimeUnit &unit) {
	static const pair<const char *, DatetimeUnit> UNITS[] = {
	    {"MICROSECOND", DatetimeUnit::MICROSECOND}, {"MILLISECOND", DatetimeUnit::MILLISECOND},
	    {"SECOND", DatetimeUnit::SECOND},           {"MINUTE", DatetimeUnit::MINUTE},
	    {"HOUR", DatetimeUnit::HOUR},               {"DAY", DatetimeUnit::DAY},
	    {"DAYOFYEAR", DatetimeUnit::DAYOFYEAR},     {"WEEK", DatetimeUnit::WEEK},
	    {"MONTH", DatetimeUnit::MONTH},             {"QUARTER", DatetimeUnit::QUARTER},
	    {"YEAR", DatetimeUnit::YEAR}};
	for (auto &entry : UNITS) {
		if (StringUtil::CIEquals(text, entry.first)) {
			unit = entry.second;
			return true;
		}
	}
	return false;
}

int64_t UnitMicros(DatetimeUnit unit) {
	switch (unit) {
	case DatetimeUnit::MICROSECOND:
		return 1;
	case DatetimeUnit::MILLISECOND:
		return Interval::MICROS_PER_MSEC;
	case DatetimeUnit::SECOND:
		return Interval::MICROS_PER_SEC;
	case DatetimeUnit::MINUTE:
		return Interval::MICROS_PER_MINUTE;
	case DatetimeUnit::HOUR:
		return Interval::MICROS_PER_HOUR;
	case DatetimeUnit::WEEK:
		return 7 * Interval::MICROS_PER_DAY;
	default:
		return Interval::MICROS_PER_DAY;
	}
}

bool IsWallClockUnit(DatetimeUnit unit) {
	return unit >= DatetimeUnit::DAY;
}

[[noreturn]] void ThrowTimestampAddOverflow(int64_t quantity, const string &unit, timestamp_t ts) {
	throw InvalidInputException("[DATETIME_OVERFLOW] Datetime operation overflow: add %lld %s to TIMESTAMP '%s'.",
	                            (long long)quantity, unit, Timestamp::ToString(ts));
}

//! java.time's LocalDateTime.plusMonths: the day of the month is clamped to the length of the new month
bool AddMonthsToWall(timestamp_t ts, int64_t months, timestamp_t &result) {
	date_t date;
	dtime_t time;
	Timestamp::Convert(ts, date, time);
	int32_t year, month, day;
	Date::Convert(date, year, month, day);
	int64_t total = int64_t(year) * 12 + (month - 1) + months;
	int64_t new_year = total >= 0 ? total / 12 : -((-total + 11) / 12);
	int64_t new_month = total - new_year * 12 + 1;
	if (new_year < -290000 || new_year > 290000) {
		return false;
	}
	auto days = Date::MonthDays(int32_t(new_year), int32_t(new_month));
	date_t new_date;
	if (!Date::TryFromDate(int32_t(new_year), int32_t(new_month), MinValue<int32_t>(day, days), new_date)) {
		return false;
	}
	return Timestamp::TryFromDatetime(new_date, time, result) && Value::IsFinite(result);
}

//! timestampadd for DAY and longer units, on the wall clock: (quantity BIGINT, wall TIMESTAMP) -> wall TIMESTAMP
ScalarFunction TimestampAddWallFunction(DatetimeUnit unit, const string &unit_text) {
	auto name = "spark_timestampadd_wall@@" + to_string(int(unit)) + "_" + unit_text;
	ScalarFunction function(
	    Identifier(name), {LogicalType::BIGINT, LogicalType::TIMESTAMP}, LogicalType::TIMESTAMP,
	    [unit, unit_text](DataChunk &args, ExpressionState &, Vector &result) {
		    BinaryExecutor::Execute<int64_t, timestamp_t, timestamp_t>(
		        args.data[0], args.data[1], result, args.size(), [&](int64_t quantity, timestamp_t ts) {
			        timestamp_t out;
			        bool ok;
			        if (unit == DatetimeUnit::MONTH || unit == DatetimeUnit::QUARTER || unit == DatetimeUnit::YEAR) {
				        int64_t factor = unit == DatetimeUnit::MONTH ? 1 : unit == DatetimeUnit::QUARTER ? 3 : 12;
				        int64_t months;
				        ok = !__builtin_mul_overflow(quantity, factor, &months) &&
				             months >= NumericLimits<int32_t>::Minimum() && months <= NumericLimits<int32_t>::Maximum() &&
				             AddMonthsToWall(ts, months, out);
			        } else {
				        int64_t days, micros, value;
				        ok = !__builtin_mul_overflow(quantity, int64_t(unit == DatetimeUnit::WEEK ? 7 : 1), &days) &&
				             days >= NumericLimits<int32_t>::Minimum() && days <= NumericLimits<int32_t>::Maximum() &&
				             !__builtin_mul_overflow(days, Interval::MICROS_PER_DAY, &micros) &&
				             !__builtin_add_overflow(ts.value, micros, &value);
				        out = timestamp_t(value);
				        ok = ok && Value::IsFinite(out);
			        }
			        if (!ok) {
				        ThrowTimestampAddOverflow(quantity, unit_text, ts);
			        }
			        return out;
		        });
	    });
	function.SetFallible();
	return function;
}

//! timestampadd for HOUR and shorter units, on the instant: (quantity, instant, wall clock for the message)
ScalarFunction TimestampAddInstantFunction(DatetimeUnit unit, const string &unit_text, const LogicalType &type) {
	auto name = "spark_timestampadd_instant@@" + to_string(int(unit)) + "_" + unit_text;
	ScalarFunction function(
	    Identifier(name), {LogicalType::BIGINT, type, LogicalType::TIMESTAMP}, type,
	    [unit, unit_text](DataChunk &args, ExpressionState &, Vector &result) {
		    TernaryExecutor::Execute<int64_t, timestamp_t, timestamp_t, timestamp_t>(
		        args.data[0], args.data[1], args.data[2], result, args.size(),
		        [&](int64_t quantity, timestamp_t instant, timestamp_t wall) {
			        // Spark 3.5 multiplies and adds the microseconds without an overflow check
			        auto micros = uint64_t(quantity) * uint64_t(UnitMicros(unit));
			        auto out = timestamp_t(int64_t(uint64_t(instant.value) + micros));
			        if (!Value::IsFinite(out)) {
				        ThrowTimestampAddOverflow(quantity, unit_text, wall);
			        }
			        return out;
		        });
	    });
	function.SetFallible();
	return function;
}

//! timestampadd in a zone with DST: a wall clock that is itself in a gap can only be a TIMESTAMP_NTZ (a TIMESTAMP is
//! normalised when created), which Spark adds to on the wall clock without moving the result out of a gap.
//! (wall, wall normalised to the zone, the wall clock sum, the zoned sum) -> the wall clock sum for such a value
ExprP NtzGapAwareSum(Builder &b, ExprP wall, ExprP normalized, ExprP plain, ExprP zoned) {
	ScalarFunction function(Identifier("spark_timestampadd_ntz_gap@@"),
	                        {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP, LogicalType::TIMESTAMP},
	                        LogicalType::TIMESTAMP, [](DataChunk &args, ExpressionState &, Vector &result) {
		                        UnifiedVectorFormat data[4];
		                        for (idx_t c = 0; c < 4; c++) {
			                        args.data[c].ToUnifiedFormat(args.size(), data[c]);
		                        }
		                        result.SetVectorType(VectorType::FLAT_VECTOR);
		                        auto out = FlatVector::GetDataMutable<timestamp_t>(result);
		                        auto &validity = FlatVector::ValidityMutable(result);
		                        for (idx_t i = 0; i < args.size(); i++) {
			                        idx_t idx[4];
			                        for (idx_t c = 0; c < 4; c++) {
				                        idx[c] = data[c].sel->get_index(i);
			                        }
			                        if (!data[2].validity.RowIsValid(idx[2]) || !data[3].validity.RowIsValid(idx[3])) {
				                        validity.SetInvalid(i);
				                        continue;
			                        }
			                        bool in_gap = data[0].validity.RowIsValid(idx[0]) && data[1].validity.RowIsValid(idx[1]) &&
			                                      UnifiedVectorFormat::GetData<timestamp_t>(data[0])[idx[0]] !=
			                                          UnifiedVectorFormat::GetData<timestamp_t>(data[1])[idx[1]];
			                        out[i] = UnifiedVectorFormat::GetData<timestamp_t>(data[in_gap ? 2 : 3])[idx[in_gap ? 2 : 3]];
		                        }
		                        if (args.AllConstant()) {
			                        result.SetVectorType(VectorType::CONSTANT_VECTOR);
		                        }
	                        });
	function.SetFallible();
	vector<ExprP> args;
	args.push_back(std::move(wall));
	args.push_back(std::move(normalized));
	args.push_back(std::move(plain));
	args.push_back(std::move(zoned));
	return b.Kernel(function, std::move(args));
}

//! java.time's LocalDateTime.until(end, unit): complete units between two wall clock times, toward zero
int64_t WallUnitsBetween(DatetimeUnit unit, timestamp_t start, timestamp_t end) {
	if (unit == DatetimeUnit::MONTH || unit == DatetimeUnit::QUARTER || unit == DatetimeUnit::YEAR) {
		date_t start_date, end_date;
		dtime_t start_time, end_time;
		Timestamp::Convert(start, start_date, start_time);
		Timestamp::Convert(end, end_date, end_time);
		if (end_date > start_date && end_time < start_time) {
			end_date = end_date - 1;
		} else if (end_date < start_date && end_time > start_time) {
			end_date = end_date + 1;
		}
		int32_t y1, m1, d1, y2, m2, d2;
		Date::Convert(start_date, y1, m1, d1);
		Date::Convert(end_date, y2, m2, d2);
		int64_t packed1 = (int64_t(y1) * 12 + m1 - 1) * 32 + d1;
		int64_t packed2 = (int64_t(y2) * 12 + m2 - 1) * 32 + d2;
		int64_t months = (packed2 - packed1) / 32;
		return unit == DatetimeUnit::MONTH ? months : unit == DatetimeUnit::QUARTER ? months / 3 : months / 12;
	}
	auto diff = hugeint_t(end.value) - hugeint_t(start.value);
	return Hugeint::Cast<int64_t>(diff / hugeint_t(UnitMicros(unit)));
}

ScalarFunction TimestampDiffFunction(DatetimeUnit unit) {
	auto name = "spark_timestampdiff@@" + to_string(int(unit));
	ScalarFunction function(Identifier(name), {LogicalType::TIMESTAMP, LogicalType::TIMESTAMP}, LogicalType::BIGINT,
	                      [unit](DataChunk &args, ExpressionState &, Vector &result) {
		                      BinaryExecutor::Execute<timestamp_t, timestamp_t, int64_t>(
		                          args.data[0], args.data[1], result, args.size(),
		                          [&](timestamp_t start, timestamp_t end) {
			                          if (unit == DatetimeUnit::DAYOFYEAR) {
				                          throw InvalidInputException("Got the unexpected unit 'DAYOFYEAR'.");
			                          }
			                          return WallUnitsBetween(unit, start, end);
		                          });
	                      });
	function.SetFallible();
	return function;
}

//! An argument of timestampadd / timestampdiff as Spark's AnyTimestampType: DATE and STRING are cast (a wall clock
//! TIMESTAMP), other types are Spark's analysis error
ExprP AsTimestampArgument(Builder &b, ExprP e, const char *function, idx_t position) {
	auto type = Normalize(e->GetReturnType());
	if (type.id() == LogicalTypeId::TIMESTAMP) {
		return e;
	}
	if (IsNull(type) || IsString(type) || type.id() == LogicalTypeId::DATE ||
	    type.id() == LogicalTypeId::TIMESTAMP_TZ || type.id() == LogicalTypeId::STRING_LITERAL) {
		return b.Spark("cast_value", std::move(e), b.NullOf(LogicalType::TIMESTAMP));
	}
	throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type mismatch: "
	                      "Parameter %llu requires the \"TIMESTAMP\" type, however the argument has the type \"%s\".",
	                      function, (unsigned long long)position, StringUtil::Upper(SparkTypeName(type)));
}

//! Java's Character.isWhitespace for one byte
bool JavaWhitespace(unsigned char c) {
	return c == ' ' || c == '\t' || c == '\n' || c == 0x0b || c == '\f' || c == '\r' || (c >= 0x1c && c <= 0x1f);
}

//! Spark's CAST(string AS INTERVAL): SparkIntervalUtils.stringToInterval, its state machine byte by byte; false where
//! Spark's safeStringToInterval gives NULL (any parse error or overflow; Spark never raises here, also under ANSI)
bool ParseCalendarInterval(const string &input, interval_t &result) {
	idx_t begin = 0, end = input.size();
	auto trimmed = [](unsigned char c) { return c <= 0x20 || c == 0x7f; }; // UTF8String.trimAll
	while (begin < end && trimmed((unsigned char)input[begin])) {
		begin++;
	}
	while (end > begin && trimmed((unsigned char)input[end - 1])) {
		end--;
	}
	if (begin == end) {
		return false;
	}
	string s = StringUtil::Lower(input.substr(begin, end - begin));
	idx_t i = 0, n = s.size();
	if (s.compare(0, 8, "interval") == 0) {
		if (n == 8 || !JavaWhitespace((unsigned char)s[8])) {
			return false;
		}
		i = 9;
	}
	enum class State { TRIM_BEFORE_SIGN, SIGN, TRIM_BEFORE_VALUE, VALUE, FRACTION, TRIM_BEFORE_UNIT, UNIT_BEGIN,
		               UNIT_SUFFIX, UNIT_END };
	static constexpr int64_t INITIAL_FRACTION_SCALE = 100000000; // nanoseconds of the first fraction digit
	auto state = State::TRIM_BEFORE_SIGN;
	int32_t months = 0, days = 0;
	int64_t micros = 0, value = 0, fraction = 0, fraction_scale = -1;
	bool negative = false, point_prefixed = false;
	auto matches = [&](const char *word) {
		auto len = strlen(word);
		return s.compare(i, len, word) == 0;
	};
	while (i < n) {
		auto c = (unsigned char)s[i];
		switch (state) {
		case State::TRIM_BEFORE_SIGN:
			if (JavaWhitespace(c)) {
				i++;
			} else {
				state = State::SIGN;
			}
			break;
		case State::SIGN:
			value = 0, fraction = 0, fraction_scale = -1, negative = false, point_prefixed = false;
			if (c == '-' || c == '+') {
				negative = c == '-';
				i++;
				state = State::TRIM_BEFORE_VALUE;
			} else if (c >= '0' && c <= '9') {
				state = State::TRIM_BEFORE_VALUE;
			} else if (c == '.') {
				point_prefixed = true;
				fraction_scale = INITIAL_FRACTION_SCALE;
				i++;
				state = State::FRACTION;
			} else {
				return false;
			}
			break;
		case State::TRIM_BEFORE_VALUE:
			if (JavaWhitespace(c)) {
				i++;
			} else {
				state = State::VALUE;
			}
			break;
		case State::VALUE:
			if (c >= '0' && c <= '9') {
				if (__builtin_mul_overflow(value, int64_t(10), &value) ||
				    __builtin_add_overflow(value, int64_t(c - '0'), &value)) {
					return false;
				}
			} else if (JavaWhitespace(c)) {
				state = State::TRIM_BEFORE_UNIT;
			} else if (c == '.') {
				fraction_scale = INITIAL_FRACTION_SCALE;
				state = State::FRACTION;
			} else {
				return false;
			}
			i++;
			break;
		case State::FRACTION:
			if (c >= '0' && c <= '9' && fraction_scale > 0) {
				fraction += int64_t(c - '0') * fraction_scale;
				fraction_scale /= 10;
			} else if (JavaWhitespace(c) && (!point_prefixed || fraction_scale < INITIAL_FRACTION_SCALE)) {
				fraction /= 1000; // nanoseconds to microseconds, truncated
				state = State::TRIM_BEFORE_UNIT;
			} else {
				return false;
			}
			i++;
			break;
		case State::TRIM_BEFORE_UNIT:
			if (JavaWhitespace(c)) {
				i++;
			} else {
				state = State::UNIT_BEGIN;
			}
			break;
		case State::UNIT_BEGIN: {
			if (c != 's' && fraction_scale >= 0) {
				return false; // only seconds have a fractional part
			}
			if (negative) {
				value = -value;
				fraction = -fraction;
			}
			auto as_int = [&](int64_t v, int32_t &out) {
				if (v < NumericLimits<int32_t>::Minimum() || v > NumericLimits<int32_t>::Maximum()) {
					return false;
				}
				out = int32_t(v);
				return true;
			};
			auto add_micros = [&](int64_t unit) {
				int64_t product;
				return !__builtin_mul_overflow(value, unit, &product) && !__builtin_add_overflow(micros, product, &micros);
			};
			int32_t v32, product32;
			bool ok;
			if (matches("year")) {
				ok = as_int(value, v32) && !__builtin_mul_overflow(int32_t(12), v32, &product32) &&
				     !__builtin_add_overflow(months, product32, &months);
				i += 4;
			} else if (matches("week")) {
				ok = as_int(value, v32) && !__builtin_mul_overflow(int32_t(7), v32, &product32) &&
				     !__builtin_add_overflow(days, product32, &days);
				i += 4;
			} else if (matches("day")) {
				ok = as_int(value, v32) && !__builtin_add_overflow(days, v32, &days);
				i += 3;
			} else if (matches("hour")) {
				ok = add_micros(Interval::MICROS_PER_HOUR);
				i += 4;
			} else if (matches("second")) {
				ok = add_micros(Interval::MICROS_PER_SEC) && !__builtin_add_overflow(micros, fraction, &micros);
				i += 6;
			} else if (matches("month")) {
				ok = as_int(value, v32) && !__builtin_add_overflow(months, v32, &months);
				i += 5;
			} else if (matches("minute")) {
				ok = add_micros(Interval::MICROS_PER_MINUTE);
				i += 6;
			} else if (matches("millisecond")) {
				ok = add_micros(Interval::MICROS_PER_MSEC);
				i += 11;
			} else if (matches("microsecond")) {
				ok = add_micros(1);
				i += 11;
			} else {
				return false;
			}
			if (!ok) {
				return false;
			}
			state = State::UNIT_SUFFIX;
			break;
		}
		case State::UNIT_SUFFIX:
			if (c == 's') {
				state = State::UNIT_END;
			} else if (JavaWhitespace(c)) {
				state = State::TRIM_BEFORE_SIGN;
			} else {
				return false;
			}
			i++;
			break;
		case State::UNIT_END:
			if (!JavaWhitespace(c)) {
				return false;
			}
			i++;
			state = State::TRIM_BEFORE_SIGN;
			break;
		}
	}
	if (state != State::UNIT_SUFFIX && state != State::UNIT_END && state != State::TRIM_BEFORE_SIGN) {
		return false;
	}
	result.months = months;
	result.days = days;
	result.micros = micros;
	return true;
}

void StringToCalendarIntervalKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<string_t, interval_t>(args.data[0], result, args.size(),
	                                             [](string_t input) -> optional<interval_t> {
		                                             interval_t value;
		                                             if (!ParseCalendarInterval(input.GetString(), value)) {
			                                             return optional<interval_t>();
		                                             }
		                                             return value;
	                                             });
}

//! calendar_interval_cast(x): CAST(x AS INTERVAL) without a range; a string parses like Spark's stringToInterval (NULL
//! when it does not, in both ANSI modes), other types cast as before
ExprP BindCalendarIntervalCast(FunctionBindExpressionInput &input) {
	CheckArgs(input, "cast", 1, 1);
	Builder b(input.context);
	auto e = Arg(input, 0);
	if (IsString(Normalize(e->GetReturnType()))) {
		ScalarFunction parse(Identifier("spark_string_to_calendar_interval"), {LogicalType::VARCHAR},
		                     SparkCalendarIntervalType(), StringToCalendarIntervalKernel);
		return b.Kernel(parse,
		                b.Cast(std::move(e), LogicalType::VARCHAR));
	}
	return b.Cast(b.Spark("cast_value", std::move(e), b.NullOf(LogicalType::INTERVAL)), SparkCalendarIntervalType());
}

//! timestampadd_impl('unit as written', quantity, timestamp)
ExprP BindTimestampAdd(FunctionBindExpressionInput &input) {
	CheckArgs(input, "timestampadd", 3, 3);
	Builder b(input.context);
	auto unit_text = ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]).ToString();
	DatetimeUnit unit;
	if (!ParseDatetimeUnit(unit_text, unit)) {
		throw InternalException("timestampadd: unit %s", unit_text);
	}
	// the quantity is an INT parameter: Spark's implicit cast wraps a BIGINT (CAST_OVERFLOW under ANSI)
	auto quantity = b.Cast(b.Spark("narrow_int", Arg(input, 1)), LogicalType::BIGINT);
	auto ts = AsTimestampArgument(b, Arg(input, 2), "timestampadd", 3);
	if (IsNtzType(ts->GetReturnType())) {
		// TIMESTAMP_NTZ: plain wall clock arithmetic (as in a UTC session), the result a TIMESTAMP_NTZ
		auto wall = RawNtzWall(std::move(ts));
		ExprP sum;
		if (IsWallClockUnit(unit)) {
			sum = b.Kernel(TimestampAddWallFunction(unit, unit_text), std::move(quantity), std::move(wall));
		} else {
			vector<ExprP> args;
			args.push_back(std::move(quantity));
			args.push_back(wall->Copy());
			args.push_back(std::move(wall));
			sum = b.Kernel(TimestampAddInstantFunction(unit, unit_text, LogicalType::TIMESTAMP), std::move(args));
		}
		return MarkNtz(b, std::move(sum), true);
	}
	auto zone = NonUtcSessionZone(input.context);
	if (IsWallClockUnit(unit)) {
		auto wall = b.Kernel(TimestampAddWallFunction(unit, unit_text), std::move(quantity), ts->Copy());
		if (zone.empty()) {
			return wall;
		}
		// a wall clock time in a gap of the zone moves forward like java.time's
		auto plain = wall->Copy();
		auto instant = b.Call("timezone", b.Constant(Value(zone)), std::move(wall));
		auto shifted = b.Call("timezone", b.Constant(Value(zone)), std::move(instant));
		auto normalized = NormalizeWall(b, ts->Copy());
		return NtzGapAwareSum(b, std::move(ts), std::move(normalized), std::move(plain), std::move(shifted));
	}
	vector<ExprP> args;
	args.push_back(quantity->Copy());
	if (zone.empty()) {
		args.push_back(ts->Copy());
		args.push_back(std::move(ts));
		return b.Kernel(TimestampAddInstantFunction(unit, unit_text, LogicalType::TIMESTAMP), std::move(args));
	}
	vector<ExprP> plain_args;
	plain_args.push_back(std::move(quantity));
	plain_args.push_back(ts->Copy());
	plain_args.push_back(ts->Copy());
	auto plain = b.Kernel(TimestampAddInstantFunction(unit, unit_text, LogicalType::TIMESTAMP), std::move(plain_args));
	args.push_back(WallToInstantEarlier(b, zone, ts->Copy()));
	args.push_back(ts->Copy());
	auto instant = b.Kernel(TimestampAddInstantFunction(unit, unit_text, LogicalType::TIMESTAMP_TZ), std::move(args));
	auto shifted = b.Call("timezone", b.Constant(Value(zone)), std::move(instant));
	auto normalized = NormalizeWall(b, ts->Copy());
	return NtzGapAwareSum(b, std::move(ts), std::move(normalized), std::move(plain), std::move(shifted));
}

//! timestampdiff_impl('unit', start, end): complete units between the wall clock times, toward zero
ExprP BindTimestampDiff(FunctionBindExpressionInput &input) {
	CheckArgs(input, "timestampdiff", 3, 3);
	Builder b(input.context);
	auto unit_text = ExpressionExecutor::EvaluateScalar(input.context, *input.children[0]).ToString();
	DatetimeUnit unit;
	if (!ParseDatetimeUnit(unit_text, unit)) {
		throw InternalException("timestampdiff: unit %s", unit_text);
	}
	auto start = AsTimestampArgument(b, Arg(input, 1), "timestampdiff", 2);
	auto end = AsTimestampArgument(b, Arg(input, 2), "timestampdiff", 3);
	return b.Kernel(TimestampDiffFunction(unit), std::move(start), std::move(end));
}

//! make_interval(years, months, weeks, days, hours, mins, secs) with Spark's overflow checks
template <bool ANSI>
void MakeIntervalKernel(DataChunk &args, ExpressionState &, Vector &result) {
	UnifiedVectorFormat formats[7];
	for (idx_t c = 0; c < 7; c++) {
		args.data[c].ToUnifiedFormat(formats[c]);
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto out = FlatVector::GetDataMutable<interval_t>(result);
	auto &validity = FlatVector::ValidityMutable(result);
	for (idx_t i = 0; i < args.size(); i++) {
		int64_t v[7];
		bool valid = true;
		for (idx_t c = 0; c < 7 && valid; c++) {
			auto idx = formats[c].sel->get_index(i);
			if (!formats[c].validity.RowIsValid(idx)) {
				valid = false;
				break;
			}
			v[c] = c < 6 ? int64_t(UnifiedVectorFormat::GetData<int32_t>(formats[c])[idx])
			             : UnifiedVectorFormat::GetData<int64_t>(formats[c])[idx];
		}
		if (!valid) {
			validity.SetInvalid(i);
			continue;
		}
		int32_t months, days, year_months, week_days;
		int64_t hour_micros, minute_micros, micros;
		bool int_ok = !__builtin_mul_overflow(int32_t(v[0]), int32_t(12), &year_months) &&
		              !__builtin_add_overflow(year_months, int32_t(v[1]), &months) &&
		              !__builtin_mul_overflow(int32_t(v[2]), int32_t(7), &week_days) &&
		              !__builtin_add_overflow(week_days, int32_t(v[3]), &days);
		bool long_ok = int_ok && !__builtin_mul_overflow(v[5], Interval::MICROS_PER_MINUTE, &minute_micros) &&
		               !__builtin_add_overflow(v[6], minute_micros, &micros) &&
		               !__builtin_mul_overflow(v[4], Interval::MICROS_PER_HOUR, &hour_micros) &&
		               !__builtin_add_overflow(micros, hour_micros, &micros);
		if (!long_ok) {
			if (ANSI) {
				throw InvalidInputException("[ARITHMETIC_OVERFLOW] %s overflow. If necessary set "
				                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.",
				                            int_ok ? "long" : "integer");
			}
			validity.SetInvalid(i);
			continue;
		}
		interval_t value;
		value.months = months;
		value.days = days;
		value.micros = micros;
		out[i] = value;
	}
}

ExprP BindMakeInterval(FunctionBindExpressionInput &input) {
	if (input.children.size() > 7) {
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `make_interval` requires [0, 1, 2, 3, 4, 5, 6, "
		                      "7] parameters but the actual number is %llu. Please, refer to "
		                      "'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.",
		                      (unsigned long long)input.children.size());
	}
	Builder b(input.context);
	auto seconds_type = LogicalType::DECIMAL(18, 6);
	vector<ExprP> args;
	for (idx_t c = 0; c < 7; c++) {
		auto target = c < 6 ? LogicalType::INTEGER : seconds_type;
		if (c >= input.children.size()) {
			args.push_back(b.Constant(Value::INTEGER(0).DefaultCastAs(target)));
			continue;
		}
		auto e = Arg(input, c);
		auto type = Normalize(e->GetReturnType());
		if (!(IsNull(type) || IsNumeric(type) || IsString(type))) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"make_interval\" due to "
			                      "data type mismatch: Parameter %llu requires the \"%s\" type, however the argument has "
			                      "the type \"%s\".",
			                      (unsigned long long)(c + 1), c < 6 ? "INT" : "DECIMAL(18,6)",
			                      StringUtil::Upper(SparkTypeName(type)));
		}
		args.push_back(type == target ? std::move(e) : b.Spark("cast_value", std::move(e), b.NullOf(target)));
	}
	vector<LogicalType> params(6, LogicalType::INTEGER);
	params.push_back(seconds_type);
	bool ansi = AnsiEnabled(input.context);
	ScalarFunction function(Identifier(ansi ? "spark_make_interval_ansi" : "spark_make_interval"), params,
	                        SparkCalendarIntervalType(), ansi ? MakeIntervalKernel<true> : MakeIntervalKernel<false>);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFallible();
	return b.Kernel(function, std::move(args));
}

//! raise_error(message): a run-time error without an error class (java.lang.RuntimeException in Spark 3.5)
ExprP BindRaiseError(FunctionBindExpressionInput &input) {
	if (input.children.size() != 1) {
		throw BinderException("[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `raise_error` requires 1 parameters but the "
		                      "actual number is %llu. Please, refer to "
		                      "'https://spark.apache.org/docs/latest/sql-ref-functions.html' for a fix.",
		                      (unsigned long long)input.children.size());
	}
	Builder b(input.context);
	auto message = Arg(input, 0);
	if (!IsString(Normalize(message->GetReturnType()))) {
		message = b.Spark("cast_value", std::move(message), b.NullOf(LogicalType::VARCHAR));
	}
	vector<ExprP> options;
	options.push_back(std::move(message));
	options.push_back(b.Constant(Value("")));
	return b.Call("error", b.Coalesce(std::move(options)));
}

} // namespace

namespace {
//! The implicit TIMESTAMP_NTZ -> TIMESTAMP cast with a non-UTC session zone: Spark's cast moves a wall clock that falls in
//! a spring-forward gap to the time after it. The session zone is fixed when the cast is bound (as for the casts the
//! dialect builds itself).
struct NtzToTimestampData : public BoundCastData {
	NtzToTimestampData(ClientContext &context_p, string zone_p, shared_ptr<Expression> normalize_p)
	    : context(context_p), zone(std::move(zone_p)), normalize(std::move(normalize_p)) {
	}
	ClientContext &context;
	string zone;
	shared_ptr<Expression> normalize; // the general conversion, for values the offset table cannot resolve
	unique_ptr<BoundCastData> Copy() const override {
		return make_uniq<NtzToTimestampData>(context, zone, normalize);
	}
};

bool NtzToTimestampCast(Vector &source, Vector &result, idx_t count, CastParameters &parameters) {
	auto &data = parameters.cast_data->Cast<NtzToTimestampData>();
	ShiftGapWalls(data.context, data.zone, *data.normalize, source, result, count);
	return true;
}
} // namespace

struct SparkWallNormalizer::State {
	explicit State(ClientContext &context) : resolver(context) {
	}
	RowZoneResolver resolver;
	bool finished = false;
};

SparkWallNormalizer::SparkWallNormalizer(ClientContext &context, const string &zone) : state(make_uniq<State>(context)) {
	state->resolver.Select(string_t(zone.c_str(), UnsafeNumericCast<uint32_t>(zone.size())));
}

SparkWallNormalizer::~SparkWallNormalizer() {
	Finish();
}

bool SparkWallNormalizer::Normalize(int64_t wall, int64_t &local) {
	return !state->finished && state->resolver.ResolveLocal(wall, local) == ZoneOffsets::Status::OK;
}

void SparkWallNormalizer::Finish() {
	if (!state->finished) {
		state->finished = true;
		state->resolver.Finish(false);
	}
}

BoundCastInfo SparkNtzToTimestampBind(BindCastInput &input, const LogicalType &, const LogicalType &) {
	// only the Spark dialects: the default dialect keeps DuckDB's plain reinterpretation
	if (input.context) {
		auto &dialect = ClientConfig::GetConfig(*input.context).current_dialect;
		if (dialect.has_value() && (*dialect == "spark" || *dialect == "spark_strict")) {
			Builder b(*input.context);
			auto reference = make_uniq<BoundReferenceExpression>(LogicalType::TIMESTAMP, 0);
			auto normalized = NormalizeWall(b, reference->Copy());
			Value zone;
			if (normalized->GetExpressionClass() != ExpressionClass::BOUND_REF &&
			    b.context.TryGetCurrentSetting(Identifier("TimeZone"), zone) && !zone.IsNull()) {
				auto name = zone.ToString();
				return BoundCastInfo(NtzToTimestampCast,
				                     make_uniq<NtzToTimestampData>(*input.context, name,
				                                                   shared_ptr<Expression>(std::move(normalized))));
			}
		}
	}
	return BoundCastInfo(DefaultCasts::ReinterpretCast);
}

//! timestampadd(unit, n, ts) / timestampdiff(unit, a, b) and the 3-argument dateadd / date_add / datediff / date_diff:
//! the unit is an unquoted identifier that Spark's grammar reads as a keyword (DAY, HOUR, ...), which the dialect
//! parses as a column reference; the call is rewritten into timestampadd_impl / timestampdiff_impl with the unit
//! as a string. nullptr: not such a call.
unique_ptr<ParsedExpression> SparkDatetimeUnitCall(const string &lower_name, FunctionExpression &func) {
	bool add = lower_name == "timestampadd" || lower_name == "dateadd" || lower_name == "date_add";
	bool diff = lower_name == "timestampdiff" || lower_name == "datediff" || lower_name == "date_diff";
	auto &arguments = func.GetArgumentsMutable();
	if ((!add && !diff) || arguments.size() != 3 || arguments[0].HasName()) {
		return nullptr;
	}
	auto &unit = arguments[0].GetExpression();
	auto written_name = func.FunctionName().GetIdentifierName();
	if (unit.GetExpressionClass() == ExpressionClass::CONSTANT &&
	    unit.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::STRING) {
		throw ParserException(unit.GetQueryLocation(),
		                      "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `%s` is "
		                      "invalid: expects one of the units without quotes YEAR, QUARTER, MONTH, WEEK, DAY, "
		                      "DAYOFYEAR, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, but got the string literal "
		                      "'%s'.",
		                      written_name, unit.Cast<ConstantExpression>().GetLiteral().text);
	}
	DatetimeUnit parsed;
	string unit_text;
	if (unit.GetExpressionClass() == ExpressionClass::COLUMN_REF && !unit.Cast<ColumnRefExpression>().IsQualified()) {
		unit_text = unit.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName();
	}
	if (unit_text.empty() || !ParseDatetimeUnit(unit_text, parsed)) {
		if (lower_name == "timestampadd" || lower_name == "timestampdiff") {
			throw BinderException(func.GetQueryLocation(),
			                      "[UNRESOLVED_ROUTINE] Cannot resolve function `%s` on search path [`system`.`builtin`, "
			                      "`system`.`session`, `spark_catalog`.`default`].",
			                      written_name);
		}
		return nullptr;
	}
	if (func.Distinct() || func.Filter() || (func.OrderBy() && !func.OrderBy()->orders.empty()) || func.ExportState()) {
		// Spark's TIMESTAMPADD / TIMESTAMPDIFF grammar rules take no DISTINCT, ORDER BY or FILTER: the call is the
		// generic function call form, and no function has the name (Spark 3.5.10's answer)
		throw BinderException(func.GetQueryLocation(),
		                      "[UNRESOLVED_ROUTINE] Cannot resolve function `%s` on search path [`system`.`builtin`, "
		                      "`system`.`session`, `spark_catalog`.`default`].",
		                      written_name);
	}
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::String(unit_text));
	args.push_back(std::move(arguments[1].GetExpressionMutable()));
	args.push_back(std::move(arguments[2].GetExpressionMutable()));
	return make_uniq<FunctionExpression>(QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(SPARK_SCHEMA),
	                                                   Identifier(add ? "timestampadd_impl" : "timestampdiff_impl")),
	                                     std::move(args));
}

static unique_ptr<TableRef> DescribeRelation(ClientContext &context, TableFunctionBindInput &input) {
	QualifiedName name;
	string error;
	if (!QualifiedName::TryParse(input.inputs[0].GetValue<string>(), name, error)) {
		throw ParserException(error);
	}
	CatalogEntryRetriever retriever(context);
	auto &entry = Catalog::GetEntry(context, CatalogType::TABLE_ENTRY, Binder::BindTableName(retriever, name));
	Binder::RegisterEntryRead(input.binder, context, entry);
	auto rows = make_uniq<ExpressionListRef>();
	rows->alias = Identifier("__spark_describe");
	rows->expected_names = {"col_name", "data_type", "comment"};
	rows->expected_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
	auto append = [&](const Identifier &column, const LogicalType &type, const Value &comment) {
		vector<unique_ptr<ParsedExpression>> row;
		row.push_back(ConstantExpression::String(SparkVisibleName(column.GetIdentifierName())));
		row.push_back(ConstantExpression::String(SparkTypeName(type)));
		row.push_back(comment.IsNull() ? ConstantExpression::Null() : ConstantExpression::String(comment.ToString()));
		rows->values.push_back(std::move(row));
	};
	if (entry.type == CatalogType::TABLE_ENTRY) {
		for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
			append(column.Name(), column.Type(), column.Comment());
		}
	} else {
		auto &view = entry.Cast<ViewCatalogEntry>();
		view.BindView(context, BindViewAction::FORCE_REBIND);
		auto columns = view.GetColumnInfo();
		for (idx_t i = 0; i < columns->names.size(); i++) {
			append(columns->names[i], columns->types[i], view.GetColumnComment(i));
		}
	}
	return std::move(rows);
}

static void CheckByKey(const string &name, const LogicalType &key) {
	if (ContainsCalendarInterval(key) || TypeVisitor::Contains(key, LogicalTypeId::MAP)) {
		RaiseNotOrderable(name, StringUtil::Upper(SparkTypeName(key)));
	}
}

[[noreturn]] static void RaiseByFilterType() {
	throw BinderException("[_LEGACY_ERROR_TEMP_1025] FILTER expression is not of type boolean. It cannot be used "
	                      "in an aggregate function.");
}

static LogicalType InvalidByFilterType() {
	return LogicalType(LogicalTypeId::INTEGER).WithAlias("__spark_invalid_by_filter");
}

//! The aggregate binder binds FILTER before resolving arguments, but casts it to BOOLEAN only after
//! all its children resolved and before calling the aggregate bind callback. Reject precisely at that cast.
static ExprP BindByFilter(FunctionBindExpressionInput &input) {
	CheckArgs(input, "by_filter", 1, 1);
	auto &type = input.children[0]->GetReturnType();
	if (type.id() == LogicalTypeId::BOOLEAN || type.id() == LogicalTypeId::UNKNOWN) {
		return std::move(input.children[0]);
	}
	return make_uniq<BoundConstantExpression>(Value(InvalidByFilterType()));
}

static BoundCastInfo RejectByFilterCast(BindCastInput &, const LogicalType &, const LogicalType &) {
	RaiseByFilterType();
}

static unique_ptr<FunctionData> BindByWindowError(BindAggregateFunctionInput &input) {
	auto &args = input.GetArguments();
	if (args[3]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
	    args[4]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		throw BinderException("Invalid window diagnostic arguments");
	}
	auto name = args[3]->Cast<BoundConstantExpression>().GetValue().ToString();
	if (args[2]->GetReturnType().id() != LogicalTypeId::BOOLEAN) {
		RaiseByFilterType();
	}
	if (name == "collect_set") {
		// CollectSet.checkInputDataTypes runs before the window FILTER / DISTINCT checks
		if (TypeVisitor::Contains(args[0]->GetReturnType(), LogicalTypeId::MAP)) {
			throw BinderException("[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE] The input of `collect_set` can't be "
			                      "\"MAP\" type data.");
		}
	} else {
		CheckByKey(name, args[1]->GetReturnType());
	}
	auto text = args[4]->Cast<BoundConstantExpression>().GetValue().ToString();
	if (text.empty()) {
		throw BinderException("[_LEGACY_ERROR_TEMP_1030] Window aggregate function with filter predicate is not supported yet.");
	}
	throw BinderException("[DISTINCT_WINDOW_FUNCTION_UNSUPPORTED] Distinct window functions are not supported: \"%s\"", text);
}

//! every / some / any (Spark's BoolAnd / BoolOr): DuckDB's bool_and / bool_or under the name Spark gives them, as a
//! real aggregate so that DISTINCT, FILTER and OVER apply (a macro takes none of them)
static unique_ptr<FunctionData> BindBoolAggregate(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &function = input.GetBoundFunction();
	auto &args = input.GetArguments();
	auto name = function.GetName().GetIdentifierName();
	auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA),
	                           Identifier(name == "every" ? "bool_and" : "bool_or")),
	    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
	auto core = entry->functions.GetFunctionByArguments(context, {LogicalType::BOOLEAN});
	FunctionBinder binder(context);
	auto bound = binder.BindAggregateFunction(*core, std::move(args), nullptr, AggregateType::NON_DISTINCT);
	function = bound->Function();
	args = std::move(bound->GetChildrenMutable());
	return std::move(bound->BindInfoMutable());
}

//! Validate the original key before DuckDB normalizes intervals or encodes nested keys.
//! Bind the same arg_*_null aggregate as the macro, retaining its bind data and casts.
static unique_ptr<FunctionData> BindByAggregate(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &function = input.GetBoundFunction();
	auto &args = input.GetArguments();
	auto name = function.GetName().GetIdentifierName();
	auto &key = args[1]->GetReturnType();
	if (InStrictDialect(context)) {
		CheckByKey(name, key);
	}
	auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA),
	                           Identifier(name == "max_by" ? "arg_max_null" : "arg_min_null")),
	    OnEntryNotFound::THROW_EXCEPTION, QueryErrorContext());
	auto core = entry->functions.GetFunctionByArguments(context, {args[0]->GetReturnType(), key});
	FunctionBinder binder(context);
	auto bound = binder.BindAggregateFunction(*core, std::move(args), nullptr, AggregateType::NON_DISTINCT);
	function = bound->Function();
	args = std::move(bound->GetChildrenMutable());
	return std::move(bound->BindInfoMutable());
}

//! The third input of a frameless offset window expects TypeCollection(input.dataType, NullType),
//! not a common supertype of the value and default. Test the bound type even for typed NULL.
static bool OffsetDefaultTypesCompatible(const LogicalType &from, const LogicalType &to, bool ansi) {
	if (from.id() == LogicalTypeId::INTERVAL && to.id() == LogicalTypeId::INTERVAL &&
	    from.HasAlias() && to.HasAlias()) {
		// Different interval fields, even within a family, are not implicit default casts.
		return from == to;
	}
	auto source = Normalize(from), target = Normalize(to);
	if (source == target || IsNull(source)) {
		return true;
	}
	if (IsNull(target)) {
		return false;
	}
	if (ansi) {
		return (IsString(source) && !target.IsNested() && !IsCalendarInterval(to)) ||
		       SparkCanStoreAssign(from, to, true);
	}
	if (source.id() == LogicalTypeId::LIST && target.id() == LogicalTypeId::LIST) {
		return OffsetDefaultTypesCompatible(ListType::GetChildType(source), ListType::GetChildType(target), false);
	}
	if (source.id() == LogicalTypeId::MAP && target.id() == LogicalTypeId::MAP) {
		auto &key = MapType::KeyType(source), &target_key = MapType::KeyType(target);
		return !SparkCastForceNullable(key, target_key) && OffsetDefaultTypesCompatible(key, target_key, false) &&
		       OffsetDefaultTypesCompatible(MapType::ValueType(source), MapType::ValueType(target), false);
	}
	return (IsNumeric(source) && IsNumeric(target)) || (IsDatetime(source) && IsDatetime(target)) ||
	       (IsString(source) && (IsNumeric(target) || IsDatetime(target) || target.id() == LogicalTypeId::BLOB)) ||
	       (IsString(target) && !source.IsNested() && !IsCalendarInterval(from));
}

static ExprP CastScalarOffsetDefault(Builder &b, ExprP value, const LogicalType &target, bool ansi) {
	int start, end;
	if (ansi && IsString(Normalize(value->GetReturnType())) && SparkIntervalRange(target, start, end)) {
		vector<ExprP> args;
		args.push_back(std::move(value));
		args.push_back(b.Constant(Value(SparkIntervalRangeName(start, end))));
		args.push_back(b.Constant(Value::BOOLEAN(false)));
		return b.Spark("interval_range_cast", std::move(args));
	}
	bool ntz = IsNtzType(target) && IsString(Normalize(value->GetReturnType()));
	return ansi ? AnsiCastValue(b, std::move(value), target, ntz) : SparkCast(b, std::move(value), target, ntz);
}

template <class CORE, bool POSTFIX = false>
static unique_ptr<FunctionData> BindOffsetWindow(BindWindowFunctionInput &input) {
	auto &args = input.GetArguments();
	auto &context = input.GetClientContext();
	if (POSTFIX && args.size() >= 2) {
		auto &offset = args[1];
		if (offset->HasParameter()) {
			throw ParameterNotResolvedException();
		}
		auto type = Normalize(offset->GetReturnType());
		if (type != LogicalType::INTEGER) {
			// Catalyst assigns the offset frame before implicit coercion; changing the offset's
			// type then invalidates that frame, even when its value would fit in an INT.
			bool lag = std::is_same<CORE, LagFun>::value;
			if (lag && offset->IsFoldable() && !IsNumeric(type) && !IsNull(type) &&
			    type.id() != LogicalTypeId::INTERVAL) {
				throw BinderException("[FAILED_FUNCTION_CALL] Failed preparing of the function lag");
			}
			if (IsNumeric(type) || IsNull(type) || IsString(type)) {
				throw BinderException("[_LEGACY_ERROR_TEMP_1035] Cannot specify window frame for %s function.", CORE::Name);
			}
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The offset of %s requires INT, not %s.",
			                      CORE::Name, SparkTypeName(type));
		}
		input.GetBoundFunction().GetArguments()[1] = LogicalType::BIGINT;
	}
	// the default is converted with Spark's cast in both dialects; spark_strict also rejects the types Spark does
	bool compatible = true;
	if (args.size() == 3) {
		compatible = OffsetDefaultTypesCompatible(args[2]->GetReturnType(), args[0]->GetReturnType(),
		                                          AnsiEnabled(context));
	}
	if (args.size() == 3 && (compatible || InStrictDialect(context))) {
		auto target = args[0]->GetReturnType(), source = args[2]->GetReturnType();
		bool ansi = AnsiEnabled(context);
		if (!compatible) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter 3 of %s requires "
			                      "(\"%s\" or \"VOID\"), not \"%s\".", CORE::Name,
			                      StringUtil::Upper(SparkTypeName(target)), StringUtil::Upper(SparkTypeName(source)));
		}
		// LIST/MAP logical types carry no Spark containsNull/valueContainsNull bits. Reject known
		// type mismatches above, but leave the original default with the core binder for nested casts.
		if (source != target && !IsNull(source) && !source.IsNested() && !target.IsNested()) {
			Builder b(context);
			// Some Spark cast expressions reference their input again for diagnostics.
			if (args[2]->IsVolatile() || ContainsSubquery(*args[2])) {
				vector<ExprP> inputs;
				inputs.push_back(std::move(args[2]));
				auto ref = make_uniq<BoundReferenceExpression>(source, 0);
				auto cast = CastScalarOffsetDefault(b, std::move(ref), target, ansi);
				args[2] = InvokeBoundValues(b, std::move(cast), std::move(inputs));
			} else {
				args[2] = CastScalarOffsetDefault(b, std::move(args[2]), target, ansi);
			}
		}
	}
	if (POSTFIX && args.size() >= 2) {
		if (!args[1]->IsFoldable()) {
			throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The offset of %s must be a foldable INT.",
			                      CORE::Name);
		}
		// Catalyst folds the required frame bound during analysis, including failing ANSI casts.
		// A typed INT NULL survives analysis but cannot execute. Never fold the value or default here.
		Builder b(context);
		auto value = ExpressionExecutor::EvaluateScalar(context, *args[1]);
		args[1] = value.IsNull() ? b.Cast(b.Call("error", b.Constant(Value("Window offset is NULL"))), LogicalType::BIGINT)
		                         : b.Constant(std::move(value));
	}
	static const auto core_bind = CORE::GetFunction().GetBindCallback();
	return core_bind(input);
}

template <class CORE>
static void RegisterPostfixOffsetWindow(ExtensionLoader &loader) {
	auto function = CORE::GetFunction();
	function.SetName(Identifier(string("postfix_") + CORE::Name));
	// Bind the original Spark offset type, not a value already coerced to DuckDB's BIGINT.
	function.GetSignature().GetParameter(1).SetType(LogicalType::ANY);
	function.SetBindCallback(BindOffsetWindow<CORE, true>);
	loader.RegisterFunction(std::move(function));
}

//! one_row_value(e): an inlined one-row scalar subquery (spark_semantics.cpp, OptimizeOneRowRelationSubquery) whose
//! expression would otherwise be a literal or foldable. Spark analyzes the ScalarSubquery, which is neither, so the
//! value passes through a volatile function: binders that look for constants (literal precision, foldable arguments)
//! see what Spark's analyzer sees. Executes as a reference to its argument.
void OneRowValueFunction(DataChunk &args, ExpressionState &, Vector &result) {
	result.Reference(args.data[0]);
}

unique_ptr<FunctionData> BindOneRowValue(BindScalarFunctionInput &input) {
	auto &args = input.GetArguments();
	auto type = args[0]->GetReturnType();
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		type = IntegerLiteral::GetType(type);
	} else if (type.id() == LogicalTypeId::STRING_LITERAL) {
		type = LogicalType::VARCHAR;
	}
	input.GetBoundFunction().GetArguments()[0] = type;
	input.GetBoundFunction().SetReturnType(type);
	return nullptr;
}


//! date_add_days / date_sub_days(date, days): DateAdd / DateSub add the days as a plain Int (start + days wraps on
//! overflow, under ANSI too); only the wrapped values DuckDB cannot hold (its infinities and the minimum INT) fail
template <bool SUB>
void DateAddDaysKernel(DataChunk &args, ExpressionState &, Vector &result) {
	BinaryExecutor::Execute<date_t, int32_t, date_t>(args.data[0], args.data[1], result, args.size(),
	                                                 [](date_t date, int32_t days) {
		                                                 auto start = uint32_t(date.days);
		                                                 auto delta = uint32_t(days);
		                                                 auto day = int32_t(SUB ? start - delta : start + delta);
		                                                 date_t out(day);
		                                                 if (!out.IsFinite() ||
		                                                     day == NumericLimits<int32_t>::Minimum()) {
			                                                 throw OutOfRangeException("Date out of range");
		                                                 }
		                                                 return out;
	                                                 });
}

void RegisterSparkFunctions(ExtensionLoader &loader) {
	RegisterPostfixOffsetWindow<LagFun>(loader);
	RegisterPostfixOffsetWindow<LeadFun>(loader);
	auto lag = LagFun::GetFunction(), lead = LeadFun::GetFunction();
	lag.SetBindCallback(BindOffsetWindow<LagFun>);
	lead.SetBindCallback(BindOffsetWindow<LeadFun>);
	loader.RegisterFunction(std::move(lag));
	for (auto sub : {false, true}) {
		ScalarFunction days(Identifier(sub ? "date_sub_days" : "date_add_days"), {LogicalType::DATE, LogicalType::INTEGER},
		                    LogicalType::DATE, sub ? DateAddDaysKernel<true> : DateAddDaysKernel<false>);
		days.SetFallible();
		loader.RegisterFunction(days);
	}
	loader.RegisterFunction(std::move(lead));
	loader.RegisterCastFunction(InvalidByFilterType(), LogicalType::BOOLEAN, RejectByFilterCast);
	AggregateFunctionSet window_error {Identifier("by_window_error")};
	window_error.AddFunction(AggregateFunction(vector<LogicalType>(5, LogicalType::ANY), LogicalType::ANY, nullptr,
	                                           nullptr, nullptr, nullptr, nullptr, FunctionNullHandling::SPECIAL_HANDLING,
	                                           nullptr, BindByWindowError));
	loader.RegisterFunction(window_error);
	for (auto name : {"every", "some", "any"}) {
		AggregateFunctionSet set {Identifier(name)};
		set.AddFunction(AggregateFunction({LogicalType::BOOLEAN}, LogicalType::BOOLEAN, nullptr, nullptr, nullptr,
		                                  nullptr, nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
		                                  BindBoolAggregate));
		loader.RegisterFunction(set);
		AddSparkOverride(name);
		AddSparkOverride(string("aggregate_") + name);
	}
	for (auto name : {"min_by", "max_by"}) {
		AggregateFunctionSet set {Identifier(name)};
		set.AddFunction(AggregateFunction({LogicalType::ANY, LogicalType::ANY}, LogicalType::ANY, nullptr, nullptr,
		                                  nullptr, nullptr, nullptr, FunctionNullHandling::SPECIAL_HANDLING, nullptr,
		                                  BindByAggregate));
		loader.RegisterFunction(set);
		AddSparkOverride(name);
	}
	TableFunction describe("describe_relation", FunctionSignature().AddPositionalOnly("relation", LogicalType::VARCHAR),
	                       nullptr, nullptr);
	describe.bind_replace = DescribeRelation;
	loader.RegisterFunction(describe);
	vector<pair<string, function_bind_expression_t>> dispatchers = {
	    {"add", BindAdd},
	    {"subtract", BindSubtract},
	    {"multiply", BindMultiply},
	    {"divide", BindDivide},
	    {"try_divide_impl", BindTryDivide},
	    {"div", BindDiv},
	    {"remainder", BindRemainder},
	    {"mod", BindRemainder},
	    {"negative", BindNegative},
	    {"positive", BindPositive},
	    {"zero_key", BindZeroKey},
	    {"binary_collated", BindBinaryCollated},
	    {"like_op", BindLikeOperator<false, false>},
	    {"not_like_op", BindLikeOperator<true, false>},
	    {"ilike_op", BindLikeOperator<false, true>},
	    {"not_ilike_op", BindLikeOperator<true, true>},
	    {"simple_sort_key", BindSimpleSortKey},
	    {"sort_array_simple_key", BindSortArraySimpleKey},
	    {"collect_set_input", BindCollectSetInput},
	    {"order_key", BindOrderKey},
	    {"generator_over_window", BindGeneratorOverWindow},
	    {"interval_range_cast", BindIntervalRangeCast},
	    {"interval_typed", BindIntervalTyped},
	    {"greatest_value", BindExtreme<true>},
	    {"least_value", BindExtreme<false>},
	    {"narrow_int", BindNarrowInt},
	    {"grouping_id_result", BindGroupingIdResult},
	    {"comparator_sort", BindComparatorSort},
	    {"size_of_constructor", BindSizeOfConstructor},
	    {"histogram_x", BindHistogramX},
	    {"histogram_input", BindHistogramInput},
	    {"interval_literal_error", BindIntervalLiteralError},
	    {"analysis_error", BindAnalysisError},
	    {"as_type_of", BindAsTypeOf},
	    {"implicit_as", BindImplicitAs},
	    {"range_offset", BindRangeOffset},
	    {"range_frame_empty", BindRangeFrameEmpty},
	    {"ansi_flag", BindAnsiFlag},
	    {"days_arg", BindDaysArg},
	    {"invalid_literal_days", BindInvalidLiteralDays},
	    {"seconds_exact", BindSecondsExact},
	    {"comparator_result", BindComparatorResult},
	    {"cmp_eq", BindComparison<ExpressionType::COMPARE_EQUAL>},
	    {"cmp_ne", BindComparison<ExpressionType::COMPARE_NOTEQUAL>},
	    {"cmp_lt", BindComparison<ExpressionType::COMPARE_LESSTHAN>},
	    {"cmp_gt", BindComparison<ExpressionType::COMPARE_GREATERTHAN>},
	    {"cmp_le", BindComparison<ExpressionType::COMPARE_LESSTHANOREQUALTO>},
	    {"cmp_ge", BindComparison<ExpressionType::COMPARE_GREATERTHANOREQUALTO>},
	    {"cmp_nsafe", BindComparison<ExpressionType::COMPARE_NOT_DISTINCT_FROM>},
	    {"op_bit_and", BindBitAnd},
	    {"op_bit_or", BindBitOr},
	    {"op_bit_xor", BindBitXor},
	    {"op_bit_not", BindBitNot},
	    {"as_date", BindAsType<LogicalTypeId::DATE>},
	    {"as_timestamp", BindAsTimestamp<false>},
	    {"as_timestamp_try", BindAsTimestamp<true>},
	    {"as_timestamp_gap", BindAsTimestampGap},
	    {"as_date_text", BindAsParsedText<0>},
	    {"as_timestamp_gap_text", BindAsParsedText<1>},
	    {"as_timestamp_text", BindAsParsedText<2>},
	    {"wall_to_instant_text", BindWallToInstantText},
	    {"wall_to_instant", BindWallToInstant},
	    {"unix_wall_to_instant", BindUnixWallToInstant},
	    {"ntz_value", BindNtzValue},
	    {"instant_wall", BindInstantWall},
	    {"session_wall_instant", BindSessionWallInstant},
	    {"instant_zone_wall", BindInstantZoneWall},
	    {"session_utc_or", BindSessionUtcOr<false>},
	    {"session_exact_utc_or", BindSessionUtcOr<true>},
	    {"as_double", BindAsType<LogicalTypeId::DOUBLE>},
	    {"as_round_operand", BindAsRoundOperand},
	    {"round_value", BindRoundValue<false>},
	    {"bround_value", BindRoundValue<true>},
	    {"atan2", BindAtan2},
	    {"cbrt", BindCbrt},
	    {"typed_literal", BindTypedLiteral},
	    {"floating_literal",
	     [](FunctionBindExpressionInput &input) {
		     CheckArgs(input, "floating_literal", 1, 1);
		     return Arg(input, 0);
	     }},
	    {"limit_value", BindLimitValue},
	    {"check_arg", BindCheckArg},
	    {"elem_interval_check", BindElemIntervalCheck},
	    {"strict_no_interval", BindStrictNoInterval},
	    {"unname_struct", BindUnnameStruct},
	    {"array_widen", BindArrayWiden},
	    {"map_zip_keys", BindMapZipKeys},
	    {"nanvl_impl", BindNanvl},
	    {"strict_interval_mix", BindStrictIntervalMix},
	    {"merge_type_check", BindMergeTypeCheck},
	    {"range_bound", BindRangeBound},
	    {"stack_count_error", BindStackCountError},
	    {"regexp_extract_index", BindRegexpExtractIndex},
	    {"percentile_accuracy", BindPercentileAccuracy},
	    {"non_foldable_error", BindNonFoldableError},
	    {"overlay_replace", BindOverlayReplace},
	    {"format_arg", BindFormatArg},
	    {"json_zoned", BindJsonZoned},
	    {"ignore_args", BindIgnoreArgs},
	    {"json_tuple_arg", BindJsonTupleArg},
	    {"timestamp_literal", BindTimestampLiteral},
	    {"by_filter", BindByFilter},
	    {"no_ntz_arg", BindNoNtzArg},
	    {"as_double_param", BindAsDoubleParam},
	    {"as_sum_operand", BindAsSumOperand},
	    {"parse_with_format", BindParseWithFormat<>},
	    {"parse_ltz_with_format", BindParseWithFormat<true>},
	    {"pivot_key", BindPivotKey},
	    {"as_long", BindAsType<LogicalTypeId::BIGINT>},
	    {"as_int", BindAsType<LogicalTypeId::INTEGER>},
	    {"as_string", BindAsType<LogicalTypeId::VARCHAR>},
	    {"as_boolean", BindAsType<LogicalTypeId::BOOLEAN>},
	    {"as_binary", BindAsBinary},
	    {"hex", BindHex},
	    {"bitmap_bit_position", BindBitmapCoordinate<true>},
	    {"bitmap_bucket_number", BindBitmapCoordinate<false>},
	    {"size", BindSize},
	    {"date_part_value", BindDatePart},
	    {"cardinality", BindSize},
	    {"reverse", BindReverse},
	    {"length", BindLength},
	    {"regexp_like_value", BindRegexpLikeValue},
	    {"len", BindLength},
	    {"char_length", BindLength},
	    {"character_length", BindLength},
	    {"octet_length_impl", BindByteLength},
	    {"element_at", BindElementAt<false>},
	    {"try_element_at", BindElementAt<true>},
	    {"current_database", BindCurrentDatabase},
	    {"current_schema", BindCurrentDatabase},
	    {"concat_ws_arg", BindConcatWsArg},
	    {"sequence", BindSequence},
	    {"case_when", BindCaseWhen<false>},
	    {"if_value", BindCaseWhen<true>},
	    {"join_condition", BindJoinCondition},
	    {"array_pair", BindArrayPair},
	    {"filter_predicate", BindFilterPredicate},
	    {"as_text_or_binary", BindAsTextOrBinary},
	    {"default_pad", BindDefaultPad},
	    {"pad_text_or_binary", BindPadTextOrBinary},
	    {"percentile_disc_pick", BindPercentileDiscPick},
	    {"percentile_cont_pick", BindPercentileContPick},
	    {"abs", BindAbs},
	    {"sign", BindSign},
	    {"signum", BindSign},
	    {"as_number", BindAsNumber},
	    {"from_number", BindFromNumber},
	    {"try_add", BindTryAdd},
	    {"try_subtract", BindTrySubtract},
	    {"try_multiply", BindTryMultiply},
	    {"concat_ws_impl", BindConcatWs},
	    {"concat_op", BindConcat},
	    {"concat", BindConcat},
	    {"subscript", BindSubscript},
	    {"get_value", BindGet},
	    {"get_field", BindGetField},
	    {"identifier_field", BindGetField},
	    {"cast_value", BindCastValue},
	    {"try_cast_value", BindTryCastValue},
	    {"floor_value", BindFloorCeil<false>},
	    {"ceil_value", BindFloorCeil<true>},
	    {"floor_scale_value", BindFloorCeilScale<false>},
	    {"ceil_scale_value", BindFloorCeilScale<true>},
	    {"to_number_value", BindToNumber<false>},
	    {"percentile_result", BindPercentileResult},
	    {"pad_operand", BindPadOperand},
	    {"as_string_constant", BindAsStringConstant},
	    {"shiftleft", BindShift<0>},
	    {"elem_array", BindArrayElementArg<true>},
	    {"elem_value", BindArrayElementArg<false>},
	    {"shiftright", BindShift<1>},
	    {"shiftrightunsigned", BindShift<2>},
	    {"try_to_number_value", BindToNumber<true>},
	    {"typeof", BindTypeOf},
	    {"array", BindArray},
	    {"coalesce_value", BindCoalesceValue},
	    {"ifnull_value", BindCoalesceValue},
	    {"in_list_value", BindInListValue},
	    {"map_from_arrays", BindMapFromArrays},
	    {"map_ctor", BindMapCtor},
	    {"map_contains_key_value", BindMapContainsKey},
	    {"map_concat", BindMapConcat},
	    {"conf_bool", BindConfBool},
	    {"elt_list", BindEltList},
	    {"elt_value", BindElt},
	    {"insert_by_name", BindInsertByName},
	    {"insert_store_check", BindInsertStoreCheck},
	    {"elt_index", BindEltIndex},
	    {"map_from_entries_value", BindMapFromEntries},
	    {"map_from_entries", BindMapFromEntries},
	    {"inline_rows", BindInlineRows},
	    {"__stack_list", BindStackList},
	    {"stack_rows", BindStackRows},
	    {"inline_outer_rows", BindInlineOuterRows},
	    {"inline_as_rows", BindInlineAsRows<false>},
	    {"inline_outer_as_rows", BindInlineAsRows<true>},
	};
	loader.RegisterFunction(SparkKernelCatalogEntry());
	{
		ScalarFunction one_row(Identifier("one_row_value"), {LogicalType::ANY}, LogicalType::ANY, OneRowValueFunction,
		                       BindOneRowValue);
		one_row.SetStability(FunctionStability::VOLATILE);
		one_row.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		loader.RegisterFunction(one_row);
	}
	{
		// spark.sql.crossJoin.enabled=false: the pre-bind pass marks a SELECT with a cartesian product; the
		// pre-optimizer pass raises the error (see CartesianProductErrorPlan), the kernel is the fallback
		ScalarFunction cartesian(Identifier("cartesian_product_error"), {LogicalType::VARCHAR}, LogicalType::BOOLEAN,
		                         CartesianProductErrorKernel);
		cartesian.SetStability(FunctionStability::VOLATILE);
		loader.RegisterFunction(cartesian);
	}
	{
		ScalarFunction size(Identifier("spark_kernel_registry_size"), {}, LogicalType::BIGINT, KernelRegistrySize);
		size.SetStability(FunctionStability::VOLATILE);
		loader.RegisterFunction(size);
	}
	for (auto &entry : dispatchers) {
		DispatcherBinds()[entry.first] = entry.second;
		auto function = Dispatcher(entry.first, ClassifiedBind);
		if (entry.first == "subtract") {
			function.SetBindCallback(BindSubtractDateText);
		}
		RegisterFallible(loader, std::move(function));
		AddSparkOverride(entry.first);
	}
	vector<pair<string, function_bind_expression_t>> datetime_dispatchers = {
	    {"timestampadd_impl", BindTimestampAdd},
	    {"calendar_interval_cast", BindCalendarIntervalCast},
	    {"timestampdiff_impl", BindTimestampDiff},
	    {"make_interval", BindMakeInterval},
	    {"raise_error", BindRaiseError},
	};
	for (auto &entry : datetime_dispatchers) {
		DispatcherBinds()[entry.first] = entry.second;
		RegisterFallible(loader, Dispatcher(entry.first, ClassifiedBind));
		AddSparkOverride(entry.first);
	}
	RegisterFallible(loader, Dispatcher("__spark_bind_error", BindSparkBindError));
	RegisterFallible(loader, Dispatcher("__spark_identifier", BindSparkIdentifier));
	RegisterFallible(loader, Dispatcher("__named_struct", BindNamedStruct));
	RegisterFallible(loader, ExplodeRowsFunction<false, false>("explode_rows"));
	RegisterFallible(loader, ExplodeRowsFunction<false, true>("explode_outer_rows"));
	RegisterFallible(loader, ExplodeRowsFunction<true, false>("posexplode_rows"));
	RegisterFallible(loader, ExplodeRowsFunction<true, true>("posexplode_outer_rows"));
	RegisterFallible(loader, ExplodeRowsFunction<false, false>("explode_as_rows", true));
	RegisterFallible(loader, ExplodeRowsFunction<false, true>("explode_outer_as_rows", true));
	RegisterFallible(loader, ExplodeRowsFunction<true, false>("posexplode_as_rows", true));
	RegisterFallible(loader, ExplodeRowsFunction<true, true>("posexplode_outer_as_rows", true));
	for (int start = 0; start <= 5; start++) {
		for (int end = start; end <= 5; end++) {
			if ((start < 2) != (end < 2)) {
				continue; // not a range: year-month (0, 1) and day-time (2 .. 5) fields do not mix
			}
			loader.RegisterCastFunction(
			    SparkIntervalType(start, end), LogicalType::VARCHAR,
			    BoundCastInfo(IntervalRangeToVarcharCast, make_uniq<IntervalRangeCastData>(start, end)));
		}
	}
	PlannerExtension planner;
	planner.post_bind_function = SparkPostBind;
	PlannerExtension::Register(DBConfig::GetConfig(loader.GetDatabaseInstance()), planner);
	OptimizerExtension pre_optimizer;
	pre_optimizer.pre_optimize_function = SparkPreOptimize;
	OptimizerExtension::Register(DBConfig::GetConfig(loader.GetDatabaseInstance()), pre_optimizer);
}

void SparkTrackErrorClasses(ClientContext &context) {
	auto state = context.registered_state->GetOrCreate<SparkErrorClassState>("spark_error_classes");
	state->strict = InStrictDialect(context);
}

void SparkSetAnsiStringCombine(ClientContext &context, bool value) {
	auto state = context.registered_state->GetOrCreate<SparkErrorClassState>("spark_error_classes");
	state->ansi_string_combine = value;
}

bool SparkAnsiStringCombineEverywhere(ClientContext &context) {
	auto state = context.registered_state->Get<SparkErrorClassState>("spark_error_classes");
	return state && state->ansi_string_combine.load();
}

bool SparkAnsiEnabled(ClientContext &context) {
	return AnsiEnabled(context);
}

unique_ptr<Expression> BindSparkKernel(ClientContext &context, ScalarFunction function,
                                       vector<unique_ptr<Expression>> args) {
	return BindSparkKernelImpl(context, std::move(function), std::move(args));
}

bool SparkJavaEqualsIgnoreCase(const string &a, const string &b) {
	return SparkFieldEqualsIgnoreCase(a, b);
}

string SparkTypeDisplayName(const LogicalType &type) {
	return SparkTypeName(type);
}

unique_ptr<Expression> BindSharingSubqueries(FunctionBindExpressionInput &input, const function_bind_expression_t &bind) {
	return BindSharingSubqueriesImpl(input, bind);
}

bool HasArgTypeRule(const string &lower_name, idx_t position) {
	return HasArgTypeRuleImpl(lower_name, position);
}

bool ArgTypeRuleAcceptsConstructor(const string &lower_name, idx_t position, const string &constructor) {
	auto entry = ArgTypeRules().find(lower_name + "/" + to_string(position));
	if (entry == ArgTypeRules().end()) {
		return false;
	}
	uint32_t kind = constructor == "array"    ? ArgKind::LIST
	                : constructor == "map"    ? ArgKind::MAP
	                : constructor == "struct" ? ArgKind::STRUCT
	                                          : 0;
	return kind != 0 && !(entry->second & kind);
}

bool HasArgTypeSpec(const string &lower_name, idx_t arity, idx_t position) {
	return HasArgSpec(lower_name, arity, position);
}

bool ArgSpecAcceptsLiteral(const string &lower_name, idx_t arity, idx_t position, LiteralKind kind, const string &text) {
	auto spec = FindArgSpec(lower_name, arity, position);
	if (!spec || HasConstantValueCheck(lower_name, position)) {
		return false;
	}
	LogicalType type;
	if (kind == LiteralKind::STRING) {
		type = LogicalType::VARCHAR;
	} else if (kind == LiteralKind::BOOLEAN) {
		type = LogicalType::BOOLEAN;
	} else if (kind == LiteralKind::INTEGER && text.size() < 10 && text.find('_') == string::npos) {
		type = LogicalType::INTEGER;
	} else {
		return false;
	}
	return SpecAccepts(spec->type, type);
}

bool HasArgTypeRows(const string &lower_name) {
	static const auto names = [] {
		unordered_set<string> set;
		for (auto &row : ARG_SPEC_ROWS) {
			set.insert(row.function);
		}
		for (auto &rule : ARG_TYPE_RULES) {
			set.insert(rule.function);
		}
		set.insert("min");
		set.insert("max");
		return set;
	}();
	return names.count(lower_name) > 0;
}

bool SparkFunctionNotFoldable(const string &lower_name) {
	return SparkFunctionNotFoldableImpl(lower_name);
}

const SparkConstantArgument *FindSparkConstantArgument(const string &lower_name, idx_t arity, idx_t position) {
	return FindSparkConstantArgumentImpl(lower_name, arity, position);
}

const char *FindSparkNullArgumentError(const string &lower_name, idx_t arity, idx_t position) {
	static const auto rows = [] {
		unordered_map<string, vector<const SparkNullArgument *>> map;
		for (auto &row : SPARK_NULL_ARGS) {
			map[row.function].push_back(&row);
		}
		return map;
	}();
	auto entry = rows.find(lower_name);
	if (entry == rows.end()) {
		return nullptr;
	}
	for (auto row : entry->second) {
		if (row->arity == arity && row->position == position) {
			return row->error;
		}
	}
	return nullptr;
}

bool HasSparkConstantArguments(const string &lower_name) {
	static const auto names = [] {
		unordered_set<string> set;
		for (auto &row : SPARK_CONSTANT_ARGS) {
			set.insert(row.function);
		}
		return set;
	}();
	return names.count(lower_name) > 0;
}

bool IsSparkIntString(const string &text) {
	int64_t value;
	int32_t narrowed;
	return ParseSparkIntegral(text, value, false) && TryCast::Operation(value, narrowed);
}

string SparkTypeNameOf(const LogicalType &type) {
	return SparkTypeName(type);
}

//! The column name Spark gives an interval literal (its Literal.sql: `INTERVAL '05' HOUR`, `INTERVAL '1 02' DAY TO
//! HOUR`, `INTERVAL '3 months 1 hours'`), from the literal as the tokenizer hands it to interval_typed(literal, range):
//! DuckDB's own interval literal, `to_<unit>(CAST(trunc(CAST(<number> AS DOUBLE)) AS <int>))` or
//! `CAST('<text>' AS INTERVAL)`. The value is computed from those constants and printed as CAST(... AS STRING) prints
//! it. False for another shape.
bool SparkIntervalLiteralName(const ParsedExpression &literal, const string &range, string &out) {
	interval_t value;
	if (literal.GetExpressionClass() == ExpressionClass::CAST) {
		auto &cast = literal.Cast<CastExpression>();
		if (cast.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
			return false;
		}
		auto text = cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue();
		if (text.type().id() != LogicalTypeId::VARCHAR || text.IsNull()) {
			return false;
		}
		string error;
		if (!Interval::FromCString(StringValue::Get(text).c_str(), StringValue::Get(text).size(), value, &error, false)) {
			return false;
		}
	} else if (literal.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &func = literal.Cast<FunctionExpression>();
		auto unit = StringUtil::Lower(func.FunctionName().GetIdentifierName());
		if (func.GetArguments().size() != 1) {
			return false;
		}
		// the one constant of the argument: CAST(trunc(CAST(<number> AS DOUBLE)) AS <int>), or CAST(<number> AS DOUBLE)
		// for a unit that keeps fractions (SECOND)
		const ParsedExpression *node = &func.GetArguments()[0].GetExpression();
		bool truncated = false;
		while (node->GetExpressionClass() != ExpressionClass::CONSTANT) {
			if (node->GetExpressionClass() == ExpressionClass::CAST) {
				node = &node->Cast<CastExpression>().Child();
			} else if (node->GetExpressionClass() == ExpressionClass::FUNCTION &&
			           node->Cast<FunctionExpression>().GetArguments().size() == 1 &&
			           StringUtil::CIEquals(node->Cast<FunctionExpression>().FunctionName().GetIdentifierName(), "trunc")) {
				truncated = true;
				node = &node->Cast<FunctionExpression>().GetArguments()[0].GetExpression();
			} else {
				return false;
			}
		}
		double number;
		if (!node->Cast<ConstantExpression>().GetLiteral().ToValue().DefaultTryCastAs(LogicalType::DOUBLE)) {
			return false;
		}
		number = node->Cast<ConstantExpression>().GetLiteral().ToValue().DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
		if (truncated) {
			number = std::trunc(number);
		}
		if (!(std::fabs(number) < 9.2e15)) {
			return false;
		}
		auto n = int64_t(number);
		value = interval_t();
		if (!truncated && number != std::trunc(number)) {
			// fractional seconds / milliseconds (to_seconds / to_milliseconds of a DOUBLE): exact to the microsecond
			if (unit != "to_seconds" && unit != "to_milliseconds") {
				return false;
			}
			value.micros = int64_t(
			    std::llround(number * (unit == "to_seconds" ? Interval::MICROS_PER_SEC : Interval::MICROS_PER_MSEC)));
			number = 0;
			n = 0;
			unit = "fraction";
		}
		if (unit == "to_years") {
			value.months = int32_t(n * 12);
		} else if (unit == "to_months") {
			value.months = int32_t(n);
		} else if (unit == "to_weeks") {
			value.days = int32_t(n * 7);
		} else if (unit == "to_days") {
			value.days = int32_t(n);
		} else if (unit == "to_hours") {
			value.micros = n * Interval::MICROS_PER_HOUR;
		} else if (unit == "to_minutes") {
			value.micros = n * Interval::MICROS_PER_MINUTE;
		} else if (unit == "to_seconds") {
			value.micros = n * Interval::MICROS_PER_SEC;
		} else if (unit == "to_milliseconds") {
			value.micros = n * Interval::MICROS_PER_MSEC;
		} else if (unit == "to_microseconds") {
			value.micros = n;
		} else if (unit != "fraction") {
			return false;
		}
	} else {
		return false;
	}
	if (range == "CALENDAR") {
		out = "INTERVAL '" + CalendarIntervalString(value) + "'";
		return true;
	}
	int start, end;
	if (!IntervalRangeFields(range, start, end)) {
		return false;
	}
	out = AnsiIntervalString(value, start, end);
	return true;
}

struct SparkLiteralNamesState : public ClientContextState {
	unordered_set<string> zoned_timestamps;
};

void SparkNoteZonedTimestampLiteral(ClientContext &context, const string &text) {
	auto state = context.registered_state->GetOrCreate<SparkLiteralNamesState>("spark_literal_names");
	if (state->zoned_timestamps.size() > 10000) {
		state->zoned_timestamps.clear();
	}
	state->zoned_timestamps.insert(text);
}

bool SparkIsZonedTimestampLiteral(ClientContext &context, const string &text) {
	auto state = context.registered_state->Get<SparkLiteralNamesState>("spark_literal_names");
	return state && state->zoned_timestamps.count(text);
}

bool SparkHasZonedTimestampLiterals(ClientContext &context) {
	auto state = context.registered_state->Get<SparkLiteralNamesState>("spark_literal_names");
	return state && !state->zoned_timestamps.empty();
}

} // namespace duckdb
