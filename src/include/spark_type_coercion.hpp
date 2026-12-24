//===----------------------------------------------------------------------===//
// Spark's common-type and implicit-cast rules (TypeCoercion.scala, DecimalPrecision.scala at v3.5.10), over DuckDB's
// LogicalType as the Spark dialects use it (TIMESTAMP_NTZ and the interval ranges are alias types).
//
// One implementation for every context that needs a common type outside function arguments: UNION / INTERSECT /
// EXCEPT (WidenSetOperationTypes), IN lists and IN subqueries (InConversion), CASE / IF / coalesce (CaseWhenCoercion,
// IfCoercion, FunctionArgumentConversion), binary operators (ImplicitTypeCasts), the binary array functions
// (findTightestCommonType) and DuckDB's own type unification in the Spark dialects (spark_types.cpp).
//
// The rule set is an object with two implementations: TypeCoercion (spark.sql.ansi.enabled=false) and
// AnsiTypeCoercion.scala (ANSI mode), selected per session by SparkCoercionRules.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"

namespace duckdb {

//! Java's String.equalsIgnoreCase on field names (spark_functions.cpp)
bool SparkJavaEqualsIgnoreCase(const string &a, const string &b);

class ClientContext;

namespace spark {

//! Spark's DataType classes as the dialects represent them in DuckDB
enum class SparkTypeClass : uint8_t {
	NULL_TYPE, // NullType (VOID): an untyped NULL
	BOOLEAN,
	BYTE,
	SHORT,
	INT,
	LONG,
	FLOAT,
	DOUBLE,
	DECIMAL,
	STRING,
	BINARY,
	DATE,
	TIMESTAMP,
	TIMESTAMP_NTZ,
	YEAR_MONTH_INTERVAL,
	DAY_TIME_INTERVAL,
	CALENDAR_INTERVAL,
	ARRAY,
	MAP,
	STRUCT,
	//! no Spark type the rules know: a plain INTERVAL whose range is not known, DuckDB-only types, ...
	UNKNOWN
};

SparkTypeClass ClassifySparkType(const LogicalType &type);
bool IsSparkIntegral(SparkTypeClass c);
bool IsSparkNumeric(SparkTypeClass c);
//! Spark's AtomicType (numbers, strings, binary, boolean, datetimes and the ANSI intervals)
bool IsSparkAtomic(SparkTypeClass c);
//! the type (or one nested in it) has no class the rules know
bool HasUnknownSparkType(const LogicalType &type);

//! The outcome of a common-type search: a type, no type (Spark's analysis error), or a type the model does not cover
//! (the caller keeps DuckDB's behaviour)
enum class CoercionResult : uint8_t { FOUND, NONE, UNKNOWN };

//! A set of Spark's coercion rules (TypeCoercionBase). Spark's Option[DataType] is a CoercionResult with `out`.
class SparkTypeCoercion {
public:
	virtual ~SparkTypeCoercion() = default;

	//! findTightestCommonType: no precision loss, no string promotion, a decimal only when it holds the integer
	virtual CoercionResult TightestCommonType(const LogicalType &a, const LogicalType &b, LogicalType &out) const;
	//! findWiderTypeForTwo
	virtual CoercionResult WiderTypeForTwo(const LogicalType &a, const LogicalType &b, LogicalType &out) const;
	//! findWiderTypeWithoutStringPromotionForTwo
	virtual CoercionResult WiderTypeWithoutStringPromotionForTwo(const LogicalType &a, const LogicalType &b,
	                                                           LogicalType &out) const;
	//! findWiderCommonType (the types with a string first, then left to right)
	virtual CoercionResult WiderCommonType(const vector<LogicalType> &types, LogicalType &out) const;
	//! findWiderTypeWithoutStringPromotion (left to right)
	virtual CoercionResult WiderTypeWithoutStringPromotion(const vector<LogicalType> &types, LogicalType &out) const;

	//! findWiderTypeForDecimal: a decimal with an integral type or a decimal widens (DecimalPrecision.widerDecimalType),
	//! with FLOAT / DOUBLE it is a DOUBLE
	CoercionResult WiderTypeForDecimal(const LogicalType &a, const LogicalType &b, LogicalType &out) const;

protected:
	//! findTightestCommonType without the complex types (findTypeForComplex)
	CoercionResult TightestCommonTypeAtom(const LogicalType &a, const LogicalType &b, LogicalType &out) const;
	//! stringPromotion (non-ANSI): a string with an atomic type other than BINARY and BOOLEAN is a string
	virtual CoercionResult StringPromotion(const LogicalType &a, const LogicalType &b, LogicalType &out) const;

	//! whether a common map key type `to` of key types `from` is allowed (findTypeForComplex drops a key type a cast
	//! could make NULL, Cast.forceNullable); the default rules never widen a key to such a type
	virtual bool MapKeyAllowed(const LogicalType &from, const LogicalType &to) const {
		return true;
	}

	using TwoTypeRule = CoercionResult (SparkTypeCoercion::*)(const LogicalType &, const LogicalType &,
	                                                          LogicalType &) const;
	//! findTypeForComplex: arrays, maps and structs (same field count, field names equal case-insensitively, the
	//! first type's names kept) element-wise with `rule`
	CoercionResult TypeForComplex(const LogicalType &a, const LogicalType &b, LogicalType &out, TwoTypeRule rule) const;
};

//! The rule set of the session: TypeCoercion, or AnsiTypeCoercion under spark.sql.ansi.enabled=true
const SparkTypeCoercion &SparkCoercionRules(ClientContext &context);
//! Spark's TypeCoercion (spark.sql.ansi.enabled=false)
const SparkTypeCoercion &SparkDefaultCoercion();
//! Spark's AnsiTypeCoercion (spark.sql.ansi.enabled=true)
const SparkTypeCoercion &SparkAnsiCoercion();

//! DecimalPrecision.widerDecimalType: max(s1, s2) fraction digits and max(p1 - s1, p2 - s2) integer digits, bounded to
//! precision 38 (the fraction digits are kept and integer digits dropped)
LogicalType SparkWiderDecimalType(uint8_t p1, uint8_t s1, uint8_t p2, uint8_t s2);
//! DecimalType.forType of an integral class (3, 5, 10, 20 digits)
LogicalType SparkDecimalForIntegral(SparkTypeClass c);

//! Cast.forceNullable: a cast from `from` to `to` can make a value NULL (or fail under ANSI)
bool SparkCastForceNullable(const LogicalType &from, const LogicalType &to);
//! DataType.equalsStructurally (nullability ignored): the same shape and leaf types, field names ignored
bool SparkEqualsStructurally(const LogicalType &a, const LogicalType &b);
//! DataTypeUtils.sameType: equal types with field names compared case-insensitively
bool SparkSameType(const LogicalType &a, const LogicalType &b);
//! the type is or contains a MAP (CheckAnalysis.hasMapType)
bool SparkHasMapType(const LogicalType &type);
//! RowOrdering.isOrderable / TypeUtils.checkForOrderingExpr: atomic types, NULL, and arrays and structs of orderable
//! types (no MAP, no CalendarInterval)
bool SparkIsOrderable(const LogicalType &type);

} // namespace spark
} // namespace duckdb
