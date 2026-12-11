// Type unification rules (LogicalType::TryGetMaxLogicalType) that follow Spark in the spark / spark_strict dialects
// and DuckDB everywhere else:
//  - two DECIMALs widen like Spark's DecimalPrecision.widerDecimalType (spark_type_coercion.cpp): the fraction digits
//    are kept and integer digits dropped beyond precision 38 (DECIMAL(38,0) with DECIMAL(38,18) is DECIMAL(38,18)),
//    where DuckDB keeps the integer digits and drops fraction digits
//  - an integer literal next to TINYINT / SMALLINT is an INT (DuckDB lets the literal adapt to the narrower type)
// They matter for VALUES lists, UNION, IN lists and everything else DuckDB binds with a common type.

#include "spark_dialect.hpp"

#include <typeinfo>
#include "spark_type_coercion.hpp"

#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/combine_types_rule.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {

bool InSparkDialect(optional_ptr<ClientContext> context) {
	if (!context) {
		return false;
	}
	auto &dialect = ClientConfig::GetConfig(*context).current_dialect;
	return dialect.has_value() && (*dialect == "spark" || *dialect == "spark_strict");
}

bool MatchesDecimals(const LogicalType &left, const LogicalType &right) {
	return left.id() == LogicalTypeId::DECIMAL && right.id() == LogicalTypeId::DECIMAL;
}

bool CombineDecimals(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                     LogicalType &result) {
	if (InSparkDialect(resolver.context)) {
		// Spark's DecimalPrecision.widerDecimalType: the fraction digits are kept, integer digits dropped beyond 38
		result = spark::SparkWiderDecimalType(DecimalType::GetWidth(left), DecimalType::GetScale(left),
		                                      DecimalType::GetWidth(right), DecimalType::GetScale(right));
		return true;
	}
	int left_range = DecimalType::GetWidth(left) - DecimalType::GetScale(left);
	int right_range = DecimalType::GetWidth(right) - DecimalType::GetScale(right);
	int range = MaxValue(left_range, right_range);
	int scale = MaxValue<int>(DecimalType::GetScale(left), DecimalType::GetScale(right));
	int width = range + scale;
	if (width > DecimalType::MaxWidth()) {
		// DuckDB: keep the integer digits, truncate the scale
		scale = DecimalType::MaxWidth() - range;
		width = DecimalType::MaxWidth();
	}
	result = LogicalType::DECIMAL(uint8_t(width), uint8_t(scale));
	return true;
}

bool MatchesLiteralWithSmallInteger(const LogicalType &left, const LogicalType &right) {
	auto small = [](const LogicalType &type) {
		return type.id() == LogicalTypeId::TINYINT || type.id() == LogicalTypeId::SMALLINT;
	};
	return (left.id() == LogicalTypeId::INTEGER_LITERAL && small(right)) ||
	       (right.id() == LogicalTypeId::INTEGER_LITERAL && small(left));
}

bool CombineLiteralWithSmallInteger(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                                    LogicalType &result) {
	auto &literal = left.id() == LogicalTypeId::INTEGER_LITERAL ? left : right;
	auto &other = left.id() == LogicalTypeId::INTEGER_LITERAL ? right : left;
	if (InSparkDialect(resolver.context)) {
		// Spark's literal 1 is an INT, and INT is wider than TINYINT / SMALLINT; a literal beyond INT is a BIGINT
		// (or wider), which is combined as that type
		auto literal_type = IntegerLiteral::GetType(literal);
		auto id = literal_type.id();
		if (id == LogicalTypeId::TINYINT || id == LogicalTypeId::SMALLINT || id == LogicalTypeId::INTEGER ||
		    id == LogicalTypeId::UTINYINT || id == LogicalTypeId::USMALLINT) {
			result = LogicalType::INTEGER;
			return true;
		}
		return resolver.Operation(literal_type, other, result);
	}
	// DuckDB: the literal adapts to the narrower type when it fits, otherwise the underlying type is combined
	if (resolver.context &&
	    CastFunctionSet::Get(*resolver.context).ImplicitCastCost(resolver.context, literal, other) >= 0) {
		result = other;
		return true;
	}
	return resolver.Operation(IntegerLiteral::GetType(literal), other, result);
}

//! BIGINT with a DECIMAL: Spark widens through DECIMAL(20,0), DuckDB through DECIMAL(19,0) (the other integer types
//! have the same digit counts in both)
bool MatchesBigintWithDecimal(const LogicalType &left, const LogicalType &right) {
	return (left.id() == LogicalTypeId::BIGINT && right.id() == LogicalTypeId::DECIMAL) ||
	       (right.id() == LogicalTypeId::BIGINT && left.id() == LogicalTypeId::DECIMAL);
}

bool CombineBigintWithDecimal(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                              LogicalType &result) {
	auto &decimal = left.id() == LogicalTypeId::DECIMAL ? left : right;
	auto as_decimal = LogicalType::DECIMAL(InSparkDialect(resolver.context) ? 20 : 19, 0);
	return resolver.Operation(as_decimal, decimal, result);
}

bool InStrictDialect(optional_ptr<ClientContext> context) {
	if (!context) {
		return false;
	}
	auto &dialect = ClientConfig::GetConfig(*context).current_dialect;
	return dialect.has_value() && *dialect == "spark_strict";
}

enum class SparkKind { NONE, NUMBER, BOOLEAN, DATETIME, BINARY, INTERVAL, STRING, LIST, MAP, STRUCT, OTHER };

SparkKind KindOf(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::INTEGER_LITERAL:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::DECIMAL:
		return SparkKind::NUMBER;
	case LogicalTypeId::BOOLEAN:
		return SparkKind::BOOLEAN;
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		return SparkKind::DATETIME;
	case LogicalTypeId::BLOB:
		return SparkKind::BINARY;
	case LogicalTypeId::INTERVAL:
		return SparkKind::INTERVAL;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::STRING_LITERAL:
		return SparkKind::STRING;
	case LogicalTypeId::LIST:
	case LogicalTypeId::ARRAY:
		return SparkKind::LIST;
	case LogicalTypeId::MAP:
		return SparkKind::MAP;
	case LogicalTypeId::STRUCT:
		return SparkKind::STRUCT;
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::UNKNOWN:
		return SparkKind::NONE;
	default:
		return SparkKind::OTHER;
	}
}

//! Set while the rule below asks DuckDB's built-in rules (outside spark_strict), so it does not match again
thread_local bool combining_without_spark_rule = false;

//! Two types that have no common type in Spark in any context (findWiderTypeForTwo and the stricter variants
//! alike): a boolean with a number, a number or a datetime with binary data, a struct with a scalar, ... Pairs with
//! a string are left out: whether a string promotes depends on the context (UNION yes, VALUES no).
bool MatchesNoSparkCommonType(const LogicalType &left, const LogicalType &right) {
	if (combining_without_spark_rule) {
		return false;
	}
	auto a = KindOf(left), b = KindOf(right);
	if (a == b || a == SparkKind::NONE || b == SparkKind::NONE || a == SparkKind::OTHER || b == SparkKind::OTHER ||
	    a == SparkKind::STRING || b == SparkKind::STRING) {
		return false;
	}
	return true;
}

bool CombineNoSparkCommonType(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                              LogicalType &result) {
	if (InStrictDialect(resolver.context)) {
		return false; // Spark's analysis error ("Cannot combine types")
	}
	combining_without_spark_rule = true;
	bool ok = LogicalType::DefaultTryGetMaxLogicalTypeUnchecked(left, right, result);
	combining_without_spark_rule = false;
	return ok;
}

//! Set while the string promotion rule below asks DuckDB's rules, so it does not match again
thread_local bool combining_without_string_promotion = false;

//! A string with a number, a DATE or a TIMESTAMP: Spark's stringPromotion (findWiderTypeForTwo outside ANSI mode) makes
//! it a STRING in a UNION / INTERSECT / EXCEPT and an IN (subquery); DuckDB lets a string literal adapt to the other
//! type (an error for 'abc') and has no common type for a string column with a number. The contexts with other rules
//! (CASE, coalesce, IN lists, comparisons) have binds of their own; Spark rejects a VALUES list of a string and a
//! number (the strict dialect checks that before).
bool MatchesStringPromotion(const LogicalType &left, const LogicalType &right) {
	if (combining_without_string_promotion) {
		return false;
	}
	auto promotes = [](const LogicalType &type) {
		if (type.HasAlias()) {
			return false; // TIMESTAMP_NTZ, interval ranges: their own rules
		}
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::INTEGER_LITERAL:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
		// BOOLEAN and BINARY only under ANSI (findWiderTypeForString); CombineStringPromotion leaves them to DuckDB
		// outside ANSI mode
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::BLOB:
			return true;
		default:
			return false;
		}
	};
	auto string = [](const LogicalType &type) {
		return (type.id() == LogicalTypeId::VARCHAR && !type.HasAlias() && StringType::GetCollation(type).empty()) ||
		       type.id() == LogicalTypeId::STRING_LITERAL;
	};
	return (string(left) && promotes(right)) || (string(right) && promotes(left));
}

bool CombineStringPromotion(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                            LogicalType &result) {
	auto boolean_or_binary = [](const LogicalType &type) {
		return type.id() == LogicalTypeId::BOOLEAN || type.id() == LogicalTypeId::BLOB;
	};
	bool ansi_only = boolean_or_binary(left) || boolean_or_binary(right);
	if (InSparkDialect(resolver.context) && (!ansi_only || SparkAnsiEnabled(*resolver.context))) {
		if (!SparkAnsiEnabled(*resolver.context)) {
			result = LogicalType::VARCHAR; // stringPromotion
			return true;
		}
		// AnsiTypeCoercion.findWiderTypeForString: the string takes the other type (BIGINT next to an integer, DOUBLE
		// next to a fraction or a decimal, the datetime type); the set operation's casts are ANSI casts (SparkPostBind).
		// Only for a set operation's column types (DuckDB's ForceMaxLogicalType) and in a statement with an IN subquery
		// (whose comparison type DuckDB finds with TryGetMaxLogicalType): DuckDB unifies a function's template arguments
		// with the same rules, where Spark has no string promotion (array_append(array(1), 'a') is an analysis error)
		LogicalType wider;
		bool set_operation = StringUtil::Contains(typeid(resolver).name(), "ForceLogicalTypeResolver");
		if ((set_operation || (resolver.context && SparkAnsiStringCombineEverywhere(*resolver.context))) &&
		    spark::SparkAnsiCoercion().WiderTypeForTwo(left, right, wider) == spark::CoercionResult::FOUND) {
			result = wider;
			return true;
		}
	}
	combining_without_string_promotion = true;
	bool ok;
	try {
		ok = resolver.Operation(left, right, result);
	} catch (...) {
		combining_without_string_promotion = false;
		throw;
	}
	combining_without_string_promotion = false;
	return ok;
}

//! FLOAT with a DECIMAL: Spark's common type is DOUBLE in every context (findWiderTypeForDecimal); DuckDB's is FLOAT
thread_local bool combining_without_float_rule = false;

bool MatchesFloatWithDecimal(const LogicalType &left, const LogicalType &right) {
	return !combining_without_float_rule && (left.id() == LogicalTypeId::FLOAT && right.id() == LogicalTypeId::DECIMAL) ||
	       (left.id() == LogicalTypeId::DECIMAL && right.id() == LogicalTypeId::FLOAT);
}

bool CombineFloatWithDecimal(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                             LogicalType &result) {
	if (InSparkDialect(resolver.context)) {
		result = LogicalType::DOUBLE;
		return true;
	}
	combining_without_float_rule = true;
	bool ok;
	try {
		ok = resolver.Operation(left, right, result);
	} catch (...) {
		combining_without_float_rule = false;
		throw;
	}
	combining_without_float_rule = false;
	return ok;
}

//! An integral type with FLOAT in a set operation under ANSI: AnsiTypeCoercion.findTightestCommonType is DOUBLE
//! (TypeCoercion's and DuckDB's: FLOAT). Only a set operation's column types (DuckDB's ForceMaxLogicalType): inline
//! tables and the array functions use the TypeCoercion object in both modes (FLOAT), greatest / least have their bind
thread_local bool combining_without_ansi_float_rule = false;

bool MatchesIntegralWithFloat(const LogicalType &left, const LogicalType &right) {
	if (combining_without_ansi_float_rule) {
		return false;
	}
	auto integral = [](const LogicalType &type) {
		switch (type.id()) {
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::INTEGER_LITERAL:
			return true;
		default:
			return false;
		}
	};
	return (left.id() == LogicalTypeId::FLOAT && integral(right)) || (right.id() == LogicalTypeId::FLOAT && integral(left));
}

bool CombineIntegralWithFloat(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                              LogicalType &result) {
	if (InSparkDialect(resolver.context) && SparkAnsiEnabled(*resolver.context) &&
	    StringUtil::Contains(typeid(resolver).name(), "ForceLogicalTypeResolver")) {
		result = LogicalType::DOUBLE;
		return true;
	}
	combining_without_ansi_float_rule = true;
	bool ok;
	try {
		ok = resolver.Operation(left, right, result);
	} catch (...) {
		combining_without_ansi_float_rule = false;
		throw;
	}
	combining_without_ansi_float_rule = false;
	return ok;
}

//! A TIMESTAMP_NTZ column (the spark_timestamp_ntz alias of TIMESTAMP) with a plain TIMESTAMP: Spark widens to TIMESTAMP
bool MatchesNtzWithTimestamp(const LogicalType &left, const LogicalType &right) {
	return left.id() == LogicalTypeId::TIMESTAMP && right.id() == LogicalTypeId::TIMESTAMP &&
	       (left.GetAlias() == "spark_timestamp_ntz") != (right.GetAlias() == "spark_timestamp_ntz");
}

bool CombineNtzWithTimestamp(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &,
                             LogicalType &result) {
	// the default dialect keeps DuckDB's choice (the left type)
	result = InSparkDialect(resolver.context) ? LogicalType::TIMESTAMP : left;
	return true;
}

//! Two different interval types where one is a Spark interval range (an alias of INTERVAL): Spark widens two ranges of
//! the same family to the range from the first start to the last end (DAY with HOUR is DAY TO HOUR); a year-month with
//! a day-time interval or a CalendarInterval has no common type (the dialect keeps the plain INTERVAL, whose kind the
//! plan pass checks)
bool MatchesIntervalRanges(const LogicalType &left, const LogicalType &right) {
	int start, end;
	return left != right && (SparkIntervalRange(left, start, end) || SparkIntervalRange(right, start, end));
}

bool CombineIntervalRanges(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                           LogicalType &result) {
	int left_start, left_end, right_start, right_end;
	bool left_range = SparkIntervalRange(left, left_start, left_end);
	if (!InSparkDialect(resolver.context)) {
		// DuckDB's dialect: two intervals have INTERVAL as their common type (a range converts to it unchanged; into a
		// range a value of the other family would be a conversion error, decision D6); with another type DuckDB prefers
		// the aliased type
		result = left.id() == LogicalTypeId::INTERVAL && right.id() == LogicalTypeId::INTERVAL ? LogicalType::INTERVAL
		         : left_range                                                                  ? left
		                                                                                       : right;
		return true;
	}
	if (left.id() != LogicalTypeId::INTERVAL || right.id() != LogicalTypeId::INTERVAL) {
		auto &range = left_range ? left : right;
		if (KindOf(left_range ? right : left) == SparkKind::STRING) {
			// a string with an ANSI interval: STRING outside ANSI mode (stringPromotion: a UNION, an IN subquery, ...);
			// under ANSI, findWiderTypeForString has no common type, which spark_strict reports at analysis
			if (!SparkAnsiEnabled(*resolver.context)) {
				result = LogicalType::VARCHAR;
				return true;
			}
			if (InStrictDialect(resolver.context)) {
				return false;
			}
			result = range;
			return true;
		}
		// with another type the range combines like Spark's other intervals (DuckDB would prefer any aliased type);
		// a NULL takes the range
		auto plain_left = left_range ? LogicalType::INTERVAL : left;
		auto plain_right = left_range ? right : LogicalType::INTERVAL;
		if (!resolver.Operation(plain_left, plain_right, result)) {
			return false;
		}
		if (result.id() == LogicalTypeId::INTERVAL) {
			result = range;
		}
		return true;
	}
	if (left_range && SparkIntervalRange(right, right_start, right_end) && (left_start < 2) == (right_start < 2)) {
		result = SparkIntervalType(MinValue(left_start, right_start), MaxValue(left_end, right_end));
	} else {
		result = LogicalType::INTERVAL;
	}
	return true;
}

//! A TIMESTAMP_NTZ with a type other than TIMESTAMP (a string, a DATE, a number, ...): the Spark dialects combine it as
//! a TIMESTAMP would be (DuckDB prefers any alias type), keeping the NTZ type where the result is a timestamp
bool MatchesNtzWithOther(const LogicalType &left, const LogicalType &right) {
	auto ntz = [](const LogicalType &t) {
		return t.id() == LogicalTypeId::TIMESTAMP && t.GetAlias() == "spark_timestamp_ntz";
	};
	auto other = [](const LogicalType &t) {
		return t.id() != LogicalTypeId::TIMESTAMP && t.id() != LogicalTypeId::SQLNULL;
	};
	return (ntz(left) && other(right)) || (ntz(right) && other(left));
}

bool CombineNtzWithOther(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                         LogicalType &result) {
	bool left_ntz = left.id() == LogicalTypeId::TIMESTAMP;
	if (!InSparkDialect(resolver.context)) {
		result = left_ntz ? left : right; // DuckDB's choice: the alias type
		return true;
	}
	if (KindOf(left_ntz ? right : left) == SparkKind::STRING && SparkAnsiEnabled(*resolver.context)) {
		result = left_ntz ? left : right;
		return true;
	}
	bool ok = left_ntz ? resolver.Operation(LogicalType::TIMESTAMP, right, result)
	                   : resolver.Operation(left, LogicalType::TIMESTAMP, result);
	if (ok && result.id() == LogicalTypeId::TIMESTAMP && !result.HasAlias()) {
		result = left_ntz ? left : right;
	}
	return ok;
}

//! a CHAR(n) / VARCHAR(n) column's type (spark_char_n / spark_varchar_n, a VARCHAR with that alias)
bool IsCharVarcharColumnType(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR && type.HasAlias() &&
	       (StringUtil::StartsWith(type.GetAlias(), "spark_char_") ||
	        StringUtil::StartsWith(type.GetAlias(), "spark_varchar_"));
}

//! Spark reads a CHAR(n) / VARCHAR(n) column as a StringType (the length is the attribute's metadata, for the
//! write-side length check and the read-side CHAR padding only), so the common type of such a column with another,
//! different string type is STRING: coalesce(vc, s), CASE WHEN b THEN s ELSE ch END, array(s2, ch), vc UNION ALL s
//! and the comparison vc = '2024-02-29' neither length-check nor pad the other operand. DuckDB's equal-type
//! fallthrough kept the left operand's type, so s was cast to VARCHAR(5) and raised EXCEED_LIMIT_LENGTH, or was
//! padded to CHAR(5) (the fuzz tables as parquet tables, seeds 9164 / 9165). A CHAR column compared with a literal is
//! padded by ApplyCharTypePadding's emulation (CharComparisonPadding) instead of through this type
bool MatchesCharVarcharWithString(const LogicalType &left, const LogicalType &right) {
	auto string = [](const LogicalType &type) {
		return type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::STRING_LITERAL;
	};
	return string(left) && string(right) && (IsCharVarcharColumnType(left) || IsCharVarcharColumnType(right)) &&
	       left != right;
}

bool CombineCharVarcharWithString(LogicalTypeResolver &resolver, const LogicalType &left, const LogicalType &right,
                                  LogicalType &result) {
	if (!InSparkDialect(resolver.context)) {
		return resolver.Operation(IsCharVarcharColumnType(left) ? LogicalType::VARCHAR : left,
		                          IsCharVarcharColumnType(right) ? LogicalType::VARCHAR : right, result);
	}
	result = LogicalType::VARCHAR;
	return true;
}

} // namespace

void RegisterSparkTypeRules(ExtensionLoader &loader) {
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesCharVarcharWithString, CombineCharVarcharWithString});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesNoSparkCommonType, CombineNoSparkCommonType});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesNtzWithTimestamp, CombineNtzWithTimestamp});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesIntervalRanges, CombineIntervalRanges});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesNtzWithOther, CombineNtzWithOther});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesBigintWithDecimal, CombineBigintWithDecimal});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesDecimals, CombineDecimals});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesLiteralWithSmallInteger, CombineLiteralWithSmallInteger});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesStringPromotion, CombineStringPromotion});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesFloatWithDecimal, CombineFloatWithDecimal});
	loader.RegisterCombineTypesRule(CombineTypesRule {MatchesIntegralWithFloat, CombineIntegralWithFloat});
}

} // namespace duckdb
