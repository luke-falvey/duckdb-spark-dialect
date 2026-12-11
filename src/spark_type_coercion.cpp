// Spark's common-type rules (TypeCoercion.scala, DecimalPrecision.scala at v3.5.10); see spark_type_coercion.hpp.

#include "spark_type_coercion.hpp"

#include "spark_dialect.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {
namespace spark {

SparkTypeClass ClassifySparkType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::SQLNULL:
		return SparkTypeClass::NULL_TYPE;
	case LogicalTypeId::BOOLEAN:
		return SparkTypeClass::BOOLEAN;
	case LogicalTypeId::TINYINT:
		return SparkTypeClass::BYTE;
	case LogicalTypeId::SMALLINT:
		return SparkTypeClass::SHORT;
	case LogicalTypeId::INTEGER:
		return SparkTypeClass::INT;
	case LogicalTypeId::BIGINT:
		return SparkTypeClass::LONG;
	case LogicalTypeId::INTEGER_LITERAL:
		return ClassifySparkType(IntegerLiteral::GetType(type));
	case LogicalTypeId::FLOAT:
		return SparkTypeClass::FLOAT;
	case LogicalTypeId::DOUBLE:
		return SparkTypeClass::DOUBLE;
	case LogicalTypeId::DECIMAL:
		return SparkTypeClass::DECIMAL;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::STRING_LITERAL:
		return SparkTypeClass::STRING;
	case LogicalTypeId::BLOB:
		return SparkTypeClass::BINARY;
	case LogicalTypeId::DATE:
		return SparkTypeClass::DATE;
	case LogicalTypeId::TIMESTAMP:
		return type.GetAlias() == "spark_timestamp_ntz" ? SparkTypeClass::TIMESTAMP_NTZ : SparkTypeClass::TIMESTAMP;
	case LogicalTypeId::INTERVAL: {
		int start, end;
		if (SparkIntervalRange(type, start, end)) {
			return start < 2 ? SparkTypeClass::YEAR_MONTH_INTERVAL : SparkTypeClass::DAY_TIME_INTERVAL;
		}
		if (IsCalendarInterval(type)) {
			return SparkTypeClass::CALENDAR_INTERVAL;
		}
		// a plain INTERVAL (a stored table column, ...): which of Spark's interval types it is is not known
		return SparkTypeClass::UNKNOWN;
	}
	case LogicalTypeId::LIST:
		return SparkTypeClass::ARRAY;
	case LogicalTypeId::MAP:
		return SparkTypeClass::MAP;
	case LogicalTypeId::STRUCT:
		return SparkTypeClass::STRUCT;
	default:
		return SparkTypeClass::UNKNOWN;
	}
}

bool IsSparkIntegral(SparkTypeClass c) {
	return c == SparkTypeClass::BYTE || c == SparkTypeClass::SHORT || c == SparkTypeClass::INT ||
	       c == SparkTypeClass::LONG;
}

bool IsSparkNumeric(SparkTypeClass c) {
	return IsSparkIntegral(c) || c == SparkTypeClass::FLOAT || c == SparkTypeClass::DOUBLE ||
	       c == SparkTypeClass::DECIMAL;
}

bool IsSparkAtomic(SparkTypeClass c) {
	return IsSparkNumeric(c) || c == SparkTypeClass::STRING || c == SparkTypeClass::BINARY ||
	       c == SparkTypeClass::BOOLEAN || c == SparkTypeClass::DATE || c == SparkTypeClass::TIMESTAMP ||
	       c == SparkTypeClass::TIMESTAMP_NTZ || c == SparkTypeClass::YEAR_MONTH_INTERVAL ||
	       c == SparkTypeClass::DAY_TIME_INTERVAL;
}

namespace {

bool IsDatetime(SparkTypeClass c) {
	return c == SparkTypeClass::DATE || c == SparkTypeClass::TIMESTAMP || c == SparkTypeClass::TIMESTAMP_NTZ;
}

//! TypeCoercion.numericPrecedence: Byte < Short < Int < Long < Float < Double
int NumericPrecedence(SparkTypeClass c) {
	switch (c) {
	case SparkTypeClass::BYTE:
		return 0;
	case SparkTypeClass::SHORT:
		return 1;
	case SparkTypeClass::INT:
		return 2;
	case SparkTypeClass::LONG:
		return 3;
	case SparkTypeClass::FLOAT:
		return 4;
	default:
		return 5;
	}
}

//! the type itself as the rules return it: an integer literal is its integer type
LogicalType Concrete(const LogicalType &type) {
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		return IntegerLiteral::GetType(type);
	}
	if (type.id() == LogicalTypeId::STRING_LITERAL) {
		return LogicalType::VARCHAR;
	}
	return type;
}

//! DataType equality as Spark's `t1 == t2` (nullability apart, which DuckDB does not keep): field names compared exactly
bool SparkTypesEqual(const LogicalType &a, const LogicalType &b) {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	if (ca != cb) {
		return false;
	}
	switch (ca) {
	case SparkTypeClass::DECIMAL:
		return DecimalType::GetWidth(a) == DecimalType::GetWidth(b) &&
		       DecimalType::GetScale(a) == DecimalType::GetScale(b);
	case SparkTypeClass::YEAR_MONTH_INTERVAL:
	case SparkTypeClass::DAY_TIME_INTERVAL: {
		int as, ae, bs, be;
		SparkIntervalRange(a, as, ae);
		SparkIntervalRange(b, bs, be);
		return as == bs && ae == be;
	}
	case SparkTypeClass::ARRAY:
		return SparkTypesEqual(ListType::GetChildType(a), ListType::GetChildType(b));
	case SparkTypeClass::MAP:
		return SparkTypesEqual(MapType::KeyType(a), MapType::KeyType(b)) &&
		       SparkTypesEqual(MapType::ValueType(a), MapType::ValueType(b));
	case SparkTypeClass::STRUCT: {
		if (StructType::GetChildCount(a) != StructType::GetChildCount(b)) {
			return false;
		}
		for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
			if (StructType::GetChildName(a, i).GetIdentifierName() !=
			        StructType::GetChildName(b, i).GetIdentifierName() ||
			    !SparkTypesEqual(StructType::GetChildType(a, i), StructType::GetChildType(b, i))) {
				return false;
			}
		}
		return true;
	}
	case SparkTypeClass::UNKNOWN:
		return a == b;
	default:
		return true;
	}
}

//! DecimalType.isWiderThan(DecimalType.forType(integral)) for a decimal and an integral type
bool DecimalHoldsIntegral(const LogicalType &decimal, SparkTypeClass integral) {
	auto as_decimal = SparkDecimalForIntegral(integral);
	return DecimalType::GetWidth(decimal) - DecimalType::GetScale(decimal) >= DecimalType::GetWidth(as_decimal) &&
	       DecimalType::GetScale(decimal) >= DecimalType::GetScale(as_decimal);
}

//! the interval range of an ANSI interval type (0 YEAR, 1 MONTH, 2 DAY .. 5 SECOND)
void Range(const LogicalType &type, int &start, int &end) {
	if (!SparkIntervalRange(type, start, end)) {
		start = end = 0;
	}
}

//! the default rules (TypeCoercion object)
class DefaultTypeCoercion : public SparkTypeCoercion {};

//! AnsiTypeCoercion (spark.sql.ansi.enabled=true): an integral type with FLOAT is a DOUBLE, a string widens to the other
//! atomic type (findWiderTypeForString) instead of the other type to a string, and findWiderCommonType folds the types
//! left to right
class AnsiTypeCoercion : public SparkTypeCoercion {
public:
	CoercionResult TightestCommonType(const LogicalType &a, const LogicalType &b, LogicalType &out) const override {
		auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
		if (ca != cb && ca != SparkTypeClass::NULL_TYPE && cb != SparkTypeClass::NULL_TYPE &&
		    ((IsSparkIntegral(ca) && cb == SparkTypeClass::FLOAT) ||
		     (ca == SparkTypeClass::FLOAT && IsSparkIntegral(cb)))) {
			out = LogicalType::DOUBLE;
			return CoercionResult::FOUND;
		}
		auto r = SparkTypeCoercion::TightestCommonTypeAtom(a, b, out);
		if (r != CoercionResult::NONE) {
			return r;
		}
		return TypeForComplex(a, b, out, &SparkTypeCoercion::TightestCommonType);
	}

	CoercionResult WiderCommonType(const vector<LogicalType> &types, LogicalType &out) const override {
		LogicalType current = LogicalType::SQLNULL;
		for (auto &type : types) {
			LogicalType next;
			auto r = WiderTypeForTwo(current, type, next);
			if (r != CoercionResult::FOUND) {
				return r;
			}
			current = next;
		}
		out = current;
		return CoercionResult::FOUND;
	}

protected:
	bool MapKeyAllowed(const LogicalType &from, const LogicalType &to) const override {
		return !SparkCastForceNullable(from, to);
	}

	//! findWiderTypeForString
	CoercionResult StringPromotion(const LogicalType &a, const LogicalType &b, LogicalType &out) const override {
		auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
		if (ca != SparkTypeClass::STRING) {
			if (cb != SparkTypeClass::STRING || ca == SparkTypeClass::STRING) {
				return CoercionResult::NONE;
			}
			return StringPromotion(b, a, out);
		}
		if (IsSparkIntegral(cb)) {
			out = LogicalType::BIGINT;
		} else if (cb == SparkTypeClass::FLOAT || cb == SparkTypeClass::DOUBLE || cb == SparkTypeClass::DECIMAL) {
			out = LogicalType::DOUBLE;
		} else if (cb == SparkTypeClass::NULL_TYPE) {
			out = LogicalType::VARCHAR;
		} else if (cb == SparkTypeClass::YEAR_MONTH_INTERVAL || cb == SparkTypeClass::DAY_TIME_INTERVAL) {
			return CoercionResult::NONE;
		} else if (IsSparkAtomic(cb)) {
			out = Concrete(b);
		} else if (cb == SparkTypeClass::UNKNOWN) {
			return CoercionResult::UNKNOWN;
		} else {
			return CoercionResult::NONE;
		}
		return CoercionResult::FOUND;
	}
};

} // namespace

bool HasUnknownSparkType(const LogicalType &type) {
	switch (ClassifySparkType(type)) {
	case SparkTypeClass::UNKNOWN:
		return true;
	case SparkTypeClass::ARRAY:
		return HasUnknownSparkType(ListType::GetChildType(type));
	case SparkTypeClass::MAP:
		return HasUnknownSparkType(MapType::KeyType(type)) || HasUnknownSparkType(MapType::ValueType(type));
	case SparkTypeClass::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (HasUnknownSparkType(child.second)) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

LogicalType SparkDecimalForIntegral(SparkTypeClass c) {
	switch (c) {
	case SparkTypeClass::BYTE:
		return LogicalType::DECIMAL(3, 0);
	case SparkTypeClass::SHORT:
		return LogicalType::DECIMAL(5, 0);
	case SparkTypeClass::INT:
		return LogicalType::DECIMAL(10, 0);
	default:
		return LogicalType::DECIMAL(20, 0);
	}
}

LogicalType SparkWiderDecimalType(uint8_t p1, uint8_t s1, uint8_t p2, uint8_t s2) {
	int scale = MaxValue<int>(s1, s2);
	int range = MaxValue<int>(p1 - s1, p2 - s2);
	// DecimalType.bounded(range + scale, scale)
	int precision = MinValue<int>(range + scale, DecimalType::MaxWidth());
	scale = MinValue<int>(scale, DecimalType::MaxWidth());
	return LogicalType::DECIMAL(uint8_t(precision), uint8_t(scale));
}

CoercionResult SparkTypeCoercion::TightestCommonType(const LogicalType &a, const LogicalType &b,
                                                     LogicalType &out) const {
	auto r = TightestCommonTypeAtom(a, b, out);
	if (r != CoercionResult::NONE) {
		return r;
	}
	return TypeForComplex(a, b, out, &SparkTypeCoercion::TightestCommonType);
}

CoercionResult SparkTypeCoercion::TightestCommonTypeAtom(const LogicalType &a, const LogicalType &b,
                                                         LogicalType &out) const {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	if (ca == SparkTypeClass::UNKNOWN || cb == SparkTypeClass::UNKNOWN) {
		return CoercionResult::UNKNOWN;
	}
	if (SparkTypesEqual(a, b)) {
		out = Concrete(a);
		return CoercionResult::FOUND;
	}
	if (ca == SparkTypeClass::NULL_TYPE) {
		out = Concrete(b);
		return CoercionResult::FOUND;
	}
	if (cb == SparkTypeClass::NULL_TYPE) {
		out = Concrete(a);
		return CoercionResult::FOUND;
	}
	if (IsSparkIntegral(ca) && cb == SparkTypeClass::DECIMAL) {
		if (DecimalHoldsIntegral(b, ca)) {
			out = b;
			return CoercionResult::FOUND;
		}
		return CoercionResult::NONE;
	}
	if (ca == SparkTypeClass::DECIMAL && IsSparkIntegral(cb)) {
		if (DecimalHoldsIntegral(a, cb)) {
			out = a;
			return CoercionResult::FOUND;
		}
		return CoercionResult::NONE;
	}
	if (IsSparkNumeric(ca) && IsSparkNumeric(cb) && ca != SparkTypeClass::DECIMAL && cb != SparkTypeClass::DECIMAL) {
		out = Concrete(NumericPrecedence(ca) >= NumericPrecedence(cb) ? a : b);
		return CoercionResult::FOUND;
	}
	if (IsDatetime(ca) && IsDatetime(cb)) {
		// findWiderDateTimeType: TIMESTAMP wins, then TIMESTAMP_NTZ over DATE
		if (ca == SparkTypeClass::TIMESTAMP || cb == SparkTypeClass::TIMESTAMP) {
			out = LogicalType::TIMESTAMP;
		} else {
			out = ca == SparkTypeClass::TIMESTAMP_NTZ ? a : b;
		}
		return CoercionResult::FOUND;
	}
	if (ca == cb && (ca == SparkTypeClass::YEAR_MONTH_INTERVAL || ca == SparkTypeClass::DAY_TIME_INTERVAL)) {
		int as, ae, bs, be;
		Range(a, as, ae);
		Range(b, bs, be);
		out = SparkIntervalType(MinValue(as, bs), MaxValue(ae, be));
		return CoercionResult::FOUND;
	}
	return CoercionResult::NONE;
}

CoercionResult SparkTypeCoercion::WiderTypeForDecimal(const LogicalType &a, const LogicalType &b,
                                                      LogicalType &out) const {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	if (ca == SparkTypeClass::DECIMAL && cb == SparkTypeClass::DECIMAL) {
		out = SparkWiderDecimalType(DecimalType::GetWidth(a), DecimalType::GetScale(a), DecimalType::GetWidth(b),
		                            DecimalType::GetScale(b));
		return CoercionResult::FOUND;
	}
	if ((IsSparkIntegral(ca) && cb == SparkTypeClass::DECIMAL) || (ca == SparkTypeClass::DECIMAL && IsSparkIntegral(cb))) {
		auto &decimal = ca == SparkTypeClass::DECIMAL ? a : b;
		auto integral = SparkDecimalForIntegral(ca == SparkTypeClass::DECIMAL ? cb : ca);
		out = SparkWiderDecimalType(DecimalType::GetWidth(integral), 0, DecimalType::GetWidth(decimal),
		                            DecimalType::GetScale(decimal));
		return CoercionResult::FOUND;
	}
	auto fractional = [](SparkTypeClass c) {
		return c == SparkTypeClass::FLOAT || c == SparkTypeClass::DOUBLE;
	};
	if ((fractional(ca) && cb == SparkTypeClass::DECIMAL) || (ca == SparkTypeClass::DECIMAL && fractional(cb))) {
		out = LogicalType::DOUBLE;
		return CoercionResult::FOUND;
	}
	return CoercionResult::NONE;
}

CoercionResult SparkTypeCoercion::StringPromotion(const LogicalType &a, const LogicalType &b, LogicalType &out) const {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	auto promotes = [](SparkTypeClass c) {
		return IsSparkAtomic(c) && c != SparkTypeClass::BINARY && c != SparkTypeClass::BOOLEAN;
	};
	if ((ca == SparkTypeClass::STRING && promotes(cb)) || (cb == SparkTypeClass::STRING && promotes(ca))) {
		out = LogicalType::VARCHAR;
		return CoercionResult::FOUND;
	}
	return CoercionResult::NONE;
}

CoercionResult SparkTypeCoercion::TypeForComplex(const LogicalType &a, const LogicalType &b, LogicalType &out,
                                                 TwoTypeRule rule) const {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	if (ca != cb) {
		return CoercionResult::NONE;
	}
	switch (ca) {
	case SparkTypeClass::ARRAY: {
		LogicalType child;
		auto r = (this->*rule)(ListType::GetChildType(a), ListType::GetChildType(b), child);
		if (r == CoercionResult::FOUND) {
			out = LogicalType::LIST(child);
		}
		return r;
	}
	case SparkTypeClass::MAP: {
		// a key type that a cast could make NULL (Cast.forceNullable) is no common key type; the rules here never
		// widen to such a type except a string from a datetime or a number, which forceNullable does not cover
		LogicalType key, value;
		auto r = (this->*rule)(MapType::KeyType(a), MapType::KeyType(b), key);
		if (r != CoercionResult::FOUND) {
			return r;
		}
		if (!MapKeyAllowed(MapType::KeyType(a), key) || !MapKeyAllowed(MapType::KeyType(b), key)) {
			return CoercionResult::NONE;
		}
		r = (this->*rule)(MapType::ValueType(a), MapType::ValueType(b), value);
		if (r == CoercionResult::FOUND) {
			out = LogicalType::MAP(key, value);
		}
		return r;
	}
	case SparkTypeClass::STRUCT: {
		if (StructType::GetChildCount(a) != StructType::GetChildCount(b)) {
			return CoercionResult::NONE;
		}
		child_list_t<LogicalType> fields;
		bool unknown = false;
		for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
			// SQLConf.resolver: field names compared case-insensitively (spark.sql.caseSensitive=false), with Java's
			// String.equalsIgnoreCase (character by character, also beyond ASCII: 'ä' and 'Ä')
			if (!SparkJavaEqualsIgnoreCase(StructType::GetChildName(a, i).GetIdentifierName(),
			                               StructType::GetChildName(b, i).GetIdentifierName())) {
				return unknown ? CoercionResult::UNKNOWN : CoercionResult::NONE;
			}
			LogicalType field;
			auto r = (this->*rule)(StructType::GetChildType(a, i), StructType::GetChildType(b, i), field);
			if (r == CoercionResult::NONE) {
				return CoercionResult::NONE;
			}
			unknown = unknown || r == CoercionResult::UNKNOWN;
			fields.emplace_back(StructType::GetChildName(a, i), field);
		}
		if (unknown) {
			return CoercionResult::UNKNOWN;
		}
		out = LogicalType::STRUCT(std::move(fields));
		return CoercionResult::FOUND;
	}
	default:
		return CoercionResult::NONE;
	}
}

CoercionResult SparkTypeCoercion::WiderTypeForTwo(const LogicalType &a, const LogicalType &b, LogicalType &out) const {
	auto r = TightestCommonType(a, b, out);
	if (r != CoercionResult::NONE) {
		return r;
	}
	if (WiderTypeForDecimal(a, b, out) == CoercionResult::FOUND) {
		return CoercionResult::FOUND;
	}
	if (StringPromotion(a, b, out) == CoercionResult::FOUND) {
		return CoercionResult::FOUND;
	}
	return TypeForComplex(a, b, out, &SparkTypeCoercion::WiderTypeForTwo);
}

CoercionResult SparkTypeCoercion::WiderTypeWithoutStringPromotionForTwo(const LogicalType &a, const LogicalType &b,
                                                                      LogicalType &out) const {
	auto r = TightestCommonType(a, b, out);
	if (r != CoercionResult::NONE) {
		return r;
	}
	if (WiderTypeForDecimal(a, b, out) == CoercionResult::FOUND) {
		return CoercionResult::FOUND;
	}
	return TypeForComplex(a, b, out, &SparkTypeCoercion::WiderTypeWithoutStringPromotionForTwo);
}

namespace {

//! TypeCoercion.hasStringType: a string, or an array of them (at any depth)
bool HasStringType(const LogicalType &type) {
	auto c = ClassifySparkType(type);
	if (c == SparkTypeClass::STRING) {
		return true;
	}
	return c == SparkTypeClass::ARRAY && HasStringType(ListType::GetChildType(type));
}

} // namespace

CoercionResult SparkTypeCoercion::WiderCommonType(const vector<LogicalType> &types, LogicalType &out) const {
	// findWiderTypeForTwo is not associative for strings: the types with a string (distinct) come first
	vector<LogicalType> ordered;
	for (auto &type : types) {
		if (!HasStringType(type)) {
			continue;
		}
		bool seen = false;
		for (auto &other : ordered) {
			seen = seen || SparkTypesEqual(other, type);
		}
		if (!seen) {
			ordered.push_back(type);
		}
	}
	for (auto &type : types) {
		if (!HasStringType(type)) {
			ordered.push_back(type);
		}
	}
	LogicalType current = LogicalType::SQLNULL;
	for (auto &type : ordered) {
		LogicalType next;
		auto r = WiderTypeForTwo(current, type, next);
		if (r != CoercionResult::FOUND) {
			return r;
		}
		current = next;
	}
	out = current;
	return CoercionResult::FOUND;
}

CoercionResult SparkTypeCoercion::WiderTypeWithoutStringPromotion(const vector<LogicalType> &types,
                                                                  LogicalType &out) const {
	LogicalType current = LogicalType::SQLNULL;
	for (auto &type : types) {
		LogicalType next;
		auto r = WiderTypeWithoutStringPromotionForTwo(current, type, next);
		if (r != CoercionResult::FOUND) {
			return r;
		}
		current = next;
	}
	out = current;
	return CoercionResult::FOUND;
}

const SparkTypeCoercion &SparkDefaultCoercion() {
	static const DefaultTypeCoercion rules;
	return rules;
}

const SparkTypeCoercion &SparkAnsiCoercion() {
	static const AnsiTypeCoercion rules;
	return rules;
}

const SparkTypeCoercion &SparkCoercionRules(ClientContext &context) {
	return SparkAnsiEnabled(context) ? SparkAnsiCoercion() : SparkDefaultCoercion();
}

bool SparkCastForceNullable(const LogicalType &from, const LogicalType &to) {
	auto cf = ClassifySparkType(from), ct = ClassifySparkType(to);
	if (cf == SparkTypeClass::NULL_TYPE || SparkTypesEqual(from, to)) {
		return false;
	}
	if (cf == SparkTypeClass::STRING) {
		return ct != SparkTypeClass::BINARY;
	}
	if (ct == SparkTypeClass::STRING) {
		return false;
	}
	if ((cf == SparkTypeClass::FLOAT || cf == SparkTypeClass::DOUBLE) && ct == SparkTypeClass::TIMESTAMP) {
		return true;
	}
	if (ct == SparkTypeClass::DATE) {
		return cf != SparkTypeClass::TIMESTAMP;
	}
	if (cf == SparkTypeClass::DATE) {
		return ct != SparkTypeClass::TIMESTAMP;
	}
	if (ct == SparkTypeClass::CALENDAR_INTERVAL) {
		return true;
	}
	if (ct == SparkTypeClass::DECIMAL) {
		// Cast.canNullSafeCastToDecimal: a boolean, or a number the decimal type holds
		if (cf == SparkTypeClass::BOOLEAN) {
			return false;
		}
		if (IsSparkIntegral(cf)) {
			return !DecimalHoldsIntegral(to, cf);
		}
		if (cf == SparkTypeClass::DECIMAL) {
			return DecimalType::GetWidth(to) - DecimalType::GetScale(to) <
			           DecimalType::GetWidth(from) - DecimalType::GetScale(from) ||
			       DecimalType::GetScale(to) < DecimalType::GetScale(from);
		}
		return true;
	}
	return (cf == SparkTypeClass::FLOAT || cf == SparkTypeClass::DOUBLE || cf == SparkTypeClass::DECIMAL) &&
	       IsSparkIntegral(ct);
}

bool SparkEqualsStructurally(const LogicalType &a, const LogicalType &b) {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	if (ca != cb) {
		return false;
	}
	switch (ca) {
	case SparkTypeClass::ARRAY:
		return SparkEqualsStructurally(ListType::GetChildType(a), ListType::GetChildType(b));
	case SparkTypeClass::MAP:
		return SparkEqualsStructurally(MapType::KeyType(a), MapType::KeyType(b)) &&
		       SparkEqualsStructurally(MapType::ValueType(a), MapType::ValueType(b));
	case SparkTypeClass::STRUCT:
		if (StructType::GetChildCount(a) != StructType::GetChildCount(b)) {
			return false;
		}
		for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
			if (!SparkEqualsStructurally(StructType::GetChildType(a, i), StructType::GetChildType(b, i))) {
				return false;
			}
		}
		return true;
	default:
		return SparkTypesEqual(a, b);
	}
}

bool SparkSameType(const LogicalType &a, const LogicalType &b) {
	auto ca = ClassifySparkType(a), cb = ClassifySparkType(b);
	if (ca != cb) {
		return false;
	}
	switch (ca) {
	case SparkTypeClass::ARRAY:
		return SparkSameType(ListType::GetChildType(a), ListType::GetChildType(b));
	case SparkTypeClass::MAP:
		return SparkSameType(MapType::KeyType(a), MapType::KeyType(b)) &&
		       SparkSameType(MapType::ValueType(a), MapType::ValueType(b));
	case SparkTypeClass::STRUCT:
		if (StructType::GetChildCount(a) != StructType::GetChildCount(b)) {
			return false;
		}
		for (idx_t i = 0; i < StructType::GetChildCount(a); i++) {
			if (!StringUtil::CIEquals(StructType::GetChildName(a, i).GetIdentifierName(),
			                          StructType::GetChildName(b, i).GetIdentifierName()) ||
			    !SparkSameType(StructType::GetChildType(a, i), StructType::GetChildType(b, i))) {
				return false;
			}
		}
		return true;
	default:
		return SparkTypesEqual(a, b);
	}
}

bool SparkHasMapType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::MAP:
		return true;
	case LogicalTypeId::LIST:
		return SparkHasMapType(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return SparkHasMapType(ArrayType::GetChildType(type));
	case LogicalTypeId::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (SparkHasMapType(child.second)) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

bool SparkIsOrderable(const LogicalType &type) {
	switch (ClassifySparkType(type)) {
	case SparkTypeClass::MAP:
	case SparkTypeClass::CALENDAR_INTERVAL:
		return false;
	case SparkTypeClass::ARRAY:
		return SparkIsOrderable(ListType::GetChildType(type));
	case SparkTypeClass::STRUCT:
		for (auto &child : StructType::GetChildTypes(type)) {
			if (!SparkIsOrderable(child.second)) {
				return false;
			}
		}
		return true;
	default:
		return true;
	}
}

} // namespace spark
} // namespace duckdb
