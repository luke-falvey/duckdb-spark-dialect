// Spark's sum and avg as real aggregate functions (system.spark.sum / avg).
//
// The result types are Spark's, chosen from the argument type at bind time:
//   sum: integral -> BIGINT (wraps on overflow, like Java's long), DECIMAL(p, s) -> DECIMAL(min(38, p + 10), s)
//        (NULL on overflow), floating point -> DOUBLE
//   avg: integral and floating point -> DOUBLE (summed as doubles), DECIMAL(p, s) -> DECIMAL(min(38, p + 4),
//        min(38, s + 4)) with HALF_UP rounding (NULL on overflow)
// An empty or all-NULL input gives NULL.
//
// They replace the earlier rewrite sum(x) -> sum_typed(sum(x), any_value(x)), which needed the extra aggregate only
// to learn the argument type.

#include "spark_dialect.hpp"

#include <cmath>
#include <limits>

#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/clustered_aggregate.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/operator/add.hpp"
#include "duckdb/common/operator/multiply.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/function_binder.hpp"
#include <algorithm>
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/create_sort_key.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/string_map_set.hpp"
#include "pdqsort.h"

namespace duckdb {

//! (spark_functions.cpp) a DOUBLE cast of a function's implementation, which the SimplifyCasts emulation leaves alone
unique_ptr<Expression> InternalDoubleCast(ClientContext &context, unique_ptr<Expression> expr, bool try_cast);
string SparkTypeDisplayName(const LogicalType &type); // spark_functions.cpp: Spark's name of a type

namespace {

// ---- helpers ----------------------------------------------------------------------------------

//! The low 64 bits of an integral input: summing them wraps like a Java long
template <class T>
inline uint64_t LowBits(const T &value) {
	if constexpr (std::is_same<T, hugeint_t>::value) {
		return value.lower;
	} else {
		return uint64_t(int64_t(value));
	}
}

//! the value as Spark's implicit cast to DOUBLE sees it: timestamps are seconds since the epoch
template <class T>
inline double AsDouble(const T &value) {
	if constexpr (std::is_same<T, timestamp_t>::value) {
		return double(value.value) / 1000000.0;
	} else if constexpr (std::is_same<T, hugeint_t>::value) {
		return Cast::Operation<T, double>(value);
	} else {
		return static_cast<double>(value);
	}
}

template <class T>
inline hugeint_t ToHugeint(const T &value) {
	if constexpr (std::is_same<T, hugeint_t>::value) {
		return value;
	} else {
		return Hugeint::Convert(int64_t(value));
	}
}

template <class T>
inline T FromHugeint(const hugeint_t &value) {
	if constexpr (std::is_same<T, hugeint_t>::value) {
		return value;
	} else {
		// the caller checked that the value fits the decimal's width, so it fits the physical type
		return T(int64_t(value.lower));
	}
}

//! |value| < 10^width
inline bool FitsWidth(const hugeint_t &value, uint8_t width) {
	const auto &limit = Hugeint::POWERS_OF_TEN[width];
	return value < limit && value > -limit;
}

//! DuckDB updates a copy of the state ("clustered local") per run of rows with the same state, which is what makes
//! ungrouped and sorted aggregation fast; each operation below adds its Update/Flush functions to this.
struct ClusteredCopy {
	template <class STATE>
	struct ClusteredLocalState {
		typedef STATE Type;
	};

	template <class STATE>
	static void InitializeClusteredLocal(STATE &local, const STATE &state) {
		local = state;
	}
};

// ---- sum of integers: a BIGINT that wraps -------------------------------------------------------

struct IntegerSumState {
	// exported state layout: lets DuckDB cascade grouping sets and push the aggregate below joins
	static constexpr const char *STATE_NAMES[] = {"value", "is_set"};
	using STATE_TYPE = StructStateType<int64_t, bool>;

	int64_t value;
	bool is_set;
};

[[noreturn]] void ThrowAggregateOverflow() {
	throw InvalidInputException("[ARITHMETIC_OVERFLOW] long overflow. If necessary set \"spark.sql.ansi.enabled\" to "
	                            "\"false\" to bypass this error.");
}

//! CHECKED (ANSI mode): an overflow of the BIGINT sum is an error instead of wrapping around
inline int64_t AddInt64(int64_t a, int64_t b, bool checked) {
	if (checked) {
		int64_t result;
		if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(a, b, result)) {
			ThrowAggregateOverflow();
		}
		return result;
	}
	return int64_t(uint64_t(a) + uint64_t(b));
}

inline int64_t MultiplyInt64(int64_t a, uint64_t count, bool checked) {
	if (checked) {
		int64_t result;
		if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(a, int64_t(count), result)) {
			ThrowAggregateOverflow();
		}
		return result;
	}
	return int64_t(uint64_t(a) * count);
}

template <bool CHECKED>
struct IntegerSumOperation : public ClusteredCopy {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		target.value = AddInt64(target.value, source.value, CHECKED);
		target.is_set = true;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.value = AddInt64(state.value, int64_t(LowBits(input)), CHECKED);
		state.is_set = true;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		state.value = AddInt64(state.value, MultiplyInt64(int64_t(LowBits(input)), count, CHECKED), CHECKED);
		state.is_set = true;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			target = state.value;
		}
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local.value = AddInt64(local.value, int64_t(LowBits(input)), CHECKED);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		local.value = AddInt64(local.value, MultiplyInt64(int64_t(LowBits(input)), count, CHECKED), CHECKED);
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool saw_value) {
		if (saw_value) {
			local.is_set = true;
		}
		state = local;
	}


	static bool IgnoreNull() {
		return true;
	}
};

// ---- try_sum of integers: NULL once the running sum overflowed ---------------------------------------

struct TrySumState {
	static constexpr const char *STATE_NAMES[] = {"value", "is_set", "overflow"};
	using STATE_TYPE = StructStateType<int64_t, bool, bool>;

	int64_t value;
	bool is_set;
	bool overflow;
};

//! Spark's try_sum keeps the overflow once it happened (the sum of MAX, 1, -5 is NULL), whatever follows
struct TrySumOperation : public ClusteredCopy {
	template <class STATE>
	static void Add(STATE &state, hugeint_t amount) {
		state.is_set = true;
		int64_t narrow;
		if (state.overflow) {
			return;
		}
		int64_t sum;
		if (!Hugeint::TryCast(amount, narrow) || !TryAddOperator::Operation<int64_t, int64_t, int64_t>(state.value, narrow, sum)) {
			state.overflow = true;
		} else {
			state.value = sum;
		}
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		bool was_set = target.is_set;
		target.is_set = true;
		if (source.overflow) {
			target.overflow = true;
		} else if (!was_set) {
			target.value = source.value;
		} else {
			Add(target, Hugeint::Convert(source.value));
		}
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		if constexpr (!std::is_same<INPUT_TYPE, hugeint_t>::value) {
			state.is_set = true;
			if (!state.overflow &&
			    DUCKDB_UNLIKELY(__builtin_add_overflow(state.value, int64_t(input), &state.value))) {
				state.overflow = true;
			}
			return;
		}
		Add(state, ToHugeint(input));
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		hugeint_t amount;
		if (!Hugeint::TryMultiply(ToHugeint(input), Hugeint::Convert(count), amount)) {
			state.is_set = true;
			state.overflow = true;
			return;
		}
		Add(state, amount);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		if constexpr (!std::is_same<INPUT_TYPE, hugeint_t>::value) {
			if (DUCKDB_UNLIKELY(__builtin_add_overflow(local.value, int64_t(input), &local.value))) {
				local.overflow = true;
			}
		} else {
			Add(local, ToHugeint(input));
		}
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		hugeint_t amount;
		if (!Hugeint::TryMultiply(ToHugeint(input), Hugeint::Convert(count), amount)) {
			local.overflow = true;
			return;
		}
		Add(local, amount);
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool saw_value) {
		if (saw_value) {
			local.is_set = true;
		}
		state = local;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set || state.overflow) {
			finalize_data.ReturnNull();
		} else {
			target = state.value;
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

// ---- sum of doubles ------------------------------------------------------------------------------

struct DoubleSumState {
	static constexpr const char *STATE_NAMES[] = {"value", "is_set"};
	using STATE_TYPE = StructStateType<double, bool>;

	double value;
	bool is_set;
};

struct DoubleSumOperation : public ClusteredCopy {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (!source.is_set) {
			return;
		}
		target.value += source.value;
		target.is_set = true;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.value += AsDouble(input);
		state.is_set = true;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		state.value += AsDouble(input) * double(count);
		state.is_set = true;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else {
			target = state.value;
		}
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local.value += AsDouble(input);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		local.value += AsDouble(input) * double(count);
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool saw_value) {
		if (saw_value) {
			local.is_set = true;
		}
		state = local;
	}


	static bool IgnoreNull() {
		return true;
	}
};

// ---- avg of integers and doubles: a double sum and a count ---------------------------------------

struct DoubleAvgState {
	static constexpr const char *STATE_NAMES[] = {"value", "count"};
	using STATE_TYPE = StructStateType<double, int64_t>;

	double value;
	int64_t count;
};

struct DoubleAvgOperation : public ClusteredCopy {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		target.value += source.value;
		target.count += source.count;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.value += AsDouble(input);
		state.count++;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		state.value += AsDouble(input) * double(count);
		state.count += int64_t(count);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (state.count == 0) {
			finalize_data.ReturnNull();
		} else {
			target = state.value / double(state.count);
		}
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local.value += AsDouble(input);
		local.count++;
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		local.value += AsDouble(input) * double(count);
		local.count += int64_t(count);
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool) {
		state = local;
	}


	static bool IgnoreNull() {
		return true;
	}
};

// ---- sum of decimals: an exact 128-bit sum, NULL when it does not fit DECIMAL(min(38, p + 10), s) --

//! The sum is `value + small`: narrow inputs are added to the 64-bit `small` with an overflow check, and only a
//! carry out of it (rare) is moved to the 128-bit `value`, which keeps the hot loop at one add and one branch.
struct DecimalSumState {
	static constexpr const char *STATE_NAMES[] = {"value", "small", "is_set", "overflow"};
	using STATE_TYPE = StructStateType<hugeint_t, int64_t, bool, bool>;

	hugeint_t value;
	int64_t small;
	bool is_set;
	bool overflow;
};

//! 128-bit inputs never use `small`; a smaller exported state also keeps DuckDB's choice of a join's build side the
//! same as for its own sum (TPC-H Q10)
struct DecimalWideSumState {
	static constexpr const char *STATE_NAMES[] = {"value", "is_set", "overflow"};
	using STATE_TYPE = StructStateType<hugeint_t, bool, bool>;

	hugeint_t value;
	bool is_set;
	bool overflow;
};

//! Moves a 64-bit partial sum into the 128-bit one (sign-extended, branch-free carry); 128 bits cannot overflow from
//! 64-bit additions (that would take 2^64 spills).
inline void SpillSmall(hugeint_t &sum, int64_t small) {
	auto old = sum.lower;
	sum.lower += uint64_t(small);
	sum.upper += (small >> 63) + int64_t(sum.lower < old);
}

template <class IN, class STATE>
inline hugeint_t TotalOf(const STATE &state) {
	hugeint_t total = state.value;
	if constexpr (!std::is_same<IN, hugeint_t>::value) {
		SpillSmall(total, state.small);
	}
	return total;
}

//! Spark's decimal sum and avg buffers are DECIMAL(min(38, p + 10), s) and are checked on every update of a
//! partition: once the running total passes the type the result is NULL (an error under ANSI) even when later rows
//! bring it back. (An ungrouped or window sum keeps the exact total in Spark: the plan pass swaps in the EXACT
//! variant below for those.) DECIMAL(19-38) inputs check after every add, with the sum width
//! SUMW as a template parameter (two compares on the upper word, the exact check in a noinline function); narrower
//! inputs can only reach the limit after more than 10^9 rows and are checked when states merge and at the end
//! (SUMW = 0). A flagged state keeps adding so the final error class sees the final total.
constexpr unsigned __int128 Pow10Wide(int n) {
	unsigned __int128 result = 1;
	for (int i = 0; i < n; i++) {
		result *= 10;
	}
	return result;
}

template <int SUMW, class STATE>
__attribute__((noinline)) inline void CheckSumWidth(STATE &state) {
	if (!FitsWidth(state.value, uint8_t(SUMW))) {
		state.overflow = true;
	}
}

//! a total that leaves the 128-bit range is flagged and saturated (it never fits the decimal width again)
template <class STATE>
__attribute__((noinline)) inline void SaturateSum(STATE &state) {
	state.overflow = true;
	state.value = NumericLimits<hugeint_t>::Maximum();
}

//! Hugeint::TryAddInPlace, inline (every row of a 128-bit input calls it): false, with `sum` unchanged, past 128 bits
inline bool AddInt128(hugeint_t &sum, const hugeint_t &addend) {
	auto wide = [](const hugeint_t &v) { return __int128((unsigned __int128)(uint64_t(v.upper)) << 64 | v.lower); };
	__int128 next;
	if (DUCKDB_UNLIKELY(__builtin_add_overflow(wide(sum), wide(addend), &next))) {
		return false;
	}
	sum.lower = uint64_t(next);
	sum.upper = int64_t(next >> 64);
	return true;
}

template <int SUMW, class STATE>
inline void AddToWideState(STATE &state, const hugeint_t &input, idx_t count) {
	hugeint_t addend = input;
	if (count != 1 && !Hugeint::TryMultiply(input, Hugeint::Convert(count), addend)) {
		SaturateSum(state);
		return;
	}
	if (DUCKDB_UNLIKELY(!AddInt128(state.value, addend))) {
		SaturateSum(state);
		return;
	}
	if constexpr (SUMW > 0) {
		// one unsigned compare: the upper word is outside (-K, K), where K is the upper word of 10^SUMW
		constexpr uint64_t K = uint64_t(Pow10Wide(SUMW) >> 64);
		if (DUCKDB_UNLIKELY(uint64_t(state.value.upper) + K - 1 >= 2 * K - 1)) {
			CheckSumWidth<SUMW>(state);
		}
	}
}

//! the rare paths (a repeated narrow input, a merge) stay out of line so the per-row loop is just the 64-bit add
template <int SUMW, class STATE>
__attribute__((noinline)) void AddToWideStateSlow(STATE &state, const hugeint_t &input, idx_t count) {
	AddToWideState<SUMW>(state, input, count);
}

//! Narrow inputs add to the 64-bit `small` (one add and one branch).
template <int SUMW, class STATE, class T>
__attribute__((always_inline)) inline void AddWideInput(STATE &state, const T &input, idx_t count) {
	if constexpr (!std::is_same<T, hugeint_t>::value) {
		if (count == 1) {
			auto value = int64_t(input);
			int64_t next;
			if (DUCKDB_LIKELY(!__builtin_add_overflow(state.small, value, &next))) {
				state.small = next;
			} else {
				SpillSmall(state.value, state.small);
				state.small = value;
			}
			return;
		}
	}
	if constexpr (std::is_same<T, hugeint_t>::value) {
		AddToWideState<SUMW>(state, ToHugeint(input), count);
	} else {
		AddToWideStateSlow<SUMW>(state, ToHugeint(input), count);
	}
}

//! merges `source` into `target`; the merged total is checked against the sum width
template <class IN, class STATE>
inline void MergeWideState(const STATE &source, STATE &target, int sum_width) {
	bool flagged = target.overflow || source.overflow;
	target.overflow = false;
	AddToWideState<0>(target, TotalOf<IN>(source), 1);
	target.overflow = target.overflow || flagged || !FitsWidth(TotalOf<IN>(target), uint8_t(sum_width));
}

//! The exact variants (EXACT): Spark's ungrouped and window decimal sums keep the exact running total and only check
//! the result, so a total may pass 10^38 (and 2^127) and come back. `value` holds the total modulo 2^128 and `high`
//! counts the wraps (total = value + high * 2^128): a non-zero `high` never fits a decimal.
struct DecimalExactSumState {
	static constexpr const char *STATE_NAMES[] = {"value", "small", "is_set", "overflow", "high"};
	using STATE_TYPE = StructStateType<hugeint_t, int64_t, bool, bool, int64_t>;

	hugeint_t value;
	int64_t small;
	bool is_set;
	bool overflow;
	int64_t high;
};

struct DecimalExactAvgState {
	static constexpr const char *STATE_NAMES[] = {"value", "small", "count", "overflow", "high"};
	using STATE_TYPE = StructStateType<hugeint_t, int64_t, int64_t, bool, int64_t>;

	hugeint_t value;
	int64_t small;
	int64_t count;
	bool overflow;
	int64_t high;
};

template <class STATE>
__attribute__((always_inline)) inline void AddExact(STATE &state, const hugeint_t &input) {
	// built from the unsigned halves: shifting a negative signed value is undefined (UBSan)
	auto value = __int128((static_cast<unsigned __int128>(uint64_t(state.value.upper)) << 64) | state.value.lower);
	auto addend = __int128((static_cast<unsigned __int128>(uint64_t(input.upper)) << 64) | input.lower);
	__int128 result;
	if (DUCKDB_UNLIKELY(__builtin_add_overflow(value, addend, &result))) {
		state.high += addend < 0 ? -1 : 1;
	}
	state.value.lower = uint64_t(result);
	state.value.upper = int64_t(result >> 64);
}

template <class STATE>
__attribute__((noinline)) void AddExactRepeated(STATE &state, const hugeint_t &input, idx_t count) {
	hugeint_t product;
	if (Hugeint::TryMultiply(input, Hugeint::Convert(count), product)) {
		AddExact(state, product);
		return;
	}
	// |input| * count >= 2^127: count is at most a vector size here
	for (idx_t i = 0; i < count; i++) {
		AddExact(state, input);
	}
}

template <class STATE, class T>
__attribute__((always_inline)) inline void AddExactInput(STATE &state, const T &input, idx_t count) {
	if constexpr (std::is_same<T, hugeint_t>::value) {
		if (count == 1) {
			AddExact(state, input);
		} else {
			AddExactRepeated(state, input, count);
		}
	} else {
		// narrow inputs cannot leave 128 bits
		AddWideInput<0>(state, input, count);
	}
}

template <class IN, class STATE>
inline void MergeExactState(const STATE &source, STATE &target) {
	AddExact(target, TotalOf<IN>(source));
	target.high += source.high;
	target.overflow = target.overflow || source.overflow;
}

template <bool EXACT, class STATE>
inline bool SumOverflowed(const STATE &state) {
	if constexpr (EXACT) {
		return state.overflow || state.high != 0;
	} else {
		return state.overflow;
	}
}

[[noreturn]] void ThrowDecimalAvgSumOverflow();

//! Under ANSI an overflowing decimal sum is ARITHMETIC_OVERFLOW in a grouped aggregate and NUMERIC_VALUE_OUT_OF_RANGE
//! in an ungrouped one or a window (ANSI = 2: the plan pass swapped in the ungrouped variant)
[[noreturn]] void ThrowDecimalSumOverflow() {
	throw InvalidInputException("[NUMERIC_VALUE_OUT_OF_RANGE] The sum does not fit the decimal type. If necessary set "
	                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.");
}

template <class IN, class OUT, int ANSI = 0, int SUMW = 0, bool EXACT = false>
struct DecimalSumOperation : public ClusteredCopy {
	//! Spark's sum width, min(38, p + 10), from the argument: when DuckDB exports the state (EXPORT_STATE, an
	//! aggregate shared between a HAVING and the query above it, as in TPC-H Q18) ExportAggregateFunction::
	//! SetStateExport replaces the bound return type by the AGGREGATE_STATE struct and keeps the arguments; reading
	//! the decimal width of that struct read a byte of a pointer (a false overflow: an error under ANSI, NULL without)
	static uint8_t SumWidth(const BoundAggregateFunction &function) {
		return uint8_t(MinValue<int>(38, DecimalType::GetWidth(function.GetArguments()[0]) + 10));
	}

	template <class STATE, class T>
	__attribute__((always_inline)) static inline void Add(STATE &state, const T &input, idx_t count) {
		if constexpr (EXACT) {
			AddExactInput(state, input, count);
		} else {
			AddWideInput<SUMW>(state, input, count);
		}
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (!source.is_set) {
			return;
		}
		target.is_set = true;
		if constexpr (EXACT) {
			MergeExactState<IN>(source, target);
		} else {
			MergeWideState<IN>(source, target, SumWidth(input.function));
		}
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.is_set = true;
		Add(state, input, 1);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		state.is_set = true;
		Add(state, input, count);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		Add(local, input, 1);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		Add(local, input, count);
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool saw_value) {
		if (saw_value) {
			local.is_set = true;
		}
		state = local;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		auto width = SumWidth(finalize_data.input.function);
		if (!state.is_set) {
			finalize_data.ReturnNull();
		} else if (SumOverflowed<EXACT>(state) || !FitsWidth(TotalOf<IN>(state), width)) {
			if (ANSI == 2) {
				ThrowDecimalSumOverflow();
			}
			if (ANSI) {
				ThrowDecimalAvgSumOverflow();
			}
			finalize_data.ReturnNull();
		} else {
			target = FromHugeint<T>(TotalOf<IN>(state));
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

// ---- avg of decimals: exact, HALF_UP, NULL on overflow -------------------------------------------

struct DecimalAvgState {
	static constexpr const char *STATE_NAMES[] = {"value", "small", "count", "overflow"};
	using STATE_TYPE = StructStateType<hugeint_t, int64_t, int64_t, bool>;

	hugeint_t value;
	int64_t small;
	int64_t count;
	bool overflow;
};

[[noreturn]] void ThrowDecimalAvgSumOverflow() {
	throw InvalidInputException("[ARITHMETIC_OVERFLOW] Overflow in sum of decimals. If necessary set "
	                            "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error.");
}

//! sum / count as decimal text with `scale` fractional digits (truncated), for the error message
inline string DecimalQuotientText(const hugeint_t &sum, int64_t count, int scale) {
	bool negative = sum < hugeint_t(0);
	hugeint_t magnitude = negative ? -sum : sum;
	hugeint_t divisor = Hugeint::Convert(count);
	hugeint_t remainder = magnitude % divisor;
	string text = (negative ? "-" : "") + Hugeint::ToString(magnitude / divisor) + ".";
	for (int i = 0; i < scale; i++) {
		remainder = remainder * hugeint_t(10);
		text += Hugeint::ToString(remainder / divisor);
		remainder = remainder % divisor;
	}
	return text;
}

[[noreturn]] void ThrowDecimalAvgOutOfRange(const hugeint_t &sum, int64_t count, const LogicalType &result_type) {
	throw InvalidInputException(
	    "[NUMERIC_VALUE_OUT_OF_RANGE] %s cannot be represented as Decimal(%d, %d). If necessary set "
	    "\"spark.sql.ansi.enabled\" to \"false\" to bypass this error, and return NULL instead.",
	    DecimalQuotientText(sum, count, 39), DecimalType::GetWidth(result_type), DecimalType::GetScale(result_type));
}

template <class IN, class OUT, int ANSI = 0, int SUMW = 0, bool EXACT = false>
struct DecimalAvgOperation : public ClusteredCopy {
	template <class STATE, class T>
	__attribute__((always_inline)) static inline void Add(STATE &state, const T &input, idx_t count) {
		if constexpr (EXACT) {
			AddExactInput(state, input, count);
		} else {
			AddWideInput<SUMW>(state, input, count);
		}
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		target.count += source.count;
		if constexpr (EXACT) {
			MergeExactState<IN>(source, target);
		} else {
			MergeWideState<IN>(source, target,
			                   MinValue<int>(38, DecimalType::GetWidth(input.function.GetArguments()[0]) + 10));
		}
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		state.count++;
		Add(state, input, 1);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		state.count += int64_t(count);
		Add(state, input, count);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		local.count++;
		Add(local, input, 1);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		local.count += int64_t(count);
		Add(local, input, count);
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool) {
		state = local;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		auto &function = finalize_data.input.function;
		auto &input_type = function.GetArguments()[0];
		auto &result_type = function.GetReturnType();
		auto sum_width = uint8_t(MinValue<int>(38, DecimalType::GetWidth(input_type) + 10));
		// Spark: the sum is a DECIMAL(min(38, p + 10), s); when it overflows, the average is NULL
		auto sum = TotalOf<IN>(state);
		if (state.count == 0) {
			finalize_data.ReturnNull();
			return;
		}
		if (SumOverflowed<EXACT>(state) || !FitsWidth(sum, sum_width)) {
			if (ANSI == 2) {
				ThrowDecimalSumOverflow();
			}
			if (ANSI) {
				ThrowDecimalAvgSumOverflow();
			}
			finalize_data.ReturnNull();
			return;
		}
		// Spark's DecimalDivideWithOverflowCheck (Average at 3.5): the sum divided by the count, rounded HALF_UP to the
		// result type's scale (after Decimal's division to 39 fraction digits), and checked against its precision
		int shift = DecimalType::GetScale(result_type) - DecimalType::GetScale(input_type);
		hugeint_t result;
		if (!DivideRounded(sum, state.count, shift, result) || !FitsWidth(result, DecimalType::GetWidth(result_type))) {
			if (ANSI) {
				ThrowDecimalAvgOutOfRange(sum, state.count, result_type);
			}
			finalize_data.ReturnNull();
			return;
		}
		target = FromHugeint<T>(result);
	}

	//! change the scale of an unscaled decimal value; dropping digits rounds half up (away from zero)
	static bool Rescale(const hugeint_t &value, int from, int to, hugeint_t &result) {
		if (to >= from) {
			result = value;
			for (int i = from; i < to; i++) {
				if (!Hugeint::TryMultiply(result, hugeint_t(10), result)) {
					return false;
				}
			}
			return true;
		}
		bool negative = value < hugeint_t(0);
		hugeint_t magnitude = negative ? -value : value;
		hugeint_t divisor = Hugeint::POWERS_OF_TEN[from - to];
		hugeint_t quotient = magnitude / divisor;
		hugeint_t remainder = magnitude % divisor;
		if (remainder >= divisor - remainder) {
			quotient += hugeint_t(1);
		}
		result = negative ? -quotient : quotient;
		return true;
	}

	//! sum / count at `shift` more decimal digits, rounded half up (away from zero); false on 128-bit overflow
	static bool DivideRounded(const hugeint_t &sum, int64_t count, int shift, hugeint_t &result) {
		bool negative = sum < hugeint_t(0);
		hugeint_t magnitude = negative ? -sum : sum;
#if defined(__SIZEOF_INT128__)
		if (shift >= 0 && shift <= 18) {
			// the remainder is below count <= 2^63 and 10^18 < 2^60: all the digits at once
			using uint128 = unsigned __int128;
			auto power = uint64_t(Pow10Wide(shift));
			auto divisor = uint64_t(count);
			uint128 total = uint128(uint64_t(magnitude.upper)) << 64 | magnitude.lower;
			uint128 quotient, rest;
			if (total <= NumericLimits<uint64_t>::Maximum() / power) {
				auto scaled = uint64_t(total) * power;
				quotient = scaled / divisor;
				rest = scaled % divisor;
			} else {
				quotient = total / divisor;
				rest = (total - quotient * divisor) * power;
				if (quotient > Pow10Wide(38) / power) {
					return false; // more than 38 digits
				}
				auto digits = rest / divisor;
				quotient = quotient * power + digits;
				rest -= digits * divisor;
			}
			quotient += rest * 2 >= divisor ? 1 : 0;
			hugeint_t value(int64_t(uint64_t(quotient >> 64)), uint64_t(quotient));
			result = negative ? -value : value;
			return true;
		}
#endif
		hugeint_t divisor = Hugeint::Convert(count);
		hugeint_t quotient = magnitude / divisor;
		hugeint_t remainder = magnitude % divisor;
		for (int i = 0; i < shift; i++) {
			// remainder < count <= 2^63, so remainder * 10 fits
			remainder = remainder * hugeint_t(10);
			hugeint_t digit = remainder / divisor;
			remainder = remainder % divisor;
			if (!Hugeint::TryMultiply(quotient, hugeint_t(10), quotient) || !Hugeint::TryAddInPlace(quotient, digit)) {
				return false;
			}
		}
		if (remainder * hugeint_t(2) >= divisor && !Hugeint::TryAddInPlace(quotient, hugeint_t(1))) {
			return false;
		}
		result = negative ? -quotient : quotient;
		return true;
	}

	static bool IgnoreNull() {
		return true;
	}
};

// ---- construction ----------------------------------------------------------------------------------

template <class F>
AggregateFunction WithPhysicalType(PhysicalType type, F &&make) {
	switch (type) {
	case PhysicalType::INT16:
		return make(int16_t());
	case PhysicalType::INT32:
		return make(int32_t());
	case PhysicalType::INT64:
		return make(int64_t());
	case PhysicalType::INT128:
		return make(hugeint_t());
	default:
		throw InternalException("spark sum/avg: unsupported decimal representation");
	}
}

template <class STATE, class IN, class OUT, class OP>
AggregateFunction MakeDecimal(const LogicalType &input, const LogicalType &result) {
	auto function = AggregateFunction::UnaryAggregate<STATE, IN, OUT, OP>(input, result);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	return function;
}

template <class IN, class OUT, int ANSI, int SUMW, bool IS_SUM, bool EXACT = false>
AggregateFunction MakeDecimalAvgWidth(const LogicalType &input, const LogicalType &result) {
	using Impl = typename std::conditional<IS_SUM, DecimalSumOperation<IN, OUT, ANSI, SUMW, EXACT>,
	                                       DecimalAvgOperation<IN, OUT, ANSI, SUMW, EXACT>>::type;
	using State = typename std::conditional<
	    IS_SUM,
	    typename std::conditional<
	        EXACT, DecimalExactSumState,
	        typename std::conditional<std::is_same<IN, hugeint_t>::value, DecimalWideSumState, DecimalSumState>::type>::type,
	    typename std::conditional<EXACT, DecimalExactAvgState, DecimalAvgState>::type>::type;
	auto function = MakeDecimal<State, IN, OUT, Impl>(input, result);
	if (ANSI) {
		function.SetFallible();
	}
	return function;
}

//! wide inputs check the sum after every add, with the sum width as a compile-time constant
template <class IN, class OUT, int ANSI, bool IS_SUM>
AggregateFunction MakeDecimalAvgDispatch(const LogicalType &input, const LogicalType &result, int sum_width) {
	if constexpr (std::is_same<IN, hugeint_t>::value) {
		switch (sum_width) {
#define SPARK_AVG_WIDTH(W)                                                                                            \
	case W:                                                                                                           \
		return MakeDecimalAvgWidth<IN, OUT, ANSI, W, IS_SUM>(input, result);
			SPARK_AVG_WIDTH(29)
			SPARK_AVG_WIDTH(30)
			SPARK_AVG_WIDTH(31)
			SPARK_AVG_WIDTH(32)
			SPARK_AVG_WIDTH(33)
			SPARK_AVG_WIDTH(34)
			SPARK_AVG_WIDTH(35)
			SPARK_AVG_WIDTH(36)
			SPARK_AVG_WIDTH(37)
			SPARK_AVG_WIDTH(38)
#undef SPARK_AVG_WIDTH
		default:
			break;
		}
	}
	return MakeDecimalAvgWidth<IN, OUT, ANSI, 0, IS_SUM>(input, result);
}

template <class IN, class OUT, bool IS_SUM>
AggregateFunction MakeDecimalAvg(const LogicalType &input, const LogicalType &result, int ansi, int sum_width) {
	return ansi == 2   ? MakeDecimalAvgDispatch<IN, OUT, 2, IS_SUM>(input, result, sum_width)
	       : ansi == 1 ? MakeDecimalAvgDispatch<IN, OUT, 1, IS_SUM>(input, result, sum_width)
	                   : MakeDecimalAvgDispatch<IN, OUT, 0, IS_SUM>(input, result, sum_width);
}

//! The decimal overloads are chosen at bind time: the implementation depends on the precision
template <bool IS_SUM, bool TRY = false>
unique_ptr<FunctionData> BindDecimal(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto decimal_type = input.GetArguments()[0]->GetReturnType();
	auto width = DecimalType::GetWidth(decimal_type);
	auto scale = DecimalType::GetScale(decimal_type);
	LogicalType result_type =
	    IS_SUM ? LogicalType::DECIMAL(uint8_t(MinValue<int>(38, width + 10)), scale)
	           : LogicalType::DECIMAL(uint8_t(MinValue<int>(38, width + 4)), uint8_t(MinValue<int>(38, scale + 4)));
	int ansi = !TRY && SparkAnsiEnabled(input.GetClientContext()) ? 1 : 0;
	auto implementation = WithPhysicalType(decimal_type.InternalType(), [&](auto in) {
		return WithPhysicalType(result_type.InternalType(), [&](auto out) {
			using IN = decltype(in);
			using OUT = decltype(out);
			return MakeDecimalAvg<IN, OUT, IS_SUM>(decimal_type, result_type, ansi, MinValue<int>(38, width + 10));
		});
	});
	function.ReplaceImplementation(implementation);
	function.SetName(Identifier(TRY ? (IS_SUM ? "spark_try_sum" : "spark_try_avg") : IS_SUM ? "spark_sum" : "spark_avg"));
	function.GetArguments()[0] = decimal_type;
	function.SetReturnType(result_type);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	return nullptr;
}

//! Spark's ungrouped and window decimal sum / avg (and try_sum / try_avg) keep the exact running total and check only
//! the result (single-partition Spark); under ANSI its overflow is NUMERIC_VALUE_OUT_OF_RANGE, where a grouped one
//! (checked on every row) is ARITHMETIC_OVERFLOW. The plan pass calls this for the aggregates it finds without groups
//! and for window aggregates: they get the exact variant (ANSI = 2 raises, 0 is NULL).
void UngroupedDecimalImpl(BoundAggregateFunction &function, bool ansi) {
	auto name = function.GetName().GetIdentifierName();
	bool is_try = name == "spark_try_sum" || name == "spark_try_avg";
	bool is_sum = name == "spark_sum" || name == "spark_try_sum";
	if ((!is_sum && name != "spark_avg" && name != "spark_try_avg") || function.GetArguments().size() != 1 ||
	    function.GetArguments()[0].id() != LogicalTypeId::DECIMAL || function.GetReturnType().id() != LogicalTypeId::DECIMAL) {
		// (an aggregate whose state is exported has the AGGREGATE_STATE struct as its return type: left as it is)
		return;
	}
	auto decimal_type = function.GetArguments()[0];
	auto result_type = function.GetReturnType();
	bool raise = ansi && !is_try;
	auto implementation = WithPhysicalType(decimal_type.InternalType(), [&](auto in) {
		return WithPhysicalType(result_type.InternalType(), [&](auto out) {
			using IN = decltype(in);
			using OUT = decltype(out);
			if (is_sum) {
				return raise ? MakeDecimalAvgWidth<IN, OUT, 2, 0, true, true>(decimal_type, result_type)
				             : MakeDecimalAvgWidth<IN, OUT, 0, 0, true, true>(decimal_type, result_type);
			}
			return raise ? MakeDecimalAvgWidth<IN, OUT, 2, 0, false, true>(decimal_type, result_type)
			             : MakeDecimalAvgWidth<IN, OUT, 0, 0, false, true>(decimal_type, result_type);
		});
	});
	function.ReplaceImplementation(implementation);
	// its own name (spark_sum_exact, ...): a plan that is serialized and read back (FunctionSerializer binds the
	// function again by name and argument types) gets the exact variant, not the grouped one
	function.SetName(Identifier(name + "_exact"));
	function.GetArguments()[0] = decimal_type;
	function.SetReturnType(result_type);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
}

//! the bind of spark_sum_exact / spark_avg_exact / spark_try_sum_exact / spark_try_avg_exact (the names the plan pass
//! gives the exact variant): the decimal overload's bind, then the exact implementation
template <bool IS_SUM, bool TRY>
unique_ptr<FunctionData> BindDecimalExact(BindAggregateFunctionInput &input) {
	auto result = BindDecimal<IS_SUM, TRY>(input);
	auto &function = input.GetBoundFunction();
	function.SetName(Identifier(TRY ? (IS_SUM ? "spark_try_sum" : "spark_try_avg") : IS_SUM ? "spark_sum" : "spark_avg"));
	UngroupedDecimalImpl(function, !TRY && SparkAnsiEnabled(input.GetClientContext()));
	return result;
}

// ---- sum / avg of decimals beside one DISTINCT column set ---------------------------------------------------------

//! Spark plans an ungrouped aggregate with one DISTINCT column set (and no FILTER on it) as hash aggregates grouped by
//! the distinct columns (AggUtils.planAggregateWithOneDistinct): a non-distinct decimal sum / avg is first summed per
//! distinct key in an UnsafeRow buffer DECIMAL(min(38, p + 10), s), checked on every update (once it does not fit it
//! is NULL, and stays NULL); the final, ungrouped aggregate adds the partials exactly and checks only the total. So
//! a partial that overflows is the grouped class (ARITHMETIC_OVERFLOW under ANSI) and a total that does not fit the
//! ungrouped one (NUMERIC_VALUE_OUT_OF_RANGE). The state keeps the exact total and the partial per key (the key is
//! DuckDB's sort key of the distinct columns: NULLs, -0.0 / 0.0 and NaNs as DuckDB's DISTINCT groups them); after a
//! partial overflows the keys are dropped (the result is decided). A state that has read KEYED_ROWS rows, all of them
//! below SMALL_VALUE, drops the keys too and from then on keys only larger values: 10^13 values below 10^25 stay a
//! factor of ten away from the limit, so sums of ordinary data need no map. (What this can miss: after that many
//! small rows, a key whose large values alone come within the sum of its small ones of 10^38.) Only DECIMAL(29-38) inputs get it: a narrower
//! partial reaches its width only after more than 10^10 rows.
struct DecimalKeyedState {
	DecimalExactAvgState total;
	bool key_overflow;
	bool large_only;
	idx_t rows;
	string_map_t<hugeint_t> *partials;
};

template <bool IS_SUM, bool RAISE>
struct DecimalKeyedOperation {
	static constexpr idx_t KEYED_ROWS = 10240;

	static bool IsSmall(const hugeint_t &value) {
		// |value| < 2^83, about 10^25
		return value.upper < (int64_t(1) << 19) && value.upper >= -(int64_t(1) << 19);
	}

	static uint8_t SumWidth(const BoundAggregateFunction &function) {
		return uint8_t(MinValue<int>(38, DecimalType::GetWidth(function.GetArguments()[0]) + 10));
	}

	static void Overflowed(DecimalKeyedState &state) {
		state.key_overflow = true;
		delete state.partials;
		state.partials = nullptr;
	}

	//! adds `value` to the partial of `key` (copied to the arena when it is new); false when the partial overflows
	static bool AddPartial(DecimalKeyedState &state, const string_t &key, const hugeint_t &value, uint8_t width,
	                       ArenaAllocator &allocator) {
		if (!state.partials) {
			state.partials = new string_map_t<hugeint_t>();
		}
		auto &partials = *state.partials;
		auto entry = partials.find(key);
		if (entry == partials.end()) {
			string_t stored = key;
			if (!key.IsInlined()) {
				auto memory = allocator.Allocate(key.GetSize());
				memcpy(memory, key.GetData(), key.GetSize());
				stored = string_t(char_ptr_cast(memory), UnsafeNumericCast<uint32_t>(key.GetSize()));
			}
			entry = partials.emplace(stored, hugeint_t(0)).first;
		}
		return Hugeint::TryAddInPlace(entry->second, value) && FitsWidth(entry->second, width);
	}

	template <class STATE>
	static void Initialize(STATE &state) {
		memset(&state.total, 0, sizeof(state.total));
		state.key_overflow = false;
		state.large_only = false;
		state.rows = 0;
		state.partials = nullptr;
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (source.total.count == 0) {
			return;
		}
		target.total.count += source.total.count;
		MergeExactState<hugeint_t>(source.total, target.total);
		target.large_only = target.large_only || source.large_only;
		if (target.key_overflow) {
			return;
		}
		if (source.key_overflow) {
			Overflowed(target);
			return;
		}
		if (!source.partials) {
			return;
		}
		auto width = SumWidth(input.function);
		for (auto &entry : *source.partials) {
			if (!AddPartial(target, entry.first, entry.second, width, input.allocator)) {
				Overflowed(target);
				return;
			}
		}
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (state.total.count == 0) {
			finalize_data.ReturnNull();
			return;
		}
		if (state.key_overflow) {
			if (RAISE) {
				ThrowDecimalAvgSumOverflow();
			}
			finalize_data.ReturnNull();
			return;
		}
		if constexpr (IS_SUM) {
			DecimalExactSumState sum {state.total.value, state.total.small, true, state.total.overflow,
			                          state.total.high};
			DecimalSumOperation<hugeint_t, hugeint_t, RAISE ? 2 : 0, 0, true>::template Finalize<T>(sum, target,
			                                                                                       finalize_data);
		} else {
			DecimalAvgOperation<hugeint_t, hugeint_t, RAISE ? 2 : 0, 0, true>::template Finalize<T>(
			    state.total, target, finalize_data);
		}
	}

	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.partials;
		state.partials = nullptr;
	}

	//! inputs[0] is the decimal, the others the distinct columns
	static void Update(Vector inputs[], AggregateInputData &input, idx_t input_count, Vector &state_vector,
	                   idx_t count) {
		UnifiedVectorFormat values;
		inputs[0].ToUnifiedFormat(count, values);
		auto value_data = UnifiedVectorFormat::GetData<hugeint_t>(values);
		auto states = state_vector.Values<DecimalKeyedState *>();
		if (count == 0) {
			return;
		}
		// (an ungrouped aggregate: one state)
		auto &state = *states[0].GetValue();
		bool all_small = true;
		for (idx_t i = 0; i < count; i++) {
			auto index = values.sel->get_index(i);
			if (values.validity.RowIsValid(index)) {
				state.total.count++;
				AddExact(state.total, value_data[index]);
				all_small = all_small && IsSmall(value_data[index]);
			}
		}
		state.rows += count;
		if (state.key_overflow || (state.large_only && all_small)) {
			return;
		}
		if (all_small && state.rows > KEYED_ROWS && !state.large_only) {
			bool drop = true;
			if (state.partials) {
				for (auto &entry : *state.partials) {
					drop = drop && IsSmall(entry.second / Hugeint::Convert(KEYED_ROWS));
				}
			}
			if (drop) {
				state.large_only = true;
				delete state.partials;
				state.partials = nullptr;
				return;
			}
		}
		vector<LogicalType> key_types;
		for (idx_t c = 1; c < input_count; c++) {
			key_types.push_back(inputs[c].GetType());
		}
		DataChunk key_columns;
		key_columns.InitializeEmpty(key_types);
		for (idx_t c = 1; c < input_count; c++) {
			key_columns.data[c - 1].Reference(inputs[c]);
		}
		key_columns.SetCardinalityUnsafe(count);
		Vector keys(LogicalType::BLOB, count);
		vector<OrderModifiers> modifiers(key_types.size(),
		                                 OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
		CreateSortKeyHelpers::CreateSortKey(key_columns, modifiers, keys);
		UnifiedVectorFormat key_format;
		keys.ToUnifiedFormat(count, key_format);
		auto key_data = UnifiedVectorFormat::GetData<string_t>(key_format);
		auto width = SumWidth(input.function);
		for (idx_t i = 0; i < count; i++) {
			auto index = values.sel->get_index(i);
			if (!values.validity.RowIsValid(index) || (state.large_only && IsSmall(value_data[index]))) {
				continue;
			}
			if (!AddPartial(state, key_data[key_format.sel->get_index(i)], value_data[index], width, input.allocator)) {
				Overflowed(state);
				return;
			}
		}
	}
};

template <bool IS_SUM, bool RAISE>
AggregateFunction MakeDecimalKeyed(const vector<LogicalType> &arguments, const LogicalType &result) {
	using OP = DecimalKeyedOperation<IS_SUM, RAISE>;
	AggregateFunction function(arguments, result, AggregateFunction::StateSize<DecimalKeyedState>,
	                           AggregateFunction::StateInitialize<DecimalKeyedState, OP>, OP::Update,
	                           AggregateFunction::StateCombine<DecimalKeyedState, OP>,
	                           AggregateFunction::StateFinalize<DecimalKeyedState, hugeint_t, OP>, nullptr, nullptr,
	                           AggregateFunction::StateDestroy<DecimalKeyedState, OP>);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	if (RAISE) {
		function.SetFallible();
	}
	return function;
}

//! The plan pass calls this for a non-distinct decimal sum / avg (or try_sum / try_avg) of an ungrouped aggregate
//! with one DISTINCT column set without FILTER; true when it took the keyed variant (the caller then appends the
//! distinct columns, `key_types`, to its arguments), false for narrower inputs and other aggregates.
bool KeyedDecimalImpl(BoundAggregateFunction &function, const vector<LogicalType> &key_types, bool ansi) {
	auto name = function.GetName().GetIdentifierName();
	bool is_try = name == "spark_try_sum" || name == "spark_try_avg";
	bool is_sum = name == "spark_sum" || name == "spark_try_sum";
	if ((!is_sum && name != "spark_avg" && name != "spark_try_avg") || function.GetArguments().size() != 1 ||
	    function.GetArguments()[0].id() != LogicalTypeId::DECIMAL ||
	    function.GetReturnType().id() != LogicalTypeId::DECIMAL ||
	    DecimalType::GetWidth(function.GetArguments()[0]) + 10 <= Decimal::MAX_WIDTH_DECIMAL || key_types.empty()) {
		return false;
	}
	D_ASSERT(function.GetArguments()[0].InternalType() == PhysicalType::INT128 &&
	         function.GetReturnType().InternalType() == PhysicalType::INT128);
	auto arguments = function.GetArguments();
	for (auto &type : key_types) {
		arguments.push_back(type);
	}
	auto result_type = function.GetReturnType();
	bool raise = ansi && !is_try;
	auto implementation = is_sum ? (raise ? MakeDecimalKeyed<true, true>(arguments, result_type)
	                                      : MakeDecimalKeyed<true, false>(arguments, result_type))
	                             : (raise ? MakeDecimalKeyed<false, true>(arguments, result_type)
	                                      : MakeDecimalKeyed<false, false>(arguments, result_type));
	function.ReplaceImplementation(implementation);
	function.SetName(Identifier(name));
	function.GetArguments() = arguments;
	function.SetReturnType(result_type);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	// the state cannot be exported (re-bound by name with one argument)
	function.GetCallbacks().get_state_type = nullptr;
	return true;
}

AggregateFunction MakeDoubleSum();
AggregateFunction MakeDoubleAvg();

//! sum / avg of a string or an untyped NULL: Spark casts the argument to DOUBLE
template <bool IS_SUM>
unique_ptr<FunctionData> BindCastToDouble(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	// Spark's implicit cast: a string that is not a number is NULL (non-ANSI); under ANSI it is an error
	bool try_cast = !SparkAnsiEnabled(input.GetClientContext());
	// (Sum / Average widen inside their update expressions, no Cast in Spark's plan)
	input.GetArguments()[0] =
	    InternalDoubleCast(input.GetClientContext(), std::move(input.GetArguments()[0]), try_cast);
	function.ReplaceImplementation(IS_SUM ? MakeDoubleSum() : MakeDoubleAvg());
	function.SetName(Identifier(IS_SUM ? "spark_sum" : "spark_avg"));
	function.GetArguments()[0] = LogicalType::DOUBLE;
	function.SetReturnType(LogicalType::DOUBLE);
	return nullptr;
}

//! sum / avg of a TIMESTAMP: Spark sums Cast(e AS DOUBLE), the seconds since the epoch of the instant (in the session
//! zone, a DST gap wall clock is the time after the gap); a TIMESTAMP_NTZ is rejected (TypeCoercion's rule for Sum and
//! Average casts only TimestampType)
template <bool IS_SUM>
unique_ptr<FunctionData> BindTimestampToDouble(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &arg = input.GetArguments()[0];
	if (arg->GetReturnType().id() == LogicalTypeId::TIMESTAMP && arg->GetReturnType().GetAlias() == "spark_timestamp_ntz") {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s(%s)\" due to data type "
		                      "mismatch: Parameter 1 requires the \"NUMERIC\" or \"ANSI INTERVAL\" type, however the "
		                      "argument has the type \"TIMESTAMP_NTZ\".",
		                      IS_SUM ? "sum" : "avg", arg->ToString());
	}
	vector<unique_ptr<Expression>> cast_args;
	cast_args.push_back(std::move(arg));
	cast_args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::DOUBLE)));
	FunctionBinder binder(context);
	arg = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("cast_value"), std::move(cast_args));
	auto &function = input.GetBoundFunction();
	auto name = function.GetName();
	function.ReplaceImplementation(IS_SUM ? MakeDoubleSum() : MakeDoubleAvg());
	function.SetName(name);
	function.GetArguments()[0] = LogicalType::DOUBLE;
	function.SetReturnType(LogicalType::DOUBLE);
	return nullptr;
}

AggregateFunction CastingOverload(const LogicalType &type, bind_aggregate_function_t bind) {
	AggregateFunction function({type}, LogicalType::DOUBLE, nullptr, nullptr, nullptr, nullptr, nullptr,
	                           FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, bind);
	function.GetSignature().GetParameter(0).SetName("arg");
	return function;
}

//! any other argument type: Spark's error instead of "no function matches spark_sum(...)"
template <bool IS_SUM>
unique_ptr<FunctionData> BindUnsupported(BindAggregateFunctionInput &input) {
	throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s(%s)\" due to data type mismatch: "
	                      "Parameter 1 requires the (\"NUMERIC\" or \"INTERVAL DAY TO SECOND\" or \"INTERVAL YEAR TO "
	                      "MONTH\") type, however the argument has the type \"%s\".",
	                      IS_SUM ? "sum" : "avg", input.GetArguments()[0]->ToString(),
	                      input.GetArguments()[0]->GetReturnType().ToString());
}

AggregateFunction DecimalWildcard(bind_aggregate_function_t bind) {
	AggregateFunction function({}, LogicalTypeId::DECIMAL, nullptr, nullptr, nullptr, nullptr, nullptr,
	                           FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, bind);
	function.GetSignature().AddParameter("arg", LogicalTypeId::DECIMAL);
	return function;
}

template <class INPUT, bool CHECKED>
AggregateFunction IntegerSumImpl(const LogicalType &type);

//! ANSI mode: the BIGINT sum raises on overflow, chosen when the call is bound
template <class INPUT>
unique_ptr<FunctionData> BindIntegerSum(BindAggregateFunctionInput &input) {
	if (input.GetArguments()[0]->GetReturnType().id() == LogicalTypeId::SQLNULL) {
		// an untyped NULL (DuckDB picks an integer overload for it): Spark's implicit cast to DOUBLE; the checked
		// BIGINT sum below would read the NULL vector as BIGINT
		return BindCastToDouble<true>(input);
	}
	if (SparkAnsiEnabled(input.GetClientContext())) {
		auto &function = input.GetBoundFunction();
		auto type = input.GetArguments()[0]->GetReturnType();
		function.ReplaceImplementation(IntegerSumImpl<INPUT, true>(type));
		function.SetName(Identifier("spark_sum"));
		function.GetArguments()[0] = type;
		function.SetReturnType(LogicalType::BIGINT);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	}
	return nullptr;
}

template <class INPUT, bool CHECKED>
AggregateFunction IntegerSumImpl(const LogicalType &type) {
	auto function =
	    AggregateFunction::UnaryAggregate<IntegerSumState, INPUT, int64_t, IntegerSumOperation<CHECKED>>(
	        type, LogicalType::BIGINT);
	function.GetSignature().GetParameter(0).SetName("arg");
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	if (CHECKED) {
		function.SetFallible();
	} else {
		function.SetBindCallback(BindIntegerSum<INPUT>);
	}
	return function;
}

template <class INPUT>
AggregateFunction IntegerSum(const LogicalType &type) {
	return IntegerSumImpl<INPUT, false>(type);
}

template <class INPUT>
AggregateFunction TryIntegerSum(const LogicalType &type) {
	auto function = AggregateFunction::UnaryAggregate<TrySumState, INPUT, int64_t, TrySumOperation>(type, LogicalType::BIGINT);
	function.GetSignature().GetParameter(0).SetName("arg");
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	return function;
}

template <class INPUT>
AggregateFunction DoubleAvg(const LogicalType &type) {
	auto function =
	    AggregateFunction::UnaryAggregate<DoubleAvgState, INPUT, double, DoubleAvgOperation>(type, LogicalType::DOUBLE);
	function.GetSignature().GetParameter(0).SetName("arg");
	return function;
}

AggregateFunction MakeDoubleSum() {
	auto function = AggregateFunction::UnaryAggregate<DoubleSumState, double, double, DoubleSumOperation>(
	    LogicalType::DOUBLE, LogicalType::DOUBLE);
	function.GetSignature().GetParameter(0).SetName("arg");
	return function;
}

AggregateFunction MakeDoubleAvg() {
	return DoubleAvg<double>(LogicalType::DOUBLE);
}

//! var_pop / stddev_pop / covar_pop / regr_*: Spark's parameters are DOUBLE. A number converts, a string converts too
//! (NULL when it is not a number, an error under ANSI), any other type is Spark's analysis error. The call stays an
//! aggregate (OVER, DISTINCT and FILTER work): the arguments are cast and DuckDB's own function over DOUBLE is used.
unique_ptr<Expression> StringAsDouble(ClientContext &context, unique_ptr<Expression> arg);

//! regr_avgx / regr_avgy / regr_sxx / regr_syy with a constant NULL argument: Spark folds If(y IS NULL OR x IS NULL, ..)
void FoldNullOperand(ClientContext &context, const string &name, vector<unique_ptr<Expression>> &arguments) {
	if (arguments.size() != 2 ||
	    !(name == "regr_avgx" || name == "regr_avgy" || name == "regr_sxx" || name == "regr_syy")) {
		return;
	}
	for (idx_t i = 0; i < 2; i++) {
		auto &argument = *arguments[i];
		Value value;
		if (argument.GetReturnType().id() == LogicalTypeId::SQLNULL ||
		    (argument.IsFoldable() && ExpressionExecutor::TryEvaluateScalar(context, argument, value) && value.IsNull())) {
			arguments[1 - i] = make_uniq<BoundConstantExpression>(Value(LogicalType::DOUBLE));
			return;
		}
	}
}

unique_ptr<FunctionData> BindDoubleParams(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &context = input.GetClientContext();
	for (auto &arg : input.GetArguments()) {
		auto type = arg->GetReturnType();
		if (!(type.id() == LogicalTypeId::SQLNULL || type.id() == LogicalTypeId::VARCHAR || type.IsNumeric())) {
			string name = type.id() == LogicalTypeId::BLOB ? "BINARY" : StringUtil::Upper(type.ToString());
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the function call due to "
			                      "data type mismatch: the parameter requires the \"DOUBLE\" type, however the argument "
			                      "has the type \"%s\".",
			                      name);
		}
	}
	auto function_name = function.GetName().GetIdentifierName();
	auto &arguments = input.GetArguments();
	FoldNullOperand(context, function_name, arguments);
	if ((function_name == "regr_avgx" || function_name == "regr_avgy") && arguments.size() == 2) {
		// Spark's RegrAvgX / RegrAvgY: Average(If(y IS NULL OR x IS NULL, NULL, x)), so a DECIMAL keeps Average's
		// decimal(p + 4, s + 4)
		idx_t averaged = function_name == "regr_avgx" ? 1 : 0;
		if (arguments[averaged]->GetReturnType().id() == LogicalTypeId::DECIMAL) {
			auto other = std::move(arguments[1 - averaged]);
			if (other->GetReturnType().id() == LogicalTypeId::VARCHAR) {
				other = StringAsDouble(context, std::move(other));
			}
			auto value = std::move(arguments[averaged]);
			auto type = value->GetReturnType();
			auto is_null = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
			is_null->GetChildrenMutable().push_back(std::move(other));
			auto filtered = make_uniq<BoundCaseExpression>(
			    std::move(is_null), make_uniq<BoundConstantExpression>(Value(type)), std::move(value));
			arguments.clear();
			arguments.push_back(std::move(filtered));
			function.GetArguments().resize(1);
			function.GetArguments()[0] = type;
			return BindDecimal<false>(input);
		}
	}
	vector<LogicalType> types;
	for (auto &arg : input.GetArguments()) {
		auto type = arg->GetReturnType();
		bool is_string = type.id() == LogicalTypeId::VARCHAR;
		// (RegrAvgX / RegrAvgY average their value with no Cast in Spark's plan: the FLOAT rounding stays)
		bool averaged = (function_name == "regr_avgx" && &arg == &input.GetArguments()[1]) ||
		                (function_name == "regr_avgy" && &arg == &input.GetArguments()[0]);
		arg = is_string ? StringAsDouble(context, std::move(arg))
		      : averaged ? InternalDoubleCast(context, std::move(arg), false)
		                 : BoundCastExpression::AddCastToType(context, std::move(arg), LogicalType::DOUBLE);
		types.push_back(LogicalType::DOUBLE);
	}
	QueryErrorContext error_context;
	auto entry = Catalog::GetEntry<AggregateFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), function.GetName()),
	    OnEntryNotFound::THROW_EXCEPTION, error_context);
	auto core = entry->functions.GetFunctionByArguments(context, types);
	function.ReplaceImplementation(*core);
	for (idx_t i = 0; i < types.size(); i++) {
		function.GetArguments()[i] = LogicalType::DOUBLE;
	}
	function.SetReturnType(core->GetReturnType());
	return nullptr;
}

AggregateFunctionSet DoubleParamsAggregate(const char *name, idx_t n) {
	AggregateFunctionSet set {Identifier(name)};
	AggregateFunction function(vector<LogicalType>(n, LogicalType::ANY), LogicalType::DOUBLE, nullptr, nullptr,
	                           nullptr, nullptr, nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
	                           BindDoubleParams);
	set.AddFunction(function);
	return set;
}


// ---- var_samp / stddev_samp / skewness / kurtosis / covar_samp / corr ----------------------------------------------
//===--------------------------------------------------------------------===//
// max / min of FLOAT / DOUBLE: Spark's Max / Min keep the first of equal values (Greatest / Least replace the buffer
// only on a strictly greater / smaller value; 0.0 and -0.0 are equal in its ordering, NaN is the greatest). DuckDB's
// keep the last. Same NaN ordering as DuckDB's comparison operators.
//===--------------------------------------------------------------------===//
template <class T>
struct FirstMinMaxState {
	T value;
	bool isset;
};

template <bool MAX>
struct FirstMinMaxOperation {
	template <class T>
	static inline bool Better(const T &candidate, const T &current) {
		return MAX ? GreaterThan::Operation(candidate, current) : LessThan::Operation(candidate, current);
	}
	template <class STATE>
	static void Initialize(STATE &state) {
		state.isset = false;
	}
	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		if (!state.isset || Better(input, state.value)) {
			state.value = input;
			state.isset = true;
		}
	}
	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input, idx_t) {
		Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
	}
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (source.isset && (!target.isset || Better(source.value, target.value))) {
			target = source;
		}
	}
	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (!state.isset) {
			finalize_data.ReturnNull();
			return;
		}
		target = state.value;
	}
	static bool IgnoreNull() {
		return true;
	}
};

} // namespace

//! The dialect's max / min of a FLOAT / DOUBLE (spark_functions.cpp, NestedMaxMin)
AggregateFunction SparkFloatMaxMin(bool max, const LogicalType &type) {
	AggregateFunction function = type.id() == LogicalTypeId::FLOAT
	    ? (max ? AggregateFunction::UnaryAggregate<FirstMinMaxState<float>, float, float, FirstMinMaxOperation<true>>(type, type)
	           : AggregateFunction::UnaryAggregate<FirstMinMaxState<float>, float, float, FirstMinMaxOperation<false>>(type, type))
	    : (max ? AggregateFunction::UnaryAggregate<FirstMinMaxState<double>, double, double, FirstMinMaxOperation<true>>(type, type)
	           : AggregateFunction::UnaryAggregate<FirstMinMaxState<double>, double, double, FirstMinMaxOperation<false>>(type, type));
	// named max / min: DuckDB's optimizer answers an ungrouped max / min of a scan from its statistics (by name), and a
	// plan copied by serialization finds DuckDB's own function (only the tie between 0.0 and -0.0 differs)
	function.SetName(Identifier(max ? "max" : "min"));
	function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
	return function;
}

namespace {

//===--------------------------------------------------------------------===//
// max_by / min_by: Spark's MaxBy / MinBy (MaxByAndMinBy.scala). The buffer (value, extremumOrdering) keeps the old
// value only when its ordering is strictly better (MaxBy: old > new, MinBy: old < new), so a later row with an equal
// ordering replaces it; a merge lets the right buffer win a tie. A NULL ordering skips the row; a NULL value with the
// extreme ordering is returned. DuckDB's arg_max_null / arg_min_null keep the first of equal orderings. The key
// comparisons are those arg_max_null used: DuckDB's comparison operators for the types it compared typed (NaN is the
// greatest, -0.0 equals 0.0), a sort key for the others (nested, INTERVAL, TIME WITH TIME ZONE, ...), so only ties
// change. The value is kept as its bytes (fixed-size types), as a string in the arena, or as a sort key (nested).
//===--------------------------------------------------------------------===//
enum class ByValueKind : uint8_t { FIXED, STRING, SORT_KEY };

template <class T>
struct ByTypedKey {
	using TYPE = T;
	static constexpr bool IS_STRING = false;
	static constexpr bool SORT_KEY = false;
};
struct ByStringKey {
	using TYPE = string_t;
	static constexpr bool IS_STRING = true;
	static constexpr bool SORT_KEY = false;
};
struct BySortKey {
	using TYPE = string_t;
	static constexpr bool IS_STRING = true;
	static constexpr bool SORT_KEY = true;
};

template <class K>
struct SparkByState {
	K ext;
	//! the value: its bytes (FIXED) or a string_t (STRING / SORT_KEY)
	data_t value[sizeof(string_t)];
	//! arena allocation sizes of a non-inlined ordering / value string (reused when overwriting)
	uint32_t ext_alloc;
	uint32_t value_alloc;
	bool has_ext;
	bool value_valid;
};

//! Copies a string into the state's arena allocation, reusing it when large enough
inline void ByAssignString(string_t &target, uint32_t &alloc, const string_t &input, ArenaAllocator &arena) {
	if (input.IsInlined()) {
		target = input;
		alloc = 0;
		return;
	}
	auto len = UnsafeNumericCast<uint32_t>(input.GetSize());
	char *ptr;
	if (alloc >= len) {
		ptr = target.GetDataWriteable();
	} else {
		alloc = UnsafeNumericCast<uint32_t>(NextPowerOfTwo(len));
		ptr = char_ptr_cast(arena.Allocate(alloc));
	}
	memcpy(ptr, input.GetData(), len);
	target = string_t(ptr, len);
}

inline string_t ByLoadString(const data_t *bytes) {
	string_t result;
	memcpy(static_cast<void *>(&result), bytes, sizeof(string_t));
	return result;
}

inline void ByStoreString(data_t *bytes, const string_t &value) {
	memcpy(bytes, static_cast<const void *>(&value), sizeof(string_t));
}

template <bool MAX, class KEY, ByValueKind VALUE>
struct SparkByOperation {
	using K = typename KEY::TYPE;
	using STATE = SparkByState<K>;
	static constexpr OrderType ORDER = MAX ? OrderType::DESCENDING : OrderType::ASCENDING;

	//! Spark's predicate(old, new): the old ordering is strictly better, so the buffer keeps its value
	static inline bool Better(const K &old_key, const K &new_key) {
		if constexpr (KEY::SORT_KEY) {
			// the sort key's direction encodes max / min
			return LessThan::Operation(old_key, new_key);
		}
		return MAX ? GreaterThan::Operation(old_key, new_key) : LessThan::Operation(old_key, new_key);
	}

	static inline void AssignExt(STATE &state, const K &key, ArenaAllocator &arena) {
		if constexpr (KEY::IS_STRING) {
			// equal orderings need no copy (Greatest / Least keep either)
			if (!state.has_ext || Better(key, state.ext)) {
				ByAssignString(reinterpret_cast<string_t &>(state.ext), state.ext_alloc,
				               reinterpret_cast<const string_t &>(key), arena);
			}
		} else {
			state.ext = key;
		}
		state.has_ext = true;
	}

	static inline void AssignValueString(STATE &state, const string_t &value, ArenaAllocator &arena) {
		auto current = ByLoadString(state.value);
		ByAssignString(current, state.value_alloc, value, arena);
		ByStoreString(state.value, current);
	}

	//! The rows of a chunk in order; WIDTH: the byte width of a FIXED value
	template <idx_t WIDTH>
	static void UpdateRows(Vector &value, const UnifiedVectorFormat &vdata, const UnifiedVectorFormat &kdata,
	                       const UnifiedVectorFormat &sdata, AggregateInputData &aggr_input, idx_t count) {
		auto keys = UnifiedVectorFormat::GetData<K>(kdata);
		auto states = UnifiedVectorFormat::GetData<STATE *>(sdata);
		// SORT_KEY values: the rows whose value a state takes, encoded once the chunk is decided (in row order, so a
		// state that takes several values ends with the last)
		SelectionVector assign_sel;
		idx_t assign_count = 0;
		STATE *last_state = nullptr;
		if constexpr (VALUE == ByValueKind::SORT_KEY) {
			assign_sel.Initialize(count);
		}
		for (idx_t i = 0; i < count; i++) {
			const auto kidx = kdata.sel->get_index(i);
			if (!kdata.validity.RowIsValid(kidx)) {
				continue;
			}
			auto &state = *states[sdata.sel->get_index(i)];
			const auto &key = keys[kidx];
			if (state.has_ext && Better(state.ext, key)) {
				continue;
			}
			AssignExt(state, key, aggr_input.allocator);
			const auto vidx = vdata.sel->get_index(i);
			state.value_valid = vdata.validity.RowIsValid(vidx);
			if (!state.value_valid) {
				continue;
			}
			if constexpr (VALUE == ByValueKind::FIXED) {
				memcpy(state.value, vdata.data + vidx * WIDTH, WIDTH);
			} else if constexpr (VALUE == ByValueKind::STRING) {
				AssignValueString(state, UnifiedVectorFormat::GetData<string_t>(vdata)[vidx], aggr_input.allocator);
			} else {
				if (&state == last_state) {
					// the state's previous value in this chunk is superseded
					assign_count--;
				}
				assign_sel.set_index(assign_count++, i);
				last_state = &state;
			}
		}
		if constexpr (VALUE != ByValueKind::SORT_KEY) {
			return;
		}
		if (assign_count == 0) {
			return;
		}
		Vector sliced(value, assign_sel, assign_count);
		Vector value_keys(LogicalType::BLOB, assign_count);
		CreateSortKeyHelpers::CreateSortKey(sliced, assign_count,
		                                    OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST), value_keys);
		UnifiedVectorFormat value_key_data;
		value_keys.ToUnifiedFormat(value_key_data);
		auto value_key_values = UnifiedVectorFormat::GetData<string_t>(value_key_data);
		for (idx_t j = 0; j < assign_count; j++) {
			auto &state = *states[sdata.sel->get_index(assign_sel.get_index(j))];
			AssignValueString(state, value_key_values[value_key_data.sel->get_index(j)], aggr_input.allocator);
		}
	}

	static void Update(Vector inputs[], AggregateInputData &aggr_input, idx_t, Vector &state_vector, idx_t count) {
		auto &value = inputs[0];
		auto &by = inputs[1];
		UnifiedVectorFormat vdata;
		value.ToUnifiedFormat(vdata);
		UnifiedVectorFormat kdata;
		Vector sort_keys(LogicalType::BLOB, KEY::SORT_KEY ? count : 0);
		if constexpr (KEY::SORT_KEY) {
			CreateSortKeyHelpers::CreateSortKeyWithValidity(by, sort_keys, OrderModifiers(ORDER, OrderByNullType::NULLS_LAST),
			                                                count);
			sort_keys.ToUnifiedFormat(kdata);
		} else {
			by.ToUnifiedFormat(kdata);
		}
		UnifiedVectorFormat sdata;
		state_vector.ToUnifiedFormat(sdata);
		if constexpr (VALUE != ByValueKind::FIXED) {
			UpdateRows<0>(value, vdata, kdata, sdata, aggr_input, count);
		} else {
			switch (GetTypeIdSize(value.GetType().InternalType())) {
			case 1:
				return UpdateRows<1>(value, vdata, kdata, sdata, aggr_input, count);
			case 2:
				return UpdateRows<2>(value, vdata, kdata, sdata, aggr_input, count);
			case 4:
				return UpdateRows<4>(value, vdata, kdata, sdata, aggr_input, count);
			case 8:
				return UpdateRows<8>(value, vdata, kdata, sdata, aggr_input, count);
			case 16:
				return UpdateRows<16>(value, vdata, kdata, sdata, aggr_input, count);
			default:
				throw InternalException("max_by / min_by: unexpected value width");
			}
		}
	}

	//! Merge(left = target, right = source): the right buffer wins a tie
	template <class S, class OP>
	static void Combine(const S &source, S &target, AggregateInputData &aggr_input) {
		if (!source.has_ext || (target.has_ext && Better(target.ext, source.ext))) {
			return;
		}
		AssignExt(target, source.ext, aggr_input.allocator);
		target.value_valid = source.value_valid;
		if (!source.value_valid) {
			return;
		}
		if constexpr (VALUE == ByValueKind::FIXED) {
			memcpy(target.value, source.value, sizeof(target.value));
		} else {
			AssignValueString(target, ByLoadString(source.value), aggr_input.allocator);
		}
	}

	static inline void FinalizeState(STATE &state, AggregateFinalizeData &finalize_data, data_ptr_t fixed_data,
	                                 idx_t width) {
		if (!state.has_ext || !state.value_valid) {
			finalize_data.ReturnNull();
			return;
		}
		auto &result = finalize_data.result;
		if constexpr (VALUE == ByValueKind::FIXED) {
			memcpy(fixed_data + finalize_data.result_idx * width, state.value, width);
		} else if constexpr (VALUE == ByValueKind::STRING) {
			FlatVector::GetDataMutable<string_t>(result)[finalize_data.result_idx] =
			    StringVector::AddStringOrBlob(result, ByLoadString(state.value));
		} else {
			CreateSortKeyHelpers::DecodeSortKey(ByLoadString(state.value), result, finalize_data.result_idx,
			                                    OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_LAST));
		}
	}

	//! AggregateExecutor::VoidFinalize, with the value width read once
	static void Finalize(Vector &states, AggregateFinalizeInputData &finalize_input, Vector &result, idx_t count,
	                     idx_t offset) {
		const idx_t width = VALUE == ByValueKind::FIXED ? GetTypeIdSize(result.GetType().InternalType()) : 0;
		if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
			result.SetVectorType(VectorType::CONSTANT_VECTOR);
			FlatVector::SetSize(result, count);
			AggregateFinalizeData finalize_data(result, finalize_input, count);
			FinalizeState(**ConstantVector::GetData<STATE *>(states), finalize_data,
			              VALUE == ByValueKind::FIXED ? FlatVector::GetDataMutable(result) : nullptr, width);
			return;
		}
		D_ASSERT(states.GetVectorType() == VectorType::FLAT_VECTOR);
		result.SetVectorType(VectorType::FLAT_VECTOR);
		auto sdata = FlatVector::GetData<STATE *>(states);
		auto fixed_data = VALUE == ByValueKind::FIXED ? FlatVector::GetDataMutable(result) : nullptr;
		AggregateFinalizeData finalize_data(result, finalize_input);
		for (idx_t i = 0; i < count; i++) {
			finalize_data.result_idx = i + offset;
			FinalizeState(*sdata[i], finalize_data, fixed_data, width);
		}
	}

	static bool IgnoreNull() {
		return false;
	}
};

//! No state export (get_state_type), like the dialect's other aggregates: a GROUP BY with max_by / min_by does not
//! spill its arena states (AggregateStateSpilling needs every aggregate to export). With export, the radix finalize
//! would combine spilled states after the in-memory ones, so a tie could go to an earlier row even single-threaded;
//! Spark's partition merge decides ties by partition order the same way.
template <bool MAX, class KEY, ByValueKind VALUE>
AggregateFunction SparkMaxMinByFunction(const LogicalType &value_type, const LogicalType &key_type) {
	using OP = SparkByOperation<MAX, KEY, VALUE>;
	using STATE = typename OP::STATE;
	AggregateFunction function(Identifier(MAX ? "max_by" : "min_by"), {value_type, key_type}, value_type,
	                           AggregateFunction::StateSize<STATE>, AggregateFunction::StateInitialize<STATE, OP>,
	                           OP::Update, AggregateFunction::StateCombine<STATE, OP>,
	                           OP::Finalize, nullptr, nullptr);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	// (order dependent, DuckDB's default and arg_max_null's: the window segment tree then combines a frame's states
	// left to right, so the later of tied rows wins there too)
	function.SetStatisticsCallback(AggregateFunction::PropagateInputValueStats);
	return function;
}

template <bool MAX, class KEY>
AggregateFunction SparkMaxMinByValue(const LogicalType &value_type, const LogicalType &key_type) {
	auto physical = value_type.InternalType();
	if (physical == PhysicalType::VARCHAR) {
		return SparkMaxMinByFunction<MAX, KEY, ByValueKind::STRING>(value_type, key_type);
	}
	if (!value_type.IsNested() && TypeIsConstantSize(physical) && GetTypeIdSize(physical) <= sizeof(string_t)) {
		return SparkMaxMinByFunction<MAX, KEY, ByValueKind::FIXED>(value_type, key_type);
	}
	return SparkMaxMinByFunction<MAX, KEY, ByValueKind::SORT_KEY>(value_type, key_type);
}

template <bool MAX>
AggregateFunction SparkMaxMinByKey(const LogicalType &value_type, const LogicalType &key_type) {
	// typed comparison where DuckDB's operators order like the sort key arg_max_null used (and like Spark)
	switch (key_type.id()) {
	case LogicalTypeId::BOOLEAN:
		return SparkMaxMinByValue<MAX, ByTypedKey<bool>>(value_type, key_type);
	case LogicalTypeId::TINYINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<int8_t>>(value_type, key_type);
	case LogicalTypeId::SMALLINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<int16_t>>(value_type, key_type);
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::DATE:
		return SparkMaxMinByValue<MAX, ByTypedKey<int32_t>>(value_type, key_type);
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
		return SparkMaxMinByValue<MAX, ByTypedKey<int64_t>>(value_type, key_type);
	case LogicalTypeId::HUGEINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<hugeint_t>>(value_type, key_type);
	case LogicalTypeId::UTINYINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<uint8_t>>(value_type, key_type);
	case LogicalTypeId::USMALLINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<uint16_t>>(value_type, key_type);
	case LogicalTypeId::UINTEGER:
		return SparkMaxMinByValue<MAX, ByTypedKey<uint32_t>>(value_type, key_type);
	case LogicalTypeId::UBIGINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<uint64_t>>(value_type, key_type);
	case LogicalTypeId::UHUGEINT:
		return SparkMaxMinByValue<MAX, ByTypedKey<uhugeint_t>>(value_type, key_type);
	case LogicalTypeId::FLOAT:
		return SparkMaxMinByValue<MAX, ByTypedKey<float>>(value_type, key_type);
	case LogicalTypeId::DOUBLE:
		return SparkMaxMinByValue<MAX, ByTypedKey<double>>(value_type, key_type);
	case LogicalTypeId::DECIMAL:
		switch (key_type.InternalType()) {
		case PhysicalType::INT16:
			return SparkMaxMinByValue<MAX, ByTypedKey<int16_t>>(value_type, key_type);
		case PhysicalType::INT32:
			return SparkMaxMinByValue<MAX, ByTypedKey<int32_t>>(value_type, key_type);
		case PhysicalType::INT64:
			return SparkMaxMinByValue<MAX, ByTypedKey<int64_t>>(value_type, key_type);
		default:
			return SparkMaxMinByValue<MAX, ByTypedKey<hugeint_t>>(value_type, key_type);
		}
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		return SparkMaxMinByValue<MAX, ByStringKey>(value_type, key_type);
	default:
		return SparkMaxMinByValue<MAX, BySortKey>(value_type, key_type);
	}
}

} // namespace

//! The dialect's max_by / min_by (spark_functions.cpp, BindByAggregate / NestedArgMaxMin)
AggregateFunction SparkMaxMinBy(bool max, const LogicalType &value_type, const LogicalType &key_type) {
	return max ? SparkMaxMinByKey<true>(value_type, key_type) : SparkMaxMinByKey<false>(value_type, key_type);
}

namespace {

// Spark's CentralMomentAgg, Covariance and PearsonCorrelation as aggregates of the dialect (OVER, DISTINCT and FILTER
// work). The states and the update, merge and evaluate formulas are Spark's (doubles throughout), so the results match
// Spark's rounding. A result Spark divides by zero for (one row for the sample statistics, a zero second moment for
// skewness / kurtosis) is NULL, or NaN under spark.sql.legacy.statisticalAggregate=true (read when the call is bound).

[[noreturn]] void ThrowStatDivideByZero() {
	throw InvalidInputException("[DIVIDE_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor being 0 and "
	                            "return NULL instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass "
	                            "this error.");
}

struct StatAggregateBindData : public FunctionData {
	StatAggregateBindData(bool legacy_p, bool ansi_p) : legacy(legacy_p), ansi(ansi_p) {
	}
	bool legacy;
	bool ansi;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<StatAggregateBindData>(legacy, ansi);
	}
	bool Equals(const FunctionData &other) const override {
		auto &o = other.Cast<StatAggregateBindData>();
		return legacy == o.legacy && ansi == o.ansi;
	}
};

//! Spark's divideByZeroEvalResult
template <class T>
inline void DivideByZeroResult(T &target, AggregateFinalizeData &finalize_data) {
	auto &bind = finalize_data.input.bind_data->Cast<StatAggregateBindData>();
	if (bind.legacy) {
		target = std::numeric_limits<double>::quiet_NaN();
	} else {
		finalize_data.ReturnNull();
	}
}

struct MomentState {
	double n;
	double avg;
	double m2;
	double m3;
	double m4;
};

enum class MomentKind : uint8_t { VAR_SAMP, STDDEV_SAMP, VAR_POP, STDDEV_POP, SKEWNESS, KURTOSIS };

template <MomentKind KIND>
struct MomentOperation {
	static constexpr int ORDER = KIND == MomentKind::KURTOSIS ? 4 : KIND == MomentKind::SKEWNESS ? 3 : 2;

	template <class STATE>
	static void Initialize(STATE &state) {
		state.n = state.avg = state.m2 = state.m3 = state.m4 = 0.0;
	}

	// A row is merged into the state as a one-row state (Spark's mergeExpressions): Spark's tests run with several
	// partitions, which merge one-row states for small inputs, and the merge rounds differently from the update.
	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input) {
		STATE row;
		row.n = 1.0;
		row.avg = input;
		row.m2 = row.m3 = row.m4 = 0.0;
		Combine<STATE, OP>(row, state, unary_input.input);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &unary_input,
	                              idx_t count) {
		for (idx_t i = 0; i < count; i++) {
			Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
		}
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		// Spark's mergeExpressions with left = target, right = source
		if (source.n == 0.0) {
			return;
		}
		double n1 = target.n;
		double n2 = source.n;
		double new_n = n1 + n2;
		double delta = source.avg - target.avg;
		double delta_n = new_n == 0.0 ? 0.0 : delta / new_n;
		double new_avg = target.avg + delta_n * n2;
		double new_m2 = target.m2 + source.m2 + delta * delta_n * n1 * n2;
		double new_m3 = 0.0;
		double new_m4 = 0.0;
		if (ORDER >= 3) {
			new_m3 = target.m3 + source.m3 + delta_n * delta_n * delta * n1 * n2 * (n1 - n2) +
			         3.0 * delta_n * (n1 * source.m2 - n2 * target.m2);
		}
		if (ORDER >= 4) {
			new_m4 = target.m4 + source.m4 +
			         delta_n * delta_n * delta_n * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2) +
			         6.0 * delta_n * delta_n * (n1 * n1 * source.m2 + n2 * n2 * target.m2) +
			         4.0 * delta_n * (n1 * source.m3 - n2 * target.m3);
		}
		target.n = new_n;
		target.avg = new_avg;
		target.m2 = new_m2;
		target.m3 = new_m3;
		target.m4 = new_m4;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		const double n = state.n;
		if (n == 0.0) {
			finalize_data.ReturnNull();
			return;
		}
		double divisor;
		double dividend;
		switch (KIND) {
		case MomentKind::VAR_SAMP:
		case MomentKind::STDDEV_SAMP:
			if (n == 1.0) {
				DivideByZeroResult(target, finalize_data);
				return;
			}
			target = state.m2 / (n - 1.0);
			if (KIND == MomentKind::STDDEV_SAMP) {
				target = std::sqrt(target);
			}
			return;
		case MomentKind::VAR_POP:
		case MomentKind::STDDEV_POP:
			// Spark's VariancePop / StddevPop: m2 / n
			target = state.m2 / n;
			if (KIND == MomentKind::STDDEV_POP) {
				target = std::sqrt(target);
			}
			return;
		case MomentKind::SKEWNESS:
			if (state.m2 == 0.0) {
				DivideByZeroResult(target, finalize_data);
				return;
			}
			dividend = std::sqrt(n) * state.m3;
			divisor = std::sqrt(state.m2 * state.m2 * state.m2);
			break;
		default:
			if (state.m2 == 0.0) {
				DivideByZeroResult(target, finalize_data);
				return;
			}
			dividend = n * state.m4;
			divisor = state.m2 * state.m2;
			break;
		}
		// Spark's Divide: NULL for a zero divisor
		if (divisor == 0.0) {
			finalize_data.ReturnNull();
			return;
		}
		target = dividend / divisor - (KIND == MomentKind::KURTOSIS ? 3.0 : 0.0);
	}

	static bool IgnoreNull() {
		return true;
	}
};

struct CoMomentState {
	double n;
	double x_avg;
	double y_avg;
	double ck;
	double x_mk;
	double y_mk;
};

template <bool CORR>
struct CoMomentOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.n = state.x_avg = state.y_avg = state.ck = state.x_mk = state.y_mk = 0.0;
	}

	// DuckDB's binary aggregates pass (a, b) = (first argument, second argument); a row is merged as a one-row state
	// (see MomentOperation::Operation)
	template <class A_TYPE, class B_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const A_TYPE &x, const B_TYPE &y, AggregateBinaryInput &binary_input) {
		STATE row;
		row.n = 1.0;
		row.x_avg = x;
		row.y_avg = y;
		row.ck = row.x_mk = row.y_mk = 0.0;
		Combine<STATE, OP>(row, state, binary_input.input);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (source.n == 0.0) {
			return;
		}
		double n1 = target.n;
		double n2 = source.n;
		double new_n = n1 + n2;
		double dx = source.x_avg - target.x_avg;
		double dx_n = new_n == 0.0 ? 0.0 : dx / new_n;
		double dy = source.y_avg - target.y_avg;
		double dy_n = new_n == 0.0 ? 0.0 : dy / new_n;
		target.x_avg = target.x_avg + dx_n * n2;
		target.y_avg = target.y_avg + dy_n * n2;
		target.ck = target.ck + source.ck + dx * dy_n * n1 * n2;
		if (CORR) {
			target.x_mk = target.x_mk + source.x_mk + dx * dx_n * n1 * n2;
			target.y_mk = target.y_mk + source.y_mk + dy * dy_n * n1 * n2;
		}
		target.n = new_n;
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (state.n == 0.0) {
			finalize_data.ReturnNull();
		} else if (state.n == 1.0) {
			DivideByZeroResult(target, finalize_data);
		} else if (CORR) {
			double divisor = std::sqrt(state.x_mk * state.y_mk);
			if (divisor == 0.0) {
				// Corr divides with Divide: NULL, or an error under ANSI
				if (finalize_data.input.bind_data->Cast<StatAggregateBindData>().ansi) {
					ThrowStatDivideByZero();
				}
				finalize_data.ReturnNull();
			} else {
				target = state.ck / divisor;
			}
		} else {
			target = state.ck / (state.n - 1.0);
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

//! regr_slope / regr_intercept / regr_r2 / regr_sxx / regr_syy / regr_sxy (y, x) and covar_pop (x, y) on Spark's
//! states (linearRegression.scala): a CoMomentState whose first variable p and second q are the operands in the order
//! Spark's expression takes them, since ck's rounding depends on it. RegrSlope / RegrIntercept are
//! CovPopulation(x, y) with VariancePop(x) over the same rows; merged row by row (as CoMomentOperation), VariancePop's
//! m2 of x is p's x_mk. RegrR2 is PearsonCorrelation(y, x), RegrSXY Covariance(y, x), RegrSXX / RegrSYY the m2 of x / y.
enum class RegrKind : uint8_t { SLOPE, INTERCEPT, R2, SXX, SYY, SXY, COVAR_POP };

template <RegrKind KIND>
struct RegrOperation {
	// p is x for slope / intercept / covar_pop (whose first argument is x), y for the others
	static constexpr bool X_FIRST = KIND == RegrKind::SLOPE || KIND == RegrKind::INTERCEPT;

	template <class STATE>
	static void Initialize(STATE &state) {
		CoMomentOperation<true>::Initialize(state);
	}

	// (a, b): the call's arguments, (y, x) for regr_*, (x, y) for covar_pop
	template <class A_TYPE, class B_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const A_TYPE &a, const B_TYPE &b, AggregateBinaryInput &binary_input) {
		STATE row;
		row.n = 1.0;
		row.x_avg = X_FIRST ? b : a;
		row.y_avg = X_FIRST ? a : b;
		row.ck = row.x_mk = row.y_mk = 0.0;
		CoMomentOperation<true>::Combine<STATE, OP>(row, state, binary_input.input);
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		CoMomentOperation<true>::Combine<STATE, OP>(source, target, input);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		switch (KIND) {
		case RegrKind::SLOPE:
		case RegrKind::INTERCEPT:
			// If(varPop.m2 === 0.0, null, ...)
			if (state.x_mk == 0.0) {
				finalize_data.ReturnNull();
			} else if (KIND == RegrKind::SLOPE) {
				target = state.ck / state.x_mk;
			} else {
				target = state.y_avg - state.ck / state.x_mk * state.x_avg;
			}
			return;
		case RegrKind::R2: {
			// PearsonCorrelation(y, x): its xMk is y's (p), its yMk x's (q)
			if (state.y_mk == 0.0) {
				finalize_data.ReturnNull();
			} else if (state.x_mk == 0.0) {
				target = 1.0;
			} else {
				double corr = state.ck / std::sqrt(state.x_mk * state.y_mk);
				target = corr * corr;
			}
			return;
		}
		default:
			break;
		}
		if (state.n == 0.0) {
			finalize_data.ReturnNull();
			return;
		}
		switch (KIND) {
		case RegrKind::SXX:
			target = state.y_mk; // x is q
			return;
		case RegrKind::SYY:
			target = state.x_mk; // y is p
			return;
		case RegrKind::SXY:
			target = state.ck;
			return;
		default:
			target = state.ck / state.n; // CovPopulation
			return;
		}
	}

	static bool IgnoreNull() {
		return true;
	}
};

template <RegrKind KIND>
AggregateFunction RegrFunction() {
	auto function = AggregateFunction::BinaryAggregate<CoMomentState, double, double, double, RegrOperation<KIND>>(
	    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
	function.GetSignature().GetParameter(0).SetName(KIND == RegrKind::COVAR_POP ? "x" : "y");
	function.GetSignature().GetParameter(1).SetName(KIND == RegrKind::COVAR_POP ? "y" : "x");
	return function;
}

template <MomentKind KIND>
AggregateFunction MomentFunction() {
	auto function = AggregateFunction::UnaryAggregate<MomentState, double, double, MomentOperation<KIND>>(
	    LogicalType::DOUBLE, LogicalType::DOUBLE);
	function.GetSignature().GetParameter(0).SetName("x");
	return function;
}

template <bool CORR>
AggregateFunction CoMomentFunction() {
	auto function = AggregateFunction::BinaryAggregate<CoMomentState, double, double, double, CoMomentOperation<CORR>>(
	    LogicalType::DOUBLE, LogicalType::DOUBLE, LogicalType::DOUBLE);
	function.GetSignature().GetParameter(0).SetName("x");
	function.GetSignature().GetParameter(1).SetName("y");
	return function;
}

//! A string argument of a DOUBLE parameter: NULL when it is not a number; under ANSI the dialect's cast (cast_value),
//! which raises Spark's CAST_INVALID_INPUT
unique_ptr<Expression> StringAsDouble(ClientContext &context, unique_ptr<Expression> arg) {
	if (!SparkAnsiEnabled(context)) {
		return BoundCastExpression::AddCastToType(context, std::move(arg), LogicalType::DOUBLE, true);
	}
	vector<unique_ptr<Expression>> args;
	args.push_back(std::move(arg));
	args.push_back(make_uniq<BoundConstantExpression>(Value(LogicalType::DOUBLE)));
	FunctionBinder binder(context);
	auto converted = binder.BindScalarFunction(Identifier(SPARK_SCHEMA), Identifier("cast_value"), std::move(args));
	return BoundCastExpression::AddCastToType(context, std::move(converted), LogicalType::DOUBLE);
}

//! The arguments as Spark's DOUBLE parameters (see BindDoubleParams), the implementation MAKE(), and the setting
template <AggregateFunction (*MAKE)()>
unique_ptr<FunctionData> BindStatAggregate(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &context = input.GetClientContext();
	for (auto &arg : input.GetArguments()) {
		auto type = arg->GetReturnType();
		bool is_string = type.id() == LogicalTypeId::VARCHAR;
		if (!(type.id() == LogicalTypeId::SQLNULL || is_string || type.IsNumeric())) {
			string name = type.id() == LogicalTypeId::BLOB ? "BINARY" : StringUtil::Upper(type.ToString());
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve the function call due to "
			                      "data type mismatch: the parameter requires the \"DOUBLE\" type, however the argument "
			                      "has the type \"%s\".",
			                      name);
		}
	}
	auto name = function.GetName();
	FoldNullOperand(context, name.GetIdentifierName(), input.GetArguments());
	for (auto &arg : input.GetArguments()) {
		bool is_string = arg->GetReturnType().id() == LogicalTypeId::VARCHAR;
		arg = is_string ? StringAsDouble(context, std::move(arg))
		                : BoundCastExpression::AddCastToType(context, std::move(arg), LogicalType::DOUBLE);
	}
	function.ReplaceImplementation(MAKE());
	function.SetName(name);
	for (auto &type : function.GetArguments()) {
		type = LogicalType::DOUBLE;
	}
	function.SetReturnType(LogicalType::DOUBLE);
	if (name == Identifier("corr") && SparkAnsiEnabled(context)) {
		function.SetFallible();
	}
	return make_uniq<StatAggregateBindData>(SparkConfBool(context, "spark.sql.legacy.statisticalAggregate"),
	                                        SparkAnsiEnabled(context));
}

template <AggregateFunction (*MAKE)()>
AggregateFunctionSet StatAggregate(const char *name, idx_t n) {
	AggregateFunctionSet set {Identifier(name)};
	AggregateFunction function(vector<LogicalType>(n, LogicalType::ANY), LogicalType::DOUBLE, nullptr, nullptr,
	                           nullptr, nullptr, nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
	                           BindStatAggregate<MAKE>);
	set.AddFunction(function);
	return set;
}


// ---- percentile / median ---------------------------------------------------------------------------------------
// Spark's Percentile (exact): the values sorted, position = (n - 1) * p, linear interpolation between the values at
// floor(position) and ceil(position). Numbers (and strings, cast) are DOUBLE, year-month / day-time intervals give an
// interval of the input type; an array of percentages gives an array; the optional frequency counts a value that many
// times (kept as a (value, count) pair, as Spark's counts map: never expanded into rows). A real aggregate (OVER,
// DISTINCT and FILTER work).

struct PercentileBindData : public FunctionData {
	PercentileBindData(vector<double> percentages_p, bool is_array_p, bool interval_p)
	    : percentages(std::move(percentages_p)), is_array(is_array_p), interval(interval_p) {
	}
	vector<double> percentages;
	bool is_array;
	bool interval;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<PercentileBindData>(percentages, is_array, interval);
	}
	bool Equals(const FunctionData &other) const override {
		auto &o = other.Cast<PercentileBindData>();
		return percentages == o.percentages && is_array == o.is_array && interval == o.interval;
	}
};

struct PercentileState {
	vector<double> *values;                  //! values counted once
	vector<pair<double, int64_t>> *weighted; //! values with a frequency other than 1
	bool day_time;
};

inline bool IntervalIsYearMonth(const interval_t &i) {
	return i.days == 0 && i.micros == 0;
}

//! months for a year-month interval, microseconds for a day-time interval (as the dialect's other interval statistics)
inline double IntervalAsNumber(const interval_t &i) {
	if (IntervalIsYearMonth(i)) {
		return double(i.months);
	}
	return double(i.days) * 86400e6 + double(i.micros) + double(i.months) * 30 * 86400e6;
}

struct PercentileOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.values = nullptr;
		state.weighted = nullptr;
		state.day_time = false;
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (source.values && !source.values->empty()) {
			if (!target.values) {
				target.values = new vector<double>();
			}
			target.values->insert(target.values->end(), source.values->begin(), source.values->end());
		}
		if (source.weighted && !source.weighted->empty()) {
			if (!target.weighted) {
				target.weighted = new vector<pair<double, int64_t>>();
			}
			target.weighted->insert(target.weighted->end(), source.weighted->begin(), source.weighted->end());
		}
		target.day_time = target.day_time || source.day_time;
	}

	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.values;
		state.values = nullptr;
		delete state.weighted;
		state.weighted = nullptr;
	}

	static bool IgnoreNull() {
		return true;
	}
};

//! Spark's double ordering: NaN after every other value
inline bool SparkDoubleLess(double a, double b) {
	if (std::isnan(a)) {
		return false;
	}
	if (std::isnan(b)) {
		return true;
	}
	return a < b;
}

template <class T>
void PercentileUpdate(Vector inputs[], AggregateInputData &, idx_t input_count, Vector &state_vector, idx_t count) {
	UnifiedVectorFormat value_data;
	inputs[0].ToUnifiedFormat(value_data);
	auto values = UnifiedVectorFormat::GetData<T>(value_data);
	UnifiedVectorFormat frequency_data;
	const int64_t *frequencies = nullptr;
	if (input_count > 1) {
		inputs[1].ToUnifiedFormat(frequency_data);
		frequencies = UnifiedVectorFormat::GetData<int64_t>(frequency_data);
	}
	auto states = state_vector.Values<PercentileState *>();
	for (idx_t i = 0; i < count; i++) {
		auto idx = value_data.sel->get_index(i);
		if (!value_data.validity.RowIsValid(idx)) {
			continue;
		}
		int64_t frequency = 1;
		if (frequencies) {
			auto fidx = frequency_data.sel->get_index(i);
			if (!frequency_data.validity.RowIsValid(fidx)) {
				continue;
			}
			frequency = frequencies[fidx];
			if (frequency < 0) {
				throw InvalidInputException("Negative values found in %lld", (long long)frequency);
			}
			if (frequency == 0) {
				continue;
			}
		}
		auto &state = *states[i].GetValue();
		double number;
		if constexpr (std::is_same<T, interval_t>::value) {
			number = IntervalAsNumber(values[idx]);
			state.day_time = state.day_time || !IntervalIsYearMonth(values[idx]);
		} else {
			number = values[idx];
		}
		if (frequency == 1) {
			if (!state.values) {
				state.values = new vector<double>();
			}
			state.values->push_back(number);
		} else {
			if (!state.weighted) {
				state.weighted = new vector<pair<double, int64_t>>();
			}
			state.weighted->emplace_back(number, frequency);
		}
	}
}

//! Spark's Percentile.getPercentile over the sorted values
inline double PercentileAt(const vector<double> &sorted, double percentage) {
	double position = double(sorted.size() - 1) * percentage;
	if (std::isnan(position)) {
		position = 0; // a NaN percentage: Scala's NaN.floor.toLong is 0, the smallest value
	}
	auto lower = int64_t(std::floor(position));
	auto higher = int64_t(std::ceil(position));
	double lower_key = sorted[idx_t(lower)];
	if (higher == lower) {
		return lower_key;
	}
	double higher_key = sorted[idx_t(higher)];
	if (higher_key == lower_key) {
		return lower_key;
	}
	return (double(higher) - position) * lower_key + (position - double(lower)) * higher_key;
}

//! Spark's Percentile.getPercentile over sorted keys and their accumulated counts: position = (total - 1) *
//! percentage, the keys at the first accumulated count > floor(position) and > ceil(position) (binarySearchCount)
inline double WeightedPercentileAt(const vector<double> &keys, const vector<int64_t> &accumulated, double percentage) {
	// Long arithmetic wraps in Spark (a total past Long.MaxValue)
	auto total_minus_one = int64_t(uint64_t(accumulated.back()) - 1);
	double position = double(total_minus_one) * percentage;
	// Scala's Double.toLong: NaN is 0, out of range saturates
	auto to_long = [](double d) -> int64_t {
		if (std::isnan(d)) {
			return 0;
		}
		if (d >= 9223372036854775807.0) {
			return NumericLimits<int64_t>::Maximum();
		}
		if (d <= -9223372036854775808.0) {
			return NumericLimits<int64_t>::Minimum();
		}
		return int64_t(d);
	};
	if (std::isnan(position)) {
		position = 0; // a NaN percentage: the smallest value
	}
	auto lower = to_long(std::floor(position));
	auto higher = to_long(std::ceil(position));
	// binarySearchCount: java.util.Arrays.binarySearch (the counts are sorted unless the total wrapped)
	auto key_at = [&](int64_t index) {
		auto value = int64_t(uint64_t(index) + 1);
		int64_t low = 0, high = int64_t(accumulated.size()) - 1, found = -1;
		while (low <= high) {
			auto mid = int64_t(uint64_t(low + high) >> 1);
			if (accumulated[idx_t(mid)] < value) {
				low = mid + 1;
			} else if (accumulated[idx_t(mid)] > value) {
				high = mid - 1;
			} else {
				found = mid;
				break;
			}
		}
		auto ix = found >= 0 ? found : low;
		return keys[MinValue<idx_t>(idx_t(ix), keys.size() - 1)];
	};
	double lower_key = key_at(lower);
	if (higher == lower) {
		return lower_key;
	}
	double higher_key = key_at(higher);
	if (higher_key == lower_key) {
		return lower_key;
	}
	return (double(higher) - position) * lower_key + (position - double(lower)) * higher_key;
}

//! Writes the result of one group into row `row` of `result` (a DOUBLE or interval, or a list of them)
void WritePercentile(PercentileState &state, const PercentileBindData &bind, Vector &result, idx_t row) {
	bool has_values = state.values && !state.values->empty();
	bool has_weighted = state.weighted && !state.weighted->empty();
	// no rows, or an empty array of percentages (Percentile.generateOutput): NULL
	if ((!has_values && !has_weighted) || (bind.is_array && bind.percentages.empty())) {
		FlatVector::SetNull(result, row, true);
		return;
	}
	auto write = [&](Vector &target, idx_t index, double number) {
		if (!bind.interval) {
			FlatVector::GetDataMutable<double>(target)[index] = number;
			return;
		}
		// Spark truncates the interpolated value to its INT months / LONG microseconds
		interval_t r;
		r.months = state.day_time ? 0 : int32_t(std::trunc(number));
		r.days = 0;
		r.micros = state.day_time ? int64_t(std::trunc(number)) : 0;
		FlatVector::GetDataMutable<interval_t>(target)[index] = r;
	};
	if (has_weighted) {
		// a frequency: the (value, count) pairs sorted, the counts accumulated; a value is never repeated
		vector<pair<double, int64_t>> pairs(*state.weighted);
		if (has_values) {
			for (auto v : *state.values) {
				pairs.emplace_back(v, 1);
			}
		}
		std::sort(pairs.begin(), pairs.end(), [](const pair<double, int64_t> &a, const pair<double, int64_t> &b) {
			return SparkDoubleLess(a.first, b.first);
		});
		vector<double> keys;
		vector<int64_t> accumulated;
		keys.reserve(pairs.size());
		accumulated.reserve(pairs.size());
		uint64_t total = 0;
		for (auto &entry : pairs) {
			total += uint64_t(entry.second); // a Long sum in Spark
			keys.push_back(entry.first);
			accumulated.push_back(int64_t(total));
		}
		if (!bind.is_array) {
			write(result, row, WeightedPercentileAt(keys, accumulated, bind.percentages[0]));
			return;
		}
		auto offset = ListVector::GetListSize(result);
		auto n = bind.percentages.size();
		ListVector::Reserve(result, offset + n);
		auto &child = ListVector::GetChildMutable(result);
		for (idx_t i = 0; i < n; i++) {
			write(child, offset + i, WeightedPercentileAt(keys, accumulated, bind.percentages[i]));
		}
		auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
		entry.offset = offset;
		entry.length = n;
		ListVector::SetListSize(result, offset + n);
		return;
	}
	auto &sorted = *state.values;
	if (bind.is_array) {
		std::sort(sorted.begin(), sorted.end(), SparkDoubleLess);
	}
	if (!bind.is_array) {
		// one percentage: only the values at floor / ceil of the position are needed (O(n), not a sort)
		double position = double(sorted.size() - 1) * bind.percentages[0];
		if (std::isnan(position)) {
			position = 0; // a NaN percentage: Scala's NaN.floor.toLong is 0, the smallest value
		}
		auto lower = idx_t(std::floor(position));
		auto higher = idx_t(std::ceil(position));
		std::nth_element(sorted.begin(), sorted.begin() + int64_t(lower), sorted.end(), SparkDoubleLess);
		double lower_key = sorted[lower];
		double value = lower_key;
		if (higher != lower) {
			double higher_key = *std::min_element(sorted.begin() + int64_t(lower) + 1, sorted.end(), SparkDoubleLess);
			if (higher_key != lower_key) {
				value = (double(higher) - position) * lower_key + (position - double(lower)) * higher_key;
			}
		}
		write(result, row, value);
		return;
	}
	auto offset = ListVector::GetListSize(result);
	auto n = bind.percentages.size();
	ListVector::Reserve(result, offset + n);
	auto &child = ListVector::GetChildMutable(result);
	for (idx_t i = 0; i < n; i++) {
		write(child, offset + i, PercentileAt(sorted, bind.percentages[i]));
	}
	auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
	entry.offset = offset;
	entry.length = n;
	ListVector::SetListSize(result, offset + n);
}

void PercentileFinalize(Vector &states, AggregateFinalizeInputData &finalize_input_data, Vector &result, idx_t count,
                        idx_t offset) {
	auto &bind = finalize_input_data.bind_data->Cast<PercentileBindData>();
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		auto state = ConstantVector::GetData<PercentileState *>(states)[0];
		result.SetVectorType(VectorType::FLAT_VECTOR);
		WritePercentile(*state, bind, result, 0);
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto sdata = FlatVector::GetData<PercentileState *>(states);
	for (idx_t i = 0; i < count; i++) {
		WritePercentile(*sdata[i], bind, result, i + offset);
	}
}

template <class T>
AggregateFunction PercentileFunction(const LogicalType &value_type, bool frequency, const LogicalType &result_type) {
	vector<LogicalType> arguments {value_type};
	if (frequency) {
		arguments.push_back(LogicalType::BIGINT);
	}
	AggregateFunction function(arguments, result_type, AggregateFunction::StateSize<PercentileState>,
	                           AggregateFunction::StateInitialize<PercentileState, PercentileOperation>,
	                           PercentileUpdate<T>, AggregateFunction::StateCombine<PercentileState, PercentileOperation>,
	                           PercentileFinalize, nullptr, nullptr,
	                           AggregateFunction::StateDestroy<PercentileState, PercentileOperation>);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	if (frequency) {
		function.SetFallible(); // a negative frequency is an error
	}
	return function;
}

template <bool MEDIAN>
unique_ptr<FunctionData> BindPercentile(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &context = input.GetClientContext();
	auto &args = input.GetArguments();
	const char *name = MEDIAN ? "median" : "percentile";
	auto type = args[0]->GetReturnType();
	bool interval = type.id() == LogicalTypeId::INTERVAL;
	if (!interval) {
		bool is_string = type.id() == LogicalTypeId::VARCHAR;
		if (!(type.id() == LogicalTypeId::SQLNULL || is_string || type.IsNumeric())) {
			string type_name = type.id() == LogicalTypeId::BLOB ? "BINARY" : StringUtil::Upper(type.ToString());
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
			                      "mismatch: the first parameter requires the (\"NUMERIC\" or \"ANSI INTERVAL\") type, "
			                      "however the argument has the type \"%s\".",
			                      name, type_name);
		}
		// (Percentile reads the value as a double at run time: no Cast in Spark's plan)
		args[0] = is_string ? StringAsDouble(context, std::move(args[0]))
		                    : InternalDoubleCast(context, std::move(args[0]), false);
		type = LogicalType::DOUBLE;
	}
	vector<double> percentages;
	bool is_array = false;
	if (MEDIAN) {
		percentages.push_back(0.5);
	} else {
		auto &percentage = args[1];
		auto percentage_type = percentage->GetReturnType();
		auto element = percentage_type.id() == LogicalTypeId::LIST ? ListType::GetChildType(percentage_type)
		                                                          : percentage_type;
		// a string percentage casts to DOUBLE; an array of strings does not (ImplicitTypeCasts to ARRAY<DOUBLE>)
		bool string_array = percentage_type.id() == LogicalTypeId::LIST && element.id() == LogicalTypeId::VARCHAR;
		if (string_array || !(element.IsNumeric() || element.id() == LogicalTypeId::VARCHAR ||
		                      element.id() == LogicalTypeId::SQLNULL)) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"percentile\" due to data "
			                      "type mismatch: Parameter 2 requires the (\"DOUBLE\" or \"ARRAY<DOUBLE>\") type, "
			                      "however the argument has the type \"%s\".",
			                      StringUtil::Upper(percentage_type.ToString()));
		}
		if (!percentage->IsFoldable()) {
			throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"percentile\" due to data "
			                      "type mismatch: the input `percentage` should be a foldable \"DOUBLE\" expression.");
		}
		auto value = ExpressionExecutor::EvaluateScalar(context, *percentage);
		if (value.IsNull() && percentage_type.id() == LogicalTypeId::LIST && element.id() != LogicalTypeId::DOUBLE) {
			// a NULL array of another element type: its ARRAY<T> (containsNull) does not cast to the ARRAY<DOUBLE>
			// without NULLs Spark wants (a NULL ARRAY<DOUBLE> is UNEXPECTED_NULL below)
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"percentile\" due to data "
			                      "type mismatch: Parameter 2 requires the \"ARRAY<DOUBLE>\" type, however \"NULL\" has "
			                      "the type \"%s\".",
			                      StringUtil::Upper(SparkTypeNameOf(percentage_type)));
		}
		vector<Value> items;
		if (value.IsNull()) {
			items.push_back(value);
		} else if (value.type().id() == LogicalTypeId::LIST) {
			is_array = true;
			items = ListValue::GetChildren(value);
		} else if (value.type().id() == LogicalTypeId::ARRAY) {
			is_array = true;
			items = ArrayValue::GetChildren(value);
		} else {
			items.push_back(value);
		}
		for (auto &item : items) {
			if (!item.IsNull() && item.type().id() == LogicalTypeId::VARCHAR) {
				// Spark's implicit cast of the string: NULL when it is not a number, CAST_INVALID_INPUT under ANSI
				auto number = item.DefaultTryCastAs(LogicalType::DOUBLE, nullptr, true);
				if (!number || number->IsNull()) {
					if (SparkAnsiEnabled(context)) {
						throw InvalidInputException(
						    "[CAST_INVALID_INPUT] The value '%s' of the type \"STRING\" cannot be "
						    "cast to \"DOUBLE\" because it is malformed.",
						    item.ToString());
					}
					item = Value(LogicalType::DOUBLE);
				} else {
					item = *number;
				}
			}
			if (item.IsNull()) {
				throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"percentile\" due to data "
				                      "type mismatch: the percentage must not be null.");
			}
			auto p = item.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>();
			if (p < 0.0 || p > 1.0) { // (NaN passes, as in Spark)
				throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"percentile\" due to data "
				                      "type mismatch: the percentage(s) must be between [0.0, 1.0], but got %s.",
				                      item.ToString());
			}
			percentages.push_back(p);
		}
		args.erase(args.begin() + 1);
	}
	bool frequency = args.size() > 1;
	if (frequency && !args[1]->GetReturnType().IsIntegral() && args[1]->GetReturnType().id() != LogicalTypeId::SQLNULL) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"percentile\" due to data type "
		                      "mismatch: Parameter 3 requires the \"INTEGRAL\" type, however the argument has the type "
		                      "\"%s\".",
		                      StringUtil::Upper(args[1]->GetReturnType().ToString()));
	}
	if (frequency) {
		args[1] = BoundCastExpression::AddCastToType(context, std::move(args[1]), LogicalType::BIGINT);
	}
	auto element_type = interval ? type : LogicalType::DOUBLE;
	int range_start, range_end;
	if (interval && SparkIntervalRange(type, range_start, range_end)) {
		// Spark's result is the full range of the family: INTERVAL YEAR TO MONTH or INTERVAL DAY TO SECOND
		element_type = range_start <= 1 ? SparkIntervalType(0, 1) : SparkIntervalType(2, 5);
	}
	auto result_type = is_array ? LogicalType::LIST(element_type) : element_type;
	auto fn_name = function.GetName();
	function.ReplaceImplementation(interval ? PercentileFunction<interval_t>(type, frequency, result_type)
	                                        : PercentileFunction<double>(type, frequency, result_type));
	function.SetName(fn_name);
	function.GetArguments().clear();
	function.GetArguments().push_back(type);
	if (frequency) {
		function.GetArguments().push_back(LogicalType::BIGINT);
	}
	function.SetReturnType(result_type);
	return make_uniq<PercentileBindData>(std::move(percentages), is_array, interval);
}

AggregateFunctionSet PercentileAggregate(bool median) {
	AggregateFunctionSet set {Identifier(median ? "median" : "percentile")};
	for (idx_t n = median ? 1 : 2; n <= (median ? 1 : 3); n++) {
		AggregateFunction function(vector<LogicalType>(n, LogicalType::ANY), LogicalType::DOUBLE, nullptr, nullptr,
		                           nullptr, nullptr, nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
		                           median ? BindPercentile<true> : BindPercentile<false>);
		set.AddFunction(function);
	}
	return set;
}

// ---- sum / avg of intervals ----------------------------------------------------------------------
// Spark's year-month intervals are INT months and its day-time intervals BIGINT microseconds; both sums raise
// INTERVAL_ARITHMETIC_OVERFLOW (also without ANSI), try_sum / try_avg give NULL. avg divides HALF_UP.

struct IntervalSumState {
	static constexpr const char *STATE_NAMES[] = {"months", "micros", "count", "overflow"};
	using STATE_TYPE = StructStateType<int64_t, int64_t, int64_t, bool>;

	int64_t months;
	int64_t micros;
	int64_t count;
	bool overflow;
};

template <bool TRY>
inline void IntervalOverflow(IntervalSumState &state, bool is_long) {
	if (TRY) {
		state.overflow = true;
		return;
	}
	throw InvalidInputException("[INTERVAL_ARITHMETIC_OVERFLOW] %s overflow. Use 'try_add' to tolerate overflow and "
	                            "return NULL instead.",
	                            is_long ? "long" : "integer");
}

template <bool TRY>
inline void AddIntervalParts(IntervalSumState &state, int64_t months, int64_t micros) {
	int64_t sum_months = state.months + months; // both within INT: no 64-bit overflow
	if (sum_months > NumericLimits<int32_t>::Maximum() || sum_months < NumericLimits<int32_t>::Minimum()) {
		IntervalOverflow<TRY>(state, false);
	} else {
		state.months = sum_months;
	}
	int64_t sum_micros;
	if (!TryAddOperator::Operation<int64_t, int64_t, int64_t>(state.micros, micros, sum_micros)) {
		IntervalOverflow<TRY>(state, true);
	} else {
		state.micros = sum_micros;
	}
}

template <bool TRY>
inline void AddInterval(IntervalSumState &state, const interval_t &value) {
	int64_t micros;
	int64_t day_micros;
	if (!TryMultiplyOperator::Operation<int64_t, int64_t, int64_t>(int64_t(value.days), Interval::MICROS_PER_DAY,
	                                                                day_micros) ||
	    !TryAddOperator::Operation<int64_t, int64_t, int64_t>(day_micros, value.micros, micros)) {
		IntervalOverflow<TRY>(state, true);
		micros = 0;
	}
	AddIntervalParts<TRY>(state, value.months, micros);
	state.count++;
}

inline int64_t DivideHalfUp(int64_t value, int64_t count) {
	int64_t quotient = value / count, remainder = value % count;
	if ((remainder < 0 ? -remainder : remainder) * 2 >= count) {
		quotient += value < 0 ? -1 : 1;
	}
	return quotient;
}

template <bool AVG, bool TRY>
struct IntervalSumOperation : public ClusteredCopy {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &) {
		if (source.count == 0) {
			return;
		}
		AddIntervalParts<TRY>(target, source.months, source.micros);
		target.count += source.count;
		target.overflow = target.overflow || source.overflow;
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void Operation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &) {
		AddInterval<TRY>(state, input);
	}

	template <class INPUT_TYPE, class STATE, class OP>
	static void ConstantOperation(STATE &state, const INPUT_TYPE &input, AggregateUnaryInput &, idx_t count) {
		for (idx_t i = 0; i < count; i++) {
			AddInterval<TRY>(state, input);
		}
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &finalize_data) {
		if (state.count == 0 || state.overflow) {
			finalize_data.ReturnNull();
			return;
		}
		int64_t months = state.months, micros = state.micros;
		if (AVG) {
			months = DivideHalfUp(months, state.count);
			micros = DivideHalfUp(micros, state.count);
		}
		target = interval_t();
		target.months = int32_t(months);
		target.days = int32_t(micros / Interval::MICROS_PER_DAY);
		target.micros = micros % Interval::MICROS_PER_DAY;
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input) {
		AddInterval<TRY>(local, input);
	}

	template <class INPUT_TYPE, class STATE>
	static void UpdateClusteredLocal(STATE &local, const INPUT_TYPE &input, idx_t count) {
		for (idx_t i = 0; i < count; i++) {
			AddInterval<TRY>(local, input);
		}
	}

	template <class STATE>
	static void FlushClusteredLocal(STATE &state, STATE &local, bool) {
		state = local;
	}

	static bool IgnoreNull() {
		return true;
	}
};

//! The Spark interval type of the result: sum keeps the argument's range, avg is INTERVAL YEAR TO MONTH / INTERVAL DAY
//! TO SECOND (Spark's Average result type); CalendarInterval is not an ANSI interval
template <bool AVG>
unique_ptr<FunctionData> BindIntervalSum(BindAggregateFunctionInput &input) {
	int start, end;
	if (SparkIntervalRange(input.GetArguments()[0]->GetReturnType(), start, end)) {
		if (AVG) {
			end = start < 2 ? 1 : 5;
			start = start < 2 ? 0 : 2;
		}
		input.GetBoundFunction().SetReturnType(SparkIntervalType(start, end));
	} else if (IsCalendarInterval(input.GetArguments()[0]->GetReturnType())) {
		auto &dialect = ClientConfig::GetConfig(input.GetClientContext()).current_dialect;
		if (dialect.has_value() && (*dialect == "spark" || *dialect == "spark_strict")) {
			throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter 1 requires the "
			                      "\"NUMERIC\" or \"ANSI INTERVAL\" type, however the argument has the type \"INTERVAL\".");
		}
	}
	return nullptr;
}

template <bool AVG, bool TRY>
AggregateFunction IntervalSum() {
	auto function = AggregateFunction::UnaryAggregate<IntervalSumState, interval_t, interval_t,
	                                                  IntervalSumOperation<AVG, TRY>>(LogicalType::INTERVAL,
	                                                                                   LogicalType::INTERVAL);
	function.GetSignature().GetParameter(0).SetName("arg");
	function.SetBindCallback(BindIntervalSum<AVG>);
	if (!TRY) {
		function.SetFallible();
	}
	return function;
}

//===--------------------------------------------------------------------===//
// collect_set
//===--------------------------------------------------------------------===//
//! Spark's CollectSet as an aggregate, so DISTINCT (EliminateDistinct: no effect), FILTER and OVER work. The state is
//! the set of DuckDB sort keys of the non-NULL values: two values are one element when their keys are equal, which
//! compares a CalendarInterval by its months, days and microseconds like Spark (DuckDB's own DISTINCT and = equate
//! one month and thirty days), also inside arrays and structs. The elements are written in sort key order (Spark's
//! order is its hash set's, which depends on the partitioning).
//! State of collect_set, over sort keys (string_t) or over the values themselves. A key or string that is not inlined lives
//! in the aggregate's arena (AggregateInputData::allocator), as in DuckDB's list / histogram.
template <class T>
struct CollectSetEntries {
	//! Most groups hold few values: these are kept free of duplicates by looking through them, in the arena. A heap buffer
	//! per group would make the threads of a grouped aggregate wait for each other in malloc.
	T *few;
	uint32_t few_count;
	uint32_t few_capacity;
	//! more than FEW_LIMIT values (few_count is 0 then): entries[0, sorted) are sorted and unique, the rest are appended
	//! since the last compaction
	vector<T> *entries;
	idx_t sorted;
};

using CollectSetState = CollectSetEntries<string_t>;

inline bool SortKeyLess(const string_t &a, const string_t &b) {
	// the 4-byte prefix every string_t keeps inline (zero padded), compared as a big-endian number first
	auto prefix_a = BSwapIfLE(Load<uint32_t>(const_data_ptr_cast(a.GetPrefix())));
	auto prefix_b = BSwapIfLE(Load<uint32_t>(const_data_ptr_cast(b.GetPrefix())));
	if (prefix_a != prefix_b) {
		return prefix_a < prefix_b;
	}
	auto common = MinValue(a.GetSize(), b.GetSize());
	auto cmp = memcmp(a.GetData(), b.GetData(), common);
	return cmp != 0 ? cmp < 0 : a.GetSize() < b.GetSize();
}

//! Sorts byte strings (unsigned bytes, then length) through their first 8 bytes as a big-endian integer, zero padded:
//! a branchless sort of (prefix, index) pairs, then a full comparison only inside runs of equal prefixes
void SortByteStrings(vector<string_t>::iterator begin, vector<string_t>::iterator end) {
	auto count = idx_t(end - begin);
	if (count < 64) {
		duckdb_pdqsort::pdqsort(begin, end, SortKeyLess);
		return;
	}
	struct PrefixEntry {
		uint64_t prefix;
		string_t value;
	};
	vector<PrefixEntry> entries;
	entries.reserve(count);
	for (auto it = begin; it != end; ++it) {
		uint8_t bytes[sizeof(uint64_t)] = {};
		memcpy(bytes, it->GetData(), MinValue<idx_t>(sizeof(uint64_t), it->GetSize()));
		entries.push_back({BSwapIfLE(Load<uint64_t>(bytes)), *it});
	}
	duckdb_pdqsort::pdqsort_branchless(entries.begin(), entries.end(), [](const PrefixEntry &a, const PrefixEntry &b) {
		return a.prefix < b.prefix;
	});
	for (idx_t i = 0; i < count;) {
		idx_t j = i + 1;
		while (j < count && entries[j].prefix == entries[i].prefix) {
			j++;
		}
		if (j - i > 1) {
			duckdb_pdqsort::pdqsort(entries.begin() + int64_t(i), entries.begin() + int64_t(j),
			                        [](const PrefixEntry &a, const PrefixEntry &b) { return SortKeyLess(a.value, b.value); });
		}
		i = j;
	}
	for (idx_t i = 0; i < count; i++) {
		begin[int64_t(i)] = entries[i].value;
	}
}

inline bool CollectSetLess(const string_t &a, const string_t &b) {
	return SortKeyLess(a, b);
}
template <class T>
inline bool CollectSetLess(const T &a, const T &b) {
	return a < b;
}
// (NaN is the greatest; no NaN equals another, so the set keeps every one, as Spark's mutable.HashSet does; -0.0 is
// 0.0, and the first of the two is kept as it is)
inline bool CollectSetLess(const double &a, const double &b) {
	return std::isnan(b) ? !std::isnan(a) : a < b;
}
inline bool CollectSetLess(const float &a, const float &b) {
	return std::isnan(b) ? !std::isnan(a) : a < b;
}

inline void SortCollectSet(vector<string_t>::iterator begin, vector<string_t>::iterator end) {
	SortByteStrings(begin, end);
}
template <class IT>
inline void SortCollectSet(IT begin, IT end) {
	duckdb_pdqsort::pdqsort(begin, end, [](const typename IT::value_type &a, const typename IT::value_type &b) {
		return CollectSetLess(a, b);
	});
}

//! Sorts the appended entries into the sorted run and drops duplicates
template <class T>
void CompactCollectSet(CollectSetEntries<T> &state) {
	auto &entries = *state.entries;
	if (state.sorted == entries.size()) {
		return;
	}
	auto middle = entries.begin() + int64_t(state.sorted);
	SortCollectSet(middle, entries.end());
	std::inplace_merge(entries.begin(), middle, entries.end(),
	                   [](const T &a, const T &b) { return CollectSetLess(a, b); });
	entries.erase(std::unique(entries.begin(), entries.end(), [](const T &a, const T &b) { return a == b; }),
	              entries.end());
	state.sorted = entries.size();
}

//! The entry as the state keeps it: a string that is not inlined is copied into the arena
inline string_t KeepCollectSetEntry(const string_t &value, AggregateInputData &input) {
	if (value.IsInlined()) {
		return value;
	}
	auto size = UnsafeNumericCast<uint32_t>(value.GetSize());
	auto memory = input.allocator.Allocate(size);
	memcpy(memory, value.GetData(), size);
	return string_t(char_ptr_cast(memory), size);
}
template <class T>
inline T KeepCollectSetEntry(const T &value, AggregateInputData &) {
	return value;
}

constexpr uint32_t COLLECT_SET_FEW_START = 4;
constexpr uint32_t COLLECT_SET_FEW_LIMIT = 16;

//! Moves the few entries to the heap buffer, or makes an empty one
template <class T>
void SpillCollectSet(CollectSetEntries<T> &state) {
	auto entries = make_uniq<vector<T>>();
	entries->reserve(MaxValue<idx_t>(state.few_count, COLLECT_SET_FEW_LIMIT) * 2);
	entries->insert(entries->end(), state.few, state.few + state.few_count);
	state.entries = entries.release();
	state.few_count = 0;
	state.sorted = 0;
}

template <class T>
inline idx_t CollectSetCompactAt(const CollectSetEntries<T> &state) {
	// the sorted run or, for a small one, a minimum (fixed-width values are cheaper to sort than strings to compare)
	return MaxValue<idx_t>(state.sorted, std::is_same<T, string_t>::value ? 1024 : 2048);
}

//! Adds an entry unless the few entries or the sorted run have it; compacts when the appended part outgrows the sorted
//! run, so the state holds at most about twice the distinct entries
template <class T>
inline void AddCollectSetEntry(CollectSetEntries<T> &state, const T &value, AggregateInputData &input) {
	if (!state.entries) {
		for (uint32_t i = 0; i < state.few_count; i++) {
			if (state.few[i] == value) {
				return;
			}
		}
		if (state.few_count < COLLECT_SET_FEW_LIMIT) {
			if (state.few_count == state.few_capacity) {
				auto capacity = state.few_capacity ? COLLECT_SET_FEW_LIMIT : COLLECT_SET_FEW_START;
				auto memory = reinterpret_cast<T *>(input.allocator.AllocateAligned(capacity * sizeof(T)));
				if (state.few_count) {
					memcpy(static_cast<void *>(memory), state.few, state.few_count * sizeof(T));
				}
				state.few = memory;
				state.few_capacity = capacity;
			}
			state.few[state.few_count++] = KeepCollectSetEntry(value, input);
			return;
		}
		SpillCollectSet(state);
	}
	auto &entries = *state.entries;
	if (std::is_same<T, string_t>::value && state.sorted > 0 &&
	    std::binary_search(entries.begin(), entries.begin() + int64_t(state.sorted), value,
	                       [](const T &a, const T &b) { return CollectSetLess(a, b); })) {
		return;
	}
	entries.push_back(KeepCollectSetEntry(value, input));
	if (entries.size() - state.sorted > CollectSetCompactAt(state)) {
		CompactCollectSet(state);
	}
}

//! The entries sorted and unique, when the result is written
template <class T>
std::pair<const T *, idx_t> SortedCollectSet(CollectSetEntries<T> &state) {
	if (state.entries) {
		CompactCollectSet(state);
		return {state.entries->data(), state.entries->size()};
	}
	std::sort(state.few, state.few + state.few_count, [](const T &a, const T &b) { return CollectSetLess(a, b); });
	return {state.few, state.few_count};
}

//! Appends another state's keys (a key that is not inlined is copied into this aggregate's arena: the source's arena
//! may not outlive the combine); duplicates are dropped by the next compaction
inline void AppendStringKeys(const vector<string_t> &source, vector<string_t> &target, AggregateInputData &input) {
	target.reserve(target.size() + source.size());
	for (auto &key : source) {
		if (key.IsInlined()) {
			target.push_back(key);
		} else {
			auto size = UnsafeNumericCast<uint32_t>(key.GetSize());
			auto memory = input.allocator.Allocate(size);
			memcpy(memory, key.GetData(), size);
			target.emplace_back(char_ptr_cast(memory), size);
		}
	}
}

//! DEDUP false: the input is distinct already (DuckDB's DISTINCT ran first), sorted once when finalized
template <bool DEDUP>
struct CollectSetOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.few = nullptr;
		state.few_count = 0;
		state.few_capacity = 0;
		state.entries = nullptr;
		state.sorted = 0;
	}

	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (!source.entries) {
			for (uint32_t i = 0; i < source.few_count; i++) {
				AddCollectSetEntry(target, source.few[i], input);
			}
			return;
		}
		if (!target.entries) {
			SpillCollectSet(target);
		}
		// copied: the source's arena may not outlive the combine; the next compaction drops the duplicates
		auto &entries = *target.entries;
		entries.reserve(entries.size() + source.entries->size());
		for (auto &entry : *source.entries) {
			entries.push_back(KeepCollectSetEntry(entry, input));
		}
		if (DEDUP && entries.size() - target.sorted > CollectSetCompactAt(target)) {
			CompactCollectSet(target);
		}
	}

	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.entries;
		state.entries = nullptr;
	}

	static bool IgnoreNull() {
		return true;
	}
};

static const OrderModifiers COLLECT_SET_ORDER(OrderType::ASCENDING, OrderByNullType::NULLS_LAST);

void CollectSetUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t, Vector &state_vector, idx_t count) {
	auto &input = inputs[0];
	UnifiedVectorFormat input_data;
	input.ToUnifiedFormat(count, input_data);
	Vector keys(LogicalType::BLOB, count);
	CreateSortKeyHelpers::CreateSortKey(input, count, COLLECT_SET_ORDER, keys);
	UnifiedVectorFormat key_data;
	keys.ToUnifiedFormat(count, key_data);
	auto key_values = UnifiedVectorFormat::GetData<string_t>(key_data);
	auto states = state_vector.Values<CollectSetState *>();
	for (idx_t i = 0; i < count; i++) {
		if (!input_data.validity.RowIsValid(input_data.sel->get_index(i))) {
			continue;
		}
		AddCollectSetEntry(*states[i].GetValue(), key_values[key_data.sel->get_index(i)], aggr_input);
	}
}

void WriteCollectSet(CollectSetState &state, Vector &result, idx_t row) {
	auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
	auto offset = ListVector::GetListSize(result);
	entry.offset = offset;
	entry.length = 0;
	auto sorted = SortedCollectSet(state);
	if (sorted.second == 0) {
		return;
	}
	ListVector::Reserve(result, offset + sorted.second);
	auto &child = ListVector::GetChildMutable(result);
	for (idx_t i = 0; i < sorted.second; i++) {
		CreateSortKeyHelpers::DecodeSortKey(sorted.first[i], child, offset + i, COLLECT_SET_ORDER);
	}
	entry.length = sorted.second;
	ListVector::SetListSize(result, offset + sorted.second);
}

template <class T, void (*WRITE)(CollectSetEntries<T> &, Vector &, idx_t)>
void CollectSetFinalize(Vector &states, AggregateFinalizeInputData &, Vector &result, idx_t count, idx_t offset) {
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		auto state = ConstantVector::GetData<CollectSetEntries<T> *>(states)[0];
		result.SetVectorType(VectorType::FLAT_VECTOR);
		WRITE(*state, result, 0);
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto sdata = FlatVector::GetData<CollectSetEntries<T> *>(states);
	for (idx_t i = 0; i < count; i++) {
		WRITE(*sdata[i], result, i + offset);
	}
}

inline string_t WriteCollectSetEntry(Vector &child, const string_t &value) {
	// (a string of at most 12 bytes is stored in place)
	return value.IsInlined() ? value : StringVector::AddStringOrBlob(child, value);
}
template <class T>
inline T WriteCollectSetEntry(Vector &, const T &value) {
	return value;
}

template <class T>
void WriteCollectSetValue(CollectSetEntries<T> &state, Vector &result, idx_t row) {
	auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
	auto offset = ListVector::GetListSize(result);
	entry.offset = offset;
	entry.length = 0;
	auto sorted = SortedCollectSet(state);
	if (sorted.second == 0) {
		return;
	}
	ListVector::Reserve(result, offset + sorted.second);
	auto &child = ListVector::GetChildMutable(result);
	auto data = FlatVector::GetDataMutable<T>(child);
	for (idx_t i = 0; i < sorted.second; i++) {
		data[offset + i] = WriteCollectSetEntry(child, sorted.first[i]);
	}
	entry.length = sorted.second;
	ListVector::SetListSize(result, offset + sorted.second);
}

template <class T, bool DEDUP>
void CollectSetValueUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t, Vector &state_vector, idx_t count) {
	UnifiedVectorFormat input_data;
	inputs[0].ToUnifiedFormat(count, input_data);
	auto values = UnifiedVectorFormat::GetData<T>(input_data);
	auto states = state_vector.Values<CollectSetEntries<T> *>();
	for (idx_t i = 0; i < count; i++) {
		auto idx = input_data.sel->get_index(i);
		if (!input_data.validity.RowIsValid(idx)) {
			continue;
		}
		auto &state = *states[i].GetValue();
		if (DEDUP) {
			AddCollectSetEntry(state, values[idx], aggr_input);
			continue;
		}
		if (!state.entries) {
			SpillCollectSet(state);
		}
		state.entries->push_back(KeepCollectSetEntry(values[idx], aggr_input));
	}
}

//! collect_set over the values themselves: a fixed-width type (integers, dates, times, timestamps, booleans, floating
//! point numbers), or VARCHAR / BLOB (Spark compares strings and binaries by their bytes)
template <class T, bool DEDUP = true>
AggregateFunction CollectSetOfValues(const LogicalType &type) {
	using STATE = CollectSetEntries<T>;
	using OP = CollectSetOperation<DEDUP>;
	AggregateFunction function(Identifier("collect_set"), {type}, LogicalType::LIST(type),
	                           AggregateFunction::StateSize<STATE>, AggregateFunction::StateInitialize<STATE, OP>,
	                           CollectSetValueUpdate<T, DEDUP>, AggregateFunction::StateCombine<STATE, OP>,
	                           CollectSetFinalize<T, WriteCollectSetValue<T>>, nullptr, nullptr,
	                           AggregateFunction::StateDestroy<STATE, OP>);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	// DISTINCT is decided per call before optimization (CollectSetDistinctPlan, spark_functions.cpp)
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return function;
}

unique_ptr<FunctionData> BindCollectSet(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &context = input.GetClientContext();
	auto type = input.GetArguments()[0]->GetReturnType();
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		type = IntegerLiteral::GetType(type);
	} else if (type.id() == LogicalTypeId::STRING_LITERAL) {
		type = LogicalType::VARCHAR;
	}
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	if (dialect.has_value() && *dialect == "spark_strict" && TypeVisitor::Contains(type, LogicalTypeId::MAP)) {
		throw BinderException("[DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE] The input of `collect_set` can't be "
		                      "\"MAP\" type data.");
	}
	function.GetArguments()[0] = type;
	function.SetReturnType(LogicalType::LIST(type));
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
		function.ReplaceImplementation(CollectSetOfValues<int8_t>(type));
		break;
	case LogicalTypeId::SMALLINT:
		function.ReplaceImplementation(CollectSetOfValues<int16_t>(type));
		break;
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::DATE:
		function.ReplaceImplementation(CollectSetOfValues<int32_t>(type));
		break;
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		function.ReplaceImplementation(CollectSetOfValues<int64_t>(type));
		break;
	case LogicalTypeId::FLOAT:
		function.ReplaceImplementation(CollectSetOfValues<float>(type));
		break;
	case LogicalTypeId::DOUBLE:
		function.ReplaceImplementation(CollectSetOfValues<double>(type));
		break;
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::BLOB:
		if (!StringType::GetCollation(type).empty()) {
			break;
		}
		function.ReplaceImplementation(CollectSetOfValues<string_t>(type));
		break;
	default:
		break;
	}
	return nullptr;
}

} // namespace

//! collect_set of a nested type over DISTINCT input (ungrouped): the values themselves are kept beside their sort keys,
//! so finalizing sorts (key, position) pairs and gathers the values instead of decoding every key
struct CollectSetValuesState {
	//! keys[i] is the sort key of the i-th value; a key that is not inlined lives in the aggregate's arena
	vector<string_t> *keys;
	//! a one-row LIST vector whose child holds the values (DuckDB's own growth and string heaps). Its memory comes from
	//! the default allocator, which memory_limit does not see (the aggregate API offers no tracked allocator); the path
	//! is only taken for an ungrouped call over DISTINCT input, whose distinct values DuckDB's hash table held already
	Vector *values;
};

struct CollectSetValuesOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.keys = nullptr;
		state.values = nullptr;
	}
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (!source.keys) {
			return;
		}
		if (!target.keys && input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE) {
			// the source is destroyed afterwards: take its values; its keys still move to this arena
			auto &owner = const_cast<STATE &>(source);
			target.values = owner.values;
			owner.values = nullptr;
			target.keys = new vector<string_t>();
			AppendStringKeys(*owner.keys, *target.keys, input);
			return;
		}
		if (!target.keys) {
			target.keys = new vector<string_t>();
			target.values = new Vector(source.values->GetType(), 1);
		}
		AppendStringKeys(*source.keys, *target.keys, input);
		ListVector::Append(*target.values, ListVector::GetChild(*source.values), ListVector::GetListSize(*source.values));
	}
	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.keys;
		delete state.values;
		state.keys = nullptr;
		state.values = nullptr;
	}
	static bool IgnoreNull() {
		return true;
	}
};

void CollectSetValuesUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t, Vector &state_vector, idx_t count) {
	auto &input = inputs[0];
	UnifiedVectorFormat input_data;
	input.ToUnifiedFormat(count, input_data);
	Vector keys(LogicalType::BLOB, count);
	CreateSortKeyHelpers::CreateSortKey(input, count, COLLECT_SET_ORDER, keys);
	UnifiedVectorFormat key_data;
	keys.ToUnifiedFormat(count, key_data);
	auto key_values = UnifiedVectorFormat::GetData<string_t>(key_data);
	auto states = state_vector.Values<CollectSetValuesState *>();
	SelectionVector sel(count);
	idx_t selected = 0;
	CollectSetValuesState *current = nullptr;
	auto flush = [&]() {
		if (current && selected > 0) {
			ListVector::Append(*current->values, input, sel, selected);
		}
		selected = 0;
	};
	for (idx_t i = 0; i < count; i++) {
		if (!input_data.validity.RowIsValid(input_data.sel->get_index(i))) {
			continue;
		}
		auto state = states[i].GetValue();
		if (state != current) {
			flush();
			current = state;
		}
		if (!state->keys) {
			state->keys = new vector<string_t>();
			state->values = new Vector(LogicalType::LIST(input.GetType()), 1);
		}
		auto &key = key_values[key_data.sel->get_index(i)];
		if (key.IsInlined()) {
			state->keys->push_back(key);
		} else {
			auto size = UnsafeNumericCast<uint32_t>(key.GetSize());
			auto memory = aggr_input.allocator.Allocate(size);
			memcpy(memory, key.GetData(), size);
			state->keys->emplace_back(char_ptr_cast(memory), size);
		}
		sel.set_index(selected++, i);
	}
	flush();
}

void WriteCollectSetValues(CollectSetValuesState &state, Vector &result, idx_t row) {
	auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
	auto offset = ListVector::GetListSize(result);
	entry.offset = offset;
	entry.length = 0;
	if (!state.keys || state.keys->empty()) {
		return;
	}
	auto &keys = *state.keys;
	if (keys.size() > NumericLimits<uint32_t>::Maximum()) {
		throw InvalidInputException("collect_set: more than %llu distinct values", NumericLimits<uint32_t>::Maximum());
	}
	struct KeyEntry {
		uint64_t prefix;
		string_t key;
		uint32_t position;
	};
	vector<KeyEntry> entries;
	entries.reserve(keys.size());
	for (idx_t i = 0; i < keys.size(); i++) {
		uint8_t bytes[sizeof(uint64_t)] = {};
		memcpy(bytes, keys[i].GetData(), MinValue<idx_t>(sizeof(uint64_t), keys[i].GetSize()));
		entries.push_back({BSwapIfLE(Load<uint64_t>(bytes)), keys[i], UnsafeNumericCast<uint32_t>(i)});
	}
	duckdb_pdqsort::pdqsort_branchless(entries.begin(), entries.end(),
	                                   [](const KeyEntry &a, const KeyEntry &b) { return a.prefix < b.prefix; });
	auto key_less = [](const KeyEntry &a, const KeyEntry &b) {
		return SortKeyLess(a.key, b.key);
	};
	for (idx_t i = 0; i < entries.size();) {
		idx_t j = i + 1;
		while (j < entries.size() && entries[j].prefix == entries[i].prefix) {
			j++;
		}
		if (j - i > 1) {
			duckdb_pdqsort::pdqsort(entries.begin() + int64_t(i), entries.begin() + int64_t(j), key_less);
		}
		i = j;
	}
	SelectionVector sel(entries.size());
	idx_t unique = 0;
	for (idx_t i = 0; i < entries.size(); i++) {
		if (i > 0 && entries[i].key == entries[i - 1].key) {
			continue; // equal sort keys: one element (as the sort-key path's unique)
		}
		sel.set_index(unique++, entries[i].position);
	}
	ListVector::Append(result, ListVector::GetChild(*state.values), sel, unique);
	entry.length = unique;
}

void CollectSetValuesFinalize(Vector &states, AggregateFinalizeInputData &, Vector &result, idx_t count,
                              idx_t offset) {
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		auto state = ConstantVector::GetData<CollectSetValuesState *>(states)[0];
		result.SetVectorType(VectorType::FLAT_VECTOR);
		WriteCollectSetValues(*state, result, 0);
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto sdata = FlatVector::GetData<CollectSetValuesState *>(states);
	for (idx_t i = 0; i < count; i++) {
		WriteCollectSetValues(*sdata[i], result, i + offset);
	}
}

//! collect_set over input that DuckDB's DISTINCT has made distinct (spark_functions.cpp, CollectSetDistinctPlan): a
//! VARCHAR / BLOB collect_set skips its own duplicate check and sorts once, when finalized; a nested
//! one keeps its values (CollectSetValuesState)
void SparkCollectSetDistinctInput(BoundAggregateFunction &function, const LogicalType &type) {
	if ((type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::BLOB) &&
	    StringType::GetCollation(type).empty()) {
		function.ReplaceImplementation(CollectSetOfValues<string_t, false>(type));
	} else if (type.IsNested()) {
		// the values kept beside their sort keys, sorted once when finalized
		AggregateFunction append(Identifier("collect_set"), {type}, LogicalType::LIST(type),
		                         AggregateFunction::StateSize<CollectSetValuesState>,
		                         AggregateFunction::StateInitialize<CollectSetValuesState, CollectSetValuesOperation>,
		                         CollectSetValuesUpdate,
		                         AggregateFunction::StateCombine<CollectSetValuesState, CollectSetValuesOperation>,
		                         CollectSetValuesFinalize, nullptr, nullptr,
		                         AggregateFunction::StateDestroy<CollectSetValuesState, CollectSetValuesOperation>);
		append.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		append.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		function.ReplaceImplementation(std::move(append));
	}
}

namespace {

//===--------------------------------------------------------------------===//
// approx_count_distinct: Spark's HyperLogLog++ (HyperLogLogPlusPlus / HyperLogLogPlusPlusHelper) over
// XxHash64Function.hash(value, type, 42), bit for bit: the estimate is the same for any partitioning
//===--------------------------------------------------------------------===//
#include "spark_hll_tables.inc"

struct HllBindData : public FunctionData {
	explicit HllBindData(int p_p) : p(p_p) {
	}
	int p;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<HllBindData>(p);
	}
	bool Equals(const FunctionData &other) const override {
		return p == other.Cast<HllBindData>().p;
	}
};

//! The state is the registers themselves, one byte each (Spark packs ten 6-bit registers in a long; the values and the
//! estimate are the same), 2^p bytes sized from the bind data: no allocation, no pointer per row
idx_t HllStateSize(AggregateStateInput &input) {
	return idx_t(1) << input.bind_data->Cast<HllBindData>().p;
}

void HllInitialize(AggregateStateInput &input, data_ptr_t *states, idx_t count) {
	auto m = HllStateSize(input);
	for (idx_t i = 0; i < count; i++) {
		memset(states[i], 0, m);
	}
}

void HllCombine(Vector &source, Vector &target, AggregateInputData &input, idx_t count) {
	auto m = idx_t(1) << input.bind_data->Cast<HllBindData>().p;
	auto sources = FlatVector::GetData<data_ptr_t>(source);
	auto targets = FlatVector::GetData<data_ptr_t>(target);
	for (idx_t i = 0; i < count; i++) {
		auto from = sources[i];
		auto to = targets[i];
		for (idx_t r = 0; r < m; r++) {
			to[r] = MaxValue(to[r], from[r]);
		}
	}
}

inline void HllAdd(data_ptr_t registers, uint64_t hash, int p) {
	auto idx = hash >> (64 - p);
	// numberOfLeadingZeros((x << p) | wPadding) + 1: the padding bit bounds it by 64 - p + 1
	auto pw = uint8_t(CountZeros<uint64_t>::Leading((hash << p) | (uint64_t(1) << (p - 1))) + 1);
	registers[idx] = MaxValue(registers[idx], pw);
}

void HllUpdate(Vector inputs[], AggregateInputData &input, idx_t, Vector &states, idx_t count) {
	auto p = input.bind_data->Cast<HllBindData>().p;
	uint64_t hash_buffer[STANDARD_VECTOR_SIZE];
	bool valid_buffer[STANDARD_VECTOR_SIZE];
	vector<uint64_t> hash_heap;
	vector<char> valid_heap;
	uint64_t *hashes = hash_buffer;
	bool *valid = valid_buffer;
	if (count > STANDARD_VECTOR_SIZE) {
		hash_heap.resize(count);
		valid_heap.resize(count);
		hashes = hash_heap.data();
		valid = reinterpret_cast<bool *>(valid_heap.data());
	}
	SparkXxHash64Rows(inputs[0], count, hashes, valid);
	UnifiedVectorFormat sformat;
	states.ToUnifiedFormat(count, sformat);
	auto sdata = UnifiedVectorFormat::GetData<data_ptr_t>(sformat);
	for (idx_t i = 0; i < count; i++) {
		if (valid[i]) {
			HllAdd(sdata[sformat.sel->get_index(i)], hashes[i], p);
		}
	}
}

//! Runs of rows of one state (an ungrouped aggregate, a constant window, a clustered group): hash and update in one
//! pass, a constant input once per run (HLL's update is idempotent)
void HllClusterUpdate(Vector inputs[], AggregateInputData &input, idx_t, const ClusteredAggr &clustered, idx_t count) {
	auto p = input.bind_data->Cast<HllBindData>().p;
	auto &values = inputs[0];
	if (values.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		uint64_t hash;
		bool valid;
		SparkXxHash64Rows(values, 1, &hash, &valid);
		if (!valid) {
			return;
		}
		for (auto &run : clustered.runs()) {
			if (run.count > 0) {
				HllAdd(run.state, hash, p);
			}
		}
		return;
	}
	bool hashed = false;
	uint64_t hash_buffer[STANDARD_VECTOR_SIZE];
	bool valid_buffer[STANDARD_VECTOR_SIZE];
	vector<uint64_t> hash_heap;
	vector<char> valid_heap;
	uint64_t *hashes = hash_buffer;
	bool *valid = valid_buffer;
	for (auto &run : clustered.runs()) {
		if (!run.sel && run.count == count) {
			SparkHllAddRows(values, count, run.state, p);
			continue;
		}
		if (!hashed) {
			if (count > STANDARD_VECTOR_SIZE) {
				hash_heap.resize(count);
				valid_heap.resize(count);
				hashes = hash_heap.data();
				valid = reinterpret_cast<bool *>(valid_heap.data());
			}
			SparkXxHash64Rows(values, count, hashes, valid);
			hashed = true;
		}
		for (idx_t k = 0; k < run.count; k++) {
			auto row = run.sel ? idx_t(run.sel[k]) : k;
			if (valid[row]) {
				HllAdd(run.state, hashes[row], p);
			}
		}
	}
}

//! HyperLogLogPlusPlusHelper.estimateBias: the mean bias of the K = 6 raw estimates nearest to e
double HllEstimateBias(double e, int p) {
	auto estimates = HLL_RAW_ESTIMATES[p - 4];
	auto biases = HLL_BIASES[p - 4];
	auto count = int64_t(HLL_RAW_ESTIMATES_SIZE[p - 4]);
	// java.util.Arrays.binarySearch: the index of an equal element, else the insertion point
	int64_t low_index = 0, high_index = count - 1, nearest = -1;
	while (low_index <= high_index) {
		auto mid = (low_index + high_index) >> 1;
		if (estimates[mid] < e) {
			low_index = mid + 1;
		} else if (estimates[mid] > e) {
			high_index = mid - 1;
		} else {
			nearest = mid;
			break;
		}
	}
	if (nearest < 0) {
		nearest = low_index;
	}
	auto distance = [&](int64_t i) {
		double diff = e - estimates[i];
		return diff * diff;
	};
	int64_t low = MaxValue<int64_t>(nearest - 6 + 1, 0);
	int64_t high = MinValue<int64_t>(low + 6, count);
	while (high < count && distance(high) < distance(low)) {
		low++;
		high++;
	}
	double sum = 0.0;
	for (auto i = low; i < high; i++) {
		sum += biases[i];
	}
	return sum / double(high - low);
}

//! HyperLogLogPlusPlusHelper.query
int64_t HllQuery(const_data_ptr_t registers, int p) {
	auto m = int64_t(1) << p;
	double z_inverse = 0.0, zeros = 0.0;
	for (int64_t i = 0; i < m; i++) {
		auto r = registers[i];
		z_inverse += 1.0 / double(int64_t(1) << r);
		if (r == 0) {
			zeros += 1.0;
		}
	}
	double alpha_m2;
	switch (p) {
	case 4:
		alpha_m2 = 0.673 * double(m) * double(m);
		break;
	case 5:
		alpha_m2 = 0.697 * double(m) * double(m);
		break;
	case 6:
		alpha_m2 = 0.709 * double(m) * double(m);
		break;
	default:
		alpha_m2 = (0.7213 / (1.0 + 1.079 / double(m))) * double(m) * double(m);
		break;
	}
	double e = alpha_m2 / z_inverse;
	auto bias_corrected = [&]() {
		return p < 19 && e < 5.0 * double(m) ? e - HllEstimateBias(e, p) : e;
	};
	double estimate;
	if (zeros > 0) {
		double h = double(m) * std::log(double(m) / zeros);
		estimate = (p < 19 && h <= HLL_THRESHOLDS[p - 4]) || e <= 2.5 * double(m) ? h : bias_corrected();
	} else {
		estimate = bias_corrected();
	}
	// Math.round: floor(x + 0.5)
	return int64_t(std::floor(estimate + 0.5));
}

void HllFinalize(Vector &states, AggregateFinalizeInputData &input, Vector &result, idx_t count, idx_t offset) {
	auto p = input.bind_data->Cast<HllBindData>().p;
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
		ConstantVector::GetData<int64_t>(result)[0] = HllQuery(ConstantVector::GetData<data_ptr_t>(states)[0], p);
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto sdata = FlatVector::GetData<data_ptr_t>(states);
	auto out = FlatVector::GetDataMutable<int64_t>(result);
	for (idx_t i = 0; i < count; i++) {
		out[offset + i] = HllQuery(sdata[i], p);
	}
}

[[noreturn]] void RaiseHllDoubleLiteral() {
	throw BinderException("[_LEGACY_ERROR_TEMP_1104] The second argument should be a double literal.");
}

//! approx_count_distinct(x [, relativeSD]): relativeSD must be a DOUBLE or DECIMAL literal (validateDoubleLiteral),
//! p = ceil(2 log2(1.106 / relativeSD)) at least 4
unique_ptr<FunctionData> BindHll(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &args = input.GetArguments();
	double rsd = 0.05;
	if (args.size() == 2) {
		auto &arg = *args[1];
		auto id = arg.GetReturnType().id();
		// the grammar replaces an argument that is not a number literal (spark_grammar.cpp, WrapArgTypeChecks)
		if ((id != LogicalTypeId::DOUBLE && id != LogicalTypeId::DECIMAL) || !arg.IsFoldable()) {
			RaiseHllDoubleLiteral();
		}
		auto value = ExpressionExecutor::EvaluateScalar(input.GetClientContext(), arg);
		if (value.IsNull()) {
			RaiseHllDoubleLiteral();
		}
		rsd = value.GetValue<double>();
	}
	double p_double = std::ceil(2.0 * std::log(1.106 / rsd) / std::log(2.0));
	if (!(p_double >= 4) || p_double > 20) {
		// HyperLogLogPlusPlusHelper's require(p >= 4); above p = 20 (relativeSD below about 0.0015, a megabyte of
		// registers per group) Spark itself runs out of memory building its buffer
		throw BinderException("[FAILED_FUNCTION_CALL] Failed preparing of the function `approx_count_distinct` for "
		                      "call. Please, double check function's arguments.");
	}
	auto type = args[0]->GetReturnType();
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		type = IntegerLiteral::GetType(type);
	} else if (type.id() == LogicalTypeId::STRING_LITERAL) {
		type = LogicalType::VARCHAR;
	}
	function.GetArguments()[0] = type;
	if (args.size() == 2) {
		function.GetArguments()[1] = args[1]->GetReturnType();
	}
	return make_uniq<HllBindData>(int(p_double));
}

AggregateFunctionSet HllAggregate() {
	AggregateFunctionSet set {Identifier("approx_count_distinct")};
	for (idx_t args = 1; args <= 2; args++) {
		AggregateFunction function(vector<LogicalType>(args, LogicalType::ANY), LogicalType::BIGINT, HllStateSize,
		                           HllInitialize, HllUpdate, HllCombine, HllFinalize, nullptr, BindHll);
		function.SetStateClusterUpdateCallback(HllClusterUpdate);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		function.SetDistinctDependent(AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
		function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		set.AddFunction(function);
	}
	return set;
}

//===--------------------------------------------------------------------===//
// percentile_approx / approx_percentile: ApproximatePercentile converts every value to a
// DOUBLE and answers from QuantileSummaries. While 2 * (n - 1) < accuracy that summary is exact and its answer is
// sorted[max(1, ceil(p * n))] (1-based, p * n in doubles; Double.compare order: -0.0 before 0.0, NaN last), whatever
// the partitioning; a larger input gets the same exact-rank answer, within Spark's error bound (Spark's own answer
// there depends on the partitioning). The result is converted back to the input type as ApproximatePercentile.eval.
//===--------------------------------------------------------------------===//
enum class PercentileApproxKind : uint8_t {
	TINYINT,
	SMALLINT,
	INTEGER,
	BIGINT,
	FLOAT,
	DOUBLE,
	DECIMAL,
	DATE,
	TIMESTAMP,
	MONTHS,
	MICROS
};

struct PercentileApproxBindData : public FunctionData {
	PercentileApproxKind kind;
	LogicalType type;
	vector<double> percentages;
	bool array;
	double epsilon;
	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<PercentileApproxBindData>();
		copy->kind = kind;
		copy->type = type;
		copy->percentages = percentages;
		copy->array = array;
		copy->epsilon = epsilon;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<PercentileApproxBindData>();
		return kind == other.kind && type == other.type && percentages == other.percentages && array == other.array &&
		       epsilon == other.epsilon;
	}
};

struct PercentileApproxState {
	vector<double> *values;
};

struct PercentileApproxOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.values = nullptr;
	}
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (!source.values) {
			return;
		}
		if (!target.values) {
			if (input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE) {
				auto &owner = const_cast<STATE &>(source);
				target.values = owner.values;
				owner.values = nullptr;
				return;
			}
			target.values = new vector<double>();
		}
		target.values->insert(target.values->end(), source.values->begin(), source.values->end());
	}
	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.values;
		state.values = nullptr;
	}
	static bool IgnoreNull() {
		return true;
	}
};

template <class T>
inline double PercentileApproxDouble(const T &value) {
	return double(value);
}

void PercentileApproxUpdate(Vector inputs[], AggregateInputData &input, idx_t, Vector &states, idx_t count) {
	auto &bind = input.bind_data->Cast<PercentileApproxBindData>();
	UnifiedVectorFormat format;
	inputs[0].ToUnifiedFormat(count, format);
	auto sdata = states.Values<PercentileApproxState *>();
	auto add = [&](auto &&to_double) {
		for (idx_t i = 0; i < count; i++) {
			auto idx = format.sel->get_index(i);
			if (!format.validity.RowIsValid(idx)) {
				continue;
			}
			auto &state = *sdata[i].GetValue();
			if (!state.values) {
				state.values = new vector<double>();
			}
			state.values->push_back(to_double(idx));
		}
	};
	auto data = format.data;
	switch (bind.kind) {
	case PercentileApproxKind::TINYINT:
		add([&](idx_t idx) { return double(reinterpret_cast<const int8_t *>(data)[idx]); });
		break;
	case PercentileApproxKind::SMALLINT:
		add([&](idx_t idx) { return double(reinterpret_cast<const int16_t *>(data)[idx]); });
		break;
	case PercentileApproxKind::INTEGER:
		add([&](idx_t idx) { return double(reinterpret_cast<const int32_t *>(data)[idx]); });
		break;
	case PercentileApproxKind::BIGINT:
		add([&](idx_t idx) { return double(reinterpret_cast<const int64_t *>(data)[idx]); });
		break;
	case PercentileApproxKind::FLOAT:
		add([&](idx_t idx) { return double(reinterpret_cast<const float *>(data)[idx]); });
		break;
	case PercentileApproxKind::DOUBLE:
		add([&](idx_t idx) { return reinterpret_cast<const double *>(data)[idx]; });
		break;
	case PercentileApproxKind::DATE:
		add([&](idx_t idx) { return double(reinterpret_cast<const date_t *>(data)[idx].days); });
		break;
	case PercentileApproxKind::TIMESTAMP:
		add([&](idx_t idx) { return double(reinterpret_cast<const timestamp_t *>(data)[idx].value); });
		break;
	case PercentileApproxKind::MONTHS:
		add([&](idx_t idx) { return double(reinterpret_cast<const interval_t *>(data)[idx].months); });
		break;
	case PercentileApproxKind::MICROS:
		add([&](idx_t idx) {
			auto &v = reinterpret_cast<const interval_t *>(data)[idx];
			return double(int64_t(v.days) * Interval::MICROS_PER_DAY + v.micros);
		});
		break;
	case PercentileApproxKind::DECIMAL: {
		// Decimal.toDouble is BigDecimal.doubleValue (correctly rounded): the unscaled value over 10^scale while both
		// are exact doubles, the decimal text otherwise
		auto scale = DecimalType::GetScale(bind.type);
		auto divisor = std::pow(10.0, double(scale));
		switch (bind.type.InternalType()) {
		case PhysicalType::INT16:
			add([&](idx_t idx) { return double(reinterpret_cast<const int16_t *>(data)[idx]) / divisor; });
			break;
		case PhysicalType::INT32:
			add([&](idx_t idx) { return double(reinterpret_cast<const int32_t *>(data)[idx]) / divisor; });
			break;
		case PhysicalType::INT64:
			add([&](idx_t idx) {
				auto unscaled = reinterpret_cast<const int64_t *>(data)[idx];
				if (scale <= 22 && unscaled <= (int64_t(1) << 53) && unscaled >= -(int64_t(1) << 53)) {
					return double(unscaled) / divisor; // both exact: one correctly rounded division
				}
				auto text = Decimal::ToString(unscaled, DecimalType::GetWidth(bind.type), scale);
				return std::strtod(text.c_str(), nullptr);
			});
			break;
		default:
			add([&](idx_t idx) {
				auto text = Decimal::ToString(reinterpret_cast<const hugeint_t *>(data)[idx], DecimalType::GetWidth(bind.type),
				                              scale);
				return std::strtod(text.c_str(), nullptr);
			});
			break;
		}
		break;
	}
	}
}

//! java.lang.Double.compare order: -0.0 before 0.0, NaN after everything
inline bool JavaDoubleLess(double a, double b) {
	if (std::isnan(a) || std::isnan(b)) {
		return !std::isnan(a) && std::isnan(b);
	}
	if (a == b) {
		return std::signbit(a) && !std::signbit(b);
	}
	return a < b;
}

//! Scala's Double.toInt / toLong (Java's narrowing: NaN is 0, out of range saturates)
template <class T>
T JavaDoubleTo(double d) {
	if (std::isnan(d)) {
		return 0;
	}
	if (d >= double(NumericLimits<T>::Maximum())) {
		return NumericLimits<T>::Maximum();
	}
	if (d <= double(NumericLimits<T>::Minimum())) {
		return NumericLimits<T>::Minimum();
	}
	return T(d);
}

void WritePercentileApprox(const PercentileApproxBindData &bind, double d, Vector &target, idx_t row) {
	switch (bind.kind) {
	case PercentileApproxKind::TINYINT:
		FlatVector::GetDataMutable<int8_t>(target)[row] = int8_t(JavaDoubleTo<int32_t>(d));
		break;
	case PercentileApproxKind::SMALLINT:
		FlatVector::GetDataMutable<int16_t>(target)[row] = int16_t(JavaDoubleTo<int32_t>(d));
		break;
	case PercentileApproxKind::INTEGER:
		FlatVector::GetDataMutable<int32_t>(target)[row] = JavaDoubleTo<int32_t>(d);
		break;
	case PercentileApproxKind::BIGINT:
		FlatVector::GetDataMutable<int64_t>(target)[row] = JavaDoubleTo<int64_t>(d);
		break;
	case PercentileApproxKind::FLOAT:
		FlatVector::GetDataMutable<float>(target)[row] = float(d);
		break;
	case PercentileApproxKind::DOUBLE:
		FlatVector::GetDataMutable<double>(target)[row] = d;
		break;
	case PercentileApproxKind::DATE:
		FlatVector::GetDataMutable<date_t>(target)[row] = date_t(JavaDoubleTo<int32_t>(d));
		break;
	case PercentileApproxKind::TIMESTAMP:
		FlatVector::GetDataMutable<timestamp_t>(target)[row] = timestamp_t(JavaDoubleTo<int64_t>(d));
		break;
	case PercentileApproxKind::MONTHS:
		FlatVector::GetDataMutable<interval_t>(target)[row] = interval_t {JavaDoubleTo<int32_t>(d), 0, 0};
		break;
	case PercentileApproxKind::MICROS: {
		auto micros = JavaDoubleTo<int64_t>(d);
		FlatVector::GetDataMutable<interval_t>(target)[row] =
		    interval_t {0, int32_t(micros / Interval::MICROS_PER_DAY), micros % Interval::MICROS_PER_DAY};
		break;
	}
	case PercentileApproxKind::DECIMAL: {
		// Decimal(double): the digits of Double.toString, then the column's precision and scale (HALF_UP; NULL when
		// they do not fit)
		optional<Value> text, decimal;
		if (!std::isnan(d) && !std::isinf(d)) {
			text = Value::DOUBLE(d).DefaultTryCastAs(LogicalType::VARCHAR);
		}
		if (text) {
			decimal = text->DefaultTryCastAs(bind.type);
		}
		if (!decimal) {
			FlatVector::SetNull(target, row, true);
			break;
		}
		target.SetValue(row, *decimal);
		break;
	}
	}
}

void PercentileApproxFinalize(Vector &states, AggregateFinalizeInputData &input, Vector &result, idx_t count,
                              idx_t offset) {
	auto &bind = input.bind_data->Cast<PercentileApproxBindData>();
	UnifiedVectorFormat sformat;
	states.ToUnifiedFormat(count, sformat);
	auto sdata = UnifiedVectorFormat::GetData<PercentileApproxState *>(sformat);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (idx_t i = 0; i < count; i++) {
		auto &state = *sdata[sformat.sel->get_index(i)];
		auto row = i + offset;
		if (!state.values || state.values->empty() || bind.percentages.empty()) {
			FlatVector::SetNull(result, row, true);
			continue;
		}
		auto &values = *state.values;
		auto n = values.size();
		auto rank_of = [&](double p) {
			if (p <= bind.epsilon) {
				return idx_t(1);
			}
			if (p >= 1.0 - bind.epsilon) {
				return n;
			}
			return MinValue<idx_t>(MaxValue<idx_t>(1, idx_t(std::ceil(p * double(n)))), n);
		};
		// select the ranks in ascending order, each from what lies above the previous one
		vector<std::pair<idx_t, idx_t>> ranks; // (rank, position in the percentages)
		for (idx_t k = 0; k < bind.percentages.size(); k++) {
			ranks.emplace_back(rank_of(bind.percentages[k]), k);
		}
		std::sort(ranks.begin(), ranks.end());
		vector<double> answers(bind.percentages.size());
		idx_t lower = 0;
		for (auto &rank : ranks) {
			auto at = rank.first - 1;
			if (at >= lower) {
				std::nth_element(values.begin() + int64_t(lower), values.begin() + int64_t(at), values.end(),
				                 JavaDoubleLess);
				lower = at;
			}
			answers[rank.second] = values[at];
		}
		if (!bind.array) {
			WritePercentileApprox(bind, answers[0], result, row);
			continue;
		}
		auto offset_list = ListVector::GetListSize(result);
		ListVector::Reserve(result, offset_list + bind.percentages.size());
		auto &child = ListVector::GetChildMutable(result);
		for (idx_t k = 0; k < bind.percentages.size(); k++) {
			WritePercentileApprox(bind, answers[k], child, offset_list + k);
		}
		auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
		entry.offset = offset_list;
		entry.length = bind.percentages.size();
		ListVector::SetListSize(result, offset_list + bind.percentages.size());
	}
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! How ApproximatePercentile / HistogramNumeric read a value as a DOUBLE: by the input's type (a string input is cast
//! to DOUBLE before, so type becomes DOUBLE)
PercentileApproxKind DoubleInputKind(LogicalType &type, const char *name) {
	PercentileApproxKind kind;
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
		kind = PercentileApproxKind::TINYINT;
		break;
	case LogicalTypeId::SMALLINT:
		kind = PercentileApproxKind::SMALLINT;
		break;
	case LogicalTypeId::INTEGER:
		kind = PercentileApproxKind::INTEGER;
		break;
	case LogicalTypeId::BIGINT:
		kind = PercentileApproxKind::BIGINT;
		break;
	case LogicalTypeId::FLOAT:
		kind = PercentileApproxKind::FLOAT;
		break;
	case LogicalTypeId::DOUBLE:
		kind = PercentileApproxKind::DOUBLE;
		break;
	case LogicalTypeId::DECIMAL:
		kind = PercentileApproxKind::DECIMAL;
		break;
	case LogicalTypeId::DATE:
		kind = PercentileApproxKind::DATE;
		break;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
		kind = PercentileApproxKind::TIMESTAMP;
		break;
	case LogicalTypeId::INTERVAL: {
		int start, end;
		if (SparkIntervalRange(type, start, end)) {
			kind = start < 2 ? PercentileApproxKind::MONTHS : PercentileApproxKind::MICROS;
			break;
		}
		throw BinderException("%s: unsupported input type %s", name, type.ToString());
	}
	default:
		// strings are cast to DOUBLE (Spark's implicit cast happens in the macro's argument checks)
		type = LogicalType::DOUBLE;
		kind = PercentileApproxKind::DOUBLE;
		break;
	}
	return kind;
}

//! percentile_approx / approx_percentile(x, percentage [, accuracy]): the grammar's argument checks have run; the
//! percentage and the accuracy are constants here (a non-constant one keeps DuckDB's error)
template <bool APPROX_PERCENTILE>
unique_ptr<FunctionData> BindPercentileApprox(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &function = input.GetBoundFunction();
	auto &args = input.GetArguments();
	auto name = APPROX_PERCENTILE ? "approx_percentile" : "percentile_approx";
	auto &dialect = ClientConfig::GetConfig(context).current_dialect;
	if (args.size() == 3 && dialect.has_value() && *dialect == "spark_strict" &&
	    args[2]->GetReturnType().id() == LogicalTypeId::INTERVAL) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve \"%s\" due to data type "
		                      "mismatch: Parameter 3 does not accept the \"%s\" type.",
		                      name, StringUtil::Upper(SparkTypeDisplayName(args[2]->GetReturnType())));
	}
	auto data = make_uniq<PercentileApproxBindData>();
	auto type = args[0]->GetReturnType();
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		type = IntegerLiteral::GetType(type);
	}
	data->kind = DoubleInputKind(type, name);
	data->type = type;
	auto &percentage = *args[1];
	if (!percentage.IsFoldable()) {
		throw BinderException("%s: the percentage must be a constant", name);
	}
	auto value = ExpressionExecutor::EvaluateScalar(context, percentage);
	data->array = value.type().id() == LogicalTypeId::LIST || value.type().id() == LogicalTypeId::ARRAY;
	if (!value.IsNull()) {
		if (data->array) {
			for (auto &child : ListValue::GetChildren(value)) {
				// a NULL element reads as 0.0 (ArrayData.toDoubleArray of ApproximatePercentile)
				data->percentages.push_back(child.IsNull() ? 0.0
				                                           : child.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>());
			}
		} else {
			data->percentages.push_back(value.DefaultCastAs(LogicalType::DOUBLE).GetValue<double>());
		}
	}
	string current;
	bool out_of_range = false;
	for (auto p : data->percentages) {
		current += (current.empty() ? "" : ",") + Value::DOUBLE(p).ToString() + "D";
		out_of_range |= !(p >= 0.0 && p <= 1.0);
	}
	if (out_of_range) {
		throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"%s\" due to data type "
		                      "mismatch: The percentage must be between [0.0, 1.0] (current value = %s).",
		                      name, current);
	}
	int64_t accuracy = 10000;
	if (args.size() == 3 && args[2]->IsFoldable()) {
		auto acc = ExpressionExecutor::EvaluateScalar(context, *args[2]);
		if (!acc.IsNull()) {
			accuracy = acc.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
		}
	}
	data->epsilon = 1.0 / double(MaxValue<int64_t>(accuracy, 1));
	function.GetArguments()[0] = type;
	function.GetArguments()[1] = percentage.GetReturnType();
	if (args.size() == 3) {
		function.GetArguments()[2] = args[2]->GetReturnType();
	}
	function.SetReturnType(data->array ? LogicalType::LIST(type) : type);
	return std::move(data);
}

template <bool APPROX_PERCENTILE>
AggregateFunctionSet PercentileApproxAggregate() {
	AggregateFunctionSet set {Identifier(APPROX_PERCENTILE ? "approx_percentile" : "percentile_approx")};
	for (idx_t n = 2; n <= 3; n++) {
		AggregateFunction function(vector<LogicalType>(n, LogicalType::ANY), LogicalType::ANY,
		                           AggregateFunction::StateSize<PercentileApproxState>,
		                           AggregateFunction::StateInitialize<PercentileApproxState, PercentileApproxOperation>,
		                           PercentileApproxUpdate,
		                           AggregateFunction::StateCombine<PercentileApproxState, PercentileApproxOperation>,
		                           PercentileApproxFinalize, nullptr, BindPercentileApprox<APPROX_PERCENTILE>,
		                           AggregateFunction::StateDestroy<PercentileApproxState, PercentileApproxOperation>);
		function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
		function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
		// a window frame is aggregated from its rows (no segment tree of copied partial states)
		function.SetIsHolistic(true);
		set.AddFunction(function);
	}
	return set;
}

//===--------------------------------------------------------------------===//
// histogram_numeric (macro, spark_macros.cpp): HistogramNumeric's NumericHistogram (Ben-Haim and Tom-Tov) over the
// values in the order they arrive, with java.util.Random(31183) breaking ties between equally close bins, and partial
// histograms merged as NumericHistogram.merge does. Over one partition (one thread) this is Spark's result; over
// several, Spark's and DuckDB's both depend on how the input is split.
//===--------------------------------------------------------------------===//
struct HistogramNumericBindData : public PercentileApproxBindData {
	int64_t bins;
	bool propagate;
	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<HistogramNumericBindData>();
		copy->kind = kind;
		copy->type = type;
		copy->bins = bins;
		copy->propagate = propagate;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<HistogramNumericBindData>();
		return kind == other.kind && type == other.type && bins == other.bins && propagate == other.propagate;
	}
};

//! java.util.Random's 48-bit LCG and nextDouble
struct JavaRandom {
	explicit JavaRandom(int64_t seed) : state((uint64_t(seed) ^ 0x5DEECE66DULL) & ((uint64_t(1) << 48) - 1)) {
	}
	int32_t Next(int bits) {
		state = (state * 0x5DEECE66DULL + 0xBULL) & ((uint64_t(1) << 48) - 1);
		return int32_t(int64_t(state) >> (48 - bits));
	}
	double NextDouble() {
		// Java evaluates next(26) before next(27); C++ leaves the order of + operands unspecified
		auto high = int64_t(Next(26));
		auto low = int64_t(Next(27));
		return double((high << 27) + low) * 0x1.0p-53;
	}
	uint64_t state;
};

struct HistogramBin {
	double x;
	double y;
};

//! NumericHistogram.trim: merge the closest pair of bins until nbins are left (ties broken by the PRNG)
void NumericHistogramTrim(vector<HistogramBin> &bins, idx_t nbins, JavaRandom &prng) {
	while (bins.size() > nbins) {
		double smallest = bins[1].x - bins[0].x;
		idx_t location = 0;
		int64_t ties = 1;
		for (idx_t i = 1; i + 1 < bins.size(); i++) {
			double diff = bins[i + 1].x - bins[i].x;
			if (diff < smallest) {
				smallest = diff;
				location = i;
				ties = 1;
			} else if (diff == smallest && prng.NextDouble() <= (1.0 / double(++ties))) {
				location = i;
			}
		}
		double d = bins[location].y + bins[location + 1].y;
		auto &merged = bins[location];
		// Java rounds each product before the sum; volatiles keep the compiler from fusing either into an FMA
		volatile double scaled = merged.x * (merged.y / d);
		volatile double weighted = bins[location + 1].x / d * bins[location + 1].y;
		merged.x = scaled + weighted;
		merged.y = d;
		bins.erase(bins.begin() + int64_t(location + 1));
	}
}

//! NumericHistogram.add
void NumericHistogramAdd(vector<HistogramBin> &bins, idx_t nbins, JavaRandom &prng, double v) {
	idx_t used = bins.size();
	idx_t bin = 0;
	for (idx_t l = 0, r = used; l < r;) {
		bin = (l + r) / 2;
		if (bins[bin].x > v) {
			r = bin;
		} else if (bins[bin].x < v) {
			l = ++bin;
		} else {
			break;
		}
	}
	if (bin < used && bins[bin].x == v) {
		bins[bin].y++;
		return;
	}
	bins.insert(bins.begin() + int64_t(bin), HistogramBin {v, 1});
	NumericHistogramTrim(bins, nbins, prng);
}

//! A partial histogram: its bins and its PRNG (each NumericHistogram buffer has its own Random(31183))
struct HistogramNumericState {
	vector<HistogramBin> *bins;
	JavaRandom *prng;
};

struct HistogramNumericOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.bins = nullptr;
		state.prng = nullptr;
	}
	//! NumericHistogram.merge: an empty buffer copies the other's bins; otherwise both are concatenated, sorted by x
	//! (equal x values are not combined) and trimmed
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (!source.bins || source.bins->empty()) {
			return;
		}
		auto nbins = idx_t(input.bind_data->Cast<HistogramNumericBindData>().bins);
		if (!target.bins) {
			target.bins = new vector<HistogramBin>();
			target.prng = new JavaRandom(31183);
		}
		if (target.bins->empty()) {
			*target.bins = *source.bins;
			return;
		}
		target.bins->insert(target.bins->end(), source.bins->begin(), source.bins->end());
		std::stable_sort(target.bins->begin(), target.bins->end(), [](const HistogramBin &a, const HistogramBin &b) {
			return JavaDoubleLess(a.x, b.x);
		});
		NumericHistogramTrim(*target.bins, nbins, *target.prng);
	}
	template <class STATE>
	static void Destroy(STATE &state, AggregateInputData &) {
		delete state.bins;
		delete state.prng;
		state.bins = nullptr;
		state.prng = nullptr;
	}
	static bool IgnoreNull() {
		return true;
	}
};

//! BigDecimal.decimal(x, new MathContext(precision)).setScale(scale, HALF_UP): Double.toString's digits rounded to
//! precision significant digits, then to the scale (HALF_UP both times); false when the result does not fit
bool HistogramDecimal(double x, const LogicalType &type, Value &result) {
	if (std::isnan(x) || std::isinf(x)) {
		return false;
	}
	auto text = Value::DOUBLE(x).ToString();
	// sign, digits and the power of ten of the last digit
	bool negative = !text.empty() && text[0] == '-';
	string digits;
	int64_t exponent = 0, fraction = 0;
	bool point = false;
	idx_t i = negative ? 1 : 0;
	for (; i < text.size() && text[i] != 'e' && text[i] != 'E'; i++) {
		if (text[i] == '.') {
			point = true;
		} else {
			digits += text[i];
			fraction += point ? 1 : 0;
		}
	}
	if (i < text.size()) {
		exponent = std::stoll(text.substr(i + 1));
	}
	exponent -= fraction;
	auto first = digits.find_first_not_of('0');
	if (first == string::npos) {
		digits = "0";
		exponent = 0;
	} else {
		digits = digits.substr(first);
	}
	auto round_to = [&](int64_t keep) {
		// keep the first `keep` digits, HALF_UP on the next one
		if (keep < 0 || int64_t(digits.size()) <= keep) {
			return;
		}
		bool up = digits[idx_t(keep)] >= '5';
		exponent += int64_t(digits.size()) - keep;
		digits = digits.substr(0, idx_t(keep));
		if (up) {
			int64_t k = int64_t(digits.size()) - 1;
			while (k >= 0 && digits[idx_t(k)] == '9') {
				digits[idx_t(k)] = '0';
				k--;
			}
			if (k < 0) {
				digits = "1" + digits;
			} else {
				digits[idx_t(k)]++;
			}
		}
		if (digits.empty()) {
			digits = "0";
		}
	};
	auto precision = int64_t(DecimalType::GetWidth(type));
	auto scale = int64_t(DecimalType::GetScale(type));
	round_to(precision);
	if (exponent < -scale) {
		round_to(int64_t(digits.size()) - (-scale - exponent));
	}
	// the plain text of digits * 10^exponent
	string plain;
	if (exponent >= 0) {
		plain = digits + string(idx_t(exponent), '0');
	} else {
		auto places = idx_t(-exponent);
		auto padded = digits.size() <= places ? string(places - digits.size() + 1, '0') + digits : digits;
		plain = padded.substr(0, padded.size() - places) + "." + padded.substr(padded.size() - places);
	}
	auto decimal = Value(string(negative ? "-" : "") + plain).DefaultTryCastAs(type);
	if (!decimal) {
		return false;
	}
	result = *decimal;
	return true;
}

void HistogramNumericUpdate(Vector inputs[], AggregateInputData &input, idx_t, Vector &states, idx_t count) {
	auto &bind = input.bind_data->Cast<HistogramNumericBindData>();
	auto nbins = idx_t(bind.bins);
	// the values as DOUBLEs, as ApproximatePercentile and HistogramNumeric read them
	PercentileApproxState scratch {nullptr};
	vector<double> values;
	scratch.values = &values;
	Vector scratch_states(LogicalType::POINTER, count);
	auto scratch_ptrs = FlatVector::GetDataMutable<data_ptr_t>(scratch_states);
	for (idx_t i = 0; i < count; i++) {
		scratch_ptrs[i] = data_ptr_cast(&scratch);
	}
	UnifiedVectorFormat format;
	inputs[0].ToUnifiedFormat(count, format);
	PercentileApproxUpdate(inputs, input, 1, scratch_states, count);
	scratch.values = nullptr;
	auto sdata = states.Values<HistogramNumericState *>();
	idx_t next = 0;
	for (idx_t i = 0; i < count; i++) {
		if (!format.validity.RowIsValid(format.sel->get_index(i))) {
			continue;
		}
		auto &state = *sdata[i].GetValue();
		if (!state.bins) {
			state.bins = new vector<HistogramBin>();
			state.prng = new JavaRandom(31183);
		}
		NumericHistogramAdd(*state.bins, nbins, *state.prng, values[next++]);
	}
}

void HistogramNumericFinalize(Vector &states, AggregateFinalizeInputData &input, Vector &result, idx_t count,
                              idx_t offset) {
	auto &bind = input.bind_data->Cast<HistogramNumericBindData>();
	UnifiedVectorFormat sformat;
	states.ToUnifiedFormat(count, sformat);
	auto sdata = UnifiedVectorFormat::GetData<HistogramNumericState *>(sformat);
	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (idx_t i = 0; i < count; i++) {
		auto &state = *sdata[sformat.sel->get_index(i)];
		auto row = i + offset;
		if (!state.bins || state.bins->empty()) {
			FlatVector::SetNull(result, row, true);
			continue;
		}
		auto &bins = *state.bins;
		auto list_offset = ListVector::GetListSize(result);
		ListVector::Reserve(result, list_offset + bins.size());
		auto &child = ListVector::GetChildMutable(result);
		auto &fields = StructVector::GetEntries(child);
		auto &xs = fields[0];
		auto &ys = fields[1];
		for (idx_t k = 0; k < bins.size(); k++) {
			auto at = list_offset + k;
			FlatVector::GetDataMutable<double>(ys)[at] = bins[k].y;
			if (!bind.propagate) {
				FlatVector::GetDataMutable<double>(xs)[at] = bins[k].x;
			} else if (bind.kind == PercentileApproxKind::DECIMAL) {
				Value decimal;
				if (HistogramDecimal(bins[k].x, bind.type, decimal)) {
					xs.SetValue(at, decimal);
				} else {
					FlatVector::SetNull(xs, at, true);
				}
			} else {
				WritePercentileApprox(bind, bins[k].x, xs, at);
			}
		}
		auto &entry = FlatVector::GetDataMutable<list_entry_t>(result)[row];
		entry.offset = list_offset;
		entry.length = bins.size();
		ListVector::SetListSize(result, list_offset + bins.size());
	}
	if (states.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		result.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
}

//! histogram_numeric_bins(x, nb): the bins as LIST(STRUCT(x, y)), x in the input's type under
//! spark.sql.legacy.histogramNumericPropagateInputType (the macro's histogram_x then handles a setting changed since)
unique_ptr<FunctionData> BindHistogramNumeric(BindAggregateFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &function = input.GetBoundFunction();
	auto &args = input.GetArguments();
	auto data = make_uniq<HistogramNumericBindData>();
	auto type = args[0]->GetReturnType();
	if (type.id() == LogicalTypeId::INTEGER_LITERAL) {
		type = IntegerLiteral::GetType(type);
	}
	data->kind = DoubleInputKind(type, "histogram_numeric");
	data->type = type;
	// x in the input's type when the query is analyzed with the setting, or will run with it (a view analyzed
	// without it): histogram_x then raises Spark's ClassCastException for the mismatch
	static const string key = "spark.sql.legacy.histogramNumericPropagateInputType";
	data->propagate = SparkConfBool(context, key) || StringUtil::Lower(SparkConfGetSession(context, key)) == "true";
	auto &nb = *args[1];
	if (!nb.IsFoldable()) {
		throw BinderException("[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve \"histogram_numeric\" due to data "
		                      "type mismatch: the input nb should be a foldable \"INT\" expression; however, got "
		                      "\"%s\".",
		                      nb.ToString());
	}
	auto value = ExpressionExecutor::EvaluateScalar(context, nb);
	if (value.IsNull()) {
		throw BinderException("[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"histogram_numeric\" due to data "
		                      "type mismatch: The nb must not be null.");
	}
	data->bins = value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>();
	if (data->bins < 2) {
		throw BinderException("[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] Cannot resolve \"histogram_numeric\" due to data "
		                      "type mismatch: The nb must be between [2, 2147483647] (current value = %lld).",
		                      (long long)data->bins);
	}
	function.GetArguments()[0] = type;
	function.GetArguments()[1] = nb.GetReturnType();
	child_list_t<LogicalType> fields {{"x", data->propagate ? type : LogicalType::DOUBLE}, {"y", LogicalType::DOUBLE}};
	function.SetReturnType(LogicalType::LIST(LogicalType::STRUCT(std::move(fields))));
	return std::move(data);
}

AggregateFunctionSet HistogramNumericAggregate() {
	AggregateFunctionSet set {Identifier("histogram_numeric_bins")};
	AggregateFunction function({LogicalType::ANY, LogicalType::ANY}, LogicalType::ANY,
	                           AggregateFunction::StateSize<HistogramNumericState>,
	                           AggregateFunction::StateInitialize<HistogramNumericState, HistogramNumericOperation>,
	                           HistogramNumericUpdate,
	                           AggregateFunction::StateCombine<HistogramNumericState, HistogramNumericOperation>,
	                           HistogramNumericFinalize, nullptr, BindHistogramNumeric,
	                           AggregateFunction::StateDestroy<HistogramNumericState, HistogramNumericOperation>);
	// the order of the values decides ties between bins
	function.SetOrderDependent(AggregateOrderDependent::ORDER_DEPENDENT);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	// a window frame adds its rows one by one, as Spark's does (a segment tree would merge partial histograms)
	function.SetIsHolistic(true);
	set.AddFunction(function);
	return set;
}

AggregateFunctionSet CollectSetAggregate() {
	AggregateFunctionSet set {Identifier("collect_set")};
	AggregateFunction function({LogicalType::ANY}, LogicalType::LIST(LogicalType::ANY),
	                           AggregateFunction::StateSize<CollectSetState>,
	                           AggregateFunction::StateInitialize<CollectSetState, CollectSetOperation<true>>, CollectSetUpdate,
	                           AggregateFunction::StateCombine<CollectSetState, CollectSetOperation<true>>, CollectSetFinalize<string_t, WriteCollectSet>,
	                           nullptr, BindCollectSet,
	                           AggregateFunction::StateDestroy<CollectSetState, CollectSetOperation<true>>);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	// DISTINCT is decided per call before optimization (CollectSetDistinctPlan, spark_functions.cpp)
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	set.AddFunction(function);
	return set;
}

} // namespace


//! DuckDB re-binds an exported aggregate state by looking the aggregate up by name in system.main only
//! (BindExportedAggregate, src/function/scalar/system/aggregate_export.cpp:239; the state type records the bare name),
//! and three optimizers export the state of any aggregate with a get_state_type callback: the grouping sets cascade
//! (ROLLUP / CUBE), partial aggregate pushdown below joins and aggregate reuse. So the Spark sum / avg family is also
//! registered there: visible in main to the default dialect (internal names; README limitations, upstream U27).
//! Dropping the state export instead would cost those optimizations (about 28% on a three-column ROLLUP).
static void RegisterInMain(ExtensionLoader &loader, const AggregateFunctionSet &set) {
	loader.UseDefaultSchema(Identifier(DEFAULT_SCHEMA));
	loader.RegisterFunction(set);
	loader.UseDefaultSchema(Identifier(SPARK_SCHEMA));
}

void SparkUngroupedDecimalAggregate(BoundAggregateFunction &function, bool ansi) {
	UngroupedDecimalImpl(function, ansi);
}

bool SparkKeyedDecimalAggregate(BoundAggregateFunction &function, const vector<LogicalType> &key_types, bool ansi) {
	return KeyedDecimalImpl(function, key_types, ansi);
}

void RegisterSparkAggregates(ExtensionLoader &loader) {
	{
		// the exact (ungrouped and window) decimal variants under their own names, for a plan read back
		AggregateFunctionSet sum_exact {Identifier("spark_sum_exact")};
		sum_exact.AddFunction(DecimalWildcard(BindDecimalExact<true, false>));
		AggregateFunctionSet try_sum_exact {Identifier("spark_try_sum_exact")};
		try_sum_exact.AddFunction(DecimalWildcard(BindDecimalExact<true, true>));
		AggregateFunctionSet avg_exact {Identifier("spark_avg_exact")};
		avg_exact.AddFunction(DecimalWildcard(BindDecimalExact<false, false>));
		AggregateFunctionSet try_avg_exact {Identifier("spark_try_avg_exact")};
		try_avg_exact.AddFunction(DecimalWildcard(BindDecimalExact<false, true>));
		for (auto *set : {&sum_exact, &try_sum_exact, &avg_exact, &try_avg_exact}) {
			loader.RegisterFunction(*set);
			RegisterInMain(loader, *set);
		}
	}
	AggregateFunctionSet sum {Identifier("spark_sum")};
	sum.AddFunction(DecimalWildcard(BindDecimal<true>));
	sum.AddFunction(IntegerSum<int16_t>(LogicalType::SMALLINT));
	sum.AddFunction(IntegerSum<int32_t>(LogicalType::INTEGER));
	sum.AddFunction(IntegerSum<int64_t>(LogicalType::BIGINT));
	sum.AddFunction(IntegerSum<hugeint_t>(LogicalType::HUGEINT));
	sum.AddFunction(MakeDoubleSum());
	sum.AddFunction(CastingOverload(LogicalType::TIMESTAMP, BindTimestampToDouble<true>));
	sum.AddFunction(CastingOverload(LogicalType::VARCHAR, BindCastToDouble<true>));
	sum.AddFunction(CastingOverload(LogicalType::SQLNULL, BindCastToDouble<true>));
	sum.AddFunction(IntegerSum<int8_t>(LogicalType::TINYINT));
	sum.AddFunction(CastingOverload(LogicalType::FLOAT, BindCastToDouble<true>));
	for (auto &type : {LogicalType::DATE, LogicalType::TIMESTAMP_TZ, LogicalType::TIME, LogicalType::BLOB, LogicalType::BOOLEAN}) {
		sum.AddFunction(CastingOverload(type, BindUnsupported<true>));
	}
	sum.AddFunction(IntervalSum<false, false>());
	loader.RegisterFunction(sum);
	RegisterInMain(loader, sum);


	// try_sum: NULL (not an error, not a wrap) when the sum overflows; for integers once the running sum overflowed
	AggregateFunctionSet try_sum {Identifier("spark_try_sum")};
	try_sum.AddFunction(DecimalWildcard(BindDecimal<true, true>));
	try_sum.AddFunction(TryIntegerSum<int8_t>(LogicalType::TINYINT));
	try_sum.AddFunction(TryIntegerSum<int16_t>(LogicalType::SMALLINT));
	try_sum.AddFunction(TryIntegerSum<int32_t>(LogicalType::INTEGER));
	try_sum.AddFunction(TryIntegerSum<int64_t>(LogicalType::BIGINT));
	try_sum.AddFunction(TryIntegerSum<hugeint_t>(LogicalType::HUGEINT));
	try_sum.AddFunction(MakeDoubleSum());
	try_sum.AddFunction(CastingOverload(LogicalType::VARCHAR, BindCastToDouble<true>));
	try_sum.AddFunction(CastingOverload(LogicalType::SQLNULL, BindCastToDouble<true>));
	try_sum.AddFunction(CastingOverload(LogicalType::FLOAT, BindCastToDouble<true>));
	try_sum.AddFunction(CastingOverload(LogicalType::TIMESTAMP, BindTimestampToDouble<true>));
	try_sum.AddFunction(IntervalSum<false, true>());
	loader.RegisterFunction(try_sum);
	RegisterInMain(loader, try_sum);

	// avg and try_avg differ in the interval overload: an overflow is an error for avg, NULL for try_avg.
	// spark_mean is avg under the name `mean`, which Spark keeps in the result column name
	for (string name : {"spark_avg", "spark_try_avg", "spark_mean"}) {
		bool try_avg = name == "spark_try_avg";
		AggregateFunctionSet avg {Identifier(name)};
		avg.AddFunction(DecimalWildcard(try_avg ? BindDecimal<false, true> : BindDecimal<false>));
		avg.AddFunction(DoubleAvg<int16_t>(LogicalType::SMALLINT));
		avg.AddFunction(DoubleAvg<int32_t>(LogicalType::INTEGER));
		avg.AddFunction(DoubleAvg<int64_t>(LogicalType::BIGINT));
		avg.AddFunction(DoubleAvg<hugeint_t>(LogicalType::HUGEINT));
		avg.AddFunction(MakeDoubleAvg());
		avg.AddFunction(CastingOverload(LogicalType::TIMESTAMP, BindTimestampToDouble<false>));
		avg.AddFunction(CastingOverload(LogicalType::VARCHAR, BindCastToDouble<false>));
		avg.AddFunction(CastingOverload(LogicalType::SQLNULL, BindCastToDouble<false>));
		avg.AddFunction(DoubleAvg<int8_t>(LogicalType::TINYINT));
		avg.AddFunction(CastingOverload(LogicalType::FLOAT, BindCastToDouble<false>));
		for (auto &type : {LogicalType::DATE, LogicalType::TIMESTAMP_TZ, LogicalType::TIME, LogicalType::BLOB, LogicalType::BOOLEAN}) {
			avg.AddFunction(CastingOverload(type, BindUnsupported<false>));
		}
		avg.AddFunction(try_avg ? IntervalSum<true, true>() : IntervalSum<true, false>());
		loader.RegisterFunction(avg);
		RegisterInMain(loader, avg);
	}

	for (auto name : {"regr_avgx", "regr_avgy"}) {
		loader.RegisterFunction(DoubleParamsAggregate(name, StringUtil::StartsWith(name, "regr_") ||
		                                                            StringUtil::StartsWith(name, "covar") ? 2 : 1));
		// a call resolves in the spark schema, a call with OVER too
		AddSparkOverride(name);
		AddSparkOverride(string("aggregate_") + name);
	}

	// all_not_null(a, b, ...): true when no argument is NULL, else NULL. count(t.*) under
	// spark.sql.legacy.allowStarWithSingleTableIdentifierInCount counts it over t's unpacked columns (spark_grammar.cpp)
	ScalarFunction all_not_null(Identifier("all_not_null"), {}, LogicalType::BOOLEAN,
	                            [](DataChunk &args, ExpressionState &, Vector &result) {
		                            auto count = args.size();
		                            result.SetVectorType(VectorType::FLAT_VECTOR);
		                            auto out = FlatVector::GetDataMutable<bool>(result);
		                            vector<UnifiedVectorFormat> formats(args.ColumnCount());
		                            for (idx_t c = 0; c < args.ColumnCount(); c++) {
			                            args.data[c].ToUnifiedFormat(count, formats[c]);
		                            }
		                            for (idx_t row = 0; row < count; row++) {
			                            bool valid = true;
			                            for (auto &format : formats) {
				                            valid = valid && format.validity.RowIsValid(format.sel->get_index(row));
			                            }
			                            out[row] = true;
			                            FlatVector::SetNull(result, row, !valid);
		                            }
		                            if (args.AllConstant()) {
			                            result.SetVectorType(VectorType::CONSTANT_VECTOR);
		                            }
	                            },
	                            nullptr, nullptr, nullptr, LogicalType::ANY);
	all_not_null.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	loader.RegisterFunction(std::move(all_not_null));
	vector<std::pair<string, AggregateFunctionSet>> stat_aggregates;
	stat_aggregates.emplace_back("var_samp", StatAggregate<MomentFunction<MomentKind::VAR_SAMP>>("var_samp", 1));
	stat_aggregates.emplace_back("variance", StatAggregate<MomentFunction<MomentKind::VAR_SAMP>>("variance", 1));
	stat_aggregates.emplace_back("stddev_samp", StatAggregate<MomentFunction<MomentKind::STDDEV_SAMP>>("stddev_samp", 1));
	stat_aggregates.emplace_back("stddev", StatAggregate<MomentFunction<MomentKind::STDDEV_SAMP>>("stddev", 1));
	stat_aggregates.emplace_back("std", StatAggregate<MomentFunction<MomentKind::STDDEV_SAMP>>("std", 1));
	stat_aggregates.emplace_back("var_pop", StatAggregate<MomentFunction<MomentKind::VAR_POP>>("var_pop", 1));
	stat_aggregates.emplace_back("stddev_pop", StatAggregate<MomentFunction<MomentKind::STDDEV_POP>>("stddev_pop", 1));
	stat_aggregates.emplace_back("skewness", StatAggregate<MomentFunction<MomentKind::SKEWNESS>>("skewness", 1));
	stat_aggregates.emplace_back("kurtosis", StatAggregate<MomentFunction<MomentKind::KURTOSIS>>("kurtosis", 1));
	stat_aggregates.emplace_back("covar_samp", StatAggregate<CoMomentFunction<false>>("covar_samp", 2));
	stat_aggregates.emplace_back("corr", StatAggregate<CoMomentFunction<true>>("corr", 2));
	stat_aggregates.emplace_back("covar_pop", StatAggregate<RegrFunction<RegrKind::COVAR_POP>>("covar_pop", 2));
	stat_aggregates.emplace_back("regr_slope", StatAggregate<RegrFunction<RegrKind::SLOPE>>("regr_slope", 2));
	stat_aggregates.emplace_back("regr_intercept", StatAggregate<RegrFunction<RegrKind::INTERCEPT>>("regr_intercept", 2));
	stat_aggregates.emplace_back("regr_r2", StatAggregate<RegrFunction<RegrKind::R2>>("regr_r2", 2));
	stat_aggregates.emplace_back("regr_sxx", StatAggregate<RegrFunction<RegrKind::SXX>>("regr_sxx", 2));
	stat_aggregates.emplace_back("regr_syy", StatAggregate<RegrFunction<RegrKind::SYY>>("regr_syy", 2));
	stat_aggregates.emplace_back("regr_sxy", StatAggregate<RegrFunction<RegrKind::SXY>>("regr_sxy", 2));
	stat_aggregates.emplace_back("median", PercentileAggregate(true));
	stat_aggregates.emplace_back("percentile", PercentileAggregate(false));
	stat_aggregates.emplace_back("collect_set", CollectSetAggregate());
	stat_aggregates.emplace_back("approx_count_distinct", HllAggregate());
	stat_aggregates.emplace_back("percentile_approx", PercentileApproxAggregate<false>());
	stat_aggregates.emplace_back("approx_percentile", PercentileApproxAggregate<true>());
	loader.RegisterFunction(HistogramNumericAggregate());
	for (auto &entry : stat_aggregates) {
		loader.RegisterFunction(entry.second);
		AddSparkOverride(entry.first);
		AddSparkOverride("aggregate_" + entry.first);
	}
}

} // namespace duckdb
