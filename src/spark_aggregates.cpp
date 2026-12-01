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

#include "duckdb/common/types/decimal.hpp"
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
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"

namespace duckdb {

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

template <int SUMW, class STATE>
inline void AddToWideState(STATE &state, const hugeint_t &input, idx_t count) {
	hugeint_t addend = input;
	if (count != 1 && !Hugeint::TryMultiply(input, Hugeint::Convert(count), addend)) {
		SaturateSum(state);
		return;
	}
	if (DUCKDB_UNLIKELY(!Hugeint::TryAddInPlace(state.value, addend))) {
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
	auto value = (__int128(state.value.upper) << 64) | __int128(state.value.lower);
	auto addend = (__int128(input.upper) << 64) | __int128(input.lower);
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
			MergeWideState<IN>(source, target, DecimalType::GetWidth(input.function.GetReturnType()));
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
		auto width = DecimalType::GetWidth(finalize_data.input.function.GetReturnType());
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
		// Spark evaluates sum / CAST(count AS DECIMAL(20, 0)) first. That quotient's type is the decimal division
		// type with adjusted precision: scale max(6, s + 21), reduced when the precision would exceed 38. A quotient
		// that does not fit it is NULL. The quotient is then cast to the result type (HALF_UP).
		int input_scale = DecimalType::GetScale(input_type);
		int quotient_scale = MaxValue(6, input_scale + 21);
		int quotient_precision = sum_width - input_scale + quotient_scale;
		if (quotient_precision > 38) {
			quotient_scale = MaxValue(38 - (sum_width - input_scale), 6);
			quotient_precision = 38;
		}
		hugeint_t quotient;
		hugeint_t result;
		if (!DivideRounded(sum, state.count, quotient_scale - input_scale, quotient) ||
		    !FitsWidth(quotient, uint8_t(quotient_precision)) ||
		    !Rescale(quotient, quotient_scale, DecimalType::GetScale(result_type), result) ||
		    !FitsWidth(result, DecimalType::GetWidth(result_type))) {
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
	    IS_SUM, typename std::conditional<EXACT, DecimalExactSumState, DecimalSumState>::type,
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
	    function.GetArguments()[0].id() != LogicalTypeId::DECIMAL) {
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
	function.SetName(Identifier(name));
	function.GetArguments()[0] = decimal_type;
	function.SetReturnType(result_type);
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
}

AggregateFunction MakeDoubleSum();
AggregateFunction MakeDoubleAvg();

//! sum / avg of a string or an untyped NULL: Spark casts the argument to DOUBLE
template <bool IS_SUM>
unique_ptr<FunctionData> BindCastToDouble(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	// Spark's implicit cast: a string that is not a number is NULL (non-ANSI); under ANSI it is an error
	bool try_cast = !SparkAnsiEnabled(input.GetClientContext());
	input.GetArguments()[0] = BoundCastExpression::AddCastToType(
	    input.GetClientContext(), std::move(input.GetArguments()[0]), LogicalType::DOUBLE, try_cast);
	function.ReplaceImplementation(IS_SUM ? MakeDoubleSum() : MakeDoubleAvg());
	function.SetName(Identifier(IS_SUM ? "spark_sum" : "spark_avg"));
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
unique_ptr<FunctionData> BindDoubleParams(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &context = input.GetClientContext();
	bool try_cast = !SparkAnsiEnabled(context);
	vector<LogicalType> types;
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
		arg = BoundCastExpression::AddCastToType(context, std::move(arg), LogicalType::DOUBLE, try_cast && is_string);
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

} // namespace

//! DuckDB re-binds an exported aggregate state (ROLLUP / CUBE cascades, aggregate pushdown below joins) by looking the
//! aggregate up by name in system.main, so the Spark aggregates are also registered there. The names are internal
//! (`spark_sum` / `spark_avg`); the default dialect has no use for them.
static void RegisterInMain(ExtensionLoader &loader, const AggregateFunctionSet &set) {
	loader.UseDefaultSchema(Identifier(DEFAULT_SCHEMA));
	loader.RegisterFunction(set);
	loader.UseDefaultSchema(Identifier(SPARK_SCHEMA));
}

void SparkUngroupedDecimalAggregate(BoundAggregateFunction &function, bool ansi) {
	UngroupedDecimalImpl(function, ansi);
}

void RegisterSparkAggregates(ExtensionLoader &loader) {
	AggregateFunctionSet sum {Identifier("spark_sum")};
	sum.AddFunction(DecimalWildcard(BindDecimal<true>));
	sum.AddFunction(IntegerSum<int16_t>(LogicalType::SMALLINT));
	sum.AddFunction(IntegerSum<int32_t>(LogicalType::INTEGER));
	sum.AddFunction(IntegerSum<int64_t>(LogicalType::BIGINT));
	sum.AddFunction(IntegerSum<hugeint_t>(LogicalType::HUGEINT));
	sum.AddFunction(MakeDoubleSum());
	{
		auto timestamp_sum = AggregateFunction::UnaryAggregate<DoubleSumState, timestamp_t, double, DoubleSumOperation>(
		    LogicalType::TIMESTAMP, LogicalType::DOUBLE);
		timestamp_sum.GetSignature().GetParameter(0).SetName("arg");
		sum.AddFunction(timestamp_sum);
	}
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
		avg.AddFunction(DoubleAvg<timestamp_t>(LogicalType::TIMESTAMP));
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

	for (auto name : {"var_pop", "stddev_pop", "regr_avgx", "regr_avgy", "regr_slope", "regr_intercept", "regr_r2",
	                  "regr_sxx", "regr_syy", "regr_sxy", "covar_pop"}) {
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
}

} // namespace duckdb
