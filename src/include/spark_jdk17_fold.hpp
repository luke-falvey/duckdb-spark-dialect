#pragma once

#include <algorithm>
#include <cstdint>
#include <iterator>

namespace duckdb {

inline int32_t SparkJdk17Fold(int32_t cp) {
	struct Range {
		int32_t first, last, step, delta;
	};
	static constexpr Range ranges[] = {
#include "spark_jdk17_fold.inc"
	};
	auto it = std::lower_bound(std::begin(ranges), std::end(ranges), cp,
	                           [](const Range &range, int32_t key) { return range.last < key; });
	return it != std::end(ranges) && cp >= it->first && (cp - it->first) % it->step == 0 ? cp + it->delta : cp;
}

} // namespace duckdb
