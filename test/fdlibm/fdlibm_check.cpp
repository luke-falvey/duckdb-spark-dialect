// Checks the fdlibm ports (src/include/spark_fdlibm_*.hpp) bit for bit against Java 17's Math / StrictMath results in
// fdlibm_reference.txt (stdin). Built by test/test_fdlibm.py with the extension's flags (-O3 -march=x86-64-v3), where a
// floating-point contraction (FMA) would move results by an ulp.
#include "spark_fdlibm_math.hpp"

#include <cinttypes>
#include <cmath>
#include <cstdio>
#include <cstring>

using namespace duckdb::fdlibm;

static bool Same(double got, uint64_t want) {
	uint64_t bits;
	memcpy(&bits, &got, sizeof(bits));
	return bits == want || (std::isnan(got) && std::isnan(FromBits(want)));
}

int main() {
	static const char *NAMES[] = {"atan", "atan2", "asin", "acos", "sinh", "cosh", "tanh", "expm1", "log1p", "hypot", "exp", "log", "log10", "pow"};
	uint64_t x_bits, y_bits, want[14];
	long rows = 0, failures = 0;
	auto read = [&]() {
		if (scanf("%" SCNx64 " %" SCNx64, &x_bits, &y_bits) != 2) {
			return false;
		}
		for (auto &w : want) {
			if (scanf("%" SCNx64, &w) != 1) {
				return false;
			}
		}
		return true;
	};
	while (read()) {
		rows++;
		double x = FromBits(x_bits), y = FromBits(y_bits);
		double got[14] = {Atan(x),     Atan2(x, y), Asin(x), Acos(x),  Sinh(x), Cosh(x),    Tanh(x),
		                  Expm1(x),    Log1p(x),    Hypot(x, y), Exp(x), Log(x), Log10(x), Pow(x, y)};
		for (int f = 0; f < 14; f++) {
			if (!Same(got[f], want[f])) {
				if (failures++ < 10) {
					printf("%s(%016" PRIx64 ", %016" PRIx64 "): got %.17g, Java %.17g\n", NAMES[f], x_bits, y_bits, got[f],
					       FromBits(want[f]));
				}
			}
		}
	}
	printf("rows=%ld failures=%ld\n", rows, failures);
	return rows > 0 && failures == 0 ? 0 : 1;
}
