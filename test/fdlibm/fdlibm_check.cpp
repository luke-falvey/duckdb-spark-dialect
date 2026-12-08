// Checks the fdlibm ports (src/include/spark_fdlibm_*.hpp) bit for bit against Java 17's java.lang.Math results in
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
	static const char *NAMES[] = {"atan", "atan2", "asin", "acos", "sinh", "cosh", "tanh", "expm1", "log1p", "hypot"};
	uint64_t x_bits, y_bits, want[10];
	long rows = 0, failures = 0;
	while (scanf("%" SCNx64 " %" SCNx64 " %" SCNx64 " %" SCNx64 " %" SCNx64 " %" SCNx64 " %" SCNx64 " %" SCNx64 " %" SCNx64
	             " %" SCNx64 " %" SCNx64 " %" SCNx64,
	             &x_bits, &y_bits, &want[0], &want[1], &want[2], &want[3], &want[4], &want[5], &want[6], &want[7], &want[8],
	             &want[9]) == 12) {
		rows++;
		double x = FromBits(x_bits), y = FromBits(y_bits);
		double got[10] = {Atan(x), Atan2(x, y), Asin(x), Acos(x), Sinh(x), Cosh(x), Tanh(x), Expm1(x), Log1p(x), Hypot(x, y)};
		for (int f = 0; f < 10; f++) {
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
