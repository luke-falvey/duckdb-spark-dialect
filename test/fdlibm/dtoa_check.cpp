// Checks jdk_floating_decimal.hpp against Java 17's Double.toString / Float.toString (dtoa_reference.txt on stdin),
// built by test/test_fdlibm.py with the extension's flags.
#include "jdk_floating_decimal.hpp"

#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <string>

int main() {
	char kind[4], text[64];
	uint64_t bits;
	long rows = 0, failures = 0;
	while (scanf("%3s %" SCNx64 " %63s", kind, &bits, text) == 3) {
		rows++;
		double value;
		memcpy(&value, &bits, sizeof(value));
		auto got = duckdb::jdk::JavaDoubleToString(value, kind[0] == 'f');
		if (got != text && failures++ < 10) {
			printf("%s %016" PRIx64 ": got %s, Java %s\n", kind, bits, got.c_str(), text);
		}
	}
	printf("rows=%ld failures=%ld\n", rows, failures);
	return rows > 0 && failures == 0 ? 0 : 1;
}
