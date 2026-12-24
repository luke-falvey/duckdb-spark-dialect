// c++ -Isrc/include test/jdk17_fold_check.cpp -o build/jdk17_fold_check
// build/jdk17_fold_check | "$JAVA17_HOME/bin/java" scripts/GenJdk17Fold.java --verify
#include "spark_jdk17_fold.hpp"
#include <cstdio>

int main() {
	for (int32_t cp = 0; cp <= 0x10FFFF; cp++) {
		auto folded = duckdb::SparkJdk17Fold(cp);
		for (int shift = 24; shift >= 0; shift -= 8) {
			std::putchar((folded >> shift) & 0xFF);
		}
	}
	return std::ferror(stdout) != 0;
}
