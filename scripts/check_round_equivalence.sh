#!/usr/bin/env bash
# Bit-for-bit check of round / bround's fast path against the exact Java-digits path (src/include/spark_round.hpp).
# Usage: scripts/check_round_equivalence.sh [millions]   (default 4; no DuckDB build needed)
set -euo pipefail
cd "$(dirname "$0")/.."
out="$(mktemp -d)/round_equivalence"
"${CXX:-g++}" -O2 -std=c++17 -pthread -Isrc/include test/round/round_equivalence.cpp -o "$out"
"$out" "${1:-4}"
