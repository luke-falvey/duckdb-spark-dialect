//===----------------------------------------------------------------------===//
// Script transforms (SELECT TRANSFORM (...) USING 'command') and session resources (ADD FILE) (spark_script.cpp)
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb.hpp"

namespace duckdb {

class ExtensionLoader;

void RegisterSparkScript(ExtensionLoader &loader);

} // namespace duckdb
