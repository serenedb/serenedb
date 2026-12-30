////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/function/scalar/json/path_functions.hpp"

namespace duckdb {

ScalarFunctionSet JSONFunctions::GetKeysFunction() {
  return JSONPathFunctions<JSONPathOutput::KEYS>(
    "json_keys", LogicalType::LIST(LogicalType::VARCHAR),
    JSONExecutors::ExecuteRoot<JSONPathOutput::KEYS>);
}

}  // namespace duckdb
