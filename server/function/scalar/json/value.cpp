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

ScalarFunctionSet JSONFunctions::GetValueFunction() {
  // The value function is just like the extract function but returns NULL if
  // the JSON is not a scalar value
  auto set = JSONPathFunctions<JSONPathOutput::SCALAR>("json_value",
                                                       LogicalType::VARCHAR);
  AddJSONIndex<JSONPathOutput::SCALAR>(set, LogicalType::VARCHAR,
                                       LogicalType::VARCHAR, true);
  AddJSONIndex<JSONPathOutput::SCALAR>(set, LogicalType::JSON(),
                                       LogicalType::VARCHAR, false);
  return set;
}

}  // namespace duckdb
