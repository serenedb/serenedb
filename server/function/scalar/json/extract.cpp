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

template<JSONPathOutput OUTPUT>
static ScalarFunctionSet GetExtractFunctions(const char* name,
                                             const LogicalType& value) {
  ScalarFunctionSet set(name);
  AddJSONIndex<OUTPUT>(set, LogicalType::VARCHAR, value, true);
  AddJSONPath<OUTPUT>(set, LogicalType::VARCHAR, value);
  AddJSONPaths<OUTPUT>(set, LogicalType::VARCHAR, value);
  AddJSONPaths<OUTPUT>(set, LogicalType::JSON(), value);
  return set;
}

ScalarFunctionSet JSONFunctions::GetExtractFunction() {
  return GetExtractFunctions<JSONPathOutput::JSON>("json_extract",
                                                   LogicalType::JSON());
}

ScalarFunctionSet JSONFunctions::GetExtractStringFunction() {
  return GetExtractFunctions<JSONPathOutput::TEXT>("json_extract_string",
                                                   LogicalType::VARCHAR);
}

}  // namespace duckdb
