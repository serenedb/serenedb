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

#include "server/function/scalar/json/executors.hpp"

namespace duckdb {

template<JSONPathOutput OUTPUT>
static ScalarFunctionSet GetExtractFunctions(const char* name,
                                             const LogicalType& value) {
  ScalarFunctionSet set(name);
  const auto add = [&](const char* parameter, const LogicalType& input,
                       const LogicalType& path, const LogicalType& result,
                       scalar_function_t function,
                       bind_scalar_function_t bind) {
    ScalarFunction fun({}, result, std::move(function), bind, nullptr,
                       JSONFunctionLocalState::Init);
    fun.GetSignature()
      .AddParameter("json", input)
      .AddParameter(parameter, path);
    fun.SetFallible();
    set.AddFunction(std::move(fun));
  };
  const auto one = JSONExecutors::ExecutePath<OUTPUT>;
  const auto many = JSONExecutors::ExecutePaths<OUTPUT>;
  add("index", LogicalType::VARCHAR, LogicalType::BIGINT, value, one,
      JSONReadFunctionData::Bind);
  add("path", LogicalType::VARCHAR, LogicalType::VARCHAR, value, one,
      JSONReadFunctionData::Bind);
  for (const auto& input :
       {LogicalType(LogicalType::VARCHAR), LogicalType::JSON()}) {
    add("path", input, LogicalType::LIST(LogicalType::VARCHAR),
        LogicalType::LIST(value), many, JSONReadManyFunctionData::Bind);
  }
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
