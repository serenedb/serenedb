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

#pragma once

#include <utility>

#include "server/function/scalar/json/executors.hpp"

namespace duckdb {

inline void AddJSONPathFunction(ScalarFunctionSet& set,
                                const LogicalType& input, const char* parameter,
                                const LogicalType& path,
                                const LogicalType& result,
                                scalar_function_t function,
                                bind_scalar_function_t bind, bool fallible) {
  ScalarFunction fun({}, result, std::move(function), bind, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature().AddParameter("json", input);
  if (parameter) {
    fun.GetSignature().AddParameter(parameter, path);
  }
  if (fallible) {
    fun.SetFallible();
  }
  set.AddFunction(std::move(fun));
}

template<JSONPathOutput OUTPUT>
void AddJSONPath(ScalarFunctionSet& set, const LogicalType& input,
                 const LogicalType& value) {
  AddJSONPathFunction(set, input, "path", LogicalType::VARCHAR, value,
                      JSONExecutors::ExecutePath<OUTPUT>,
                      JSONReadFunctionData::Bind, true);
}

template<JSONPathOutput OUTPUT>
void AddJSONPaths(ScalarFunctionSet& set, const LogicalType& input,
                  const LogicalType& value) {
  AddJSONPathFunction(
    set, input, "path", LogicalType::LIST(LogicalType::VARCHAR),
    LogicalType::LIST(value), JSONExecutors::ExecutePaths<OUTPUT>,
    JSONReadManyFunctionData::Bind, true);
}

template<JSONPathOutput OUTPUT>
void AddJSONIndex(ScalarFunctionSet& set, const LogicalType& input,
                  const LogicalType& value, bool fallible) {
  AddJSONPathFunction(set, input, "index", LogicalType::BIGINT, value,
                      JSONExecutors::ExecutePath<OUTPUT>,
                      JSONReadFunctionData::Bind, fallible);
}

template<JSONPathOutput OUTPUT>
ScalarFunctionSet JSONPathFunctions(const char* name, const LogicalType& value,
                                    const scalar_function_t& root = nullptr) {
  ScalarFunctionSet set(name);
  for (const auto& input :
       {LogicalType(LogicalType::VARCHAR), LogicalType::JSON()}) {
    if (root) {
      AddJSONPathFunction(set, input, nullptr, {}, value, root, nullptr,
                          !input.IsJSONType());
    }
    AddJSONPath<OUTPUT>(set, input, value);
    AddJSONPaths<OUTPUT>(set, input, value);
  }
  return set;
}

}  // namespace duckdb
