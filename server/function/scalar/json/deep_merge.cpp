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

#include "server/function/scalar/json/merge.hpp"

namespace duckdb {

ScalarFunctionSet JSONFunctions::GetDeepMergeFunction() {
  ScalarFunction fun("json_deep_merge", {}, LogicalType::JSON(),
                     JSONMergeFunction<true>, nullptr, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature()
    .AddParameter("json1", LogicalType::JSON())
    .AddParameter("json2", LogicalType::JSON());
  fun.GetSignature().AddArgs("args", LogicalType::JSON());
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetFallible();

  return ScalarFunctionSet(fun);
}

}  // namespace duckdb
