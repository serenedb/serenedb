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

template<bool DEEP>
static ScalarFunction MergeFunction(const char* name) {
  ScalarFunction fun(name, {}, LogicalType::JSON(), JSONMergeFunction<DEEP>,
                     nullptr, nullptr, JSONFunctionLocalState::InitForEdit);
  fun.GetSignature()
    .AddParameter("json1", LogicalType::JSON())
    .AddParameter("json2", LogicalType::JSON());
  fun.GetSignature().AddArgs("args", LogicalType::JSON());
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

ScalarFunctionSet JSONFunctions::GetMergePatchFunction() {
  return ScalarFunctionSet(MergeFunction<false>("json_merge_patch"));
}

ScalarFunctionSet JSONFunctions::GetDeepMergeFunction() {
  auto fun = MergeFunction<true>("json_deep_merge");
  fun.SetFallible();
  return ScalarFunctionSet(fun);
}

}  // namespace duckdb
