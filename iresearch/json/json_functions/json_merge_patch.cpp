////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/json/json_merge.hpp"

namespace duckdb {

ScalarFunctionSet JSONFunctions::GetMergePatchFunction() {
  ScalarFunction fun("json_merge_patch", {}, LogicalType::JSON(),
                     JSONMergeFunction<false>, nullptr, nullptr,
                     JSONFunctionLocalState::Init);
  fun.GetSignature()
    .AddParameter("json1", LogicalType::JSON())
    .AddParameter("json2", LogicalType::JSON());
  fun.GetSignature().AddArgs("args", LogicalType::JSON());
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);

  return ScalarFunctionSet(fun);
}

}  // namespace duckdb
