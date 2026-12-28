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

static void ValidFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  const auto& inputs = args.data[0];
  JSONParseError error;
  UnaryExecutor::Execute<string_t, bool>(inputs, result, [&](string_t input) {
    return lstate.parser.IsValid(input.GetData(), input.GetSize(), error);
  });
}

static void GetValidFunctionInternal(ScalarFunctionSet& set,
                                     const LogicalType& input_type) {
  ScalarFunction fun("json_valid", {}, LogicalType::BOOLEAN, ValidFunction,
                     nullptr, nullptr, JSONFunctionLocalState::Init);
  fun.GetSignature().AddParameter("json", input_type);
  set.AddFunction(fun);
}

ScalarFunctionSet JSONFunctions::GetValidFunction() {
  ScalarFunctionSet set("json_valid");
  GetValidFunctionInternal(set, LogicalType::VARCHAR);
  GetValidFunctionInternal(set, LogicalType::JSON());

  return set;
}

}  // namespace duckdb
