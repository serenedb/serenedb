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

static void UnaryJSONKeysFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  JSONExecutors::ExecuteRoot<JSONPathOutput::KEYS>(args, state, result);
}

static void BinaryJSONKeysFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  JSONExecutors::ExecutePath<JSONPathOutput::KEYS>(args, state, result);
}

static void ManyJSONKeysFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  JSONExecutors::ExecutePaths<JSONPathOutput::KEYS>(args, state, result);
}

static void GetJSONKeysFunctionsInternal(ScalarFunctionSet& set,
                                         const LogicalType& input_type) {
  ScalarFunction unary_fun({}, LogicalType::LIST(LogicalType::VARCHAR),
                           UnaryJSONKeysFunction, nullptr, nullptr,
                           JSONFunctionLocalState::Init);
  unary_fun.GetSignature().AddParameter("json", input_type);
  set.AddFunction(unary_fun);
  ScalarFunction path_fun({}, LogicalType::LIST(LogicalType::VARCHAR),
                          BinaryJSONKeysFunction, JSONReadFunctionData::Bind,
                          nullptr, JSONFunctionLocalState::Init);
  path_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::VARCHAR);
  set.AddFunction(path_fun);
  ScalarFunction many_fun(
    {}, LogicalType::LIST(LogicalType::LIST(LogicalType::VARCHAR)),
    ManyJSONKeysFunction, JSONReadManyFunctionData::Bind, nullptr,
    JSONFunctionLocalState::Init);
  many_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::LIST(LogicalType::VARCHAR));
  set.AddFunction(many_fun);
}

ScalarFunctionSet JSONFunctions::GetKeysFunction() {
  ScalarFunctionSet set("json_keys");
  GetJSONKeysFunctionsInternal(set, LogicalType::VARCHAR);
  GetJSONKeysFunctionsInternal(set, LogicalType::JSON());
  set.ApplyToFunctions([](ScalarFunction& func) {
    const auto& sig = func.GetSignature();
    if (sig.GetParameterCount() == 1 &&
        sig.GetParameter(0).GetType().IsJSONType()) {
      return;
    }
    func.SetFallible();
  });
  return set;
}

}  // namespace duckdb
