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

static void ValueFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  JSONExecutors::ExecutePath<JSONPathOutput::SCALAR>(args, state, result);
}

static void ValueManyFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  JSONExecutors::ExecutePaths<JSONPathOutput::SCALAR>(args, state, result);
}

static void GetValueFunctionsInternal(ScalarFunctionSet& set,
                                      const LogicalType& input_type) {
  ScalarFunction index_fun({}, LogicalType::VARCHAR, ValueFunction,
                           JSONReadFunctionData::Bind, nullptr,
                           JSONFunctionLocalState::Init);
  index_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("index", LogicalType::BIGINT);
  set.AddFunction(index_fun);
  ScalarFunction path_fun({}, LogicalType::VARCHAR, ValueFunction,
                          JSONReadFunctionData::Bind, nullptr,
                          JSONFunctionLocalState::Init);
  path_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::VARCHAR);
  set.AddFunction(path_fun);
  ScalarFunction many_fun({}, LogicalType::LIST(LogicalType::VARCHAR),
                          ValueManyFunction, JSONReadManyFunctionData::Bind,
                          nullptr, JSONFunctionLocalState::Init);
  many_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::LIST(LogicalType::VARCHAR));
  set.AddFunction(many_fun);
}

ScalarFunctionSet JSONFunctions::GetValueFunction() {
  // The value function is just like the extract function but returns NULL if
  // the JSON is not a scalar value
  ScalarFunctionSet set("json_value");
  GetValueFunctionsInternal(set, LogicalType::VARCHAR);
  GetValueFunctionsInternal(set, LogicalType::JSON());
  set.ApplyToFunctions([](ScalarFunction& func) {
    const auto& sig = func.GetSignature();
    if (sig.GetParameter(0).GetType().IsJSONType() &&
        sig.GetParameter(1).GetType().IsNumeric()) {
      return;
    }
    func.SetFallible();
  });
  return set;
}

}  // namespace duckdb
