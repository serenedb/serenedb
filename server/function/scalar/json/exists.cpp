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

static void BinaryExistsFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  JSONExecutors::ExecutePath<JSONPathOutput::EXISTS>(args, state, result);
}

static void ManyExistsFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  JSONExecutors::ExecutePaths<JSONPathOutput::EXISTS>(args, state, result);
}

static void GetExistsFunctionsInternal(ScalarFunctionSet& set,
                                       const LogicalType& input_type) {
  ScalarFunction single_fun({}, LogicalType::BOOLEAN, BinaryExistsFunction,
                            JSONReadFunctionData::Bind, nullptr,
                            JSONFunctionLocalState::Init);
  single_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::VARCHAR);
  set.AddFunction(single_fun);
  ScalarFunction many_fun({}, LogicalType::LIST(LogicalType::BOOLEAN),
                          ManyExistsFunction, JSONReadManyFunctionData::Bind,
                          nullptr, JSONFunctionLocalState::Init);
  many_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::LIST(LogicalType::VARCHAR));
  set.AddFunction(many_fun);
}

ScalarFunctionSet JSONFunctions::GetExistsFunction() {
  ScalarFunctionSet set("json_exists");
  GetExistsFunctionsInternal(set, LogicalType::VARCHAR);
  GetExistsFunctionsInternal(set, LogicalType::JSON());
  set.SetFallible();
  return set;
}

}  // namespace duckdb
