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

#include "iresearch/utils/json/ranges.hpp"
#include "server/function/scalar/json/executors.hpp"

namespace duckdb {

static void UnaryTypeFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  UnaryExecutor::Execute<string_t, string_t>(
    args.data[0], result, [&](string_t input) -> std::optional<string_t> {
      const auto data = input.GetData();
      const auto size = input.GetSize();
      const idx_t root = JsonContainerStart(data, size);
      if (root < size && lstate.parser.IsPlain(data, size)) {
        return string_t(data[root] == '{' ? JSONCommon::TYPE_STRING_OBJECT
                                          : JSONCommon::TYPE_STRING_ARRAY);
      }
      return JSONCommon::ValTypeToStringT(
        JSONCommon::ReadBorrowedDocument(lstate.parser, input));
    });
}

static void BinaryTypeFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  JSONExecutors::ExecutePath<JSONPathOutput::TYPE>(args, state, result);
}

static void ManyTypeFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  JSONExecutors::ExecutePaths<JSONPathOutput::TYPE>(args, state, result);
}

static void GetTypeFunctionsInternal(ScalarFunctionSet& set,
                                     const LogicalType& input_type) {
  ScalarFunction unary_fun({}, LogicalType::VARCHAR, UnaryTypeFunction, nullptr,
                           nullptr, JSONFunctionLocalState::Init);
  unary_fun.GetSignature().AddParameter("json", input_type);
  set.AddFunction(unary_fun);
  ScalarFunction path_fun({}, LogicalType::VARCHAR, BinaryTypeFunction,
                          JSONReadFunctionData::Bind, nullptr,
                          JSONFunctionLocalState::Init);
  path_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::VARCHAR);
  set.AddFunction(path_fun);
  ScalarFunction many_fun({}, LogicalType::LIST(LogicalType::VARCHAR),
                          ManyTypeFunction, JSONReadManyFunctionData::Bind,
                          nullptr, JSONFunctionLocalState::Init);
  many_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::LIST(LogicalType::VARCHAR));
  set.AddFunction(many_fun);
}

ScalarFunctionSet JSONFunctions::GetTypeFunction() {
  ScalarFunctionSet set("json_type");
  GetTypeFunctionsInternal(set, LogicalType::VARCHAR);
  GetTypeFunctionsInternal(set, LogicalType::JSON());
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
