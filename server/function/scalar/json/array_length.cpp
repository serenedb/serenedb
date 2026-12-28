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

static void UnaryArrayLengthFunction(DataChunk& args, ExpressionState& state,
                                     Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  UnaryExecutor::Execute<string_t, uint64_t>(
    args.data[0], result, [&](string_t input) -> std::optional<uint64_t> {
      const auto data = input.GetData();
      const auto size = input.GetSize();
      const idx_t root = JsonContainerStart(data, size);
      optional_idx root_size;
      if (root < size && lstate.parser.IsPlain(data, size, root_size)) {
        if (data[root] != '[') {
          return 0;
        }
        return root_size.IsValid() ? root_size.GetIndex()
                                   : JsonArrayLength(data + root, size - root);
      }
      const auto& document =
        JSONCommon::ReadBorrowedDocument(lstate.parser, input);
      return document.type == JSONValueType::ARRAY
               ? static_cast<uint64_t>(document.size)
               : 0;
    });
}

static void BinaryArrayLengthFunction(DataChunk& args, ExpressionState& state,
                                      Vector& result) {
  JSONExecutors::ExecutePath<JSONPathOutput::LENGTH>(args, state, result);
}

static void ManyArrayLengthFunction(DataChunk& args, ExpressionState& state,
                                    Vector& result) {
  JSONExecutors::ExecutePaths<JSONPathOutput::LENGTH>(args, state, result);
}

static void GetArrayLengthFunctionsInternal(ScalarFunctionSet& set,
                                            const LogicalType& input_type) {
  ScalarFunction unary_fun({}, LogicalType::UBIGINT, UnaryArrayLengthFunction,
                           nullptr, nullptr, JSONFunctionLocalState::Init);
  unary_fun.GetSignature().AddParameter("json", input_type);
  set.AddFunction(unary_fun);
  ScalarFunction path_fun({}, LogicalType::UBIGINT, BinaryArrayLengthFunction,
                          JSONReadFunctionData::Bind, nullptr,
                          JSONFunctionLocalState::Init);
  path_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::VARCHAR);
  set.AddFunction(path_fun);
  ScalarFunction many_fun(
    {}, LogicalType::LIST(LogicalType::UBIGINT), ManyArrayLengthFunction,
    JSONReadManyFunctionData::Bind, nullptr, JSONFunctionLocalState::Init);
  many_fun.GetSignature()
    .AddParameter("json", input_type)
    .AddParameter("path", LogicalType::LIST(LogicalType::VARCHAR));
  set.AddFunction(many_fun);
}

ScalarFunctionSet JSONFunctions::GetArrayLengthFunction() {
  ScalarFunctionSet set("json_array_length");
  GetArrayLengthFunctionsInternal(set, LogicalType::VARCHAR);
  GetArrayLengthFunctionsInternal(set, LogicalType::JSON());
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
