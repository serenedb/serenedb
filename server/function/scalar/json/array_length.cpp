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
#include "server/function/scalar/json/path_functions.hpp"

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

ScalarFunctionSet JSONFunctions::GetArrayLengthFunction() {
  return JSONPathFunctions<JSONPathOutput::LENGTH>(
    "json_array_length", LogicalType::UBIGINT, UnaryArrayLengthFunction);
}

}  // namespace duckdb
