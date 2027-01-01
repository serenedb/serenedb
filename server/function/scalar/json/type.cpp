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

ScalarFunctionSet JSONFunctions::GetTypeFunction() {
  return JSONPathFunctions<JSONPathOutput::TYPE>(
    "json_type", LogicalType::VARCHAR, UnaryTypeFunction);
}

}  // namespace duckdb
