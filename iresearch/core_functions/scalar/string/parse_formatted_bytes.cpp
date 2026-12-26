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

#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/function/scalar_function.hpp"

namespace duckdb {

static void ParseFormattedBytesFunction(DataChunk& args, ExpressionState& state,
                                        Vector& result) {
  const auto& arg0 = args.data[0];
  UnaryExecutor::Execute<string_t, idx_t>(
    arg0, result, [&](const string_t& str) {
      // Invalid input exceptions thrown from ParseFormattedBytes won't be
      // handled but will be thrown as is
      return StringUtil::ParseFormattedBytes(str.GetString());
    });
}

ScalarFunction ParseFormattedBytesFun::GetFunction() {
  ScalarFunction function({}, LogicalType::UBIGINT,
                          ParseFormattedBytesFunction);
  function.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  // throws if the input is not a valid formatted byte string
  function.SetFallible();
  return function;
}

}  // namespace duckdb
