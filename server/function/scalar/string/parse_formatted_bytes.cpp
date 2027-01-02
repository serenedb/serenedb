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

#include "iresearch/utils/string/util.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

static void ParseFormattedBytesFunction(DataChunk& args, ExpressionState& state,
                                        Vector& result) {
  UnaryExecutor::Execute<string_t, idx_t>(
    args.data[0], result, [](const string_t& str) {
      return StringUtil::ParseFormattedBytes(str.AsView());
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
