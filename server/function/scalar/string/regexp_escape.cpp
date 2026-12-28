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

#include "re2/re2.h"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {
namespace {

struct EscapeOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    auto escaped_pattern = RE2::QuoteMeta(input.AsView());
    return heap.AddString(escaped_pattern);
  }
};

void RegexpEscapeFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t, EscapeOperator>(args.data[0],
                                                                   result);
}

}  // namespace

ScalarFunction RegexpEscapeFun::GetFunction() {
  ScalarFunction fun("regexp_escape", {}, LogicalType::VARCHAR,
                     RegexpEscapeFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
