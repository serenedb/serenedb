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

#include "iresearch/utils/json/path.hpp"
#include "server/function/scalar/json/functions.hpp"

namespace duckdb {

static void StripNullsFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& lstate = JSONFunctionLocalState::ResetAndGet(state);
  lstate.parser.SetFlags(JSONCommon::READ_FLAG | JSONReadFlags::NUMBER_AS_RAW |
                         JSONReadFlags::INF_AND_NAN_AS_RAW);
  const auto strip = [&](string_t input, bool in_arrays) {
    const auto& root = JSONCommon::ReadBorrowedDocument(lstate.parser, input);
    return JSONCommon::WriteTo(result, input.GetSize(), lstate.writer, [&] {
      lstate.writer.ValueWithoutNulls(root, in_arrays);
    });
  };
  if (args.ColumnCount() == 1) {
    UnaryExecutor::Execute<string_t, string_t>(
      args.data[0], result,
      [&](string_t input) { return strip(input, false); });
  } else {
    BinaryExecutor::Execute<string_t, bool, string_t>(
      args.data[0], args.data[1], result, args.size(), strip);
  }
}

ScalarFunctionSet JSONFunctions::GetStripNullsFunction() {
  ScalarFunctionSet set("json_strip_nulls");
  for (const bool in_arrays : {false, true}) {
    ScalarFunction fun("json_strip_nulls", {}, LogicalType::JSON(),
                       StripNullsFunction, nullptr, nullptr,
                       JSONFunctionLocalState::Init);
    fun.GetSignature().AddParameter("target", LogicalType::JSON());
    if (in_arrays) {
      fun.GetSignature().AddParameter("strip_in_arrays", LogicalType::BOOLEAN);
    }
    set.AddFunction(fun);
  }
  return set;
}

}  // namespace duckdb
