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

#include <string.h>

#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

namespace {

template<int32_t EMPTY>
void CodepointFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::Execute<string_t, int32_t>(
    args.data[0], result, [](const string_t& input) {
      uint32_t codepoint;
      const auto size = input.GetSize();
      return size != 0 && irs::utf8_utils::DecodeWellFormed(
                            input.GetData(), size, codepoint) != 0
               ? static_cast<int32_t>(codepoint)
               : EMPTY;
    });
}

ScalarFunction MakeCodepointFunction(scalar_function_t function) {
  ScalarFunction result({}, LogicalType::INTEGER, std::move(function));
  result.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return result;
}

}  // namespace

ScalarFunction UnicodeFun::GetFunction() {
  return MakeCodepointFunction(CodepointFunction<-1>);
}

ScalarFunction ASCIIFun::GetFunction() {
  return MakeCodepointFunction(CodepointFunction<0>);
}

}  // namespace duckdb
