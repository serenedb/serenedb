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

#include "iresearch/utils/string/url.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

struct URLEncodeOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    const auto text = input.AsView();
    auto result =
      heap.EmptyString(irs::url::EncodedSize(text, irs::url::kUnreserved));
    irs::url::Encode(text, irs::url::kUnreserved, result.GetDataWriteable());
    result.Finalize();
    return result;
  }
};

static void URLEncodeFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t, URLEncodeOperator>(
    args.data[0], result);
}

ScalarFunction UrlEncodeFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::VARCHAR, URLEncodeFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

struct URLDecodeOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    const auto text = input.AsView();
    auto result = heap.EmptyString(text.size());
    auto* begin = result.GetDataWriteable();
    const auto size =
      static_cast<uint32_t>(irs::url::Decode(text, false, begin) - begin);
    StringUtil::CheckURLDecoded({begin, size}, text);
    result.SetSizeAndFinalize(size, text.size());
    return result;
  }
};

static void URLDecodeFunction(DataChunk& args, ExpressionState& state,
                              Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t, URLDecodeOperator>(
    args.data[0], result);
}

ScalarFunction UrlDecodeFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::VARCHAR, URLDecodeFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  // throws if the decoded value is not valid UTF8
  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
