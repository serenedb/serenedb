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

#include <array>
#include <bit>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/fast_reverse.hpp"
#include "server/function/scalar/string/functions.hpp"

namespace duckdb {

static constexpr auto REVERSE_INLINED = [] {
  constexpr idx_t LENGTH_BYTES = sizeof(string_t) - string_t::INLINE_LENGTH;
  std::array<irs::simd::U8x16, string_t::INLINE_LENGTH + 1> order{};
  for (idx_t length = 0; length <= string_t::INLINE_LENGTH; length++) {
    for (idx_t i = 0; i < sizeof(string_t); i++) {
      order[length][i] = i < LENGTH_BYTES ? i
                         : i < LENGTH_BYTES + length
                           ? 2 * LENGTH_BYTES + length - 1 - i
                           : 0xFF;
    }
  }
  return order;
}();

IRS_NO_INLINE static string_t Reverse(const string_t& input, StringHeap& heap) {
  auto target = heap.EmptyString(input.GetSize());
  FastReverse::Reverse(input.GetData(), input.GetSize(),
                       target.GetDataWriteable());
  target.Finalize();
  return target;
}

struct ReverseOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    if (input.IsInlined()) {
      const auto text = std::bit_cast<irs::simd::U8x16>(input);
      if (!irs::simd::AnyHighBit(text)) {
        return std::bit_cast<string_t>(
          irs::simd::Lookup16(text, REVERSE_INLINED[input.GetSize()]));
      }
    }
    return Reverse(input, heap);
  }
};

static void ReverseFunction(DataChunk& args, ExpressionState& state,
                            Vector& result) {
  UnaryExecutor::ExecuteString<string_t, string_t, ReverseOperator>(
    args.data[0], result);
}

ScalarFunction ReverseFun::GetFunction() {
  ScalarFunction fun("reverse", {}, LogicalType::VARCHAR, ReverseFunction);
  fun.GetSignature().AddParameter("string", LogicalType::VARCHAR);
  return fun;
}

}  // namespace duckdb
