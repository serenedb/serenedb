////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <type_traits>

#include "iresearch/utils/bits/digits.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

template<int DIGIT_BITS, bool UPPER>
struct DigitsOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, StringHeap& heap) {
    if constexpr (std::is_integral_v<INPUT_TYPE>) {
      const uint64_t bits = std::make_unsigned_t<INPUT_TYPE>(input);
      return heap.AddString(irs::DigitsText<DIGIT_BITS, UPPER>{bits}.View());
    } else {
      const auto bits = static_cast<unsigned __int128>(input.ToUint128());
      return heap.AddString(irs::DigitsText<DIGIT_BITS, UPPER>{bits}.View());
    }
  }
};

template<typename T, int DIGIT_BITS, bool UPPER = false>
void DigitsFunction(DataChunk& args, ExpressionState&, Vector& result) {
  UnaryExecutor::ExecuteString<T, string_t, DigitsOperator<DIGIT_BITS, UPPER>>(
    args.data[0], result);
}

}  // namespace duckdb
