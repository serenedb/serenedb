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

#include "server/function/scalar/string/fast_reverse.hpp"

#include <cstring>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/icu/utf8_grapheme.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {
namespace {

template<typename Lane>
void ReverseLanes(const char* input, idx_t size, char* output) {
  D_ASSERT(size >= sizeof(Lane));
  const auto reverse = [&](idx_t at) {
    const auto lane = irs::simd::Load<Lane>(input + at);
    irs::simd::Store(output + size - at - sizeof(Lane),
                     [&]<size_t... I>(std::index_sequence<I...>) {
                       return __builtin_shufflevector(
                         lane, lane, (sizeof(Lane) - 1 - I)...);
                     }(std::make_index_sequence<sizeof(Lane)>{}));
  };
  for (idx_t at = 0; at + sizeof(Lane) < size; at += sizeof(Lane)) {
    reverse(at);
  }
  reverse(size - sizeof(Lane));
}

}  // namespace

void FastReverse::Reverse(const char* input, idx_t size, char* output) {
  if (irs::utf8_utils::IsAscii(input, size)) {
    if (size >= sizeof(irs::simd::U8x32)) {
      ReverseLanes<irs::simd::U8x32>(input, size, output);
    } else if (size >= sizeof(irs::simd::U8x16)) {
      ReverseLanes<irs::simd::U8x16>(input, size, output);
    } else {
      ReverseLanes<irs::simd::U8x8>(input, size, output);
    }
    return;
  }
  irs::utf8_utils::ForEachGrapheme(input, size, [&](size_t begin, size_t end) {
    if (end - begin == 1) {
      output[size - end] = input[begin];
    } else {
      memcpy(output + size - end, input + begin, end - begin);
    }
  });
}

}  // namespace duckdb
