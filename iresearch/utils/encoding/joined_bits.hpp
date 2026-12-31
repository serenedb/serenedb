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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"

namespace irs::encoding {

inline constexpr unsigned kMostJoinedBits = 56;

template<typename W>
IRS_FORCE_INLINE size_t JoinPairs(const W* values, const W* widths,
                                  size_t count, auto* joined,
                                  auto* joined_widths) noexcept {
  using Pair = std::remove_pointer_t<decltype(joined)>;
  static_assert(sizeof(Pair) == 2 * sizeof(W));
  constexpr unsigned kHalf = 8 * sizeof(W);
  constexpr auto kLow = static_cast<Pair>(~Pair{0} >> kHalf);
  const size_t pairs = count / 2;
  for (size_t i = 0; i != pairs; ++i) {
    Pair value;
    Pair width;
    std::memcpy(&value, values + 2 * i, sizeof(value));
    std::memcpy(&width, widths + 2 * i, sizeof(width));
    joined[i] = (value & kLow) | (value >> kHalf) << (width & kLow);
    joined_widths[i] = (width & kLow) + (width >> kHalf);
  }
  if (count % 2 != 0) {
    joined[pairs] = values[count - 1];
    joined_widths[pairs] = widths[count - 1];
  }
  return pairs + count % 2;
}

template<size_t kMost, typename W>
void PutJoined(BitSink& sink, const W* values, const W* widths, size_t count,
               unsigned widest) noexcept {
  if constexpr (sizeof(W) == sizeof(uint16_t)) {
    uint32_t pairs[kMost / 2 + 1];
    uint32_t pair_widths[kMost / 2 + 1];
    const size_t size = JoinPairs(values, widths, count, pairs, pair_widths);
    PutJoined<kMost / 2 + 1>(sink, pairs, pair_widths, size, 2 * widest);
  } else {
    static_assert(sizeof(W) == sizeof(uint32_t));
    if (2 * widest > kMostJoinedBits) {
      for (size_t i = 0; i != count; ++i) {
        sink.Put(values[i], static_cast<unsigned>(widths[i]));
      }
      return;
    }
    uint64_t pairs[kMost / 2 + 1];
    uint64_t pair_widths[kMost / 2 + 1];
    const size_t size = JoinPairs(values, widths, count, pairs, pair_widths);
    for (size_t i = 0; i != size; ++i) {
      sink.Put(pairs[i], static_cast<unsigned>(pair_widths[i]));
    }
  }
}

}  // namespace irs::encoding
