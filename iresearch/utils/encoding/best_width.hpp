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

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "iresearch/utils/compiler.hpp"

namespace irs::encoding {

struct PackedWidth {
  unsigned bits = 0;
  size_t outside = 0;
  double cost = 0;
};

using WidthCounts = std::array<uint16_t, 65>;

template<typename U>
IRS_FORCE_INLINE size_t CountWider(const U* values, size_t rows,
                                   unsigned bits) noexcept {
  using Count = std::conditional_t<sizeof(U) == 1, uint16_t, U>;
  const auto most = static_cast<U>(bits == 0 ? 0 : ~uint64_t{0} >> (64 - bits));
  Count count = 0;
  for (size_t i = 0; i != rows; ++i) {
    count = static_cast<Count>(count + (values[i] > most ? 1 : 0));
  }
  return count;
}

template<typename U>
WidthCounts CountWidths(const U* values, size_t rows) noexcept {
  std::array<WidthCounts, 4> apart{};
  size_t i = 0;
  for (; i + apart.size() <= rows; i += apart.size()) {
#pragma clang loop unroll(full)
    for (size_t at = 0; at != apart.size(); ++at) {
      ++apart[at][static_cast<size_t>(std::bit_width(values[i + at]))];
    }
  }
  for (; i != rows; ++i) {
    ++apart[0][static_cast<size_t>(std::bit_width(values[i]))];
  }
  for (size_t width = 0; width != apart[0].size(); ++width) {
    apart[0][width] = static_cast<uint16_t>(apart[0][width] + apart[1][width] +
                                            apart[2][width] + apart[3][width]);
  }
  return apart[0];
}

template<typename U, typename SetBits>
PackedWidth BestWidth(const U* values, size_t rows, unsigned top,
                      SetBits&& set_bits) noexcept {
  const auto n = static_cast<double>(rows);
  PackedWidth best{top, 0, n * top};
  if (top == 0 || CountWider(values, rows, top - 1) * 4 > rows) {
    return best;
  }
  const auto widths = CountWidths(values, rows);
  size_t outside = 0;
  for (unsigned bits = top; bits-- != 0;) {
    outside += widths[bits + 1];
    if (outside * 4 > rows) {
      break;
    }
    const double cost = n * bits + set_bits(outside) +
                        static_cast<double>(outside * (top - bits));
    if (cost < best.cost) {
      best = {bits, outside, cost};
    }
  }
  return best;
}

}  // namespace irs::encoding
