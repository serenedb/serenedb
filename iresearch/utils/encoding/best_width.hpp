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

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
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
IRS_FORCE_INLINE PackedWidth BestWidth(const U* values, size_t rows,
                                       unsigned top, unsigned reach,
                                       SetBits&& set_bits) noexcept {
  const auto n = static_cast<double>(rows);
  const auto widths = CountWidths(values, rows);
  size_t outside = 0;
  for (size_t width = widths.size(); --width > top;) {
    outside += widths[width];
  }
  const auto cost_of = [&](unsigned bits) {
    return n * bits + (outside == 0 ? 0.0 : set_bits(outside)) +
           static_cast<double>(outside * (reach - bits));
  };
  PackedWidth best{top, outside, cost_of(top)};
  for (unsigned bits = top; bits-- != 0;) {
    outside += widths[bits + 1];
    if (outside * 4 > rows) {
      break;
    }
    if (const double cost = cost_of(bits); cost < best.cost) {
      best = {bits, outside, cost};
    }
  }
  return best;
}

template<typename U>
struct PackedRange {
  U low = 0;
  U most = 0;
  PackedWidth width;
};

template<typename U, typename SetBits>
IRS_FORCE_INLINE PackedRange<U> BestRange(U* rests, size_t rows, U most,
                                          SetBits&& set_bits) noexcept {
  using Count = std::conditional_t<sizeof(U) == 1, uint16_t, U>;
  const auto width_of = [](U value) {
    return static_cast<unsigned>(std::bit_width(value));
  };
  const unsigned reach = width_of(most);
  PackedRange<U> best{
    .most = most,
    .width = {reach, 0, static_cast<double>(rows) * reach},
  };
  if (reach == 0) {
    return best;
  }
  size_t upper = CountWider(rests, rows, reach - 1);
  if (upper * 4 <= rows) {
    best.width = BestWidth(rests, rows, reach, reach, set_bits);
    return best;
  }
  U low = 0;
  U top = most;
  while (upper * 4 >= rows * 3 && top != 0) {
    auto half = static_cast<U>(U{1} << (width_of(top) - 1));
    U least = std::numeric_limits<U>::max();
    for (size_t i = 0; i != rows; ++i) {
      const U rest = rests[i];
      const U kept =
        rest >= half && rest <= top ? rest : std::numeric_limits<U>::max();
      least = std::min(least, kept);
    }
    low = static_cast<U>(low + least);
    top = static_cast<U>(top - least);
    half = static_cast<U>(top == 0 ? 0 : U{1} << (width_of(top) - 1));
    Count count = 0;
    for (size_t i = 0; i != rows; ++i) {
      const auto rest = static_cast<U>(rests[i] - least);
      rests[i] = rest;
      count = static_cast<Count>(count + (rest >= half && rest <= top ? 1 : 0));
    }
    upper = count;
  }
  if (low == 0) {
    return best;
  }
  const bool wraps = width_of(static_cast<U>(U{0} - low)) <= width_of(top);
  if (!wraps) {
    const auto width =
      BestWidth(rests, rows, width_of(top), reach + 1, set_bits);
    if (width.cost < best.width.cost) {
      return {low, top, width};
    }
  }
  for (size_t i = 0; i != rows; ++i) {
    rests[i] = static_cast<U>(rests[i] + low);
  }
  return best;
}

}  // namespace irs::encoding
