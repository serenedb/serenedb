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
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <span>
#include <vector>

#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

template<typename CenterOf>
void OrderAlongHilbertCurve(uint32_t count, const Box& bounds,
                            CenterOf&& center_of,
                            std::vector<uint32_t>& order) {
  constexpr int kIndexBits = 32;
  const auto x_scale = HilbertScale(bounds.low.x, bounds.high.x);
  const auto y_scale = HilbertScale(bounds.low.y, bounds.high.y);
  const auto cell = [](double value, double low, double scale) {
    const auto at = (value - low) * scale;
    return at > 0 ? static_cast<uint16_t>(std::min(at, 65535.0)) : uint16_t{0};
  };
  ScratchVector<uint64_t> places(count);
  for (uint32_t at = 0; at != count; ++at) {
    const Point center = center_of(at);
    const uint64_t code = HilbertCode(cell(center.x, bounds.low.x, x_scale),
                                      cell(center.y, bounds.low.y, y_scale));
    places[at] = code << kIndexBits | at;
  }
  ordering::UnstableSort(std::span{places});
  order.clear();
  order.reserve(count);
  for (const auto place : places) {
    order.push_back(static_cast<uint32_t>(place));
  }
}

template<typename BoxType>
std::vector<uint32_t> OrderAlongHilbertCurve(std::span<const BoxType> boxes) {
  auto bounds = BoxType::Nothing();
  for (const auto& box : boxes) {
    bounds.Add(box);
  }
  std::vector<uint32_t> order;
  OrderAlongHilbertCurve(
    static_cast<uint32_t>(boxes.size()),
    {{bounds.low.x, bounds.low.y}, {bounds.high.x, bounds.high.y}},
    [&](uint32_t at) {
      const auto& [low, high] = boxes[at];
      return Point{std::midpoint(low.x, high.x), std::midpoint(low.y, high.y)};
    },
    order);
  return order;
}

}  // namespace irs::geo
