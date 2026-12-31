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

#include "iresearch/utils/geo/edge_tree.hpp"

#include <absl/algorithm/container.h>

#include <cmath>
#include <numeric>

#include "iresearch/utils/geo/hilbert_order.hpp"

namespace irs::geo {

void EdgeTree::Add(uint32_t run, uint32_t first, uint32_t size, bool connected,
                   const double* xs, const double* ys) {
  AddRun(run, first, size, connected, [&](uint32_t begin, uint32_t end) {
    auto box = Box::Nothing();
    for (auto vertex = begin; vertex != end; ++vertex) {
      box.Add(Point{xs[vertex], ys[vertex]});
    }
    return box;
  });
}

void EdgeTree::Finish() {
  FinishBy([](std::span<const Box> boxes) {
    auto bounds = Box::Nothing();
    for (const auto& box : boxes) {
      bounds.Add(box);
    }
    std::vector<uint32_t> order;
    OrderAlongHilbertCurve(
      static_cast<uint32_t>(boxes.size()), bounds,
      [&](uint32_t at) {
        const auto& [low, high] = boxes[at];
        return Point{std::midpoint(low.x, high.x),
                     std::midpoint(low.y, high.y)};
      },
      order);
    return order;
  });
}

void EdgePairs::Fill(const double* __restrict xs, const double* __restrict ys,
                     uint32_t vertices) {
  auto* __restrict low_xs = RoomFor(_low_xs, vertices);
  auto* __restrict low_ys = RoomFor(_low_ys, vertices);
  auto* __restrict high_xs = RoomFor(_high_xs, vertices);
  auto* __restrict high_ys = RoomFor(_high_ys, vertices);
  for (uint32_t at = 0; at + 1 < vertices; ++at) {
    low_xs[at] = std::min(xs[at], xs[at + 1]);
    high_xs[at] = std::max(xs[at], xs[at + 1]);
    low_ys[at] = std::min(ys[at], ys[at + 1]);
    high_ys[at] = std::max(ys[at], ys[at + 1]);
  }
}

}  // namespace irs::geo
