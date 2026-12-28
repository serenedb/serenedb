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

#include <numeric>

#include "iresearch/utils/geo/hilbert.hpp"

namespace irs::geo {

void EdgeTree::Add(uint32_t run, uint32_t first, uint32_t size, bool connected,
                   const double* xs, const double* ys) {
  const auto edges = connected ? size - 1 : size;
  for (uint32_t edge = 0; edge < edges; edge += kFanout) {
    const Leaf leaf{
      .first = first + edge,
      .run = run,
      .edges = std::min(kFanout, edges - edge),
      .connected = connected,
    };
    auto box = Box::Nothing();
    const auto end = leaf.first + leaf.edges + (connected ? 1 : 0);
    for (auto vertex = leaf.first; vertex != end; ++vertex) {
      box.Add(Point{xs[vertex], ys[vertex]});
    }
    _leaves.push_back(leaf);
    _boxes.push_back(box);
  }
  ++_runs;
}

void EdgeTree::OrderLeaves() {
  struct Place {
    uint32_t code;
    uint32_t leaf;
  };
  auto bounds = Box::Nothing();
  for (const auto& box : _boxes) {
    bounds.Add(box);
  }
  const auto x_scale = HilbertScale(bounds.low.x, bounds.high.x);
  const auto y_scale = HilbertScale(bounds.low.y, bounds.high.y);
  const auto cell = [](double low, double high, double origin, double scale) {
    const auto at = (std::midpoint(low, high) - origin) * scale;
    return at > 0 ? static_cast<uint16_t>(std::min(at, 65535.0)) : uint16_t{0};
  };
  std::vector<Place> places(_boxes.size());
  for (uint32_t at = 0; at != _boxes.size(); ++at) {
    const auto& [low, high] = _boxes[at];
    places[at] = {HilbertCode(cell(low.x, high.x, bounds.low.x, x_scale),
                              cell(low.y, high.y, bounds.low.y, y_scale)),
                  at};
  }
  absl::c_sort(places, [](const Place& left, const Place& right) {
    return left.code != right.code ? left.code < right.code
                                   : left.leaf < right.leaf;
  });
  std::vector<Leaf> leaves(_leaves.size());
  std::vector<Box> boxes(_boxes.size());
  for (size_t at = 0; at != places.size(); ++at) {
    leaves[at] = _leaves[places[at].leaf];
    boxes[at] = _boxes[places[at].leaf];
  }
  _leaves.swap(leaves);
  _boxes.swap(boxes);
}

void EdgeTree::Finish() {
  if (_runs > kFanout) {
    OrderLeaves();
  }
  _levels.assign(1, 0);
  auto first = uint32_t{0};
  auto count = static_cast<uint32_t>(_boxes.size());
  while (count > 1) {
    _levels.push_back(first + count);
    for (uint32_t at = 0; at < count; at += kFanout) {
      auto box = Box::Nothing();
      for (auto child = at; child != std::min(at + kFanout, count); ++child) {
        box.Add(_boxes[first + child]);
      }
      _boxes.push_back(box);
    }
    first += count;
    count = static_cast<uint32_t>(_boxes.size()) - first;
  }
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
