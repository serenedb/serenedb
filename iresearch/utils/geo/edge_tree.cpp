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
  const auto edges = connected ? size - 1 : size;
  const auto first_leaf = _leaves.size();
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
  if (!connected) {
    SplitScattered(first_leaf, xs, ys);
  }
}

void EdgeTree::SplitScattered(size_t first_leaf, const double* xs,
                              const double* ys) {
  constexpr size_t kFewest = 8;
  constexpr double kMostScattered = 4;
  const auto leaves = _leaves.size() - first_leaf;
  if (leaves < kFewest) {
    return;
  }
  const auto reach_of = [](const Box& box) {
    return box.high.x - box.low.x + box.high.y - box.low.y;
  };
  auto bounds = Box::Nothing();
  double reach = 0;
  for (auto at = first_leaf; at != _boxes.size(); ++at) {
    bounds.Add(_boxes[at]);
    reach += reach_of(_boxes[at]);
  }
  if (reach <= kMostScattered * std::sqrt(leaves) * reach_of(bounds)) {
    return;
  }
  const auto run = _leaves[first_leaf].run;
  const auto first = _leaves[first_leaf].first;
  const auto end = _leaves.back().first + _leaves.back().edges;
  _leaves.resize(first_leaf);
  _boxes.resize(first_leaf);
  for (auto vertex = first; vertex != end; ++vertex) {
    const Point at{xs[vertex], ys[vertex]};
    _leaves.push_back(
      {.first = vertex, .run = run, .edges = 1, .connected = false});
    _boxes.push_back(Box::Of(at, at));
  }
  _is_scattered = true;
}

void EdgeTree::OrderLeaves() {
  auto bounds = Box::Nothing();
  for (const auto& box : _boxes) {
    bounds.Add(box);
  }
  std::vector<uint32_t> order;
  OrderAlongHilbertCurve(
    static_cast<uint32_t>(_boxes.size()), bounds,
    [&](uint32_t at) {
      const auto& [low, high] = _boxes[at];
      return Point{std::midpoint(low.x, high.x), std::midpoint(low.y, high.y)};
    },
    order);
  std::vector<Leaf> leaves;
  std::vector<Box> boxes;
  leaves.reserve(order.size());
  boxes.reserve(order.size());
  for (const auto leaf : order) {
    leaves.push_back(_leaves[leaf]);
    boxes.push_back(_boxes[leaf]);
  }
  _leaves.swap(leaves);
  _boxes.swap(boxes);
}

void EdgeTree::Finish() {
  if (_runs > kFanout || _is_scattered) {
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
