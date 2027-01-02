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

#include "iresearch/utils/geo/graph_parts.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

struct Rising {
  static Rising Of(const Point& from, const Point& to) noexcept {
    return from.y < to.y ? Rising{from, to} : Rising{to, from};
  }

  bool IsWestOf(const Rising& other) const noexcept {
    if (low.y >= other.low.y) {
      if (const auto side = Side(other.low, other.high, low); side != 0) {
        return side > 0;
      }
    } else if (const auto side = Side(low, high, other.low); side != 0) {
      return side < 0;
    }
    if (high.y <= other.high.y) {
      return Side(other.low, other.high, high) > 0;
    }
    return Side(low, high, other.high) < 0;
  }

  Point low;
  Point high;
};

}  // namespace

void GraphParts::FindWest(const LineGraph& graph, uint32_t edge,
                          Part& part) const {
  const auto& own = graph.Edges()[edge];
  const auto& pieces = graph.Pieces();
  const auto* xs = pieces.Xs();
  const auto* ys = pieces.Ys();
  auto west = own.first;
  for (auto at = own.first + 1; at <= own.Last(); ++at) {
    if (xs[at] < xs[west] || (xs[at] == xs[west] && ys[at] < ys[west])) {
      west = at;
    }
  }
  const auto point = pieces.At(west);
  if (!(point < part.west)) {
    return;
  }
  part.west = point;
  if (west != own.first && west != own.Last()) {
    const bool west_is_right =
      Side(pieces.At(west - 1), point, pieces.At(west + 1)) > 0;
    part.outer = west_is_right ? 2 * edge : 2 * edge + 1;
    return;
  }
  const auto half = west == own.first ? 2 * edge : 2 * edge + 1;
  const auto around = graph.Around(graph.NodeOf(half));
  auto last = around.back();
  for (const auto other : around) {
    const auto& edge_of = graph.EdgeOf(other);
    const auto toward = LineGraph::IsForward(other)
                          ? pieces.At(edge_of.first + 1)
                          : pieces.At(edge_of.Last() - 1);
    if (QuadrantOf(point, toward) == 0) {
      last = other;
    }
  }
  part.outer = LineGraph::Twin(last);
}

void GraphParts::Find(const LineGraph& graph) {
  _graph = &graph;
  _has_tree = false;
  _parts.clear();
  _seen.assign(graph.Edges().size(), 0);
  _is_walked.assign(graph.NodeCount(), 0);
  for (uint32_t start = 0; start != _seen.size(); ++start) {
    if (_seen[start] != 0) {
      continue;
    }
    constexpr auto kInfinity = std::numeric_limits<double>::infinity();
    Part part{.west = {kInfinity, kInfinity}, .outer = LineGraph::kNone};
    _seen[start] = 1;
    _open.assign(1, start);
    while (!_open.empty()) {
      const auto edge = _open.back();
      _open.pop_back();
      FindWest(graph, edge, part);
      for (const auto half : {2 * edge, 2 * edge + 1}) {
        const auto node = graph.NodeOf(half);
        if (std::exchange(_is_walked[node], 1) != 0) {
          continue;
        }
        for (const auto other : graph.Around(node)) {
          if (_seen[other / 2] == 0) {
            _seen[other / 2] = 1;
            _open.push_back(other / 2);
          }
        }
      }
    }
    _parts.push_back(part);
  }
  ordering::UnstableSort(
    std::span{_parts},
    [](const Part& left, const Part& right) { return left.west < right.west; });
}

uint32_t GraphParts::Around(const Part& part) {
  if (&part == _parts.data()) {
    return LineGraph::kNone;
  }
  const auto& pieces = _graph->Pieces();
  if (!_has_tree) {
    _has_tree = true;
    _tree.Clear();
    for (uint32_t at = 0; at != _graph->Edges().size(); ++at) {
      const auto& edge = _graph->Edges()[at];
      _tree.Add(at, edge.first, edge.size, /*connected=*/true, pieces.Xs(),
                pieces.Ys());
    }
    _tree.Finish();
  }
  const auto point = part.west;
  std::optional<Rising> nearest;
  double nearest_x = -std::numeric_limits<double>::infinity();
  auto half = LineGraph::kNone;
  _tree.ForEachLeaf(
    _open_nodes,
    [&](const Box& box) {
      return box.low.y <= point.y && box.high.y > point.y &&
             box.low.x < point.x && box.high.x >= nearest_x;
    },
    [&](const EdgeTree::Leaf& leaf) {
      for (auto at = leaf.first; at != leaf.first + leaf.edges; ++at) {
        const auto from = pieces.At(at);
        const auto to = pieces.At(at + 1);
        const auto [low, high] = std::minmax(from.y, to.y);
        if (low > point.y || high <= point.y) {
          continue;
        }
        const auto edge = Rising::Of(from, to);
        if (Side(edge.low, edge.high, point) >= 0 ||
            (nearest && !nearest->IsWestOf(edge))) {
          continue;
        }
        nearest = edge;
        nearest_x = std::min(from.x, to.x);
        half = from.y < to.y ? 2 * leaf.run : 2 * leaf.run + 1;
      }
    });
  return half;
}

}  // namespace irs::geo
