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
#include <cmath>
#include <limits>
#include <vector>

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

struct EdgeGap {
  double squared = std::numeric_limits<double>::infinity();
  Point from{};
  Point to{};
};

inline Point FootOn(const Point& point, const Point& from,
                    const Point& to) noexcept {
  const auto part = PartAlong(from, to, point);
  if (part <= 0) {
    return from;
  }
  if (part >= 1) {
    return to;
  }
  return {from.x + part * (to.x - from.x), from.y + part * (to.y - from.y)};
}

class NearestEdge {
 public:
  template<typename GapOf>
  EdgeGap Find(const PlaneShape& shape, const Point& point, double limit,
               double enough, GapOf&& gap_of) {
    EdgeGap nearest{.squared = limit};
    const auto& tree = shape.Tree();
    if (tree.IsEmpty()) {
      return nearest;
    }
    const auto box = Box::Of(point, point);
    const bool is_finite = shape.IsFinite();
    _open.clear();
    _open.push_back(
      {tree.BoxOf(tree.Root()).SquaredDistance(box), tree.Root()});
    while (!_open.empty()) {
      const auto [bound, node] = _open.back();
      _open.pop_back();
      if (bound >= nearest.squared) {
        continue;
      }
      if (node.level != 0) {
        const auto first = _open.size();
        tree.ForEachChild(node, [&](const EdgeTree::Node& child) {
          const auto gap = tree.BoxOf(child).SquaredDistance(box);
          if (gap < nearest.squared) {
            _open.push_back({gap, child});
          }
        });
        std::sort(_open.begin() + static_cast<ptrdiff_t>(first), _open.end(),
                  [](const Step& left, const Step& right) {
                    return left.bound > right.bound;
                  });
        continue;
      }
      const auto& leaf = tree.LeafOf(node);
      const auto next = leaf.connected ? 1U : 0U;
      for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
        auto from = shape.At(edge);
        auto to = shape.At(edge + next);
        if (!is_finite) [[unlikely]] {
          from = from.IsFinite() ? from : to;
          to = to.IsFinite() ? to : from;
        }
        if (const auto gap = gap_of(from, to); gap < nearest.squared) {
          nearest = {.squared = gap, .from = from, .to = to};
        }
      }
      if (nearest.squared <= enough) {
        return nearest;
      }
    }
    return nearest;
  }

  EdgeGap Find(const PlaneShape& shape, const Point& point,
               double limit = std::numeric_limits<double>::infinity(),
               double enough = 0) {
    return Find(shape, point, limit, enough,
                [&](const Point& from, const Point& to) {
                  return SquaredGap(point, from, to);
                });
  }

 private:
  struct Step {
    double bound;
    EdgeTree::Node node;
  };

  std::vector<Step> _open;
};

}  // namespace irs::geo
