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
#include <span>
#include <vector>

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

struct EdgeGap {
  double measure = std::numeric_limits<double>::infinity();
  Point from{};
  Point to{};
};

class NearestEdge {
 public:
  template<bool AnySize = false, typename GapOf>
  EdgeGap Find(const PlaneShape& shape, const Point& point, double limit,
               double enough, GapOf&& gap_of) {
    EdgeGap nearest{.measure = limit};
    const auto& tree = shape.Tree();
    if (tree.IsEmpty()) {
      return nearest;
    }
    const auto bound_of = [&, box = Box::Of(point, point)](
                            const EdgeTree::Node& node) IRS_FORCE_INLINE {
      return MeasureOf<AnySize>(tree.BoxOf(node).GapsTo(box));
    };
    _open.clear();
    _open.push_back({bound_of(tree.Root()), tree.Root()});
    while (!_open.empty()) {
      const auto [bound, node] = _open.back();
      _open.pop_back();
      if (bound >= nearest.measure) {
        continue;
      }
      if (node.level != 0) {
        const auto first = _open.size();
        tree.ForEachChild(node, [&](const EdgeTree::Node& child) {
          if (const auto gap = bound_of(child); gap < nearest.measure) {
            _open.push_back({gap, child});
          }
        });
        ordering::UnstableSort(std::span{_open}.subspan(first),
                               [](const Step& left, const Step& right) {
                                 return left.bound > right.bound;
                               });
        continue;
      }
      const auto& leaf = tree.LeafOf(node);
      const auto next = leaf.connected ? 1U : 0U;
      for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
        const auto from = shape.At(edge);
        const auto to = shape.At(edge + next);
        if (const auto gap = gap_of(from, to); gap < nearest.measure) {
          nearest = {.measure = gap, .from = from, .to = to};
        }
      }
      if (nearest.measure <= enough) {
        return nearest;
      }
    }
    return nearest;
  }

  template<bool AnySize = false>
  EdgeGap Find(const PlaneShape& shape, const Point& point,
               double limit = std::numeric_limits<double>::infinity(),
               double enough = 0) {
    return Find<AnySize>(shape, point, limit, enough,
                         [&](const Point& from, const Point& to) {
                           return MeasureOf<AnySize>(point, from, to);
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
