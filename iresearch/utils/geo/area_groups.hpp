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

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/disjoint_sets.hpp"
#include "iresearch/utils/geo/area_locator.hpp"
#include "iresearch/utils/geo/box_order.hpp"
#include "iresearch/utils/geo/box_tree.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/float_box.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

struct AreaItem {
  Box box;
  uint32_t first_vertex;
  uint32_t first_run;
  uint32_t runs;
  uint32_t vertices;
};

class AreaGroups {
 public:
  void OrderAlongCurve(const double* xs, const double* ys,
                       std::vector<AreaItem>& items, Parallel parallel);

  bool Find(const PlaneShape& areas, std::span<const AreaItem> items,
            double margin, Parallel parallel);

  uint32_t GroupOf(uint32_t item) noexcept { return _groups.Find(item); }

 private:
  struct Index {
    EdgeTree tree;
    Stripes stripes;
  };

  struct Open {
    std::vector<EdgeTree::Node> nodes;
    std::vector<EdgeTree::Pair> pairs;
  };

  std::unique_ptr<const Index> IndexOf(const AreaItem& item) const;
  void UniteMeeting(std::span<const ShapePair> pairs, Open& open);
  bool Meet(uint32_t one, uint32_t other, Open& open) const;
  bool AreNear(const Point& from, const Point& to, const Point& other_from,
               const Point& other_to) const noexcept;
  bool Covers(uint32_t item, uint32_t other) const noexcept;
  template<typename OnEdge>
  bool AnyEdge(uint32_t first, uint32_t edges, const Box& box,
               OnEdge&& on_edge) const;
  template<typename OnEdge>
  bool AnyEdgeOf(uint32_t item, const Box& box,
                 std::vector<EdgeTree::Node>& open, OnEdge&& on_edge) const;

  std::span<const Run> RunsOf(const AreaItem& item) const noexcept {
    return _areas->Runs().subspan(item.first_run, item.runs);
  }

  const PlaneShape* _areas = nullptr;
  std::span<const AreaItem> _items;
  ScratchVector<FloatBox<2>> _boxes;
  ScratchVector<BoxPlace<2>> _places;
  std::vector<AreaItem> _ordered;
  std::vector<std::unique_ptr<const Index>> _indexes;
  containers::DisjointSets _groups;
  double _margin = 0;
};

}  // namespace irs::geo
