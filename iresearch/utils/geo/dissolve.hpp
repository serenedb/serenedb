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
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/containers/disjoint_sets.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/graph_parts.hpp"
#include "iresearch/utils/geo/line_graph.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

enum class FillRule : uint8_t {
  Covered,
  Positive,
  Grown,
  NonZero,
  Odd,
};

class Dissolver {
 public:
  bool Fill(const PlaneShape& ring, PlaneResult& result);
  bool Fill(const LineSet& rings, FillRule rule, const Noding& noding,
            PlaneResult& result);

  void UniteCurves(const LineSet& curves, std::span<const uint32_t> elements,
                   bool are_apart, PlaneResult& result);

  void KeepBeside(const PlaneShape& areas, std::span<const Point> line,
                  PlaneResult& result);

  bool Unite(const PlaneShape& areas, double grid_size, PlaneResult& result);

  const std::optional<Point>& Conflict() const noexcept {
    return _first_conflict;
  }

 private:
  struct Item {
    Box box;
    uint32_t first_vertex;
    uint32_t first_run;
    uint32_t runs;
    uint32_t vertices;
  };

  static void AddItems(const PlaneShape& areas, std::vector<Item>& items);
  static double OverlapOf(const Box& left, const Box& right) noexcept;
  static size_t BatchOf(std::span<const Item> items) noexcept;
  void Order(const double* xs, const double* ys, uint32_t vertices);
  void AddResult(const PlaneResult& result, PlaneShape& next);
  bool UniteLevels(const PlaneShape* from, size_t level, double grid_size,
                   PlaneResult& result);
  bool IsLoose();
  bool UniteItems(const PlaneShape& areas, std::span<const Item> items,
                  double grid_size, PlaneResult& result);
  void Add(const PlaneShape& areas, const Item& item);
  bool ComputeRobustly(const Box& bounds, double grid_size,
                       PlaneResult& result);
  bool Compute(const Noding& noding, PlaneResult& result);

  static constexpr int32_t kUnknown = std::numeric_limits<int32_t>::min();

  int32_t RightDepth(uint32_t half) const noexcept { return _depths[half]; }
  int32_t LeftDepth(uint32_t half) const noexcept {
    return _depths[half] - AreaOnRight(half);
  }
  int32_t AreaOnRight(uint32_t half) const noexcept {
    const auto area = _graph.EdgeOf(half).claims[0].area_on_right;
    return LineGraph::IsForward(half) ? area : -area;
  }

  bool SetDepths(uint32_t outer, int32_t outside);
  void FindGrown();

  std::vector<Item> _items;
  std::vector<Item> _next_items;
  std::array<PlaneShapeZ, 2> _levels;
  std::optional<Point> _first_conflict;
  LineSet _lines;
  LineSet _pieces;
  Noder _noder;
  LineGraph _graph;
  RingBuilder _rings;
  std::vector<int32_t> _depths;
  std::vector<uint8_t> _in_area;
  std::vector<uint8_t> _is_grown;
  containers::DisjointSets _faces;
  std::vector<uint32_t> _open;
  GraphParts _parts;
  EdgeTree _tree;
  std::vector<EdgeTree::Pair> _open_pairs;
  std::optional<Point> _conflict;
  FillRule _rule = FillRule::Covered;
};

}  // namespace irs::geo
