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
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/containers/disjoint_sets.hpp"
#include "iresearch/utils/geo/area_groups.hpp"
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

  bool Unite(const PlaneShape& areas, double grid_size, PlaneResult& result,
             Parallel parallel = Serial);

  const std::optional<Point>& Conflict() const noexcept {
    return _first_conflict;
  }

 private:
  struct Job {
    uint32_t first_item;
    uint32_t end_item = 0;
    uint32_t first_group = 0;
    uint32_t end_group = 0;
    bool finishes;
  };

  static void AddItems(const PlaneShape& areas, std::vector<AreaItem>& items);
  static double OverlapOf(const Box& left, const Box& right) noexcept;
  static uint32_t CountVertices(std::span<const AreaItem> items) noexcept;
  static size_t BatchOf(std::span<const AreaItem> items) noexcept;
  void AddResult(const PlaneResult& result, PlaneShape& next);
  bool UniteTogether(const PlaneShape* from, double grid_size,
                     PlaneResult& result);
  bool UniteGroups(const PlaneShape& areas, double grid_size, Parallel parallel,
                   PlaneResult& result);
  void PlanJobs(size_t level);
  bool RunJobs(const PlaneShape& from, size_t level, double grid_size,
               Parallel parallel);
  bool Run(const PlaneShape& from, const Dissolver& plan, const Job& job,
           size_t level, double grid_size, PlaneResult& result);
  void CollectResults(PlaneShape& next);
  bool AddAlone(const PlaneShape& areas, const AreaItem& item,
                PlaneResult& result);
  bool IsLoose(std::span<const AreaItem> items);
  void SortByGroup();
  bool UniteItems(const PlaneShape& areas, std::span<const AreaItem> items,
                  double grid_size, PlaneResult& result);
  void Add(const PlaneShape& areas, const AreaItem& item);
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

  std::vector<AreaItem> _items;
  std::vector<AreaItem> _next_items;
  AreaGroups _groups;
  std::vector<uint32_t> _group_of;
  std::vector<uint32_t> _group_ends;
  std::vector<Job> _jobs;
  std::unique_ptr<Dissolver> _worker;
  std::vector<PlaneResult> _results;
  PlaneResult _part;
  PlaneResult _united;
  std::array<PlaneShape, 2> _levels{PlaneShape{Heights::Keep},
                                    PlaneShape{Heights::Keep}};
  std::optional<Point> _first_conflict;
  LineSet _lines;
  LineSet _pieces;
  Noder _noder;
  LineGraph _graph;
  RingBuilder _rings;
  std::vector<int32_t> _depths;
  std::vector<uint8_t> _is_walked;
  std::vector<uint8_t> _in_area;
  std::vector<uint8_t> _is_grown;
  containers::DisjointSets _faces;
  std::vector<uint32_t> _open;
  GraphParts _parts;
  EdgeTree _tree;
  std::vector<EdgeTree::Pair> _open_pairs;
  std::optional<Point> _conflict;
  double _coarsest = 0;
  FillRule _rule = FillRule::Covered;
};

}  // namespace irs::geo
