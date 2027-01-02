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
#include <memory>
#include <span>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/disjoint_sets.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/point_clusters.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

inline constexpr int32_t kNoCluster = -1;

class NearShapes {
 public:
  void Clear();
  void Add(const GeometryRow& row);
  void AddNothing() { AddNowhere(/*is_shape=*/false); }

  std::span<const int32_t> Cluster(duckdb::ClientContext& context,
                                   double distance, int64_t fewest);

 private:
  class Probe;

  bool HasPlace(uint32_t row) const noexcept { return !_boxes[row].IsEmpty(); }
  void Load(uint32_t row, PlaneShape& shape) const;
  void PrepareLarge(Parallel parallel);
  void ClusterShapes(size_t fewest, Parallel parallel);
  void AddNowhere(bool is_shape);
  void Number();

  std::vector<Box> _boxes;
  std::vector<uint8_t> _is_shape;
  std::vector<duckdb::string_t> _blobs;
  std::vector<std::unique_ptr<const PlaneShape>> _large;
  duckdb::StringHeap _heap;
  ShapeWriter _writer{_heap};
  Box _bounds = Box::Nothing();
  bool _only_points = true;
  double _distance = 0;
  double _squared = 0;
  ScratchVector<uint8_t> _is_dense;
  ScratchVector<uint32_t> _owner;
  ScratchVector<int32_t> _numbers;
  containers::DisjointSets _clusters;
  EdgeTree _tree;
  PlaneShape _shape;
  PointClusters _points;
};

class CenterClusters {
 public:
  void Clear();
  void Add(const std::array<double, 3>& at, double weight);
  void AddNothing() { _rows.push_back(kNowhere); }
  size_t Rows() const noexcept { return _rows.size(); }

  std::span<const int32_t> Cluster(duckdb::ClientContext& context,
                                   uint32_t count, double max_radius);

 private:
  using Place = std::array<double, 3>;

  struct Places {
    void Clear();
    void Add(const Place& at);
    size_t Size() const noexcept { return xs.size(); }
    Place At(size_t at) const noexcept { return {xs[at], ys[at], zs[at]}; }
    void Set(size_t at, const Place& place) noexcept;

    std::vector<double> xs;
    std::vector<double> ys;
    std::vector<double> zs;
  };

  struct Share {
    Place sum;
    double weight;
    uint64_t members;
  };

  static constexpr uint32_t kNowhere = static_cast<uint32_t>(-1);

  size_t MembersPerTask() const noexcept;
  void Seed(uint32_t count, Parallel parallel);
  size_t TakeNearer(const Place& center, Parallel parallel);
  void Assign(uint32_t member) noexcept;
  void AssignAll(Parallel parallel);
  void Sum(Parallel parallel);
  void FillEmpty(Parallel parallel);
  bool MoveCenters(Parallel parallel);
  void MeasureHalfGaps(Parallel parallel);
  void Settle(Parallel parallel);
  bool SplitWide(double max_radius);

  std::vector<uint32_t> _rows;
  Places _places;
  std::vector<double> _weights;
  Places _centers;
  std::vector<uint32_t> _center_of;
  std::vector<double> _upper;
  std::vector<double> _lower;
  std::vector<double> _half_gaps;
  std::vector<double> _moved;
  std::vector<Share> _shares;
  std::vector<int32_t> _numbers;
};

}  // namespace irs::geo
