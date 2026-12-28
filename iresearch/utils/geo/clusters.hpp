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
#include <span>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/triangulation.hpp"

namespace irs::geo {

class Clusters {
 public:
  static constexpr int32_t kNone = -1;

  void Reset(uint32_t count);
  uint32_t Find(uint32_t member) noexcept;
  void Unite(uint32_t left, uint32_t right) noexcept;

 private:
  std::vector<uint32_t> _parents;
};

class NearShapes {
 public:
  void Clear();
  void Add(const GeometryRow& row);
  void AddNothing() { AddNowhere(/*is_shape=*/false); }

  std::span<const int32_t> Cluster(duckdb::ClientContext& context,
                                   double distance, int64_t fewest);

 private:
  static constexpr uint32_t kNone = static_cast<uint32_t>(-1);

  bool HasPlace(uint32_t row) const noexcept { return !_boxes[row].IsEmpty(); }
  void Load(uint32_t row, PlaneShape& shape) const;
  bool AreNear(uint32_t row, uint32_t other);
  template<typename OnNear>
  void ForEachCandidate(uint32_t row, OnNear&& on_near);

  void ClusterShapes(duckdb::ClientContext& context);
  void ClusterPoints(duckdb::ClientContext& context);
  void UniteDensePoints();
  void AddNowhere(bool is_shape);
  void Number();

  std::vector<Box> _boxes;
  std::vector<uint8_t> _is_shape;
  std::vector<duckdb::string_t> _blobs;
  duckdb::StringHeap _heap;
  ShapeWriter _writer{_heap};
  bool _only_points = true;
  double _distance = 0;
  int64_t _fewest = 0;
  std::vector<uint8_t> _is_dense;
  std::vector<uint32_t> _owner;
  std::vector<int32_t> _numbers;
  Clusters _clusters;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open;
  PlaneShape _shape;
  PlaneShape _other;
  uint32_t _loaded = kNone;
  PlaneDistance _distances;
  Triangulation _mesh;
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

  static constexpr uint32_t kNowhere = static_cast<uint32_t>(-1);

  static double Gap(const Place& left, const Place& right) noexcept;
  void Seed(uint32_t count);
  void Assign(uint32_t member) noexcept;
  bool MoveCenters();
  void Settle(duckdb::ClientContext& context);
  bool SplitWide(double max_radius);

  std::vector<uint32_t> _rows;
  std::vector<Place> _places;
  std::vector<double> _weights;
  std::vector<Place> _centers;
  std::vector<uint32_t> _center_of;
  std::vector<double> _upper;
  std::vector<double> _lower;
  std::vector<double> _half_gaps;
  std::vector<int32_t> _numbers;
};

}  // namespace irs::geo
