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

#include <s2/mutable_s2shape_index.h>
#include <s2/s2point.h>
#include <s2/s2shape.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/spheroid.hpp"

namespace irs::geo {

S2Point PointAt(const Point& degrees);

Point DegreesOf(const S2Point& point) noexcept;

class GlobeShape {
 public:
  class Layer final : public S2Shape {
   public:
    Layer(const GlobeShape& owner, uint32_t first_run, uint32_t runs,
          int dimension);

    int num_edges() const final { return _edges; }
    Edge edge(int edge_id) const final;
    int dimension() const final { return _dimension; }
    ReferencePoint GetReferencePoint() const final { return _reference; }
    int num_chains() const final;
    Chain chain(int chain_id) const final;
    Edge chain_edge(int chain_id, int offset) const final;
    ChainPosition chain_position(int edge_id) const final;

    uint32_t VertexOf(int edge_id) const;

   private:
    std::optional<S2Point> FindOutside() const;

    const GlobeShape& _owner;
    ReferencePoint _reference;
    uint32_t _first_run;
    uint32_t _runs;
    int _edges;
    int _dimension;
  };

  GlobeShape() = default;
  GlobeShape(const GlobeShape&) = delete;
  GlobeShape& operator=(const GlobeShape&) = delete;

  void Read(const GeometryRow& row);

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices);
  void End() noexcept {}

  bool IsEmpty() const noexcept { return _runs.empty(); }
  bool IsPoint() const noexcept {
    return _points.size() == 1 && _runs[0].role == Role::Point;
  }
  bool HasAreas() const noexcept { return _has_areas; }
  bool IsEverywhere() const noexcept { return _everywhere; }
  std::span<const Run> Runs() const noexcept { return _runs; }
  template<typename OnPart>
  void ForEachPart(OnPart&& on_part) const {
    const auto runs = Runs();
    for (size_t at = 0; at != runs.size();) {
      auto end = at + 1;
      while (runs[at].role == Role::Shell && end != runs.size() &&
             runs[end].role == Role::Hole) {
        ++end;
      }
      on_part(runs.subspan(at, end - at));
      at = end;
    }
  }
  uint32_t VertexCount() const noexcept {
    return static_cast<uint32_t>(_points.size());
  }
  uint32_t EdgeCount() const noexcept { return _edges; }

  const S2Point& At(uint32_t vertex) const noexcept { return _points[vertex]; }
  const Point& DegreesAt(uint32_t vertex) const noexcept {
    return _degrees[vertex];
  }
  bool HasHeights() const noexcept { return !_heights.empty(); }
  double HeightAt(uint32_t vertex) const noexcept {
    return HasHeights() ? _heights[vertex] : 0;
  }

  std::span<const Layer> Layers() const noexcept { return _layers; }

  const MutableS2ShapeIndex& Index() const;
  void PrepareToShare() const { Index().ForceBuild(); }

  bool Contains(const S2Point& point) const;

  int Dimension() const noexcept;

 private:
  bool OrientRing(const Run& ring);

  std::vector<Run> _runs;
  std::vector<uint32_t> _first_edges;
  std::vector<S2Point> _points;
  std::vector<Point> _degrees;
  std::vector<double> _heights;
  std::vector<Layer> _layers;
  mutable MutableS2ShapeIndex _index;
  mutable uint32_t _located = 0;
  mutable bool _has_index = false;
  uint32_t _edges = 0;
  bool _has_areas = false;
  bool _everywhere = false;
  bool _skipped = false;
  Role _role = Role::Point;
};

}  // namespace irs::geo
