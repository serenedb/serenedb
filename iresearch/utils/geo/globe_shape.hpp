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

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_frame.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/geo/space_box.hpp"
#include "iresearch/utils/geo/spheroid.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

S2Point PointAt(const Point& degrees);

void PointsAt(std::span<const Point> degrees, S2Point* points);

Point DegreesOf(const S2Point& point) noexcept;

class GlobeShape;

class SpaceTree : public EdgeTreeOf<SpaceBox> {
 public:
  void Finish();
};

class GlobeDrawing {
 public:
  static bool Shows(const GlobeFrame& frame, const S2Point& point) noexcept {
    return frame.Up(point) > kLeastUp;
  }

  bool Draw(const GlobeShape& shape, const GlobeFrame& frame);

  const RelateShape& Shape() const noexcept { return _shape; }
  double LargestStretch() const noexcept { return _largest_stretch; }

  static constexpr double kLeastUp = 0.5;

 private:
  ScratchVector<Point> _points;
  RelateShape _shape;
  double _largest_stretch = 1;
};

class GlobeShape {
 public:
  struct Portrait {
    GlobeFrame frame;
    GlobeDrawing drawing;
  };

  struct Cap {
    S2Point center;
    double least_up;
  };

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
    return _degrees.size() == 1 && _runs[0].role == Role::Point;
  }
  bool HasAreas() const {
    Settle();
    return _has_areas;
  }
  bool IsEverywhere() const {
    Settle();
    return _everywhere;
  }
  std::span<const Run> Runs() const {
    Settle();
    return _runs;
  }
  std::span<const Run> RunsToDraw() const {
    if (_has_holes) {
      Settle();
    }
    return _runs;
  }
  template<typename OnPart>
  static void ForEachPart(std::span<const Run> runs, OnPart&& on_part) {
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
  template<typename OnPart>
  void ForEachPart(OnPart&& on_part) const {
    ForEachPart(Runs(), on_part);
  }
  uint32_t VertexCount() const noexcept {
    return static_cast<uint32_t>(_degrees.size());
  }
  uint32_t EdgeCount() const {
    Settle();
    return _edges;
  }

  std::span<const S2Point> Points() const noexcept { return _points; }
  const S2Point& At(uint32_t vertex) const noexcept { return _points[vertex]; }
  const Point& DegreesAt(uint32_t vertex) const noexcept {
    return _degrees[vertex];
  }
  bool HasHeights() const noexcept { return !_heights.empty(); }
  double HeightAt(uint32_t vertex) const noexcept {
    return HasHeights() ? _heights[vertex] : 0;
  }

  std::span<const Layer> Layers() const {
    Settle();
    return _layers;
  }

  const MutableS2ShapeIndex& Index() const;
  const SpaceTree& Tree() const;
  SpaceBox BoxOf(uint32_t begin, uint32_t end, bool connected) const noexcept;
  const Portrait* Drawn() const;
  bool IsDrawn() const noexcept { return _drawn == Drawing::Done; }
  uint32_t CountUse() const noexcept {
    return _drawn == Drawing::None ? _uses++ : 0;
  }

  void PrepareToShare() const;

  bool Contains(const S2Point& point) const;

  int Dimension() const;

 private:
  enum class Drawing : uint8_t {
    None,
    Done,
    TooLarge,
  };

  void Settle() const {
    if (!_is_settled) {
      SettleRuns();
    }
  }
  void SettleRuns() const;
  const Cap& Around() const;
  bool OrientRing(const Run& ring) const;

  mutable std::vector<Run> _runs;
  mutable std::vector<uint32_t> _first_edges;
  mutable std::vector<S2Point> _points;
  mutable std::vector<Point> _degrees;
  mutable std::vector<double> _heights;
  mutable std::vector<Layer> _layers;
  mutable std::unique_ptr<MutableS2ShapeIndex> _index;
  mutable SpaceTree _tree;
  mutable std::optional<Cap> _around;
  mutable Portrait _portrait;
  mutable uint32_t _located = 0;
  mutable uint32_t _uses = 0;
  mutable Drawing _drawn = Drawing::None;
  mutable bool _has_tree = false;
  mutable uint32_t _edges = 0;
  mutable bool _is_settled = true;
  mutable bool _has_areas = false;
  mutable bool _everywhere = false;
  bool _has_holes = false;
  bool _skipped = false;
  Role _role = Role::Point;
};

}  // namespace irs::geo
