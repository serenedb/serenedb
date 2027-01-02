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

#include <absl/functional/function_ref.h>

#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/geo/dissolve.hpp"
#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_window.hpp"
#include "iresearch/utils/geo/line_graph.hpp"
#include "iresearch/utils/geo/noder.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/ring_clipper.hpp"

namespace irs::geo {

enum class OverlayKind : uint8_t {
  Intersection,
  Union,
  Difference,
  SymmetricDifference,
};

class EdgeOverlay {
 public:
  bool Compute(OverlayKind kind, const PlaneShape& left,
               const PlaneShape* right, const Noding& noding, bool strict,
               PlaneResult& result);

  bool Split(const PlaneShape& areas, const PlaneShape& blade,
             const Noding& noding, PlaneResult& result);

  void ClipRings(const PlaneShape& areas, const Box& box, PlaneResult& result);

  const std::optional<Point>& Conflict() const noexcept { return _conflict; }

 private:
  enum class Where : uint8_t {
    Unknown,
    Inside,
    Outside,
  };

  struct View {
    enum class Kind : uint8_t {
      NotPart,
      Line,
      Boundary,
      Collapse,
    };

    Kind kind = Kind::NotPart;
    bool is_hole = false;
    Where left = Where::Unknown;
    Where right = Where::Unknown;
    Where on = Where::Unknown;
  };

  using Views = std::array<View, 2>;

  static constexpr uint8_t kInArea = 1;
  static constexpr uint8_t kInLine = 2;
  static constexpr uint8_t kVisited = 4;

  static bool IsInResult(OverlayKind kind, Where left, Where right) noexcept;

  static LineSource SourceOf(const PlaneShape& shape, uint32_t run,
                             uint8_t input);

  void AddShape(const PlaneShape& shape, uint8_t input);
  void AddRing(const PlaneShape& shape, uint32_t run, uint8_t input);
  void AddThroughTree(const PlaneShape& shape, uint8_t input);
  void AddNearEdges(const PlaneShape& shape, uint32_t run, uint32_t first,
                    uint32_t edges, const Box& box);
  void AddNearEdges(const PlaneShape& shape, uint32_t run, const Box& box);
  void AddNearThroughTree(const PlaneShape& shape, const Box& box);
  void AddChains(const PlaneShape& shape, uint8_t input);
  void AddLine(const PlaneShape& shape, const Run& run, uint8_t input);
  void FindClip(OverlayKind kind, const Noding& noding);

  Views& ViewsOf(uint32_t half) noexcept { return _views[half / 2]; }
  Where RightOf(uint32_t half, size_t input) const noexcept;
  Where LeftOf(uint32_t half, size_t input) const noexcept;

  bool Prepare(const Noding& noding);
  bool Label();
  bool LabelAround(uint32_t node, size_t input);
  void LabelConnected(size_t input);
  void LabelCollapsed();
  void LabelApart();
  void MarkAreas(OverlayKind kind);
  void AddLines(OverlayKind kind, bool strict, bool has_areas,
                PlaneResult& result);
  bool IsResultLine(OverlayKind kind, bool strict, bool has_areas,
                    const Views& views) const noexcept;
  void AddJoinedLine(uint32_t half, PlaneResult& result);
  void AddPoints(PlaneResult& result) const;
  bool IsAreaPlausible(OverlayKind kind, const PlaneResult& result) const;

  std::array<const PlaneShape*, 2> _shapes{};
  std::array<bool, 2> _is_area{};
  std::array<bool, 2> _has_edges{};
  std::array<bool, 2> _is_cut{};
  std::optional<Box> _clip;
  Box _reach;
  std::vector<EdgeAt> _near;
  std::vector<EdgeTree::Node> _open_nodes;
  LineSet _lines;
  LineSet _pieces;
  Noder _noder;
  LineGraph _graph;
  RingBuilder _rings;
  std::vector<Views> _views;
  std::vector<uint8_t> _flags;
  std::vector<uint8_t> _is_walked;
  std::vector<uint32_t> _lines_at;
  std::vector<uint8_t> _in_area;
  std::vector<uint32_t> _open;
  RingClipper _clipper;
  std::optional<Point> _conflict;
};

class ShapeLayers {
 public:
  explicit ShapeLayers(Heights heights = Heights::Keep) noexcept
    : _layers{PlaneShape{heights}, PlaneShape{heights}, PlaneShape{heights}} {}

  void Clear();
  void Read(const GeometryRow& row) {
    Clear();
    row.Read(*this);
  }

  void Begin(duckdb::GeometryShape shape, uint32_t parts);
  void Part(const Vertices& vertices) { _target->Part(vertices); }
  void End() noexcept {}

  void Read(size_t shapes, Parallel parallel,
            absl::FunctionRef<void(ShapeLayers&, size_t)> read);
  void PrepareToReuse() const;

  const std::array<PlaneShape, 3>& All() const noexcept { return _layers; }
  const PlaneShape& Points() const noexcept { return _layers[0]; }
  const PlaneShape& Lines() const noexcept { return _layers[1]; }
  template<typename Self>
  auto& Areas(this Self& self) noexcept {
    return self._layers[2];
  }

  uint8_t Dimension() const noexcept { return _dimension; }
  const PlaneShape& Highest() const noexcept { return _layers[_dimension]; }

  bool IsCollection() const noexcept { return _is_collection; }
  bool IsEmpty() const noexcept;
  bool HasZ() const noexcept;
  double LargestUsable(double grid_size) const noexcept {
    return _dimension == 0 && !(grid_size > 0)
             ? std::numeric_limits<double>::max()
             : kLargestCoordinate;
  }
  void CheckCoordinates(std::string_view function,
                        double most = kLargestCoordinate) const;

 private:
  std::array<PlaneShape, 3> _layers;
  PlaneShape* _target = nullptr;
  uint8_t _dimension = 0;
  bool _is_collection = false;
};

struct OverlaySide {
  const GeometryRow& row;
  ShapeLayers& shapes;
};

class Overlay {
 public:
  explicit Overlay(std::string_view function) : _function{function} {}

  struct Outcome {
    const PlaneResult& result;
    uint8_t dimension;
    PartOrder order;
  };

  duckdb::string_t Compute(OverlayKind kind, const OverlaySide& left,
                           const OverlaySide& right, double grid_size,
                           ShapeWriter& writer);
  Outcome ComputeSides(OverlayKind kind, ShapeLayers& left, ShapeLayers& right,
                       double grid_size, const GlobeWindow* window = nullptr);

  duckdb::string_t Unite(const ShapeLayers& shapes, double grid_size,
                         ShapeWriter& writer, Parallel parallel = Serial);

  void ComputePair(OverlayKind kind, const PlaneShape& left,
                   const PlaneShape& right, double grid_size,
                   PlaneResult& result);
  void UniteAreas(const PlaneShape& areas, double grid_size,
                  PlaneResult& result, Parallel parallel = Serial);
  void UniteLayers(const ShapeLayers& shapes, double grid_size,
                   bool splits_areas, PlaneResult& result,
                   Parallel parallel = Serial);
  void SplitAreas(const PlaneShape& areas, const PlaneShape& blade,
                  PlaneResult& result);

 private:
  struct PointAt {
    Point at;
    double z;
    uint32_t vertex;
  };

  [[noreturn]] void ThrowCrossing(
    std::optional<Point> near, std::span<const PlaneShape* const> shapes) const;

  void ComputeEdges(OverlayKind kind, const PlaneShape& left,
                    const PlaneShape* right, double grid_size,
                    PlaneResult& result);
  void ComputePoints(OverlayKind kind, const PlaneShape& left,
                     const PlaneShape& right, double grid_size,
                     PlaneResult& result);
  void ComputeMixed(OverlayKind kind, const PlaneShape& points,
                    const PlaneShape& other, bool points_are_left,
                    double grid_size, PlaneResult& result);

  void Subtract(const ShapeLayers& from, const ShapeLayers& what,
                double grid_size);
  void ComputeLayers(OverlayKind kind, ShapeLayers& left, ShapeLayers& right,
                     double grid_size);

  static void CollectPoints(const PlaneShape& shape, double grid_size,
                            std::vector<PointAt>& points);
  static duckdb::string_t Finish(const PlaneResult& result, uint8_t dimension,
                                 PartOrder order, ShapeWriter& writer);

  std::string_view _function;
  const GlobeWindow* _window = nullptr;
  EdgeOverlay _edges;
  Dissolver _dissolver;
  ShapeLayers _parts;
  ShapeLayers _rest;
  PlaneShape _areas{Heights::Keep};
  PlaneShape _lines{Heights::Keep};
  PlaneShape _place{Heights::Keep};
  std::array<PlaneShape, 2> _snapped{PlaneShape{Heights::Keep},
                                     PlaneShape{Heights::Keep}};
  PlaneResult _result;
  PlaneResult _snapped_parts;
  std::array<std::vector<PointAt>, 2> _points;
};

}  // namespace irs::geo
