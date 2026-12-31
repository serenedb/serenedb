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

#include "iresearch/utils/geo/cells.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <s2/s2cap.h>
#include <s2/s2cell.h>
#include <s2/s2closest_edge_query.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2shape_index_buffered_region.h>
#include <s2/s2shape_index_region.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <optional>

#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/cell_coverer.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

constexpr int kDepth = S2CellId::kMaxLevel;
constexpr int64_t kMiddle = int64_t{1} << (kDepth - 1);
constexpr std::array<int, S2CellId::kNumFaces> kScales{0, 8, 14, 20, 26, 40};
constexpr int kLastScale = S2CellId::kNumFaces - 1;

constexpr double PowerOf2(int exponent) noexcept {
  return std::bit_cast<double>(static_cast<uint64_t>(1023 + exponent) << 52);
}

int IndexOf(int scale, double coordinate) noexcept {
  const auto steps =
    std::floor(coordinate * PowerOf2(kDepth - 1 - kScales[scale]));
  constexpr auto kLast = static_cast<double>(2 * kMiddle - 1);
  return static_cast<int>(
    std::clamp(steps + static_cast<double>(kMiddle), 0.0, kLast));
}

double CoordinateOf(int scale, int64_t index) noexcept {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  if (scale == kLastScale && (index == 0 || index == 2 * kMiddle)) {
    return index == 0 ? -kInfinity : kInfinity;
  }
  return static_cast<double>(index - kMiddle) *
         PowerOf2(kScales[scale] - (kDepth - 1));
}

CellRange RangeOf(int scale, const Box& box) noexcept {
  return {.face = scale,
          .i_low = IndexOf(scale, box.low.x),
          .j_low = IndexOf(scale, box.low.y),
          .i_high = IndexOf(scale, box.high.x),
          .j_high = IndexOf(scale, box.high.y)};
}

std::optional<Box> FiniteBoxOf(const RangesSink<2>& sink) noexcept {
  const auto& [x, y] = sink.ranges;
  if (x.nan || y.nan || x.IsEmpty() || y.IsEmpty()) {
    return std::nullopt;
  }
  const Box box{{x.min, y.min}, {x.max, y.max}};
  return box.IsFinite() ? std::optional{box} : std::nullopt;
}

bool MayCross(const Point& from, const Point& to, const Box& box) noexcept {
  if (!Box::Of(from, to).Meets(box)) {
    return false;
  }
  const auto dx = to.x - from.x;
  const auto dy = to.y - from.y;
  bool left = false;
  bool right = false;
  for (const auto x : {box.low.x, box.high.x}) {
    for (const auto y : {box.low.y, box.high.y}) {
      const auto ahead = dx * (y - from.y);
      const auto behind = dy * (x - from.x);
      const auto side = ahead - behind;
      const auto slack = 8 * std::numeric_limits<double>::epsilon() *
                         (std::abs(ahead) + std::abs(behind));
      left |= !(side < -slack);
      right |= !(side > slack);
    }
  }
  return left && right;
}

template<typename At>
bool MeetsEdges(const EdgeTree& tree, const At& at, const Box& box,
                std::vector<EdgeTree::Node>& open) {
  bool meets = false;
  tree.ForEachLeaf(
    open, [&](const Box& own) { return !meets && own.Meets(box); },
    [&](const EdgeTree::Leaf& leaf) {
      if (meets) {
        return;
      }
      const auto end = leaf.first + leaf.edges;
      if (!leaf.connected) {
        for (auto vertex = leaf.first; vertex != end; ++vertex) {
          meets |= box.Covers(at(vertex));
        }
        return;
      }
      for (auto vertex = leaf.first; vertex != end; ++vertex) {
        meets |= MayCross(at(vertex), at(vertex + 1), box);
      }
    });
  return meets;
}

Box Widened(const Box& box, double distance) noexcept {
  if (distance == 0) {
    return box;
  }
  const auto wide = distance + 4 * std::numeric_limits<double>::epsilon() *
                                 (distance + box.Magnitude());
  return box.Grown(wide);
}

constexpr double kBulge = 1e-5;

double DistanceBetween(const Box& left, const Box& right) noexcept {
  const auto dx =
    std::max({left.low.x - right.high.x, right.low.x - left.high.x, 0.0});
  const auto dy =
    std::max({left.low.y - right.high.y, right.low.y - left.high.y, 0.0});
  return std::sqrt(dx * dx + dy * dy);
}

double AtLeast(double radians) noexcept {
  constexpr double kSlack = 1e-12;
  return std::max(radians - kSlack, 0.0);
}

double LeastOf(double distance, const Box& left, const Box& right) noexcept {
  constexpr double kSlack = 1e-14;
  return std::max(
    distance - kSlack * (distance + left.Magnitude() + right.Magnitude()), 0.0);
}

using Boxes = absl::InlinedVector<Box, 2>;

bool CoversAny(const Boxes& bounds, const Box& box) noexcept {
  return absl::c_any_of(bounds,
                        [&](const Box& own) { return own.Covers(box); });
}

bool MeetsAny(const Boxes& bounds, const Box& box) noexcept {
  return absl::c_any_of(bounds, [&](const Box& own) { return own.Meets(box); });
}

class PlaneRegion final : public CellRegion {
 public:
  PlaneRegion(const Boxes& bounds, const PlaneShape* shape, double distance)
    : _bounds{bounds}, _shape{shape}, _distance{distance} {}

  bool Covers(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    if (!_shape) {
      return CoversAny(_bounds, box);
    }
    return _shape->HasAreas() && box.IsFinite() && !MeetsEdges(box) &&
           _shape->Locate(CenterOf(box)) == Location::Interior;
  }

  bool MayMeet(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    if (!MeetsAny(_bounds, box)) {
      return false;
    }
    if (!_shape || !box.IsFinite()) {
      return true;
    }
    return MeetsEdges(Widened(box, _distance)) ||
           (_shape->HasAreas() &&
            _shape->Locate(CenterOf(box)) != Location::Exterior);
  }

  double DistanceTo(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    auto distance = std::numeric_limits<double>::infinity();
    for (const auto& bounds : _bounds) {
      distance = std::min(distance, DistanceBetween(box, bounds));
    }
    if (!box.IsFinite()) {
      return distance;
    }
    if (_shape && _shape->VertexCount() != 1) {
      const std::array<double, 5> xs{box.low.x, box.high.x, box.high.x,
                                     box.low.x, box.low.x};
      const std::array<double, 5> ys{box.low.y, box.low.y, box.high.y,
                                     box.high.y, box.low.y};
      _square.Clear();
      _square.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
      _square.Part({{duckdb::const_data_ptr_cast(xs.data()),
                     duckdb::const_data_ptr_cast(ys.data()), nullptr, nullptr},
                    sizeof(double),
                    xs.size()});
      distance =
        std::max(distance, _distances.Between(_square, *_shape).distance);
    }
    return LeastOf(distance, box, _bounds[0]);
  }

 private:
  static Point CenterOf(const Box& box) noexcept {
    return {box.low.x / 2 + box.high.x / 2, box.low.y / 2 + box.high.y / 2};
  }

  bool MeetsEdges(const Box& box) {
    return geo::MeetsEdges(
      _shape->Tree(), [&](uint32_t vertex) { return _shape->At(vertex); }, box,
      _open);
  }

  const Boxes& _bounds;
  const PlaneShape* _shape;
  double _distance;
  std::vector<EdgeTree::Node> _open;
  PlaneShape _square;
  PlaneDistance _distances;
};

std::vector<S2CellId> CellsAround(const Boxes& bounds) {
  std::vector<S2CellId> cells;
  for (int scale = 0; scale <= kLastScale; ++scale) {
    const auto reach = scale == kLastScale
                         ? std::numeric_limits<double>::infinity()
                         : PowerOf2(kScales[scale]);
    for (const auto& box : bounds) {
      if (!box.Meets({{-reach, -reach}, {reach, reach}})) {
        continue;
      }
      RangeOf(scale, box).AddFewTo(cells);
    }
  }
  return cells;
}

class PlaneSearch final : public CellSearch {
 public:
  PlaneSearch(const CellOptions& options, const Asked& asked, const Box& bounds,
              std::unique_ptr<const PlaneShape> shape, double distance)
    : CellSearch{options, asked, {StoredCells::kAnywhereTerm}},
      _bounds{bounds},
      _shape{std::move(shape)},
      _distance{distance} {}

  std::vector<S2CellId> Around() const { return CellsAround(_bounds); }

 private:
  std::unique_ptr<CellRegion> Open(bool) const final {
    return std::make_unique<PlaneRegion>(_bounds, _shape.get(), _distance);
  }

  Boxes _bounds;
  std::unique_ptr<const PlaneShape> _shape;
  double _distance;
};

class FarthestRegion final : public CellRegion {
 public:
  FarthestRegion(const Box& own, double distance)
    : _own{own}, _distance{Widened(Box{}, distance).high.x} {}

  bool MayMeet(S2CellId cell) final { return DistanceTo(cell) <= _distance; }

  bool Covers(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    const auto dx = std::max(_own.high.x - box.low.x, box.high.x - _own.low.x);
    const auto dy = std::max(_own.high.y - box.low.y, box.high.y - _own.low.y);
    return std::sqrt(dx * dx + dy * dy) <= _distance;
  }

  double DistanceTo(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    const auto distance =
      std::max({_own.high.x - box.high.x, box.low.x - _own.low.x,
                _own.high.y - box.high.y, box.low.y - _own.low.y, 0.0});
    return box.IsFinite() ? LeastOf(distance, box, _own) : distance;
  }

 private:
  Box _own;
  double _distance;
};

class FarthestSearch final : public CellSearch {
 public:
  FarthestSearch(const CellOptions& options, const Asked& asked)
    : CellSearch{options, asked, {StoredCells::kAnywhereTerm}},
      _own{asked.box},
      _distance{asked.reach} {}

  std::vector<S2CellId> Around() const {
    const auto box =
      Widened({{_own.high.x - _distance, _own.high.y - _distance},
               {_own.low.x + _distance, _own.low.y + _distance}},
              std::numeric_limits<double>::min());
    return box.low.x <= box.high.x && box.low.y <= box.high.y
             ? CellsAround({box})
             : std::vector<S2CellId>{};
  }

 private:
  std::unique_ptr<CellRegion> Open(bool) const final {
    return std::make_unique<FarthestRegion>(_own, _distance);
  }

  Box _own;
  double _distance;
};

struct GlobePlace {
  std::unique_ptr<const S2Region> Within(S1ChordAngle distance) const {
    const auto reach = std::min(distance, S1ChordAngle::Straight());
    if (point) {
      return std::make_unique<S2Cap>(*point, reach);
    }
    return std::make_unique<S2ShapeIndexBufferedRegion>(&shape->Index(), reach);
  }

  std::unique_ptr<const GlobeShape> shape;
  std::optional<S2Point> point;
};

GlobePlace PlaceOf(const GeometryRow& row, Extent extent) {
  auto shape = std::make_unique<GlobeShape>();
  shape->Read(row);
  std::optional<S2Point> point;
  if (extent == Extent::Centroid) {
    point = PointAt(*CentroidOnGlobe(*shape));
  } else if (shape->IsPoint()) {
    point = shape->At(0);
  }
  return {std::move(shape), point};
}

class DistanceToPlace {
 public:
  explicit DistanceToPlace(const GlobePlace& place) : _place{place} {}

  double Of(const S2Cell& cell) {
    if (_place.point) {
      return cell.GetDistance(*_place.point).radians();
    }
    S2ClosestEdgeQuery::CellTarget target{cell};
    return Query().GetDistance(&target).radians();
  }

  double Of(const S2LatLngRect& rows, const S2Cap& around) {
    const auto distance =
      rows.GetDistance(S2LatLng{around.center()}).radians() -
      around.GetRadius().radians();
    if (_place.point) {
      return distance;
    }
    const auto bounds = rows.GetCapBound();
    S2ClosestEdgeQuery::PointTarget target{bounds.center()};
    return std::max(distance, Query().GetDistance(&target).radians() -
                                bounds.GetRadius().radians());
  }

 private:
  S2ClosestEdgeQuery& Query() {
    if (!_query) {
      _query.emplace(&_place.shape->Index());
      _query->mutable_options()->set_include_interiors(true);
    }
    return *_query;
  }

  const GlobePlace& _place;
  std::optional<S2ClosestEdgeQuery> _query;
};

class MapRegion final : public CellRegion {
 public:
  MapRegion(const Boxes& bounds, const GlobePlace& place, const S2Cap& around,
            double bulge)
    : _bounds{bounds}, _around{around}, _distance{place}, _bulge{bulge} {}

  bool MayMeet(S2CellId cell) final {
    return MeetsAny(_bounds, PlaneCells::BoxOf(cell));
  }
  bool Covers(S2CellId cell) final {
    return CoversAny(_bounds, PlaneCells::BoxOf(cell));
  }

  double DistanceTo(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    const auto west = std::max(box.low.x, -180.0);
    const auto east = std::min(box.high.x, 180.0);
    const auto south = std::max(box.low.y, -90.0);
    const auto north = std::min(box.high.y, 90.0);
    if (west > east || south > north) {
      return std::numeric_limits<double>::infinity();
    }
    const S2LatLngRect rows{S2LatLng::FromDegrees(south, west),
                            S2LatLng::FromDegrees(north, east)};
    return AtLeast(_distance.Of(rows, _around) - _bulge);
  }

 private:
  const Boxes& _bounds;
  const S2Cap& _around;
  DistanceToPlace _distance;
  double _bulge;
};

class MapSearch final : public CellSearch {
 public:
  MapSearch(const CellOptions& options, const Asked& asked,
            std::vector<std::string_view> markers, Boxes bounds,
            GlobePlace place)
    : CellSearch{options, asked, std::move(markers)},
      _bounds{std::move(bounds)},
      _place{std::move(place)},
      _around{_place.Within(S1ChordAngle::Zero())->GetCapBound()} {
    _place.shape->Index().ForceBuild();
  }

  std::vector<S2CellId> Around() const { return CellsAround(_bounds); }

 private:
  std::unique_ptr<CellRegion> Open(bool points_only) const final {
    return std::make_unique<MapRegion>(_bounds, _place, _around,
                                       points_only ? 0 : kBulge);
  }

  Boxes _bounds;
  GlobePlace _place;
  S2Cap _around;
};

class FaceEdges {
 public:
  static std::optional<FaceEdges> Of(const GlobeShape& shape, S1Angle reach) {
    constexpr double kFarthest = 0.5;
    FaceEdges edges;
    if (shape.IsEverywhere() || !(reach.radians() <= kFarthest) ||
        !edges._vertices.Read(shape.Points())) {
      return std::nullopt;
    }
    edges._reach = reach;
    const auto& [low, high] = edges._vertices.bounds;
    edges._bounds = edges.Reached(
      R2Rect{R1Interval{low.x, high.x}, R1Interval{low.y, high.y}});
    if (edges._bounds.Magnitude() >= 1) {
      return std::nullopt;
    }
    uint32_t runs = 0;
    for (const auto& run : shape.Runs()) {
      edges._tree.Add(runs++, run.first, run.size, run.role != Role::Point,
                      edges._vertices.us.data(), edges._vertices.vs.data());
    }
    edges._tree.Finish();
    return edges;
  }

  bool Holds(S2CellId cell) const noexcept {
    return cell.face() == _vertices.face;
  }

  bool MayMeet(S2CellId cell, std::vector<EdgeTree::Node>& open) const {
    return MeetsEdges(
      _tree, [&](uint32_t vertex) { return _vertices.At(vertex); },
      Reached(cell.GetBoundUV()), open);
  }

  std::vector<S2CellId> Around() const {
    std::vector<S2CellId> cells;
    _vertices.RangeOf(_bounds).AddFewTo(cells);
    return cells;
  }

 private:
  Box Reached(const R2Rect& square) const {
    const auto wide = S2CellId::ExpandedByDistanceUV(square, _reach);
    return Box{{wide[0][0], wide[1][0]}, {wide[0][1], wide[1][1]}}.Grown(
      FaceVertices::kRounding);
  }

  FaceVertices _vertices;
  EdgeTree _tree;
  Box _bounds;
  S1Angle _reach;
};

class FaceRegion final : public CellRegion {
 public:
  FaceRegion(const GlobePlace& place, const FaceEdges& edges,
             const S2Region* surroundings)
    : _shape{*place.shape},
      _edges{edges},
      _surroundings{surroundings ? surroundings->Clone() : nullptr},
      _distance{place} {}

  bool MayMeet(S2CellId cell) final {
    return _edges.Holds(cell) &&
           (_edges.MayMeet(cell, _open) || _shape.Contains(cell.ToPoint()));
  }

  bool Covers(S2CellId cell) final {
    return _surroundings ? _surroundings->Contains(S2Cell{cell})
                         : _edges.Holds(cell) && !_edges.MayMeet(cell, _open) &&
                             _shape.Contains(cell.ToPoint());
  }

  double DistanceTo(S2CellId cell) final {
    return AtLeast(_distance.Of(S2Cell{cell}));
  }

 private:
  const GlobeShape& _shape;
  const FaceEdges& _edges;
  std::unique_ptr<S2Region> _surroundings;
  std::vector<EdgeTree::Node> _open;
  DistanceToPlace _distance;
};

class FaceSearch final : public CellSearch {
 public:
  FaceSearch(const CellOptions& options, const Asked& asked, GlobePlace place,
             FaceEdges edges, std::unique_ptr<const S2Region> surroundings)
    : CellSearch{options, asked, {StoredCells::kAnywhereTerm}},
      _place{std::move(place)},
      _edges{std::move(edges)},
      _surroundings{std::move(surroundings)} {
    _place.shape->PrepareToShare();
  }

  std::vector<S2CellId> Around() const { return _edges.Around(); }

 private:
  std::unique_ptr<CellRegion> Open(bool) const final {
    return std::make_unique<FaceRegion>(_place, _edges, _surroundings.get());
  }

  GlobePlace _place;
  FaceEdges _edges;
  std::unique_ptr<const S2Region> _surroundings;
};

class GlobeRegion final : public CellRegion {
 public:
  GlobeRegion(const GlobePlace& place, const S2Region& region,
              const S2Cap& bounds)
    : _place{place},
      _region{region.Clone()},
      _bounds{bounds},
      _distance{place} {}

  bool MayMeet(S2CellId id) final {
    const S2Cell cell{id};
    return _bounds.MayIntersect(cell) &&
           (_place.point || _region->MayIntersect(cell));
  }
  bool Covers(S2CellId cell) final { return _region->Contains(S2Cell{cell}); }

  double DistanceTo(S2CellId cell) final {
    return AtLeast(_distance.Of(S2Cell{cell}));
  }

 private:
  const GlobePlace& _place;
  std::unique_ptr<S2Region> _region;
  const S2Cap& _bounds;
  DistanceToPlace _distance;
};

class GlobeSearch final : public CellSearch {
 public:
  GlobeSearch(const CellOptions& options, const Asked& asked, GlobePlace place,
              S1ChordAngle distance)
    : CellSearch{options, asked, {StoredCells::kAnywhereTerm}},
      _place{std::move(place)},
      _region{_place.Within(distance)},
      _bounds{_region->GetCapBound()} {
    _place.shape->Index().ForceBuild();
  }

  std::vector<S2CellId> Around() const {
    std::vector<S2CellId> cells;
    _region->GetCellUnionBound(&cells);
    return cells;
  }

 private:
  std::unique_ptr<CellRegion> Open(bool) const final {
    return std::make_unique<GlobeRegion>(_place, *_region, _bounds);
  }

  GlobePlace _place;
  std::unique_ptr<const S2Region> _region;
  S2Cap _bounds;
};

constexpr double kMostDegrees = 0.5;
constexpr double kNearPole = 85;

bool IsWide(const Box& box) noexcept {
  return box.high.x - box.low.x > kMostDegrees ||
         box.high.y - box.low.y > kMostDegrees || !(box.low.x >= -180) ||
         !(box.high.x <= 180) || !(box.low.y >= -kNearPole) ||
         !(box.high.y <= kNearPole);
}

bool MayHaveArea(const GeometryRow& row) noexcept {
  using enum duckdb::GeometryType;
  switch (row.Shape().type) {
    case POINT:
    case LINESTRING:
    case MULTIPOINT:
    case MULTILINESTRING:
      return false;
    default:
      return true;
  }
}

Box Reaching(const Box& box, Extent extent) noexcept {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  Box all{{-kInfinity, -kInfinity}, {kInfinity, kInfinity}};
  switch (extent) {
    case Extent::Left:
      all.high.x = box.high.x;
      return all;
    case Extent::Right:
      all.low.x = box.low.x;
      return all;
    case Extent::Below:
      all.high.y = box.high.y;
      return all;
    case Extent::Above:
      all.low.y = box.low.y;
      return all;
    default:
      return box;
  }
}

}  // namespace

int PlaneCells::ScaleOf(const Box& box) noexcept {
  const auto magnitude = box.Magnitude();
  int scale = 0;
  while (scale != kLastScale && !(magnitude <= PowerOf2(kScales[scale]))) {
    ++scale;
  }
  return scale;
}

S2CellId PlaneCells::At(int scale, const Point& point) noexcept {
  return S2CellId::FromFaceIJ(scale, IndexOf(scale, point.x),
                              IndexOf(scale, point.y));
}

Box PlaneCells::BoxOf(S2CellId cell) noexcept {
  int i = 0;
  int j = 0;
  const auto scale = cell.ToFaceIJOrientation(&i, &j, nullptr);
  const auto size = S2CellId::GetSizeIJ(cell.level());
  const int64_t i_low = i & -size;
  const int64_t j_low = j & -size;
  return {
    {CoordinateOf(scale, i_low), CoordinateOf(scale, j_low)},
    {CoordinateOf(scale, i_low + size), CoordinateOf(scale, j_low + size)}};
}

void GeoOptions::Validate(std::string_view analyzer) const {
  const auto check = [&](std::string_view name, int32_t value, int32_t low,
                         int32_t high) {
    if (value < low || value > high) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG(analyzer, ": '", name, "' out of bounds: [", low,
                              "..", high, "]."));
    }
  };
  check("max_cells", max_cells, 0, std::numeric_limits<int32_t>::max());
  check("min_level", min_level, 0, S2CellId::kMaxLevel);
  check("max_level", max_level, 0, S2CellId::kMaxLevel);
  check("level_mod", level_mod, 1, 3);
  if (min_level > max_level) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG(analyzer,
                            ": 'min_level' should be less than or equal to "
                            "'max_level'."));
  }
}

CellOptions GeoOptions::Cells(bool points_only) const {
  CellOptions options;
  options.set_max_cells(max_cells);
  options.set_min_level(min_level);
  options.set_max_level(max_level);
  options.set_level_mod(level_mod);
  options.set_optimize_for_space(optimize_for_space);
  options.set_index_contains_points_only(points_only);
  return options;
}

StoredCells::StoredCells(const CellOptions& options, Space space)
  : _options{options}, _space{space} {
  *_coverer.mutable_options() = options;
}

size_t StoredCells::MostCells() const noexcept {
  constexpr size_t kPerWanted = 4;
  return kPerWanted * static_cast<size_t>(_options.max_cells());
}

StoredCells::Kind StoredCells::Read(const GeometryRow& row) {
  _point = S2CellId::None();
  _note = {};
  return _space == Space::Plane ? ReadOnPlane(row) : ReadOnGlobe(row);
}

StoredCells::Kind StoredCells::ReadOnPlane(const GeometryRow& row) {
  const auto ranges = RangesOf<2>(row);
  const auto box = FiniteBoxOf(ranges);
  if (!box) {
    return ranges.empty ? Kind::Nothing : Kind::Anywhere;
  }
  const auto scale = PlaneCells::ScaleOf(*box);
  if (IsWide(*box)) {
    _note = kWideTerm;
  } else if (MayHaveArea(row)) {
    _shape.Read(row);
    const auto centroid = CentroidOnGlobe(_shape);
    _note = centroid && box->Covers(*centroid) ? std::string_view{} : kAreaTerm;
  }
  if (box->low.x == box->high.x && box->low.y == box->high.y) {
    _point = PlaneCells::At(scale, box->low);
    return Kind::Point;
  }
  const auto range = RangeOf(scale, *box);
  const auto level = range.LevelFor(_options);
  if (range.CountAt(level) > MostCells()) {
    return Kind::Anywhere;
  }
  _cells.clear();
  range.AddTo(_cells, level);
  ordering::UnstableSort(std::span{_cells});
  return Kind::Cells;
}

StoredCells::Kind StoredCells::ReadOnGlobe(const GeometryRow& row) {
  if (row.IsPoint()) {
    const auto point = PointOf(row);
    if (point.empty) {
      return Kind::Nothing;
    }
    if (!std::isfinite(point.at[0]) || !std::isfinite(point.at[1])) {
      return Kind::Anywhere;
    }
    _point = S2CellId{PointAt({point.at[0], point.at[1]})};
    return Kind::Point;
  }
  if (const auto ranges = RangesOf<2>(row); !FiniteBoxOf(ranges)) {
    return ranges.empty ? Kind::Nothing : Kind::Anywhere;
  }
  _shape.Read(row);
  if (_shape.IsPoint()) {
    _point = S2CellId{_shape.At(0)};
    return Kind::Point;
  }
  if (const auto centroid = CentroidOnGlobe(_shape)) {
    const auto point = PointAt(*centroid);
    _point = _shape.Contains(point) ? S2CellId::None() : S2CellId{point};
  }
  if (const auto range = _face.Read(_shape.Points())) {
    constexpr int kSmallLevel = 10;
    if (const auto level = range->LevelFor(_options);
        level >= std::max(kSmallLevel, _options.min_level()) &&
        range->CountAt(level) <= MostCells()) {
      _cells.clear();
      range->AddTo(_cells, level);
    } else if (!_face.Cover(*range, _shape.Runs(), _options, MostCells(),
                            _cells)) {
      return Kind::Anywhere;
    }
    ordering::UnstableSort(std::span{_cells});
    return Kind::Cells;
  }
  _coverer.GetCovering(MakeS2ShapeIndexRegion(&_shape.Index()), &_cells);
  return _cells.size() > MostCells() ? Kind::Anywhere : Kind::Cells;
}

CellSearch::CellSearch(const CellOptions& options, const Asked& asked,
                       std::vector<std::string_view> markers)
  : _options{options}, _asked{asked}, _markers{std::move(markers)} {}

void CellSearch::AddFirstCells(CellRegion& region, S2CellId cell) {
  if (_first.size() > kMostFirstCells) {
    return;
  }
  if (cell.level() >= _options.min_level()) {
    _first.push_back(cell.parent(_options.min_level()));
    return;
  }
  for (auto child = cell.child_begin(); child != cell.child_end();
       child = child.next()) {
    if (region.MayMeet(child)) {
      AddFirstCells(region, child);
    }
  }
}

CellSearch::ptr CellSearch::Begin(std::unique_ptr<CellSearch> search,
                                  std::span<const S2CellId> bounds) {
  auto& first = search->_first;
  const auto region = search->Open(/*points_only=*/false);
  for (const auto cell : bounds) {
    search->AddFirstCells(*region, cell);
  }
  if (first.size() > kMostFirstCells) {
    return nullptr;
  }
  ordering::UnstableSort(std::span{first});
  containers::Unique(first);
  return search;
}

CellSearch::ptr CellSearch::OnPlane(const CellOptions& options,
                                    const GeometryRow& row, Extent extent,
                                    double distance) {
  const auto box = FiniteBoxOf(RangesOf<2>(row));
  if (!box) {
    return nullptr;
  }
  const Asked asked{.box = *box,
                    .reach = distance,
                    .extent = extent,
                    .space = StoredCells::Space::Plane,
                    .on_globe = false};
  if (extent == Extent::Farthest) {
    auto search = std::make_unique<FarthestSearch>(options, asked);
    const auto cells = search->Around();
    return Begin(std::move(search), cells);
  }
  auto reached = Reaching(*box, extent);
  std::unique_ptr<PlaneShape> shape;
  if (extent == Extent::Shape) {
    shape = std::make_unique<PlaneShape>(row);
    shape->PrepareToShare();
  } else if (extent == Extent::Vertex) {
    const auto vertex = PlaneShape{row}.At(0);
    reached = {vertex, vertex};
  }
  auto search = std::make_unique<PlaneSearch>(
    options, asked, Widened(reached, distance), std::move(shape), distance);
  const auto cells = search->Around();
  return Begin(std::move(search), cells);
}

CellSearch::ptr CellSearch::OnMapOfGlobe(const CellOptions& options,
                                         const GeometryRow& row, Extent extent,
                                         S1ChordAngle distance) {
  const auto box = FiniteBoxOf(RangesOf<2>(row));
  if (!box) {
    return nullptr;
  }
  auto place = PlaceOf(row, extent);
  std::vector<std::string_view> markers{StoredCells::kAnywhereTerm,
                                        StoredCells::kWideTerm};
  if (extent == Extent::Centroid) {
    markers.push_back(StoredCells::kAreaTerm);
  }
  const auto bounds =
    place.Within(distance + S1ChordAngle::Radians(kBulge))->GetRectBound();
  const auto west = bounds.lng_lo().degrees();
  const auto east = bounds.lng_hi().degrees();
  Boxes boxes;
  const auto add = [&](double from, double to) {
    boxes.push_back(
      {{from, bounds.lat_lo().degrees()}, {to, bounds.lat_hi().degrees()}});
  };
  if (bounds.lng().is_full()) {
    add(-180, 180);
  } else if (bounds.lng().is_inverted()) {
    add(west, 180);
    add(-180, east);
  } else {
    add(west, east);
  }
  auto search = std::make_unique<MapSearch>(
    options,
    Asked{.box = *box,
          .reach = distance.length2(),
          .extent = extent,
          .space = StoredCells::Space::Plane,
          .on_globe = true},
    std::move(markers), std::move(boxes), std::move(place));
  const auto cells = search->Around();
  return Begin(std::move(search), cells);
}

CellSearch::ptr CellSearch::OnGlobe(const CellOptions& options,
                                    const GeometryRow& row, Extent extent,
                                    S1ChordAngle distance) {
  const auto box = FiniteBoxOf(RangesOf<2>(row));
  if (!box) {
    return nullptr;
  }
  const Asked asked{.box = *box,
                    .reach = distance.length2(),
                    .extent = extent,
                    .space = StoredCells::Space::Globe,
                    .on_globe = true};
  auto place = PlaceOf(row, extent);
  if (!place.point) {
    if (auto edges = FaceEdges::Of(*place.shape, distance.ToAngle())) {
      constexpr double kSmallestCell = 1e-9;
      auto surroundings =
        distance.radians() > kSmallestCell ? place.Within(distance) : nullptr;
      auto search = std::make_unique<FaceSearch>(
        options, asked, std::move(place), *std::move(edges),
        std::move(surroundings));
      const auto cells = search->Around();
      return Begin(std::move(search), cells);
    }
  }
  auto search =
    std::make_unique<GlobeSearch>(options, asked, std::move(place), distance);
  const auto cells = search->Around();
  return Begin(std::move(search), cells);
}

}  // namespace irs::geo
