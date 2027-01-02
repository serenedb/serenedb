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
#include <s2/s2metrics.h>
#include <s2/s2shape_index_buffered_region.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <optional>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/cell_coverer.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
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

bool CanBeFound(const Point& point) noexcept {
  constexpr double kFarthest = PowerOf2(500);
  return std::abs(point.x) <= kFarthest && std::abs(point.y) <= kFarthest;
}

std::optional<Box> BoxToFind(const RangesSink<2>& sink) noexcept {
  const auto& [x, y] = sink.ranges;
  if (x.nan || y.nan || x.IsEmpty() || y.IsEmpty()) {
    return std::nullopt;
  }
  const Box box{{x.min, y.min}, {x.max, y.max}};
  return CanBeFound(box.low) && CanBeFound(box.high) ? std::optional{box}
                                                     : std::nullopt;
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
    distance * (1 - kSlack) - kSlack * (left.Magnitude() + right.Magnitude()),
    0.0);
}

using Boxes = absl::InlinedVector<Box, 2>;

bool SurroundsAny(const Boxes& bounds, const Box& box) noexcept {
  return absl::c_any_of(bounds, [&](const Box& own) {
    return own.low.x < box.low.x && own.low.y < box.low.y &&
           own.high.x > box.high.x && own.high.y > box.high.y;
  });
}

bool MeetsAny(const Boxes& bounds, const Box& box) noexcept {
  return absl::c_any_of(bounds, [&](const Box& own) { return own.Meets(box); });
}

Point FarthestGap(const Box& left, const Box& right) noexcept {
  return {std::max(left.high.x - right.low.x, right.high.x - left.low.x),
          std::max(left.high.y - right.low.y, right.high.y - left.low.y)};
}

double LongestGap(const Box& left, const Box& right) noexcept {
  const auto [dx, dy] = FarthestGap(left, right);
  return std::sqrt(dx * dx + dy * dy);
}

double WithSlack(double distance) noexcept {
  return Box{}.Widened(distance).high.x;
}

constexpr Effort OnPlane(bool points_only) noexcept {
  return points_only ? Effort{.rows_to_split = 256,
                              .joins_ends = true,
                              .decides_keys = true}
                     : Effort{};
}

constexpr Effort OnGlobe(bool are_cheap) noexcept {
  return {.rows_to_split = are_cheap ? 64U : 32U, .nearest_at_once = 16};
}

constexpr CellPlace InsideIf(bool is_inside) noexcept {
  return is_inside ? CellPlace::Inside : CellPlace::Unsure;
}

class CircleRegion final : public CellRegion {
 public:
  CircleRegion(const Point& middle, double distance, bool points_only)
    : _middle{middle, middle},
      _distance{distance},
      _farthest{WithSlack(distance)},
      _points_only{points_only} {}

  Effort WorthwhileEffort() const noexcept final {
    return OnPlane(_points_only);
  }

  CellPlace Locate(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    if (DistanceTo(box) > _farthest) {
      return CellPlace::Outside;
    }
    return InsideIf(LongestGap(_middle, box) <=
                    LeastOf(_distance, box, _middle));
  }

  double DistanceTo(S2CellId cell) final {
    return DistanceTo(PlaneCells::BoxOf(cell));
  }

 private:
  double DistanceTo(const Box& box) const noexcept {
    const auto distance = DistanceBetween(box, _middle);
    return box.IsFinite() ? LeastOf(distance, box, _middle) : distance;
  }

  Box _middle;
  double _distance;
  double _farthest;
  bool _points_only;
};

class PlaneRegion final : public CellRegion {
 public:
  PlaneRegion(const Boxes& bounds, const PlaneShape* shape, double distance,
              bool points_only)
    : _bounds{bounds},
      _shape{shape},
      _distance{distance},
      _points_only{points_only} {}

  Effort WorthwhileEffort() const noexcept final {
    if (_shape && !_shape->HasAreas() && _distance == 0) {
      return {.rows_to_split = 32};
    }
    auto effort = OnPlane(_points_only);
    if (!_shape) {
      effort.sure_per_unsure = 4;
    }
    return effort;
  }

  CellPlace Locate(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    if (!MeetsAny(_bounds, box)) {
      return CellPlace::Outside;
    }
    if (!_shape) {
      return InsideIf(SurroundsAny(_bounds, box));
    }
    if (!box.IsFinite()) {
      return CellPlace::Unsure;
    }
    const auto center = CenterOf(box);
    const auto holds_center = [&] {
      return _shape->HasAreas() && _shape->Locate(center) != Location::Exterior;
    };
    if (!MeetsEdges(box.Widened(_distance))) {
      return holds_center() ? CellPlace::Inside : CellPlace::Outside;
    }
    if (_distance == 0) {
      return CellPlace::Unsure;
    }
    const auto certain = LeastOf(_distance, box, _bounds[0]);
    if (LongestGap(box, box) <= 2 * certain) {
      const auto limit = certain * certain;
      const auto [squared, from, to] = _edges.Find(*_shape, center, limit);
      if (squared < limit) {
        const auto foot = EdgeFoot{center, from, to}.At();
        if (LongestGap({foot, foot}, box) <= certain) {
          return CellPlace::Inside;
        }
      }
    }
    return InsideIf(holds_center() && !MeetsEdges(box));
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
    if (_shape) {
      distance = std::max(distance, NearestTo(box).distance);
    }
    return LeastOf(distance, box, _bounds[0]);
  }

 private:
  static Point CenterOf(const Box& box) noexcept {
    return {box.low.x / 2 + box.high.x / 2, box.low.y / 2 + box.high.y / 2};
  }

  Nearest NearestTo(const Box& box) {
    const std::array<double, 5> xs{box.low.x, box.high.x, box.high.x, box.low.x,
                                   box.low.x};
    const std::array<double, 5> ys{box.low.y, box.low.y, box.high.y, box.high.y,
                                   box.low.y};
    _square.Clear();
    _square.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
    _square.Part({{duckdb::const_data_ptr_cast(xs.data()),
                   duckdb::const_data_ptr_cast(ys.data()), nullptr, nullptr},
                  sizeof(double),
                  xs.size()});
    return _distances.Between(_square, *_shape);
  }

  bool MeetsEdges(const Box& box) {
    return geo::MeetsEdges(
      _shape->Tree(), [&](uint32_t vertex) { return _shape->At(vertex); }, box,
      _open);
  }

  const Boxes& _bounds;
  const PlaneShape* _shape;
  double _distance;
  bool _points_only;
  std::vector<EdgeTree::Node> _open;
  PlaneShape _square;
  PlaneDistance _distances;
  NearestEdge _edges;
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
  PlaneSearch(const Asked& asked, const Box& bounds,
              std::shared_ptr<const PlaneShape> shape, double distance)
    : CellSearch{asked, {Mark::Anywhere}},
      _bounds{bounds},
      _shape{std::move(shape)},
      _distance{distance} {}

  std::vector<S2CellId> Around() const { return CellsAround(_bounds); }

  std::unique_ptr<CellRegion> Open(bool points_only) const final {
    if (_shape && _shape->VertexCount() == 1) {
      return std::make_unique<CircleRegion>(_shape->At(0), _distance,
                                            points_only);
    }
    return std::make_unique<PlaneRegion>(_bounds, _shape.get(), _distance,
                                         points_only);
  }

 private:
  Boxes _bounds;
  std::shared_ptr<const PlaneShape> _shape;
  double _distance;
};

class FarthestRegion final : public CellRegion {
 public:
  FarthestRegion(const Box& own, double distance)
    : _own{own}, _distance{distance}, _farthest{WithSlack(distance)} {}

  CellPlace Locate(S2CellId cell) final {
    const auto box = PlaneCells::BoxOf(cell);
    if (DistanceTo(box) > _farthest) {
      return CellPlace::Outside;
    }
    return InsideIf(LongestGap(_own, box) <= LeastOf(_distance, box, _own));
  }

  double DistanceTo(S2CellId cell) final {
    return DistanceTo(PlaneCells::BoxOf(cell));
  }

 private:
  double DistanceTo(const Box& box) const noexcept {
    const auto distance =
      std::max({_own.high.x - box.high.x, box.low.x - _own.low.x,
                _own.high.y - box.high.y, box.low.y - _own.low.y, 0.0});
    return box.IsFinite() ? LeastOf(distance, box, _own) : distance;
  }

  Box _own;
  double _distance;
  double _farthest;
};

class FarthestSearch final : public CellSearch {
 public:
  explicit FarthestSearch(const Asked& asked)
    : CellSearch{asked, {Mark::Anywhere}},
      _own{asked.box},
      _distance{asked.reach} {}

  std::vector<S2CellId> Around() const {
    const auto box = Box{{_own.high.x - _distance, _own.high.y - _distance},
                         {_own.low.x + _distance, _own.low.y + _distance}}
                       .Widened(std::numeric_limits<double>::min());
    return box.low.x <= box.high.x && box.low.y <= box.high.y
             ? CellsAround({box})
             : std::vector<S2CellId>{};
  }

  std::unique_ptr<CellRegion> Open(bool) const final {
    return std::make_unique<FarthestRegion>(_own, _distance);
  }

 private:
  Box _own;
  double _distance;
};

S1ChordAngle Angle(double radians) {
  constexpr double kExact = 3;
  return S1ChordAngle::Radians(std::min(radians, kExact));
}

struct GlobePlace {
  bool IsEverywhere() const { return !point && shape->IsEverywhere(); }

  std::unique_ptr<const S2Region> Within(S1ChordAngle distance) const {
    const auto reach = std::min(distance, S1ChordAngle::Straight());
    if (point) {
      return std::make_unique<S2Cap>(*point, reach);
    }
    return std::make_unique<S2ShapeIndexBufferedRegion>(&shape->Index(), reach);
  }

  std::shared_ptr<const GlobeShape> shape;
  std::optional<S2Point> point;
};

GlobePlace PlaceOf(const GeometryRow& row, Extent extent,
                   std::shared_ptr<const GlobeShape> shape) {
  if (!shape) {
    auto own = std::make_shared<GlobeShape>();
    own->Read(row);
    shape = std::move(own);
  }
  std::optional<S2Point> point;
  if (extent == Extent::Centroid) {
    point = PointAt(*CentroidOnGlobe(*shape));
  } else if (shape->IsPoint()) {
    point = shape->At(0);
  }
  return {std::move(shape), point};
}

struct ReachAround {
  ReachAround(const GlobePlace& place, const SearchReach& wanted)
    : ReachAround{
        wanted,
        LatitudesWithin(
          place.point
            ? R1Interval::FromPoint(S2LatLng::Latitude(*place.point).radians())
            : BoundsOnGlobe(*place.shape).lat(),
          wanted.globe.ReachOf(wanted.distance, wanted.use_spheroid))} {}

  S1ChordAngle farthest;
  GlobeReach reach;

 private:
  ReachAround(const SearchReach& wanted, const R1Interval& latitudes)
    : farthest{
        wanted.globe.ReachOf(wanted.distance, wanted.use_spheroid, latitudes)},
      reach{wanted.globe, wanted.distance, wanted.use_spheroid, latitudes} {}
};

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
    return std::max(distance,
                    Of(bounds.center()) - bounds.GetRadius().radians());
  }

  double Of(const S2Point& point) {
    if (_place.point) {
      return point.Angle(*_place.point);
    }
    S2ClosestEdgeQuery::PointTarget target{point};
    return Query().GetDistance(&target).radians();
  }

  bool Surrounds(const S2Point& middle, double around) {
    constexpr double kSlack = 1e-13;
    if (!_place.shape->HasAreas() || !_place.shape->Contains(middle)) {
      return false;
    }
    if (!_edges) {
      _edges.emplace(&_place.shape->Index());
      _edges->mutable_options()->set_include_interiors(false);
    }
    S2ClosestEdgeQuery::PointTarget target{middle};
    return _edges->GetDistance(&target).radians() > around + kSlack;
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
  std::optional<S2ClosestEdgeQuery> _edges;
};

class KnownReach {
 public:
  KnownReach(const GlobePlace& place, const GlobeReach& reach) noexcept
    : _place{place},
      _reach{reach},
      _farthest{std::sqrt(reach.possible_gap)},
      _certain{std::sqrt(reach.certain_gap)},
      _anywhere{place} {}

  bool DecidesPoints(double around) const noexcept {
    return _reach.certain > around ||
           (!_place.point && _place.shape->HasAreas());
  }

  CellPlace Locate(const S2Point& middle, double around) {
    if (_place.point) {
      const auto gap = std::sqrt((middle - *_place.point).Norm2());
      return gap - around > _farthest ? CellPlace::Outside
                                      : InsideIf(gap + around <= _certain);
    }
    const auto* const portrait = _place.shape->Drawn();
    if (!portrait || !GlobeDrawing::Shows(portrait->frame, middle)) {
      const auto away = _anywhere.Of(middle);
      return away - around > _reach.possible
               ? CellPlace::Outside
               : InsideIf(away + around <= _reach.certain ||
                          _anywhere.Surrounds(middle, around));
    }
    const auto is_near =
      _distance.IsNear(*_place.shape, middle, _reach, around);
    return is_near == std::optional{false}
             ? CellPlace::Outside
             : InsideIf(is_near == std::optional{true});
  }

  CellPlace Locate(const S2Cap& around, double margin) {
    return Locate(around.center(), around.GetRadius().radians() + margin);
  }

 private:
  const GlobePlace& _place;
  const GlobeReach& _reach;
  double _farthest;
  double _certain;
  GlobeDistance _distance;
  DistanceToPlace _anywhere;
};

constexpr double kSlackOnGlobe = 1e-14;

double AroundKeyOnGlobe() noexcept {
  return S2::kMaxDiag.GetValue(S2CellId::kMaxLevel);
}

double WidthOnGlobe(const Box& rows) noexcept {
  return S1Angle::Degrees(
           std::hypot(rows.high.x - rows.low.x, rows.high.y - rows.low.y))
    .radians();
}

template<typename LocateAround>
void LocateKeysOfMap(CellRegion& region, std::span<const S2CellId> keys,
                     CellPlace* places, LocateAround&& locate) {
  constexpr size_t kAtOnce = 64;
  std::array<Point, kAtOnce> corners;
  std::array<double, kAtOnce> widths;
  std::array<S2Point, kAtOnce> points;
  while (!keys.empty()) {
    const auto count = std::min(keys.size(), kAtOnce);
    bool are_leaves = true;
    for (size_t at = 0; at != count; ++at) {
      const auto box = PlaneCells::BoxOf(keys[at]);
      are_leaves &= keys[at].is_leaf() && box.IsFinite();
      corners[at] = box.low;
      widths[at] = WidthOnGlobe(box) + kSlackOnGlobe;
    }
    if (!are_leaves) {
      for (size_t at = 0; at != count; ++at) {
        places[at] = region.Locate(keys[at]);
      }
    } else {
      PointsAt(std::span{corners}.first(count), points.data());
      for (size_t at = 0; at != count; ++at) {
        places[at] = locate(points[at], widths[at]);
      }
    }
    keys = keys.subspan(count);
    places += count;
  }
}

std::optional<Box> LonLatOf(S2CellId cell) noexcept {
  const auto box = PlaneCells::BoxOf(cell);
  const Box rows{{std::max(box.low.x, -180.0), std::max(box.low.y, -90.0)},
                 {std::min(box.high.x, 180.0), std::min(box.high.y, 90.0)}};
  return rows.low.x <= rows.high.x && rows.low.y <= rows.high.y
           ? std::optional{rows}
           : std::nullopt;
}

class DiscRegion final : public CellRegion {
 public:
  static constexpr double kFarthest = 1.5;

  DiscRegion(const Boxes& bounds, const S2Point& middle,
             const GlobeReach& reach, double bulge)
    : _bounds{bounds},
      _middle{middle},
      _degrees{DegreesOf(middle)},
      _across{std::sqrt(middle.x() * middle.x() + middle.y() * middle.y())},
      _reach{reach},
      _farthest{std::sqrt(reach.possible_gap) + bulge},
      _certain{std::sqrt(reach.certain_gap) - bulge},
      _bulge{bulge} {}

  Effort WorthwhileEffort() const noexcept final {
    auto effort = OnGlobe(true);
    effort.decides_keys = true;
    return effort;
  }

  CellPlace Locate(S2CellId cell) final {
    const auto rows = LonLatOf(cell);
    if (!rows || !MeetsAny(_bounds, *rows)) {
      return CellPlace::Outside;
    }
    const auto gap = GapTo(*rows);
    if (gap > _farthest * _farthest) {
      return CellPlace::Outside;
    }
    if (std::sqrt(gap) + WidthOnGlobe(*rows) + kSlackOnGlobe <= _certain) {
      return CellPlace::Inside;
    }
    if (cell.is_leaf() || SurroundsOpposite(*rows)) {
      return CellPlace::Unsure;
    }
    const auto& [low, high] = *rows;
    const std::array<Point, 4> corners{low, Point{high.x, low.y}, high,
                                       Point{low.x, high.y}};
    std::array<S2Point, 4> places;
    PointsAt(corners, places.data());
    return InsideIf(absl::c_all_of(places, [&](const S2Point& corner) {
      return _bulge == 0 ? _reach.Holds(_middle, corner) == std::optional{true}
                         : std::sqrt((corner - _middle).Norm2()) <= _certain;
    }));
  }

  void LocateKeys(std::span<const S2CellId> keys, CellPlace* places) final {
    LocateKeysOfMap(
      *this, keys, places, [&](const S2Point& point, double around) {
        const auto gap = std::sqrt((point - _middle).Norm2());
        return gap - around > _farthest ? CellPlace::Outside
                                        : InsideIf(gap + around <= _certain);
      });
  }

  double DistanceTo(S2CellId cell) final {
    const auto rows = LonLatOf(cell);
    return rows ? AtLeast(
                    2 * std::asin(std::min(std::sqrt(GapTo(*rows)) / 2, 1.0)) -
                    _bulge)
                : std::numeric_limits<double>::infinity();
  }

 private:
  static double Radians(double degrees) noexcept {
    return S1Angle::Degrees(degrees).radians();
  }

  bool SurroundsOpposite(const Box& rows) const noexcept {
    return absl::c_any_of(std::array{-180.0, 180.0}, [&](double opposite) {
      return rows.low.x < _degrees.x + opposite &&
             _degrees.x + opposite < rows.high.x;
    });
  }

  double LeastTurn(const Box& rows) const noexcept {
    const auto west = rows.low.x - _degrees.x;
    const auto east = rows.high.x - _degrees.x;
    if ((west <= 0 && east >= 0) || west <= -360 || east >= 360) {
      return 0;
    }
    const auto turn = [](double longitude) {
      const auto size = std::abs(longitude);
      return std::min(size, 360 - size);
    };
    return Radians(std::min(turn(west), turn(east)));
  }

  double GapTo(const Box& rows) const noexcept {
    const auto turn = LeastTurn(rows);
    const auto cosine = std::cos(turn);
    const auto sine = std::sin(turn);
    const auto gap_at = [&](double latitude) {
      const auto across = std::cos(latitude);
      return (S2Point{across * cosine, across * sine, std::sin(latitude)} -
              S2Point{_across, 0, _middle.z()})
        .Norm2();
    };
    const auto low = Radians(rows.low.y);
    const auto high = Radians(rows.high.y);
    if (cosine < 0) {
      return std::min(gap_at(low), gap_at(high));
    }
    return gap_at(
      std::clamp(std::atan2(_middle.z(), _across * cosine), low, high));
  }

  const Boxes& _bounds;
  S2Point _middle;
  Point _degrees;
  double _across;
  GlobeReach _reach;
  double _farthest;
  double _certain;
  double _bulge;
};

class MapRegion final : public CellRegion {
 public:
  MapRegion(const Boxes& bounds, const GlobePlace& place, const S2Cap& around,
            const ReachAround& reach, double bulge)
    : _bounds{bounds},
      _around{around},
      _distance{place},
      _known{place, reach.reach},
      _bulge{bulge} {}

  Effort WorthwhileEffort() const noexcept final {
    constexpr double kWidthOfKey = 2e-8;
    auto effort = OnGlobe(true);
    effort.decides_keys = _known.DecidesPoints(kWidthOfKey + _bulge);
    return effort;
  }

  CellPlace Locate(S2CellId cell) final {
    if (!MeetsAny(_bounds, PlaneCells::BoxOf(cell))) {
      return CellPlace::Outside;
    }
    const auto rows = RowsOf(cell);
    return rows ? _known.Locate(rows->GetCapBound(), _bulge)
                : CellPlace::Outside;
  }

  void LocateKeys(std::span<const S2CellId> keys, CellPlace* places) final {
    LocateKeysOfMap(*this, keys, places,
                    [&](const S2Point& point, double around) {
                      return _known.Locate(point, around + _bulge);
                    });
  }

  double DistanceTo(S2CellId cell) final {
    const auto rows = RowsOf(cell);
    return rows ? DistanceTo(*rows) : std::numeric_limits<double>::infinity();
  }

 private:
  double DistanceTo(const S2LatLngRect& rows) {
    return AtLeast(_distance.Of(rows, _around) - _bulge);
  }

  static std::optional<S2LatLngRect> RowsOf(S2CellId cell) {
    const auto rows = LonLatOf(cell);
    return rows ? std::optional{S2LatLngRect{
                    S2LatLng::FromDegrees(rows->low.y, rows->low.x),
                    S2LatLng::FromDegrees(rows->high.y, rows->high.x)}}
                : std::nullopt;
  }

  const Boxes& _bounds;
  const S2Cap& _around;
  DistanceToPlace _distance;
  KnownReach _known;
  double _bulge;
};

class MapSearch final : public CellSearch {
 public:
  MapSearch(const Asked& asked, std::vector<Mark> marks, Boxes bounds,
            GlobePlace place, const ReachAround& reach)
    : CellSearch{asked, std::move(marks)},
      _bounds{std::move(bounds)},
      _place{std::move(place)},
      _around{_place.Within(S1ChordAngle::Zero())->GetCapBound()},
      _reach{reach} {
    _place.shape->PrepareToShare();
    _place.shape->Index().ForceBuild();
  }

  std::vector<S2CellId> Around() const { return CellsAround(_bounds); }

  std::unique_ptr<CellRegion> Open(bool points_only) const final {
    const auto bulge = points_only ? 0 : kBulge;
    if (_place.point && _reach.reach.possible < DiscRegion::kFarthest) {
      return std::make_unique<DiscRegion>(_bounds, *_place.point, _reach.reach,
                                          bulge);
    }
    return std::make_unique<MapRegion>(_bounds, _place, _around, _reach, bulge);
  }

 private:
  Boxes _bounds;
  GlobePlace _place;
  S2Cap _around;
  ReachAround _reach;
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
    FaceVertices::RangeOf(_vertices.face, _bounds).AddFewTo(cells);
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
             const S2Region* surroundings, const GlobeReach& reach,
             bool points_only)
    : _shape{*place.shape},
      _edges{edges},
      _surroundings{surroundings ? surroundings->Clone() : nullptr},
      _distance{place},
      _known{place, reach},
      _points_only{points_only} {}

  Effort WorthwhileEffort() const noexcept final {
    auto effort = OnGlobe(_points_only && (_surroundings || _shape.HasAreas()));
    effort.decides_keys = true;
    return effort;
  }

  CellPlace Locate(S2CellId cell) final {
    if (!_edges.Holds(cell)) {
      return CellPlace::Outside;
    }
    if (!_edges.MayMeet(cell, _open)) {
      return _shape.Contains(cell.ToPoint()) ? CellPlace::Inside
                                             : CellPlace::Outside;
    }
    if (!_surroundings) {
      return CellPlace::Unsure;
    }
    return cell.is_leaf() ? _known.Locate(cell.ToPoint(), AroundKeyOnGlobe())
                          : InsideIf(_surroundings->Contains(S2Cell{cell}));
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
  KnownReach _known;
  bool _points_only;
};

class FaceSearch final : public CellSearch {
 public:
  FaceSearch(const Asked& asked, GlobePlace place, FaceEdges edges,
             std::unique_ptr<const S2Region> surroundings,
             const GlobeReach& reach)
    : CellSearch{asked, {Mark::Anywhere}},
      _place{std::move(place)},
      _edges{std::move(edges)},
      _surroundings{std::move(surroundings)},
      _reach{reach} {
    _place.shape->PrepareToShare();
  }

  std::vector<S2CellId> Around() const { return _edges.Around(); }

  std::unique_ptr<CellRegion> Open(bool points_only) const final {
    return std::make_unique<FaceRegion>(_place, _edges, _surroundings.get(),
                                        _reach, points_only);
  }

 private:
  GlobePlace _place;
  FaceEdges _edges;
  std::unique_ptr<const S2Region> _surroundings;
  GlobeReach _reach;
};

class GlobeRegion final : public CellRegion {
 public:
  GlobeRegion(const GlobePlace& place, const S2Region& region,
              const S2Region& certain, const S2Cap& bounds,
              const GlobeReach& reach, bool points_only)
    : _place{place},
      _region{region.Clone()},
      _certain{certain.Clone()},
      _bounds{bounds},
      _distance{place},
      _known{place, reach},
      _points_only{points_only} {}

  Effort WorthwhileEffort() const noexcept final {
    auto effort = OnGlobe(_points_only);
    effort.decides_keys = _known.DecidesPoints(AroundKeyOnGlobe());
    return effort;
  }

  CellPlace Locate(S2CellId id) final {
    if (id.is_leaf()) {
      return _known.Locate(id.ToPoint(), AroundKeyOnGlobe());
    }
    const S2Cell cell{id};
    if (!_bounds.MayIntersect(cell) ||
        !(_place.point || _region->MayIntersect(cell))) {
      return CellPlace::Outside;
    }
    return InsideIf(_certain->Contains(cell));
  }

  double DistanceTo(S2CellId cell) final {
    return AtLeast(_distance.Of(S2Cell{cell}));
  }

 private:
  const GlobePlace& _place;
  std::unique_ptr<S2Region> _region;
  std::unique_ptr<S2Region> _certain;
  const S2Cap& _bounds;
  DistanceToPlace _distance;
  KnownReach _known;
  bool _points_only;
};

class GlobeSearch final : public CellSearch {
 public:
  GlobeSearch(const Asked& asked, GlobePlace place, const ReachAround& reach)
    : CellSearch{asked, {Mark::Anywhere}},
      _place{std::move(place)},
      _region{_place.Within(reach.farthest)},
      _certain{_place.Within(Angle(reach.reach.certain))},
      _bounds{_region->GetCapBound()},
      _reach{reach.reach} {
    _place.shape->PrepareToShare();
    _place.shape->Index().ForceBuild();
  }

  std::vector<S2CellId> Around() const {
    std::vector<S2CellId> cells;
    _region->GetCellUnionBound(&cells);
    return cells;
  }

  std::unique_ptr<CellRegion> Open(bool points_only) const final {
    return std::make_unique<GlobeRegion>(_place, *_region, *_certain, _bounds,
                                         _reach, points_only);
  }

 private:
  GlobePlace _place;
  std::unique_ptr<const S2Region> _region;
  std::unique_ptr<const S2Region> _certain;
  S2Cap _bounds;
  GlobeReach _reach;
};

constexpr double kMostDegrees = 0.5;
constexpr double kNearPole = 85;
constexpr Box kLonLat{{-180, -90}, {180, 90}};

struct LongestEdge {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    _has_edges = shape.type != duckdb::GeometryType::POINT &&
                 shape.type != duckdb::GeometryType::MULTIPOINT;
  }
  void Part(const Vertices& vertices) noexcept {
    for (duckdb::idx_t at = 1; _has_edges && at < vertices.size(); ++at) {
      const auto dx = std::abs(vertices.X(at) - vertices.X(at - 1));
      const auto dy = std::abs(vertices.Y(at) - vertices.Y(at - 1));
      longest = std::max({longest, dx, dy});
    }
  }
  void End() noexcept {}

  double longest = 0;

 private:
  bool _has_edges = false;
};

double WidthOf(const Box& box) noexcept {
  return std::max(box.high.x - box.low.x, box.high.y - box.low.y);
}

bool MayLeaveItsBox(const GeometryRow& row, const Box& box) {
  constexpr double kSurelyLessThanHalf = 90;
  const auto width = WidthOf(box);
  if (width > kSurelyLessThanHalf || box.low.y < -kNearPole ||
      box.high.y > kNearPole) {
    return true;
  }
  if (width <= kMostDegrees) {
    return false;
  }
  LongestEdge edges;
  row.Read(edges);
  return edges.longest > kMostDegrees;
}

std::optional<Box> BoxOnGlobe(const GlobeShape& shape) {
  const auto bounds = BoundsOnGlobe(shape);
  if (bounds.lng().is_full() || bounds.lng().is_inverted()) {
    return std::nullopt;
  }
  return Box{{bounds.lng_lo().degrees(), bounds.lat_lo().degrees()},
             {bounds.lng_hi().degrees(), bounds.lat_hi().degrees()}};
}

void NumberPoints(StoredCells::Space space, std::span<const Point> points,
                  uint64_t* numbers) {
  constexpr size_t kAtOnce = 64;
  struct Place {
    int face;
    int i;
    int j;
  };
  std::array<Place, kAtOnce> places;
  std::array<S2Point, kAtOnce> vectors;
  while (!points.empty()) {
    const auto count = std::min(points.size(), kAtOnce);
    if (space == StoredCells::Space::Plane) {
      for (size_t at = 0; at != count; ++at) {
        const auto& point = points[at];
        const auto scale = PlaneCells::ScaleOf({point, point});
        places[at] = {.face = scale,
                      .i = IndexOf(scale, point.x),
                      .j = IndexOf(scale, point.y)};
      }
    } else {
      PointsAt(points.first(count), vectors.data());
      for (size_t at = 0; at != count; ++at) {
        double u = 0;
        double v = 0;
        const auto face = S2::XYZtoFaceUV(vectors[at], &u, &v);
        places[at] = {.face = face,
                      .i = S2::STtoIJ(S2::UVtoST(u)),
                      .j = S2::STtoIJ(S2::UVtoST(v))};
      }
    }
    for (size_t at = 0; at != count; ++at) {
      const auto [face, i, j] = places[at];
      numbers[at] = CellOf(face, i, j).id();
    }
    points = points.subspan(count);
    numbers += count;
  }
}

bool MayHaveCentroidAside(const GeometryRow& row, const Box& box) {
  using enum duckdb::GeometryType;
  constexpr double kReserve = 2e-4;
  if (WidthOf(box) > kMostDegrees) {
    return true;
  }
  switch (row.Shape().type) {
    case POINT:
    case LINESTRING:
    case MULTIPOINT:
    case MULTILINESTRING:
      return false;
    default:
      return !HoldsCentroidOnGlobe(box, row, kReserve);
  }
}

void Merge(std::vector<FoundCells>& found, uint64_t least_inside) {
  ordering::UnstableSort(std::span{found},
                         [](const FoundCells& l, const FoundCells& r) {
                           return l.numbers.first < r.numbers.first;
                         });
  const auto join = [&] {
    size_t kept = 0;
    for (const auto& next : found) {
      if (kept != 0) {
        auto& last = found[kept - 1];
        if (last.Touches(next) && last.are_inside == next.are_inside) {
          last.numbers.last = std::max(last.numbers.last, next.numbers.last);
          last.rows += next.rows;
          continue;
        }
      }
      found[kept++] = next;
    }
    found.resize(kept);
  };
  join();
  bool are_mixed = false;
  for (auto& cells : found) {
    if (cells.are_inside && cells.rows < least_inside) {
      cells.are_inside = false;
      are_mixed = true;
    }
  }
  if (are_mixed) {
    join();
  }
}

}  // namespace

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

int PlaneCells::ScaleOf(const Box& box) noexcept {
  const auto magnitude = box.Magnitude();
  int scale = 0;
  while (scale != kLastScale && !(magnitude <= PowerOf2(kScales[scale]))) {
    ++scale;
  }
  return scale;
}

S2CellId PlaneCells::At(int scale, const Point& point) noexcept {
  return CellOf(scale, IndexOf(scale, point.x), IndexOf(scale, point.y));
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

uint32_t StoredCells::MostFor(const GeometryRow& row,
                              size_t vertices) const noexcept {
  constexpr uint32_t kFew = 4;
  constexpr uint32_t kMore = 8;
  constexpr size_t kSimple = 32;
  if (_max_cells != GeoOptions::kAutomatic) {
    return static_cast<uint32_t>(_max_cells);
  }
  return row.Shape().type == duckdb::GeometryType::POLYGON &&
             vertices <= kSimple
           ? kFew
           : kMore;
}

std::span<const uint64_t> StoredCells::Read(const GeometryRow& row) {
  _numbers.clear();
  if (_space == Space::Plane) {
    ReadOnPlane(row);
  } else {
    ReadOnGlobe(row);
  }
  return _numbers;
}

void StoredCells::AddCells() {
  S2CellUnion::Normalize(&_cells);
  for (const auto cell : _cells) {
    _numbers.push_back(cell.id());
  }
}

void StoredCells::ReadOnPlane(const GeometryRow& row) {
  const auto ranges = RangesOf<2>(row);
  const auto box = BoxToFind(ranges);
  if (!box) {
    return Add(ranges.empty ? Mark::Empty : Mark::Anywhere);
  }
  if (box->low == box->high) {
    _numbers.push_back(
      PlaneCells::At(PlaneCells::ScaleOf(*box), box->low).id());
    return;
  }
  auto covered = *box;
  if (kLonLat.Covers(*box)) {
    const bool may_leave = MayLeaveItsBox(row, *box);
    const bool may_be_aside = may_leave || MayHaveCentroidAside(row, *box);
    if (may_be_aside) {
      _shape.Read(row);
    }
    bool is_wide = false;
    if (may_leave) {
      const auto on_globe = BoxOnGlobe(_shape);
      is_wide = !on_globe;
      covered.Add(on_globe.value_or(*box));
    }
    if (is_wide) {
      Add(Mark::Wide);
    } else if (may_be_aside) {
      if (const auto centroid = CentroidOnGlobe(_shape);
          !centroid || !covered.Covers(*centroid)) {
        Add(Mark::CentroidAside);
      }
    }
  }
  const auto range = RangeOf(PlaneCells::ScaleOf(covered), covered);
  _cells.clear();
  range.AddTo(_cells, range.LevelFor(MostFor(row, ranges.size)));
  AddCells();
}

void StoredCells::ReadOnGlobe(const GeometryRow& row) {
  if (row.IsPoint()) {
    const auto point = PointOf(row);
    if (point.empty) {
      return Add(Mark::Empty);
    }
    const Point at{point.at[0], point.at[1]};
    if (!CanBeFound(at)) {
      return Add(Mark::Anywhere);
    }
    _numbers.push_back(CellOf(PointAt(at)).id());
    return;
  }
  if (const auto ranges = RangesOf<2>(row); !BoxToFind(ranges)) {
    return Add(ranges.empty ? Mark::Empty : Mark::Anywhere);
  }
  _shape.Read(row);
  if (_shape.IsPoint()) {
    _numbers.push_back(CellOf(_shape.At(0)).id());
    return;
  }
  if (_shape.IsEverywhere()) {
    return Add(Mark::Anywhere);
  }
  const bool are_connected =
    _coverer.Cover(_shape, MostFor(row, _shape.VertexCount()), _cells);
  const auto centroid = CentroidOnGlobe(_shape);
  const auto middle = centroid ? CellOf(PointAt(*centroid)) : S2CellId::None();
  const bool is_aside =
    !centroid || absl::c_none_of(_cells, [&](S2CellId cell) {
      return cell.contains(middle);
    });
  if (is_aside || !are_connected) {
    Add(Mark::Apart);
  }
  if (is_aside && centroid) {
    _numbers.push_back(middle.id());
  }
  AddCells();
}

bool StoredCells::ReadPoints(const GeometryRows& rows, duckdb::idx_t count,
                             std::vector<uint64_t>& numbers) const {
  const PointColumn points{rows, count};
  if (!points.IsReadable()) {
    return false;
  }
  constexpr size_t kAtOnce = 256;
  std::array<Point, kAtOnce> found;
  std::array<uint32_t, kAtOnce> places;
  numbers.resize(count);
  for (duckdb::idx_t begin = 0; begin < count; begin += kAtOnce) {
    size_t known = 0;
    for (auto row = begin; row != std::min<size_t>(count, begin + kAtOnce);
         ++row) {
      if (!points.IsValid(row)) {
        continue;
      }
      const auto point = points.At(row);
      if (CanBeFound(point)) {
        found[known] = point;
        places[known++] = static_cast<uint32_t>(row);
      } else {
        numbers[row] =
          NumberOf(PointColumn::IsEmpty(point) ? Mark::Empty : Mark::Anywhere);
      }
    }
    std::array<uint64_t, kAtOnce> own;
    NumberPoints(_space, std::span{found}.first(known), own.data());
    for (size_t at = 0; at != known; ++at) {
      numbers[places[at]] = own[at];
    }
  }
  return true;
}

void CellCover::AddLarger(S2CellId cell, int from_level) {
  for (int level = from_level; level < cell.level(); ++level) {
    _found.push_back({NumberRange::Of(cell.parent(level).id())});
    ++_larger;
  }
}

void CellCover::Visit(S2CellId cell, CellRegion& region, CountRows count_rows) {
  const auto place = region.Locate(cell);
  if (place == CellPlace::Outside) {
    return;
  }
  const auto range = NumberRange::Within(cell);
  const uint64_t held = count_rows(range);
  if (held == 0) {
    return;
  }
  const auto rows = static_cast<uint64_t>(
    std::ceil(static_cast<double>(held) * _rows.share_to_check));
  if (rows <= _effort.fewest_rows || cell.is_leaf() ||
      place == CellPlace::Inside) {
    const bool are_inside = place == CellPlace::Inside && _rows.match_inside;
    _taken_rows += OfAll(rows);
    _inside_rows += are_inside ? OfAll(rows) : 0;
    _found.push_back({range, held, are_inside});
  } else {
    _unsure_rows += OfAll(rows);
    _unsure.push_back({rows, held, cell});
    absl::c_push_heap(_unsure, Unsure::Fewer);
  }
}

bool CellCover::KnowsEnough() const noexcept {
  return _effort.decides_keys ||
         (_inside_rows >= static_cast<double>(_rows.least_inside) &&
          2 * _inside_rows >= _taken_rows + _unsure_rows);
}

bool CellCover::IsWorthIt(uint64_t rows) const noexcept {
  constexpr uint64_t kMostDoubtful = 128;
  constexpr double kShare = 32;
  const auto share =
    static_cast<uint64_t>((_taken_rows + _unsure_rows) / kShare);
  if (_rows.match_inside && KnowsEnough()) {
    return rows > std::clamp(share, _effort.fewest_rows,
                             std::min(_effort.rows_to_split, kMostDoubtful));
  }
  return rows > std::clamp(share, _effort.fewest_rows, _effort.rows_to_split) &&
         _unsure_rows >
           _taken_rows / static_cast<double>(_effort.sure_per_unsure);
}

void CellCover::Split(CellRegion& region, CountRows count_rows) {
  absl::c_pop_heap(_unsure, Unsure::Fewer);
  const auto [rows, held, cell] = _unsure.back();
  _unsure.pop_back();
  _unsure_rows -= OfAll(rows);
  ++_splits;
  bool is_own_next = !_rows.points_only;
  ForEachChild(cell, [&](S2CellId child) {
    if (is_own_next && child > cell) {
      is_own_next = false;
      const auto own = NumberRange::Of(cell.id());
      if (const uint64_t own_rows = count_rows(own); own_rows != 0) {
        _found.push_back({own, own_rows});
      }
    }
    Visit(child, region, count_rows);
  });
}

void CellCover::Refine(CellRegion& region, CountRows count_rows, size_t until) {
  while (_splits < until && MayImprove()) {
    Split(region, count_rows);
  }
}

uint64_t CellCover::WorkLeft() const noexcept {
  const bool goes_on = MayImprove();
  uint64_t work = _found.size() - _larger + _unsure.size();
  for (const auto& unsure : _unsure) {
    work += goes_on ? unsure.rows / _effort.rows_to_split : 0;
  }
  return work;
}

std::vector<CellCover> CellCover::Divide(size_t parts) && {
  ordering::UnstableSort(std::span{_found},
                         [](const FoundCells& l, const FoundCells& r) {
                           return l.numbers.first < r.numbers.first;
                         });
  const auto again =
    std::ranges::unique(_found, [](const FoundCells& l, const FoundCells& r) {
      return l.numbers == r.numbers;
    });
  _found.erase(again.begin(), again.end());
  const bool goes_on_splitting = MayImprove();
  ordering::UnstableSort(
    std::span{_unsure},
    [](const Unsure& l, const Unsure& r) { return l.cell < r.cell; });
  const auto work_of = [&](const Unsure& unsure) {
    return goes_on_splitting ? 1 + unsure.rows / _effort.rows_to_split : 1;
  };
  uint64_t work = _found.size();
  for (const auto& unsure : _unsure) {
    work += work_of(unsure);
  }
  const auto most = work / parts + 1;
  std::vector<CellCover> divided;
  work = most;
  const auto part_for = [&](uint64_t first, uint64_t more) -> CellCover& {
    if (work >= most) {
      work = 0;
      if (!divided.empty()) {
        divided.back()._reach.last = first - 1;
      }
      const uint64_t start = divided.empty() ? 0 : first;
      auto& part = divided.emplace_back(_rows, _effort);
      part._reach.first = start;
      part._inside_rows = _inside_rows;
      part._taken_rows = _taken_rows;
      part._unsure_rows = _unsure_rows;
    }
    work += more;
    return divided.back();
  };
  auto found = _found.begin();
  auto unsure = _unsure.begin();
  while (found != _found.end() || unsure != _unsure.end()) {
    if (unsure == _unsure.end() ||
        (found != _found.end() &&
         found->numbers.first < unsure->cell.range_min().id())) {
      const bool goes_on = found != _found.begin() && !divided.empty() &&
                           found->are_inside && found[-1].are_inside &&
                           found[-1].Touches(*found);
      auto& part = goes_on ? divided.back() : part_for(found->numbers.first, 1);
      part._found.push_back(*found++);
    } else {
      part_for(unsure->cell.range_min().id(), work_of(*unsure))
        ._unsure.push_back(*unsure);
      ++unsure;
    }
  }
  for (auto& part : divided) {
    const auto own = absl::c_accumulate(part._unsure, 0.0,
                                        [&](double sum, const Unsure& unsure) {
                                          return sum + OfAll(unsure.rows);
                                        });
    if (own > 0) {
      part._stands_for = _stands_for * _unsure_rows / own;
      part._most_splits =
        1 + static_cast<size_t>(static_cast<double>(_most_splits - _splits) *
                                own / _unsure_rows);
    }
    absl::c_make_heap(part._unsure, Unsure::Fewer);
  }
  return divided;
}

std::vector<FoundCells> CellCover::Take(bool by_key) && {
  for (const auto& unsure : _unsure) {
    _found.push_back({NumberRange::Within(unsure.cell), unsure.held});
  }
  Merge(_found, by_key          ? _effort.fewest_rows
                : KnowsEnough() ? _effort.least_together
                                : std::numeric_limits<uint64_t>::max());
  return std::move(_found);
}

CellCover CellSearch::Cover(CellRegion& region, const SearchedRows& rows,
                            CellCover::CountRows count_rows) const {
  CellCover cover{rows, region.EffortFor(rows)};
  auto previous = S2CellId::None();
  bool holds_rows = false;
  for (const auto cell : _first) {
    const bool is_next_face =
      previous == S2CellId::None() || previous.face() != cell.face();
    if (is_next_face) {
      const auto face = S2CellId::FromFace(cell.face());
      holds_rows = count_rows(NumberRange::Within(face)) != 0;
    }
    if (holds_rows && !rows.points_only) {
      cover.AddLarger(
        cell, is_next_face ? 0 : cell.GetCommonAncestorLevel(previous) + 1);
    }
    if (holds_rows) {
      cover.Visit(cell, region, count_rows);
    }
    previous = cell;
  }
  return cover;
}

CellSearch::ptr CellSearch::Begin(std::unique_ptr<CellSearch> search,
                                  std::span<const S2CellId> bounds) {
  auto& first = search->_first;
  first.assign(bounds.begin(), bounds.end());
  S2CellUnion::Normalize(&first);
  return search;
}

CellSearch::ptr CellSearch::OnPlane(
  const GeometryRow& row, Extent extent, double distance,
  std::shared_ptr<const PlaneShape> prepared) {
  const auto box = BoxToFind(RangesOf<2>(row));
  if (!box) {
    return nullptr;
  }
  const Asked asked{.box = *box,
                    .reach = distance,
                    .extent = extent,
                    .space = StoredCells::Space::Plane,
                    .on_globe = false};
  if (extent == Extent::Farthest) {
    auto search = std::make_unique<FarthestSearch>(asked);
    const auto cells = search->Around();
    return Begin(std::move(search), cells);
  }
  auto reached = Reaching(*box, extent);
  auto shape = extent == Extent::Shape ? std::move(prepared) : nullptr;
  if (extent == Extent::Shape && !shape) {
    shape = std::make_shared<const PlaneShape>(row);
    shape->PrepareToShare();
  } else if (extent == Extent::Vertex) {
    const auto vertex = PlaneShape{row}.At(0);
    reached = {vertex, vertex};
  }
  auto search = std::make_unique<PlaneSearch>(asked, reached.Widened(distance),
                                              std::move(shape), distance);
  const auto cells = search->Around();
  return Begin(std::move(search), cells);
}

CellSearch::ptr CellSearch::OnMapOfGlobe(
  const GeometryRow& row, Extent extent, const SearchReach& wanted,
  std::shared_ptr<const GlobeShape> prepared) {
  const auto box = BoxToFind(RangesOf<2>(row));
  if (!box) {
    return nullptr;
  }
  auto place = PlaceOf(row, extent, std::move(prepared));
  if (place.IsEverywhere()) {
    return nullptr;
  }
  const ReachAround reach{place, wanted};
  std::vector<Mark> marks{Mark::Anywhere, Mark::Wide};
  if (extent == Extent::Centroid) {
    marks.push_back(Mark::CentroidAside);
  }
  const auto bounds =
    place.Within(reach.farthest + S1ChordAngle::Radians(kBulge))
      ->GetRectBound();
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
    Asked{.box = *box,
          .reach = reach.farthest.length2(),
          .extent = extent,
          .space = StoredCells::Space::Plane,
          .on_globe = true},
    std::move(marks), std::move(boxes), std::move(place), reach);
  const auto cells = search->Around();
  return Begin(std::move(search), cells);
}

CellSearch::ptr CellSearch::OnGlobe(
  const GeometryRow& row, Extent extent, const SearchReach& wanted,
  std::shared_ptr<const GlobeShape> prepared) {
  const auto box = BoxToFind(RangesOf<2>(row));
  if (!box) {
    return nullptr;
  }
  auto place = PlaceOf(row, extent, std::move(prepared));
  if (place.IsEverywhere()) {
    return nullptr;
  }
  const ReachAround reach{place, wanted};
  const Asked asked{.box = *box,
                    .reach = reach.farthest.length2(),
                    .extent = extent,
                    .space = StoredCells::Space::Globe,
                    .on_globe = true};
  if (!place.point) {
    if (auto edges = FaceEdges::Of(*place.shape, reach.farthest.ToAngle())) {
      constexpr double kFewMetres = 1e-6;
      auto surroundings = reach.farthest.radians() > kFewMetres
                            ? place.Within(Angle(reach.reach.certain))
                            : nullptr;
      auto search =
        std::make_unique<FaceSearch>(asked, std::move(place), *std::move(edges),
                                     std::move(surroundings), reach.reach);
      const auto cells = search->Around();
      return Begin(std::move(search), cells);
    }
  }
  auto search = std::make_unique<GlobeSearch>(asked, std::move(place), reach);
  const auto cells = search->Around();
  return Begin(std::move(search), cells);
}

}  // namespace irs::geo
