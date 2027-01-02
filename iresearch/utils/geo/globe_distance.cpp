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

#include "iresearch/utils/geo/globe_distance.hpp"

#include <s2/s2edge_crosser.h>
#include <s2/s2edge_crossings.h>
#include <s2/s2edge_distances.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2latlng_rect_bounder.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <numbers>

#include "iresearch/utils/geo/globe_covers.hpp"

namespace irs::geo {
namespace {

constexpr double kReachSlack = 1e-9;
constexpr double kDrawingSlack = 1e-13;

constexpr double kInfinity = std::numeric_limits<double>::infinity();
constexpr double kFarther = 3;

double SineOf(double gap) noexcept {
  const auto squared = gap - gap * gap / 4;
  return gap <= 2 ? squared : gap < 4 ? 2 - squared : gap == 4 ? 2 : kFarther;
}

double GapOf(double sine) noexcept {
  return sine <= 1 ? 2 * sine / (1 + std::sqrt(1 - sine))
                   : 2 + 2 * std::sqrt(sine - 1);
}

struct Candidate {
  double gap;
  double sine;
  uint32_t vertex;
  uint32_t corner;
  bool in_edge;
};

double SineToArc(const S2Point& point, const S2Point& from,
                 const S2Point& to) noexcept {
  const auto across = (from + to).CrossProd(to - from);
  const auto height = (point - from).DotProd(across);
  return height * height / across.Norm2();
}

bool FindNearestCorner(const GlobeShape& vertices,
                       const EdgeTreeParts::Leaf& vertex_leaf,
                       const GlobeShape& edges,
                       const EdgeTreeParts::Leaf& edge_leaf,
                       Candidate& nearest) noexcept {
  bool is_found = false;
  const auto count = edge_leaf.edges;
  const auto corners = count + (edge_leaf.connected ? 1 : 0);
  const auto* corner = edges.Points().data() + edge_leaf.first;
  std::array<double, EdgeTreeParts::kFanout> lengths;
  for (uint32_t edge = 0; edge + 1 < corners; ++edge) {
    lengths[edge] = (corner[edge + 1] - corner[edge]).Norm2();
  }
  const auto vertex_count = vertex_leaf.edges + (vertex_leaf.connected ? 1 : 0);
  for (uint32_t at = 0; at != vertex_count; ++at) {
    const auto vertex = vertex_leaf.first + at;
    const auto point = vertices.At(vertex);
    std::array<double, EdgeTreeParts::kFanout + 1> gaps;
    for (uint32_t end = 0; end != corners; ++end) {
      gaps[end] = (point - corner[end]).Norm2();
    }
    for (uint32_t end = 0; end != corners; ++end) {
      if (gaps[end] < nearest.gap) {
        nearest = {.gap = gaps[end],
                   .sine = SineOf(gaps[end]),
                   .vertex = vertex,
                   .corner = edge_leaf.first + end,
                   .in_edge = false};
        is_found = true;
      }
    }
    if (!edge_leaf.connected) {
      continue;
    }
    uint32_t inside = 0;
    for (uint32_t edge = 0; edge != count; ++edge) {
      const auto from = gaps[edge];
      const auto to = gaps[edge + 1];
      const auto length = lengths[edge];
      const auto ahead = 2 * (from + length - to) - from * length;
      const auto back = 2 * (to + length - from) - to * length;
      inside |= uint32_t{std::min(ahead, back) > 0} << edge;
    }
    for (; inside != 0; inside &= inside - 1) {
      const auto edge = static_cast<uint32_t>(std::countr_zero(inside));
      if (const auto sine = SineToArc(point, corner[edge], corner[edge + 1]);
          sine < nearest.sine) {
        nearest = {.gap = GapOf(sine),
                   .sine = sine,
                   .vertex = vertex,
                   .corner = edge_leaf.first + edge,
                   .in_edge = true};
        is_found = true;
      }
    }
  }
  return is_found;
}

class Closest {
 public:
  using Leaf = EdgeTreeParts::Leaf;

  Closest(const GlobeShape& left, const GlobeShape& right,
          double limit) noexcept
    : _left{left},
      _right{right},
      _nearest{.gap = limit, .sine = SineOf(limit)} {}

  static double Bound(const SpaceBox& left, const SpaceBox& right) noexcept {
    return left.SquaredDistance(right);
  }

  double Limit() const noexcept { return _nearest.gap; }

  bool MayCross() const noexcept {
    return !_left.IsPoint() && !_right.IsPoint() &&
           BoundsOf(_left).SquaredDistance(BoundsOf(_right)) == 0;
  }

  bool Look(const Leaf& left, const Leaf& right, bool may_cross) {
    if (may_cross && left.connected && right.connected &&
        FindCrossing(left, right)) {
      return true;
    }
    if (FindNearestCorner(_left, left, _right, right, _nearest)) {
      _is_found = true;
      _vertex_is_left = true;
    }
    if (left.connected &&
        FindNearestCorner(_right, right, _left, left, _nearest)) {
      _is_found = true;
      _vertex_is_left = false;
    }
    return _nearest.gap == 0;
  }

  std::optional<double> Gap() const noexcept {
    return _is_found ? std::optional{_nearest.gap} : std::nullopt;
  }

  std::optional<GlobeNearest> Ends() const noexcept {
    if (!_is_found) {
      return std::nullopt;
    }
    if (_crossing) {
      return GlobeNearest{*_crossing, *_crossing};
    }
    const auto& vertices = _vertex_is_left ? _left : _right;
    const auto& edges = _vertex_is_left ? _right : _left;
    const auto vertex = vertices.DegreesAt(_nearest.vertex);
    const auto foot = FootOf(vertices.At(_nearest.vertex), edges);
    return _vertex_is_left ? GlobeNearest{vertex, foot}
                           : GlobeNearest{foot, vertex};
  }

 private:
  static SpaceBox BoundsOf(const GlobeShape& shape) noexcept {
    auto bounds = SpaceBox::Nothing();
    for (const auto& run : shape.Runs()) {
      bounds.Add(
        shape.BoxOf(run.first, run.first + run.size, run.role != Role::Point));
    }
    return bounds;
  }

  bool FindCrossing(const Leaf& left, const Leaf& right) {
    for (auto edge = left.first; edge != left.first + left.edges; ++edge) {
      const auto& from = _left.At(edge);
      const auto& to = _left.At(edge + 1);
      S2EdgeCrosser crosser{&from, &to, &_right.At(right.first)};
      for (auto other = right.first; other != right.first + right.edges;
           ++other) {
        const auto& end = _right.At(other + 1);
        if (crosser.CrossingSign(&end) > 0) {
          _crossing =
            DegreesOf(S2::GetIntersection(from, to, _right.At(other), end));
          _nearest.gap = 0;
          _is_found = true;
          return true;
        }
      }
    }
    return false;
  }

  Point FootOf(const S2Point& point, const GlobeShape& edges) const noexcept {
    const auto corner = _nearest.corner;
    return _nearest.in_edge ? DegreesOf(S2::Project(point, edges.At(corner),
                                                    edges.At(corner + 1)))
                            : edges.DegreesAt(corner);
  }

  const GlobeShape& _left;
  const GlobeShape& _right;
  Candidate _nearest;
  std::optional<Point> _crossing;
  bool _vertex_is_left = false;
  bool _is_found = false;
};

std::optional<Point> FindInside(const GlobeShape& areas,
                                const GlobeShape& other) {
  if (areas.IsEverywhere()) {
    return other.DegreesAt(0);
  }
  if (!areas.HasAreas()) {
    return std::nullopt;
  }
  for (const auto& run : other.Runs()) {
    if (run.role == Role::Hole) {
      continue;
    }
    const auto count = run.role == Role::Point ? run.size : 1;
    for (auto at = run.first; at != run.first + count; ++at) {
      if (areas.Contains(other.At(at))) {
        return other.DegreesAt(at);
      }
    }
  }
  return std::nullopt;
}

}  // namespace

double Globe::Distance(const Point& from, const Point& to,
                       bool use_spheroid) const noexcept {
  return GlobeMeter{*this}.Distance(from, to, use_spheroid);
}

double Globe::ShortestPerRadian(bool use_spheroid,
                                const R1Interval& latitudes) const noexcept {
  if (!use_spheroid) {
    return _sphere.Radius();
  }
  const auto least = latitudes.Contains(0) ? 0
                                           : std::min(std::abs(latitudes.lo()),
                                                      std::abs(latitudes.hi()));
  const auto polar = 1 - _spheroid.Flattening();
  const auto sine = std::sin(least);
  const auto rest = 1 - (1 - polar * polar) * sine * sine;
  return _spheroid.EquatorialRadius() * polar * polar /
         (rest * std::sqrt(rest));
}

double Globe::LongestPerRadian(bool use_spheroid,
                               const R1Interval& latitudes) const noexcept {
  if (!use_spheroid) {
    return _sphere.Radius();
  }
  const auto polar = 1 - _spheroid.Flattening();
  const auto sine =
    std::sin(std::max(std::abs(latitudes.lo()), std::abs(latitudes.hi())));
  return _spheroid.EquatorialRadius() /
         std::sqrt(1 - (1 - polar * polar) * sine * sine);
}

S1ChordAngle Globe::ReachOf(double distance, bool use_spheroid,
                            const R1Interval& latitudes) const {
  const auto farthest =
    distance / ShortestPerRadian(use_spheroid, latitudes) + kReachSlack;
  return farthest < std::numbers::pi
           ? S1ChordAngle(S1Angle::Radians(farthest)).Successor()
           : S1ChordAngle::Infinity();
}

double Globe::WidestGap(double gap, bool use_spheroid) const noexcept {
  const auto stretch =
    LongestPerRadian(use_spheroid) / ShortestPerRadian(use_spheroid);
  const auto angle =
    2 * std::asin(std::min(1.0, std::sqrt(gap) / 2)) * stretch + kReachSlack;
  const auto chord = 2 * std::sin(std::min(angle, std::numbers::pi) / 2);
  return angle < std::numbers::pi ? chord * chord : kInfinity;
}

S2LatLngRect BoundsOnGlobe(const GlobeShape& shape) {
  if (shape.IsEverywhere()) {
    return S2LatLngRect::Full();
  }
  auto bounds = S2LatLngRect::Empty();
  for (const auto& run : shape.Runs()) {
    S2LatLngRectBounder edges;
    for (auto at = run.first; at != run.first + run.size; ++at) {
      if (run.role == Role::Point) {
        bounds.AddPoint(S2LatLng{shape.At(at)});
      } else {
        edges.AddPoint(shape.At(at));
      }
    }
    bounds = bounds.Union(edges.GetBound());
  }
  const S2Point north_pole{0, 0, 1};
  const bool has_north = shape.HasAreas() && shape.Contains(north_pole);
  const bool has_south = shape.HasAreas() && shape.Contains(-north_pole);
  if (has_north || has_south) {
    const auto full = S2LatLngRect::FullLat();
    bounds = {R1Interval{has_south ? full.lo() : bounds.lat().lo(),
                         has_north ? full.hi() : bounds.lat().hi()},
              S1Interval::Full()};
  }
  return bounds;
}

R1Interval LatitudesWithin(const R1Interval& latitudes, S1ChordAngle reach) {
  constexpr double kSlack = 1e-9;
  const auto full = S2LatLngRect::FullLat();
  return reach.length2() < 4
           ? latitudes.Expanded(reach.radians() + kSlack).Intersection(full)
           : full;
}

GlobeSurroundings::GlobeSurroundings(const GlobeShape& shape,
                                     S1ChordAngle reach) {
  if (shape.IsEmpty() || shape.IsEverywhere() || !(reach.length2() < 4)) {
    return;
  }
  const auto own = BoundsOnGlobe(shape);
  _latitudes = LatitudesWithin(own.lat(), reach);
  const auto bounds = own.ExpandedByDistance(reach.ToAngle());
  constexpr double kSlack = 1e-9;
  _south = bounds.lat_lo().degrees() - kSlack;
  _north = bounds.lat_hi().degrees() + kSlack;
  const auto west = bounds.lng_lo().degrees() - kSlack;
  const auto east = bounds.lng_hi().degrees() + kSlack;
  if (!bounds.lng().is_full() && west > -180 && east < 180) {
    _west = west;
    _east = east;
  }
}

double GlobeDistance::GapBetween(const GlobeShape& left,
                                 const GlobeShape& right, double limit) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return kInfinity;
  }
  if (FindInside(left, right) || FindInside(right, left)) {
    return 0;
  }
  Closest closest{left, right, std::nextafter(limit, kInfinity)};
  VisitLeafPairs(left, right, _pairs, closest);
  return closest.Gap().value_or(kInfinity);
}

std::optional<GlobeNearest> GlobeDistance::Between(const GlobeShape& left,
                                                   const GlobeShape& right,
                                                   S1ChordAngle limit) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return std::nullopt;
  }
  if (const auto inside = FindInside(left, right)) {
    return GlobeNearest{*inside, *inside};
  }
  if (const auto inside = FindInside(right, left)) {
    return GlobeNearest{*inside, *inside};
  }
  Closest closest{left, right, limit.length2()};
  VisitLeafPairs(left, right, _pairs, closest);
  return closest.Ends();
}

GlobeReach::GlobeReach(const Globe& globe, double distance, bool use_spheroid,
                       const R1Interval& latitudes) noexcept
  : certain{
      std::max(0.0, distance / globe.LongestPerRadian(use_spheroid, latitudes) -
                      kDrawingSlack)},
    possible{distance / globe.ShortestPerRadian(use_spheroid, latitudes) +
             kDrawingSlack} {
  constexpr double kRounding = 1e-15;
  const auto gap = [](double angle, double rounding) {
    if (angle >= std::numbers::pi) {
      return kInfinity;
    }
    const auto chord = std::max(0.0, 2 * std::sin(angle / 2) + rounding);
    return chord * chord;
  };
  certain_gap = gap(certain, -kRounding);
  possible_gap = gap(possible, kRounding);
  constexpr double kNearest = 1e-8;
  constexpr double kFarthest = 1.5;
  constexpr double kMostFlattening = 0.01;
  const auto& spheroid = globe.OfSpheroid();
  const auto flattening = use_spheroid ? spheroid.Flattening() : 0;
  const auto angle = distance / (use_spheroid ? spheroid.EquatorialRadius()
                                              : globe.OfSphere().Radius());
  if (!(kNearest < angle && angle < kFarthest) ||
      flattening > kMostFlattening) {
    return;
  }
  constexpr double kSecondOrder = 8;
  const auto chord = 2 * std::sin(angle / 2);
  const auto sine = std::sin(angle);
  flat_gap = chord * chord;
  slope = 2 * sine;
  bend = std::cos(angle);
  per_across = flattening / 2 * (3 * sine + angle) / flat_gap;
  per_along = flattening / 4 * (3 * sine - angle) / (1 + bend);
  slack = 2.1 * chord *
          (kSecondOrder * flattening * flattening * angle + kDrawingSlack +
           kRounding);
}

std::optional<bool> GlobeDistance::IsNear(const SeenPoint& seen,
                                          const GlobeReach& reach) {
  if (seen.shape.HasAreas() &&
      seen.shape.Locate(seen.point) != Location::Exterior) {
    return true;
  }
  const auto certain = reach.certain * reach.certain;
  const auto stretched = reach.possible * seen.stretch;
  const auto possible = stretched * stretched;
  const auto gap =
    _nearest_edge.Find(seen.shape, seen.point, possible, certain).squared;
  if (gap >= possible) {
    return false;
  }
  return gap <= certain ? std::optional{true} : std::nullopt;
}

std::optional<bool> GlobeDistance::IsNear(const GlobeShape& shape,
                                          const S2Point& point,
                                          const GlobeReach& reach) {
  if (shape.IsPoint()) {
    return reach.Holds(shape.At(0), point);
  }
  const auto* const portrait = shape.Drawn();
  if (!portrait) {
    return std::nullopt;
  }
  const auto& [frame, drawing] = *portrait;
  if (!GlobeDrawing::Shows(frame, point)) {
    const auto radius = std::acos(1 / std::sqrt(drawing.LargestStretch()));
    const auto away = frame.Center().Angle(point);
    return away - radius > reach.possible ? std::optional{false} : std::nullopt;
  }
  const auto place = frame.PlaceOf(point);
  return IsNear(
    {
      .shape = drawing.Shape().Shape(),
      .point = place,
      .stretch = std::max(drawing.LargestStretch(),
                          1 + place.x * place.x + place.y * place.y),
    },
    reach);
}

std::optional<GlobeDistance::SeenTogether> GlobeDistance::See(
  const GlobeShape& left, const GlobeShape& right) {
  const bool on_left = [&] {
    if (left.IsDrawn() != right.IsDrawn()) {
      return left.IsDrawn();
    }
    const auto left_uses = left.CountUse();
    const auto right_uses = right.CountUse();
    return left_uses != right_uses ? left_uses > right_uses
                                   : left.VertexCount() >= right.VertexCount();
  }();
  const auto* const portrait = (on_left ? left : right).Drawn();
  if (!portrait || !_drawing.Draw(on_left ? right : left, portrait->frame)) {
    return std::nullopt;
  }
  const auto& own = portrait->drawing;
  return SeenTogether{
    .left = (on_left ? own : _drawing).Shape(),
    .right = (on_left ? _drawing : own).Shape(),
    .stretch = std::max(own.LargestStretch(), _drawing.LargestStretch()),
  };
}

std::optional<bool> GlobeDistance::AreNear(const GlobeShape& left,
                                           const GlobeShape& right,
                                           const GlobeReach& reach) {
  if (right.IsPoint()) {
    return IsNear(left, right.At(0), reach);
  }
  if (left.IsPoint()) {
    return IsNear(right, left.At(0), reach);
  }
  const auto seen = See(left, right);
  if (!seen) {
    return std::nullopt;
  }
  const auto gap = _in_plane
                     .Between(seen->left.Shape(), seen->right.Shape(),
                              reach.certain, reach.possible * seen->stretch)
                     .distance;
  if (gap <= reach.certain) {
    return true;
  }
  return std::isinf(gap) ? std::optional{false} : std::nullopt;
}

std::optional<bool> GlobeDistance::IsCovered(const GlobeShape& cover,
                                             const GlobeShape& covered,
                                             const GlobeReach& reach) {
  if (covered.IsPoint()) {
    return IsNear(cover, covered.At(0), reach);
  }
  const auto seen = See(cover, covered);
  if (!seen) {
    return std::nullopt;
  }
  const auto& shape = seen->right.Shape();
  for (uint32_t at = 0; at != shape.VertexCount(); ++at) {
    const auto near = IsNear({.shape = seen->left.Shape(),
                              .point = shape.At(at),
                              .stretch = seen->stretch},
                             reach);
    if (near == std::optional{false}) {
      return false;
    }
  }
  return _relate.Holds(Relation::Covers, seen->left, seen->right)
           ? std::optional{true}
           : std::nullopt;
}

bool GlobeDistance::Covers(const Globe& globe, const GlobeShape& cover,
                           const GlobeShape& covered) {
  if (cover.IsEmpty() || covered.IsEmpty()) {
    return false;
  }
  const auto decided =
    IsCovered(cover, covered, {globe, Globe::kTouching, false});
  return decided ? *decided
                 : geo::Covers(cover, covered,
                               Globe::kTouching / globe.OfSphere().Radius());
}

bool GlobeDistance::Within(const Globe& globe, const GlobeShape& left,
                           const GlobeShape& right, double distance,
                           bool use_spheroid) {
  if (!(distance >= 0) || left.IsEmpty() || right.IsEmpty()) {
    return false;
  }
  const GlobeReach reach{globe, distance, use_spheroid};
  if (const auto decided = AreNear(left, right, reach)) {
    return *decided;
  }
  const auto nearest =
    Between(left, right, globe.ReachOf(distance, use_spheroid));
  if (!nearest) {
    return false;
  }
  const auto decided =
    reach.Holds(PointAt(nearest->left), PointAt(nearest->right));
  return decided ? *decided
                 : Globe::Rounded(globe.Distance(nearest->left, nearest->right,
                                                 use_spheroid)) <= distance;
}

}  // namespace irs::geo
