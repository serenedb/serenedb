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

#include <s2/s2edge_distances.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2latlng_rect_bounder.h>

#include <cmath>
#include <numbers>

namespace irs::geo {
namespace {

constexpr double kReachSlack = 1e-9;

struct EdgeOf {
  EdgeOf(const GlobeShape& shape, const GlobeShape::Layer& layer, int edge)
    : from{layer.VertexOf(edge)},
      to{from + (layer.dimension() == 0 ? 0 : 1)},
      start{shape.At(from)},
      end{shape.At(to)} {}

  uint32_t from;
  uint32_t to;
  S2Point start;
  S2Point end;
};

struct Closest {
  S1ChordAngle distance;
  int layer = -1;
  int edge = -1;
};

Closest ClosestTo(const S2Point& point, const GlobeShape& shape,
                  S1ChordAngle limit) {
  Closest closest{.distance = limit};
  int id = 0;
  for (const auto& layer : shape.Layers()) {
    for (int edge = 0; edge != layer.num_edges(); ++edge) {
      const auto [from, to] = layer.edge(edge);
      if (S2::UpdateMinDistance(point, from, to, &closest.distance)) {
        closest.layer = id;
        closest.edge = edge;
      }
    }
    ++id;
  }
  return closest;
}

Point OnEdge(const GlobeShape& shape, const EdgeOf& edge,
             const S2Point& point) noexcept {
  if (point == edge.start) {
    return shape.DegreesAt(edge.from);
  }
  return point == edge.end ? shape.DegreesAt(edge.to) : DegreesOf(point);
}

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

double Globe::ShortestPerRadian(bool use_spheroid) const noexcept {
  const auto polar = 1 - _spheroid.Flattening();
  return use_spheroid ? _spheroid.EquatorialRadius() * polar * polar
                      : _sphere.Radius();
}

double Globe::LongestPerRadian(bool use_spheroid) const noexcept {
  return use_spheroid
           ? _spheroid.EquatorialRadius() / (1 - _spheroid.Flattening())
           : _sphere.Radius();
}

S1ChordAngle Globe::ReachOf(double distance, bool use_spheroid) const {
  const auto farthest =
    distance / ShortestPerRadian(use_spheroid) + kReachSlack;
  return farthest < std::numbers::pi
           ? S1ChordAngle(S1Angle::Radians(farthest)).Successor()
           : S1ChordAngle::Infinity();
}

S1ChordAngle Globe::CertainReachOf(double distance, bool use_spheroid) const {
  return S1ChordAngle(
    S1Angle::Radians(distance / LongestPerRadian(use_spheroid) - kReachSlack));
}

GlobeSurroundings::GlobeSurroundings(const GlobeShape& shape,
                                     S1ChordAngle reach) {
  if (shape.IsEmpty() || shape.IsEverywhere() || !(reach.length2() < 4)) {
    return;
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
  bounds = bounds.ExpandedByDistance(reach.ToAngle());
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

std::optional<GlobeNearest> GlobeDistance::Between(const GlobeShape& left,
                                                   const GlobeShape& right,
                                                   S1ChordAngle limit) {
  if (left.IsEmpty() || right.IsEmpty()) {
    return std::nullopt;
  }
  if (left.IsPoint() && right.IsPoint()) {
    return S1ChordAngle(left.At(0), right.At(0)) < limit
             ? std::optional{GlobeNearest{left.DegreesAt(0),
                                          right.DegreesAt(0)}}
             : std::nullopt;
  }
  if (const auto inside = FindInside(left, right)) {
    return GlobeNearest{*inside, *inside};
  }
  if (const auto inside = FindInside(right, left)) {
    return GlobeNearest{*inside, *inside};
  }

  constexpr uint32_t kFewEdges = 32;
  const auto to_point =
    [&](const GlobeShape& shape,
        const S2Point& point) -> std::optional<std::pair<Point, S2Point>> {
    const auto closest = ClosestTo(point, shape, limit);
    if (closest.edge < 0) {
      return std::nullopt;
    }
    const EdgeOf edge{shape, shape.Layers()[static_cast<size_t>(closest.layer)],
                      closest.edge};
    const auto projected = S2::Project(point, edge.start, edge.end);
    return std::pair{OnEdge(shape, edge, projected), projected};
  };
  if (left.IsPoint() && right.EdgeCount() <= kFewEdges) {
    const auto found = to_point(right, left.At(0));
    return found ? std::optional{GlobeNearest{left.DegreesAt(0), found->first}}
                 : std::nullopt;
  }
  if (right.IsPoint() && left.EdgeCount() <= kFewEdges) {
    const auto found = to_point(left, right.At(0));
    return found ? std::optional{GlobeNearest{found->first, right.DegreesAt(0)}}
                 : std::nullopt;
  }

  S2ClosestEdgeQuery::Options options;
  options.set_include_interiors(false);
  options.set_max_distance(limit);
  _query.Init(&right.Index(), options);
  const auto edge_of = [](const GlobeShape& shape,
                          const S2ClosestEdgeQuery::Result& result) {
    return EdgeOf{shape, shape.Layers()[static_cast<size_t>(result.shape_id())],
                  result.edge_id()};
  };
  if (left.IsPoint()) {
    S2ClosestEdgeQuery::PointTarget target{left.At(0)};
    const auto result = _query.FindClosestEdge(&target);
    if (result.is_empty()) {
      return std::nullopt;
    }
    const auto edge = edge_of(right, result);
    return GlobeNearest{
      left.DegreesAt(0),
      OnEdge(right, edge, S2::Project(left.At(0), edge.start, edge.end))};
  }
  S2ClosestEdgeQuery::ShapeIndexTarget target{&left.Index()};
  target.set_include_interiors(false);
  const auto on_right = _query.FindClosestEdge(&target);
  if (on_right.is_empty()) {
    return std::nullopt;
  }
  const auto right_edge = edge_of(right, on_right);
  S2ClosestEdgeQuery::Options any;
  any.set_include_interiors(false);
  _query.Init(&left.Index(), any);
  S2ClosestEdgeQuery::EdgeTarget edge_target{right_edge.start, right_edge.end};
  const auto left_edge = edge_of(left, _query.FindClosestEdge(&edge_target));
  const auto [left_point, right_point] = S2::GetEdgePairClosestPoints(
    left_edge.start, left_edge.end, right_edge.start, right_edge.end);
  return GlobeNearest{OnEdge(left, left_edge, left_point),
                      OnEdge(right, right_edge, right_point)};
}

bool GlobeDistance::Within(const Globe& globe, const GlobeShape& left,
                           const GlobeShape& right, double distance,
                           bool use_spheroid) {
  if (!(distance >= 0)) {
    return false;
  }
  const auto nearest =
    Between(left, right, globe.ReachOf(distance, use_spheroid));
  if (!nearest) {
    return false;
  }
  if (S1ChordAngle(PointAt(nearest->left), PointAt(nearest->right)) <
      globe.CertainReachOf(distance, use_spheroid)) {
    return true;
  }
  return Globe::Rounded(globe.Distance(nearest->left, nearest->right,
                                       use_spheroid)) <= distance;
}

}  // namespace irs::geo
