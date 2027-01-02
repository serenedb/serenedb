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

#include "iresearch/utils/geo/globe_covers.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2closest_edge_query.h>
#include <s2/s2edge_crossings.h>
#include <s2/s2edge_distances.h>

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

class Cover {
 public:
  Cover(const GlobeShape& shape, double tolerance)
    : _shape{shape},
      _tolerance{S1Angle::Radians(tolerance)},
      _query{&shape.Index()} {
    _query.mutable_options()->set_include_interiors(false);
    _query.mutable_options()->set_inclusive_max_distance(_tolerance);
  }

  bool Has(const S2Point& point) {
    if (_shape.Contains(point)) {
      return true;
    }
    S2ClosestEdgeQuery::PointTarget target{point};
    return _query.IsDistanceLessOrEqual(&target, _tolerance);
  }

  bool Has(const S2Point& from, const S2Point& to) {
    if (!Has(from) || !Has(to)) {
      return false;
    }
    if (S1ChordAngle{from, to} <= _tolerance) {
      return true;
    }
    S2ClosestEdgeQuery::EdgeTarget target{from, to};
    _stops.assign({0, 1});
    for (const auto& near : _query.FindClosestEdges(&target)) {
      const auto edge = _query.GetEdge(near);
      if (S2::CrossingSign(from, to, edge.v0, edge.v1) > 0) {
        AddStop(from, to, S2::GetIntersection(from, to, edge.v0, edge.v1));
      }
      for (const auto& end : {edge.v0, edge.v1}) {
        if (S2::IsDistanceLess(end, from, to, _tolerance.Successor())) {
          AddStop(from, to, end);
        }
      }
    }
    ordering::UnstableSort(std::span{_stops});
    for (size_t at = 1; at != _stops.size(); ++at) {
      const auto middle = (_stops[at - 1] + _stops[at]) / 2;
      if (_stops[at] != _stops[at - 1] &&
          !Has(S2::Interpolate(from, to, middle))) {
        return false;
      }
    }
    return true;
  }

 private:
  void AddStop(const S2Point& from, const S2Point& to, const S2Point& stop) {
    _stops.push_back(S2::GetDistanceFraction(stop, from, to));
  }

  const GlobeShape& _shape;
  S1ChordAngle _tolerance;
  S2ClosestEdgeQuery _query;
  std::vector<double> _stops;
};

bool TurnsBack(const GlobeShape& shape, const Run& ring, uint32_t corner,
               S1ChordAngle tolerance) {
  const auto corners = ring.size - 1;
  const auto& point = shape.At(corner);
  const auto neighbour = [&](uint32_t step) -> const S2Point& {
    auto at = corner - ring.first;
    for (uint32_t tried = 1; tried != corners; ++tried) {
      at = (at + step) % corners;
      const auto& other = shape.At(ring.first + at);
      if (S1ChordAngle{point, other} > tolerance) {
        return other;
      }
    }
    return point;
  };
  const auto& before = neighbour(corners - 1);
  const auto& after = neighbour(1);
  const auto limit = tolerance.Successor();
  return S2::IsDistanceLess(after, point, before, limit) ||
         S2::IsDistanceLess(before, point, after, limit);
}

}  // namespace

bool Covers(const GlobeShape& cover, const GlobeShape& covered,
            double tolerance) {
  if (cover.IsEmpty() || covered.IsEmpty() ||
      (covered.HasAreas() && !cover.HasAreas())) {
    return false;
  }
  if (cover.IsEverywhere() || covered.IsEverywhere()) {
    return cover.IsEverywhere();
  }
  Cover own{cover, tolerance};
  for (const auto& layer : covered.Layers()) {
    for (int at = 0; at != layer.num_edges(); ++at) {
      const auto [from, to] = layer.edge(at);
      if (!own.Has(from, to)) {
        return false;
      }
    }
  }
  if (!covered.HasAreas()) {
    return true;
  }
  S2ClosestEdgeQuery edges{&covered.Index()};
  edges.mutable_options()->set_include_interiors(false);
  const S1ChordAngle limit{S1Angle::Radians(tolerance)};
  return absl::c_none_of(cover.Runs(), [&](const Run& run) {
    for (auto at = run.first; run.IsRing() && at != run.first + run.size;
         ++at) {
      const auto& point = cover.At(at);
      S2ClosestEdgeQuery::PointTarget target{point};
      if (covered.Contains(point) &&
          !edges.IsDistanceLessOrEqual(&target, limit) &&
          !TurnsBack(cover, run, at, limit)) {
        return true;
      }
    }
    return false;
  });
}

}  // namespace irs::geo
