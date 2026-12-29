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

#include "iresearch/utils/geo/globe_shape.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2contains_point_query.h>
#include <s2/s2loop_measures.h>
#include <s2/s2shapeutil_contains_brute_force.h>
#include <s2/s2shapeutil_get_reference_point.h>
#include <s2/s2wrapped_shape.h>

#include <algorithm>
#include <cmath>
#include <complex>
#include <numbers>

#include "iresearch/utils/geo/sphere.hpp"

namespace irs::geo {
namespace {

int DimensionOf(Role role) noexcept {
  switch (role) {
    case Role::Point:
      return 0;
    case Role::Line:
      return 1;
    default:
      return 2;
  }
}

}  // namespace

S2Point PointAt(const Point& degrees) {
  if (!std::isfinite(degrees.x) || !std::isfinite(degrees.y)) [[unlikely]] {
    ThrowOffGlobe();
  }
  const auto longitude = Direction::OfDegrees(degrees.x);
  const auto latitude = Direction::OfDegrees(degrees.y);
  return {latitude.cos * longitude.cos, latitude.cos * longitude.sin,
          latitude.sin};
}

Point DegreesOf(const S2Point& point) noexcept {
  const auto degrees = [](const Direction& direction) {
    constexpr double kNoise = 1e-14;
    const auto value = direction.Degrees();
    return std::abs(value) < kNoise ? 0 : value;
  };
  return {
    degrees({point.y(), point.x()}),
    degrees({point.z(), std::hypot(point.x(), point.y())}),
  };
}

GlobeShape::Layer::Layer(const GlobeShape& owner, uint32_t first_run,
                         uint32_t runs, int dimension)
  : _owner{owner}, _first_run{first_run}, _runs{runs}, _dimension{dimension} {
  const auto end = first_run + runs;
  const auto last =
    end == owner._runs.size() ? owner._edges : owner._first_edges[end];
  _edges = static_cast<int>(last - owner._first_edges[first_run]);
  if (dimension != 2) {
    _reference = ReferencePoint::Contained(false);
  } else if (const auto outside = FindOutside()) {
    _reference = {*outside, false};
  } else {
    _reference = s2shapeutil::GetReferencePoint(*this);
  }
}

std::optional<S2Point> GlobeShape::Layer::FindOutside() const {
  constexpr double kMargin = 0.01;
  const auto& shell = _owner._runs[_first_run];
  const auto points =
    std::span{_owner._points}.subspan(shell.first, shell.size);
  S2Point sum{0, 0, 0};
  for (const auto& point : points) {
    sum += point;
  }
  const auto center = sum.Normalize();
  const bool in_hemisphere = absl::c_all_of(points, [&](const S2Point& point) {
    return point.DotProd(center) > kMargin;
  });
  return in_hemisphere ? std::optional{-center} : std::nullopt;
}

S2Shape::ChainPosition GlobeShape::Layer::chain_position(int edge_id) const {
  if (_dimension == 0) {
    return {edge_id, 0};
  }
  const auto edges = std::span{_owner._first_edges}.subspan(_first_run, _runs);
  const auto edge = edges[0] + static_cast<uint32_t>(edge_id);
  const auto chain = absl::c_upper_bound(edges, edge) - edges.begin() - 1;
  return {static_cast<int32_t>(chain),
          static_cast<int32_t>(edge - edges[static_cast<size_t>(chain)])};
}

uint32_t GlobeShape::Layer::VertexOf(int edge_id) const {
  if (_dimension == 0) {
    return _owner._runs[_first_run].first + static_cast<uint32_t>(edge_id);
  }
  const auto position = chain_position(edge_id);
  return _owner._runs[_first_run + position.chain_id].first +
         static_cast<uint32_t>(position.offset);
}

S2Shape::Edge GlobeShape::Layer::edge(int edge_id) const {
  const auto vertex = VertexOf(edge_id);
  return {_owner.At(vertex), _owner.At(vertex + (_dimension == 0 ? 0 : 1))};
}

int GlobeShape::Layer::num_chains() const {
  return _dimension == 0 ? _edges : static_cast<int>(_runs);
}

S2Shape::Chain GlobeShape::Layer::chain(int chain_id) const {
  if (_dimension == 0) {
    return {chain_id, 1};
  }
  const auto run = _first_run + static_cast<uint32_t>(chain_id);
  return {static_cast<int32_t>(_owner._first_edges[run] -
                               _owner._first_edges[_first_run]),
          static_cast<int32_t>(_owner._runs[run].size - 1)};
}

S2Shape::Edge GlobeShape::Layer::chain_edge(int chain_id, int offset) const {
  return edge(chain(chain_id).start + offset);
}

void GlobeShape::Read(const GeometryRow& row) {
  if (_has_index) {
    _index.Clear();
    _has_index = false;
  }
  _layers.clear();
  _runs.clear();
  _first_edges.clear();
  _points.clear();
  _degrees.clear();
  _heights.clear();
  _located = 0;
  _edges = 0;
  _has_areas = false;
  _everywhere = false;
  row.Read(*this);
  for (uint32_t at = 0; at != _runs.size();) {
    const auto dimension = DimensionOf(_runs[at].role);
    auto end = at + 1;
    while (end != _runs.size() && DimensionOf(_runs[end].role) == dimension &&
           _runs[end].role != Role::Shell) {
      ++end;
    }
    _layers.emplace_back(*this, at, end - at, dimension);
    at = end;
  }
}

void GlobeShape::Begin(duckdb::GeometryShape shape, uint32_t) {
  using enum duckdb::GeometryType;
  switch (shape.type) {
    case LINESTRING:
    case MULTILINESTRING:
      _role = Role::Line;
      break;
    case POLYGON:
      _role = Role::Shell;
      _skipped = false;
      break;
    default:
      _role = Role::Point;
  }
}

void GlobeShape::Part(const Vertices& vertices) {
  const auto first = VertexCount();
  const auto role = _role;
  if (role == Role::Shell) {
    _role = Role::Hole;
    _skipped = vertices.size() == 0;
  }
  if (vertices.size() == 0 || (role == Role::Hole && _skipped)) {
    return;
  }
  const auto add = [&](const Point& degrees) {
    _degrees.push_back(degrees);
    _points.push_back(PointAt(degrees));
  };
  constexpr size_t kHeight = 2;
  const bool has_heights = vertices.Has(kHeight);
  for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
    if (role != Role::Point || !vertices.IsEmpty(at)) {
      add({vertices.X(at), vertices.Y(at)});
      if (has_heights) {
        _heights.push_back(vertices.At(kHeight, at));
      }
    }
  }
  if (role != Role::Point &&
      (vertices.size() == 1 ||
       (role != Role::Line && _points[first] != _points.back()))) {
    add(Point{_degrees[first]});
    if (has_heights) {
      _heights.push_back(_heights[first]);
    }
  }
  Run run{.box = Box::Nothing(),
          .first = first,
          .size = VertexCount() - first,
          .element = 0,
          .polygonal = 0,
          .role = role};
  if (run.size == 0) {
    return;
  }
  if (role != Role::Point) {
    constexpr double kAntipodal = 1e-24;
    for (auto at = first + 1; at != VertexCount(); ++at) {
      _everywhere |= (_points[at - 1] + _points[at]).Norm2() < kAntipodal;
    }
  }
  if (run.IsRing()) {
    if (OrientRing(run)) {
      _has_areas = true;
    } else {
      _skipped |= role == Role::Shell;
      run.role = Role::Line;
    }
  }
  _runs.push_back(run);
  _first_edges.push_back(_edges);
  _edges += role == Role::Point ? run.size : run.size - 1;
}

bool GlobeShape::OrientRing(const Run& ring) {
  constexpr double kHalfSphereSlack = 1e-9;
  constexpr double kErrorPerVertex = 1e-15;
  auto points = std::span{_points}.subspan(ring.first, ring.size);
  const auto& origin = points[0];
  std::complex<double> product{1, 0};
  for (uint32_t at = 1; at + 2 < ring.size; ++at) {
    const auto& from = points[at];
    const auto& to = points[at + 1];
    product *= std::complex<double>{
      1 + origin.DotProd(from) + from.DotProd(to) + to.DotProd(origin),
      origin.DotProd(from.CrossProd(to))};
    product /= std::abs(product.real()) + std::abs(product.imag());
  }
  const auto half_area = std::arg(product);
  bool on_left = half_area > 0;
  if (std::abs(half_area) >= std::numbers::pi - kHalfSphereSlack) {
    on_left = true;
  } else if (!(std::abs(half_area) > kErrorPerVertex * ring.size)) {
    const auto curvature = S2::GetCurvature({points.data(), ring.size - 1});
    on_left = curvature > -kHalfSphereSlack;
    if (std::abs(curvature) <= kHalfSphereSlack) {
      S2Point around{0, 0, 0};
      for (uint32_t at = 1; at != ring.size; ++at) {
        around += points[at - 1].CrossProd(points[at]);
      }
      if (around.Norm() <= kHalfSphereSlack) {
        return false;
      }
    }
  }
  if (on_left != (ring.role == Role::Shell)) {
    auto degrees = std::span{_degrees}.subspan(ring.first, ring.size);
    absl::c_reverse(points);
    absl::c_reverse(degrees);
    if (HasHeights()) {
      auto heights = std::span{_heights}.subspan(ring.first, ring.size);
      absl::c_reverse(heights);
    }
  }
  return true;
}

const MutableS2ShapeIndex& GlobeShape::Index() const {
  if (!_has_index) {
    for (const auto& layer : _layers) {
      _index.Add(std::make_unique<S2WrappedShape>(&layer));
    }
    _has_index = true;
  }
  return _index;
}

int GlobeShape::Dimension() const noexcept {
  int dimension = 0;
  for (const auto& run : _runs) {
    dimension = std::max(dimension, DimensionOf(run.role));
  }
  return dimension;
}

bool GlobeShape::Contains(const S2Point& point) const {
  if (!_has_areas) {
    return false;
  }
  constexpr uint32_t kLocatedDirectly = 4;
  constexpr uint32_t kFewEdges = 32;
  if (_has_index || (_edges > kFewEdges && ++_located > kLocatedDirectly)) {
    return MakeS2ContainsPointQuery(
             &Index(), S2ContainsPointQueryOptions{S2VertexModel::CLOSED})
      .Contains(point);
  }
  return absl::c_any_of(_layers, [&](const Layer& layer) {
    return layer.dimension() == 2 &&
           s2shapeutil::ContainsBruteForce(layer, point);
  });
}

}  // namespace irs::geo
