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
#include <s2/s2cell_id.h>
#include <s2/s2contains_point_query.h>
#include <s2/s2loop_measures.h>
#include <s2/s2shapeutil_contains_brute_force.h>
#include <s2/s2shapeutil_get_reference_point.h>
#include <s2/s2wrapped_shape.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <compare>
#include <complex>
#include <limits>
#include <numbers>

#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {
namespace {

constexpr size_t kAnglesAtOnce = 64;

struct Angles {
  std::array<double, kAnglesAtOnce> degrees;
  std::array<double, kAnglesAtOnce> sines;
  std::array<double, kAnglesAtOnce> cosines;
};

void FindSines(Angles& angles, size_t count) noexcept {
  constexpr double kNoise = 1e-17;
  const auto settled = [](double value) {
    return std::abs(value) < kNoise ? 0 : value + 0.0;
  };
  const auto* __restrict degrees = angles.degrees.data();
  auto* __restrict sines = angles.sines.data();
  auto* __restrict cosines = angles.cosines.data();
  for (size_t at = 0; at != count; ++at) {
    const auto quarters = std::rint(degrees[at] / 90);
    const auto angle = (degrees[at] - quarters * 90) * kRadian;
    const auto square = angle * angle;
    const auto sine_series =
      square *
      (-1.0 / 6 +
       square *
         (1.0 / 120 +
          square *
            (-1.0 / 5040 +
             square *
               (1.0 / 362880 +
                square * (-1.0 / 39916800 +
                          square * (1.0 / 6227020800 +
                                    square * (-1.0 / 1307674368000)))))));
    const auto sine = angle + angle * sine_series;
    const auto cosine_series =
      square * square *
      (1.0 / 24 +
       square *
         (-1.0 / 720 +
          square *
            (1.0 / 40320 +
             square *
               (-1.0 / 3628800 +
                square * (1.0 / 479001600 +
                          square * (-1.0 / 87178291200 +
                                    square * (1.0 / 20922789888000)))))));
    const auto half = square / 2;
    const auto rest = 1 - half;
    const auto cosine = rest + ((1 - rest - half) + cosine_series);
    const auto halves = std::floor(quarters / 2);
    const bool is_odd = quarters != 2 * halves;
    const bool is_turned = halves != 2 * std::floor(halves / 2);
    const auto sine_size = is_odd ? cosine : sine;
    const auto cosine_size = is_odd ? -sine : cosine;
    sines[at] = settled(is_turned ? -sine_size : sine_size);
    cosines[at] = settled(is_turned ? -cosine_size : cosine_size);
  }
}

bool AreSame(const Point& left, const Point& right) noexcept {
  constexpr double kHalfCircle = 180;
  return left.y == right.y &&
         (left.x == right.x || std::abs(left.y) == kPole ||
          (std::abs(left.x) == kHalfCircle && left.x == -right.x));
}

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

struct ShownRuns {
  void Read(PlaneShape& sink) const {
    using enum duckdb::GeometryType;
    const auto begin = [&](duckdb::GeometryType type, size_t parts) {
      sink.Begin({type, duckdb::VertexType::XY}, static_cast<uint32_t>(parts));
    };
    GlobeShape::ForEachPart(shape.RunsToDraw(), [&](std::span<const Run> runs) {
      switch (runs[0].role) {
        case Role::Point:
          begin(MULTIPOINT, runs[0].size);
          break;
        case Role::Line:
          begin(LINESTRING, 1);
          break;
        default:
          begin(POLYGON, runs.size());
      }
      for (const auto& run : runs) {
        sink.Part(VerticesOf({points + run.first, run.size}));
      }
      sink.End();
    });
  }

  const GlobeShape& shape;
  const Point* points;
};

}  // namespace

void SpaceTree::Finish() {
  FinishBy([](std::span<const SpaceBox> boxes) {
    struct Place {
      auto operator<=>(const Place&) const = default;

      uint64_t cell;
      uint32_t leaf;
    };
    std::vector<Place> places;
    places.reserve(boxes.size());
    for (const auto& [low, high] : boxes) {
      const auto middle = low + high;
      places.push_back(
        {.cell = S2CellId{S2Point{middle.x, middle.y, middle.z}}.id(),
         .leaf = static_cast<uint32_t>(places.size())});
    }
    ordering::UnstableSort(std::span{places});
    std::vector<uint32_t> order;
    order.reserve(places.size());
    for (const auto& place : places) {
      order.push_back(place.leaf);
    }
    return order;
  });
}

bool GlobeDrawing::Draw(const GlobeShape& shape, const GlobeFrame& frame) {
  const auto points = shape.Points();
  auto* const places = RoomFor(_points, points.size());
  auto least_up = 1.0;
  for (size_t at = 0; at != points.size(); ++at) {
    least_up = std::min(least_up, frame.Up(points[at]));
    places[at] = frame.PlaceOf(points[at]);
  }
  if (!(least_up > kLeastUp)) {
    return false;
  }
  _shape.ReadDrawing(ShownRuns{shape, _points.data()});
  const auto& [low, high] = _shape.Shape().Bounds();
  const auto x = std::max(std::abs(low.x), std::abs(high.x));
  const auto y = std::max(std::abs(low.y), std::abs(high.y));
  _largest_stretch = 1 + x * x + y * y;
  return true;
}

void PointsAt(std::span<const Point> degrees, S2Point* points) {
  Angles longitudes;
  Angles latitudes;
  while (!degrees.empty()) {
    const auto count = std::min(degrees.size(), kAnglesAtOnce);
    double farthest = 0;
    bool is_finite = true;
    for (size_t at = 0; at != count; ++at) {
      const auto [x, y] = degrees[at];
      longitudes.degrees[at] = x;
      latitudes.degrees[at] = y;
      farthest = std::max(farthest, std::max(std::abs(x), std::abs(y)));
      is_finite &=
        std::abs(x) + std::abs(y) < std::numeric_limits<double>::infinity();
    }
    if (!is_finite) [[unlikely]] {
      ThrowOffGlobe();
    }
    if (farthest > kFullCircle) [[unlikely]] {
      for (auto* angles : {&longitudes, &latitudes}) {
        for (auto& angle : std::span{angles->degrees}.first(count)) {
          angle = std::remainder(angle, kFullCircle);
        }
      }
    }
    FindSines(longitudes, count);
    FindSines(latitudes, count);
    for (size_t at = 0; at != count; ++at) {
      points[at] = S2Point{latitudes.cosines[at] * longitudes.cosines[at],
                           latitudes.cosines[at] * longitudes.sines[at],
                           latitudes.sines[at]};
    }
    degrees = degrees.subspan(count);
    points += count;
  }
}

S2Point PointAt(const Point& degrees) {
  S2Point point;
  PointsAt({&degrees, 1}, &point);
  return point;
}

Point DegreesOf(const S2Point& point) noexcept {
  const auto degrees = [](const Turn& direction) {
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
  _index.reset();
  _tree.Clear();
  _has_tree = false;
  _around.reset();
  _layers.clear();
  _runs.clear();
  _first_edges.clear();
  _points.clear();
  _degrees.clear();
  _heights.clear();
  _located = 0;
  _uses = 0;
  _drawn = Drawing::None;
  _has_holes = false;
  _is_settled = false;
  row.Read(*this);
  _points.resize(_degrees.size());
  PointsAt(_degrees, _points.data());
}

void GlobeShape::SettleRuns() const {
  _is_settled = true;
  _has_areas = false;
  _everywhere = false;
  _edges = 0;
  size_t kept = 0;
  bool skips_holes = false;
  for (auto run : _runs) {
    if (run.role == Role::Hole && skips_holes) {
      continue;
    }
    if (run.role != Role::Hole) {
      skips_holes = false;
    }
    if (run.role != Role::Point) {
      constexpr double kAntipodal = 1e-24;
      for (auto at = run.first + 1; at != run.first + run.size; ++at) {
        _everywhere |= (_points[at - 1] + _points[at]).Norm2() < kAntipodal;
      }
    }
    if (run.IsRing()) {
      if (OrientRing(run)) {
        _has_areas = true;
      } else {
        skips_holes |= run.role == Role::Shell;
        run.role = Role::Line;
      }
    }
    _first_edges.push_back(_edges);
    _edges += run.role == Role::Point ? run.size : run.size - 1;
    _runs[kept++] = run;
  }
  _runs.resize(kept);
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
  constexpr size_t kHeight = 2;
  const bool has_heights = vertices.Has(kHeight);
  for (duckdb::idx_t at = 0; at != vertices.size(); ++at) {
    if (role != Role::Point || !vertices.IsEmpty(at)) {
      _degrees.push_back({vertices.X(at), vertices.Y(at)});
      if (has_heights) {
        _heights.push_back(vertices.At(kHeight, at));
      }
    }
  }
  if (role != Role::Point &&
      (vertices.size() == 1 ||
       (role != Role::Line && !AreSame(_degrees[first], _degrees.back())))) {
    _degrees.push_back(Point{_degrees[first]});
    if (has_heights) {
      _heights.push_back(_heights[first]);
    }
  }
  if (const auto size = VertexCount() - first; size != 0) {
    _has_holes |= role == Role::Hole;
    _runs.push_back({.box = Box::Nothing(),
                     .first = first,
                     .size = size,
                     .element = 0,
                     .polygonal = 0,
                     .role = role});
  }
}

bool GlobeShape::OrientRing(const Run& ring) const {
  constexpr double kHalfSphereSlack = 1e-9;
  constexpr double kRounding = 1e-15;
  auto points = std::span{_points}.subspan(ring.first, ring.size);
  const auto& origin = points[0];
  std::complex<double> product{1, 0};
  auto before = points[1] - origin;
  auto farthest = before.Norm2();
  for (uint32_t at = 1; at + 2 < ring.size; ++at) {
    const auto& from = points[at];
    const auto& to = points[at + 1];
    const auto after = to - origin;
    product *= std::complex<double>{
      1 + origin.DotProd(from) + from.DotProd(to) + to.DotProd(origin),
      origin.DotProd(before.CrossProd(after))};
    product /= std::abs(product.real()) + std::abs(product.imag());
    farthest = std::max(farthest, after.Norm2());
    before = after;
  }
  const auto half_area = std::arg(product);
  bool on_left = half_area > 0;
  if (std::abs(half_area) >= std::numbers::pi - kHalfSphereSlack) {
    on_left = true;
  } else if (!(std::abs(half_area) >
               kRounding * ring.size * std::sqrt(farthest))) {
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
  if (!_index) {
    _index = std::make_unique<MutableS2ShapeIndex>();
    for (const auto& layer : Layers()) {
      _index->Add(std::make_unique<S2WrappedShape>(&layer));
    }
  }
  return *_index;
}

SpaceBox GlobeShape::BoxOf(uint32_t begin, uint32_t end,
                           bool connected) const noexcept {
  constexpr double kRounding = 1e-15;
  auto box = SpaceBox::Nothing();
  double longest = 0;
  for (auto at = begin; at != end; ++at) {
    const auto& point = _points[at];
    box.Add(SpacePoint{point.x(), point.y(), point.z()});
    if (connected && at != begin) {
      longest = std::max(longest, (point - _points[at - 1]).Norm2());
    }
  }
  const auto bulge = 1 - std::sqrt(std::max(1 - longest / 4, 0.0));
  return box.Grown(bulge + kRounding);
}

const SpaceTree& GlobeShape::Tree() const {
  if (!_has_tree) {
    const auto runs = Runs();
    for (uint32_t at = 0; at != runs.size(); ++at) {
      const auto& run = runs[at];
      const bool connected = run.role != Role::Point;
      _tree.AddRun(at, run.first, run.size, connected,
                   [&](uint32_t begin, uint32_t end) {
                     return BoxOf(begin, end, connected);
                   });
    }
    _tree.Finish();
    _has_tree = true;
  }
  return _tree;
}

const GlobeShape::Cap& GlobeShape::Around() const {
  if (!_around) {
    S2Point sum{0, 0, 0};
    for (const auto& point : _points) {
      sum += point;
    }
    _around = {.center = sum.Normalize(), .least_up = 1};
    for (const auto& point : _points) {
      _around->least_up =
        std::min(_around->least_up, point.DotProd(_around->center));
    }
  }
  return *_around;
}

const GlobeShape::Portrait* GlobeShape::Drawn() const {
  if (_drawn == Drawing::None) {
    const auto& [center, least_up] = Around();
    _portrait.frame = GlobeFrame{center};
    _drawn = least_up > GlobeDrawing::kLeastUp &&
                 _portrait.drawing.Draw(*this, _portrait.frame)
               ? Drawing::Done
               : Drawing::TooLarge;
  }
  return _drawn == Drawing::Done ? &_portrait : nullptr;
}

void GlobeShape::PrepareToShare() const {
  Tree();
  if (const auto* const portrait = Drawn()) {
    portrait->drawing.Shape().PrepareToShare();
  } else {
    Index().ForceBuild();
  }
}

int GlobeShape::Dimension() const {
  int dimension = 0;
  for (const auto& run : Runs()) {
    dimension = std::max(dimension, DimensionOf(run.role));
  }
  return dimension;
}

bool GlobeShape::Contains(const S2Point& point) const {
  if (_drawn == Drawing::None) {
    constexpr double kSlack = 1e-14;
    const auto& [center, least_up] = Around();
    if (least_up > 0 && point.DotProd(center) < least_up - kSlack) {
      return false;
    }
  }
  if (const auto* const portrait = Drawn()) {
    const auto& [frame, drawing] = *portrait;
    const auto& shape = drawing.Shape().Shape();
    return shape.HasAreas() && GlobeDrawing::Shows(frame, point) &&
           shape.Locate(frame.PlaceOf(point)) != Location::Exterior;
  }
  if (!HasAreas()) {
    return false;
  }
  constexpr uint32_t kLocatedDirectly = 4;
  constexpr uint32_t kFewEdges = 32;
  if (_index || (_edges > kFewEdges && ++_located > kLocatedDirectly)) {
    return MakeS2ContainsPointQuery(
             &Index(), S2ContainsPointQueryOptions{S2VertexModel::CLOSED})
      .Contains(point);
  }
  return absl::c_any_of(Layers(), [&](const Layer& layer) {
    return layer.dimension() == 2 &&
           s2shapeutil::ContainsBruteForce(layer, point);
  });
}

}  // namespace irs::geo
