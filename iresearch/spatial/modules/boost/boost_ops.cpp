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

#include "iresearch/spatial/modules/boost/boost_ops.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <ranges>
#include <span>
#include <stdexcept>
#include <type_traits>
#include <vector>

#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {
namespace {

template<typename T>
constexpr int DimOfType() {
  if constexpr (std::is_same_v<T, BoostPoint> ||
                std::is_same_v<T, BoostMultiPoint>) {
    return 0;
  } else if constexpr (std::is_same_v<T, BoostLinestring> ||
                       std::is_same_v<T, BoostMultiLinestring>) {
    return 1;
  } else {
    return 2;
  }
}

int DimOf(const BoostSingle& geom) {
  return static_cast<int>(GetDimension(geom));
}

[[noreturn]] void RejectCollection() {
  throw std::runtime_error(
    "this function does not support GEOMETRYCOLLECTION arguments");
}

const BoostSingle& Only(const BoostGeometry& geom) {
  if (geom.IsCollection()) {
    RejectCollection();
  }
  return geom.Single();
}

// Boost's overlay output can carry parts with no extent -- a shared polygon
// edge comes back as the edge plus a zero-length segment at its end -- which no
// other engine reports, so they are dropped before anything sees them.
void Prune(BoostMultiPolygon& multi) {
  std::erase_if(multi,
                [](const BoostPolygon& poly) { return bg::area(poly) == 0; });
}

void Prune(BoostMultiLinestring& multi) {
  std::erase_if(multi, [](const BoostLinestring& line) {
    return line.size() < 2 || bg::length(line) == 0;
  });
}

void Prune(BoostMultiPoint& multi) {
  absl::c_sort(multi, [](const BoostPoint& a, const BoostPoint& b) {
    return a.x() != b.x() ? a.x() < b.x() : a.y() < b.y();
  });
  multi.erase(std::ranges::unique(multi,
                                  [](const BoostPoint& a, const BoostPoint& b) {
                                    return a.x() == b.x() && a.y() == b.y();
                                  })
                .begin(),
              multi.end());
}

template<typename MULTI>
BoostGeometry Collapse(MULTI multi) {
  if (multi.empty()) {
    return BoostGeometry(EmptyPart<typename MULTI::value_type>());
  }
  if (multi.size() == 1) {
    return BoostGeometry(BoostSingle{std::move(multi.front())});
  }
  return BoostGeometry(BoostSingle{std::move(multi)});
}

BoostGeometry Collapsed(const BoostPoint& first, const BoostPoint& last) {
  if (bg::equals(first, last)) {
    return BoostGeometry(BoostSingle{first});
  }
  return BoostGeometry(BoostSingle{BoostLinestring{first, last}});
}

template<typename G>
void KeepBothEnds(G& geom) {
  if constexpr (std::is_same_v<G, BoostLinestring>) {
    if (geom.size() == 1) {
      geom.push_back(geom.front());
    }
  } else if constexpr (std::is_same_v<G, BoostMultiLinestring>) {
    absl::c_for_each(geom, KeepBothEnds<BoostLinestring>);
  }
}

//----------------------------------------------------------------------------------------------------------------------
// Overlay
//
// Boost.Geometry only compiles the type pairs an operation is actually defined
// for, so each operation instantiates exactly the combinations its own
// dimension rule allows and the runtime dispatch picks the matching output
// type.
//----------------------------------------------------------------------------------------------------------------------
template<int OUT_DIM>
struct OverlayOut;

template<>
struct OverlayOut<0> {
  using type = BoostMultiPoint;
};
template<>
struct OverlayOut<1> {
  using type = BoostMultiLinestring;
};
template<>
struct OverlayOut<2> {
  using type = BoostMultiPolygon;
};

template<int OUT_DIM>
typename OverlayOut<OUT_DIM>::type RunIntersection(const BoostSingle& lhs,
                                                   const BoostSingle& rhs) {
  typename OverlayOut<OUT_DIM>::type out;
  boost::variant2::visit(
    [&](const auto& a, const auto& b) {
      using A = std::decay_t<decltype(a)>;
      using B = std::decay_t<decltype(b)>;
      if constexpr (std::min(DimOfType<A>(), DimOfType<B>()) >= OUT_DIM) {
        bg::intersection(a, b, out);
      }
    },
    lhs, rhs);
  Prune(out);
  return out;
}

template<int OUT_DIM>
typename OverlayOut<OUT_DIM>::type RunSameDim(const BoostOverlay op,
                                              const BoostSingle& lhs,
                                              const BoostSingle& rhs) {
  typename OverlayOut<OUT_DIM>::type out;
  boost::variant2::visit(
    [&](const auto& a, const auto& b) {
      using A = std::decay_t<decltype(a)>;
      using B = std::decay_t<decltype(b)>;
      if constexpr (DimOfType<A>() == OUT_DIM && DimOfType<B>() == OUT_DIM) {
        if (op == BoostOverlay::UNION) {
          bg::union_(a, b, out);
        } else {
          bg::sym_difference(a, b, out);
        }
      }
    },
    lhs, rhs);
  Prune(out);
  return out;
}

template<int OUT_DIM>
typename OverlayOut<OUT_DIM>::type RunDifference(const BoostSingle& lhs,
                                                 const BoostSingle& rhs) {
  typename OverlayOut<OUT_DIM>::type out;
  boost::variant2::visit(
    [&](const auto& a, const auto& b) {
      using A = std::decay_t<decltype(a)>;
      using B = std::decay_t<decltype(b)>;
      if constexpr (DimOfType<A>() == OUT_DIM && DimOfType<B>() >= OUT_DIM) {
        bg::difference(a, b, out);
      }
    },
    lhs, rhs);
  Prune(out);
  return out;
}

void AppendRings(const BoostPolygon& poly, BoostMultiLinestring& out) {
  const auto ring_to_line = [](const auto& ring) {
    BoostLinestring line;
    line.reserve(ring.size());
    for (const auto& vertex : ring) {
      line.push_back(vertex);
    }
    return line;
  };
  irs::containers::ReserveMore(out, poly.inners().size() + 1);
  if (!poly.outer().empty()) {
    out.push_back(ring_to_line(poly.outer()));
  }
  for (const auto& inner : poly.inners()) {
    out.push_back(ring_to_line(inner));
  }
}

BoostGeometry AsMulti(const BoostSingle& geom) {
  return boost::variant2::visit(
    [](const auto& g) -> BoostGeometry {
      using G = std::decay_t<decltype(g)>;
      if constexpr (std::is_same_v<G, BoostPoint>) {
        BoostMultiPoint multi;
        multi.push_back(g);
        return BoostGeometry(BoostSingle{std::move(multi)});
      } else {
        return BoostGeometry(BoostSingle{g});
      }
    },
    geom);
}

int ComparePoints(const BoostPoint& left, const BoostPoint& right) {
  if (left.x() != right.x()) {
    return left.x() < right.x() ? -1 : 1;
  }
  if (left.y() != right.y()) {
    return left.y() < right.y() ? -1 : 1;
  }
  return 0;
}

template<typename POINTS>
int ComparePointSequences(const POINTS& left, const POINTS& right) {
  const auto common = std::min(left.size(), right.size());
  for (size_t i = 0; i < common; i++) {
    if (const auto order = ComparePoints(left[i], right[i])) {
      return order;
    }
  }
  if (left.size() != right.size()) {
    return left.size() < right.size() ? -1 : 1;
  }
  return 0;
}

int ComparePolygons(const BoostPolygon& left, const BoostPolygon& right) {
  if (const auto order = ComparePointSequences(left.outer(), right.outer())) {
    return order;
  }
  const auto common = std::min(left.inners().size(), right.inners().size());
  for (size_t i = 0; i < common; i++) {
    if (const auto order =
          ComparePointSequences(left.inners()[i], right.inners()[i])) {
      return order;
    }
  }
  if (left.inners().size() != right.inners().size()) {
    return left.inners().size() < right.inners().size() ? -1 : 1;
  }
  return 0;
}

template<typename POINTS>
bool IsCounterClockwise(const POINTS& ring) {
  double twice_area = 0;
  for (size_t i = 0; i + 1 < ring.size(); i++) {
    twice_area += ring[i].x() * ring[i + 1].y() - ring[i + 1].x() * ring[i].y();
  }
  return twice_area > 0;
}

template<typename POINTS>
void NormalizeRing(POINTS& ring, const bool clockwise) {
  if (ring.size() < 2) {
    return;
  }
  size_t first = 0;
  for (size_t i = 1; i + 1 < ring.size(); i++) {
    if (ComparePoints(ring[first], ring[i]) > 0) {
      first = i;
    }
  }
  const auto open_ring = std::span{ring}.first(ring.size() - 1);
  absl::c_rotate(open_ring, open_ring.begin() + first);
  ring.back() = ring.front();
  if (IsCounterClockwise(ring) == clockwise) {
    absl::c_reverse(ring);
  }
}

void NormalizeInPlace(BoostPoint&) {}

void NormalizeInPlace(BoostLinestring& line) {
  if (line.size() > 1 && ComparePoints(line.front(), line.back()) == 0) {
    NormalizeRing(line, true);
    return;
  }
  for (size_t i = 0; i < line.size() / 2; i++) {
    if (const auto order = ComparePoints(line[i], line[line.size() - 1 - i])) {
      if (order > 0) {
        absl::c_reverse(line);
      }
      return;
    }
  }
}

void NormalizeInPlace(BoostPolygon& polygon) {
  NormalizeRing(polygon.outer(), true);
  for (auto& hole : polygon.inners()) {
    NormalizeRing(hole, false);
  }
  absl::c_sort(polygon.inners(), [](const auto& left, const auto& right) {
    return ComparePointSequences(left, right) > 0;
  });
}

void NormalizeInPlace(BoostMultiPoint& multi) {
  absl::c_sort(multi, [](const BoostPoint& left, const BoostPoint& right) {
    return ComparePoints(left, right) > 0;
  });
}

void NormalizeInPlace(BoostMultiLinestring& multi) {
  for (auto& line : multi) {
    NormalizeInPlace(line);
  }
  absl::c_sort(multi,
               [](const BoostLinestring& left, const BoostLinestring& right) {
                 return ComparePointSequences(left, right) > 0;
               });
}

void NormalizeInPlace(BoostMultiPolygon& multi) {
  for (auto& polygon : multi) {
    NormalizeInPlace(polygon);
  }
  absl::c_sort(multi, [](const BoostPolygon& left, const BoostPolygon& right) {
    return ComparePolygons(left, right) > 0;
  });
}

double PointDistance(const BoostPoint& left, const BoostPoint& right) {
  const auto dx = left.x() - right.x();
  const auto dy = left.y() - right.y();
  return std::sqrt(dx * dx + dy * dy);
}

class ClosestToCentroid {
 public:
  explicit ClosestToCentroid(const BoostPoint& centroid) : centroid(centroid) {}

  void Add(const BoostPoint& point) {
    const auto distance = PointDistance(point, centroid);
    if (distance < min_distance) {
      min_distance = distance;
      closest = point;
      found = true;
    }
  }

  bool Found() const { return found; }
  const BoostPoint& Closest() const { return closest; }

 private:
  BoostPoint centroid;
  double min_distance = std::numeric_limits<double>::max();
  BoostPoint closest;
  bool found = false;
};

BoostPoint PointCentroid(std::span<const BoostPoint> points) {
  double sum_x = 0;
  double sum_y = 0;
  for (const auto& point : points) {
    sum_x += point.x();
    sum_y += point.y();
  }
  const auto count = static_cast<double>(points.size());
  return BoostPoint(sum_x / count, sum_y / count);
}

BoostPoint LineCentroid(std::span<const BoostLinestring> lines) {
  double total_length = 0;
  double sum_x = 0;
  double sum_y = 0;
  std::vector<BoostPoint> fallback;
  for (const auto& line : lines) {
    double line_length = 0;
    for (size_t i = 0; i + 1 < line.size(); i++) {
      const auto length = PointDistance(line[i], line[i + 1]);
      if (length == 0) {
        continue;
      }
      line_length += length;
      sum_x += length * ((line[i].x() + line[i + 1].x()) / 2);
      sum_y += length * ((line[i].y() + line[i + 1].y()) / 2);
    }
    total_length += line_length;
    if (line_length == 0 && !line.empty()) {
      fallback.push_back(line.front());
    }
  }
  if (total_length > 0) {
    return BoostPoint(sum_x / total_length, sum_y / total_length);
  }
  return PointCentroid(fallback);
}

BoostPoint InteriorPointOfLines(std::span<const BoostLinestring> lines) {
  ClosestToCentroid closest(LineCentroid(lines));
  for (const auto& line : lines) {
    for (size_t i = 1; i + 1 < line.size(); i++) {
      closest.Add(line[i]);
    }
  }
  if (!closest.Found()) {
    for (const auto& line : lines) {
      if (!line.empty()) {
        closest.Add(line.front());
        closest.Add(line.back());
      }
    }
  }
  if (!closest.Found()) {
    throw std::runtime_error("ST_PointOnSurface: geometry is empty");
  }
  return closest.Closest();
}

BoostPoint InteriorPointOfPoints(std::span<const BoostPoint> points) {
  if (points.empty()) {
    throw std::runtime_error("ST_PointOnSurface: geometry is empty");
  }
  ClosestToCentroid closest(PointCentroid(points));
  for (const auto& point : points) {
    closest.Add(point);
  }
  return closest.Closest();
}

double ScanLineY(const BoostPolygon& polygon) {
  auto lo = std::numeric_limits<double>::infinity();
  auto hi = -std::numeric_limits<double>::infinity();
  for (const auto& point : polygon.outer()) {
    lo = std::min(lo, point.y());
    hi = std::max(hi, point.y());
  }
  const auto centre = (lo + hi) / 2;
  const auto narrow = [&](const double y) {
    if (y <= centre) {
      if (y > lo) {
        lo = y;
      }
    } else if (y < hi) {
      hi = y;
    }
  };
  for (const auto& point : polygon.outer()) {
    narrow(point.y());
  }
  for (const auto& hole : polygon.inners()) {
    for (const auto& point : hole) {
      narrow(point.y());
    }
  }
  return (hi + lo) / 2;
}

template<typename POINTS>
void AddScanLineCrossings(const POINTS& ring, const double y,
                          std::vector<double>& crossings) {
  for (size_t i = 1; i < ring.size(); i++) {
    const auto& p0 = ring[i - 1];
    const auto& p1 = ring[i];
    const auto y0 = p0.y();
    const auto y1 = p1.y();
    if ((y0 > y && y1 > y) || (y0 < y && y1 < y) || y0 == y1) {
      continue;
    }
    if ((y0 == y && y1 < y) || (y1 == y && y0 < y)) {
      continue;
    }
    const auto x0 = p0.x();
    const auto x1 = p1.x();
    if (x0 == x1) {
      crossings.push_back(x0);
      continue;
    }
    const auto slope = (y1 - y0) / (x1 - x0);
    crossings.push_back(x0 + ((y - y0) / slope));
  }
}

struct InteriorSection {
  BoostPoint point;
  double width;
};

InteriorSection WidestInteriorSection(const BoostPolygon& polygon) {
  const auto y = ScanLineY(polygon);
  InteriorSection section{polygon.outer().front(), 0};
  std::vector<double> crossings;
  AddScanLineCrossings(polygon.outer(), y, crossings);
  for (const auto& hole : polygon.inners()) {
    AddScanLineCrossings(hole, y, crossings);
  }
  if (crossings.size() % 2 != 0) {
    throw std::runtime_error(
      "ST_PointOnSurface: odd number of scan-line crossings, the polygon is "
      "invalid");
  }
  absl::c_sort(crossings);
  for (size_t i = 0; i < crossings.size(); i += 2) {
    const auto width = crossings[i + 1] - crossings[i];
    if (width > section.width) {
      section.width = width;
      section.point = BoostPoint((crossings[i] + crossings[i + 1]) / 2, y);
    }
  }
  return section;
}

BoostPoint InteriorPointOfPolygons(std::span<const BoostPolygon> polygons) {
  auto max_width = -1.0;
  BoostPoint point;
  for (const auto& polygon : polygons) {
    if (polygon.outer().empty()) {
      continue;
    }
    const auto section = WidestInteriorSection(polygon);
    if (section.width > max_width) {
      max_width = section.width;
      point = section.point;
    }
  }
  if (max_width < 0) {
    throw std::runtime_error("ST_PointOnSurface: geometry is empty");
  }
  return point;
}

}  // namespace

BoostGeometry Overlay(const BoostOverlay op, const BoostGeometry& lhs_geom,
                      const BoostGeometry& rhs_geom) {
  const auto lhs_empty = lhs_geom.IsEmpty();
  const auto rhs_empty = rhs_geom.IsEmpty();
  if (lhs_empty || rhs_empty) {
    switch (op) {
      case BoostOverlay::INTERSECTION:
        return rhs_empty ? rhs_geom : lhs_geom;
      case BoostOverlay::DIFFERENCE:
        return lhs_geom;
      case BoostOverlay::UNION:
        return lhs_empty ? rhs_geom : lhs_geom;
      case BoostOverlay::SYM_DIFFERENCE:
        return rhs_empty ? lhs_geom : rhs_geom;
    }
  }
  const auto& lhs = Only(lhs_geom);
  const auto& rhs = Only(rhs_geom);

  const auto ldim = DimOf(lhs);
  const auto rdim = DimOf(rhs);

  switch (op) {
    case BoostOverlay::INTERSECTION: {
      // Two shapes of the same dimension can still meet in a lower one --
      // crossing lines share a point, polygons sharing an edge share a line --
      // so take the highest dimension that actually produced something. A
      // zero-measure result means the shapes only meet in a lower dimension:
      // Boost reports crossing lines as a zero-length linestring rather than as
      // nothing, so measure is the test, not container size.
      const auto top = std::min(ldim, rdim);
      if (top == 2) {
        auto areal = RunIntersection<2>(lhs, rhs);
        if (bg::area(areal) > 0) {
          return Collapse(std::move(areal));
        }
      }
      if (top >= 1) {
        auto linear = RunIntersection<1>(lhs, rhs);
        if (bg::length(linear) > 0) {
          return Collapse(std::move(linear));
        }
      }
      auto pointwise = RunIntersection<0>(lhs, rhs);
      if (!pointwise.empty() || top == 0) {
        return Collapse(std::move(pointwise));
      }
      return top == 2 ? Collapse(BoostMultiPolygon{})
                      : Collapse(BoostMultiLinestring{});
    }
    case BoostOverlay::DIFFERENCE: {
      if (rdim < ldim) {
        return AsMulti(lhs);
      }
      switch (ldim) {
        case 2:
          return Collapse(RunDifference<2>(lhs, rhs));
        case 1:
          return Collapse(RunDifference<1>(lhs, rhs));
        default:
          return Collapse(RunDifference<0>(lhs, rhs));
      }
    }
    case BoostOverlay::UNION:
    case BoostOverlay::SYM_DIFFERENCE: {
      if (ldim != rdim) {
        throw std::runtime_error(
          "this function needs both geometries to have the same dimension: "
          "mixing points, lines and polygons "
          "would produce a GEOMETRYCOLLECTION, which the geometry engine "
          "cannot build");
      }
      switch (ldim) {
        case 2:
          return Collapse(RunSameDim<2>(op, lhs, rhs));
        case 1:
          return Collapse(RunSameDim<1>(op, lhs, rhs));
        default:
          return Collapse(RunSameDim<0>(op, lhs, rhs));
      }
    }
    default:
      throw std::runtime_error("unknown overlay operation");
  }
}

//----------------------------------------------------------------------------------------------------------------------
// Distance
//----------------------------------------------------------------------------------------------------------------------

namespace {

bg::model::segment<BoostPoint> NearestSegment(const BoostGeometry& lhs_geom,
                                              const BoostGeometry& rhs_geom) {
  const auto& lhs = Only(lhs_geom);
  const auto& rhs = Only(rhs_geom);

  bg::model::segment<BoostPoint> seg;
  boost::variant2::visit(
    [&](const auto& a, const auto& b) { bg::closest_points(a, b, seg); }, lhs,
    rhs);
  return seg;
}

}  // namespace

BoostGeometry ClosestPoint(const BoostGeometry& lhs, const BoostGeometry& rhs) {
  const auto seg = NearestSegment(lhs, rhs);
  return BoostGeometry(BoostSingle{seg.first});
}

BoostGeometry ShortestLine(const BoostGeometry& lhs, const BoostGeometry& rhs) {
  const auto seg = NearestSegment(lhs, rhs);
  BoostLinestring line;
  line.push_back(seg.first);
  line.push_back(seg.second);
  return BoostGeometry(BoostSingle{std::move(line)});
}

//----------------------------------------------------------------------------------------------------------------------
// Unary
//----------------------------------------------------------------------------------------------------------------------
BoostGeometry Buffer(const BoostGeometry& geom, const double distance,
                     const int quad_segments) {
  const auto& single = Only(geom);

  // PostGIS counts segments per quarter circle, Boost.Geometry per full circle.
  const auto points_per_circle =
    static_cast<size_t>(std::max(1, quad_segments) * 4);

  BoostMultiPolygon out;
  boost::variant2::visit(
    [&](const auto& g) {
      bg::buffer(g, out,
                 bg::strategy::buffer::distance_symmetric<double>(distance),
                 bg::strategy::buffer::side_straight(),
                 bg::strategy::buffer::join_round(points_per_circle),
                 bg::strategy::buffer::end_round(points_per_circle),
                 bg::strategy::buffer::point_circle(points_per_circle));
    },
    single);
  return Collapse(std::move(out));
}

BoostGeometry ConvexHull(const BoostGeometry& geom) {
  BoostPolygon hull;
  if (geom.IsCollection()) {
    BoostMultiPoint all;
    for (const auto& part : geom.Parts()) {
      boost::variant2::visit(
        [&](const auto& g) {
          bg::for_each_point(g, [&](const BoostPoint& p) { all.push_back(p); });
        },
        part);
    }
    bg::convex_hull(all, hull);
  } else {
    boost::variant2::visit([&](const auto& g) { bg::convex_hull(g, hull); },
                           geom.Single());
  }
  const auto& ring = hull.outer();
  if (ring.size() == 4 && bg::equals(ring[0], ring[2])) {
    return Collapsed(ring[0], ring[1]);
  }
  return BoostGeometry(BoostSingle{std::move(hull)});
}

BoostGeometry Envelope(const BoostGeometry& geom) {
  bg::model::box<BoostPoint> box;
  bg::assign_inverse(box);

  const auto expand = [&](const BoostSingle& part) {
    bg::model::box<BoostPoint> part_box;
    boost::variant2::visit([&](const auto& g) { bg::envelope(g, part_box); },
                           part);
    bg::expand(box, part_box);
  };

  if (geom.IsCollection()) {
    for (const auto& part : geom.Parts()) {
      expand(part);
    }
  } else {
    expand(geom.Single());
  }

  const auto xmin = bg::get<bg::min_corner, 0>(box);
  const auto ymin = bg::get<bg::min_corner, 1>(box);
  const auto xmax = bg::get<bg::max_corner, 0>(box);
  const auto ymax = bg::get<bg::max_corner, 1>(box);

  // A degenerate extent collapses to the shape it actually covers, the way
  // PostGIS reports it.
  if (xmin == xmax || ymin == ymax) {
    return Collapsed(BoostPoint{xmin, ymin}, BoostPoint{xmax, ymax});
  }

  BoostPolygon poly;
  poly.outer().push_back(BoostPoint{xmin, ymin});
  poly.outer().push_back(BoostPoint{xmin, ymax});
  poly.outer().push_back(BoostPoint{xmax, ymax});
  poly.outer().push_back(BoostPoint{xmax, ymin});
  poly.outer().push_back(BoostPoint{xmin, ymin});
  return BoostGeometry(BoostSingle{std::move(poly)});
}

BoostGeometry Simplify(const BoostGeometry& geom, const double tolerance) {
  const auto& single = Only(geom);
  return boost::variant2::visit(
    [&](const auto& g) -> BoostGeometry {
      using G = std::decay_t<decltype(g)>;
      if constexpr (DimOfType<G>() == 0) {
        return BoostGeometry(BoostSingle{g});
      } else {
        G out;
        bg::simplify(g, out, tolerance);
        KeepBothEnds(out);
        return BoostGeometry(BoostSingle{std::move(out)});
      }
    },
    single);
}

BoostGeometry PointOnSurface(const BoostGeometry& geom) {
  const auto& single = Only(geom);
  const auto point = boost::variant2::visit(
    [](const auto& g) -> BoostPoint {
      using G = std::decay_t<decltype(g)>;
      if constexpr (std::is_same_v<G, BoostPoint>) {
        return g;
      } else if constexpr (std::is_same_v<G, BoostMultiPoint>) {
        return InteriorPointOfPoints(g);
      } else if constexpr (std::is_same_v<G, BoostLinestring>) {
        return InteriorPointOfLines(std::span<const BoostLinestring>(&g, 1));
      } else if constexpr (std::is_same_v<G, BoostMultiLinestring>) {
        return InteriorPointOfLines(g);
      } else if constexpr (std::is_same_v<G, BoostPolygon>) {
        return InteriorPointOfPolygons(std::span<const BoostPolygon>(&g, 1));
      } else {
        return InteriorPointOfPolygons(g);
      }
    },
    single);
  return BoostGeometry(BoostSingle{point});
}

namespace {

BoostMultiPoint PointsOfOddCount(const BoostMultiPoint& points) {
  auto order =
    std::views::iota(size_t{0}, points.size()) | std::ranges::to<std::vector>();
  absl::c_stable_sort(order, [&](const size_t left, const size_t right) {
    return ComparePoints(points[left], points[right]) < 0;
  });
  std::vector<size_t> odd;
  for (const auto same :
       order | std::views::chunk_by([&](const size_t left, const size_t right) {
         return ComparePoints(points[left], points[right]) == 0;
       })) {
    if (std::ranges::distance(same) % 2 != 0) {
      odd.push_back(same.back());
    }
  }
  absl::c_sort(odd);
  BoostMultiPoint result;
  result.reserve(odd.size());
  absl::c_transform(odd, std::back_inserter(result),
                    [&](const size_t at) { return points[at]; });
  return result;
}

}  // namespace

BoostGeometry Boundary(const BoostGeometry& geom) {
  const auto& single = Only(geom);
  return boost::variant2::visit(
    [](const auto& g) -> BoostGeometry {
      using G = std::decay_t<decltype(g)>;
      if constexpr (DimOfType<G>() == 2) {
        BoostMultiLinestring rings;
        if constexpr (std::is_same_v<G, BoostPolygon>) {
          AppendRings(g, rings);
        } else {
          absl::c_for_each(
            g, [&](const BoostPolygon& poly) { AppendRings(poly, rings); });
        }
        return rings.empty() ? BoostGeometry(BoostSingle{std::move(rings)})
                             : Collapse(std::move(rings));
      } else if constexpr (std::is_same_v<G, BoostLinestring>) {
        BoostMultiPoint ends;
        if (!g.empty() && !bg::equals(g.front(), g.back())) {
          ends.push_back(g.front());
          ends.push_back(g.back());
        }
        return BoostGeometry(BoostSingle{std::move(ends)});
      } else if constexpr (std::is_same_v<G, BoostMultiLinestring>) {
        BoostMultiPoint ends;
        for (const auto& line : g) {
          if (!line.empty()) {
            ends.push_back(line.front());
            ends.push_back(line.back());
          }
        }
        return BoostGeometry(BoostSingle{PointsOfOddCount(ends)});
      } else {
        return BoostGeometry(EmptyPart<G>());
      }
    },
    single);
}

BoostGeometry Normalize(const BoostGeometry& geom) {
  auto single = Only(geom);
  boost::variant2::visit([](auto& g) { NormalizeInPlace(g); }, single);
  return BoostGeometry(std::move(single));
}

BoostGeometry RemoveRepeatedPoints(const BoostGeometry& geom) {
  const auto& single = Only(geom);
  return boost::variant2::visit(
    [](const auto& g) -> BoostGeometry {
      using G = std::decay_t<decltype(g)>;
      if constexpr (std::is_same_v<G, BoostPoint>) {
        return BoostGeometry(BoostSingle{g});
      } else {
        G out = g;
        bg::unique(out);
        KeepBothEnds(out);
        return BoostGeometry(BoostSingle{std::move(out)});
      }
    },
    single);
}

bool IsValid(const BoostGeometry& geom) {
  const auto valid = [](const BoostSingle& part) {
    return boost::variant2::visit(
      [](const auto& g) { return bg::is_empty(g) || bg::is_valid(g); }, part);
  };
  if (geom.IsCollection()) {
    for (const auto& part : geom.Parts()) {
      if (!valid(part)) {
        return false;
      }
    }
    return true;
  }
  return valid(geom.Single());
}

bool IsSimple(const BoostGeometry& geom) {
  return absl::c_all_of(geom.Parts(), [](const BoostSingle& part) {
    return boost::variant2::visit(
      [](const auto& g) {
        if (bg::is_simple(g)) {
          return true;
        }
        auto distinct = g;
        bg::unique(distinct);
        return bg::num_points(distinct) != bg::num_points(g) &&
               bg::is_simple(distinct);
      },
      part);
  });
}

bool IsRing(const BoostGeometry& geom) {
  const auto& single = Only(geom);
  if (!boost::variant2::holds_alternative<BoostLinestring>(single)) {
    return false;
  }
  const auto& line = boost::variant2::get<BoostLinestring>(single);
  if (line.size() < 4 || !bg::equals(line.front(), line.back())) {
    return false;
  }
  return bg::is_simple(line);
}

}  // namespace duckdb
