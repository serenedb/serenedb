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

#include "server/function/spatial/boost/ops.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <compare>
#include <iterator>
#include <limits>
#include <numbers>
#include <ranges>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"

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
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("this function does not support GEOMETRYCOLLECTION arguments"));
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

int ComparePoints(const BoostPoint& left, const BoostPoint& right) {
  auto order = std::weak_order(left.x(), right.x());
  if (order == 0) {
    order = std::weak_order(left.y(), right.y());
  }
  return order < 0 ? -1 : order > 0;
}

void Prune(BoostMultiPoint& multi) {
  irs::containers::SortUnique(
    multi,
    [](const BoostPoint& left, const BoostPoint& right) {
      return ComparePoints(left, right) < 0;
    },
    [](const BoostPoint& left, const BoostPoint& right) {
      return left.x() == right.x() && left.y() == right.y();
    });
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
OverlayOut<OUT_DIM>::type RunIntersection(const BoostSingle& lhs,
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
OverlayOut<OUT_DIM>::type RunSameDim(const BoostOverlay op,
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
OverlayOut<OUT_DIM>::type RunDifference(const BoostSingle& lhs,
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

BoostLinestring AsLine(const BoostPolygon::ring_type& ring) {
  return {ring.begin(), ring.end()};
}

void AppendRings(const BoostPolygon& poly, BoostMultiLinestring& out) {
  irs::containers::ReserveMore(out, poly.inners().size() + 1);
  if (!poly.outer().empty()) {
    out.push_back(AsLine(poly.outer()));
  }
  for (const auto& inner : poly.inners()) {
    out.push_back(AsLine(inner));
  }
}

template<typename G>
BoostMultiLinestring RingsOf(const G& areas) {
  BoostMultiLinestring rings;
  if constexpr (std::is_same_v<G, BoostPolygon>) {
    AppendRings(areas, rings);
  } else {
    for (const auto& poly : areas) {
      AppendRings(poly, rings);
    }
  }
  return rings;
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
  irs::TrackedVector<BoostPoint> fallback;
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_PointOnSurface: geometry is empty"));
  }
  return closest.Closest();
}

BoostPoint InteriorPointOfPoints(std::span<const BoostPoint> points) {
  if (points.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_PointOnSurface: geometry is empty"));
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
      lo = std::max(lo, y);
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
                          irs::TrackedVector<double>& crossings) {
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
  irs::TrackedVector<double> crossings;
  AddScanLineCrossings(polygon.outer(), y, crossings);
  for (const auto& hole : polygon.inners()) {
    AddScanLineCrossings(hole, y, crossings);
  }
  if (crossings.size() % 2 != 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_PointOnSurface: odd number of scan-line "
                            "crossings, the polygon is invalid"));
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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("ST_PointOnSurface: geometry is empty"));
  }
  return point;
}

using BoostBox = bg::model::box<BoostPoint>;

struct RoundedPoint {
  BoostPoint from;
  BoostPoint to;
};

bool PointLess(const BoostPoint& left, const BoostPoint& right) {
  return ComparePoints(left, right) < 0;
}

template<size_t Axis>
double RoundestCoordinate(std::span<const BoostPoint> points) {
  const auto trailing_zeros = [](const double value) {
    return std::countr_zero(std::bit_cast<uint64_t>(value));
  };
  return std::ranges::max(
    points | std::views::transform(
               [](const BoostPoint& point) { return bg::get<Axis>(point); }),
    {}, trailing_zeros);
}

template<size_t Axis, typename F>
void ForEachCluster(std::span<BoostPoint> points, const double tolerance,
                    F&& visit) {
  while (!points.empty()) {
    const auto first = bg::get<Axis>(points.front());
    const auto end = absl::c_find_if(points, [&](const BoostPoint& point) {
      return bg::get<Axis>(point) - first > tolerance;
    });
    const auto size = static_cast<size_t>(end - points.begin());
    if (size > 1) {
      visit(points.first(size));
    }
    points = points.subspan(size);
  }
}

struct CommonArea {
  double min_x;
  double min_y;
  double max_x;
  double max_y;
  double tolerance;

  bool IsEmpty() const { return min_x > max_x || min_y > max_y; }

  bool Contains(const BoostPoint& point) const {
    return point.x() >= min_x && point.x() <= max_x && point.y() >= min_y &&
           point.y() <= max_y;
  }
};

CommonArea GetCommonArea(const BoostSingle& lhs, const BoostSingle& rhs) {
  constexpr auto kRounding = 0x1p-46;
  const auto box_of = [](const BoostSingle& geom) {
    return boost::variant2::visit(
      [](const auto& part) { return bg::return_envelope<BoostBox>(part); },
      geom);
  };
  const auto lhs_box = box_of(lhs);
  const auto rhs_box = box_of(rhs);
  const auto min_x =
    std::max(lhs_box.min_corner().x(), rhs_box.min_corner().x());
  const auto min_y =
    std::max(lhs_box.min_corner().y(), rhs_box.min_corner().y());
  const auto max_x =
    std::min(lhs_box.max_corner().x(), rhs_box.max_corner().x());
  const auto max_y =
    std::min(lhs_box.max_corner().y(), rhs_box.max_corner().y());
  const auto tolerance = std::max({std::abs(min_x), std::abs(min_y),
                                   std::abs(max_x), std::abs(max_y)}) *
                         kRounding;
  return {min_x - tolerance, min_y - tolerance, max_x + tolerance,
          max_y + tolerance, tolerance};
}

class PointGrid {
 public:
  explicit PointGrid(const CommonArea& area)
    : _origin(area.min_x - area.tolerance, area.min_y - area.tolerance),
      _cells_per_x(CellsPerUnit(area.max_x - area.min_x, area.tolerance)),
      _cells_per_y(CellsPerUnit(area.max_y - area.min_y, area.tolerance)),
      _reach_x(area.tolerance * _cells_per_x),
      _reach_y(area.tolerance * _cells_per_y) {}

  void Add(const BoostPoint& point) {
    const auto x = X(point);
    const auto y = Y(point);
    const auto columns = Column(x - _reach_x) | Column(x + _reach_x);
    _rows[static_cast<int>(y - _reach_y)] |= columns;
    _rows[static_cast<int>(y + _reach_y)] |= columns;
  }

  bool HasNeighbor(const BoostPoint& point) const {
    return (_rows[static_cast<int>(Y(point))] & Column(X(point))) != 0;
  }

 private:
  static constexpr int kCells = 64;

  static double CellsPerUnit(const double extent, const double tolerance) {
    const auto reach = 2 * tolerance;
    return 1 / std::max({(extent + reach) / (kCells - 1), reach,
                         std::numeric_limits<double>::min()});
  }

  static uint64_t Column(const double x) {
    return uint64_t{1} << static_cast<int>(x);
  }

  double X(const BoostPoint& point) const {
    return (point.x() - _origin.x()) * _cells_per_x;
  }

  double Y(const BoostPoint& point) const {
    return (point.y() - _origin.y()) * _cells_per_y;
  }

  const BoostPoint _origin;
  const double _cells_per_x;
  const double _cells_per_y;
  const double _reach_x;
  const double _reach_y;
  std::array<uint64_t, kCells> _rows{};
};

template<typename F>
bool ForEachPointIn(const CommonArea& area, const BoostSingle& geom,
                    F&& visit) {
  bool found = false;
  boost::variant2::visit(
    [&](const auto& part) {
      bg::for_each_point(part, [&](const BoostPoint& point) {
        if (area.Contains(point)) {
          found = true;
          visit(point);
        }
      });
    },
    geom);
  return found;
}

irs::TrackedVector<BoostPoint> NeighborPoints(const BoostSingle& lhs,
                                              const BoostSingle& rhs,
                                              const CommonArea& area) {
  irs::TrackedVector<BoostPoint> neighbors;
  if (area.IsEmpty() ||
      !std::isfinite(area.max_x - area.min_x + area.max_y - area.min_y)) {
    return neighbors;
  }
  PointGrid rhs_grid(area);
  if (!ForEachPointIn(area, rhs,
                      [&](const BoostPoint& point) { rhs_grid.Add(point); })) {
    return neighbors;
  }
  PointGrid lhs_grid(area);
  ForEachPointIn(area, lhs, [&](const BoostPoint& point) {
    if (rhs_grid.HasNeighbor(point)) {
      lhs_grid.Add(point);
      neighbors.push_back(point);
    }
  });
  if (!neighbors.empty()) {
    ForEachPointIn(area, rhs, [&](const BoostPoint& point) {
      if (lhs_grid.HasNeighbor(point)) {
        neighbors.push_back(point);
      }
    });
  }
  return neighbors;
}

irs::TrackedVector<RoundedPoint> RoundedPoints(const BoostSingle& lhs,
                                               const BoostSingle& rhs,
                                               const CommonArea& area) {
  auto points = NeighborPoints(lhs, rhs, area);
  absl::c_sort(points, [](const BoostPoint& left, const BoostPoint& right) {
    return left.x() < right.x();
  });
  irs::TrackedVector<RoundedPoint> rounded;
  ForEachCluster<0>(points, area.tolerance, [&](std::span<BoostPoint> column) {
    absl::c_sort(column, [](const BoostPoint& left, const BoostPoint& right) {
      return left.y() < right.y();
    });
    ForEachCluster<1>(column, area.tolerance, [&](std::span<BoostPoint> same) {
      const BoostPoint to{RoundestCoordinate<0>(same),
                          RoundestCoordinate<1>(same)};
      for (const auto& from : same) {
        if (ComparePoints(from, to) != 0) {
          rounded.push_back({from, to});
        }
      }
    });
  });
  absl::c_sort(rounded,
               [](const RoundedPoint& left, const RoundedPoint& right) {
                 return PointLess(left.from, right.from);
               });
  return rounded;
}

BoostGeometry EmptyIntersection(const int dim) {
  switch (dim) {
    case 2:
      return Collapse(BoostMultiPolygon{});
    case 1:
      return Collapse(BoostMultiLinestring{});
    default:
      return Collapse(BoostMultiPoint{});
  }
}

BoostGeometry RunOverlay(const BoostOverlay op, const BoostSingle& lhs,
                         const BoostSingle& rhs) {
  const auto ldim = DimOf(lhs);
  const auto rdim = DimOf(rhs);

  switch (op) {
    case BoostOverlay::INTERSECTION: {
      // Two shapes of the same dimension can still meet in a lower one --
      // crossing lines share a point, polygons sharing an edge share a line --
      // so take the highest dimension that actually produced something.
      const auto top = std::min(ldim, rdim);
      if (top == 2) {
        auto areal = RunIntersection<2>(lhs, rhs);
        if (!areal.empty()) {
          return Collapse(std::move(areal));
        }
      }
      if (top >= 1) {
        auto linear = RunIntersection<1>(lhs, rhs);
        if (!linear.empty()) {
          return Collapse(std::move(linear));
        }
      }
      auto pointwise = RunIntersection<0>(lhs, rhs);
      return pointwise.empty() ? EmptyIntersection(top)
                               : Collapse(std::move(pointwise));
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("this function needs both geometries to have the same "
                  "dimension: mixing points, lines and polygons would produce "
                  "a GEOMETRYCOLLECTION, which the geometry engine cannot "
                  "build"));
      }
      switch (ldim) {
        case 2:
          if (op == BoostOverlay::SYM_DIFFERENCE) {
            return Overlay(BoostOverlay::UNION,
                           Collapse(RunDifference<2>(lhs, rhs)),
                           Collapse(RunDifference<2>(rhs, lhs)));
          }
          return Collapse(RunSameDim<2>(op, lhs, rhs));
        case 1:
          return Collapse(RunSameDim<1>(op, lhs, rhs));
        default:
          return Collapse(RunSameDim<0>(op, lhs, rhs));
      }
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("unknown overlay operation"));
  }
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

  const auto area = GetCommonArea(lhs, rhs);
  if (op == BoostOverlay::INTERSECTION && area.IsEmpty()) {
    return EmptyIntersection(std::min(DimOf(lhs), DimOf(rhs)));
  }
  const auto rounded = RoundedPoints(lhs, rhs, area);
  if (rounded.empty()) {
    return RunOverlay(op, lhs, rhs);
  }
  const auto round = [&](auto geom) {
    boost::variant2::visit(
      [&](auto& part) {
        bg::for_each_point(part, [&](BoostPoint& point) {
          const auto found = absl::c_lower_bound(
            rounded, point,
            [](const RoundedPoint& entry, const BoostPoint& at) {
              return PointLess(entry.from, at);
            });
          if (found != rounded.end() &&
              ComparePoints(found->from, point) == 0) {
            point = found->to;
          }
        });
      },
      geom);
    return geom;
  };
  return RunOverlay(op, round(lhs), round(rhs));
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
namespace {

bool ShareArea(const BoostBox& left, const BoostBox& right) {
  return left.min_corner().x() < right.max_corner().x() &&
         right.min_corner().x() < left.max_corner().x() &&
         left.min_corner().y() < right.max_corner().y() &&
         right.min_corner().y() < left.max_corner().y();
}

struct Island {
  explicit Island(BoostPolygon polygon_p)
    : polygon(std::move(polygon_p)),
      box(bg::return_envelope<BoostBox>(polygon)) {}

  BoostPolygon polygon;
  BoostBox box;
};

using Islands = irs::TrackedVector<Island>;

BoostBox BoxOf(const Islands& islands) {
  auto box = bg::make_inverse<BoostBox>();
  for (const auto& island : islands) {
    bg::expand(box, island.box);
  }
  return box;
}

BoostMultiPolygon PolygonsOf(Islands islands) {
  BoostMultiPolygon polygons;
  polygons.reserve(islands.size());
  for (auto& island : islands) {
    polygons.push_back(std::move(island.polygon));
  }
  return polygons;
}

void MoveApart(Islands& islands, const BoostBox& other, Islands& out) {
  const auto apart = absl::c_partition(islands, [&](const Island& island) {
    return ShareArea(island.box, other);
  });
  std::move(apart, islands.end(), std::back_inserter(out));
  islands.erase(apart, islands.end());
}

Islands UnionOf(Islands lhs, Islands rhs) {
  const auto lhs_box = BoxOf(lhs);
  const auto rhs_box = BoxOf(rhs);
  Islands out;
  MoveApart(lhs, rhs_box, out);
  MoveApart(rhs, lhs_box, out);
  if (lhs.empty() || rhs.empty()) {
    out.append_range(std::views::as_rvalue(lhs));
    out.append_range(std::views::as_rvalue(rhs));
    return out;
  }
  auto met = Overlay(BoostOverlay::UNION,
                     BoostGeometry(BoostSingle{PolygonsOf(std::move(lhs))}),
                     BoostGeometry(BoostSingle{PolygonsOf(std::move(rhs))}))
               .Single();
  if (auto* poly = boost::variant2::get_if<BoostPolygon>(&met)) {
    out.emplace_back(std::move(*poly));
  } else {
    for (auto& part : boost::variant2::get<BoostMultiPolygon>(met)) {
      out.emplace_back(std::move(part));
    }
  }
  return out;
}

irs::TrackedVector<BoostPoint> CircleOffsets(const double radius,
                                             const size_t quad_segments) {
  irs::TrackedVector<BoostPoint> offsets(4 * quad_segments);
  for (size_t i = 0; i < quad_segments; ++i) {
    const auto angle = std::numbers::pi / 2 * static_cast<double>(i) /
                       static_cast<double>(quad_segments);
    const auto x = radius * std::cos(angle);
    const auto y = radius * std::sin(angle);
    offsets[i] = BoostPoint{x, -y};
    offsets[quad_segments + i] = BoostPoint{-y, -x};
    offsets[2 * quad_segments + i] = BoostPoint{-x, y};
    offsets[3 * quad_segments + i] = BoostPoint{y, x};
  }
  return offsets;
}

Islands Circle(const BoostPoint& center, std::span<const BoostPoint> offsets) {
  BoostPolygon circle;
  auto& ring = circle.outer();
  ring.reserve(offsets.size() + 1);
  absl::c_transform(
    offsets, std::back_inserter(ring), [&](const BoostPoint& offset) {
      return BoostPoint{center.x() + offset.x(), center.y() + offset.y()};
    });
  ring.push_back(ring.front());
  Islands out;
  if (bg::area(circle) > 0) {
    out.emplace_back(std::move(circle));
  }
  return out;
}

Islands UnionOfCircles(std::span<BoostPoint> centers,
                       std::span<const BoostPoint> offsets) {
  if (centers.size() < 2) {
    return centers.empty() ? Islands{} : Circle(centers.front(), offsets);
  }
  auto box = bg::make_inverse<BoostBox>();
  for (const auto& center : centers) {
    bg::expand(box, center);
  }
  const bool wide = box.max_corner().x() - box.min_corner().x() >
                    box.max_corner().y() - box.min_corner().y();
  const auto half = centers.size() / 2;
  absl::c_nth_element(centers, centers.begin() + half,
                      [&](const BoostPoint& left, const BoostPoint& right) {
                        return wide ? left.x() < right.x()
                                    : left.y() < right.y();
                      });
  return UnionOf(UnionOfCircles(centers.first(half), offsets),
                 UnionOfCircles(centers.subspan(half), offsets));
}

BoostMultiPolygon UnionOfCircles(const BoostSingle& points, const double radius,
                                 const size_t quad_segments) {
  BoostMultiPoint centers;
  boost::variant2::visit(
    [&](const auto& g) {
      bg::for_each_point(
        g, [&](const BoostPoint& point) { centers.push_back(point); });
    },
    points);
  Prune(centers);
  const auto offsets = CircleOffsets(radius, quad_segments);
  return PolygonsOf(
    UnionOfCircles(std::span(centers.data(), centers.size()), offsets));
}

}  // namespace

BoostGeometry Buffer(const BoostGeometry& geom, const double distance,
                     const int quad_segments) {
  static constexpr int kMaxQuadSegments = 16384;
  const auto& single = Only(geom);
  if (distance < 0 && DimOf(single) < 2) {
    return Collapse(BoostMultiPolygon{});
  }

  const auto segments_per_quarter =
    static_cast<size_t>(std::clamp(quad_segments, 1, kMaxQuadSegments));
  if (DimOf(single) == 0) {
    return Collapse(UnionOfCircles(single, distance, segments_per_quarter));
  }

  // PostGIS counts segments per quarter circle, Boost.Geometry per full circle.
  const auto points_per_circle = segments_per_quarter * 4;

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
  auto order = std::views::iota(size_t{0}, points.size()) |
               std::ranges::to<irs::TrackedVector<size_t>>();
  absl::c_stable_sort(order, [&](const size_t left, const size_t right) {
    return ComparePoints(points[left], points[right]) < 0;
  });
  irs::TrackedVector<size_t> odd;
  for (const auto same :
       order | std::views::chunk_by([&](const size_t left, const size_t right) {
         return ComparePoints(points[left], points[right]) == 0;
       })) {
    if (absl::c_distance(same) % 2 != 0) {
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
        auto rings = RingsOf(g);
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
    [&](const auto& g) -> BoostGeometry {
      using G = std::decay_t<decltype(g)>;
      if constexpr (std::is_same_v<G, BoostPoint>) {
        return BoostGeometry(BoostSingle{g});
      } else if constexpr (std::is_same_v<G, BoostMultiPoint>) {
        G out = g;
        Prune(out);
        return out.size() == g.size()
                 ? geom
                 : BoostGeometry(BoostSingle{std::move(out)});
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

namespace {

int TurnBeyondRounding(const BoostPoint& from, const BoostPoint& at,
                       const BoostPoint& to) {
  constexpr auto kRounding = 4 * std::numeric_limits<double>::epsilon();
  const auto left = (at.x() - from.x()) * (to.y() - at.y());
  const auto right = (at.y() - from.y()) * (to.x() - at.x());
  const auto rounding = kRounding * (std::abs(left) + std::abs(right)) +
                        std::numeric_limits<double>::min();
  const auto turn = left - right;
  return (turn > rounding) - (turn < -rounding);
}

template<typename POINTS>
bool IsConvexRing(const POINTS& points) {
  if (points.size() < 4 || ComparePoints(points.front(), points.back()) != 0) {
    return false;
  }
  const auto* from = &points[points.size() - 2];
  const auto way = TurnBeyondRounding(*from, points[0], points[1]);
  if (way == 0) {
    return false;
  }
  auto ascending = ComparePoints(*from, points[0]) < 0;
  size_t reversals = 0;
  for (size_t i = 0; i + 1 < points.size(); ++i) {
    const auto& at = points[i];
    const auto& to = points[i + 1];
    if (TurnBeyondRounding(*from, at, to) != way) {
      return false;
    }
    const auto was_ascending =
      std::exchange(ascending, ComparePoints(at, to) < 0);
    reversals += was_ascending != ascending;
    from = &at;
  }
  return reversals == 2;
}

bool AreApart(const BoostPoint& a, const BoostPoint& b, const BoostPoint& c,
              const BoostPoint& d) {
  if (std::max(a.x(), b.x()) < std::min(c.x(), d.x()) ||
      std::max(c.x(), d.x()) < std::min(a.x(), b.x()) ||
      std::max(a.y(), b.y()) < std::min(c.y(), d.y()) ||
      std::max(c.y(), d.y()) < std::min(a.y(), b.y())) {
    return true;
  }
  const auto on_one_side = [](const BoostPoint& from, const BoostPoint& to,
                              const BoostPoint& first,
                              const BoostPoint& second) {
    const auto side = TurnBeyondRounding(from, to, first);
    return side != 0 && side == TurnBeyondRounding(from, to, second);
  };
  return on_one_side(a, b, c, d) || on_one_side(c, d, a, b);
}

template<typename POINTS>
bool IsSmallSimpleRing(const POINTS& points) {
  constexpr size_t kMostEdges = 32;
  const auto edges = points.size() - 1;
  if (points.size() < 4 || edges > kMostEdges ||
      ComparePoints(points.front(), points.back()) != 0 ||
      TurnBeyondRounding(points[edges - 1], points[0], points[1]) == 0) {
    return false;
  }
  for (size_t i = 0; i + 1 < edges; ++i) {
    if (TurnBeyondRounding(points[i], points[i + 1], points[i + 2]) == 0) {
      return false;
    }
    const auto last = i == 0 ? edges - 1 : edges;
    for (auto j = i + 2; j < last; ++j) {
      if (!AreApart(points[i], points[i + 1], points[j], points[j + 1])) {
        return false;
      }
    }
  }
  return true;
}

template<typename POINTS>
bool IsSurelySimple(const POINTS& points) {
  return IsConvexRing(points) || IsSmallSimpleRing(points);
}

}  // namespace

bool IsSimple(const BoostGeometry& geom) {
  const auto is_simple = [](const auto& g) {
    if (bg::is_simple(g)) {
      return true;
    }
    auto distinct = g;
    bg::unique(distinct);
    return bg::num_points(distinct) != bg::num_points(g) &&
           bg::is_simple(distinct);
  };
  const auto is_simple_ring = [&](const BoostPolygon::ring_type& ring) {
    return ring.empty() || IsSurelySimple(ring) || is_simple(AsLine(ring));
  };
  const auto has_simple_rings = [&](const BoostPolygon& poly) {
    return is_simple_ring(poly.outer()) &&
           absl::c_all_of(poly.inners(), is_simple_ring);
  };
  return absl::c_all_of(geom.Parts(), [&](const BoostSingle& part) {
    return boost::variant2::visit(
      [&]<typename G>(const G& g) {
        if constexpr (std::is_same_v<G, BoostPolygon>) {
          return has_simple_rings(g);
        } else if constexpr (std::is_same_v<G, BoostMultiPolygon>) {
          return absl::c_all_of(g, has_simple_rings);
        } else if constexpr (std::is_same_v<G, BoostLinestring>) {
          return IsSurelySimple(g) || is_simple(g);
        } else {
          return is_simple(g);
        }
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
  return !line.empty() && ComparePoints(line.front(), line.back()) == 0 &&
         IsSimple(geom);
}

}  // namespace duckdb
