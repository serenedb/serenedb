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
#include <s2/s2cap.h>
#include <s2/s2cell.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2shape_index_buffered_region.h>
#include <s2/s2shape_index_region.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <limits>
#include <optional>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {
namespace {

constexpr int kDepth = S2CellId::kMaxLevel;
constexpr int64_t kMiddle = int64_t{1} << (kDepth - 1);
constexpr std::array<int, S2CellId::kNumFaces> kScales{0, 8, 14, 20, 26, 40};
constexpr int kLastScale = S2CellId::kNumFaces - 1;

int IndexOf(int scale, double coordinate) noexcept {
  const auto steps =
    std::floor(std::ldexp(coordinate, kDepth - 1 - kScales[scale]));
  constexpr auto kLast = static_cast<double>(2 * kMiddle - 1);
  return static_cast<int>(
    std::clamp(steps + static_cast<double>(kMiddle), 0.0, kLast));
}

double CoordinateOf(int scale, int64_t index) noexcept {
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  if (scale == kLastScale && (index == 0 || index == 2 * kMiddle)) {
    return index == 0 ? -kInfinity : kInfinity;
  }
  return std::ldexp(static_cast<double>(index - kMiddle),
                    kScales[scale] - (kDepth - 1));
}

struct IndexRange {
  uint64_t CountAt(int shift) const noexcept {
    return static_cast<uint64_t>((i_high >> shift) - (i_low >> shift) + 1) *
           static_cast<uint64_t>((j_high >> shift) - (j_low >> shift) + 1);
  }

  void AddTo(std::vector<S2CellId>& cells, int level) const {
    const auto shift = kDepth - level;
    for (auto i = i_low >> shift; i <= i_high >> shift; ++i) {
      for (auto j = j_low >> shift; j <= j_high >> shift; ++j) {
        cells.push_back(
          S2CellId::FromFaceIJ(scale, i << shift, j << shift).parent(level));
      }
    }
  }

  int scale;
  int i_low;
  int j_low;
  int i_high;
  int j_high;
};

IndexRange RangeOf(int scale, const Box& box) noexcept {
  return {.scale = scale,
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

class PlaneRegion final : public S2Region {
 public:
  PlaneRegion(const Box& bounds, const PlaneShape* shape, double distance)
    : _bounds{Widened(bounds, distance)}, _shape{shape}, _distance{distance} {}

  S2Region* Clone() const final { return new PlaneRegion{*this}; }
  S2Cap GetCapBound() const final { return S2Cap::Full(); }
  S2LatLngRect GetRectBound() const final { return S2LatLngRect::Full(); }
  bool Contains(const S2Point&) const final { return false; }

  void GetCellUnionBound(std::vector<S2CellId>* cells) const final {
    cells->clear();
    for (int scale = 0; scale <= kLastScale; ++scale) {
      const auto reach = scale == kLastScale
                           ? std::numeric_limits<double>::infinity()
                           : std::ldexp(1.0, kScales[scale]);
      if (!_bounds.Meets({{-reach, -reach}, {reach, reach}})) {
        continue;
      }
      const auto range = RangeOf(scale, _bounds);
      constexpr uint64_t kMost = 4;
      int level = kDepth;
      while (range.CountAt(kDepth - level) > kMost) {
        --level;
      }
      range.AddTo(*cells, level);
    }
  }

  bool Contains(const S2Cell& cell) const final {
    const auto box = PlaneCells::BoxOf(cell.id());
    if (!_shape) {
      return _bounds.Covers(box);
    }
    return _shape->HasAreas() && box.IsFinite() && !MeetsEdges(box) &&
           _shape->Locate(CenterOf(box)) == Location::Interior;
  }

  bool MayIntersect(const S2Cell& cell) const final {
    const auto box = PlaneCells::BoxOf(cell.id());
    if (!_bounds.Meets(box)) {
      return false;
    }
    if (!_shape || !box.IsFinite()) {
      return true;
    }
    const auto wide = Widened(box, _distance);
    return MeetsEdges(wide) ||
           (_shape->HasAreas() &&
            _shape->Locate(CenterOf(box)) != Location::Exterior);
  }

 private:
  static Point CenterOf(const Box& box) noexcept {
    return {box.low.x / 2 + box.high.x / 2, box.low.y / 2 + box.high.y / 2};
  }

  static Box Widened(const Box& box, double distance) noexcept {
    if (distance == 0) {
      return box;
    }
    const auto wide = distance + 4 * std::numeric_limits<double>::epsilon() *
                                   (distance + box.Magnitude());
    return {{box.low.x - wide, box.low.y - wide},
            {box.high.x + wide, box.high.y + wide}};
  }

  bool MeetsEdges(const Box& box) const {
    bool meets = false;
    _shape->Tree().ForEachLeaf(
      _open, [&](const Box& own) { return !meets && own.Meets(box); },
      [&](const EdgeTree::Leaf& leaf) {
        if (meets) {
          return;
        }
        if (!leaf.connected) {
          for (uint32_t at = leaf.first; at != leaf.first + leaf.edges; ++at) {
            meets |= box.Covers(_shape->At(at));
          }
          return;
        }
        for (uint32_t at = leaf.first; at != leaf.first + leaf.edges; ++at) {
          meets |= MayCross(_shape->At(at), _shape->At(at + 1), box);
        }
      });
    return meets;
  }

  Box _bounds;
  const PlaneShape* _shape;
  double _distance;
  mutable std::vector<EdgeTree::Node> _open;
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

CellOptions ForQuery(CellOptions options) {
  constexpr int kPerStoredCell = 3;
  options.set_max_cells(kPerStoredCell * options.max_cells());
  return options;
}

std::vector<std::string> Finish(std::vector<std::string> terms) {
  terms.emplace_back(StoredCells::kAnywhereTerm);
  absl::c_sort(terms);
  terms.erase(std::ranges::unique(terms).begin(), terms.end());
  return terms;
}

template<typename TermsOf>
std::vector<std::string> TermsOfRegion(const GeometryRow& row, Extent extent,
                                       S1ChordAngle distance,
                                       TermsOf&& terms_of) {
  if (!FiniteBoxOf(RangesOf<2>(row))) {
    return {};
  }
  GlobeShape shape;
  shape.Read(row);
  const auto reach = std::min(distance, S1ChordAngle::Straight());
  if (extent != Extent::Centroid) {
    return Finish(terms_of(S2ShapeIndexBufferedRegion{&shape.Index(), reach}));
  }
  const auto centroid = CentroidOnGlobe(shape);
  return centroid ? Finish(terms_of(S2Cap{PointAt(*centroid), reach}))
                  : std::vector<std::string>{};
}

}  // namespace

int PlaneCells::ScaleOf(const Box& box) noexcept {
  const auto magnitude = box.Magnitude();
  int scale = 0;
  while (scale != kLastScale &&
         !(magnitude <= std::ldexp(1.0, kScales[scale]))) {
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
  _note = IsWide(*box)       ? kWideTerm
          : MayHaveArea(row) ? kAreaTerm
                             : std::string_view{};
  if (box->low.x == box->high.x && box->low.y == box->high.y) {
    _point = PlaneCells::At(scale, box->low);
    return Kind::Point;
  }
  const auto range = RangeOf(scale, *box);
  const auto most = static_cast<uint64_t>(_options.max_cells());
  int level = _options.true_max_level();
  while (level - _options.level_mod() >= _options.min_level() &&
         range.CountAt(kDepth - level) > most) {
    level -= _options.level_mod();
  }
  if (range.CountAt(kDepth - level) > MostCells()) {
    return Kind::Anywhere;
  }
  _cells.clear();
  range.AddTo(_cells, level);
  absl::c_sort(_cells);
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
  _coverer.GetCovering(MakeS2ShapeIndexRegion(&_shape.Index()), &_cells);
  return _cells.size() > MostCells() ? Kind::Anywhere : Kind::Cells;
}

std::vector<std::string> TermsOnPlane(const CellOptions& options,
                                      const GeometryRow& row, Extent extent,
                                      double distance) {
  const auto box = FiniteBoxOf(RangesOf<2>(row));
  if (!box) {
    return {};
  }
  if (extent != Extent::Shape) {
    const PlaneRegion region{Reaching(*box, extent), nullptr, distance};
    return Finish(geo_terms::QueryTerms(ForQuery(options), region, {}));
  }
  const PlaneShape shape{row};
  const PlaneRegion region{*box, &shape, distance};
  return Finish(geo_terms::QueryTerms(ForQuery(options), region, {}));
}

std::vector<std::string> TermsOnMapOfGlobe(const CellOptions& options,
                                           const GeometryRow& row,
                                           Extent extent,
                                           S1ChordAngle distance) {
  constexpr double kBulge = 1e-5;
  return TermsOfRegion(
    row, extent, distance + S1ChordAngle::Radians(kBulge),
    [&](const S2Region& region) {
      const auto bounds = region.GetRectBound();
      const auto south = bounds.lat_lo().degrees();
      const auto north = bounds.lat_hi().degrees();
      const auto west = bounds.lng_lo().degrees();
      const auto east = bounds.lng_hi().degrees();
      std::vector<std::string> terms{std::string{StoredCells::kWideTerm}};
      if (extent == Extent::Centroid) {
        terms.emplace_back(StoredCells::kAreaTerm);
      }
      const auto add = [&](double from, double to) {
        const PlaneRegion region{{{from, south}, {to, north}}, nullptr, 0};
        absl::c_move(geo_terms::QueryTerms(ForQuery(options), region, {}),
                     std::back_inserter(terms));
      };
      if (bounds.lng().is_full()) {
        add(-180, 180);
      } else if (bounds.lng().is_inverted()) {
        add(west, 180);
        add(-180, east);
      } else {
        add(west, east);
      }
      return terms;
    });
}

std::vector<std::string> TermsOnGlobe(const CellOptions& options,
                                      const GeometryRow& row, Extent extent,
                                      S1ChordAngle distance) {
  return TermsOfRegion(row, extent, distance, [&](const S2Region& region) {
    return geo_terms::QueryTerms(ForQuery(options), region, {});
  });
}

}  // namespace irs::geo
