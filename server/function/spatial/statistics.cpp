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

#include "server/function/spatial/statistics.hpp"

#include <absl/algorithm/container.h>
#include <s2/s2latlng_rect.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <numbers>
#include <optional>

#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/longitudes.hpp"
#include "iresearch/utils/geo/pair_rule.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Box;
using irs::geo::BoxRule;
using irs::geo::Extent;
using irs::geo::Globe;
using irs::geo::kPole;
using irs::geo::kRadian;
using irs::geo::Longitudes;
using irs::geo::PairRule;
using enum FilterPropagateResult;

const BaseStatistics* ShapesOf(const BaseStatistics* stats) {
  return stats && stats->GetStatsType() == StatisticsType::GEOMETRY_STATS
           ? stats
           : nullptr;
}

const Value* ConstantArgument(const BoundFunctionExpression& call,
                              size_t argument) {
  return BoundConstantExpression::TryGetNotNull(*call.GetChildren()[argument]);
}

Box BoxOf(const GeometryExtent& extent) noexcept {
  return {{extent.x_min, extent.y_min}, {extent.x_max, extent.y_max}};
}

GeometryExtent Around(const Box& box) {
  auto extent = GeometryExtent::Unknown();
  extent.x_min = box.low.x;
  extent.x_max = box.high.x;
  extent.y_min = box.low.y;
  extent.y_max = box.high.y;
  return extent;
}

GeometryExtent Turned(GeometryExtent extent, double turn) {
  const auto degrees = turn / kRadian;
  const auto highest = std::max(std::abs(extent.y_min), std::abs(extent.y_max));
  const auto sideways = std::sin(turn) / std::cos(highest * kRadian);
  extent.y_min = std::max(extent.y_min - degrees, -kPole);
  extent.y_max = std::min(extent.y_max + degrees, kPole);
  const auto width = highest + degrees < kPole && sideways < 1
                       ? std::asin(sideways) / kRadian
                       : irs::geo::kFullCircle;
  const Longitudes longitudes{extent.x_min, extent.x_max};
  extent.SetLongitudes(
    longitudes.Width() + 2 * width < irs::geo::kFullCircle
      ? Longitudes{irs::geo::Wrapped(longitudes.west - width),
                   irs::geo::Wrapped(longitudes.east + width)}
      : Longitudes::All());
  return extent;
}

std::optional<double> FarthestOf(const PairRule& rule,
                                 const BoundFunctionExpression& call) {
  if (rule.farthest == 0) {
    return 0;
  }
  const auto* const given = ConstantArgument(call, rule.farthest);
  const auto distance = given ? given->GetValue<double>() : -1;
  return distance >= 0 ? std::optional{distance} : std::nullopt;
}

bool AsksToMeet(const PairRule& rule, const BoundFunctionExpression& call) {
  if (rule.pattern == 0) {
    return true;
  }
  const auto* const pattern = ConstantArgument(call, rule.pattern);
  const auto matrix =
    pattern ? irs::geo::IntersectionMatrix::Parse(StringValue::Get(*pattern))
            : std::nullopt;
  return matrix && matrix->AsksToMeet();
}

struct Gaps {
  double least;
  double most;
};

Gaps OnPlane(const GeometryExtent& left, const GeometryExtent& right) noexcept {
  constexpr double kRounding = 1e-14;
  const auto box = BoxOf(left);
  const auto other = BoxOf(right);
  return {
    irs::geo::LengthOf(box.GapsTo(other)) * (1 - kRounding),
    irs::geo::LengthOf(box.ReachTo(other)) * (1 + kRounding),
  };
}

Gaps OnGlobe(const Globe& globe, const GeometryExtent& left,
             const GeometryExtent& right) {
  constexpr double kSlack = 1e-9;
  const auto area_of = [](const GeometryExtent& extent) {
    const auto longitudes = extent.GetLongitudes();
    return S2LatLngRect{
      R1Interval{extent.y_min * kRadian, extent.y_max * kRadian},
      longitudes.IsAll()
        ? S1Interval::Full()
        : S1Interval{longitudes.west * kRadian, longitudes.east * kRadian}};
  };
  const auto least = area_of(left).GetDistance(area_of(right)).radians();
  return {
    std::max(least - kSlack, 0.0) * globe.ShortestPerRadian(true),
    (std::numbers::pi + kSlack) * globe.LongestPerRadian(true),
  };
}

std::unique_ptr<BaseStatistics> OnlyNulls(FunctionStatisticsInput& input) {
  *input.expr_ptr =
    std::make_unique<BoundConstantExpression>(Value{LogicalType::DOUBLE});
  auto result = NumericStats::CreateUnknown(LogicalType::DOUBLE);
  result.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  return result.ToUnique();
}

struct AxisRange {
  double min;
  double max;
};

AxisRange RangeOf(const GeometryExtent& extent, size_t axis) noexcept {
  switch (axis) {
    case 0:
      return {extent.x_min, extent.x_max};
    case 1:
      return {extent.y_min, extent.y_max};
    case 2:
      return {extent.z_min, extent.z_max};
    default:
      return {extent.m_min, extent.m_max};
  }
}

void SetRange(const AxisRange& range, BaseStatistics& stats) {
  if (std::isfinite(range.min) && std::isfinite(range.max)) {
    NumericStats::SetMin(stats, range.min);
    NumericStats::SetMax(stats, range.max);
  }
}

bool AnyHas(const GeometryTypeSet& types, size_t axis, bool wanted) {
  return absl::c_any_of(std::array{VertexType::XY, VertexType::XYZ,
                                   VertexType::XYM, VertexType::XYZM},
                        [&](VertexType vertex) {
                          return types.Has(vertex) &&
                                 irs::geo::HasAxis(vertex, axis) == wanted;
                        });
}

}  // namespace

FilterPropagateResult PruneByPairs(const FunctionStatisticsPruneInput& input) {
  const auto& call = input.function;
  const auto& rule = *call.Function().GetPairRule();
  const bool column_is_first = !ConstantArgument(call, 0);
  const auto* const column =
    ShapesOf(input.ChildStats(column_is_first ? 0 : 1));
  const auto* const other = ShapesOf(input.ChildStats(column_is_first ? 1 : 0));
  const auto farthest = FarthestOf(rule, call);
  if (!ConstantArgument(call, column_is_first ? 1 : 0) || !column || !other ||
      !farthest || !AsksToMeet(rule, call)) {
    return NO_PRUNING_POSSIBLE;
  }
  if (!column->CanHaveNoNull()) {
    return FILTER_ALWAYS_FALSE;
  }
  const auto model = ModelOf(column->GetType());
  const bool on_globe = model == GeometryModel::SPHERE;
  const auto& extent = GeometryStats::GetExtent(*column);
  const auto& asked = GeometryStats::GetExtent(*other);
  const bool has_empty = GeometryStats::GetFlags(*column).HasEmptyGeometry();
  const bool is_covered =
    rule.boxes ==
    (column_is_first ? BoxRule::SecondCovers : BoxRule::FirstCovers);
  const bool about_boxes = rule.IsAboutBoxes();
  if (rule.answer == PairRule::Answer::AreApart) {
    return !on_globe && !asked.IsEmptyXY() && !column->CanHaveNull() &&
               !extent.IntersectsXY(asked, model)
             ? FILTER_ALWAYS_TRUE
             : NO_PRUNING_POSSIBLE;
  }
  if (rule.extent == Extent::Centroid && on_globe) {
    return NO_PRUNING_POSSIBLE;
  }
  if (asked.IsEmptyXY()) {
    const bool holds_for_empty = rule.boxes == BoxRule::Same ||
                                 (about_boxes && rule.boxes != BoxRule::Meet);
    return holds_for_empty ? NO_PRUNING_POSSIBLE : FILTER_ALWAYS_FALSE;
  }
  if (about_boxes && is_covered && has_empty) {
    return NO_PRUNING_POSSIBLE;
  }

  const auto near = [&] {
    if (on_globe) {
      if (about_boxes) {
        return asked;
      }
      const auto& globe = downCast<GlobeData>(*input.bind_data).globe;
      return Turned(
        asked,
        globe.TurnOf(rule.farthest != 0 ? *farthest : 2 * Globe::kTouching,
                     /*use_spheroid=*/true));
    }
    const auto wanted =
      column_is_first ? rule.extent : irs::geo::Mirrored(rule.extent);
    return Around(irs::geo::Reaching(BoxOf(asked), wanted).Widened(*farthest));
  }();
  const bool covers = !on_globe && extent.HasXY() && near.HasXY() &&
                      !is_covered && rule.boxes != BoxRule::Meet;
  if (covers ? !extent.ContainsXY(near, model)
             : !extent.IntersectsXY(near, model)) {
    return FILTER_ALWAYS_FALSE;
  }
  const bool all_hold =
    rule.extent == Extent::Box && rule.is_flat && !column->CanHaveNull() &&
    (is_covered || (rule.boxes == BoxRule::Meet && !has_empty)) &&
    extent.HasXY() && asked.ContainsXY(extent, model);
  return all_hold ? FILTER_ALWAYS_TRUE : NO_PRUNING_POSSIBLE;
}

std::unique_ptr<BaseStatistics> DistanceStatistics(
  ClientContext&, FunctionStatisticsInput& input) {
  const auto& rule = *input.expr.Function().GetPairRule();
  const auto* const left = ShapesOf(&input.child_stats[0]);
  const auto* const right = ShapesOf(&input.child_stats[1]);
  if (!left || !right || rule.radius != 0) {
    return nullptr;
  }
  auto result = NumericStats::CreateUnknown(LogicalType::DOUBLE);
  result.CombineValidity(*left, *right);
  const auto& from = GeometryStats::GetExtent(*left);
  const auto& to = GeometryStats::GetExtent(*right);
  const bool is_known = from.HasXY() && to.HasXY();
  if (!is_known || GeometryStats::GetFlags(*left).HasEmptyGeometry() ||
      GeometryStats::GetFlags(*right).HasEmptyGeometry()) {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  if (!is_known || rule.extent == Extent::Centroid) {
    return result.ToUnique();
  }
  const bool on_globe = ModelOf(left->GetType()) == GeometryModel::SPHERE;
  const auto gaps =
    on_globe ? OnGlobe(downCast<GlobeData>(*input.bind_data).globe, from, to)
             : OnPlane(from, to);
  NumericStats::SetMin(result, gaps.least);
  if (rule.is_flat && std::isfinite(gaps.most)) {
    NumericStats::SetMax(result, gaps.most);
  } else {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  return result.ToUnique();
}

std::unique_ptr<BaseStatistics> OrdinateStatistics(
  FunctionStatisticsInput& input, size_t axis, OtherShapes others) {
  const auto& shapes = input.child_stats[0];
  const auto& types = GeometryStats::GetTypes(shapes);
  const auto& flags = GeometryStats::GetFlags(shapes);
  const bool only_points = types.HasOnly(GeometryType::POINT);
  if (others == OtherShapes::Fail && !only_points) {
    return nullptr;
  }
  if (!types.Has(GeometryType::POINT) || !flags.HasNonEmptyGeometry() ||
      !AnyHas(types, axis, /*wanted=*/true)) {
    return OnlyNulls(input);
  }
  auto result = NumericStats::CreateUnknown(LogicalType::DOUBLE);
  result.CopyValidity(shapes);
  if (!only_points || flags.HasEmptyGeometry() ||
      AnyHas(types, axis, /*wanted=*/false)) {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  const auto& box = GeometryStats::GetExtent(shapes);
  SetRange(RangeOf(ModelOf(shapes.GetType()) == GeometryModel::SPHERE
                     ? irs::geo::SphereToPlane(box)
                     : box,
                   axis),
           result);
  return result.ToUnique();
}

std::unique_ptr<BaseStatistics> BoundStatistics(FunctionStatisticsInput& input,
                                                size_t axis) {
  const auto& shapes = input.child_stats[0];
  if (shapes.GetStatsType() != StatisticsType::GEOMETRY_STATS) {
    return nullptr;
  }
  const auto& flags = GeometryStats::GetFlags(shapes);
  if (!flags.HasNonEmptyGeometry()) {
    return OnlyNulls(input);
  }
  auto result = NumericStats::CreateUnknown(LogicalType::DOUBLE);
  result.CopyValidity(shapes);
  if (flags.HasEmptyGeometry()) {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  const auto& types = GeometryStats::GetTypes(shapes);
  auto range = RangeOf(GeometryStats::GetExtent(shapes), axis);
  if (!AnyHas(types, axis, /*wanted=*/true)) {
    range = {0, 0};
  } else if (AnyHas(types, axis, /*wanted=*/false)) {
    range = {std::min(range.min, 0.0), std::max(range.max, 0.0)};
  }
  SetRange(range, result);
  return result.ToUnique();
}

}  // namespace duckdb
