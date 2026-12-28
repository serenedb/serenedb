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

#pragma once

#include "iresearch/common/types/geometry.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/geometry_stats.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

//------------------------------------------------------------------------------
// Geometry predicate statistics pruning
//------------------------------------------------------------------------------
// Shared helpers that let the spatial "ST_" predicates participate in zonemap
// pruning via the scalar-function filter_prune callback. When a predicate is
// evaluated against a constant geometry, the callback reads the constant
// operands bbox from its derived statistics and prunes row groups whose column
// zonemap can never satisfy the predicate.
//
// Note that in this context FILTER_ALWAYS_FALSE means "no rows pass the
// filter", which also covers rows where the predicate evaluates to NULL.

//! How the bounding boxes of the two operands must relate for a row to possibly
//! match the predicate.
enum class GeometryPredicateBBox : uint8_t {
  //! A match implies bbox(arg0) and bbox(arg1) intersect (symmetric, e.g.
  //! ST_Intersects).
  INTERSECTS,
  //! A match implies bbox(arg0) contains bbox(arg1) (e.g. ST_Contains,
  //! ST_Covers).
  ARG0_COVERS_ARG1,
  //! A match implies bbox(arg1) contains bbox(arg0) (e.g. ST_Within,
  //! ST_CoveredBy).
  ARG1_COVERS_ARG0,
  //! A match implies bbox(arg0) equals bbox(arg1) (e.g. ST_Equals).
  EQUALS,
};

//! How the column zonemap must relate to the constant bounding box for a row to
//! possibly match.
enum class GeometryZonemapCheck : uint8_t {
  //! The column zonemap must intersect the constant bounding box.
  COLUMN_INTERSECTS,
  //! The column zonemap must contain the constant bounding box.
  COLUMN_CONTAINS,
};

//! The resolved operands of a binary geometry predicate: the column operand's
//! statistics and the constant operand bbox.
struct GeometryPredicateOperands {
  //! Which of the first two arguments is the column operand.
  idx_t column_idx;
  //! The column operand's statistics (the per-argument statistics look through
  //! any CRS-only cast).
  optional_ptr<const BaseStatistics> column_stats;
  //! The constant operand's bounding box, from its derived statistics.
  GeometryExtent const_extent;
};

//! Identify the operands of a binary geometry predicate:
//! - exactly one of the first two arguments must be a (folded) constant
//! - statistics must be available for both.
//! Returns false if the operands don't match that shape (e.g. a spatial join,
//! or both operands constant).
struct GeometryPredicateBindData : public FunctionData {
  bool has_const = false;
  idx_t column_idx = 0;
  GeometryExtent const_extent = GeometryExtent::Empty();

  std::unique_ptr<FunctionData> Copy() const override {
    auto copy = std::make_unique<GeometryPredicateBindData>();
    copy->has_const = has_const;
    copy->column_idx = column_idx;
    copy->const_extent = const_extent;
    return std::move(copy);
  }
  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<GeometryPredicateBindData>(other_p);
    return has_const == other.has_const && column_idx == other.column_idx &&
           const_extent.x_min == other.const_extent.x_min &&
           const_extent.x_max == other.const_extent.x_max &&
           const_extent.y_min == other.const_extent.y_min &&
           const_extent.y_max == other.const_extent.y_max;
  }
};

inline bool TryCaptureGeometryPredicateConstant(
  BindScalarFunctionInput& input, bool symmetric,
  GeometryPredicateBindData& bind) {
  auto& arguments = input.GetArguments();
  if (arguments.size() < 2) {
    return false;
  }
  const auto is_const = [](const Expression& expr) {
    return expr.IsFoldable() && !expr.IsVolatile();
  };
  const bool first_const = is_const(*arguments[0]);
  const bool second_const = is_const(*arguments[1]);
  if (first_const == second_const) {
    return false;
  }
  if (first_const) {
    if (!symmetric) {
      return false;
    }
    std::swap(arguments[0], arguments[1]);
  }
  Value constant;
  if (!ExpressionExecutor::TryEvaluateFoldable(input.GetClientContext(),
                                               *arguments[1], constant)) {
    return false;
  }
  bind.has_const = true;
  bind.column_idx = 0;
  bind.const_extent = GeometryExtent::Empty();
  if (!constant.IsNull() && GeoType::IsGeo(constant.type())) {
    auto stats =
      GeometryStats::CreateEmpty(input.GetBoundFunction().GetArguments()[1]);
    GeometryStats::Update(stats, string_t(StringValue::Get(constant)));
    bind.const_extent = GeometryStats::GetExtent(stats);
  }
  return true;
}

template<bool SYMMETRIC>
std::unique_ptr<FunctionData> BindGeometryPredicateOperands(
  BindScalarFunctionInput& input) {
  auto bind = std::make_unique<GeometryPredicateBindData>();
  if (!TryCaptureGeometryPredicateConstant(input, SYMMETRIC, *bind)) {
    return nullptr;
  }
  return std::move(bind);
}

inline bool TryGetGeometryPredicateOperands(
  const FunctionStatisticsPruneInput& input,
  GeometryPredicateOperands& operands) {
  if (!input.bind_data) {
    return false;
  }
  auto bind =
    dynamic_cast<const GeometryPredicateBindData*>(input.bind_data.get());
  if (!bind || !bind->has_const || bind->column_idx != 0) {
    return false;
  }
  auto column_stats = input.ChildStats(0);
  if (!column_stats ||
      column_stats->GetStatsType() != StatisticsType::GEOMETRY_STATS) {
    return false;
  }
  operands.column_idx = 0;
  operands.column_stats = column_stats;
  operands.const_extent = bind->const_extent;
  return true;
}

//! Resolve the zonemap check given the predicate's bbox semantics and the
//! column operand's index.
inline GeometryZonemapCheck ResolveGeometryZonemapCheck(
  GeometryPredicateBBox bbox, idx_t column_idx) {
  switch (bbox) {
    case GeometryPredicateBBox::EQUALS:
      // A match implies identical bounding boxes, so the zonemap must contain
      // the constant.
      return GeometryZonemapCheck::COLUMN_CONTAINS;
    case GeometryPredicateBBox::ARG0_COVERS_ARG1:
      // Containment pruning is only possible when the column is the covering
      // operand (arg0).
      return column_idx == 0 ? GeometryZonemapCheck::COLUMN_CONTAINS
                             : GeometryZonemapCheck::COLUMN_INTERSECTS;
    case GeometryPredicateBBox::ARG1_COVERS_ARG0:
      // Containment pruning is only possible when the column is the covering
      // operand (arg1).
      return column_idx == 1 ? GeometryZonemapCheck::COLUMN_CONTAINS
                             : GeometryZonemapCheck::COLUMN_INTERSECTS;
    default:
      // INTERSECTS, and the conservatively safe fallback for any future bbox
      // relation.
      return GeometryZonemapCheck::COLUMN_INTERSECTS;
  }
}

//! Execute the actual pruning given the zonemap check, the constant bounding
//! box and the column statistics. The constant extent must not be empty (the
//! caller handles that case, as it depends on the predicate).
inline FilterPropagateResult ExecuteGeometryPredicatePrune(
  GeometryZonemapCheck check, const GeometryExtent& const_extent,
  const BaseStatistics& stats) {
  if (stats.GetStatsType() != StatisticsType::GEOMETRY_STATS) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!stats.CanHaveNoNull()) {
    // Only NULL values are possible, and NULL never passes the filter.
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  const auto& col_extent = GeometryStats::GetExtent(stats);
  const auto model = ModelOf(stats.GetType());

  // The containment check is only trustworthy when both bounding boxes are
  // fully finite: an unknown axis would make ContainsXY() fail and wrongly
  // prune, so degrade to the intersection check.
  if (check == GeometryZonemapCheck::COLUMN_CONTAINS && col_extent.HasXY() &&
      const_extent.HasXY()) {
    // Every matching row's bbox contains the constant, so the union (zonemap)
    // must contain it too.
    return col_extent.ContainsXY(const_extent, model)
             ? FilterPropagateResult::NO_PRUNING_POSSIBLE
             : FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }

  // Every matching row's bbox intersects the constant, so the union (zonemap)
  // must too. This is safe for unknown extents on either side: IntersectsXY()
  // reports an intersection with them, degrading to no pruning. An empty column
  // extent (all rows NULL or empty geometries) is disjoint from the non-empty
  // constant and prunes.
  return col_extent.IntersectsXY(const_extent, model)
           ? FilterPropagateResult::NO_PRUNING_POSSIBLE
           : FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

//! filter_prune callback for the symmetric/asymmetric binary geometry
//! predicates.
template<GeometryPredicateBBox BBOX>
FilterPropagateResult GeometryPredicatePruneCallback(
  const FunctionStatisticsPruneInput& input) {
  GeometryPredicateOperands operands;
  if (!TryGetGeometryPredicateOperands(input, operands)) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (operands.const_extent.IsEmptyXY()) {
    // An empty constant intersects/contains/covers nothing, so those predicates
    // can never be satisfied. ST_Equals is the exception: two empty geometries
    // are equal, and empty geometries are invisible to the zonemap so we cannot
    // prune it.
    return BBOX == GeometryPredicateBBox::EQUALS
             ? FilterPropagateResult::NO_PRUNING_POSSIBLE
             : FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  const auto check = ResolveGeometryZonemapCheck(BBOX, operands.column_idx);
  return ExecuteGeometryPredicatePrune(check, operands.const_extent,
                                       *operands.column_stats);
}

}  // namespace duckdb
