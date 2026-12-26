////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <cmath>
#include <span>

#include "connector/relation_plan.hpp"
#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/types/date.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/timestamp.hpp"
#include "iresearch/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/operator/logical_column_data_get.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_expression_get.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static constexpr idx_t MIN_SPAN_OF_KEYS = 1024;

static idx_t CapMinMaxDistinctCount(uint64_t distinct_count,
                                    idx_t base_table_cardinality) {
  if (base_table_cardinality == 0 || distinct_count == 0) {
    return 0;
  }
  auto capped_distinct_count =
    std::min<idx_t>(distinct_count, base_table_cardinality);
  return capped_distinct_count == std::numeric_limits<idx_t>::max()
           ? 0
           : capped_distinct_count;
}

static idx_t GetMinMaxSpanDistinctCount(uint64_t span,
                                        idx_t base_table_cardinality) {
  uint64_t distinct_count;
  if (!TryAddOperator::Operation<uint64_t, uint64_t, uint64_t>(
        span, 1, distinct_count)) {
    return 0;
  }
  return CapMinMaxDistinctCount(distinct_count, base_table_cardinality);
}

template<typename T>
static idx_t GetSignedMinMaxDistinctCount(const BaseStatistics& base_stats,
                                          idx_t base_table_cardinality) {
  auto min_value = NumericStats::GetMinUnsafe<T>(base_stats);
  auto max_value = NumericStats::GetMaxUnsafe<T>(base_stats);
  if (max_value < min_value) {
    return 0;
  }
  hugeint_t span;
  if (!TrySubtractOperator::Operation(
        hugeint_t(static_cast<int64_t>(max_value)),
        hugeint_t(static_cast<int64_t>(min_value)), span)) {
    return 0;
  }
  uint64_t unsigned_span;
  if (!Hugeint::TryCast(span, unsigned_span)) {
    return 0;
  }
  return GetMinMaxSpanDistinctCount(unsigned_span, base_table_cardinality);
}

template<typename T>
static idx_t GetUnsignedMinMaxDistinctCount(const BaseStatistics& base_stats,
                                            idx_t base_table_cardinality) {
  auto min_value = NumericStats::GetMinUnsafe<T>(base_stats);
  auto max_value = NumericStats::GetMaxUnsafe<T>(base_stats);
  T span;
  if (!TrySubtractOperator::Operation(max_value, min_value, span)) {
    return 0;
  }
  return GetMinMaxSpanDistinctCount(static_cast<uint64_t>(span),
                                    base_table_cardinality);
}

static idx_t GetBooleanMinMaxDistinctCount(const BaseStatistics& base_stats,
                                           idx_t base_table_cardinality) {
  auto min_value = NumericStats::GetMinUnsafe<bool>(base_stats);
  auto max_value = NumericStats::GetMaxUnsafe<bool>(base_stats);
  return CapMinMaxDistinctCount(min_value == max_value ? idx_t(1) : idx_t(2),
                                base_table_cardinality);
}

static idx_t GetMinMaxDistinctCount(const BaseStatistics& base_stats,
                                    idx_t base_table_cardinality) {
  if (base_table_cardinality == 0 ||
      base_stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
      !NumericStats::HasMinMax(base_stats)) {
    return 0;
  }

  switch (base_stats.GetType().InternalType()) {
    case PhysicalType::BOOL:
      return GetBooleanMinMaxDistinctCount(base_stats, base_table_cardinality);
    case PhysicalType::INT8:
      return GetSignedMinMaxDistinctCount<int8_t>(base_stats,
                                                  base_table_cardinality);
    case PhysicalType::INT16:
      return GetSignedMinMaxDistinctCount<int16_t>(base_stats,
                                                   base_table_cardinality);
    case PhysicalType::INT32:
      return GetSignedMinMaxDistinctCount<int32_t>(base_stats,
                                                   base_table_cardinality);
    case PhysicalType::INT64:
      return GetSignedMinMaxDistinctCount<int64_t>(base_stats,
                                                   base_table_cardinality);
    case PhysicalType::UINT8:
      return GetUnsignedMinMaxDistinctCount<uint8_t>(base_stats,
                                                     base_table_cardinality);
    case PhysicalType::UINT16:
      return GetUnsignedMinMaxDistinctCount<uint16_t>(base_stats,
                                                      base_table_cardinality);
    case PhysicalType::UINT32:
      return GetUnsignedMinMaxDistinctCount<uint32_t>(base_stats,
                                                      base_table_cardinality);
    case PhysicalType::UINT64:
      return GetUnsignedMinMaxDistinctCount<uint64_t>(base_stats,
                                                      base_table_cardinality);
    default:
      return 0;
  }
}

static DistinctCount GetDistinctCountFromStats(BaseStatistics& base_stats,
                                               idx_t base_table_cardinality) {
  auto distinct_count = base_stats.GetDistinctCount();
  if (distinct_count > 0) {
    return DistinctCount(distinct_count, DistinctCountSource::HLL);
  }
  distinct_count = GetMinMaxDistinctCount(base_stats, base_table_cardinality);
  if (distinct_count > 0) {
    return DistinctCount(distinct_count, DistinctCountSource::MIN_MAX);
  }
  return DistinctCount(0, DistinctCountSource::CARDINALITY);
}

std::unique_ptr<BaseStatistics> RelationStatisticsHelper::GetColumnStatistics(
  LogicalGet& get, ClientContext& context, const ColumnIndex& column_id) {
  if (!get.bind_data ||
      (!get.function.statistics && !get.function.statistics_extended)) {
    return nullptr;
  }
  if (get.function.statistics_extended) {
    TableFunctionGetStatisticsInput input(get.bind_data.get(), column_id);
    return get.function.statistics_extended(context, input);
  }
  return get.function.statistics(context, get.bind_data.get(),
                                 column_id.GetPrimaryIndex());
}

DistinctCount RelationStatisticsHelper::GetDistinctCount(
  LogicalGet& get, ClientContext& context, const ColumnIndex& column_id,
  idx_t base_table_cardinality) {
  auto column_statistics = GetColumnStatistics(get, context, column_id);
  if (!column_statistics) {
    return DistinctCount(0, DistinctCountSource::CARDINALITY);
  }
  return GetDistinctCountFromStats(*column_statistics, base_table_cardinality);
}

RelationStats RelationStatisticsHelper::ExtractGetStats(
  LogicalGet& get, ClientContext& context) {
  RelationStats result;
  auto base_table_cardinality = get.EstimateSourceCardinality(context);
  auto cardinality_after_filters = base_table_cardinality;
  result.table_name = get.relation
                        ? Identifier(sdb::connector::NameOf(*get.relation))
                        : Identifier(get.GetName());

  if (get.table_filters.HasFilters()) {
    bool has_non_optional_filters = false;
    for (auto& entry : get.table_filters) {
      auto& column_index = get.GetColumnIndex(entry.GetIndex());
      auto column_statistics = GetColumnStatistics(get, context, column_index);
      if (column_statistics) {
        auto& filter = ExpressionFilter::GetExpressionFilter(entry.Filter(),
                                                             "ExtractGetStats");
        if (filter.column_indexes.size() <= 1 &&
            filter.CheckStatistics(context, *column_statistics) ==
              FilterPropagateResult::FILTER_ALWAYS_TRUE) {
          continue;
        }
        cardinality_after_filters =
          std::min(cardinality_after_filters,
                   InspectTableFilter(context, base_table_cardinality,
                                      entry.Filter(), *column_statistics));
      }
      if (!ExpressionFilter::IsOptionalFilter(entry.Filter())) {
        has_non_optional_filters = true;
      }
    }
    if (cardinality_after_filters == base_table_cardinality &&
        has_non_optional_filters) {
      cardinality_after_filters =
        std::max<idx_t>(LossyNumericCast<idx_t>(double(base_table_cardinality) *
                                                DEFAULT_SELECTIVITY),
                        1);
    }
    if (base_table_cardinality == 0) {
      cardinality_after_filters = 0;
    }
  }

  result.cardinality = cardinality_after_filters;
  for (auto& binding : get.GetColumnBindings()) {
    if (binding.table_index != get.table_index) {
      continue;
    }
    ColumnIndex fallback_column(get.GetAnyColumn());
    auto column_id = get.GetColumnIds().empty() ? fallback_column
                                                : get.GetColumnIndex(binding);
    auto distinct_count =
      GetDistinctCount(get, context, column_id, base_table_cardinality);
    if (distinct_count.distinct_count == 0) {
      distinct_count = DistinctCount(cardinality_after_filters,
                                     DistinctCountSource::CARDINALITY);
    }
    result.columns.emplace_back(
      binding, distinct_count,
      Identifier(absl::StrCat(
        get.GetName(), ".", get.GetColumnName(column_id).GetIdentifierName())));
  }
  result.stats_initialized = true;
  D_ASSERT(base_table_cardinality >= cardinality_after_filters);
  return result;
}

RelationStats RelationStatisticsHelper::ExtractDummyScanStats(
  LogicalDummyScan& dummy_scan, ClientContext& context) {
  RelationStats result;
  result.cardinality = dummy_scan.EstimateCardinality(context);
  result.table_name = "dummy scan";
  result.stats_initialized = true;
  for (auto& binding : dummy_scan.GetColumnBindings()) {
    result.columns.emplace_back(
      binding,
      DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
      Identifier("dummy_scan_column"));
  }
  result.Verify(dummy_scan.GetColumnBindings());
  return result;
}

RelationStats RelationStatisticsHelper::ExtractExpressionGetStats(
  LogicalExpressionGet& expression_get, ClientContext& context) {
  RelationStats result;
  result.cardinality = expression_get.EstimateCardinality(context);
  result.table_name = "expression_get";
  result.stats_initialized = true;
  for (auto& binding : expression_get.GetColumnBindings()) {
    result.columns.emplace_back(
      binding,
      DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
      Identifier("expression_get_column"));
  }
  result.Verify(expression_get.GetColumnBindings());
  return result;
}

RelationStats RelationStatisticsHelper::ExtractColumnDataGetStats(
  LogicalColumnDataGet& column_data_get, ClientContext&) {
  RelationStats result;
  result.cardinality = column_data_get.collection->Count();
  result.table_name = Identifier(column_data_get.GetName());
  result.stats_initialized = true;
  for (auto& binding : column_data_get.GetColumnBindings()) {
    result.columns.emplace_back(
      binding,
      DistinctCount(result.cardinality, DistinctCountSource::CARDINALITY),
      Identifier("column_data"));
  }
  result.Verify(column_data_get.GetColumnBindings());
  return result;
}

static idx_t CountValues(ClientContext& context, const Expression& expr,
                         const BaseStatistics& column_stats,
                         idx_t column_values) {
  const auto stats = ExpressionFilter::TryGetExpressionStatistics(
    context, expr, std::span(&column_stats, 1));
  const auto values =
    stats ? GetMinMaxDistinctCount(*stats, column_values) : idx_t(0);
  return values == 0 ? column_values : values;
}

static idx_t InspectFilterExpression(ClientContext& context, idx_t cardinality,
                                     const Expression& expr,
                                     BaseStatistics& base_stats) {
  auto cardinality_after_filters = cardinality;
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& function = downCast<BoundFunctionExpression>(expr);
    if (function.Function().GetName() == "!~~" && !base_stats.CanHaveNull()) {
      if (cardinality == 0) {
        return 0;
      }
      return std::max<idx_t>(
        LossyNumericCast<idx_t>(
          static_cast<double>(cardinality) *
          (1.0 - RelationStatisticsHelper::DEFAULT_SELECTIVITY)),
        1);
    }
  }
  if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    auto& conjunction = downCast<BoundConjunctionExpression>(expr);
    for (auto& child : conjunction.GetChildren()) {
      cardinality_after_filters = std::min(
        cardinality_after_filters,
        InspectFilterExpression(context, cardinality, *child, base_stats));
    }
    return cardinality_after_filters;
  }
  const auto distinct_count =
    GetDistinctCountFromStats(base_stats, cardinality);
  const auto column_count = distinct_count.distinct_count;
  if (column_count == 0) {
    return cardinality;
  }
  if (expr.GetExpressionType() == ExpressionType::COMPARE_IN) {
    auto& children = downCast<BoundOperatorExpression>(expr).GetChildren();
    const auto listed = children.size() - 1;
    const auto values =
      CountValues(context, *children[0], base_stats, column_count);
    const bool is_selective = static_cast<double>(listed) <
                              static_cast<double>(values) *
                                RelationStatisticsHelper::DEFAULT_SELECTIVITY;
    const bool is_counted =
      distinct_count.source != DistinctCountSource::MIN_MAX ||
      values >= MIN_SPAN_OF_KEYS;
    return is_selective && is_counted
             ? (cardinality * listed + values - 1) / values
             : cardinality;
  }
  if (!BoundComparisonExpression::IsComparison(expr) ||
      expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
    return cardinality;
  }
  auto& comparison = downCast<BoundFunctionExpression>(expr);
  auto& left = BoundComparisonExpression::Left(comparison);
  const auto values = CountValues(
    context,
    left.IsFoldable() ? BoundComparisonExpression::Right(comparison) : left,
    base_stats, column_count);
  return (cardinality + values - 1) / values;
}

static std::optional<double> GetPosition(const Value& value) {
  if (value.IsNull()) {
    return std::nullopt;
  }
  const auto if_finite = [](bool is_finite, auto position) {
    return is_finite ? std::optional(static_cast<double>(position))
                     : std::nullopt;
  };
  if (value.type().IsNumeric()) {
    const auto position = value.GetValue<double>();
    return if_finite(std::isfinite(position), position);
  }
  if (!value.type().IsTemporal()) {
    return std::nullopt;
  }
  switch (value.type().InternalType()) {
    case PhysicalType::INT32: {
      const date_t date(value.GetValueUnsafe<int32_t>());
      return if_finite(date.IsFinite(), date.days);
    }
    case PhysicalType::INT64: {
      const timestamp_t timestamp(value.GetValueUnsafe<int64_t>());
      return if_finite(timestamp.IsFinite(), timestamp.value);
    }
    default:
      return std::nullopt;
  }
}

static void NarrowRange(const Expression& expr, double& lower, double& upper) {
  if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
    for (auto& child :
         downCast<BoundConjunctionExpression>(expr).GetChildren()) {
      NarrowRange(*child, lower, upper);
    }
    return;
  }
  if (!BoundComparisonExpression::IsComparison(expr)) {
    return;
  }
  auto& comparison = downCast<BoundFunctionExpression>(expr);
  auto& column = BoundComparisonExpression::Left(comparison);
  auto& constant = BoundComparisonExpression::Right(comparison);
  if (column.GetExpressionClass() != ExpressionClass::BOUND_REF ||
      constant.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
    return;
  }
  const auto position =
    GetPosition(downCast<BoundConstantExpression>(constant).GetValue());
  if (!position) {
    return;
  }
  const auto bound = *position;
  switch (comparison.GetExpressionType()) {
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
      upper = std::min(upper, bound);
      break;
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      lower = std::max(lower, bound);
      break;
    default:
      break;
  }
}

static std::optional<ValueRange> GetValueRange(
  const BaseStatistics& statistics) {
  const auto& type = statistics.GetType();
  if ((!type.IsNumeric() && !type.IsTemporal()) ||
      !NumericStats::HasMinMax(statistics)) {
    return std::nullopt;
  }
  const auto min = GetPosition(NumericStats::Min(statistics));
  const auto max = GetPosition(NumericStats::Max(statistics));
  return min && max ? std::optional(ValueRange{*min, *max}) : std::nullopt;
}

std::optional<ValueRange> RelationStatisticsHelper::FindValueRange(
  LogicalOperator& op, const ColumnBinding& column, ClientContext& context) {
  if (op.type == LogicalOperatorType::LOGICAL_GET) {
    auto& get = downCast<LogicalGet>(op);
    if (get.table_index != column.table_index) {
      return std::nullopt;
    }
    const auto statistics = GetColumnStatistics(
      get, context, get.GetColumnIndex(column.column_index));
    return statistics ? GetValueRange(*statistics) : std::nullopt;
  }
  if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
    auto& projection = downCast<LogicalProjection>(op);
    if (projection.table_index != column.table_index) {
      return std::nullopt;
    }
    auto& value = *projection.expressions[column.column_index];
    return value.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF
             ? FindValueRange(
                 *op.children[0],
                 downCast<BoundColumnRefExpression>(value).Binding(), context)
             : std::nullopt;
  }
  for (auto& child : op.children) {
    if (const auto range = FindValueRange(*child, column, context)) {
      return range;
    }
  }
  return std::nullopt;
}

idx_t RelationStatisticsHelper::EstimateRowsInRange(LogicalGet& get,
                                                    ClientContext& context) {
  const auto rows = get.EstimateSourceCardinality(context);
  double selectivity = 1;
  for (auto& entry : get.table_filters) {
    const auto statistics =
      GetColumnStatistics(get, context, get.GetColumnIndex(entry.GetIndex()));
    const auto range = statistics ? GetValueRange(*statistics) : std::nullopt;
    if (!range || range->min >= range->max) {
      continue;
    }
    auto matching = *range;
    NarrowRange(*ExpressionFilter::GetExpressionFilter(entry.Filter(),
                                                       "EstimateRowsInRange")
                   .expr,
                matching.min, matching.max);
    selectivity =
      std::min(selectivity, std::max(matching.max - matching.min, 0.0) /
                              (range->max - range->min));
  }
  return LossyNumericCast<idx_t>(
    std::ceil(static_cast<double>(rows) * selectivity));
}

idx_t RelationStatisticsHelper::InspectTableFilter(ClientContext& context,
                                                   idx_t cardinality,
                                                   const TableFilter& filter,
                                                   BaseStatistics& base_stats) {
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    filter, "RelationStatisticsHelper::InspectTableFilter");
  return InspectFilterExpression(context, cardinality, *expr_filter.expr,
                                 base_stats);
}

}  // namespace duckdb
